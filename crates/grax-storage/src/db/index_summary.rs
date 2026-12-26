//! Counts of the index generations and index jobs a store holds, read from one snapshot.
//!
//! It reads the index catalog, the job records and the entry count of each generation awaiting
//! cleanup: no node, definition or index entry rows. What cannot be known is `None` or an error,
//! never a lower number.

use super::Database;
use crate::kv::codec::LogicalValue;
use crate::kv::family::CfId;
use crate::kv::traversal::{OwnedTraversal, SnapshotTraversal, TraversalBounds};
use crate::prop_index::{CatalogRow, IndexState, JobKind, JobRecord, JobStatus};
use crate::record::decode;
use crate::StorageError;
use grax_core::{MemoryOwner, Reservation};
use serde::de::DeserializeOwned;

/// Index generations by state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GenerationCounts {
    pub building: u64,
    pub online: u64,
    pub failed: u64,
    pub dropping: u64,
}

/// Index job records by kind and status. Finished records are counted while they are kept.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JobCounts([[u64; 6]; 2]);

impl JobCounts {
    #[must_use]
    pub fn get(&self, kind: JobKind, status: JobStatus) -> u64 {
        let (kind, status) = Self::slot(kind, status);
        self.0[kind][status]
    }

    fn slot_mut(&mut self, kind: JobKind, status: JobStatus) -> &mut u64 {
        let (kind, status) = Self::slot(kind, status);
        &mut self.0[kind][status]
    }

    /// Exhaustive, so that a new kind or status does not compile until it has a place.
    fn slot(kind: JobKind, status: JobStatus) -> (usize, usize) {
        let kind = match kind {
            JobKind::Create => 0,
            JobKind::Drop => 1,
        };
        let status = match status {
            JobStatus::Building => 0,
            JobStatus::Online => 1,
            JobStatus::Failed => 2,
            JobStatus::Cancelled => 3,
            JobStatus::Dropping => 4,
            JobStatus::Removed => 5,
        };
        (kind, status)
    }
}

/// The `Failed` and `Dropping` generations still to be removed, and the index entries they hold.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CleanupBacklog {
    pub generations: u64,
    pub entries: u64,
}

/// What [`Database::index_summary`] found. A figure that an unreadable row could change is `None`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexSummary {
    /// The commit every figure here was read at.
    pub commit_seq: u64,
    /// `None` if a catalog row is unreadable.
    pub generations: Option<GenerationCounts>,
    /// `None` if a job record is unreadable.
    pub jobs: Option<JobCounts>,
    /// `None` if a catalog row or an entry count is unreadable.
    pub backlog: Option<CleanupBacklog>,
    /// Catalog rows with a key or value that cannot be read.
    pub unreadable_catalog_rows: u64,
    /// Job records with a key or value that cannot be read.
    pub unreadable_job_rows: u64,
    /// Entry counts that cannot be read, or cannot be added to the total.
    pub unreadable_count_rows: u64,
}

/// Why there is no summary at all.
#[derive(Debug, thiserror::Error)]
pub enum IndexSummaryUnavailable {
    /// The catalog rows and job records together are more than the caller allowed.
    #[error("more than {budget} index catalog and job rows")]
    RowBudget { budget: u64 },
    /// A read or a memory reservation failed.
    #[error(transparent)]
    Read(#[from] StorageError),
}

impl Database {
    /// Counts index generations, index jobs and the cleanup backlog at one commit, reading at most
    /// `row_budget` catalog rows and job records together. It takes no write lane. The work grows
    /// with the number of rows, so an async caller must run it on a blocking thread.
    ///
    /// # Errors
    ///
    /// [`IndexSummaryUnavailable`] if the rows exceed the budget, or a snapshot, a read or the
    /// memory for decoding a row cannot be had. No partial counts are returned.
    pub fn index_summary(&self, row_budget: u64) -> Result<IndexSummary, IndexSummaryUnavailable> {
        let snapshot = self.snapshot_read()?;
        let lease = snapshot.lease();
        let mut walk = Walk {
            budget: row_budget,
            left: row_budget,
            charge: self
                .core
                .governor
                .try_reserve(MemoryOwner::JobStaging, 0)
                .map_err(StorageError::from)?,
        };
        #[cfg(test)]
        tests::reached(tests::Point::Opened);

        let mut generations = GenerationCounts::default();
        let mut backlog = CleanupBacklog::default();
        let (mut bad_catalog, mut bad_counts) = (0u64, 0u64);
        let mut cursor = lease.traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)?;
        while let Some(entry) = cursor.next_entry()? {
            walk.admit()?;
            let key = <[u8; 8]>::try_from(entry.key()).ok();
            let state = walk.decode(entry.value(), |row: CatalogRow| row.state)?;
            let (Some(key), Some(state)) = (key, state) else {
                bad_catalog += 1;
                continue;
            };
            match state {
                IndexState::Building => generations.building += 1,
                IndexState::Online => generations.online += 1,
                IndexState::Failed => generations.failed += 1,
                IndexState::Dropping => generations.dropping += 1,
            }
            if !matches!(state, IndexState::Failed | IndexState::Dropping) {
                continue;
            }
            backlog.generations += 1;
            let count =
                crate::read::read_u64(lease, CfId::StatIndexEntryCount, LogicalValue::Bytes(&key));
            let total = match count {
                Ok(count) => backlog.entries.checked_add(count),
                Err(StorageError::Codec(_)) => None,
                Err(error) => return Err(error.into()),
            };
            match total {
                Some(total) => backlog.entries = total,
                None => bad_counts += 1,
            }
        }
        drop(cursor);
        #[cfg(test)]
        tests::reached(tests::Point::CatalogRead);

        let mut jobs = JobCounts::default();
        let mut bad_jobs = 0u64;
        let mut cursor = lease.traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)?;
        while let Some(entry) = cursor.next_entry()? {
            walk.admit()?;
            let keyed = entry.key().len() == 4;
            match walk.decode(entry.value(), |job: JobRecord| (job.kind, job.status))? {
                Some((kind, status)) if keyed => *jobs.slot_mut(kind, status) += 1,
                _ => bad_jobs += 1,
            }
        }

        Ok(IndexSummary {
            commit_seq: lease.commit_seq(),
            generations: (bad_catalog == 0).then_some(generations),
            jobs: (bad_jobs == 0).then_some(jobs),
            backlog: (bad_catalog == 0 && bad_counts == 0).then_some(backlog),
            unreadable_catalog_rows: bad_catalog,
            unreadable_job_rows: bad_jobs,
            unreadable_count_rows: bad_counts,
        })
    }
}

/// The row budget and the memory charge shared by both walks.
struct Walk {
    budget: u64,
    left: u64,
    charge: Reservation,
}

impl Walk {
    fn admit(&mut self) -> Result<(), IndexSummaryUnavailable> {
        let budget = self.budget;
        self.left = self
            .left
            .checked_sub(1)
            .ok_or(IndexSummaryUnavailable::RowBudget { budget })?;
        Ok(())
    }

    /// Decodes a row under a charge of its encoded length and keeps only what `project` returns,
    /// so that the row is dropped before the charge is released. `None` for a value that cannot
    /// be decoded.
    fn decode<T: DeserializeOwned, U: Copy>(
        &mut self,
        bytes: &[u8],
        project: impl FnOnce(T) -> U,
    ) -> Result<Option<U>, StorageError> {
        self.charge.try_grow(bytes.len())?;
        let kept = decode(bytes).ok().map(project);
        self.charge.shrink(bytes.len());
        Ok(kept)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::batch::MutationBatch;
    use crate::kv::read_fault;
    use crate::tables::k_gen;
    use crate::{IndexJobId, SegmentOutcome};
    use grax_core::{LabelId, PropKeyId, Value};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) enum Point {
        Opened,
        CatalogRead,
    }

    type Hook = (Point, Box<dyn FnOnce()>);

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(super) fn reached(point: Point) {
        let hook = HOOK.with_borrow_mut(|hook| hook.take_if(|(at, _)| *at == point));
        if let Some((_, hook)) = hook {
            hook();
        }
    }

    const PERSON: LabelId = LabelId(1);
    const AGE: PropKeyId = PropKeyId(1);

    fn owned_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
    }

    fn node(db: &Database, label: LabelId, value: Value) {
        db.create_node(vec![label], BTreeMap::from([(AGE, value)]))
            .unwrap();
    }

    fn run_to_end(db: &Database, job: IndexJobId) {
        while db.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
    }

    fn summary(db: &Database) -> IndexSummary {
        db.index_summary(1_000).unwrap()
    }

    fn states(building: u64, online: u64, failed: u64, dropping: u64) -> GenerationCounts {
        GenerationCounts {
            building,
            online,
            failed,
            dropping,
        }
    }

    fn jobs(of: &[(JobKind, JobStatus, u64)]) -> JobCounts {
        let mut counts = JobCounts::default();
        for &(kind, status, n) in of {
            *counts.slot_mut(kind, status) = n;
        }
        counts
    }

    fn backlog(generations: u64, entries: u64) -> CleanupBacklog {
        CleanupBacklog {
            generations,
            entries,
        }
    }

    fn put(db: &Database, family: CfId, key: LogicalValue<'_>, value: &[u8]) {
        let w = db.begin_write().unwrap();
        w.batch()
            .unwrap()
            .blind_put(family, key, LogicalValue::Bytes(value))
            .unwrap();
        w.commit().unwrap();
    }

    /// Closes the store, writes `rows` past every typed encoder, and opens it again.
    fn mixed_with_raw(
        tag: &str,
        rows: impl FnOnce(&Database) -> Vec<(&'static str, Vec<u8>, Vec<u8>)>,
    ) -> (OwnedTemporaryDatabase<Database>, IndexSummary) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let mut whole = None;
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            fill(&db);
            whole = Some(summary(&db));
            let rows = rows(&db);
            drop(db);
            {
                let options = rocksdb::Options::default();
                let families = rocksdb::DB::list_cf(&options, path).unwrap();
                let raw = rocksdb::DB::open_cf(&options, path, &families).unwrap();
                for (family, key, value) in rows {
                    let family = raw.cf_handle(family).unwrap();
                    raw.put_cf(&family, key, value).unwrap();
                }
            }
            Database::open(path)
        })
        .unwrap();
        (owned, whole.unwrap())
    }

    /// One online index, one being built and one dropped with three entries still to remove.
    fn mixed(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let owned = owned_db(tag);
        fill(owned.handle());
        owned
    }

    fn fill(db: &Database) {
        for age in 0..3 {
            node(db, PERSON, Value::Int(age));
        }
        run_to_end(db, db.create_index(PERSON, AGE).unwrap());
        db.drop_index(PERSON, AGE).unwrap();
        run_to_end(db, db.create_index(LabelId(2), AGE).unwrap());
        db.create_index(LabelId(3), AGE).unwrap();
    }

    #[test]
    fn every_kind_and_status_has_its_own_count() {
        let statuses = [
            JobStatus::Building,
            JobStatus::Online,
            JobStatus::Failed,
            JobStatus::Cancelled,
            JobStatus::Dropping,
            JobStatus::Removed,
        ];
        let pairs: Vec<_> = [JobKind::Create, JobKind::Drop]
            .into_iter()
            .flat_map(|kind| statuses.map(|status| (kind, status)))
            .zip(1u64..)
            .collect();
        let mut counts = JobCounts::default();
        for &((kind, status), n) in &pairs {
            *counts.slot_mut(kind, status) = n;
        }

        for ((kind, status), n) in pairs {
            assert_eq!(counts.get(kind, status), n, "{kind:?} {status:?}");
        }
    }

    #[test]
    fn an_empty_store_has_known_zeros() {
        let owned = owned_db("summary-empty");
        let db = owned.handle();

        let found = db.index_summary(0).unwrap();

        assert_eq!(found.commit_seq, db.commit_seq().unwrap());
        assert_eq!(found.generations, Some(states(0, 0, 0, 0)));
        assert_eq!(found.jobs, Some(JobCounts::default()));
        assert_eq!(found.backlog, Some(backlog(0, 0)));
        owned.close().unwrap();
    }

    #[test]
    fn it_follows_an_index_from_creation_through_segmented_cleanup() {
        use JobKind::{Create, Drop};
        let owned = owned_db("summary-lifecycle");
        let db = owned.handle();
        for age in 0..5 {
            node(db, PERSON, Value::Int(age));
        }

        let build = db.create_index(PERSON, AGE).unwrap();
        let found = summary(db);
        assert_eq!(found.generations, Some(states(1, 0, 0, 0)));
        assert_eq!(found.jobs, Some(jobs(&[(Create, JobStatus::Building, 1)])));
        assert_eq!(found.backlog, Some(backlog(0, 0)));

        run_to_end(db, build);
        let found = summary(db);
        assert_eq!(found.generations, Some(states(0, 1, 0, 0)));
        assert_eq!(found.jobs, Some(jobs(&[(Create, JobStatus::Online, 1)])));
        assert_eq!(found.backlog, Some(backlog(0, 0)));

        let cleanup = db.drop_index(PERSON, AGE).unwrap();
        let dropping = jobs(&[
            (Create, JobStatus::Online, 1),
            (Drop, JobStatus::Dropping, 1),
        ]);
        let mut remaining = Vec::new();
        loop {
            let found = summary(db);
            assert_eq!(found.generations, Some(states(0, 0, 0, 1)));
            assert_eq!(found.jobs, Some(dropping));
            remaining.push(found.backlog.unwrap().entries);
            if db.run_index_job_segment(cleanup, 2).unwrap() != SegmentOutcome::Progressed {
                break;
            }
        }
        assert_eq!(remaining.first(), Some(&5));
        assert!(remaining.len() > 1, "cleanup was not segmented");
        assert!(remaining.windows(2).all(|w| w[1] < w[0]), "{remaining:?}");

        let found = summary(db);
        assert_eq!(found.generations, Some(states(0, 0, 0, 0)));
        assert_eq!(
            found.jobs,
            Some(jobs(&[
                (Create, JobStatus::Online, 1),
                (Drop, JobStatus::Removed, 1),
            ]))
        );
        assert_eq!(found.backlog, Some(backlog(0, 0)));
        owned.close().unwrap();
    }

    #[test]
    fn a_drop_during_a_build_counts_the_cancelled_job() {
        let owned = owned_db("summary-cancel");
        let db = owned.handle();
        db.create_index(PERSON, AGE).unwrap();
        db.drop_index(PERSON, AGE).unwrap();

        let found = summary(db);

        assert_eq!(found.generations, Some(states(0, 0, 0, 1)));
        assert_eq!(
            found.jobs,
            Some(jobs(&[
                (JobKind::Create, JobStatus::Cancelled, 1),
                (JobKind::Drop, JobStatus::Dropping, 1),
            ]))
        );
        assert_eq!(found.backlog, Some(backlog(1, 0)));
        owned.close().unwrap();
    }

    #[test]
    fn a_failed_build_is_backlog_until_it_is_removed() {
        use JobKind::{Create, Drop};
        let owned = owned_db("summary-failed");
        let db = owned.handle();
        node(db, PERSON, Value::Int(1));
        node(db, PERSON, Value::Int(2));
        node(db, PERSON, Value::Map(Default::default()));
        run_to_end(db, db.create_index(PERSON, AGE).unwrap());

        let found = summary(db);
        assert_eq!(found.generations, Some(states(0, 0, 1, 0)));
        assert_eq!(found.jobs, Some(jobs(&[(Create, JobStatus::Failed, 1)])));
        assert_eq!(found.backlog, Some(backlog(1, 2)));

        let cleanup = db.reclaim_failed_generations().unwrap()[0];
        let found = summary(db);
        assert_eq!(found.generations, Some(states(0, 0, 0, 1)));
        assert_eq!(found.backlog, Some(backlog(1, 2)));

        run_to_end(db, cleanup);
        let found = summary(db);
        assert_eq!(found.generations, Some(states(0, 0, 0, 0)));
        assert_eq!(
            found.jobs,
            Some(jobs(&[
                (Create, JobStatus::Failed, 1),
                (Drop, JobStatus::Removed, 1),
            ]))
        );
        assert_eq!(found.backlog, Some(backlog(0, 0)));
        owned.close().unwrap();
    }

    #[test]
    fn an_unreadable_catalog_row_withholds_what_it_could_change() {
        let row = CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        };
        let (owned, whole) = mixed_with_raw("summary-bad-catalog", |_| {
            vec![
                ("index_catalog", k_gen(90, 1).to_vec(), vec![0xff]),
                // A readable value under a key of the wrong length.
                (
                    "index_catalog",
                    vec![91, 0, 0],
                    crate::record::encode(&row).unwrap(),
                ),
            ]
        });

        let found = summary(owned.handle());

        assert_eq!(found.unreadable_catalog_rows, 2);
        assert_eq!(found.generations, None);
        assert_eq!(found.backlog, None);
        assert_eq!(found.jobs, whole.jobs);
        assert_eq!(found.unreadable_job_rows, 0);
        owned.close().unwrap();
    }

    #[test]
    fn an_unreadable_job_record_withholds_the_job_counts() {
        let (owned, whole) = mixed_with_raw("summary-bad-job", |db| {
            let record = db.snapshot_read().unwrap().index_job(1).unwrap().unwrap();
            vec![
                ("index_jobs", 90u32.to_be_bytes().to_vec(), vec![0xff]),
                // A readable record under a key of the wrong length.
                (
                    "index_jobs",
                    vec![91, 0],
                    crate::record::encode(&record).unwrap(),
                ),
            ]
        });

        let found = summary(owned.handle());

        assert_eq!(found.unreadable_job_rows, 2);
        assert_eq!(found.jobs, None);
        assert_eq!(found.generations, whole.generations);
        assert_eq!(found.backlog, whole.backlog);
        assert_eq!(found.unreadable_catalog_rows, 0);
        owned.close().unwrap();
    }

    #[test]
    fn an_unreadable_entry_count_withholds_the_backlog() {
        let (owned, whole) = mixed_with_raw("summary-bad-count", |db| {
            let record = db.snapshot_read().unwrap().index_job(1).unwrap().unwrap();
            let dropped = k_gen(record.index_id.get(), record.generation.get());
            vec![("stat_index_entry_count", dropped.to_vec(), vec![0xff])]
        });
        assert_eq!(whole.backlog, Some(backlog(1, 3)));

        let found = summary(owned.handle());

        assert_eq!(found.unreadable_count_rows, 1);
        assert_eq!(found.backlog, None);
        assert_eq!(found.generations, whole.generations);
        assert_eq!(found.jobs, whole.jobs);
        owned.close().unwrap();
    }

    /// Adds a failed generation that holds two entries.
    fn add_failed_build(db: &Database) {
        let label = LabelId(9);
        node(db, label, Value::Int(1));
        node(db, label, Value::Int(2));
        node(db, label, Value::Map(Default::default()));
        run_to_end(db, db.create_index(label, AGE).unwrap());
    }

    #[test]
    fn the_backlog_adds_the_entries_of_every_generation_awaiting_cleanup() {
        let owned = mixed("summary-sum");
        let db = owned.handle();
        add_failed_build(db);

        let found = summary(db);

        assert_eq!(found.generations, Some(states(1, 1, 1, 1)));
        assert_eq!(found.backlog, Some(backlog(2, 5)));
        owned.close().unwrap();
    }

    #[test]
    fn entry_counts_too_large_to_add_withhold_the_backlog() {
        let (owned, _) = mixed_with_raw("summary-overflow", |db| {
            add_failed_build(db);
            let record = db.snapshot_read().unwrap().index_job(1).unwrap().unwrap();
            let dropped = k_gen(record.index_id.get(), record.generation.get());
            vec![(
                "stat_index_entry_count",
                dropped.to_vec(),
                u64::MAX.to_be_bytes().to_vec(),
            )]
        });

        let found = summary(owned.handle());

        assert_eq!(found.unreadable_count_rows, 1);
        assert_eq!(found.backlog, None);
        assert_eq!(found.generations, Some(states(1, 1, 1, 1)));
        owned.close().unwrap();
    }

    #[test]
    fn a_failed_engine_read_gives_no_counts_wherever_it_happens() {
        let owned = mixed("summary-read-fault");
        let db = owned.handle();
        let whole = summary(db);
        let families = [
            CfId::IndexCatalog,
            CfId::IndexJobs,
            CfId::StatIndexEntryCount,
        ];
        for family in families {
            let mut failed = 0;
            for skip in 0.. {
                let error = StorageError::Io("planted read failure".to_owned());
                read_fault::arm(family, skip, error, || {});
                let result = db.index_summary(1_000);
                read_fault::disarm();
                let Err(refused) = result else {
                    assert_eq!(result.unwrap(), whole);
                    break;
                };
                assert!(
                    matches!(refused, IndexSummaryUnavailable::Read(StorageError::Io(_))),
                    "{family:?} read {skip}: {refused:?}"
                );
                failed += 1;
            }
            assert!(failed > 0, "{family:?} was never read");
        }
        owned.close().unwrap();
    }

    #[test]
    fn row_decoding_is_charged_and_released_row_by_row() {
        let owned = mixed("summary-memory");
        let db = owned.handle();
        put(
            db,
            CfId::IndexCatalog,
            LogicalValue::Bytes(&k_gen(90, 1)),
            &[0xff; 64],
        );
        put(db, CfId::IndexJobs, LogicalValue::U32(90), &[0xff; 64]);
        let whole = summary(db);
        let governor = db.governor();
        let before = governor.in_use();
        let fill = |free: usize| {
            governor
                .try_reserve(
                    MemoryOwner::Query,
                    governor.cap() - governor.in_use() - free,
                )
                .unwrap()
        };

        let held = fill(0);
        let refused = db.index_summary(1_000).unwrap_err();
        assert!(
            matches!(
                refused,
                IndexSummaryUnavailable::Read(StorageError::Resource(_))
            ),
            "{refused:?}"
        );
        drop(held);

        // Room for the longest row alone: a charge kept past its row would be refused.
        let held = fill(64);
        assert_eq!(summary(db), whole);
        drop(held);
        assert_eq!(governor.in_use(), before);
        owned.close().unwrap();
    }

    #[test]
    fn more_rows_than_the_budget_give_no_counts() {
        let owned = mixed("summary-budget");
        let db = owned.handle();
        let rows = db.store_rows_for_test().unwrap();
        let total: u64 = rows
            .iter()
            .filter(|(family, _)| ["index_catalog", "index_jobs"].contains(family))
            .map(|(_, rows)| rows.len() as u64)
            .sum();

        assert_eq!(db.index_summary(total).unwrap(), summary(db));
        for budget in [0, total - 1] {
            let refused = db.index_summary(budget).unwrap_err();
            assert!(
                matches!(refused, IndexSummaryUnavailable::RowBudget { budget: b } if b == budget),
                "{refused:?}"
            );
        }
        owned.close().unwrap();
    }

    #[test]
    fn commits_made_while_it_reads_are_not_seen() {
        for point in [Point::Opened, Point::CatalogRead] {
            let owned = mixed("summary-snapshot");
            let db = owned.handle();
            let before = summary(db);
            let theirs = db.clone();
            let change = move || {
                // Removes the dropped generation and its count, and changes catalog and job rows.
                let cleanup = theirs.due_index_jobs().unwrap();
                for job in cleanup {
                    run_to_end(&theirs, job);
                }
                theirs.drop_index(LabelId(2), AGE).unwrap();
                theirs.create_index(LabelId(4), AGE).unwrap();
                theirs.create_index(LabelId(5), AGE).unwrap();
            };
            HOOK.set(Some((point, Box::new(change))));

            let during = summary(db);

            assert!(HOOK.with_borrow(Option::is_none), "the commits did not run");
            assert_eq!(during, before);
            let after = summary(db);
            assert_ne!(after.commit_seq, before.commit_seq);
            assert_ne!(after.generations, before.generations);
            assert_ne!(after.jobs, before.jobs);
            assert_ne!(after.backlog, before.backlog);
            owned.close().unwrap();
        }
    }
}
