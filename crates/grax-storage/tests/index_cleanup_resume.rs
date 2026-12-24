//! A cleanup resumes after the last committed removal: nothing added behind that key is skipped,
//! the work is what a from-start scan does, and only a confirmed commit moves it.
#![cfg(unix)]

mod segment_support;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use grax_core::{CancellationToken, Deadline, LabelId, MemoryOwner, Value};
use grax_storage::{
    order_key, prop_index::JobKind, tables, CatalogRow, Database, FaultPlan, Generation, IndexId,
    IndexJobId, IndexReadProduct as _, IndexState, JobRecord, JobStatus, MemoryConfig,
    SegmentOutcome, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::*;
use SegmentOutcome::{Completed, Progressed};

/// No cleanup here needs more segments than this.
const MAX_SEGMENTS: usize = 64;

type Owned = OwnedTemporaryDatabase<Arc<Database>>;

/// A generation being cleaned up.
struct Store {
    owned: Owned,
    job: IndexJobId,
    index: IndexId,
    generation: Generation,
    plan: FaultPlan,
}

/// `(value, node)` for `(value, how many nodes hold it)`, node ids ascending from 1.
fn runs(counts: &[(i64, u64)]) -> Vec<(i64, u64)> {
    let values = counts
        .iter()
        .flat_map(|&(value, count)| (0..count).map(move |_| value));
    values.zip(1..).collect()
}

fn new_database(
    tag: &str,
    limits: WriteLimits,
    plan: &FaultPlan,
    seed: impl FnOnce(&Database),
) -> Owned {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create_with_fault_plan_and_config_for_test(
            path,
            plan.clone(),
            limits,
            MemoryConfig::default(),
        )?;
        seed(&db);
        Ok::<_, StorageError>(Arc::new(db))
    })
    .unwrap()
}

/// A dropped index holding exactly `entries`.
fn store(tag: &str, limits: WriteLimits, entries: &[(i64, u64)]) -> Store {
    let plan = FaultPlan::new();
    let mut made = None;
    let owned = new_database(tag, limits, &plan, |db| {
        db.create_index(LABEL, PROP).unwrap();
        let (index, generation) = definition(db);
        let job = db.drop_index(LABEL, PROP).unwrap();
        // One transaction each, so that the seed stays inside the limits under test.
        for &(value, node) in entries {
            let w = db.begin_write().unwrap();
            w.prop_index_insert(index, generation, &order(value), grax_core::NodeId(node))
                .unwrap();
            w.commit().unwrap();
        }
        made = Some((job, index, generation));
    });
    let (job, index, generation) = made.unwrap();
    Store {
        owned,
        job,
        index,
        generation,
        plan,
    }
}

fn definition(db: &Database) -> (IndexId, Generation) {
    let view = db.snapshot_read().unwrap();
    view.index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .unwrap()
}

fn order(value: i64) -> Vec<u8> {
    order_key::encode(&Value::Int(value)).unwrap()
}

impl Store {
    fn db(&self) -> &Arc<Database> {
        self.owned.handle()
    }

    fn key(&self, (value, node): (i64, u64)) -> Vec<u8> {
        tables::k_prop_index(self.index.get(), self.generation.get(), &order(value), node)
    }

    /// The `prop_index` rows these entries are, in key order.
    fn keys(&self, entries: &[(i64, u64)]) -> Vec<Vec<u8>> {
        let keys: BTreeSet<_> = entries.iter().map(|&entry| self.key(entry)).collect();
        keys.into_iter().collect()
    }

    fn stored(&self) -> Vec<Vec<u8>> {
        let rows = self.db().store_rows_for_test().unwrap();
        family(&rows, "prop_index")
            .iter()
            .map(|row| row.0.clone())
            .collect()
    }

    /// Exactly `entries` are stored, and the statistics say so.
    fn assert_holds(&self, entries: &[(i64, u64)]) {
        assert_eq!(self.stored(), self.keys(entries));
        let view = self.db().snapshot_read().unwrap();
        let (index, generation) = (self.index.get(), self.generation.get());
        let values: BTreeSet<_> = entries.iter().map(|e| e.0).collect();
        assert_eq!(
            (
                view.index_entry_count(index, generation).unwrap(),
                view.index_distinct_count(index, generation).unwrap(),
            ),
            (entries.len() as u64, values.len() as u64)
        );
    }

    fn position(&self) -> Option<Vec<u8>> {
        self.db()
            .resume_position_for_test(self.index, self.generation)
    }

    /// One segment of `job`, after which the write lane must be free, however it ended.
    fn run(&self, job: IndexJobId, size: u64) -> Result<SegmentOutcome, StorageError> {
        let outcome = self.db().run_index_job_segment(job, size);
        self.assert_lane_free();
        outcome
    }

    fn step(&self, size: u64) -> Result<SegmentOutcome, StorageError> {
        self.run(self.job, size)
    }

    /// Every saved row but the one naming the store itself.
    fn saved(&self) -> StoreRows {
        let mut rows = self.db().store_rows_for_test().unwrap();
        let mut identities = 0;
        for (name, family) in &mut rows {
            if *name == "meta" {
                let before = family.len();
                family.retain(|(key, _)| key.as_slice() != tables::M_UUID.as_bytes());
                identities += before - family.len();
            }
        }
        assert_eq!(identities, 1);
        rows
    }

    fn seq(&self) -> u64 {
        self.db().commit_seq().unwrap()
    }

    /// Of `total` entries the cleanup has committed all but `live`: the entries, counts, catalog
    /// row, job row and commit sequence say exactly that.
    fn assert_saved(&self, live: &[(i64, u64)], total: usize, seq: u64) {
        self.assert_holds(live);
        assert_eq!(self.seq(), seq);
        let done = live.is_empty();
        let removed = (total - live.len()) as u64;
        let progress = (removed > 0).then_some(removed);
        let view = self.db().snapshot_read().unwrap();
        let catalog = CatalogRow {
            state: IndexState::Dropping,
            error: None,
            watermark: progress,
            job_id: Some(self.job),
        };
        assert_eq!(
            view.index_catalog(self.index.get(), self.generation.get())
                .unwrap(),
            (!done).then_some(catalog)
        );
        let job = JobRecord {
            kind: JobKind::Drop,
            index_id: self.index,
            generation: self.generation,
            label: LABEL,
            prop: PROP,
            status: if done {
                JobStatus::Removed
            } else {
                JobStatus::Dropping
            },
            error: None,
            progress,
        };
        assert_eq!(view.index_job(self.job.get()).unwrap(), Some(job));
    }

    /// Runs `job` to the end in segments of `size`, then requires the generation gone.
    fn finish(&self, job: IndexJobId, size: u64) {
        for _ in 0..MAX_SEGMENTS {
            if self.run(job, size).unwrap() == Completed {
                self.assert_holds(&[]);
                assert_eq!(self.position(), None);
                assert_eq!(self.status(job), JobStatus::Removed);
                return;
            }
        }
        panic!("cleanup did not finish in {MAX_SEGMENTS} segments");
    }

    fn status(&self, job: IndexJobId) -> JobStatus {
        let view = self.db().snapshot_read().unwrap();
        view.index_job(job.get()).unwrap().unwrap().status
    }

    fn catalog(&self) -> CatalogRow {
        let view = self.db().snapshot_read().unwrap();
        view.index_catalog(self.index.get(), self.generation.get())
            .unwrap()
            .unwrap()
    }

    fn assert_lane_free(&self) {
        let deadline = Deadline::after(Duration::from_secs(5));
        self.db()
            .begin_write_controlled(&CancellationToken::new(), Some(deadline))
            .unwrap()
            .rollback();
    }
}

/// Four values of three entries each.
fn twelve() -> Vec<(i64, u64)> {
    runs(&[(1, 3), (2, 3), (3, 3), (4, 3)])
}

/// Cleans the first four entries of [`twelve`], leaving a position inside the second value.
fn partly_cleaned(tag: &str) -> Store {
    let s = store(tag, WriteLimits::default(), &twelve());
    assert_eq!(s.step(4).unwrap(), Progressed);
    s.assert_holds(&twelve()[4..]);
    assert_eq!(s.position(), Some(s.key(twelve()[3])));
    s
}

/// The next segment of four removes the four lowest of `live`, which does not end the cleanup.
fn assert_next_four(s: &Store, mut live: Vec<(i64, u64)>) {
    live.sort_unstable();
    s.assert_holds(&live);
    assert_eq!(s.step(4).unwrap(), Progressed);
    s.assert_holds(&live[4..]);
}

#[test]
fn an_entry_inserted_behind_the_position_is_removed_by_the_next_segment() {
    // One of the value being cleaned, and one of a value already gone.
    for (tag, late) in [("late-held", (2, 0)), ("late-earlier", (1, 100))] {
        let s = partly_cleaned(tag);
        assert!(s.key(late) < s.position().unwrap());
        let w = s.db().begin_write().unwrap();
        w.prop_index_insert(
            s.index,
            s.generation,
            &order(late.0),
            grax_core::NodeId(late.1),
        )
        .unwrap();
        w.commit().unwrap();
        assert_eq!(s.position(), None, "{tag}");

        let mut live = twelve()[4..].to_vec();
        live.push(late);
        assert_next_four(&s, live);
        s.finish(s.job, 4);
    }
}

#[test]
fn a_short_key_inserted_behind_the_position_refuses_the_next_segment() {
    let s = partly_cleaned("late-short");
    let w = s.db().begin_write().unwrap();
    w.prop_index_insert(s.index, s.generation, &[0], grax_core::NodeId(1))
        .unwrap();
    w.commit().unwrap();
    assert_eq!(s.position(), None);
    let rows = s.db().store_rows_for_test().unwrap();
    let seq = s.db().commit_seq().unwrap();
    let error = s.step(4).unwrap_err();
    assert!(matches!(error, StorageError::Corrupt(_)), "{error:?}");
    assert_eq!(s.db().store_rows_for_test().unwrap(), rows);
    assert_eq!(s.db().commit_seq().unwrap(), seq);
    s.assert_lane_free();
}

#[test]
fn a_generation_reopened_to_writes_and_dropped_again_is_cleaned_from_its_prefix() {
    let s = partly_cleaned("online-again");
    let dropping = s.catalog();
    let position = s.position().unwrap();
    let w = s.db().begin_write().unwrap();
    let online = CatalogRow {
        state: IndexState::Online,
        ..dropping.clone()
    };
    w.set_index_catalog(s.index, s.generation, &online).unwrap();
    w.set_index_definition(LABEL, PROP, s.index, s.generation)
        .unwrap();
    w.commit().unwrap();
    assert_eq!(s.position(), None);

    let props = [(PROP, Value::Int(0))].into_iter().collect();
    let node = s.db().create_node(vec![LABEL], props).unwrap();
    let late = (0, node.get());
    // The ordinary write did add an entry, and behind where the cleanup had got to.
    assert!(s.key(late) < position);
    assert!(s.stored().contains(&s.key(late)));

    let w = s.db().begin_write().unwrap();
    w.set_index_catalog(s.index, s.generation, &dropping)
        .unwrap();
    w.commit().unwrap();
    assert_eq!(s.position(), None);

    let mut live = twelve()[4..].to_vec();
    live.push(late);
    assert_next_four(&s, live);
    s.finish(s.job, 4);
}

#[test]
fn an_identity_taken_again_by_create_index_is_cleaned_from_its_prefix() {
    let plan = FaultPlan::new();
    let other = LabelId(9);
    let raw: Vec<(i64, u64)> = runs(&[(50, 3), (60, 3)])
        .into_iter()
        .map(|(value, node)| (value, node + 1000))
        .collect();
    let mut made = None;
    let owned = new_database("reuse", WriteLimits::default(), &plan, |db| {
        db.create_index(other, PROP).unwrap();
        let view = db.snapshot_read().unwrap();
        let (first, generation) = view
            .index_definition(other.get(), PROP.get())
            .unwrap()
            .unwrap();
        drop(view);
        // The identity the next registration takes, filled in by the raw setters first.
        let index = IndexId(first.get() + 1);
        let w = db.begin_write().unwrap();
        let job = w.next_index_job_id().unwrap();
        let record = JobRecord {
            kind: JobKind::Drop,
            index_id: index,
            generation,
            label: LABEL,
            prop: PROP,
            status: JobStatus::Dropping,
            error: None,
            progress: None,
        };
        w.set_index_job(job, &record).unwrap();
        let row = CatalogRow {
            state: IndexState::Dropping,
            error: None,
            watermark: None,
            job_id: Some(job),
        };
        w.set_index_catalog(index, generation, &row).unwrap();
        for &(value, node) in &raw {
            w.prop_index_insert(index, generation, &order(value), grax_core::NodeId(node))
                .unwrap();
        }
        w.commit().unwrap();
        made = Some((job, index, generation));
    });
    let (job, index, generation) = made.unwrap();
    let s = Store {
        owned,
        job,
        index,
        generation,
        plan,
    };
    assert_eq!(s.step(4).unwrap(), Progressed);
    assert_eq!(s.position(), Some(s.key(raw[3])));

    let mut live = raw[4..].to_vec();
    for value in [1, 1, 2, 2, 3, 3] {
        let props = [(PROP, Value::Int(value))].into_iter().collect();
        let node = s.db().create_node(vec![LABEL], props).unwrap();
        live.push((value, node.get()));
    }
    let build = s.db().create_index(LABEL, PROP).unwrap();
    assert_eq!(definition(s.db()), (index, generation));
    assert_eq!(s.position(), None);
    let built = (0..MAX_SEGMENTS).any(|_| s.run(build, 100).unwrap() == Completed);
    assert!(built, "the build did not finish in {MAX_SEGMENTS} segments");
    let cleanup = s.db().drop_index(LABEL, PROP).unwrap();

    live.sort_unstable();
    s.assert_holds(&live);
    assert_eq!(s.run(cleanup, 4).unwrap(), Progressed);
    s.assert_holds(&live[4..]);
    s.finish(cleanup, 4);
}

/// What one segment of a twin left and reserved.
#[derive(Debug, PartialEq)]
struct Observed {
    outcome: SegmentOutcome,
    segments: Vec<(u64, u64)>,
    staged: Vec<(&'static str, usize)>,
    rows: StoreRows,
}

/// Runs one scheduler-sized segment and reports it, without the row naming the store itself.
fn observe(s: &Store) -> Observed {
    s.db().arm_segment_log_for_test(8);
    Database::arm_staging_log_for_test(8, None);
    let outcome = s
        .db()
        .run_sized_index_job_segment_for_test(s.job, 512, &CancellationToken::new())
        .unwrap();
    s.assert_lane_free();
    let staged = Database::take_staging_log_for_test().unwrap();
    let segments = s.db().take_segment_log_for_test().unwrap();
    Observed {
        outcome,
        segments,
        staged,
        rows: s.saved(),
    }
}

#[test]
fn a_resumed_cleanup_does_and_reserves_exactly_what_a_from_start_one_does() {
    // Eleven mutations cut some lists short, and leave the last entry no room to also finish.
    let limits = limits(11, DEFAULT_BYTES);
    let entries = runs(&[(1, 3), (2, 3), (3, 1), (4, 1), (5, 1), (6, 1)]);
    let resumed = store("twin-resumed", limits, &entries);
    let mut reopened = store("twin-reopened", limits, &entries);
    let (mut cuts, mut terminal_only, mut held) = (0, 0, 0);
    let mut left = entries.len();
    for at in 0..MAX_SEGMENTS {
        reopen_with(&mut reopened.owned, limits);
        assert_eq!(reopened.position(), None);
        held += usize::from(resumed.position().is_some());
        let one = observe(&resumed);
        let other = observe(&reopened);
        assert_eq!(one, other, "segment {at}");

        let now = family(&one.rows, "prop_index").len();
        let listed = one.staged[0].1 / (resumed.key(entries[0]).len() + size_of::<Vec<u8>>());
        cuts += usize::from(left - now < listed);
        terminal_only += usize::from(left == 0);
        left = now;
        if one.outcome == Completed {
            assert_eq!(left, 0);
            assert!(cuts > 0 && terminal_only == 1 && held > 1);
            return;
        }
    }
    panic!("cleanup did not finish in {MAX_SEGMENTS} segments");
}

/// What a step about to fail has saved.
struct Before {
    rows: StoreRows,
    seq: u64,
    position: Option<Vec<u8>>,
}

impl Before {
    fn of(s: &Store) -> Self {
        Self {
            rows: s.saved(),
            seq: s.seq(),
            position: s.position(),
        }
    }

    /// The step since changed no saved row and left the position.
    fn assert_unchanged(&self, s: &Store) {
        assert_eq!(s.saved(), self.rows);
        assert_eq!(s.position(), self.position);
    }
}

/// The last step failed: nothing changed, and the segment tried again with `size` removes exactly
/// the next `size` of the `total` entries.
fn assert_retried(
    s: &Store,
    before: Before,
    live: &mut Vec<(i64, u64)>,
    total: usize,
    size: usize,
) {
    before.assert_unchanged(s);
    s.assert_saved(live, total, before.seq);
    assert_eq!(s.step(size as u64).unwrap(), Progressed);
    let removed: Vec<_> = live.drain(..size).collect();
    s.assert_saved(live, total, before.seq + 1);
    assert_eq!(s.position(), Some(s.key(removed[size - 1])));
}

#[test]
fn a_segment_that_commits_nothing_leaves_the_position_where_it_was() {
    let mut live = runs(&[(1, 4), (2, 4), (3, 4), (4, 4), (5, 4), (6, 4)]);
    let total = live.len();
    let s = store("refused", limits(14, DEFAULT_BYTES), &live);
    assert_eq!(s.step(3).unwrap(), Progressed);
    live.drain(..3);
    assert_eq!(s.position(), Some(s.key((1, 3))));

    let before = Before::of(&s);
    s.plan.arm_next_commit_failure();
    assert!(matches!(s.step(3), Err(StorageError::Io(_))));
    assert_retried(&s, before, &mut live, total, 3);

    let before = Before::of(&s);
    let refusal = s.step(8);
    assert!(
        matches!(refusal, Err(StorageError::WriteTooLarge { .. })),
        "{refusal:?}"
    );
    assert_retried(&s, before, &mut live, total, 3);

    // Room for one byte less than the first listed key.
    let before = Before::of(&s);
    let one = s.key(live[0]).len() + size_of::<Vec<u8>>();
    let governor = s.db().governor();
    let squeeze = governor
        .try_reserve(
            MemoryOwner::Query,
            governor.cap() - governor.in_use() - (one - 1),
        )
        .unwrap();
    let refusal = s.step(3);
    assert!(
        matches!(refusal, Err(StorageError::Resource(_))),
        "{refusal:?}"
    );
    drop(squeeze);
    assert_retried(&s, before, &mut live, total, 3);

    // The second walk of the list, which collects it.
    let before = Before::of(&s);
    Database::arm_staging_log_for_test(8, Some(2));
    let refusal = s.step(3);
    assert!(
        matches!(&refusal, Err(StorageError::Corrupt(text)) if text == "forced scan error"),
        "{refusal:?}"
    );
    Database::arm_staging_log_for_test(8, None);
    assert_retried(&s, before, &mut live, total, 3);
    s.finish(s.job, 3);
}

/// A store that took the same segments of `sizes` with no failure.
fn unfailed(tag: &str, entries: &[(i64, u64)], sizes: &[u64]) -> Store {
    let s = store(tag, WriteLimits::default(), entries);
    for &size in sizes {
        s.step(size).unwrap();
    }
    s
}

#[test]
fn a_commit_that_applies_and_reports_failure_leaves_the_position_and_loses_no_entry() {
    let entries = twelve();
    let s = store("unknown", WriteLimits::default(), &entries);
    assert_eq!(s.step(3).unwrap(), Progressed);
    let position = s.key(entries[2]);
    assert_eq!(s.position().as_ref(), Some(&position));

    let seq = s.seq();
    s.plan.arm_after_commit_failure();
    assert!(matches!(s.step(3), Err(StorageError::Io(_))));
    s.assert_saved(&entries[6..], 12, seq + 1);
    assert_eq!(s.position(), Some(position));
    let twin = unfailed("unknown-twin", &entries, &[3, 3]);
    assert_eq!(s.saved(), twin.saved());

    assert_eq!(s.step(3).unwrap(), Progressed);
    s.assert_saved(&entries[9..], 12, seq + 2);
    assert_eq!(s.position(), Some(s.key(entries[8])));
    s.finish(s.job, 3);
    twin.finish(twin.job, 3);
    assert_eq!(s.saved(), twin.saved());
}

#[test]
fn a_finishing_segment_whose_commit_changes_nothing_keeps_its_position() {
    let entries = runs(&[(1, 2), (2, 2)]);
    let s = store("end-refused", WriteLimits::default(), &entries);
    assert_eq!(s.step(2).unwrap(), Progressed);
    assert_eq!(s.position(), Some(s.key(entries[1])));

    let before = Before::of(&s);
    s.plan.arm_next_commit_failure();
    assert!(matches!(s.step(10), Err(StorageError::Io(_))));
    before.assert_unchanged(&s);
    s.assert_saved(&entries[2..], 4, before.seq);

    assert_eq!(s.step(10).unwrap(), Completed);
    s.assert_saved(&[], 4, before.seq + 1);
    assert_eq!(s.position(), None);
}

#[test]
fn a_finishing_segment_of_unknown_outcome_drops_its_position() {
    let entries = runs(&[(1, 2), (2, 2)]);
    let s = store("end-applied", WriteLimits::default(), &entries);
    assert_eq!(s.step(2).unwrap(), Progressed);
    assert_eq!(s.position(), Some(s.key(entries[1])));

    let seq = s.seq();
    s.plan.arm_after_commit_failure();
    assert!(matches!(s.step(10), Err(StorageError::Io(_))));
    assert_eq!(s.position(), None);
    s.assert_saved(&[], 4, seq + 1);
    let twin = unfailed("end-applied-twin", &entries, &[2, 10]);
    assert_eq!(s.saved(), twin.saved());
}

/// One of many generations being cleaned up in a shared database.
struct One {
    label: LabelId,
    job: IndexJobId,
    index: IndexId,
    generation: Generation,
    removed: usize,
}

impl One {
    fn key(&self, (value, node): (i64, u64)) -> Vec<u8> {
        tables::k_prop_index(self.index.get(), self.generation.get(), &order(value), node)
    }

    /// The catalog row, job row and counts after `removed` of `entries`.
    fn assert_saved(&self, db: &Database, entries: &[(i64, u64)]) {
        let live = &entries[self.removed..];
        let done = live.is_empty();
        let progress = (self.removed > 0).then_some(self.removed as u64);
        let (index, generation) = (self.index.get(), self.generation.get());
        let view = db.snapshot_read().unwrap();
        let values: BTreeSet<_> = live.iter().map(|e| e.0).collect();
        assert_eq!(
            (
                view.index_entry_count(index, generation).unwrap(),
                view.index_distinct_count(index, generation).unwrap(),
            ),
            (live.len() as u64, values.len() as u64)
        );
        let catalog = CatalogRow {
            state: IndexState::Dropping,
            error: None,
            watermark: progress,
            job_id: Some(self.job),
        };
        assert_eq!(
            view.index_catalog(index, generation).unwrap(),
            (!done).then_some(catalog)
        );
        let status = if done {
            JobStatus::Removed
        } else {
            JobStatus::Dropping
        };
        let job = JobRecord {
            kind: JobKind::Drop,
            index_id: self.index,
            generation: self.generation,
            label: self.label,
            prop: PROP,
            status,
            error: None,
            progress,
        };
        assert_eq!(view.index_job(self.job.get()).unwrap(), Some(job));
    }
}

/// A database holding `count` dropped indexes of `entries` each.
fn many(tag: &str, count: u32, entries: &[(i64, u64)]) -> (Owned, Vec<One>) {
    let mut made = Vec::new();
    let owned = new_database(tag, WriteLimits::default(), &FaultPlan::new(), |db| {
        for label in (100..100 + count).map(LabelId) {
            db.create_index(label, PROP).unwrap();
            let view = db.snapshot_read().unwrap();
            let (index, generation) = view
                .index_definition(label.get(), PROP.get())
                .unwrap()
                .unwrap();
            drop(view);
            let job = db.drop_index(label, PROP).unwrap();
            let w = db.begin_write().unwrap();
            for &(value, node) in entries {
                w.prop_index_insert(index, generation, &order(value), grax_core::NodeId(node))
                    .unwrap();
            }
            w.commit().unwrap();
            made.push(One {
                label,
                job,
                index,
                generation,
                removed: 0,
            });
        }
    });
    (owned, made)
}

/// One segment of `all[at]`, then every generation's rows, and every position held: exactly those
/// of `holding`, each on the last entry its generation had removed.
fn clean_one(
    db: &Database,
    all: &mut [One],
    entries: &[(i64, u64)],
    (at, size): (usize, usize),
    holding: &[usize],
) {
    let left = entries.len() - all[at].removed;
    let outcome = db.run_index_job_segment(all[at].job, size as u64).unwrap();
    let deadline = Deadline::after(Duration::from_secs(5));
    db.begin_write_controlled(&CancellationToken::new(), Some(deadline))
        .unwrap()
        .rollback();
    assert_eq!(outcome, if size < left { Progressed } else { Completed });
    all[at].removed += size.min(left);

    let live: BTreeSet<_> = all
        .iter()
        .flat_map(|one| entries[one.removed..].iter().map(|&e| one.key(e)))
        .collect();
    let rows = db.store_rows_for_test().unwrap();
    let stored: Vec<_> = family(&rows, "prop_index")
        .iter()
        .map(|row| row.0.clone())
        .collect();
    assert_eq!(stored, live.into_iter().collect::<Vec<_>>());
    for (ordinal, one) in all.iter().enumerate() {
        one.assert_saved(db, entries);
        let position = holding
            .contains(&ordinal)
            .then(|| one.key(entries[one.removed - 1]));
        assert_eq!(
            db.resume_position_for_test(one.index, one.generation),
            position,
            "generation {ordinal}"
        );
    }
}

#[test]
fn only_the_sixty_four_most_recently_advanced_generations_keep_a_position() {
    const GENERATIONS: usize = 65;
    let entries = runs(&[(1, 2), (2, 2)]);
    let (owned, mut all) = many("many", GENERATIONS as u32, &entries);
    let db = owned.handle();

    // The sixty-fifth pushes out the first.
    for at in 0..GENERATIONS {
        let holding: Vec<_> = (at.saturating_sub(63)..=at).collect();
        clean_one(db, &mut all, &entries, (at, 2), &holding);
    }
    // The second, oldest now, advances again; the first then starts from its prefix and takes the
    // place of the third.
    let mut holding: Vec<_> = (1..GENERATIONS).collect();
    clean_one(db, &mut all, &entries, (1, 1), &holding);
    holding.retain(|&at| at != 2);
    holding.push(0);
    clean_one(db, &mut all, &entries, (0, 1), &holding);
    // A finished generation leaves room, so the third gets a position again at no one's cost.
    holding.retain(|&at| at != 0);
    clean_one(db, &mut all, &entries, (0, 1), &holding);
    holding.push(2);
    clean_one(db, &mut all, &entries, (2, 1), &holding);
    for at in 1..GENERATIONS {
        holding.retain(|&held| held != at);
        let size = entries.len() - all[at].removed;
        clean_one(db, &mut all, &entries, (at, size), &holding);
    }

    // The same database cleaned one generation at a time, never holding more than none.
    let (twin, mut whole) = many("many-twin", GENERATIONS as u32, &entries);
    for at in 0..GENERATIONS {
        clean_one(
            twin.handle(),
            &mut whole,
            &entries,
            (at, entries.len()),
            &[],
        );
    }
    let rows = |db: &Database| db.store_rows_for_test().unwrap();
    assert_rows_match(&rows(db), &rows(twin.handle()), "after eviction");
}
