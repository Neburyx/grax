//! A cleanup that resumes after the last removed key: what its scans step over, and that a
//! position with entries behind it never lets a generation finish. Every segment commits.

use std::{mem::size_of, time::Duration};

use super::same_value::{cleaning, int, runs, Cleaning};
use super::*;
use crate::kv::deleted_entries_skipped;

impl Cleaning {
    fn position(&self) -> Option<Vec<u8>> {
        self.db()
            .resume_position_for_test(self.index, self.generation)
    }

    fn plant(&self, key: Vec<u8>) {
        self.db()
            .plant_resume_position_for_test(self.index, self.generation, key);
    }

    /// One segment, after which the write lane must be free.
    fn run(&self, size: u64) -> SegmentOutcome {
        let outcome = self.db().run_index_job_segment(self.f.job, size).unwrap();
        let deadline = Deadline::after(Duration::from_secs(5));
        self.db()
            .begin_write_controlled(&CancellationToken::new(), Some(deadline))
            .unwrap()
            .rollback();
        outcome
    }

    fn prefix(&self) -> Vec<u8> {
        k_gen(self.index.get(), self.generation.get()).to_vec()
    }

    /// The raw `prop_index` rows.
    fn stored(&self) -> Vec<Vec<u8>> {
        let rows = self.db().store_rows_for_test().unwrap();
        let (_, stored) = rows
            .into_iter()
            .find(|(family, _)| *family == "prop_index")
            .unwrap();
        stored.into_iter().map(|row| row.0).collect()
    }

    /// The generation is finished: no entry, no catalog row and no position, and the job says so.
    fn assert_removed(&self) {
        assert_eq!(self.stored(), Vec::<Vec<u8>>::new());
        let view = self.db().snapshot_read().unwrap();
        let catalog = view.index_catalog(self.index.get(), self.generation.get());
        assert_eq!(catalog.unwrap(), None);
        let job = view.index_job(self.f.job.get()).unwrap().unwrap();
        assert_eq!(
            (job.status, job.progress),
            (JobStatus::Removed, Some(self.entries.len() as u64))
        );
        assert_eq!(self.position(), None);
    }

    /// The `JobStaging` bytes a list of these entries reserves.
    fn list_bytes(&self, range: std::ops::Range<usize>) -> usize {
        self.keys(range)
            .iter()
            .map(|key| key.len() + size_of::<Vec<u8>>())
            .sum()
    }
}

/// The first live key at or after `prefix`, and the deleted entries stepped over to reach it.
fn first_live(db: &Database, prefix: &[u8]) -> (Option<Vec<u8>>, u64) {
    let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
    let tables = w.session().mutation_batch().unwrap();
    deleted_entries_skipped(|| {
        let mut cursor = tables
            .traverse(
                CfId::PropIndex,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(prefix)),
                    end: TraversalBound::Unbounded,
                },
            )
            .unwrap();
        cursor.next_entry().unwrap().map(|e| e.key().to_vec())
    })
}

#[test]
fn a_resumed_segment_steps_over_a_fixed_number_of_deletions_however_many_came_before() {
    const ENTRIES: usize = 650;
    const SIZE: usize = 64;
    let one_value = runs(&[(7, ENTRIES as u64)]);
    let all_distinct: Vec<_> = (0..ENTRIES).map(|i| (int(i as i64), i as u64)).collect();
    for (tag, rows) in [("flat-one", one_value), ("flat-distinct", all_distinct)] {
        let c = cleaning(tag, &rows);
        let mut removed = 0;
        for _ in 0..ENTRIES / SIZE {
            let (outcome, skipped) = deleted_entries_skipped(|| c.run(SIZE as u64));
            assert_eq!(outcome, SegmentOutcome::Progressed, "{tag}");
            assert!(
                skipped <= 8,
                "{tag}: after {removed} removals the segment stepped over {skipped}"
            );
            removed += SIZE;
            c.assert_left(removed);
            assert_eq!(
                c.position(),
                Some(c.entries[removed - 1].1.clone()),
                "{tag}"
            );
        }
        // The deletions were still there to be stepped over.
        let (found, skipped) = first_live(c.db(), &c.prefix());
        assert_eq!(found, Some(c.entries[removed].1.clone()), "{tag}");
        assert!(skipped >= removed as u64, "{tag}: only {skipped} to see");

        let last = c.run(SIZE as u64);
        assert_eq!(last, SegmentOutcome::Completed, "{tag}");
        c.assert_removed();
    }
}

#[test]
fn a_resumed_list_with_entries_behind_it_starts_over_holding_one_list_at_a_time() {
    let c = cleaning("behind-suffix", &runs(&[(1, 2), (2, 2), (3, 2)]));
    c.plant(c.entries[2].1.clone());
    Database::arm_staging_log_for_test(8, None);
    let outcome = c.run(512);
    assert_eq!(outcome, SegmentOutcome::Completed);
    // The second list's figure is its own: the first was released before it was reserved.
    assert_eq!(
        Database::take_staging_log_for_test(),
        Some(vec![
            ("keys", c.list_bytes(3..6)),
            ("keys", c.list_bytes(0..6))
        ])
    );
    c.assert_removed();
}

#[test]
fn a_position_on_the_first_live_entry_does_not_leave_it_behind() {
    let c = cleaning("behind-end", &runs(&[(1, 2), (2, 2), (3, 2)]));
    assert_eq!(c.run(2), SegmentOutcome::Progressed);
    c.assert_left(2);
    c.plant(c.entries[2].1.clone());
    assert_eq!(c.run(512), SegmentOutcome::Completed);
    c.assert_removed();
}

#[test]
#[should_panic(expected = "a key of its own generation")]
fn a_position_from_another_generation_cannot_be_planted() {
    let c = cleaning("foreign", &runs(&[(1, 2)]));
    let other = c.generation.get() + 1;
    c.plant(k_prop_index(c.index.get(), other, &int(1), 1));
}

#[test]
fn a_position_past_every_entry_does_not_finish_the_generation_early() {
    let c = cleaning("behind-all", &runs(&[(1, 2), (2, 2), (3, 2)]));
    c.plant(k_prop_index(
        c.index.get(),
        c.generation.get(),
        &int(3),
        u64::MAX,
    ));
    Database::arm_staging_log_for_test(8, None);
    // A segment that takes only part of the list, so that a second one shows where it got to.
    let outcome = c.run(4);
    assert_eq!(outcome, SegmentOutcome::Progressed);
    assert_eq!(
        Database::take_staging_log_for_test(),
        Some(vec![("keys", 0), ("keys", c.list_bytes(0..4))])
    );
    c.assert_left(4);
    assert_eq!(c.position(), Some(c.entries[3].1.clone()));
    let outcome = c.run(4);
    assert_eq!(outcome, SegmentOutcome::Completed);
    c.assert_removed();
}

/// Sets a long retained error on the generation's catalog row, so that recording progress is far
/// dearer than finishing, and returns byte limits under which finishing `whole` entries with the
/// closing rows just fits, while a segment with more than that removes one and records it.
fn limits_that_remove_one_of_more_than(c: &Cleaning, whole: u64) -> WriteLimits {
    let db = c.db();
    let reserves = || reserves_of(db, c.f.job, true);
    let key = c.entries[0].1.len() as u64;
    assert!(c.entries.iter().all(|e| e.1.len() as u64 == key));
    // An entry of its own value writes its key, its value's count (as long), the entry count and
    // the distinct count.
    let entry = 2 * key + 16;
    let limit = whole * entry + reserves()[1].1 + 4;
    // The reserve for recording progress is to take all of the limit but one entry.
    let error = "e".repeat((limit - entry - reserves()[0].1 - 4) as usize);
    let view = db.snapshot_read().unwrap();
    let mut row = view
        .index_catalog(c.index.get(), c.generation.get())
        .unwrap()
        .unwrap();
    drop(view);
    row.error = Some(error);
    let w = db.begin_write().unwrap();
    w.set_index_catalog(c.index, c.generation, &row).unwrap();
    w.commit().unwrap();
    let recording = reserves()[0].1;
    assert!(recording <= limit - entry && recording + 2 * entry - 8 > limit);
    WriteLimits {
        max_write_bytes: limit,
        ..WriteLimits::default()
    }
}

#[test]
fn a_cut_list_looks_behind_the_position_only_once_it_reaches_the_end() {
    const ENTRIES: usize = 20;
    let rows: Vec<_> = (0..ENTRIES)
        .map(|i| (int(1000 + i as i64), i as u64))
        .collect();
    let c = cleaning("behind-cut", &rows);
    let limits = limits_that_remove_one_of_more_than(&c, 17);
    c.plant(c.entries[1].1.clone());

    // Entries 0 and 1 are behind the position. The first segment lists the eighteen past it,
    // which is one too many to finish, so it takes one. The seventeen then left can finish, but
    // the look behind the position sends the segment back to the prefix, where nineteen are one
    // entry again; so does the next; and then the last seventeen go.
    let segments: [(Vec<usize>, bool); 4] = [
        (vec![2], false),
        (vec![0], true),
        (vec![1], false),
        ((3..ENTRIES).collect(), true),
    ];
    let mut left = c.keys(0..ENTRIES);
    let walk = (CfId::PropIndex, Start::Included(c.prefix()));
    for (at, (next, from_prefix)) in segments.iter().enumerate() {
        let segment = c.segment_from(&c.db().core.resume, 512, Some(limits));
        let keys: Vec<_> = next.iter().map(|i| c.entries[*i].1.clone()).collect();
        assert_eq!(segment.removed(), keys, "segment {at}");
        left.retain(|key| !keys.contains(key));
        assert_eq!(c.stored(), left, "segment {at}");
        assert_eq!(
            segment.opened().contains(&walk),
            *from_prefix,
            "segment {at}"
        );
        assert_eq!(
            segment.outcome == SegmentOutcome::Completed,
            at + 1 == segments.len(),
            "segment {at}"
        );
    }
    c.assert_removed();
}

/// Closes the database under test and opens it again.
fn reopen(c: &mut Cleaning) {
    let path = c.f.owned.borrow().path().to_owned();
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("spare").unwrap());
    let mut spare = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).unwrap();
    std::mem::swap(c.f.owned.handle_mut(), spare.handle_mut());
    drop(spare);
    *c.f.owned.handle_mut() = Database::open(&path).unwrap();
}

/// The first `removed` entries are gone, in commits ending at `seq`: the entries, counts, catalog
/// row, job row and commit sequence say exactly that.
fn assert_saved(c: &Cleaning, removed: usize, seq: u64) {
    c.assert_left(removed);
    let view = c.db().snapshot_read().unwrap();
    assert_eq!(view.commit_seq().unwrap(), seq);
    let catalog = CatalogRow {
        state: IndexState::Dropping,
        error: None,
        watermark: Some(removed as u64),
        job_id: Some(c.f.job),
    };
    let row = view.index_catalog(c.index.get(), c.generation.get());
    assert_eq!(row.unwrap(), Some(catalog));
    let job = JobRecord {
        kind: JobKind::Drop,
        index_id: c.index,
        generation: c.generation,
        label: LABEL,
        prop: PROP,
        status: JobStatus::Dropping,
        error: None,
        progress: Some(removed as u64),
    };
    assert_eq!(view.index_job(c.f.job.get()).unwrap(), Some(job));
}

type Saved = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// Every saved row but the one naming the store itself.
fn saved(c: &Cleaning) -> Saved {
    let mut rows = c.db().store_rows_for_test().unwrap();
    let mut identities = 0;
    for (name, family) in &mut rows {
        if *name == "meta" {
            let before = family.len();
            family.retain(|(key, _)| key.as_slice() != crate::tables::M_UUID.as_bytes());
            identities += before - family.len();
        }
    }
    assert_eq!(identities, 1);
    rows
}

#[test]
fn a_reopened_cleanup_starts_at_the_prefix_and_ends_where_an_uninterrupted_one_does() {
    let rows = runs(&[(1, 4), (2, 4), (3, 4)]);
    // Inside the second value's run, and at the first one's end.
    for cut in [6, 4] {
        let mut c = cleaning("lost", &rows);
        let twin = cleaning("lost-twin", &rows);
        assert_eq!(c.run(cut as u64), SegmentOutcome::Progressed);
        assert_eq!(twin.run(cut as u64), SegmentOutcome::Progressed);
        assert_eq!(c.position(), Some(c.entries[cut - 1].1.clone()));
        let seq = c.db().commit_seq().unwrap();
        reopen(&mut c);
        assert_eq!(c.position(), None, "cut {cut}");
        assert_saved(&c, cut, seq);

        // Without a position both list walks start at the prefix, and with the one that segment
        // leaves they start after it.
        let mut from = Start::Included(c.prefix());
        for (at, end) in [(cut, cut + 2), (cut + 2, cut + 4)] {
            let segment = c.segment_from(&c.db().core.resume, 2, None);
            assert_eq!(
                segment.opened()[..2],
                [(CfId::PropIndex, from.clone()), (CfId::PropIndex, from)],
                "cut {cut}, from entry {at}"
            );
            assert_eq!(segment.removed(), c.keys(at..end));
            assert_eq!(c.position(), Some(c.entries[end - 1].1.clone()));
            assert_saved(&c, end, seq + (end - cut) as u64 / 2);
            assert_eq!(twin.run(2), SegmentOutcome::Progressed);
            assert_eq!(saved(&c), saved(&twin), "cut {cut}, from entry {at}");
            from = Start::Excluded(c.entries[end - 1].1.clone());
        }
        assert_eq!(c.run(512), SegmentOutcome::Completed);
        assert_eq!(twin.run(512), SegmentOutcome::Completed);
        c.assert_removed();
        twin.assert_removed();
        assert_eq!(saved(&c), saved(&twin), "cut {cut}");
    }
}

#[test]
fn a_key_longer_than_an_encoded_value_gives_is_not_kept_as_the_position() {
    // Order keys of the longest an encoded value can have, and of one byte more.
    let longest = crate::order_key::MAX_INDEX_KEY_BYTES;
    let orders = [
        vec![0x10; 2],
        vec![0x20; longest],
        vec![0x30; longest + 1],
        vec![0x40; 2],
        vec![0x50; 2],
    ];
    let rows: Vec<_> = orders.into_iter().zip(1..).collect();
    let c = cleaning("over-length", &rows);
    // The entry each segment's position is left on.
    for (at, held) in [0, 1, 1, 3].into_iter().enumerate() {
        assert_eq!(c.run(1), SegmentOutcome::Progressed, "segment {at}");
        c.assert_left(at + 1);
        assert_eq!(
            c.position(),
            Some(c.entries[held].1.clone()),
            "segment {at}"
        );
    }
    assert_eq!(c.run(1), SegmentOutcome::Completed);
    c.assert_removed();
}
