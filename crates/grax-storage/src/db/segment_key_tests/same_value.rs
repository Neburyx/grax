//! A cleanup over values with several entries: what its scans open and step over, and what it leaves
//! in the statistics. Every segment here commits, and expected values come from the rows each test
//! wrote.

use std::{collections::BTreeSet, time::Duration};

use grax_core::{CancellationToken, Deadline};

use super::*;
use crate::kv::deleted_entries_skipped;

/// No cleanup here needs more segments than this.
const MAX_SEGMENTS: usize = 700;

/// A generation being cleaned up, holding exactly the rows a test wrote.
pub(super) struct Cleaning {
    pub(super) f: Fixture,
    pub(super) index: IndexId,
    pub(super) generation: Generation,
    /// Each entry's order key and `prop_index` key, in key order.
    pub(super) entries: Vec<(Vec<u8>, Vec<u8>)>,
    /// The distinct count before any removal.
    distinct: u64,
}

pub(super) fn int(value: i64) -> Vec<u8> {
    order_key::encode(&Value::Int(value)).unwrap()
}

/// Entries for `(value, how many nodes hold it)`, node ids ascending across the values.
pub(super) fn runs(counts: &[(i64, u64)]) -> Vec<(Vec<u8>, u64)> {
    let mut node = 0;
    let mut out = Vec::new();
    for &(value, count) in counts {
        for _ in 0..count {
            node += 1;
            out.push((int(value), node));
        }
    }
    out
}

/// The value's lowest and highest possible keys.
fn value_range(index: IndexId, generation: Generation, order: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let at = |node| k_prop_index(index.get(), generation.get(), order, node);
    (at(0), at(u64::MAX))
}

/// Inserts `rows` in the order given. The statistic counts a row as a new value when no earlier
/// key lies in its value's range, which is the range a removal later looks in.
pub(super) fn cleaning(tag: &str, rows: &[(Vec<u8>, u64)]) -> Cleaning {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut made = None;
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        db.create_index(LABEL, PROP)?;
        let (index, generation) = db
            .snapshot_read()?
            .index_definition(LABEL.get(), PROP.get())?
            .unwrap();
        let job = db.drop_index(LABEL, PROP)?;
        let w = db.begin_write()?;
        for (order, node) in rows {
            w.prop_index_insert(index, generation, order, NodeId(*node))?;
        }
        w.commit()?;
        made = Some((index, generation, job));
        Ok::<Database, StorageError>(db)
    })
    .unwrap();
    let (index, generation, job) = made.unwrap();
    let mut present = BTreeSet::new();
    let mut distinct = 0;
    let mut entries = Vec::new();
    for (order, node) in rows {
        let (lo, hi) = value_range(index, generation, order);
        distinct += u64::from(present.range(lo..=hi).next().is_none());
        let key = k_prop_index(index.get(), generation.get(), order, *node);
        assert!(present.insert(key.clone()), "the fixture repeats a row");
        entries.push((order.clone(), key));
    }
    entries.sort_by(|a, b| a.1.cmp(&b.1));
    Cleaning {
        f: Fixture { owned, job },
        index,
        generation,
        entries,
        distinct,
    }
}

impl Cleaning {
    pub(super) fn db(&self) -> &Database {
        self.f.owned.handle()
    }

    pub(super) fn keys(&self, range: std::ops::Range<usize>) -> Vec<Vec<u8>> {
        self.entries[range].iter().map(|e| e.1.clone()).collect()
    }

    /// Whether the entry at `at` is the last of its value in removal order. Only for encoded
    /// values, whose entries are adjacent.
    fn ends_value(&self, at: usize) -> bool {
        self.entries
            .get(at + 1)
            .is_none_or(|next| next.0 != self.entries[at].0)
    }

    /// The distinct count after the first `removed` entries, removed one at a time: it drops when
    /// no remaining key lies in the removed value's range.
    fn distinct_after(&self, removed: usize) -> u64 {
        let mut present: BTreeSet<_> = self.entries.iter().map(|e| e.1.clone()).collect();
        let mut distinct = self.distinct;
        for (order, key) in &self.entries[..removed] {
            present.remove(key);
            let (lo, hi) = value_range(self.index, self.generation, order);
            if present.range(lo..=hi).next().is_none() {
                distinct = distinct.saturating_sub(1);
            }
        }
        distinct
    }

    /// The store holds exactly the entries past the first `removed`, with matching statistics.
    pub(super) fn assert_left(&self, removed: usize) {
        let rows = self.db().store_rows_for_test().unwrap();
        let (_, stored) = rows
            .into_iter()
            .find(|(family, _)| *family == "prop_index")
            .unwrap();
        let expected: Vec<_> = self
            .keys(removed..self.entries.len())
            .into_iter()
            .map(|key| (key, Vec::new()))
            .collect();
        assert_eq!(stored, expected, "after {removed} removals");
        let view = self.db().snapshot_read().unwrap();
        let (index, generation) = (self.index.get(), self.generation.get());
        assert_eq!(
            (
                view.index_entry_count(index, generation).unwrap(),
                view.index_distinct_count(index, generation).unwrap(),
            ),
            (expected.len() as u64, self.distinct_after(removed)),
            "after {removed} removals"
        );
    }

    /// Runs one segment from the generation's prefix; see [`Self::segment_from`].
    fn segment(&self, size: u64, limits: Option<WriteLimits>) -> Segment {
        self.segment_from(&ResumePositions::default(), size, limits)
    }

    /// Runs one segment over the probe and commits it, resuming by `positions`; sized under
    /// `limits` if given.
    pub(super) fn segment_from(
        &self,
        positions: &ResumePositions,
        size: u64,
        limits: Option<WriteLimits>,
    ) -> Segment {
        let db = self.db();
        let job = self.f.job;
        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let session = w.session();
        let (record, row) = active(session, job, true);
        let mut budget = limits.map_or_else(|| SegmentBudget::new(w.limits), SegmentBudget::sized);
        let mut resume = Resume::new(positions);
        let (outcome, events, skipped) = {
            let mut tables = session.mutation_batch().unwrap();
            let mut probe = Probe::over(&mut tables, CfId::PropIndex);
            let (outcome, skipped) = deleted_entries_skipped(|| {
                run_drop_segment(
                    &mut probe,
                    &row,
                    job.get(),
                    &record,
                    size,
                    &mut budget,
                    &mut resume,
                )
            });
            (outcome.unwrap(), probe.events(), skipped)
        };
        let accounted = budget.totals();
        w.commit().unwrap();
        resume.settle(Ok(()));
        // A lane left held would fail this bounded acquisition.
        db.begin_write_controlled(
            &CancellationToken::new(),
            Some(Deadline::after(Duration::from_secs(5))),
        )
        .unwrap()
        .rollback();
        Segment {
            outcome,
            events,
            skipped,
            accounted,
            record,
        }
    }
}

pub(super) struct Segment {
    pub(super) outcome: SegmentOutcome,
    events: Vec<Event>,
    skipped: u64,
    accounted: (u64, u64),
    /// The job record as the segment found it.
    record: JobRecord,
}

impl Segment {
    pub(super) fn removed(&self) -> Vec<Vec<u8>> {
        self.events
            .iter()
            .filter_map(|event| match event {
                Event::Wrote(CfId::PropIndex, key, true) => Some(key.clone()),
                _ => None,
            })
            .collect()
    }

    pub(super) fn opened(&self) -> Vec<(CfId, Start)> {
        self.events
            .iter()
            .filter_map(|event| match event {
                Event::Opened(family, start) => Some((*family, start.clone())),
                _ => None,
            })
            .collect()
    }

    /// For each distinct-statistic write made while removing entries, the key removed last before
    /// it; and how many such writes the removal of the generation's rows made.
    fn distinct_writes(&self) -> (Vec<Vec<u8>>, usize) {
        let (mut last, mut after, mut finishing, mut terminal) = (None, Vec::new(), false, 0);
        for event in &self.events {
            match event {
                Event::Wrote(CfId::PropIndex, key, true) => last = Some(key.clone()),
                Event::Wrote(CfId::IndexCatalog, _, true) => finishing = true,
                Event::Wrote(CfId::StatIndexDistinctCount, _, _) if finishing => terminal += 1,
                Event::Wrote(CfId::StatIndexDistinctCount, _, _) => {
                    after.push(last.take().expect("a second write for one removal"));
                }
                _ => {}
            }
        }
        (after, terminal)
    }
}

/// Cleans up to the end, checking after every commit which removals wrote the distinct count and
/// what is left. Returns how many entries each segment removed.
fn clean_checked(c: &Cleaning, size: u64, limits: Option<WriteLimits>) -> Vec<usize> {
    let mut removed = 0;
    let mut sizes = Vec::new();
    for _ in 0..MAX_SEGMENTS {
        let segment = c.segment(size, limits);
        let keys = segment.removed();
        let end = removed + keys.len();
        assert_eq!(keys, c.keys(removed..end));
        let last_of_value: Vec<_> = (removed..end)
            .filter(|at| c.ends_value(*at))
            .map(|at| c.entries[at].1.clone())
            .collect();
        let completed = segment.outcome == SegmentOutcome::Completed;
        assert_eq!(
            segment.distinct_writes(),
            (last_of_value, usize::from(completed)),
            "size {size}, after {end} removals"
        );
        sizes.push(keys.len());
        removed = end;
        c.assert_left(removed);
        if completed {
            assert_eq!(removed, c.entries.len());
            return sizes;
        }
    }
    panic!("cleanup did not finish in {MAX_SEGMENTS} segments");
}

#[test]
fn the_skipped_deletion_counter_sees_the_entries_a_cleanup_walk_steps_over() {
    const REMOVED: u64 = 200;
    let f = dropping("skip-counter", &[]);
    let db = f.owned.handle();
    let (index, generation) = {
        let w = db.begin_write().unwrap();
        let view = IndexJobRead::new(w.session.as_ref().unwrap().local_read());
        let record = view.index_job(f.job.get()).unwrap().unwrap();
        (record.index_id, record.generation)
    };
    // Sorts before the fixture's three strings, so the segment removes exactly these.
    let value = order_key::encode(&Value::Int(1)).unwrap();
    let w = db.begin_write().unwrap();
    for node in 0..REMOVED {
        w.prop_index_insert(index, generation, &value, NodeId(node))
            .unwrap();
    }
    w.commit().unwrap();
    let prefix = k_gen(index.get(), generation.get());
    let first_live = || {
        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let tables = w.session().mutation_batch().unwrap();
        let (key, skipped) = crate::kv::deleted_entries_skipped(|| {
            let mut cursor = tables
                .traverse(
                    CfId::PropIndex,
                    TraversalBounds {
                        start: TraversalBound::Included(LogicalValue::Bytes(&prefix)),
                        end: TraversalBound::Unbounded,
                    },
                )
                .unwrap();
            cursor.next_entry().unwrap().map(|e| e.key().to_vec())
        });
        (key.unwrap(), skipped)
    };

    let (key, skipped) = first_live();
    assert_eq!(key, k_prop_index(index.get(), generation.get(), &value, 0));
    assert_eq!(skipped, 0, "nothing is deleted yet");

    db.run_index_job_segment(f.job, REMOVED).unwrap();
    let alpha = order_key::encode(&Value::Str("alpha".into())).unwrap();
    let (key, skipped) = first_live();
    assert_eq!(key, k_prop_index(index.get(), generation.get(), &alpha, 1));
    eprintln!("removed {REMOVED}, skipped {skipped}");
    assert!(
        (REMOVED..=REMOVED + 8).contains(&skipped),
        "removed {REMOVED}, skipped {skipped}"
    );
}

#[test]
fn each_segment_of_one_shared_value_only_walks_the_list() {
    const ENTRIES: u64 = 650;
    const SIZE: u64 = 64;
    let c = cleaning("one-value", &runs(&[(7, ENTRIES)]));
    let prefix = k_gen(c.index.get(), c.generation.get()).to_vec();
    let mut before = 0;
    for _ in 0..ENTRIES.div_ceil(SIZE) {
        let segment = c.segment(SIZE, None);
        let end = ENTRIES.min(before + SIZE);
        assert_eq!(segment.removed(), c.keys(before as usize..end as usize));
        // The list is counted and then collected from the prefix, and no removal searches.
        let walk = (CfId::PropIndex, Start::Included(prefix.clone()));
        assert_eq!(
            segment.opened(),
            vec![walk.clone(), walk],
            "after {before} removals"
        );
        assert!(
            segment.skipped <= 2 * before + 8,
            "after {before} removals the segment stepped over {}",
            segment.skipped
        );
        c.assert_left(end as usize);
        assert_eq!(segment.outcome == SegmentOutcome::Completed, end == ENTRIES);
        before = end;
    }
    assert_eq!(before, ENTRIES);

    // The deletions were still there to be stepped over.
    let w = c
        .db()
        .begin_maintenance_write_maybe_controlled(None)
        .unwrap();
    let tables = w.session().mutation_batch().unwrap();
    let (found, skipped) = deleted_entries_skipped(|| {
        let mut cursor = tables
            .traverse(
                CfId::PropIndex,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(&prefix)),
                    end: TraversalBound::Unbounded,
                },
            )
            .unwrap();
        cursor.next_entry().unwrap().is_some()
    });
    assert!(!found);
    assert!(skipped >= ENTRIES, "only {skipped} deletions left to see");
}

#[test]
fn the_distinct_count_is_written_only_by_the_removal_of_a_values_last_entry() {
    // In segments of four, the first value ends inside a segment, the second exactly at its end,
    // the third crosses two boundaries.
    let values = [(1, 2), (2, 2), (3, 6), (4, 1), (5, 3)];
    for size in [1u64, 3, 4, 5, 14] {
        let c = cleaning(&format!("distinct-{size}"), &runs(&values));
        assert_eq!(c.distinct, 5);
        let sizes = clean_checked(&c, size, None);
        assert_eq!(sizes.iter().sum::<usize>(), 14, "size {size}");
    }
}

#[test]
fn the_distinct_count_stays_exact_when_a_cap_cuts_the_list() {
    let (mut inside, mut at_an_end) = (0, 0);
    for cap in 6u64..=12 {
        let c = cleaning(
            &format!("cut-{cap}"),
            &runs(&[(1, 3), (2, 3), (3, 1), (4, 1)]),
        );
        let limits = WriteLimits {
            max_write_mutations: cap,
            ..WriteLimits::default()
        };
        let sizes = clean_checked(&c, 512, Some(limits));
        let mut removed = 0;
        for size in sizes {
            removed += size;
            if size > 0 && removed < c.entries.len() {
                if c.ends_value(removed - 1) {
                    at_an_end += 1;
                } else {
                    inside += 1;
                }
            }
        }
    }
    assert!(inside > 0 && at_an_end > 0, "{inside} {at_an_end}");
}

#[test]
fn overlapping_raw_keys_count_as_a_check_of_the_whole_value_would() {
    // The second order key extends the first, and its entry sorts between the first's two.
    let rows = [
        (vec![0x10, 0x10], 1),
        (vec![0x10, 0x10], 0x0200_0000_0000_0000),
        (vec![0x10, 0x10, 0x01], 7),
        (vec![0x20, 0x00], 3),
    ];
    for size in 1u64..=4 {
        let c = cleaning(&format!("overlap-{size}"), &rows);
        let order: Vec<_> = c.entries.iter().map(|e| e.0.clone()).collect();
        assert_eq!(
            order,
            vec![
                rows[0].0.clone(),
                rows[2].0.clone(),
                rows[1].0.clone(),
                rows[3].0.clone()
            ]
        );
        // The longer key was inserted after both shorter ones and counted as a value of its own.
        assert_eq!(c.distinct, 3);
        let mut removed = 0;
        let mut outcome = SegmentOutcome::Progressed;
        for _ in 0..MAX_SEGMENTS {
            let segment = c.segment(size, None);
            removed += segment.removed().len();
            c.assert_left(removed);
            outcome = segment.outcome;
            if outcome == SegmentOutcome::Completed {
                break;
            }
        }
        assert_eq!(
            (outcome, removed),
            (SegmentOutcome::Completed, rows.len()),
            "size {size}"
        );
    }
}

/// The catalog and job rows a segment writes to record `removed` entries, in bytes.
fn progress_rows(c: &Cleaning, record: &JobRecord, removed: usize) -> u64 {
    let catalog = CatalogRow {
        state: IndexState::Dropping,
        error: None,
        watermark: Some(removed as u64),
        job_id: Some(c.f.job),
    };
    let job = JobRecord {
        progress: Some(removed as u64),
        ..record.clone()
    };
    8 + encode(&catalog).unwrap().len() as u64 + 4 + encode(&job).unwrap().len() as u64
}

/// Runs the first segment of a fresh cleanup under `limits` and checks that it removed `keep`
/// entries, finishing `ended` values, and accounted exactly for that.
fn assert_first_segment(c: &Cleaning, limits: WriteLimits, keep: usize, ended: u64) {
    let segment = c.segment(512, Some(limits));
    assert_eq!(segment.outcome, SegmentOutcome::Progressed);
    assert_eq!(segment.removed(), c.keys(0..keep), "{limits:?}");
    // A removal writes the entry, its value's count (as long) and the entry count; a value's last
    // also the distinct count; the segment then writes the catalog and job rows.
    let mutations = 3 * keep as u64 + ended + 2;
    let bytes = c.entries[..keep]
        .iter()
        .map(|e| 2 * e.1.len() as u64 + 8)
        .sum::<u64>()
        + 8 * ended
        + progress_rows(c, &segment.record, keep);
    assert_eq!(segment.accounted, (mutations, bytes), "{limits:?}");
    c.assert_left(keep);
}

/// Sets the count of `value` to one, whatever the number of its entries.
fn count_one(c: &Cleaning, value: i64) {
    let w = c
        .db()
        .begin_maintenance_write_maybe_controlled(None)
        .unwrap();
    let mut tables = w.session().mutation_batch().unwrap();
    let key = k_value_count(c.index.get(), c.generation.get(), &int(value));
    tables
        .blind_put(
            CfId::StatIndexValueCount,
            LogicalValue::Bytes(&key),
            LogicalValue::U64(1),
        )
        .unwrap();
    drop(tables);
    w.commit().unwrap();
}

#[test]
fn a_count_lower_than_its_entries_leaves_cleanup_inside_its_price() {
    let rows = runs(&[(1, 1), (2, 1), (3, 1), (4, 3), (5, 3)]);
    let limits = WriteLimits {
        max_write_mutations: 17,
        ..WriteLimits::default()
    };
    // The first entry of the value with the low count ends the segment: by the write cap, with the
    // next entry listed and cut off, and by the batch size, with the next entry only looked at.
    for by_size in [false, true] {
        let c = cleaning(&format!("low-count-{by_size}"), &rows);
        count_one(&c, 4);
        if by_size {
            let segment = c.segment(4, None);
            assert_eq!(segment.removed(), c.keys(0..4));
            c.assert_left(4);
        } else {
            assert_first_segment(&c, limits, 4, 3);
        }
        let finished = (0..MAX_SEGMENTS)
            .any(|_| c.segment(512, Some(limits)).outcome == SegmentOutcome::Completed);
        assert!(finished, "{by_size}");
    }
}

#[test]
fn a_segment_accounts_the_distinct_count_once_per_finished_value() {
    let capped = |max_write_mutations| WriteLimits {
        max_write_mutations,
        ..WriteLimits::default()
    };
    // The list is scanned for no more entries than the cap can pay at their least, and a last key
    // whose successor was not listed is priced as ending its value. Seventeen mutations hold three
    // single values and one entry of the next exactly, with one more entry listed to show that.
    for (cap, keep) in [(17, 4), (16, 3)] {
        let c = cleaning(
            &format!("inside-{cap}"),
            &runs(&[(1, 1), (2, 1), (3, 1), (4, 3), (5, 3)]),
        );
        assert_first_segment(&c, capped(cap), keep, 3);
    }
    // Seventeen mutations hold two single values and a pair exactly; one fewer stops inside it.
    let ending = runs(&[(1, 1), (2, 1), (3, 2), (4, 2)]);
    for (cap, keep, ended) in [(17, 4, 3), (16, 3, 2)] {
        let c = cleaning(&format!("at-end-{cap}"), &ending);
        assert_first_segment(&c, capped(cap), keep, ended);
    }
    // Two pairs against the byte cap, which is checked against the reserve for the rows.
    let pairs = runs(&[(1, 2), (2, 2), (3, 2)]);
    for (below, keep, ended) in [(0, 4, 2), (1, 3, 1)] {
        let c = cleaning(&format!("bytes-{below}"), &pairs);
        let reserve = reserves_of(c.db(), c.f.job, true)[0].1;
        let four: u64 = c.entries[..4]
            .iter()
            .map(|e| 2 * e.1.len() as u64 + 8)
            .sum();
        let limits = WriteLimits {
            max_write_bytes: reserve + four + 2 * 8 - below,
            ..WriteLimits::default()
        };
        assert_first_segment(&c, limits, keep, ended);
    }
}
