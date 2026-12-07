//! Profiling sinks. Operators report to a sink through a shared `&P`, so sinks use interior
//! mutability.
//!
//! Attribution convention (fixed here for every later operator): an operator calls
//! [`ProfileSink::record_row`] once per row it yields, under its own id, and
//! [`ProfileSink::record_work`] per unit of storage work. `Timed` shares its inner operator's id and
//! records only time, so rows and work are never counted twice.

use std::cell::Cell;
use std::time::{Duration, Instant};

use crate::exec::OpId;

/// Where operators report rows, work and time.
pub trait ProfileSink {
    /// One row yielded by `id`.
    fn record_row(&self, id: OpId);
    /// `units` of storage work done by `id`.
    fn record_work(&self, id: OpId, units: u64);
    /// A start time for [`ProfileSink::record_time`], or `None` when this sink does not time.
    fn now(&self) -> Option<Instant>;
    /// The time since `start` spent in `id`; `None` records nothing.
    fn record_time(&self, id: OpId, start: Option<Instant>);
}

/// The sink for an unprofiled run: every method is a no-op and no clock is read.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoProfile;

impl ProfileSink for NoProfile {
    fn record_row(&self, _id: OpId) {}

    fn record_work(&self, _id: OpId, _units: u64) {}

    fn now(&self) -> Option<Instant> {
        None
    }

    fn record_time(&self, _id: OpId, _start: Option<Instant>) {}
}

#[derive(Debug, Default)]
struct Entry {
    rows: Cell<u64>,
    work: Cell<u64>,
    time: Cell<Duration>,
}

/// The sink `PROFILE` runs with: per-operator row, work and time totals for `n_ops` operators.
///
/// An id at or past `n_ops` is ignored on record and reads zero, so a profiled run never panics
/// because of profiling. Time is the raw elapsed span: "coarse" means it includes the observer's
/// own overhead, never that it is rounded, so a real span never reads as zero.
#[derive(Debug)]
pub struct CollectProfile {
    entries: Vec<Entry>,
}

impl CollectProfile {
    /// Zeroed totals for operators `OpId(0)..OpId(n_ops)`; any other id is ignored (D-1).
    pub fn new(n_ops: usize) -> Self {
        Self {
            entries: (0..n_ops).map(|_| Entry::default()).collect(),
        }
    }

    fn entry(&self, id: OpId) -> Option<&Entry> {
        self.entries.get(usize::from(id.0))
    }

    /// The rows `id` yielded, or zero for an unknown id.
    pub fn rows_for(&self, id: OpId) -> u64 {
        self.entry(id).map_or(0, |e| e.rows.get())
    }

    /// The storage work `id` did, or zero for an unknown id.
    pub fn work_for(&self, id: OpId) -> u64 {
        self.entry(id).map_or(0, |e| e.work.get())
    }

    /// The raw time spent in `id`, or zero for an unknown id.
    pub fn time_coarse_for(&self, id: OpId) -> Duration {
        self.entry(id).map_or(Duration::ZERO, |e| e.time.get())
    }
}

impl ProfileSink for CollectProfile {
    fn record_row(&self, id: OpId) {
        if let Some(e) = self.entry(id) {
            e.rows.set(e.rows.get().saturating_add(1));
        }
    }

    fn record_work(&self, id: OpId, units: u64) {
        if let Some(e) = self.entry(id) {
            e.work.set(e.work.get().saturating_add(units));
        }
    }

    fn now(&self) -> Option<Instant> {
        Some(Instant::now())
    }

    fn record_time(&self, id: OpId, start: Option<Instant>) {
        if let (Some(e), Some(start)) = (self.entry(id), start) {
            e.time.set(e.time.get().saturating_add(start.elapsed()));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{CollectProfile, NoProfile, ProfileSink};
    use crate::exec::OpId;

    fn drive<P: ProfileSink>(sink: &P, id: OpId) -> Option<Instant> {
        sink.record_row(id);
        sink.record_work(id, 5);
        let start = sink.now();
        sink.record_time(id, start);
        start
    }

    fn totals(p: &CollectProfile, id: u16) -> (u64, u64) {
        (p.rows_for(OpId(id)), p.work_for(OpId(id)))
    }

    #[test]
    fn a_new_collector_reads_zero() {
        let p = CollectProfile::new(3);
        for id in 0..3 {
            assert_eq!(totals(&p, id), (0, 0));
            assert_eq!(p.time_coarse_for(OpId(id)), Duration::ZERO);
        }
    }

    #[test]
    fn rows_and_work_accumulate_per_id() {
        let p = CollectProfile::new(3);
        p.record_row(OpId(0));
        p.record_row(OpId(0));
        p.record_work(OpId(0), 4);
        p.record_work(OpId(2), 3);
        p.record_work(OpId(2), 4);
        assert_eq!(totals(&p, 0), (2, 4));
        assert_eq!(totals(&p, 1), (0, 0));
        assert_eq!(totals(&p, 2), (0, 7));
    }

    #[test]
    fn out_of_range_ids_are_ignored_and_read_zero() {
        let p = CollectProfile::new(2);
        let start = drive(&p, OpId(2));
        assert!(start.is_some());
        drive(&p, OpId(u16::MAX));
        assert_eq!(totals(&p, 2), (0, 0));
        assert_eq!(p.time_coarse_for(OpId(2)), Duration::ZERO);
        assert_eq!(totals(&p, 0), (0, 0));
        assert_eq!(totals(&p, 1), (0, 0));
    }

    #[test]
    fn recorded_time_is_the_raw_span() {
        let p = CollectProfile::new(1);
        let span = Duration::from_millis(2);
        let start = Instant::now().checked_sub(span).expect("clock is past 2ms");
        p.record_time(OpId(0), Some(start));
        let recorded = p.time_coarse_for(OpId(0));
        assert!(recorded >= span, "{recorded:?}");
        p.record_time(OpId(0), None);
        assert!(p.time_coarse_for(OpId(0)) == recorded);
    }

    #[test]
    fn work_saturates() {
        let p = CollectProfile::new(1);
        p.record_work(OpId(0), u64::MAX);
        p.record_work(OpId(0), 1);
        assert_eq!(p.work_for(OpId(0)), u64::MAX);
    }

    #[test]
    fn no_profile_records_nothing_and_now_is_none() {
        let sink = NoProfile;
        assert!(drive(&sink, OpId(0)).is_none());
        let copied = sink;
        assert!(copied.now().is_none());
        fn defaulted<T: Default>() -> T {
            T::default()
        }
        assert!(drive(&defaulted::<NoProfile>(), OpId(u16::MAX)).is_none());
    }
}
