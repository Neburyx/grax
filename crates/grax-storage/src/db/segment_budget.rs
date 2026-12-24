//! The write caps a maintenance segment is held to, shared with `WriteTxn::charge`.

use super::{WriteCost, WriteLimits};
use crate::{CommitOutcome, MaintenanceProgress, StorageError};
#[cfg(any(test, feature = "fault-injection"))]
use grax_core::ResourceLimit;
use grax_core::{MemoryGovernor, MemoryOwner, Reservation};
#[cfg(any(test, feature = "fault-injection"))]
use std::sync::{mpsc, Arc, Mutex};

/// Adds `cost` to the running totals and checks both caps. `Err` carries the refusal reason;
/// nothing is applied here.
pub(super) fn check_write_caps(
    limits: &WriteLimits,
    mutations: u64,
    bytes: u64,
    cost: WriteCost,
) -> Result<(u64, u64), String> {
    let totals = mutations
        .checked_add(cost.mutations)
        .zip(bytes.checked_add(cost.bytes));
    match totals {
        Some((m, b)) if m <= limits.max_write_mutations && b <= limits.max_write_bytes => {
            Ok((m, b))
        }
        Some((m, b)) => Err(format!(
            "cumulative write exceeds cap: mutations {m}/{} bytes {b}/{}",
            limits.max_write_mutations, limits.max_write_bytes
        )),
        None => Err("cumulative write overflows the write counters".to_string()),
    }
}

/// A maintenance list and the `JobStaging` bytes it was allocated under. `items` is declared first,
/// so the buffer is freed before its bytes are released.
pub(crate) struct StagedList<T> {
    pub(crate) items: Vec<T>,
    _reserved: Reservation,
}

/// Reserves the bytes of `capacity` items, then allocates exactly that many. A refusal is the
/// governor's typed error and allocates nothing.
pub(super) fn staged_list<T>(
    governor: &MemoryGovernor,
    list: &'static str,
    capacity: usize,
) -> Result<StagedList<T>, StorageError> {
    let reserved = governor.try_reserve(
        MemoryOwner::JobStaging,
        capacity.saturating_mul(std::mem::size_of::<T>()),
    )?;
    observe_staging(list, governor);
    Ok(StagedList {
        items: Vec::with_capacity(capacity),
        _reserved: reserved,
    })
}

/// The box a public maintenance call reports its cause in when it returns a partial completion:
/// for a failure after confirmed work, or a commit of unknown outcome with or without any. It is
/// allocated and reserved before the call first asks for the write lane, so that the report itself
/// needs no further allocation or reservation (the cause's own text may still be allocated).
/// `cause` is declared first.
pub(super) struct ReportSlot {
    cause: Box<StorageError>,
    _reserved: Reservation,
}

impl ReportSlot {
    /// The partial completion for a call that stopped with `cause` after `done` was committed, or
    /// with a commit that may have landed. The box goes to the caller, and its reservation ends
    /// here.
    pub(super) fn report(
        mut self,
        done: MaintenanceProgress,
        outcome: CommitOutcome,
        cause: StorageError,
    ) -> StorageError {
        *self.cause = cause;
        StorageError::PartialCompletion {
            done,
            outcome,
            cause: self.cause,
        }
    }
}

/// Reserves the bytes of one report slot and allocates it, holding a placeholder that owns no heap.
pub(super) fn report_slot(governor: &MemoryGovernor) -> Result<ReportSlot, StorageError> {
    let reserved = governor.try_reserve(MemoryOwner::JobStaging, size_of::<StorageError>())?;
    observe_staging("report slot", governor);
    Ok(ReportSlot {
        cause: Box::new(StorageError::Cancelled),
        _reserved: reserved,
    })
}

/// A one-shot point a test makes a maintenance thread wait at.
#[cfg(any(test, feature = "fault-injection"))]
#[derive(Default)]
pub(super) struct Park(Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>);

#[cfg(any(test, feature = "fault-injection"))]
impl Park {
    /// The next thread to reach the point reports on the receiver and goes on when the sender is
    /// used or dropped, or after a minute.
    pub(super) fn arm(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (arrived, arrivals) = mpsc::channel();
        let (release, released) = mpsc::channel();
        *self.0.lock().unwrap() = Some((arrived, released));
        (arrivals, release)
    }

    pub(super) fn wait(&self) {
        let park = self.0.lock().unwrap().take();
        if let Some((arrived, release)) = park {
            let _ = arrived.send(());
            let _ = release.recv_timeout(std::time::Duration::from_secs(60));
        }
    }
}

/// What a database lends each of its segments for tests to read it by.
#[cfg(any(test, feature = "fault-injection"))]
#[derive(Default)]
pub(super) struct SegmentProbe {
    /// Reached once a segment's lists are reserved.
    pub(super) staged: Park,
    /// Armed: holds the first list reservation refused since, and the `JobStaging` total then.
    refusal: Mutex<Option<Option<(ResourceLimit, usize)>>>,
}

#[cfg(any(test, feature = "fault-injection"))]
impl SegmentProbe {
    pub(super) fn arm_refusal(&self) {
        *self.refusal.lock().unwrap() = Some(None);
    }

    fn note_refusal(&self, limit: &ResourceLimit, governor: &MemoryGovernor) {
        if let Some(slot @ None) = self.refusal.lock().unwrap().as_mut() {
            *slot = Some((limit.clone(), governor.in_use_by(MemoryOwner::JobStaging)));
        }
    }

    pub(super) fn take_refusal(&self) -> Option<(ResourceLimit, usize)> {
        self.refusal.lock().unwrap().take().flatten()
    }
}

/// A write transaction as the record below tells it from every other: its database's registry and
/// its registration there, since each database numbers from the start.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) type TxnIdentity = (usize, u64);

/// One armed record of the `JobStaging` total at the end of one transaction of this thread.
#[cfg(any(test, feature = "fault-injection"))]
#[derive(Clone, Copy, Default)]
enum WriteEnd {
    #[default]
    Unarmed,
    Armed,
    Claimed(TxnIdentity),
    Noted(usize),
}

#[cfg(any(test, feature = "fault-injection"))]
thread_local! {
    static WRITE_END: std::cell::Cell<WriteEnd> = std::cell::Cell::default();
}

#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn arm_write_end() {
    WRITE_END.with(|end| end.set(WriteEnd::Armed));
}

/// Makes `txn` the witnessed transaction, if a record is armed and unclaimed.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn claim_write_end(txn: TxnIdentity) {
    WRITE_END.with(|end| {
        if matches!(end.get(), WriteEnd::Armed) {
            end.set(WriteEnd::Claimed(txn));
        }
    });
}

/// Notes the total as transaction `txn` ends, its permit still held, if it was claimed.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn note_write_end(txn: TxnIdentity, governor: &MemoryGovernor) {
    WRITE_END.with(|end| {
        if matches!(end.get(), WriteEnd::Claimed(claimed) if claimed == txn) {
            end.set(WriteEnd::Noted(governor.in_use_by(MemoryOwner::JobStaging)));
        }
    });
}

/// Consumes the record; `None` if nothing was noted.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn take_write_end() -> Option<usize> {
    match WRITE_END.with(|end| end.take()) {
        WriteEnd::Noted(held) => Some(held),
        _ => None,
    }
}

/// The most mutations one property-index entry costs: the entry itself, the count of its value, and
/// the entry-count and distinct-count statistics, the last only when its value is new (or becomes
/// empty).
pub(super) const PROP_INDEX_ENTRY_MAX_MUTATIONS: u64 = 4;
/// Bytes one property-index entry costs beyond **twice** its key (the entry, and the value's count,
/// whose key and value are together as long): the two 8-byte statistic updates.
pub(super) const PROP_INDEX_ENTRY_FIXED_BYTES: u64 = 16;
/// The least a property-index removal costs beyond twice its key: the entry-count update.
pub(super) const PROP_INDEX_ENTRY_MIN_FIXED_BYTES: u64 = 8;
/// The mutations a backfill segment writes besides its entries: the catalog and job rows.
pub(super) const CREATE_SEGMENT_FIXED_MUTATIONS: u64 = 2;
/// The most a cleanup segment writes besides its entries: on the last segment the catalog removal,
/// the two statistic removals and the job row.
pub(super) const DROP_SEGMENT_FIXED_MUTATIONS: u64 = 4;

/// What the test seams on this thread record: armed explicitly, bounded, and flagged on overflow.
#[cfg(any(test, feature = "fault-injection"))]
#[derive(Default)]
struct Observer {
    capacity: Option<usize>,
    overflowed: bool,
    log: Vec<(&'static str, usize)>,
    scans: usize,
    fail_scan: Option<usize>,
}

#[cfg(any(test, feature = "fault-injection"))]
thread_local! {
    static OBSERVER: std::cell::RefCell<Observer> = std::cell::RefCell::default();
}

/// Records, for tests that armed it, the `JobStaging` bytes held right after a list reservation
/// grew. Nothing is kept unless this thread armed the log, and at most its capacity is.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn observe_staging(list: &'static str, governor: &MemoryGovernor) {
    OBSERVER.with(|o| {
        let mut o = o.borrow_mut();
        match o.capacity {
            Some(capacity) if o.log.len() < capacity => {
                o.log
                    .push((list, governor.in_use_by(MemoryOwner::JobStaging)));
            }
            Some(_) => o.overflowed = true,
            None => {}
        }
    });
}

#[cfg(not(any(test, feature = "fault-injection")))]
pub(super) fn observe_staging(_: &'static str, _: &MemoryGovernor) {}

// Kept here, not in the parent module: a top-level macro in the parent of test-only child modules
// makes the coverage diff count those modules as production code.
#[cfg(any(test, feature = "fault-injection"))]
thread_local! {
    static STAGED_NODES_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Notes how many node ids a backfill segment holds at once on this thread.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn note_staged_nodes(len: usize) {
    STAGED_NODES_PEAK.with(|peak| peak.set(peak.get().max(len)));
}

/// The most node ids held at once on this thread since the last call.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn take_staged_nodes_peak() -> usize {
    STAGED_NODES_PEAK.with(|peak| peak.replace(0))
}

/// Counts one traversal of a segment's list family and fails the one a test chose.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn note_list_scan() -> Result<(), StorageError> {
    OBSERVER.with(|o| {
        let mut o = o.borrow_mut();
        o.scans += 1;
        match o.fail_scan {
            Some(n) if n == o.scans => Err(StorageError::Corrupt("forced scan error".into())),
            _ => Ok(()),
        }
    })
}

#[cfg(not(any(test, feature = "fault-injection")))]
pub(super) fn note_list_scan() -> Result<(), StorageError> {
    Ok(())
}

/// Arms the log of this thread to keep at most `capacity` reservations, discarding anything
/// recorded, and restarts the list traversal count; `fail_scan` fails that traversal (1-based).
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn arm_observer(capacity: usize, fail_scan: Option<usize>) {
    OBSERVER.with(|o| {
        *o.borrow_mut() = Observer {
            capacity: Some(capacity),
            fail_scan,
            ..Observer::default()
        };
    });
}

/// Takes the reservations observed on this thread; `None` if it was never armed or lost a record.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn take_staging_log() -> Option<Vec<(&'static str, usize)>> {
    OBSERVER.with(|o| {
        let mut o = o.borrow_mut();
        let overflowed = std::mem::take(&mut o.overflowed);
        let log = std::mem::take(&mut o.log);
        (o.capacity.is_some() && !overflowed).then_some(log)
    })
}

/// Running total of the logical writes of one index segment, pruning chunk or reclamation chunk.
/// None has a governed pending-batch reservation, so only the caps are checked. A refused charge
/// adds nothing: a segment then drops its uncommitted transaction, a pruning chunk commits the
/// deletions already charged, or fails if there are none, and a reclamation chunk commits what it
/// has charged, or, with nothing charged, leaves that generation and goes on to the next.
pub(super) struct SegmentBudget {
    limits: WriteLimits,
    mutations: u64,
    bytes: u64,
    /// Whether the segment shrinks itself to provably fit the caps (scheduler runs) rather than
    /// running the requested size and refusing on a crossing (explicit sizes).
    fit: bool,
    /// The segment's staged lists, reserved from the governor before they are allocated and
    /// released when the budget is dropped, whatever way the segment ends. Absent when ungoverned.
    staging: Option<(MemoryGovernor, Reservation)>,
    #[cfg(any(test, feature = "fault-injection"))]
    probe: Option<Arc<SegmentProbe>>,
}

impl SegmentBudget {
    pub(super) fn new(limits: WriteLimits) -> Self {
        Self {
            limits,
            mutations: 0,
            bytes: 0,
            fit: false,
            staging: None,
            #[cfg(any(test, feature = "fault-injection"))]
            probe: None,
        }
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) fn probed(mut self, probe: &Arc<SegmentProbe>) -> Self {
        self.probe = Some(probe.clone());
        self
    }

    /// The point at which a segment's lists are reserved (a no-op outside tests).
    pub(super) fn lists_staged(&self) {
        #[cfg(any(test, feature = "fault-injection"))]
        if let Some(probe) = &self.probe {
            probe.staged.wait();
        }
    }

    /// Governs the segment's staged lists by `governor`.
    pub(super) fn governed(mut self, governor: &MemoryGovernor) -> Result<Self, StorageError> {
        let reservation = governor.try_reserve(MemoryOwner::JobStaging, 0)?;
        self.staging = Some((governor.clone(), reservation));
        Ok(self)
    }

    /// Reserves `bytes` for a list about to be allocated, refusing with the governor's `Resource`
    /// error and changing nothing. `list` names the list for the test observer.
    pub(super) fn stage(&mut self, list: &'static str, bytes: usize) -> Result<(), StorageError> {
        if let Some((governor, reservation)) = &mut self.staging {
            let grown = reservation.try_grow(bytes);
            #[cfg(any(test, feature = "fault-injection"))]
            if let (Err(limit), Some(probe)) = (&grown, &self.probe) {
                probe.note_refusal(limit, governor);
            }
            grown?;
            observe_staging(list, governor);
        }
        Ok(())
    }

    /// Releases `bytes` of a list that was dropped.
    pub(super) fn unstage(&mut self, bytes: usize) {
        if let Some((_, reservation)) = &mut self.staging {
            reservation.shrink(bytes);
        }
    }

    /// The bytes a scheduler-sized segment may still stage, read advisorily from the governor. An
    /// explicit size is not clamped: it attempts its list and is refused at the reservation.
    pub(super) fn staging_room(&self) -> usize {
        match &self.staging {
            Some((governor, _)) if self.fit => governor.cap().saturating_sub(governor.in_use()),
            _ => usize::MAX,
        }
    }

    pub(super) fn sized(limits: WriteLimits) -> Self {
        Self {
            fit: true,
            ..Self::new(limits)
        }
    }

    /// The entry count and the byte room for entries of a segment asked to cover `requested`
    /// entries, given the fixed `reserve` it writes besides them. Sized to the worst case, so a
    /// segment that stays inside it cannot cross a cap; it may be smaller than the exact optimum,
    /// never larger. At least one entry is always allowed, charged exactly: it is refused only if
    /// its true cost does not fit.
    pub(super) fn plan(&self, requested: u64, reserve: WriteCost) -> (u64, u64) {
        self.plan_for(requested, reserve, PROP_INDEX_ENTRY_MAX_MUTATIONS)
    }

    /// [`plan`](Self::plan) with entries priced at `per_entry` mutations (a cleanup scan's least).
    pub(super) fn plan_for(
        &self,
        requested: u64,
        reserve: WriteCost,
        per_entry: u64,
    ) -> (u64, u64) {
        if !self.fit {
            return (requested, u64::MAX);
        }
        let fitting = self
            .limits
            .max_write_mutations
            .saturating_sub(reserve.mutations)
            / per_entry;
        (
            requested.min(fitting.max(1)),
            self.limits.max_write_bytes.saturating_sub(reserve.bytes),
        )
    }

    /// Whether `cost` finishes the segment inside the caps. A scheduler-run segment that cannot
    /// finish splits its work; an explicit size always attempts it and is refused on a crossing.
    pub(super) fn finalization_fits(&self, cost: WriteCost) -> bool {
        !self.fit || check_write_caps(&self.limits, self.mutations, self.bytes, cost).is_ok()
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) fn totals(&self) -> (u64, u64) {
        (self.mutations, self.bytes)
    }

    pub(super) fn charge(&mut self, cost: WriteCost) -> Result<(), StorageError> {
        match check_write_caps(&self.limits, self.mutations, self.bytes, cost) {
            Ok((m, b)) => {
                self.mutations = m;
                self.bytes = b;
                Ok(())
            }
            Err(reason) => Err(StorageError::WriteTooLarge { reason }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cost(mutations: u64, bytes: u64) -> WriteCost {
        let mut c = WriteCost::default();
        c.add(mutations, bytes);
        c
    }

    fn limits(m: u64, b: u64) -> WriteLimits {
        WriteLimits {
            max_write_mutations: m,
            max_write_bytes: b,
            ..WriteLimits::default()
        }
    }

    #[test]
    fn a_cost_landing_exactly_on_each_cap_is_accepted() {
        let mut budget = SegmentBudget::new(limits(5, 50));
        budget.charge(cost(2, 20)).unwrap();
        budget.charge(cost(3, 30)).unwrap();
    }

    #[test]
    fn one_past_either_cap_is_refused_with_both_totals_in_the_reason() {
        let mut budget = SegmentBudget::new(limits(5, 50));
        let Err(StorageError::WriteTooLarge { reason }) = budget.charge(cost(6, 1)) else {
            panic!("mutation cap not enforced");
        };
        assert!(reason.contains("mutations 6/5") && reason.contains("bytes 1/50"));
        assert!(matches!(
            budget.charge(cost(1, 51)),
            Err(StorageError::WriteTooLarge { .. })
        ));
    }

    #[test]
    fn counter_overflow_is_refused() {
        let mut budget = SegmentBudget::new(limits(u64::MAX, u64::MAX));
        budget.charge(cost(u64::MAX, 0)).unwrap();
        assert!(matches!(
            budget.charge(cost(1, 0)),
            Err(StorageError::WriteTooLarge { .. })
        ));
    }

    #[test]
    fn a_refused_charge_leaves_the_totals_unchanged() {
        let mut budget = SegmentBudget::new(limits(5, 50));
        budget.charge(cost(4, 40)).unwrap();
        assert!(budget.charge(cost(2, 0)).is_err());
        budget.charge(cost(1, 10)).unwrap();
    }

    #[test]
    fn staging_is_reserved_refused_unchanged_released_and_clamped_only_when_sized() {
        let governor = MemoryGovernor::new(100);
        let mut budget = SegmentBudget::sized(limits(5, 50))
            .governed(&governor)
            .unwrap();
        budget.stage("keys", 60).unwrap();
        assert_eq!(governor.in_use_by(MemoryOwner::JobStaging), 60);
        assert_eq!(budget.staging_room(), 40);
        assert!(matches!(
            budget.stage("keys", 41),
            Err(StorageError::Resource(_))
        ));
        assert_eq!(governor.in_use(), 60);
        budget.unstage(20);
        assert_eq!(governor.in_use(), 40);
        let explicit = SegmentBudget::new(limits(5, 50))
            .governed(&governor)
            .unwrap();
        assert_eq!(explicit.staging_room(), usize::MAX);
        drop((budget, explicit));
        assert_eq!(governor.in_use(), 0);
        SegmentBudget::new(limits(5, 50))
            .stage("keys", usize::MAX)
            .unwrap();
    }

    #[test]
    fn the_staging_log_records_only_when_armed_and_flags_overflow() {
        let governor = MemoryGovernor::new(100);
        let mut budget = SegmentBudget::new(limits(5, 50))
            .governed(&governor)
            .unwrap();
        OBSERVER.with(|o| *o.borrow_mut() = Observer::default());
        budget.stage("keys", 10).unwrap();
        assert!(
            OBSERVER.with(|o| o.borrow().log.is_empty()),
            "nothing is kept unless armed"
        );
        arm_observer(1, None);
        budget.stage("keys", 10).unwrap();
        assert_eq!(take_staging_log(), Some(vec![("keys", 20)]));
        arm_observer(1, None);
        budget.stage("keys", 10).unwrap();
        budget.stage("keys", 10).unwrap();
        assert_eq!(take_staging_log(), None, "a lost record is reported");
        assert!(note_list_scan().is_ok());
        arm_observer(1, Some(2));
        assert!(note_list_scan().is_ok());
        assert!(matches!(note_list_scan(), Err(StorageError::Corrupt(_))));
    }
}
