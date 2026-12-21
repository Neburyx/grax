//! The write caps a maintenance segment is held to, shared with `WriteTxn::charge`.

use super::{WriteCost, WriteLimits};
use crate::StorageError;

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

/// The most mutations one property-index entry costs: the entry itself plus the entry-count and
/// distinct-count statistics, the latter only when its value is new (or becomes empty).
pub(super) const PROP_INDEX_ENTRY_MAX_MUTATIONS: u64 = 3;
/// Bytes one property-index entry costs beyond its key: the two 8-byte statistic updates.
pub(super) const PROP_INDEX_ENTRY_FIXED_BYTES: u64 = 16;
/// The least a property-index removal costs beyond its key: the entry-count update.
pub(super) const PROP_INDEX_ENTRY_MIN_FIXED_BYTES: u64 = 8;
/// The mutations a backfill segment writes besides its entries: the catalog and job rows.
pub(super) const CREATE_SEGMENT_FIXED_MUTATIONS: u64 = 2;
/// The most a cleanup segment writes besides its entries: on the last segment the catalog removal,
/// the two statistic removals and the job row.
pub(super) const DROP_SEGMENT_FIXED_MUTATIONS: u64 = 4;

/// Running total of one segment's logical writes. A segment has no governed pending-batch
/// reservation, so the caps are its only bound; a refusal leaves the caller to drop the
/// uncommitted transaction.
pub(super) struct SegmentBudget {
    limits: WriteLimits,
    mutations: u64,
    bytes: u64,
    /// Whether the segment shrinks itself to provably fit the caps (scheduler runs) rather than
    /// running the requested size and refusing on a crossing (explicit sizes).
    fit: bool,
}

impl SegmentBudget {
    pub(super) fn new(limits: WriteLimits) -> Self {
        Self {
            limits,
            mutations: 0,
            bytes: 0,
            fit: false,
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
}
