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

/// Running total of one segment's logical writes. A segment has no governed pending-batch
/// reservation, so the caps are its only bound; a refusal leaves the caller to drop the
/// uncommitted transaction.
pub(super) struct SegmentBudget {
    limits: WriteLimits,
    mutations: u64,
    bytes: u64,
}

impl SegmentBudget {
    pub(super) fn new(limits: WriteLimits) -> Self {
        Self {
            limits,
            mutations: 0,
            bytes: 0,
        }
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
