//! A finished sort: the runs left, read as ranges of keys.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::merge::{Merge, Slot};
use super::run::Shared;
use super::{Run, SortError};

/// Keeps the memory of its sort until dropped.
pub struct Sorted {
    runs: Vec<Run>,
    open: AtomicUsize,
    /// Holds the grant, so it is last.
    shared: Arc<Shared>,
}

impl Sorted {
    pub(super) fn new(runs: Vec<Run>, shared: Arc<Shared>) -> Self {
        Self {
            runs,
            open: AtomicUsize::new(0),
            shared,
        }
    }

    #[cfg(test)]
    pub(super) fn into_runs(self) -> Vec<Run> {
        self.runs
    }

    pub fn records(&self) -> u64 {
        self.runs.iter().map(Run::records).sum()
    }

    /// At most `ranges - 1` rising keys that cut the records into ranges of like size, as
    /// far as the sizes can be told: they are estimates by block. The ranges between the cuts,
    /// and before the first and after the last, hold every record once, and all records of
    /// one key are in one of them. The same keys can cut another sort. Where what belongs
    /// together is a prefix of the keys, of one length, cut at the cuts' prefixes.
    pub fn boundaries(&self, ranges: usize) -> Vec<Vec<u8>> {
        let mut keys: Vec<_> = self.runs.iter().flat_map(|run| run.index.keys()).collect();
        keys.sort_unstable();
        keys.dedup_by(|next, kept| {
            let same = next.0 == kept.0;
            if same {
                kept.1 += next.1;
            }
            same
        });
        let total: u64 = keys.iter().map(|&(_, blocks)| blocks).sum();
        // In 128 bits, as the products can leave 64.
        let off = |passed: u64, cut: usize| {
            (u128::from(passed) * ranges as u128).abs_diff(u128::from(total) * cut as u128)
        };
        let mut cuts = Vec::new();
        // A cut at `keys[at]` leaves `passed` blocks before it.
        let (mut at, mut passed) = (1, keys.first().map_or(0, |key| key.1));
        for cut in 1..ranges {
            if at >= keys.len() {
                break;
            }
            while at + 1 < keys.len() && off(passed + keys[at].1, cut) <= off(passed, cut) {
                passed += keys[at].1;
                at += 1;
            }
            cuts.push(keys[at].0.to_vec());
            passed += keys[at].1;
            at += 1;
        }
        cuts
    }

    /// The records with keys from `from` up to and without `to`, `None` leaving an end open.
    /// At most as many ranges as the sort had writers can be open at once.
    pub fn range(&self, from: Option<&[u8]>, to: Option<&[u8]>) -> Result<Merge<'_>, SortError> {
        let open = self.open.fetch_add(1, Ordering::Acquire);
        let slot = Slot(&self.open);
        if open >= self.shared.plan.writers {
            return Err(SortError::Plan("more ranges open than planned"));
        }
        Merge::new(&self.runs, from, to, &self.shared.cancel, Some(slot))
    }
}
