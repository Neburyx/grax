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

    #[cfg(test)]
    pub(super) fn spare_arenas(&self) -> Vec<usize> {
        self.shared.spare_arenas()
    }

    pub fn records(&self) -> u64 {
        self.runs.iter().map(Run::records).sum()
    }

    /// The bytes of the files that hold the sort, as far as they can be read.
    pub fn bytes(&self) -> u64 {
        let length = |run: &Run| std::fs::metadata(run.path()).map_or(0, |file| file.len());
        self.runs.iter().map(length).sum()
    }

    /// At most `ranges - 1` rising keys that cut the records into ranges of like size, as
    /// far as the sizes can be told: they are estimates by block. The ranges between the cuts,
    /// and before the first and after the last, hold every record once, and all records of
    /// one key are in one of them. The same keys can cut another sort. Where what belongs
    /// together is a prefix of the keys, of one length, cut at the cuts' prefixes.
    /// Finding them takes memory outside the budget, at most about the share of the indexes,
    /// and the cuts returned are the caller's.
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
        let mut cuts = Vec::new();
        // A cut at `keys[at]` leaves `passed` blocks before it, and `done` before the last cut.
        let (mut at, mut passed) = (1, keys.first().map_or(0, |key| key.1));
        let mut done = 0;
        for left in (2..=ranges).rev() {
            if at >= keys.len() {
                break;
            }
            // How far a range up to `passed` is from its part of what is left. In 128 bits,
            // as the product can leave 64.
            let off = |passed: u64| {
                (u128::from(passed - done) * left as u128).abs_diff(u128::from(total - done))
            };
            while at + 1 < keys.len() && off(passed + keys[at].1) <= off(passed) {
                passed += keys[at].1;
                at += 1;
            }
            cuts.push(keys[at].0.to_vec());
            done = passed;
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
        Merge::new(&self.shared, &self.runs, from, to, Some(slot))
    }
}
