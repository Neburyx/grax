//! Keeping the first few of many refusals that are not found in the order of the files.

use std::collections::BTreeMap;

/// How many duplicate ids, or missing nodes, one run reports.
pub(crate) const REPORTED_JOIN_ERRORS: usize = 20;

/// The findings with the lowest keys, at most as many as the limit, and the number of all.
pub(crate) struct Lowest<K, T> {
    limit: usize,
    kept: BTreeMap<K, T>,
    total: u64,
}

impl<K: Ord, T> Lowest<K, T> {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            kept: BTreeMap::new(),
            total: 0,
        }
    }

    /// Counts a finding. `make` runs only if it is kept for now. No key comes twice.
    pub(crate) fn add(&mut self, key: K, make: impl FnOnce() -> T) {
        self.total += 1;
        self.keep(key, make);
    }

    fn keep(&mut self, key: K, make: impl FnOnce() -> T) {
        let full = self.kept.len() >= self.limit;
        if full
            && self
                .kept
                .last_key_value()
                .is_none_or(|(last, _)| *last < key)
        {
            return;
        }
        self.kept.insert(key, make());
        if self.kept.len() > self.limit {
            self.kept.pop_last();
        }
    }

    /// Adds what was found elsewhere.
    pub(crate) fn merge(&mut self, other: Self) {
        // Otherwise findings the other left out could belong to the ones kept here.
        assert_eq!(
            self.limit, other.limit,
            "merging collectors of different limits"
        );
        self.total += other.total;
        for (key, finding) in other.kept {
            self.keep(key, || finding);
        }
    }

    pub(crate) fn total(&self) -> u64 {
        self.total
    }

    /// The kept findings in the order of their keys.
    pub(crate) fn into_kept(self) -> impl Iterator<Item = (K, T)> {
        self.kept.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lowest_are_kept_whatever_the_order_and_the_cut() {
        let keys = [7_u64, 3, 9, 1, 8, 2, 6];
        for limit in [0, REPORTED_JOIN_ERRORS, 3, 20] {
            for cut in 0..=keys.len() {
                let mut all = Lowest::new(limit);
                let mut rest = Lowest::new(limit);
                for (at, &key) in keys.iter().enumerate() {
                    let part = if at < cut { &mut all } else { &mut rest };
                    part.add(key, || key * 10);
                }
                all.merge(rest);
                assert_eq!(all.total(), keys.len() as u64);
                let mut expected = keys.to_vec();
                expected.sort_unstable();
                expected.truncate(limit);
                let kept: Vec<_> = all.into_kept().collect();
                let expected: Vec<_> = expected.into_iter().map(|k| (k, k * 10)).collect();
                assert_eq!(kept, expected, "{limit} {cut}");
            }
        }
    }

    #[test]
    fn a_finding_that_is_not_kept_is_not_made() {
        let mut lowest = Lowest::new(1);
        lowest.add(1, || "first");
        lowest.add(2, || unreachable!("above the one that is kept"));
        assert_eq!(lowest.total(), 2);
    }
}
