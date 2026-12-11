//! S15: the changed-line ratio. Each changed production line the export maps is in the
//! denominator, and covered when it executed. A changed production file absent from the export is
//! an error here; P7 adds the syntax-proven region-free exemption.

use std::collections::{BTreeMap, BTreeSet};

use super::git_changes::ChangeSet;
use super::path_identity::RepoPath;

/// Covered changed lines over all mapped changed lines. The plain constructor never yields a
/// vacuous ratio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangedLineCoverage {
    covered: u64,
    total: u64,
}

impl ChangedLineCoverage {
    pub fn new(covered: u64, total: u64) -> Result<Self, String> {
        if total == 0 {
            return Err("no changed production line is executable: a zero denominator".to_owned());
        }
        if covered > total {
            return Err(format!("{covered} covered of {total} changed lines"));
        }
        Ok(Self { covered, total })
    }

    pub fn covered(&self) -> u64 {
        self.covered
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    /// `covered * 100 >= min_lines * total`, in checked u128 arithmetic.
    pub fn meets(&self, min_lines: u32) -> Result<bool, String> {
        let overflow = || "the changed-line comparison overflowed".to_owned();
        let left = u128::from(self.covered)
            .checked_mul(100)
            .ok_or_else(overflow)?;
        let right = u128::from(min_lines)
            .checked_mul(u128::from(self.total))
            .ok_or_else(overflow)?;
        Ok(left >= right)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileLines {
    pub path: RepoPath,
    pub changed: usize,
    /// Changed lines the export maps (the denominator's share).
    pub mapped: usize,
    /// Changed lines the export does not map (comments, blank lines): outside the denominator.
    pub unmapped: Vec<u32>,
    pub covered: usize,
    pub uncovered: Vec<u32>,
}

/// Per-file results and the totals; `Err` when a changed production file is absent.
pub fn measure(
    changes: &ChangeSet,
    lines: &BTreeMap<RepoPath, BTreeMap<u32, u64>>,
) -> Result<(u64, u64, Vec<FileLines>), String> {
    let mut covered_total = 0u64;
    let mut mapped_total = 0u64;
    let mut files = Vec::new();
    for (path, added) in &changes.added {
        if added.is_empty() {
            continue;
        }
        let counts = lines
            .get(path)
            .ok_or_else(|| format!("changed production file `{path}` is absent from the export"))?;
        let (mapped, unmapped): (BTreeSet<u32>, BTreeSet<u32>) =
            added.iter().copied().partition(|l| counts.contains_key(l));
        let uncovered: Vec<u32> = mapped.iter().copied().filter(|l| counts[l] == 0).collect();
        let covered = mapped.len() - uncovered.len();
        covered_total += covered as u64;
        mapped_total += mapped.len() as u64;
        files.push(FileLines {
            path: path.clone(),
            changed: added.len(),
            mapped: mapped.len(),
            unmapped: unmapped.into_iter().collect(),
            covered,
            uncovered,
        });
    }
    Ok((covered_total, mapped_total, files))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_constructor_rejects_zero_and_inverted() {
        assert!(ChangedLineCoverage::new(0, 0)
            .expect_err("zero")
            .contains("zero denominator"));
        assert!(ChangedLineCoverage::new(3, 2).is_err());
        assert_eq!(
            ChangedLineCoverage::new(0, 1).map(|c| (c.covered(), c.total())),
            Ok((0, 1))
        );
    }

    #[test]
    fn comparison_is_overflow_safe() {
        let max = ChangedLineCoverage::new(u64::MAX, u64::MAX).expect("valid");
        assert_eq!(max.meets(100), Ok(true));
        assert_eq!(max.meets(u32::MAX), Ok(false));
        let below = ChangedLineCoverage::new(u64::MAX / 100 * 79, u64::MAX).expect("valid");
        assert_eq!(below.meets(80), Ok(false));
        let exact = ChangedLineCoverage::new(4, 5).expect("valid");
        assert_eq!((exact.meets(80), exact.meets(81)), (Ok(true), Ok(false)));
    }
}
