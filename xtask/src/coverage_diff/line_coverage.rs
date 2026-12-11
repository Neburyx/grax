//! S15/S16/S23: the changed-line ratio. Each changed production line the export maps is in the
//! denominator, and covered when it executed. A changed production file absent from the export is
//! exempt when its own syntax tree proves it declaration-only (`RegionFree`); otherwise (owner
//! ruling D1) its added lines inside executable constructs join the denominator as uncovered.

use std::collections::{BTreeMap, BTreeSet};

use super::git_changes::ChangeSet;
use super::path_identity::RepoPath;
use super::region_free::{examine_absent, Absent, RegionFree};

/// Covered changed lines over all mapped changed lines. The plain constructor never yields a
/// vacuous ratio; only `vacuous`, given at least one proven exemption, yields 0 of 0.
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

    /// The justified 0 of 0: every changed production line is in a proven region-free file.
    /// An empty exemption list is rejected.
    pub fn vacuous(exemptions: &[RegionFree]) -> Result<Self, String> {
        if exemptions.is_empty() {
            return Err(
                "no changed production line is executable and nothing is proven region-free"
                    .to_owned(),
            );
        }
        Ok(Self {
            covered: 0,
            total: 0,
        })
    }

    pub fn is_vacuous(&self) -> bool {
        self.total == 0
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

/// What the export says about the changed production lines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Measured {
    pub covered: u64,
    pub total: u64,
    /// Changed files present in the export, with at least one added line.
    pub files: Vec<FileLines>,
    /// Changed files absent from the export and proven declaration-only.
    pub region_free: Vec<RegionFree>,
    /// Changed files absent from the export with code: counted lines uncovered (D1).
    pub absent: Vec<AbsentLines>,
}

/// An absent, counted file: its lines, all uncovered, and why it is not declaration-only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbsentLines {
    pub lines: FileLines,
    pub reason: String,
}

impl Measured {
    /// The ratio: real when anything is executable; the justified vacuous 0 of 0 only when every
    /// changed line lies in a proven region-free file (no present file has added lines).
    pub fn coverage(&self) -> Result<ChangedLineCoverage, String> {
        if self.total == 0 && self.files.is_empty() && self.absent.is_empty() {
            ChangedLineCoverage::vacuous(&self.region_free)
        } else {
            ChangedLineCoverage::new(self.covered, self.total)
        }
    }
}

/// Measure every changed production file with added lines. `source` reads a file's committed
/// text; it is consulted only for files absent from the export.
pub fn measure(
    changes: &ChangeSet,
    lines: &BTreeMap<RepoPath, BTreeMap<u32, u64>>,
    source: &mut dyn FnMut(&RepoPath) -> Result<String, String>,
) -> Result<Measured, String> {
    let mut measured = Measured {
        covered: 0,
        total: 0,
        files: Vec::new(),
        region_free: Vec::new(),
        absent: Vec::new(),
    };
    for (path, added) in &changes.added {
        if added.is_empty() {
            continue;
        }
        let Some(counts) = lines.get(path) else {
            let text = source(path)?;
            let absent = examine_absent(path, &text, added).map_err(|why| {
                format!("changed production file `{path}` is absent from the export and {why}")
            })?;
            match absent {
                Absent::RegionFree(proven) => measured.region_free.push(proven),
                Absent::Counted(counted) => {
                    measured.total += counted.counted().len() as u64;
                    measured.absent.push(AbsentLines {
                        lines: FileLines {
                            path: path.clone(),
                            changed: added.len(),
                            mapped: counted.counted().len(),
                            unmapped: counted.not_counted().to_vec(),
                            covered: 0,
                            uncovered: counted.counted().to_vec(),
                        },
                        reason: counted.reason().to_owned(),
                    });
                }
            }
            continue;
        };
        let (mapped, unmapped): (BTreeSet<u32>, BTreeSet<u32>) =
            added.iter().copied().partition(|l| counts.contains_key(l));
        let uncovered: Vec<u32> = mapped.iter().copied().filter(|l| counts[l] == 0).collect();
        let covered = mapped.len() - uncovered.len();
        measured.covered += covered as u64;
        measured.total += mapped.len() as u64;
        measured.files.push(FileLines {
            path: path.clone(),
            changed: added.len(),
            mapped: mapped.len(),
            unmapped: unmapped.into_iter().collect(),
            covered,
            uncovered,
        });
    }
    Ok(measured)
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
    fn vacuous_needs_an_exemption() {
        assert!(ChangedLineCoverage::vacuous(&[])
            .expect_err("empty")
            .contains("nothing is proven region-free"));
        let path = RepoPath::parse("crates/grax/src/decl.rs").expect("path");
        let proven = RegionFree::prove(&path, "pub struct S;", 1).expect("proven");
        let vacuous = ChangedLineCoverage::vacuous(&[proven]).expect("justified");
        assert!(vacuous.is_vacuous());
        assert_eq!((vacuous.covered(), vacuous.total()), (0, 0));
        assert_eq!(vacuous.meets(100), Ok(true));
        assert!(!ChangedLineCoverage::new(0, 1).expect("real").is_vacuous());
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
