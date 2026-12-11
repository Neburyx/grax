//! Latency integrity: a latency witness's claimed p99 must be the nearest-rank p99 of its own samples.
//!
//! Nearest rank is the producer's definition: the `ceil(0.99 · n)`-th smallest sample. It is computed
//! here in exact integer arithmetic, `(99 · n).div_ceil(100)`, and a test proves it agrees with the
//! producer's floating-point form for every sample count it is plausible to see. An empty sample set
//! has no percentile and is reported, never a panic.

use std::fmt;

use super::args::HardFloor;
use super::evidence::LatencyEvidence;

/// Why a latency witness fails integrity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LatencyIntegrityError {
    NoRawSamples(HardFloor),
    P99Mismatch {
        floor: HardFloor,
        claimed: u64,
        recomputed: u64,
    },
}

impl fmt::Display for LatencyIntegrityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LatencyIntegrityError::NoRawSamples(floor) => {
                write!(f, "{floor} latency witness carries no raw samples")
            }
            LatencyIntegrityError::P99Mismatch {
                floor,
                claimed,
                recomputed,
            } => write!(
                f,
                "{floor} latency witness claims p99 {claimed} ns, but its samples give {recomputed} ns"
            ),
        }
    }
}

/// The 1-based nearest rank of the 99th percentile over `count` samples; `None` for no samples.
fn p99_rank(count: usize) -> Option<usize> {
    (count > 0).then(|| (99 * count).div_ceil(100))
}

/// The nearest-rank p99 of the samples; `None` when there are none.
pub fn nearest_rank_p99(samples: &[u64]) -> Option<u64> {
    let rank = p99_rank(samples.len())?;
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    Some(sorted[rank - 1])
}

/// Check one latency witness.
pub fn check(floor: HardFloor, evidence: &LatencyEvidence) -> Result<(), LatencyIntegrityError> {
    let recomputed = nearest_rank_p99(&evidence.samples_nanos)
        .ok_or(LatencyIntegrityError::NoRawSamples(floor))?;
    if evidence.p99_nanos != recomputed {
        return Err(LatencyIntegrityError::P99Mismatch {
            floor,
            claimed: evidence.p99_nanos,
            recomputed,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn latency(p99: u64, samples: &[u64]) -> LatencyEvidence {
        LatencyEvidence {
            p99_nanos: p99,
            samples_nanos: samples.to_vec(),
        }
    }

    /// The producer's own formula, `ceil(n as f64 * 0.99)` clamped to `1..=n`.
    fn producer_rank(count: usize) -> usize {
        (((count as f64) * 0.99).ceil() as usize).clamp(1, count)
    }

    #[test]
    fn the_integer_rank_agrees_with_the_producers_formula() {
        for count in 1..=200_000 {
            assert_eq!(p99_rank(count), Some(producer_rank(count)), "n = {count}");
        }
        assert_eq!(p99_rank(0), None);
    }

    #[test]
    fn nearest_rank_p99_picks_the_ceiling_rank_of_the_sorted_samples() {
        assert_eq!(nearest_rank_p99(&[]), None);
        assert_eq!(nearest_rank_p99(&[7]), Some(7));
        // n = 100: rank 99, the second-largest.
        let hundred = (1..=100).rev().collect::<Vec<u64>>();
        assert_eq!(nearest_rank_p99(&hundred), Some(99));
        // n = 101: rank ceil(99.99) = 100.
        let hundred_one = (1..=101).collect::<Vec<u64>>();
        assert_eq!(nearest_rank_p99(&hundred_one), Some(100));
        // n = 2: rank ceil(1.98) = 2, the maximum.
        assert_eq!(nearest_rank_p99(&[5, 3]), Some(5));
    }

    #[test]
    fn check_accepts_the_recomputed_p99_and_rejects_anything_else() {
        let samples = (1..=100).collect::<Vec<u64>>();
        assert_eq!(check(HardFloor::Hf1, &latency(99, &samples)), Ok(()));
        // A mean or median substituted for p99 does not match.
        assert_eq!(
            check(HardFloor::Hf1, &latency(50, &samples)),
            Err(LatencyIntegrityError::P99Mismatch {
                floor: HardFloor::Hf1,
                claimed: 50,
                recomputed: 99,
            })
        );
        assert_eq!(
            check(HardFloor::Hf4, &latency(100, &samples)),
            Err(LatencyIntegrityError::P99Mismatch {
                floor: HardFloor::Hf4,
                claimed: 100,
                recomputed: 99,
            })
        );
        assert_eq!(
            check(HardFloor::Hf2, &latency(0, &[])),
            Err(LatencyIntegrityError::NoRawSamples(HardFloor::Hf2))
        );
        for error in [
            LatencyIntegrityError::NoRawSamples(HardFloor::Hf2),
            LatencyIntegrityError::P99Mismatch {
                floor: HardFloor::Hf1,
                claimed: 1,
                recomputed: 2,
            },
        ] {
            assert!(!error.to_string().contains('\n'));
        }
    }
}
