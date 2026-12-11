//! The decisions: one disposition per bound floor, from the witness and the obligation alone.
//!
//! - **Latency (HF-1, HF-2, HF-4):** `Pass` when the witness's p99 is strictly below the floor, else
//!   `Miss`.
//! - **Throughput (HF-3):** the unit must be exactly `edges` and the elapsed time nonzero, else
//!   `Incomparable` (the witness does not measure the obligation). `Pass` when
//!   `items × 10⁹ ≥ floor × elapsed_nanos`, compared exactly in `u128`, else `Miss`.
//! - **Memory (HF-5):** a zero configured ceiling is `Incomparable`; `Pass` when engine-owned RSS ≤ the
//!   ceiling, else `Miss`.
//! - **Larger than cache (HF-6, owner decision Q4)**, checked in this order:
//!   1. cache-metadata coherence: the witness's `configured_cache_bytes` must equal its metadata's
//!      `store_cache_bytes`, else `Incomparable`;
//!   2. workload qualification: `dataset_bytes > configured_cache_bytes`, else `NotQualified`;
//!   3. correctness: `observed_checksum == expected_checksum` and termination `Completed`, else `Miss`;
//!   4. bounded memory: with HF-5 requested, `peak_memory_bytes ≤` HF-5's configured ceiling (a zero
//!      ceiling is `Incomparable`), else `Miss`; without HF-5 requested, `Incomparable`.

use std::fmt;

use super::evidence::WorkloadTermination;
use super::floor_binding::{BoundFloor, Obligation, Witness};
use super::throughput_contract_floor::UNIT;

/// One floor's disposition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Pass,
    Miss,
    Incomparable,
    NotQualified,
}

impl fmt::Display for Disposition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Disposition::Pass => "Pass",
            Disposition::Miss => "Miss",
            Disposition::Incomparable => "Incomparable",
            Disposition::NotQualified => "NotQualified",
        })
    }
}

/// A disposition with the measured evidence and the reason, each one line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub disposition: Disposition,
    pub evidence: String,
    pub reason: String,
}

fn decision(disposition: Disposition, evidence: String, reason: impl Into<String>) -> Decision {
    Decision {
        disposition,
        evidence,
        reason: reason.into(),
    }
}

/// Decide one bound floor. An obligation and witness of different kinds cannot be compared.
pub fn decide(bound: &BoundFloor<'_>) -> Decision {
    match (bound.obligation, bound.witness) {
        (Obligation::Latency(floor), Witness::Latency(latency)) => {
            let evidence = format!(
                "p99 {} ns over {} samples",
                latency.p99_nanos,
                latency.samples_nanos.len()
            );
            if latency.p99_nanos < floor.below_nanos {
                decision(Disposition::Pass, evidence, "p99 is below the floor")
            } else {
                decision(Disposition::Miss, evidence, "p99 is not below the floor")
            }
        }
        (Obligation::Throughput(floor), Witness::Throughput(throughput)) => {
            let evidence = format!(
                "{} {:?} in {} ns",
                throughput.items_completed, throughput.unit, throughput.elapsed_nanos
            );
            if throughput.unit != UNIT {
                return decision(
                    Disposition::Incomparable,
                    evidence,
                    format!("the unit is not {UNIT:?}"),
                );
            }
            if throughput.elapsed_nanos == 0 {
                return decision(Disposition::Incomparable, evidence, "zero elapsed time");
            }
            let done = u128::from(throughput.items_completed) * 1_000_000_000;
            let needed =
                u128::from(floor.at_least_edges_per_sec) * u128::from(throughput.elapsed_nanos);
            if done >= needed {
                decision(Disposition::Pass, evidence, "the rate meets the floor")
            } else {
                decision(Disposition::Miss, evidence, "the rate is below the floor")
            }
        }
        (Obligation::RssWithinCeiling, Witness::Memory(memory)) => {
            let evidence = format!(
                "RSS {} B, ceiling {} B",
                memory.engine_owned_rss_bytes, memory.configured_ceiling_bytes
            );
            if memory.configured_ceiling_bytes == 0 {
                decision(
                    Disposition::Incomparable,
                    evidence,
                    "zero configured ceiling",
                )
            } else if memory.engine_owned_rss_bytes <= memory.configured_ceiling_bytes {
                decision(Disposition::Pass, evidence, "RSS is within the ceiling")
            } else {
                decision(Disposition::Miss, evidence, "RSS exceeds the ceiling")
            }
        }
        (
            Obligation::LargerThanCache,
            Witness::LargerThanCache {
                evidence: larger,
                metadata_cache_bytes,
                hf5_ceiling_bytes,
            },
        ) => {
            let evidence = format!(
                "dataset {} B, cache {} B, checksum {}, {:?}, peak {} B",
                larger.dataset_bytes,
                larger.configured_cache_bytes,
                if larger.observed_checksum == larger.expected_checksum {
                    "equal"
                } else {
                    "differs"
                },
                larger.termination,
                larger.peak_memory_bytes
            );
            if u64::try_from(metadata_cache_bytes).ok() != Some(larger.configured_cache_bytes) {
                return decision(
                    Disposition::Incomparable,
                    evidence,
                    "the witness's cache size disagrees with its metadata",
                );
            }
            if larger.dataset_bytes <= larger.configured_cache_bytes {
                return decision(
                    Disposition::NotQualified,
                    evidence,
                    "the dataset does not exceed the cache",
                );
            }
            if larger.observed_checksum != larger.expected_checksum {
                return decision(
                    Disposition::Miss,
                    evidence,
                    "correctness loss: checksum differs",
                );
            }
            if larger.termination != WorkloadTermination::Completed {
                return decision(Disposition::Miss, evidence, "the workload did not complete");
            }
            match hf5_ceiling_bytes {
                None => decision(
                    Disposition::Incomparable,
                    evidence,
                    "bounded memory needs HF-5 requested in the same run",
                ),
                Some(0) => decision(Disposition::Incomparable, evidence, "zero HF-5 ceiling"),
                Some(ceiling) if larger.peak_memory_bytes <= ceiling => decision(
                    Disposition::Pass,
                    evidence,
                    "correct, complete and within the HF-5 ceiling",
                ),
                Some(_) => decision(
                    Disposition::Miss,
                    evidence,
                    "peak memory exceeds the HF-5 ceiling",
                ),
            }
        }
        _ => decision(
            Disposition::Incomparable,
            String::from("-"),
            "the witness does not match the obligation's kind",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf_gate::args::HardFloor;
    use crate::perf_gate::evidence::{
        LargerThanCacheEvidence, LatencyEvidence, MemoryEvidence, ThroughputEvidence,
    };
    use crate::perf_gate::latency_contract_floor::LatencyFloor;
    use crate::perf_gate::throughput_contract_floor::ThroughputFloor;

    fn bound<'a>(obligation: Obligation, witness: Witness<'a>) -> BoundFloor<'a> {
        BoundFloor {
            floor: HardFloor::Hf1,
            property: "p".to_owned(),
            obligation,
            witness,
        }
    }

    fn latency_disposition(p99: u64, floor: u64) -> Disposition {
        let evidence = LatencyEvidence {
            p99_nanos: p99,
            samples_nanos: vec![p99],
        };
        decide(&bound(
            Obligation::Latency(LatencyFloor { below_nanos: floor }),
            Witness::Latency(&evidence),
        ))
        .disposition
    }

    #[test]
    fn latency_passes_strictly_below_the_floor() {
        assert_eq!(latency_disposition(999_999, 1_000_000), Disposition::Pass);
        assert_eq!(latency_disposition(1_000_000, 1_000_000), Disposition::Miss);
        assert_eq!(latency_disposition(1_000_001, 1_000_000), Disposition::Miss);
        assert_eq!(latency_disposition(0, 1), Disposition::Pass);
    }

    fn throughput_disposition(items: u64, elapsed: u64, unit: &str, floor: u64) -> Disposition {
        let evidence = ThroughputEvidence {
            items_completed: items,
            elapsed_nanos: elapsed,
            unit: unit.to_owned(),
        };
        decide(&bound(
            Obligation::Throughput(ThroughputFloor {
                at_least_edges_per_sec: floor,
            }),
            Witness::Throughput(&evidence),
        ))
        .disposition
    }

    #[test]
    fn throughput_meets_the_floor_inclusively_with_exact_arithmetic() {
        let second = 1_000_000_000;
        assert_eq!(
            throughput_disposition(50_000, second, "edges", 50_000),
            Disposition::Pass
        );
        assert_eq!(
            throughput_disposition(49_999, second, "edges", 50_000),
            Disposition::Miss
        );
        // 100,000 edges in 2 s + 1 ns is just under 50,000/s.
        assert_eq!(
            throughput_disposition(100_000, 2 * second + 1, "edges", 50_000),
            Disposition::Miss
        );
        assert_eq!(
            throughput_disposition(100_000, 2 * second, "edges", 50_000),
            Disposition::Pass
        );
        // No overflow at the extremes.
        assert_eq!(
            throughput_disposition(u64::MAX, u64::MAX, "edges", 1_000_000_000),
            Disposition::Pass
        );
        assert_eq!(
            throughput_disposition(u64::MAX, u64::MAX, "edges", u64::MAX),
            Disposition::Miss
        );
        assert_eq!(
            throughput_disposition(1, 0, "edges", 1),
            Disposition::Incomparable
        );
        for unit in ["queries", "Edges", "edges ", ""] {
            assert_eq!(
                throughput_disposition(60_000, second, unit, 50_000),
                Disposition::Incomparable,
                "{unit:?}"
            );
        }
    }

    fn memory_disposition(rss: u64, ceiling: u64) -> Disposition {
        let evidence = MemoryEvidence {
            engine_owned_rss_bytes: rss,
            configured_ceiling_bytes: ceiling,
        };
        decide(&bound(
            Obligation::RssWithinCeiling,
            Witness::Memory(&evidence),
        ))
        .disposition
    }

    #[test]
    fn memory_passes_within_a_nonzero_ceiling() {
        assert_eq!(memory_disposition(10, 10), Disposition::Pass);
        assert_eq!(memory_disposition(11, 10), Disposition::Miss);
        assert_eq!(memory_disposition(0, 0), Disposition::Incomparable);
    }

    fn larger() -> LargerThanCacheEvidence {
        LargerThanCacheEvidence {
            dataset_bytes: 2_000,
            configured_cache_bytes: 1_000,
            expected_checksum: 7,
            observed_checksum: 7,
            termination: WorkloadTermination::Completed,
            peak_memory_bytes: 1_500,
        }
    }

    fn larger_disposition(
        evidence: LargerThanCacheEvidence,
        metadata_cache_bytes: usize,
        hf5_ceiling_bytes: Option<u64>,
    ) -> Decision {
        decide(&bound(
            Obligation::LargerThanCache,
            Witness::LargerThanCache {
                evidence: &evidence,
                metadata_cache_bytes,
                hf5_ceiling_bytes,
            },
        ))
    }

    /// One edit to the larger-than-cache witness.
    type Edit = fn(&mut LargerThanCacheEvidence);

    #[test]
    fn larger_than_cache_applies_each_rule_in_order() {
        let pass = larger_disposition(larger(), 1_000, Some(1_500));
        assert_eq!(pass.disposition, Disposition::Pass);
        let cases: [(Edit, usize, Option<u64>, Disposition); 9] = [
            (|_| {}, 999, Some(1_500), Disposition::Incomparable),
            (
                |e| e.dataset_bytes = 1_000,
                1_000,
                Some(1_500),
                Disposition::NotQualified,
            ),
            (
                |e| e.dataset_bytes = 999,
                1_000,
                Some(1_500),
                Disposition::NotQualified,
            ),
            (
                |e| e.observed_checksum = 8,
                1_000,
                Some(1_500),
                Disposition::Miss,
            ),
            (
                |e| e.termination = WorkloadTermination::TimedOut,
                1_000,
                Some(1_500),
                Disposition::Miss,
            ),
            (
                |e| e.termination = WorkloadTermination::Panicked,
                1_000,
                Some(1_500),
                Disposition::Miss,
            ),
            (|_| {}, 1_000, Some(1_499), Disposition::Miss),
            (|_| {}, 1_000, None, Disposition::Incomparable),
            (|_| {}, 1_000, Some(0), Disposition::Incomparable),
        ];
        for (edit, metadata_cache, ceiling, expected) in cases {
            let mut evidence = larger();
            edit(&mut evidence);
            let decision = larger_disposition(evidence, metadata_cache, ceiling);
            assert_eq!(decision.disposition, expected, "{decision:?}");
            assert!(!decision.reason.contains('\n') && !decision.evidence.contains('\n'));
        }
        // Order: an incoherent cache size is reported before a failed qualification or checksum.
        let mut evidence = larger();
        evidence.dataset_bytes = 1;
        evidence.observed_checksum = 0;
        assert_eq!(
            larger_disposition(evidence, 5, Some(1_500)).disposition,
            Disposition::Incomparable
        );
        // Qualification before correctness.
        let mut evidence = larger();
        evidence.dataset_bytes = 1;
        evidence.observed_checksum = 0;
        assert_eq!(
            larger_disposition(evidence, 1_000, Some(1_500)).disposition,
            Disposition::NotQualified
        );
    }

    #[test]
    fn a_kind_mismatch_is_incomparable() {
        let memory = MemoryEvidence {
            engine_owned_rss_bytes: 1,
            configured_ceiling_bytes: 1,
        };
        let decision = decide(&bound(
            Obligation::Latency(LatencyFloor { below_nanos: 1 }),
            Witness::Memory(&memory),
        ));
        assert_eq!(decision.disposition, Disposition::Incomparable);
    }
}
