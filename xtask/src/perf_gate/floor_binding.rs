//! Binding: each requested floor joined to its contract row and its typed witness.
//!
//! Latency floors (HF-1, HF-2, HF-4) parse their row as `p99 < N ms`; HF-3 as `≥ N edges/sec`; HF-5
//! and HF-6 carry prose obligations whose rules live in the decisions. The witness is matched to the
//! floor's evidence kind with a typed error, never an `unwrap`, even though coherence has already
//! checked it. HF-6 also carries the witness's configured cache size from its metadata and, when HF-5
//! is requested too, HF-5's configured ceiling, for the bounded-memory rule (owner decision Q4).

use std::fmt;

use super::args::HardFloor;
use super::contract_table::ContractTable;
use super::evidence::{
    EvidenceKind, LargerThanCacheEvidence, LatencyEvidence, MemoryEvidence, ThroughputEvidence,
};
use super::evidence_index::RequestedEvidence;
use super::latency_contract_floor::{self, LatencyFloor, MalformedFloor};
use super::throughput_contract_floor::{self, ThroughputFloor};

/// What the contract obliges for one floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Obligation {
    Latency(LatencyFloor),
    Throughput(ThroughputFloor),
    /// HF-5: engine-owned RSS within a nonzero configured ceiling.
    RssWithinCeiling,
    /// HF-6: no correctness loss and no unbounded memory beyond the cache.
    LargerThanCache,
}

/// The typed witness for one floor.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Witness<'a> {
    Latency(&'a LatencyEvidence),
    Throughput(&'a ThroughputEvidence),
    Memory(&'a MemoryEvidence),
    LargerThanCache {
        evidence: &'a LargerThanCacheEvidence,
        /// The witness's own metadata `store_cache_bytes`.
        metadata_cache_bytes: usize,
        /// HF-5's configured ceiling, when HF-5 is requested in the same run.
        hf5_ceiling_bytes: Option<u64>,
    },
}

/// One requested floor, bound.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundFloor<'a> {
    pub floor: HardFloor,
    pub property: String,
    pub obligation: Obligation,
    pub witness: Witness<'a>,
}

/// Why a requested floor cannot be bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindingError {
    MissingRow(HardFloor),
    MalformedFloor {
        floor: HardFloor,
        error: MalformedFloor,
    },
    WrongKind(HardFloor),
}

impl fmt::Display for BindingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BindingError::MissingRow(floor) => write!(f, "the contract has no {floor} row"),
            BindingError::MalformedFloor { floor, error } => write!(f, "{floor}: {error}"),
            BindingError::WrongKind(floor) => {
                write!(
                    f,
                    "{floor}: the witness does not carry the floor's evidence kind"
                )
            }
        }
    }
}

fn obligation(floor: HardFloor, floor_text: &str) -> Result<Obligation, BindingError> {
    let malformed = |error| BindingError::MalformedFloor { floor, error };
    Ok(match floor {
        HardFloor::Hf1 | HardFloor::Hf2 | HardFloor::Hf4 => {
            Obligation::Latency(latency_contract_floor::parse(floor_text).map_err(malformed)?)
        }
        HardFloor::Hf3 => {
            Obligation::Throughput(throughput_contract_floor::parse(floor_text).map_err(malformed)?)
        }
        HardFloor::Hf5 => Obligation::RssWithinCeiling,
        HardFloor::Hf6 => Obligation::LargerThanCache,
    })
}

/// Bind every requested floor, in contract order.
pub fn bind<'a>(
    evidence: &RequestedEvidence<'a>,
    table: &ContractTable,
) -> Result<Vec<BoundFloor<'a>>, BindingError> {
    let hf5_ceiling_bytes = evidence
        .get(HardFloor::Hf5)
        .and_then(|observation| match &observation.evidence.kind {
            EvidenceKind::Memory(memory) => Some(memory.configured_ceiling_bytes),
            _ => None,
        });
    let mut bound = Vec::new();
    for (floor, observation) in evidence.entries() {
        let floor = *floor;
        let row = table.row(floor).ok_or(BindingError::MissingRow(floor))?;
        let obligation = obligation(floor, &row.floor_text)?;
        let witness = match (floor, &observation.evidence.kind) {
            (HardFloor::Hf1 | HardFloor::Hf2 | HardFloor::Hf4, EvidenceKind::Latency(latency)) => {
                Witness::Latency(latency)
            }
            (HardFloor::Hf3, EvidenceKind::Throughput(throughput)) => {
                Witness::Throughput(throughput)
            }
            (HardFloor::Hf5, EvidenceKind::Memory(memory)) => Witness::Memory(memory),
            (HardFloor::Hf6, EvidenceKind::LargerThanCache(larger)) => Witness::LargerThanCache {
                evidence: larger,
                metadata_cache_bytes: observation.metadata.store_cache_bytes,
                hf5_ceiling_bytes,
            },
            _ => return Err(BindingError::WrongKind(floor)),
        };
        bound.push(BoundFloor {
            floor,
            property: row.property.clone(),
            obligation,
            witness,
        });
    }
    Ok(bound)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_policy::workspace_root;
    use crate::perf_gate::baseline::fixtures;
    use crate::perf_gate::contract_table::{self, tests::table, tests::SPEC};
    use crate::perf_gate::evidence_index::index;

    #[test]
    fn every_floor_binds_to_the_real_spec_and_the_fixture() {
        let bundle = fixtures::observations("abc");
        let evidence = index(&bundle, &HardFloor::ALL).expect("index");
        let spec = contract_table::load(&workspace_root(), SPEC, &HardFloor::ALL).expect("spec");
        let bound = bind(&evidence, &spec).expect("binds");
        let obligations = bound.iter().map(|b| b.obligation).collect::<Vec<_>>();
        assert_eq!(
            obligations,
            [
                Obligation::Latency(LatencyFloor {
                    below_nanos: 1_000_000
                }),
                Obligation::Latency(LatencyFloor {
                    below_nanos: 2_000_000
                }),
                Obligation::Throughput(ThroughputFloor {
                    at_least_edges_per_sec: 50_000
                }),
                Obligation::Latency(LatencyFloor {
                    below_nanos: 5_000_000
                }),
                Obligation::RssWithinCeiling,
                Obligation::LargerThanCache,
            ]
        );
        assert!(matches!(
            bound[5].witness,
            Witness::LargerThanCache {
                metadata_cache_bytes: 256_000_000,
                hf5_ceiling_bytes: Some(512_000_000),
                ..
            }
        ));
        // Without HF-5 requested, HF-6 has no ceiling to compare against.
        let evidence = index(&bundle, &[HardFloor::Hf6]).expect("index");
        let bound = bind(&evidence, &spec).expect("binds");
        assert!(matches!(
            bound[0].witness,
            Witness::LargerThanCache {
                hf5_ceiling_bytes: None,
                ..
            }
        ));
    }

    #[test]
    fn a_missing_row_a_malformed_floor_and_a_wrong_kind_are_typed_errors() {
        let bundle = fixtures::observations("abc");
        let evidence = index(&bundle, &[HardFloor::Hf1, HardFloor::Hf3]).expect("index");
        let only_hf1 = contract_table::parse(&table("| HF-1 | lookup | **p99 < 1 ms** | n |"), &[])
            .expect("parses");
        assert_eq!(
            bind(&evidence, &only_hf1),
            Err(BindingError::MissingRow(HardFloor::Hf3))
        );
        let malformed = contract_table::parse(
            &table("| HF-1 | lookup | **p99 <= 1 ms** | n |\n| HF-3 | ingest | **≥ 5 edges/sec** | n |"),
            &[],
        )
        .expect("parses");
        assert!(matches!(
            bind(&evidence, &malformed),
            Err(BindingError::MalformedFloor {
                floor: HardFloor::Hf1,
                ..
            })
        ));
        let mut wrong = fixtures::observations("abc");
        wrong[3].evidence.kind = wrong[1].evidence.kind.clone();
        let evidence = index(&wrong, &[HardFloor::Hf3]).expect("index");
        let spec = contract_table::load(&workspace_root(), SPEC, &HardFloor::ALL).expect("spec");
        assert_eq!(
            bind(&evidence, &spec),
            Err(BindingError::WrongKind(HardFloor::Hf3))
        );
        for error in [
            BindingError::MissingRow(HardFloor::Hf3),
            BindingError::WrongKind(HardFloor::Hf3),
        ] {
            assert!(!error.to_string().contains('\n'));
        }
    }
}
