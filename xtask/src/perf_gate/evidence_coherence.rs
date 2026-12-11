//! Bundle coherence: the schema version of every record, and the shape of every requested witness.
//!
//! - Every record, requested or not, carries schema version exactly 1: the version identifies the
//!   bundle format, so a mixed bundle is incoherent as a whole.
//! - A requested hard floor's records must be hard-floor witnesses (`HardFloorWitness` coordinate)
//!   whose evidence kind is the kind the subject requires, compared by enum discriminant.
//! - The canonical subjects (`ProtocolOverhead`, `ReadExecutorScaling`) accept any coordinate and kind
//!   and may repeat, because the producer appends them.
//! - Records of an unrequested hard floor are not inspected beyond their schema version, so an invalid
//!   witness for a floor nobody asked about cannot fail a run. This is the chosen reading of story S7:
//!   the schema version names the bundle format, not a witness, so a record in another format (even
//!   an unrequested or canonical one) makes the whole sidecar unreadable as this format, while every
//!   witness-level defect of an unrequested floor (kind, coordinate, duplicates, samples, metadata) is
//!   never seen.

use std::fmt;

use super::args::HardFloor;
use super::evidence::{EvidenceKind, Observation, ObservationCoordinate};

/// The only evidence schema version.
pub const SCHEMA_VERSION: u32 = 1;

/// The evidence kind each hard floor's witness carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KindName {
    Latency,
    Throughput,
    Memory,
    LargerThanCache,
}

impl KindName {
    pub fn of(kind: &EvidenceKind) -> KindName {
        match kind {
            EvidenceKind::Latency(_) => KindName::Latency,
            EvidenceKind::Throughput(_) => KindName::Throughput,
            EvidenceKind::Memory(_) => KindName::Memory,
            EvidenceKind::LargerThanCache(_) => KindName::LargerThanCache,
        }
    }

    pub fn required_by(floor: HardFloor) -> KindName {
        match floor {
            HardFloor::Hf1 | HardFloor::Hf2 | HardFloor::Hf4 => KindName::Latency,
            HardFloor::Hf3 => KindName::Throughput,
            HardFloor::Hf5 => KindName::Memory,
            HardFloor::Hf6 => KindName::LargerThanCache,
        }
    }
}

/// Why the bundle is incoherent; `index` is the record's position in the bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoherenceError {
    UnsupportedSchemaVersion {
        index: usize,
        version: u32,
    },
    NotAHardFloorWitness {
        index: usize,
        floor: HardFloor,
    },
    WrongKind {
        index: usize,
        floor: HardFloor,
        expected: KindName,
        found: KindName,
    },
}

impl fmt::Display for CoherenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoherenceError::UnsupportedSchemaVersion { index, version } => write!(
                f,
                "record {index} has schema version {version}, expected {SCHEMA_VERSION}"
            ),
            CoherenceError::NotAHardFloorWitness { index, floor } => write!(
                f,
                "record {index} ({floor}) is not at the HardFloorWitness coordinate"
            ),
            CoherenceError::WrongKind {
                index,
                floor,
                expected,
                found,
            } => write!(
                f,
                "record {index} ({floor}) carries {found:?} evidence, expected {expected:?}"
            ),
        }
    }
}

/// Check the bundle's coherence for the requested floors.
pub fn check(bundle: &[Observation], requested: &[HardFloor]) -> Result<(), CoherenceError> {
    for (index, observation) in bundle.iter().enumerate() {
        let version = observation.evidence.schema_version;
        if version != SCHEMA_VERSION {
            return Err(CoherenceError::UnsupportedSchemaVersion { index, version });
        }
    }
    for (index, observation) in bundle.iter().enumerate() {
        let Some(floor) = HardFloor::of_subject(observation.evidence.subject) else {
            continue;
        };
        if !requested.contains(&floor) {
            continue;
        }
        if observation.coordinate != ObservationCoordinate::HardFloorWitness {
            return Err(CoherenceError::NotAHardFloorWitness { index, floor });
        }
        let (expected, found) = (
            KindName::required_by(floor),
            KindName::of(&observation.evidence.kind),
        );
        if expected != found {
            return Err(CoherenceError::WrongKind {
                index,
                floor,
                expected,
                found,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf_gate::baseline::fixtures;
    use crate::perf_gate::evidence::{decode_bundle, LatencyEvidence};
    use serde_json::json;

    fn all() -> Vec<HardFloor> {
        HardFloor::ALL.to_vec()
    }

    #[test]
    fn the_fixture_bundle_is_coherent_for_every_request() {
        let bundle = fixtures::observations("abc");
        assert_eq!(check(&bundle, &all()), Ok(()));
        assert_eq!(check(&bundle, &[HardFloor::Hf3]), Ok(()));
        assert_eq!(check(&[], &all()), Ok(()));
    }

    #[test]
    fn every_record_must_carry_schema_version_one() {
        for (index, version) in [(0, 2), (3, 0)] {
            let mut bundle = fixtures::observations("abc");
            bundle[index].evidence.schema_version = version;
            assert_eq!(
                check(&bundle, &[HardFloor::Hf1]),
                Err(CoherenceError::UnsupportedSchemaVersion { index, version })
            );
        }
    }

    #[test]
    fn a_requested_witness_must_have_its_subjects_kind_and_coordinate() {
        let mut bundle = fixtures::observations("abc");
        bundle[1].evidence.kind = bundle[3].evidence.kind.clone();
        assert_eq!(
            check(&bundle, &[HardFloor::Hf1]),
            Err(CoherenceError::WrongKind {
                index: 1,
                floor: HardFloor::Hf1,
                expected: KindName::Latency,
                found: KindName::Throughput,
            })
        );
        for (index, floor, donor) in [
            (3, HardFloor::Hf3, 1),
            (5, HardFloor::Hf5, 6),
            (6, HardFloor::Hf6, 5),
        ] {
            let mut bundle = fixtures::observations("abc");
            bundle[index].evidence.kind = bundle[donor].evidence.kind.clone();
            assert!(
                matches!(check(&bundle, &[floor]), Err(CoherenceError::WrongKind { floor: f, .. }) if f == floor),
                "{floor}"
            );
        }
        let mut bundle = fixtures::observations("abc");
        bundle[2].coordinate = ObservationCoordinate::ProtocolLayer("wire".to_owned());
        assert_eq!(
            check(&bundle, &[HardFloor::Hf2]),
            Err(CoherenceError::NotAHardFloorWitness {
                index: 2,
                floor: HardFloor::Hf2,
            })
        );
    }

    #[test]
    fn canonical_records_accept_any_coordinate_and_kind_and_may_repeat() {
        let mut value = fixtures::bundle("abc");
        let array = value.as_array_mut().expect("array");
        for kind in [
            json!({"Memory": {"engine_owned_rss_bytes": 1, "configured_ceiling_bytes": 1}}),
            json!({"LargerThanCache": {"dataset_bytes": 1, "configured_cache_bytes": 1, "expected_checksum": 1,
                "observed_checksum": 2, "termination": "Panicked", "peak_memory_bytes": 1}}),
        ] {
            for (subject, coordinate) in [
                ("ProtocolOverhead", json!("HardFloorWitness")),
                ("ReadExecutorScaling", json!({"ProtocolLayer": "grpc"})),
            ] {
                array.push(json!({
                    "metadata": fixtures::metadata("abc"),
                    "coordinate": coordinate,
                    "evidence": {"schema_version": 1, "subject": subject, "kind": kind.clone()}
                }));
            }
        }
        let bundle = decode_bundle(&value.to_string()).expect("decodes");
        assert_eq!(bundle.len(), 12);
        assert_eq!(check(&bundle, &all()), Ok(()));
    }

    #[test]
    fn an_invalid_unrequested_witness_cannot_fail_the_check() {
        let mut bundle = fixtures::observations("abc");
        bundle[1].evidence.kind = bundle[5].evidence.kind.clone();
        bundle[2].coordinate = ObservationCoordinate::ProtocolLayer("x".to_owned());
        let mut duplicate = bundle[4].clone();
        duplicate.evidence.kind = EvidenceKind::Latency(LatencyEvidence {
            p99_nanos: 0,
            samples_nanos: Vec::new(),
        });
        bundle.push(duplicate);
        assert_eq!(check(&bundle, &[HardFloor::Hf5, HardFloor::Hf6]), Ok(()));
        assert!(check(&bundle, &[HardFloor::Hf1]).is_err());
    }

    #[test]
    fn every_coherence_error_renders_one_line() {
        for error in [
            CoherenceError::UnsupportedSchemaVersion {
                index: 0,
                version: 2,
            },
            CoherenceError::NotAHardFloorWitness {
                index: 1,
                floor: HardFloor::Hf1,
            },
            CoherenceError::WrongKind {
                index: 1,
                floor: HardFloor::Hf1,
                expected: KindName::Latency,
                found: KindName::Memory,
            },
        ] {
            let text = error.to_string();
            assert!(!text.contains('\n'), "{text}");
        }
    }
}
