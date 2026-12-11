//! `perf_gate::provenance_agreement`: every requested witness was measured under one provenance.
//!
//! The producer's `harness::provenance::RunProvenance` names this module as the place where its
//! `dedicated_host_acknowledged` flag is cross-checked. Across every requested witness these fields
//! must agree (owner decision Q3, 2026-12-11): the `RunProvenance` fields `commit_id`,
//! `storage_medium` and `dedicated_host_acknowledged`, and the metadata fields `platform` and
//! `runtime_flavor`. The agreed acknowledgment must then be `true`: an internally consistent
//! all-`false` bundle is not authoritative dedicated-host evidence. Values are compared exactly.

use std::fmt;

use super::args::HardFloor;
use super::evidence::ReproducibilityMetadata;

/// The fields that must agree, in check order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProvenanceField {
    CommitId,
    StorageMedium,
    DedicatedHostAcknowledged,
    Platform,
    RuntimeFlavor,
}

impl ProvenanceField {
    pub const ALL: [ProvenanceField; 5] = [
        ProvenanceField::CommitId,
        ProvenanceField::StorageMedium,
        ProvenanceField::DedicatedHostAcknowledged,
        ProvenanceField::Platform,
        ProvenanceField::RuntimeFlavor,
    ];

    pub fn name(self) -> &'static str {
        match self {
            ProvenanceField::CommitId => "commit_id",
            ProvenanceField::StorageMedium => "storage_medium",
            ProvenanceField::DedicatedHostAcknowledged => "dedicated_host_acknowledged",
            ProvenanceField::Platform => "platform",
            ProvenanceField::RuntimeFlavor => "runtime_flavor",
        }
    }

    fn value(self, metadata: &ReproducibilityMetadata) -> String {
        match self {
            ProvenanceField::CommitId => metadata.commit_id.clone(),
            ProvenanceField::StorageMedium => metadata.storage_medium.clone(),
            ProvenanceField::DedicatedHostAcknowledged => {
                metadata.dedicated_host_acknowledged.to_string()
            }
            ProvenanceField::Platform => metadata.platform.clone(),
            ProvenanceField::RuntimeFlavor => metadata.runtime_flavor.clone(),
        }
    }
}

/// Why the requested witnesses do not share one provenance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProvenanceError {
    /// The first field, in check order, on which two witnesses differ: the first witness and its value,
    /// and the first witness that differs from it.
    Disagreement {
        field: ProvenanceField,
        first: (HardFloor, String),
        other: (HardFloor, String),
    },
    UnacknowledgedDedicatedHost,
}

impl fmt::Display for ProvenanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProvenanceError::Disagreement {
                field,
                first,
                other,
            } => write!(
                f,
                "provenance mismatch: {} is {:?} for {} but {:?} for {}",
                field.name(),
                first.1,
                first.0,
                other.1,
                other.0
            ),
            ProvenanceError::UnacknowledgedDedicatedHost => write!(
                f,
                "provenance: the requested witnesses were not measured on an acknowledged dedicated host"
            ),
        }
    }
}

/// Check the requested witnesses' provenance.
pub fn check(witnesses: &[(HardFloor, &ReproducibilityMetadata)]) -> Result<(), ProvenanceError> {
    let Some((first_floor, first)) = witnesses.first() else {
        return Ok(());
    };
    for field in ProvenanceField::ALL {
        let expected = field.value(first);
        if let Some((floor, value)) = witnesses
            .iter()
            .map(|(floor, metadata)| (*floor, field.value(metadata)))
            .find(|(_, value)| *value != expected)
        {
            return Err(ProvenanceError::Disagreement {
                field,
                first: (*first_floor, expected),
                other: (floor, value),
            });
        }
    }
    if !first.dedicated_host_acknowledged {
        return Err(ProvenanceError::UnacknowledgedDedicatedHost);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf_gate::baseline::fixtures;

    fn metadata() -> Vec<ReproducibilityMetadata> {
        fixtures::observations("abc")
            .into_iter()
            .skip(1)
            .take(6)
            .map(|observation| observation.metadata)
            .collect()
    }

    fn witnesses(all: &[ReproducibilityMetadata]) -> Vec<(HardFloor, &ReproducibilityMetadata)> {
        HardFloor::ALL.into_iter().zip(all).collect()
    }

    type Edit = fn(&mut ReproducibilityMetadata);

    #[test]
    fn agreeing_acknowledged_witnesses_pass() {
        let all = metadata();
        assert_eq!(check(&witnesses(&all)), Ok(()));
        assert_eq!(check(&witnesses(&all[..1])), Ok(()));
        assert_eq!(check(&[]), Ok(()));
    }

    #[test]
    fn a_disagreement_in_each_field_is_rejected() {
        let cases: [(Edit, ProvenanceField, &str, &str); 5] = [
            (
                |m| m.commit_id = "def".to_owned(),
                ProvenanceField::CommitId,
                "abc",
                "def",
            ),
            (
                |m| m.storage_medium = "sata-ssd".to_owned(),
                ProvenanceField::StorageMedium,
                "nvme-ssd",
                "sata-ssd",
            ),
            (
                |m| m.dedicated_host_acknowledged = false,
                ProvenanceField::DedicatedHostAcknowledged,
                "true",
                "false",
            ),
            (
                |m| m.platform = "x86_64-linux".to_owned(),
                ProvenanceField::Platform,
                "aarch64-macos, 8 logical CPUs",
                "x86_64-linux",
            ),
            (
                |m| m.runtime_flavor = "MultiThread".to_owned(),
                ProvenanceField::RuntimeFlavor,
                "CurrentThread",
                "MultiThread",
            ),
        ];
        for (edit, field, first, other) in cases {
            let mut all = metadata();
            edit(&mut all[4]);
            assert_eq!(
                check(&witnesses(&all)),
                Err(ProvenanceError::Disagreement {
                    field,
                    first: (HardFloor::Hf1, first.to_owned()),
                    other: (HardFloor::Hf5, other.to_owned()),
                }),
                "{}",
                field.name()
            );
        }
        // Values are compared exactly: surrounding whitespace is a different value.
        let mut all = metadata();
        all[2].platform.push(' ');
        assert!(matches!(
            check(&witnesses(&all)),
            Err(ProvenanceError::Disagreement {
                field: ProvenanceField::Platform,
                ..
            })
        ));
        // The first field in check order is the one reported.
        let mut all = metadata();
        all[1].runtime_flavor = "MultiThread".to_owned();
        all[3].storage_medium = "hdd".to_owned();
        assert!(matches!(
            check(&witnesses(&all)),
            Err(ProvenanceError::Disagreement {
                field: ProvenanceField::StorageMedium,
                ..
            })
        ));
    }

    #[test]
    fn an_all_false_acknowledgment_is_rejected() {
        let mut all = metadata();
        for m in &mut all {
            m.dedicated_host_acknowledged = false;
        }
        assert_eq!(
            check(&witnesses(&all)),
            Err(ProvenanceError::UnacknowledgedDedicatedHost)
        );
        assert_eq!(
            check(&witnesses(&all[..1])),
            Err(ProvenanceError::UnacknowledgedDedicatedHost)
        );
        let text = ProvenanceError::UnacknowledgedDedicatedHost.to_string();
        assert!(text.starts_with("provenance"), "{text}");
    }
}
