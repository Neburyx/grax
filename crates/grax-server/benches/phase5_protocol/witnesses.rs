//! Shared hard-floor witness persistence (21c-S24, growing through S25–S28/S31).
//!
//! Each of HF-1..HF-6's own producer story converts its own raw sampled measurement into ONE
//! [`super::observation::ObservationCoordinate::HardFloorWitness`]-coordinate `Observation` and
//! persists it through [`persist_hard_floor_witness`] — the ONE shared tail every hard-floor producer
//! funnels through, so the persistence contract (reject a non-hard-floor subject, validate metadata,
//! one atomic write) is defined once rather than duplicated across all six floors.
//!
//! Unlike `harness::protocol_overhead`'s own accumulating `ProtocolLayer` subject (21c-S22, which must
//! explicitly `reset_subject` before a fresh multi-layer bundle accumulates), a hard floor's own
//! `EvidenceSubject` already uniquely identifies which floor produced it — `harness::sink::
//! write_fragment`'s own established hard-floor REPLACE semantics (`is_hard_floor_subject`, 21c-S6/S7)
//! already ensure at most one witness persists per floor per baseline, so no separate `reset_subject`
//! call is needed here.

use super::evidence::{
    is_hard_floor_subject, validate_evidence_bundle, EvidenceKind, EvidenceRecord,
    EvidenceSchemaVersion, EvidenceSubject, EvidenceValidationError,
};
use super::metadata::{MetadataError, ReproducibilityMetadata};
use super::observation::{Observation, ObservationCoordinate};
use super::sink::{self, SinkError};
use std::path::Path;

/// Why [`persist_hard_floor_witness`] failed. `NotAHardFloorSubject`/`MetadataValidation` are both
/// checked BEFORE any sidecar mutation. `Sink` surfaces from the underlying `write_fragment` call,
/// which itself performs the schema-version/evidence-semantic validation `harness::sink` already
/// established (21c-S6/S7/S20).
#[derive(Debug)]
pub(crate) enum HardFloorWitnessError {
    /// `subject` was one of the two CANONICAL measurements (`ProtocolOverhead`/`ReadExecutorScaling`),
    /// never a hard floor — checked before touching the sidecar at all, since this module's own
    /// persistence contract is exclusively for HF-1..HF-6.
    NotAHardFloorSubject {
        subject: EvidenceSubject,
    },
    MetadataValidation(MetadataError),
    Sink(SinkError),
}

impl std::fmt::Display for HardFloorWitnessError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HardFloorWitnessError::NotAHardFloorSubject { subject } => write!(
                f,
                "{subject:?} is not one of the six hard-floor subjects HF-1..HF-6"
            ),
            HardFloorWitnessError::MetadataValidation(err) => {
                write!(f, "hard-floor witness metadata failed validation: {err:?}")
            }
            HardFloorWitnessError::Sink(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for HardFloorWitnessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            HardFloorWitnessError::NotAHardFloorSubject { .. }
            | HardFloorWitnessError::MetadataValidation(_) => None,
            HardFloorWitnessError::Sink(err) => Some(err),
        }
    }
}

impl From<SinkError> for HardFloorWitnessError {
    fn from(err: SinkError) -> Self {
        HardFloorWitnessError::Sink(err)
    }
}

/// Wraps `kind` in one `Observation` tagged `subject`/`ObservationCoordinate::HardFloorWitness`
/// alongside `metadata`, and persists it via ONE `harness::sink::write_fragment` call —
/// `write_fragment`'s own established hard-floor REPLACE semantics ensure this is the complete,
/// up-to-date witness for `subject` under `baseline` afterward, whether or not one already existed.
/// Rejects `subject` unless it is genuinely one of HF-1..HF-6 (`is_hard_floor_subject`), and rejects
/// invalid `metadata` — BOTH checked before any sidecar mutation, matching
/// `harness::protocol_overhead`'s own established validate-before-mutate discipline (21c-S22).
pub(crate) fn persist_hard_floor_witness(
    base_dir: &Path,
    baseline: &str,
    metadata: &ReproducibilityMetadata,
    subject: EvidenceSubject,
    kind: EvidenceKind,
) -> Result<(), HardFloorWitnessError> {
    if !is_hard_floor_subject(subject) {
        return Err(HardFloorWitnessError::NotAHardFloorSubject { subject });
    }
    metadata
        .validate()
        .map_err(HardFloorWitnessError::MetadataValidation)?;

    let observation = Observation {
        metadata: metadata.clone(),
        coordinate: ObservationCoordinate::HardFloorWitness,
        evidence: EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject,
            kind,
        },
    };
    sink::write_fragment(base_dir, baseline, &[observation])?;
    Ok(())
}

/// Every subject one complete 21c invocation must cover: the two canonical measurement subjects plus
/// HF-1..HF-6 (21c-S32).
pub(crate) const REQUIRED_EVIDENCE_SUBJECTS: [EvidenceSubject; 8] = [
    EvidenceSubject::ProtocolOverhead,
    EvidenceSubject::ReadExecutorScaling,
    EvidenceSubject::Hf1IndexedPointLookup,
    EvidenceSubject::Hf2OneHopExpansion,
    EvidenceSubject::Hf3BatchedIngestThroughput,
    EvidenceSubject::Hf4ImmediateCommitLatency,
    EvidenceSubject::Hf5EngineRssCeiling,
    EvidenceSubject::Hf6LargerThanCache,
];

/// Why a run's evidence bundle is NOT a complete record of one 21c invocation (21c-S32). Typed rather
/// than an immediate panic so the rule is directly testable against a synthetic bundle, without running
/// the whole benchmark binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EvidenceRunError {
    /// A required subject published nothing at all.
    MissingSubject(EvidenceSubject),
    /// Some observation is not a semantically valid evidence record.
    InvalidRecord(EvidenceValidationError),
}

/// Checks a whole run's bundle: semantically valid throughout, and covering every required subject.
///
/// **The one-observation-per-hard-floor-subject rule is deliberately NOT reimplemented here.**
/// [`validate_evidence_bundle`] already enforces it (returning `DuplicateSubject`), so duplicating the
/// invariant would create two places for it to drift; a second witness for a hard-floor subject is
/// therefore reported as `InvalidRecord`. What this function adds is the COVERAGE half that no existing
/// check performs: that every required subject published at LEAST one observation, which is what makes
/// "one complete invocation" verifiable rather than merely intended.
///
/// The two CANONICAL subjects are deliberately unbounded: `ReadExecutorScaling` emits a
/// latency/throughput pair per curve point and `ProtocolOverhead` one per protocol layer, so any fixed
/// count would be wrong for both.
///
/// Decides no threshold, budget, or pass/fail disposition — presence and validity only. Every
/// disposition belongs to 21e.
pub(crate) fn check_evidence_run_is_complete(
    bundle: &[Observation],
) -> Result<(), EvidenceRunError> {
    validate_evidence_bundle(
        &bundle
            .iter()
            .map(|observation| observation.evidence.clone())
            .collect::<Vec<_>>(),
    )
    .map_err(EvidenceRunError::InvalidRecord)?;

    for subject in REQUIRED_EVIDENCE_SUBJECTS {
        if !bundle
            .iter()
            .any(|observation| observation.evidence.subject == subject)
        {
            return Err(EvidenceRunError::MissingSubject(subject));
        }
    }
    Ok(())
}

/// [`check_evidence_run_is_complete`], panicking on failure — the form the benchmark binary needs,
/// since it has no other way to fail and an incomplete evidence run must fail loudly rather than
/// publish silently.
pub(crate) fn assert_evidence_run_is_complete(bundle: &[Observation]) {
    if let Err(error) = check_evidence_run_is_complete(bundle) {
        panic!(
            "this run's evidence bundle is not a complete record of one 21c invocation: {error:?}"
        );
    }
}
