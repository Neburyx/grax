//! The evidence-observation envelope (21c-S19).
//!
//! Pairs one raw [`EvidenceRecord`] with the [`ReproducibilityMetadata`] it was measured under and one
//! [`ObservationCoordinate`] identifying WHICH protocol layer or scaling curve point produced it. This
//! sub-slice's own contract requires distinguishing `protocol_overhead`'s four layers and
//! `read_executor_scaling`'s many curve points from one another — a bare [`EvidenceSubject`] alone
//! (`ProtocolOverhead`/`ReadExecutorScaling`) cannot do that, since a scaling curve legitimately
//! produces many records under the SAME subject, one per concurrency point. `Observation` is this
//! module's answer: the smallest envelope that keeps a persisted record's evidence, provenance, and
//! coordinate together.
//!
//! `ReproducibilityMetadata` (21c-S3) previously had no `serde` derives at all; this story adds them
//! (plus `Clone`) so it can be embedded in a serializable `Observation`, matching `EvidenceRecord`'s own
//! established derive set (`evidence.rs`, 21c-S5).
//!
//! Persisting an `Observation` to the baseline-keyed sidecar is 21c-S20's own job (evolving 21c-S7's
//! sidecar from bare `EvidenceRecord`s to full `Observation`s — see `sink.rs`); constructing a REAL
//! observation from an actual timed measurement is 21c-S22/S23's job. This story only defines and
//! round-trips the schema, matching every earlier evidence/metadata story's own established
//! non-connected, schema-first convention.
//!
//! 21c-S20 adds `ObservationCoordinate::HardFloorWitness`: a hard floor's own `EvidenceSubject` already
//! uniquely identifies which of HF-1..HF-6 produced it, so persisting one of the six hard-floor
//! witnesses (21c-S24..S31) through the sidecar needs a coordinate that does not (mis)claim
//! `ProtocolLayer`/`ScalingPoint`.

use super::evidence::EvidenceRecord;
use super::metadata::ReproducibilityMetadata;
use serde::{Deserialize, Serialize};

/// Identifies WHICH protocol layer or scaling curve point produced a given observation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum ObservationCoordinate {
    /// One of `protocol_overhead`'s four named sub-benchmarks (21c-S15): `"embedded"`,
    /// `"direct_service"`, `"json_adapter"`, `"protobuf_adapter"`.
    ProtocolLayer(String),
    /// One of `read_executor_scaling`'s curve points (21c-S17): the configured execution cap and the
    /// offered client concurrency that produced this specific record.
    ScalingPoint {
        configured_concurrency: usize,
        offered_concurrency: usize,
    },
    /// One of the six P0A hard-floor witnesses (HF-1..HF-6, `spec/perf-contract.md` §1). Unlike the two
    /// canonical measurements' many-records-per-subject curves, a hard floor's own `EvidenceSubject` (on
    /// the paired `EvidenceRecord`) already uniquely identifies which floor produced it (`evidence.rs`'s
    /// `validate_evidence_bundle` already enforces at most one witness per floor per bundle), so this
    /// variant carries no further disambiguating data.
    HardFloorWitness,
}

/// One complete, evidence-bearing observation: WHAT was measured (`evidence`), the conditions it was
/// measured under (`metadata`), and WHICH protocol layer or scaling point produced it (`coordinate`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Observation {
    pub(crate) metadata: ReproducibilityMetadata,
    pub(crate) coordinate: ObservationCoordinate,
    pub(crate) evidence: EvidenceRecord,
}
