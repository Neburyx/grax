//! The Phase 5 Slice 21c real `protocol_overhead` evidence pipeline (21c-S22).
//!
//! Converts RAW per-iteration latency samples — genuinely collected by `protocol_overhead()`'s own
//! DEDICATED, Criterion-independent sampling loop (never `Bencher::iter_custom`; see the bench crate
//! root's own doc comment for why) — into a nearest-rank p99 `LatencyEvidence` per layer (21c-S8's
//! `latency_evidence_from_samples`), wraps each in an `Observation` tagged
//! `EvidenceSubject::ProtocolOverhead`/`ObservationCoordinate::ProtocolLayer(<layer name>)` (21c-S19),
//! and persists all four in ONE atomic `write_fragment` call (21c-S7/S20) — first RESETTING the
//! `ProtocolOverhead` subject ONCE (establishing this run's own boundary, so a previous, separate
//! process's stale layer observations are never silently mixed with this run's fresh four).
//!
//! Every precondition — the supplied layer set is EXACTLY the four canonical, distinct
//! `protocol_overhead` layers (round-2 review finding: an empty, partial, duplicate, or unknown-named
//! layer set was previously accepted silently); each layer's samples are non-empty; `metadata` is
//! genuinely valid — is checked, and every layer's `Observation` is fully built, BEFORE the subject is
//! reset or any file is written — a precondition failure therefore leaves any existing sidecar file
//! completely untouched. The two mutations (`reset_subject`, then one single `write_fragment` call) are
//! NOT one atomic transaction: a `Sink` error surfaced AFTER `reset_subject` already succeeded means the
//! subject was cleared even though the fresh four-layer bundle was not written — this residual risk is
//! confined to the two-call reset-then-write boundary itself, which `harness::sink`'s own API does not
//! offer as one atomic primitive. The subsequent single `write_fragment` call (round-2 correction, over
//! the WHOLE bundle, never a per-layer loop) is itself genuinely atomic (`sink.rs`'s own
//! temp-file-plus-rename `atomic_write`): it either publishes the COMPLETE four-layer bundle or leaves
//! the subject in its post-reset (cleared) state — never a partial 1–3-layer bundle (round-3 review
//! correction: this module's own earlier doc comment incorrectly claimed a "partially written" outcome
//! was possible here).
//!
//! This is the FIRST real (non-transitional) caller of `harness::sink` for the `ProtocolOverhead`
//! subject — it replaces the transitional, unconnected placeholder `protocol_overhead()` carried since
//! 21c-S5/S7/S19/S20/S21.

use super::evidence::{EvidenceKind, EvidenceRecord, EvidenceSchemaVersion, EvidenceSubject};
use super::metadata::{MetadataError, ReproducibilityMetadata};
use super::observation::{Observation, ObservationCoordinate};
use super::sink::{self, SinkError};
use super::stats::latency_evidence_from_samples;
use std::path::Path;

/// The exact, closed set of protocol layers `protocol_overhead` registers (21c-S15) — this pipeline's
/// own contract requires exactly these four, no more, no fewer, no duplicates, no unrecognized name
/// (round-2 review finding: an empty/partial/duplicate/unknown layer set was previously accepted
/// silently, resetting real evidence without replacing it with a genuine four-layer bundle).
const EXPECTED_LAYERS: [&str; 4] = [
    "embedded",
    "direct_service",
    "json_adapter",
    "protobuf_adapter",
];

/// One protocol layer's raw per-iteration latency samples, in nanoseconds — genuinely collected by the
/// bench crate root's own dedicated, Criterion-independent sampling loop — paired with the
/// `ObservationCoordinate::ProtocolLayer` name `protocol_overhead` registered it under (21c-S15:
/// `"embedded"`, `"direct_service"`, `"json_adapter"`, `"protobuf_adapter"`).
pub(crate) struct ProtocolLayerSamples {
    pub(crate) layer: &'static str,
    pub(crate) samples_nanos: Vec<u64>,
}

/// Why [`persist_protocol_overhead_evidence`] failed. `LayerSet`/`MetadataValidation`/`EmptySamples` are
/// all detected BEFORE any sidecar mutation. `Sink` may occur either before any mutation (a `reset_subject`
/// failure) or AFTER `reset_subject` already mutated the sidecar (a subsequent `write_fragment` failure)
/// — see this module's own doc comment for why the two calls are not one atomic transaction.
#[derive(Debug)]
pub(crate) enum ProtocolOverheadEvidenceError {
    /// `layers` was not EXACTLY the four canonical, distinct [`EXPECTED_LAYERS`] — checked FIRST,
    /// before touching the sidecar at all.
    LayerSet {
        got: Vec<&'static str>,
    },
    /// `metadata` failed [`ReproducibilityMetadata::validate`] — checked before touching the sidecar at
    /// all, so an invalid-metadata precondition failure can never reset or partially overwrite existing
    /// evidence.
    MetadataValidation(MetadataError),
    /// A layer's `samples_nanos` was empty — `latency_evidence_from_samples` cannot compute a
    /// percentile over zero samples. Checked for EVERY layer before any sidecar mutation.
    EmptySamples {
        layer: &'static str,
    },
    Sink(SinkError),
}

impl std::fmt::Display for ProtocolOverheadEvidenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtocolOverheadEvidenceError::LayerSet { got } => {
                write!(
                    f,
                    "protocol_overhead layer set {got:?} did not match the expected {EXPECTED_LAYERS:?}"
                )
            }
            ProtocolOverheadEvidenceError::MetadataValidation(err) => {
                write!(
                    f,
                    "protocol_overhead evidence metadata failed validation: {err:?}"
                )
            }
            ProtocolOverheadEvidenceError::EmptySamples { layer } => {
                write!(f, "protocol_overhead layer {layer:?} had no raw samples")
            }
            ProtocolOverheadEvidenceError::Sink(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ProtocolOverheadEvidenceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ProtocolOverheadEvidenceError::LayerSet { .. }
            | ProtocolOverheadEvidenceError::MetadataValidation(_)
            | ProtocolOverheadEvidenceError::EmptySamples { .. } => None,
            ProtocolOverheadEvidenceError::Sink(err) => Some(err),
        }
    }
}

impl From<SinkError> for ProtocolOverheadEvidenceError {
    fn from(err: SinkError) -> Self {
        ProtocolOverheadEvidenceError::Sink(err)
    }
}

/// Rejects `layers` unless its layer names are EXACTLY [`EXPECTED_LAYERS`] — no fewer (a missing
/// layer), no more (an unrecognized layer), and no duplicates (checked via a sorted-vector comparison,
/// which is false for either a missing/extra element OR a repeated one).
fn validate_layer_set(
    layers: &[ProtocolLayerSamples],
) -> Result<(), ProtocolOverheadEvidenceError> {
    let mut got: Vec<&'static str> = layers.iter().map(|layer| layer.layer).collect();
    got.sort_unstable();
    let mut expected = EXPECTED_LAYERS;
    expected.sort_unstable();
    if got.as_slice() == expected.as_slice() {
        Ok(())
    } else {
        Err(ProtocolOverheadEvidenceError::LayerSet {
            got: layers.iter().map(|layer| layer.layer).collect(),
        })
    }
}

/// Converts every layer's raw samples into a nearest-rank p99 `LatencyEvidence` (21c-S8), wraps each in
/// an `Observation` tagged `EvidenceSubject::ProtocolOverhead`/`ObservationCoordinate::
/// ProtocolLayer(layer)` (21c-S19) alongside the SAME supplied `metadata`, RESETS the `ProtocolOverhead`
/// subject ONCE (establishing this run's own boundary), then persists all four in ONE atomic
/// `harness::sink::write_fragment` call (21c-S7/S20, round-2 correction — a single call over the whole
/// bundle, never a per-layer loop) to `base_dir`/`baseline`. Takes the ALREADY-RESOLVED
/// `base_dir`/`baseline` (matching `harness::sink`'s own established calling convention) rather than a
/// `RunArtifact` directly, so this function is testable against a scratch directory without needing
/// `RunArtifact::for_mode`'s own `RunMode`-driven resolution at all.
///
/// Validates the layer set, `metadata`, and every layer's samples, and builds every layer's COMPLETE
/// `Observation` — ALL FIRST, before resetting the subject or writing anything — so a precondition
/// failure (an unexpected layer set, invalid metadata, or any layer's empty samples) leaves an existing
/// sidecar file, if any, completely untouched (this module's own doc comment; round-1/round-2 review
/// findings).
pub(crate) fn persist_protocol_overhead_evidence(
    base_dir: &Path,
    baseline: &str,
    metadata: &ReproducibilityMetadata,
    layers: &[ProtocolLayerSamples],
) -> Result<(), ProtocolOverheadEvidenceError> {
    validate_layer_set(layers)?;
    metadata
        .validate()
        .map_err(ProtocolOverheadEvidenceError::MetadataValidation)?;

    let mut observations = Vec::with_capacity(layers.len());
    for layer in layers {
        let latency = latency_evidence_from_samples(layer.samples_nanos.clone())
            .ok_or(ProtocolOverheadEvidenceError::EmptySamples { layer: layer.layer })?;
        observations.push(Observation {
            metadata: metadata.clone(),
            coordinate: ObservationCoordinate::ProtocolLayer(layer.layer.to_owned()),
            evidence: EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ProtocolOverhead,
                kind: EvidenceKind::Latency(latency),
            },
        });
    }

    sink::reset_subject(base_dir, baseline, EvidenceSubject::ProtocolOverhead)?;
    sink::write_fragment(base_dir, baseline, &observations)?;
    Ok(())
}
