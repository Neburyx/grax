//! The Phase 5 Slice 21c unevaluated evidence-record schema.
//!
//! Represents every raw observation shape the sub-slice's canonical measurements
//! (`protocol_overhead`, `read_executor_scaling`) and HF-1 through HF-6 hard-floor witnesses will
//! produce — latency (p99), throughput, RSS-vs-ceiling, and larger-than-cache correctness/liveness —
//! with NO threshold or pass/fail field anywhere: evaluating against `spec/perf-contract.md`'s
//! authoritative values is 21e's (`perf-gate`) job, and the authoritative dedicated-host disposition is
//! 21h's. This module neither gathers timings nor evaluates performance — it defines and round-trips
//! one data contract. It is deliberately independent of `harness::metadata`'s `ReproducibilityMetadata`
//! (21c-S3); the two are combined into a persisted bundle only by later stories (S7's baseline-sidecar,
//! S22's bundle-completion).
//!
//! Every [`EvidenceRecord`] is stamped with [`EvidenceSchemaVersion::CURRENT`], mirroring
//! `grax_wire::WireVersion`'s established newtype-plus-`CURRENT`-const pattern
//! (`crates/grax-wire/src/version.rs`): a later story that reads a persisted record back (S7's
//! baseline-sidecar) can then reject or migrate an unexpected version explicitly, rather than silently
//! misinterpreting an old shape. This story only stamps and round-trips the version — decode-time
//! version *rejection* is deferred to S7, the first story that actually reads bytes back from a file
//! (there is nothing to reject yet: every record is produced and consumed by the same running binary).
//!
//! [`validate_evidence_record`]/[`validate_evidence_bundle`] (21c-S6) add semantic validation over this
//! schema: a bundle may never contain the same hard-floor subject twice ("duplicate floor identities" —
//! the two canonical measurements are exempt, since a `read_executor_scaling` curve legitimately
//! produces many records under that one subject, one per concurrency point); a `ThroughputEvidence`
//! must carry a non-blank unit; every struct-shaped evidence type derives `Deserialize` with
//! `#[serde(deny_unknown_fields)]`, so a serialized record carrying an extra field — including one named
//! after a threshold — is rejected outright rather than silently discarded ("no embedded authoritative
//! threshold" is therefore both a structural property, per 21c-S5's "no such field exists", AND an
//! enforced decode-time rejection of any field that isn't declared). A [`LatencyEvidence`]'s `p99_nanos`
//! must equal the nearest-rank percentile recomputed from its own `samples_nanos` — this is the actual
//! "rejects mean/median masquerading as p99" enforcement, implemented as a validation-time cross-check
//! (`nearest_rank_p99`) rather than a construction-time guarantee: it verifies an EXISTING record's
//! internal consistency, distinct from 21c-S8's separate, broader job of actually AGGREGATING real
//! per-iteration Criterion measurements into new evidence (S8 should reuse `nearest_rank_p99` rather than
//! reimplement the same formula).

use serde::{Deserialize, Serialize};

/// The evidence-record schema format version. A transparent newtype over `u32` (serializes as a bare
/// JSON number, matching [`grax_wire::version::WireVersion`]'s wire shape), so it carries no evaluative
/// meaning itself — only an identifying schema generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EvidenceSchemaVersion(pub(crate) u32);

impl EvidenceSchemaVersion {
    /// The version this build produces and understands. This story (21c-S5) is version 1.
    pub(crate) const CURRENT: EvidenceSchemaVersion = EvidenceSchemaVersion(1);
}

/// What an [`EvidenceRecord`] is evidence FOR — either one of the two canonical Phase 5 measurements or
/// one of the six P0A hard floors (`spec/perf-contract.md` §1). A stable identifying tag, never a
/// threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum EvidenceSubject {
    ProtocolOverhead,
    ReadExecutorScaling,
    Hf1IndexedPointLookup,
    Hf2OneHopExpansion,
    Hf3BatchedIngestThroughput,
    Hf4ImmediateCommitLatency,
    Hf5EngineRssCeiling,
    Hf6LargerThanCache,
}

/// A raw p99 latency observation, in nanoseconds, alongside the raw per-iteration samples it was
/// computed from. Both fields are public (matching every other type in this module) — the TYPE itself
/// does not enforce consistency between them at construction time (no smart constructor, no private
/// field); [`validate_evidence_record`] is the explicit gate that cross-checks `p99_nanos` against a
/// fresh recomputation from `samples_nanos`, exactly like `ReproducibilityMetadata::validate`'s own
/// established construct-then-validate contract (21c-S3). Never a pass/fail threshold —
/// `spec/perf-contract.md` alone holds authoritative floor values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LatencyEvidence {
    pub(crate) p99_nanos: u64,
    /// The raw per-iteration latency observations, in nanoseconds, `p99_nanos` is claimed to be computed
    /// from. Must be non-empty (the only mathematically forced requirement — a percentile is undefined
    /// over zero samples; a stronger minimum count is a benchmark-methodology policy this story does not
    /// assert, since it is not a mathematical consequence and no such policy is yet approved). Deliberately
    /// independent of (and may differ in length from) the run-wide `ReproducibilityMetadata::sample_count`
    /// (21c-S3); this schema stays uncoupled from `metadata.rs`.
    pub(crate) samples_nanos: Vec<u64>,
}

/// A raw throughput observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ThroughputEvidence {
    pub(crate) items_completed: u64,
    pub(crate) elapsed_nanos: u64,
    /// e.g. `"edges"`, `"queries"` — names what one `items_completed` unit means.
    pub(crate) unit: String,
}

/// A raw RSS-vs-configured-ceiling observation (HF-5). Never a pass/fail decision — comparing this to
/// the ceiling is 21e's job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryEvidence {
    pub(crate) engine_owned_rss_bytes: u64,
    pub(crate) configured_ceiling_bytes: u64,
}

/// A raw larger-than-cache correctness/liveness observation (HF-6). Records only what actually
/// happened — never a verdict. Comparing `observed_checksum` against `expected_checksum` to decide
/// correctness, and interpreting `termination`, is 21e's job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LargerThanCacheEvidence {
    pub(crate) dataset_bytes: u64,
    pub(crate) configured_cache_bytes: u64,
    /// The end-state the workload spec (S11) computed BEFORE the run — a raw fact to compare against,
    /// never itself a verdict.
    pub(crate) expected_checksum: u64,
    /// What the workload actually produced.
    pub(crate) observed_checksum: u64,
    /// The raw execution state the workload reached. Names WHAT happened, not whether that outcome is
    /// acceptable.
    pub(crate) termination: WorkloadTermination,
    pub(crate) peak_memory_bytes: u64,
}

/// The raw execution state a larger-than-cache HF-6 workload reached. A fact about what happened —
/// never a success/failure judgment; e.g. `TimedOut` records that the configured time budget elapsed,
/// not that the run "failed" (21e decides that).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum WorkloadTermination {
    Completed,
    TimedOut,
    Panicked,
}

/// The raw observation shape an [`EvidenceRecord`] carries. One small, closed enum reused across BOTH
/// canonical measurements and hard floors — a canonical measurement and a hard-floor witness that both
/// report a p99 are structurally the same KIND of evidence, differing only in their
/// [`EvidenceSubject`] tag.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum EvidenceKind {
    Latency(LatencyEvidence),
    Throughput(ThroughputEvidence),
    Memory(MemoryEvidence),
    LargerThanCache(LargerThanCacheEvidence),
}

/// One complete, unevaluated evidence record: its schema version, what it's evidence for, and its raw
/// observation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EvidenceRecord {
    pub(crate) schema_version: EvidenceSchemaVersion,
    pub(crate) subject: EvidenceSubject,
    pub(crate) kind: EvidenceKind,
}

/// Why an evidence record/bundle failed validation. Reports the FIRST violation found — for
/// [`validate_evidence_record`], in the field-check order below; for [`validate_evidence_bundle`], any
/// member's per-record violation before the duplicate-subject scan runs. Mirrors
/// `harness::metadata::MetadataError`'s (21c-S3) own "first violation, not exhaustive" convention and
/// its plain `Debug + PartialEq + Eq` derive (no `Display`/`std::error::Error` impl — dev/bench-only, not
/// a production error surface).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EvidenceValidationError {
    NoRawSamples,
    LatencyDoesNotMatchRecomputedPercentile {
        subject: EvidenceSubject,
        claimed_p99_nanos: u64,
        recomputed_p99_nanos: u64,
    },
    ThroughputUnitMissing {
        subject: EvidenceSubject,
    },
    DuplicateSubject {
        subject: EvidenceSubject,
    },
}

/// The 99th percentile via the nearest-rank method (`ceil(0.99 * n)`-th smallest, 1-based) over a sorted
/// copy of `samples`. A small, pure, freestanding helper used both to cross-check an already-claimed
/// `p99_nanos` for internal consistency in [`validate_evidence_record`] (validation) and, since 21c-S8,
/// reused by `harness::stats::checked_p99_nanos` to COMPUTE a genuine percentile when constructing new
/// evidence — the two stories share this one percentile definition rather than duplicating it. Panics
/// on empty input (`rank.clamp(1, 0)` requires `min <= max`); every call site (both S6's and S8's) checks
/// non-emptiness first.
pub(crate) fn nearest_rank_p99(samples: &[u64]) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = ((sorted.len() as f64) * 0.99).ceil() as usize;
    let index = rank.clamp(1, sorted.len()) - 1;
    sorted[index]
}

/// Validates one [`EvidenceRecord`] in isolation: a [`LatencyEvidence`] must carry at least one raw
/// sample (a percentile is undefined over zero samples), and its `p99_nanos` must equal the nearest-rank
/// percentile recomputed from `samples_nanos` — this is the actual "rejects mean/median masquerading as
/// p99" enforcement: a Criterion mean/median substituted into `p99_nanos` will not match the recomputed
/// value unless it happens to genuinely equal the true percentile, in which case it is not a
/// substitution. This is validation-time cross-checking of an EXISTING record, not the construction of
/// evidence FROM real per-iteration measurements (21c-S8's separate, broader job — the actual
/// benchmark-to-evidence aggregation pipeline). A [`ThroughputEvidence`] must carry a non-blank `unit`.
/// [`MemoryEvidence`]/[`LargerThanCacheEvidence`] have no per-record rule here.
///
/// This story does NOT attempt to detect "an embedded authoritative threshold" via numeric-value
/// comparison against `spec/perf-contract.md`'s literals — an exact-equality check would both reject a
/// genuine observation that legitimately lands on the contract's value by coincidence, and fail to catch
/// a copied threshold altered by as little as one nanosecond. "No embedded authoritative threshold" is
/// instead enforced two ways: structurally, no type in this module has a threshold/pass-shaped field
/// (21c-S5, proven by the existing recursive JSON-object-key inspection test); AND at decode time, every
/// struct-shaped evidence type derives `Deserialize` with `#[serde(deny_unknown_fields)]`, so a serialized
/// record carrying any extra field the schema does not declare — including one named after a threshold —
/// fails to deserialize at all rather than being silently discarded.
pub(crate) fn validate_evidence_record(
    record: &EvidenceRecord,
) -> Result<(), EvidenceValidationError> {
    match &record.kind {
        EvidenceKind::Latency(latency) => {
            if latency.samples_nanos.is_empty() {
                return Err(EvidenceValidationError::NoRawSamples);
            }
            let recomputed_p99_nanos = nearest_rank_p99(&latency.samples_nanos);
            if latency.p99_nanos != recomputed_p99_nanos {
                return Err(
                    EvidenceValidationError::LatencyDoesNotMatchRecomputedPercentile {
                        subject: record.subject,
                        claimed_p99_nanos: latency.p99_nanos,
                        recomputed_p99_nanos,
                    },
                );
            }
            Ok(())
        }
        EvidenceKind::Throughput(throughput) => {
            if throughput.unit.trim().is_empty() {
                return Err(EvidenceValidationError::ThroughputUnitMissing {
                    subject: record.subject,
                });
            }
            Ok(())
        }
        EvidenceKind::Memory(_) | EvidenceKind::LargerThanCache(_) => Ok(()),
    }
}

/// Validates a bundle of [`EvidenceRecord`]s: every member must pass [`validate_evidence_record`], and no
/// two members may share the same hard-floor [`EvidenceSubject`] ("duplicate floor identities" — each of
/// HF-1..HF-6 must be witnessed at most once per bundle). The two CANONICAL measurements
/// (`ProtocolOverhead`/`ReadExecutorScaling`) are deliberately exempt from this uniqueness rule: a
/// `read_executor_scaling` curve legitimately produces many records under that one subject, one per
/// concurrency point (`harness::metadata::ReproducibilityMetadata::concurrency`'s own doc comment already
/// establishes this), so repeating a canonical-measurement subject is expected, not a duplicate-identity
/// bug. A duplicate can only be detected across a collection, since a single record has exactly one
/// subject by construction.
pub(crate) fn validate_evidence_bundle(
    records: &[EvidenceRecord],
) -> Result<(), EvidenceValidationError> {
    for record in records {
        validate_evidence_record(record)?;
    }
    let mut seen_hard_floor_subjects = Vec::with_capacity(records.len());
    for record in records {
        if !is_hard_floor_subject(record.subject) {
            continue;
        }
        if seen_hard_floor_subjects.contains(&record.subject) {
            return Err(EvidenceValidationError::DuplicateSubject {
                subject: record.subject,
            });
        }
        seen_hard_floor_subjects.push(record.subject);
    }
    Ok(())
}

/// Whether `subject` is one of the six P0A hard floors (HF-1..HF-6) rather than one of the two canonical
/// measurements — the distinction [`validate_evidence_bundle`]'s duplicate-identity rule is scoped to.
/// `pub(crate)` (21c-S7) so `harness::sink`'s baseline-merge logic can reuse the SAME classification
/// (replace a hard floor's record, append a canonical measurement's) rather than duplicating it.
pub(crate) fn is_hard_floor_subject(subject: EvidenceSubject) -> bool {
    !matches!(
        subject,
        EvidenceSubject::ProtocolOverhead | EvidenceSubject::ReadExecutorScaling
    )
}
