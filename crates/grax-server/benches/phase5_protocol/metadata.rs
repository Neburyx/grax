//! The Phase 5 Slice 21c reproducibility-record data contract.
//!
//! Captures every fact the sub-slice's evidence obligations require for provenance — seed, dataset
//! size, cache state, indexes, service configuration, runtime identity, batch/sample counts,
//! concurrency, commit identity, hardware, and storage medium — plus deterministic validation that
//! rejects a record missing any of them. This module neither gathers timings nor evaluates
//! performance: it defines and checks one data contract only. Evidence/percentile/threshold types are
//! later stories' concern (S5/S6/S8).

use std::process::Command;

use serde::{Deserialize, Serialize};

/// One frozen description of the conditions a benchmark sample was taken under.
///
/// `seed` and `service_config_fingerprint` are deliberately unvalidated by [`ReproducibilityMetadata::
/// validate`] — every `u64` bit pattern (including `0`) is a legitimate seed or a legitimate (if
/// astronomically unlikely for a real configuration) fingerprint, so neither has an "invalid" value to
/// reject.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReproducibilityMetadata {
    pub(crate) seed: u64,
    pub(crate) dataset_node_count: usize,
    pub(crate) dataset_edge_count: usize,
    /// Reads the governed one-release legacy key too (Phase R Slice 8k, RD-014); removal is gated by
    /// the naming checker's `SLICE8_COMPAT_FIRST_RELEASE` trigger.
    #[serde(alias = "redb_cache_bytes")]
    pub(crate) store_cache_bytes: usize,
    /// The categorical cache-residency distinction `spec/perf-contract.md` §3 requires alongside the
    /// raw configured capacity above (`store_cache_bytes`) — two runs with identical capacity can still
    /// differ in whether the working set actually fit that cache. Free text (e.g. `"hot"` or
    /// `"larger-than-cache"`, matching the contract's own terminology) rather than a closed enum: a
    /// fixed two/three-variant enum shared across this sub-slice's dual-compilation module tree (bench
    /// crate + test crate, each its own separate `rustc` dead-code analysis) would require every
    /// variant to have a real construction site in BOTH compilations from the moment it is declared —
    /// real for the later HF-6 witness (21c-S31), not yet for this story's single placeholder record.
    pub(crate) cache_state: String,
    /// Descriptive index identifiers (e.g. `"Label0.prop0"`) rather than typed `LabelId`/`PropKeyId`
    /// pairs — the real seeded dataset/index definitions do not exist until 21c-S10; a later story with
    /// real indexes formats them into this same field.
    pub(crate) indexes: Vec<String>,
    pub(crate) service_config_fingerprint: u64,
    /// The harness's own runtime-flavor identity (always `"CurrentThread"` per 21c-S2's locked
    /// discipline), captured via a real `Handle::runtime_flavor()` read rather than a hardcoded
    /// literal — so a future accidental drift in the harness's own runtime construction shows up here
    /// too, not just in S2's own test.
    pub(crate) runtime_flavor: String,
    pub(crate) batch_size: usize,
    pub(crate) sample_count: usize,
    /// The configured/offered concurrency for whichever leg produced this specific record — 21c-S17's
    /// scaling matrix will vary this per curve point, each point its own record.
    pub(crate) concurrency: usize,
    pub(crate) commit_id: String,
    pub(crate) platform: String,
    /// Free-text; not portably auto-detectable without a new dependency, so it is always
    /// caller-supplied and never auto-defaulted to a placeholder that would defeat `validate`'s purpose.
    pub(crate) storage_medium: String,
    /// Whether this run's own `harness::provenance::RunProvenance` was computed for a genuine,
    /// environment-acknowledged dedicated-host run (22f-s1). A plain `bool` has no invalid value to
    /// reject, so [`ReproducibilityMetadata::validate`] does not gain a new rejection variant for it —
    /// the REQUIRED-to-be-`true` semantics for an authoritative `p5` claim live in
    /// `xtask::perf_gate::provenance_agreement`, which cross-checks this field across every requested
    /// witness.
    pub(crate) dedicated_host_acknowledged: bool,
}

/// Why a [`ReproducibilityMetadata`] failed [`ReproducibilityMetadata::validate`]. Reports the FIRST
/// violation found in field-declaration order, not an exhaustive list.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MetadataError {
    EmptyDataset,
    ZeroCacheBytes,
    MissingCacheState,
    NoIndexes,
    BlankIndexIdentifier,
    MissingRuntimeFlavor,
    ZeroBatchSize,
    ZeroSampleCount,
    ZeroConcurrency,
    MissingCommitId,
    MissingPlatform,
    MissingStorageMedium,
}

impl ReproducibilityMetadata {
    pub(crate) fn validate(&self) -> Result<(), MetadataError> {
        if self.dataset_node_count == 0 || self.dataset_edge_count == 0 {
            return Err(MetadataError::EmptyDataset);
        }
        if self.store_cache_bytes == 0 {
            return Err(MetadataError::ZeroCacheBytes);
        }
        if self.cache_state.trim().is_empty() {
            return Err(MetadataError::MissingCacheState);
        }
        if self.indexes.is_empty() {
            return Err(MetadataError::NoIndexes);
        }
        if self.indexes.iter().any(|index| index.trim().is_empty()) {
            return Err(MetadataError::BlankIndexIdentifier);
        }
        if self.runtime_flavor.trim().is_empty() {
            return Err(MetadataError::MissingRuntimeFlavor);
        }
        if self.batch_size == 0 {
            return Err(MetadataError::ZeroBatchSize);
        }
        if self.sample_count == 0 {
            return Err(MetadataError::ZeroSampleCount);
        }
        if self.concurrency == 0 {
            return Err(MetadataError::ZeroConcurrency);
        }
        if self.commit_id.trim().is_empty() {
            return Err(MetadataError::MissingCommitId);
        }
        if self.platform.trim().is_empty() {
            return Err(MetadataError::MissingPlatform);
        }
        if self.storage_medium.trim().is_empty() {
            return Err(MetadataError::MissingStorageMedium);
        }
        Ok(())
    }
}

/// The reserved `commit_id` value [`current_commit_id`] falls back to when `git rev-parse HEAD`
/// yields nothing. Named rather than inlined so the string this function PRODUCES and the string
/// `provenance::qualify` REFUSES are the same by construction (21c-S35) — as two separate literals,
/// changing one would silently disable the fail-closed guard.
pub(crate) const UNKNOWN_COMMIT_PLACEHOLDER: &str = "unknown-commit";

/// Best-effort commit id via `git rev-parse HEAD` in this crate's own manifest directory. Falls back to
/// a fixed non-empty sentinel (never an empty string, which would spuriously fail [`
/// ReproducibilityMetadata::validate`]) if `git` is unavailable or the invocation fails for any reason —
/// this is dev/bench-only provenance, never a production or authoritative-evidence guarantee.
pub(crate) fn current_commit_id() -> String {
    Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|hash| hash.trim().to_owned())
        .filter(|hash| !hash.is_empty())
        .unwrap_or_else(|| UNKNOWN_COMMIT_PLACEHOLDER.to_owned())
}

/// `"<ARCH>-<OS>, N logical CPUs"` — the portable subset of "hardware" identity obtainable from the
/// standard library alone. No new dependency; a genuine CPU model string would need one, which this
/// story's obligation does not require ("hardware" is satisfied by this identity, not a marketing model
/// name).
pub(crate) fn current_platform() -> String {
    // `available_parallelism()`'s own docs note the query can fail; substitute 1 rather than
    // propagating an error, since this is best-effort dev/bench provenance.
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    format!(
        "{}-{}, {cpus} logical CPUs",
        std::env::consts::ARCH,
        std::env::consts::OS
    )
}
