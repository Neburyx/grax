//! The Phase 5 Slice 21c shared, fail-closed run-provenance gate (21c-S35).
//!
//! Decides the two caller-supplied [`ReproducibilityMetadata`](super::metadata::ReproducibilityMetadata)
//! provenance facts — `storage_medium` and `commit_id` — in ONE place for every witness and producer.
//!
//! **Why one gate rather than a guard per witness.** Before this module, `storage_medium` was guarded
//! by eight near-identical functions (one per witness), each with its own copy of the same reserved
//! placeholder constant, while `commit_id` was guarded nowhere at all: `current_commit_id` silently
//! falls back to [`UNKNOWN_COMMIT_PLACEHOLDER`] when `git rev-parse HEAD` fails, and every witness fed
//! that straight into an authoritative record. Adding a ninth per-witness guard for `commit_id` would
//! have made sixteen. The number of guards must not grow with the number of witnesses, and a new
//! witness must not be able to forget one — so qualification lives here and every producer asks this
//! module.
//!
//! **Fail-closed.** On a genuine `p5` dedicated-host run — the only run whose evidence is published to
//! the authoritative location — an unusable value for EITHER fact refuses the run outright. That
//! enforces `ReproducibilityMetadata::storage_medium`'s own established contract (21c-S3): "always
//! caller-supplied, never auto-defaulted to a placeholder that would defeat validation's purpose". An
//! ordinary developer smoke run, which publishes only to an ephemeral location, receives the reserved
//! placeholders instead.
//!
//! This module never decides WHETHER a run is a `p5` candidate — 21c-S4/21c-S34 own that, and this gate
//! only reads [`RunArtifact::is_p5_dedicated_host`]. It likewise never decides any performance floor's
//! pass/fail state (21e's job).

use super::metadata::{current_commit_id, UNKNOWN_COMMIT_PLACEHOLDER};
use super::run_artifact::RunArtifact;

/// The reserved `storage_medium` value used ONLY for a non-dedicated-host (ephemeral smoke) run, and
/// never durably published as an authoritative claim. The SINGLE definition: it replaced eight
/// per-witness copies of this same string.
pub(crate) const UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER: &str = "unspecified-dev-filesystem";

/// The environment variable through which an operator supplies the real storage medium, matching this
/// repository's own `GRAX_`-prefixed convention (e.g. 21c-S4's `GRAX_BENCH_DEDICATED_HOST`).
pub(crate) const STORAGE_MEDIUM_ENV_VAR: &str = "GRAX_BENCH_STORAGE_MEDIUM";

/// The provenance facts this gate decides, travelling together so a caller cannot take one and
/// silently forget another. `dedicated_host_acknowledged` is a faithful passthrough of the
/// already-computed [`RunArtifact::is_p5_dedicated_host`] parameter this gate already receives — no new
/// environment variable, no new I/O — exposed on the OUTPUT so every real producer (which already holds
/// a `RunProvenance` from [`resolve_current`]) can serialize it into `ReproducibilityMetadata` without a
/// second, independently-computed query (22f-s1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunProvenance {
    pub(crate) storage_medium: String,
    pub(crate) commit_id: String,
    pub(crate) dedicated_host_acknowledged: bool,
}

/// Why a `p5` dedicated-host run was REFUSED. Typed rather than an immediate panic so the rules can be
/// tested directly; [`resolve_current`] is what turns a refusal into the abort a real run needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProvenanceError {
    /// `GRAX_BENCH_STORAGE_MEDIUM` was absent, blank, or set to the reserved placeholder itself.
    MissingStorageMedium,
    /// `git rev-parse HEAD` did not yield a revision, so the evidence could not be traced to one.
    UnresolvedCommitId,
}

impl std::fmt::Display for ProvenanceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProvenanceError::MissingStorageMedium => write!(
                f,
                "a genuine p5 dedicated-host run requires {STORAGE_MEDIUM_ENV_VAR} to be set to a \
                 real, non-empty value OTHER THAN the reserved placeholder \
                 {UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER:?} — publishing that placeholder as the \
                 authoritative p5 claim would violate ReproducibilityMetadata::storage_medium's own \
                 established contract (21c-S3)"
            ),
            ProvenanceError::UnresolvedCommitId => write!(
                f,
                "a genuine p5 dedicated-host run requires a resolvable git revision, but \
                 `git rev-parse HEAD` produced none (the reserved \
                 {UNKNOWN_COMMIT_PLACEHOLDER:?} fallback) — authoritative evidence that cannot be \
                 traced to a revision is not authoritative"
            ),
        }
    }
}

impl std::error::Error for ProvenanceError {}

/// Whether `value` cannot serve as a genuine provenance claim: absent, blank once trimmed, or exactly
/// the reserved `placeholder` for its own field.
///
/// The placeholder case matters on its own: an operator who explicitly exports the placeholder string
/// must not thereby launder it into an authoritative claim, which a plain emptiness check would allow.
fn is_unusable(value: Option<&str>, placeholder: &str) -> bool {
    match value.map(str::trim) {
        None => true,
        Some(trimmed) => trimmed.is_empty() || trimmed == placeholder,
    }
}

/// The whole rule, pure and injectable — environment variables are process-global, so logic reachable
/// only by mutating them could not be tested under a parallel runner.
///
/// BOTH facts are validated before either is returned, so a `p5` run missing both is refused rather
/// than half-accepted.
pub(crate) fn qualify(
    raw_storage_medium: Option<&str>,
    raw_commit_id: &str,
    is_p5_dedicated_host: bool,
) -> Result<RunProvenance, ProvenanceError> {
    let storage_medium_unusable =
        is_unusable(raw_storage_medium, UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER);
    let commit_id_unusable = is_unusable(Some(raw_commit_id), UNKNOWN_COMMIT_PLACEHOLDER);

    if is_p5_dedicated_host {
        if storage_medium_unusable {
            return Err(ProvenanceError::MissingStorageMedium);
        }
        if commit_id_unusable {
            return Err(ProvenanceError::UnresolvedCommitId);
        }
    }

    Ok(RunProvenance {
        storage_medium: if storage_medium_unusable {
            UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER.to_owned()
        } else {
            raw_storage_medium
                .expect("a usable storage medium is present by construction")
                .trim()
                .to_owned()
        },
        commit_id: if commit_id_unusable {
            UNKNOWN_COMMIT_PLACEHOLDER.to_owned()
        } else {
            raw_commit_id.trim().to_owned()
        },
        dedicated_host_acknowledged: is_p5_dedicated_host,
    })
}

/// Resolve this run's provenance from the real environment and work tree — the module's ONE real-I/O
/// entry point; everything else here is pure.
///
/// Panics on refusal, which preserves exactly the behaviour of the per-witness guards this replaced:
/// a `p5` run that cannot substantiate its provenance must abort rather than publish. Callers should
/// invoke this BEFORE taking any measurement, so a refusal costs nothing.
pub(crate) fn resolve_current(run_artifact: &RunArtifact) -> RunProvenance {
    let raw_storage_medium = std::env::var(STORAGE_MEDIUM_ENV_VAR).ok();
    let raw_commit_id = current_commit_id();
    match qualify(
        raw_storage_medium.as_deref(),
        &raw_commit_id,
        run_artifact.is_p5_dedicated_host(),
    ) {
        Ok(provenance) => provenance,
        Err(error) => panic!("{error}"),
    }
}
