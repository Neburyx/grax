//! The Phase 5 Slice 21c run-artifact provenance policy (21c-S21).
//!
//! Derives WHERE a run's evidence sidecar is persisted and under WHAT baseline name, EXCLUSIVELY from
//! `harness::run_mode::RunMode`'s own already-established classification (21c-S4) — so a run `RunMode`
//! itself would never certify as a p5 dedicated-host candidate structurally cannot ever produce an
//! artifact labeled as the authoritative `p5` claim. This module decides WHERE a sidecar lives, never
//! WHETHER a measurement occurred or WHAT it means — no threshold, no pass/fail (21e's job).

use super::run_mode::{classify_current_run_mode, RunMode};
use std::path::{Path, PathBuf};

/// The durable, real, workspace-relative directory 21e's future `xtask perf-gate` tooling will read
/// `p5` evidence from. Computed relative to THIS crate's own `CARGO_MANIFEST_DIR`
/// (`crates/grax-server`, fixed by this repository's own known layout) — `harness::metadata::
/// current_commit_id` already relies on the same crate-relative constant for the same reason: this is
/// dev/bench-only tooling, never shipped or run outside this repository's own checkout, so a
/// compile-time-fixed relative path is safe and simple here, unlike a general "search upward for the
/// workspace Cargo.toml" algorithm a real production tool would need.
fn durable_p5_evidence_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/phase5-evidence")
}

/// A process/time-unique label that can never collide with (or be mistaken for) `"p5"` — the SAME
/// uniqueness technique this sub-slice's own scratch-directory helpers already use (21c-S3's
/// `scratch_dir`, `tests/phase5_protocol.rs`'s own `scratch_sidecar_dir`), reused here for a BASELINE
/// NAME rather than a directory.
fn smoke_baseline_label() -> String {
    format!(
        "smoke-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the system clock is after the Unix epoch")
            .as_nanos()
    )
}

/// Where and under what baseline name a run's evidence sidecar should be persisted — derived
/// EXCLUSIVELY from [`RunMode`]'s own classification via [`RunArtifact::for_mode`], this type's only
/// public constructor. A STRUCT with entirely PRIVATE fields, not an enum: Rust enum variant fields
/// share the enum's OWN visibility, so a `pub(crate) enum` with `pub(crate)`-implicit variant fields
/// would let ANY crate-local caller construct e.g. `RunArtifact::P5DedicatedHost { base_dir: <anything>
/// }` directly, bypassing `for_mode` entirely (round-1 review finding). A private field, by contrast,
/// is accessible only within its OWN DEFINING MODULE (this file) — so no code outside this module,
/// `pub(crate)` or not, can ever construct a `RunArtifact` value except through `for_mode`.
#[derive(Debug)]
pub(crate) struct RunArtifact {
    base_dir: PathBuf,
    baseline: String,
    is_p5_dedicated_host: bool,
}

impl RunArtifact {
    /// The ONE run artifact for THIS process, computed on first use and shared by every producer
    /// thereafter (21c-S32).
    ///
    /// **The artifact's lifetime is a property of the RUN, not of a producer.** Every producer used to
    /// call [`RunArtifact::for_mode`] itself, and for a non-dedicated-host run that mints a
    /// process-and-timestamp-unique scratch directory — so eight producers produced eight DIFFERENT
    /// locations, and no single bundle ever contained the whole run. That made this sub-slice's closing
    /// obligation (one invocation covering every canonical and hard-floor subject) not merely
    /// unverified but unobservable.
    ///
    /// [`for_mode`](RunArtifact::for_mode) remains the only constructor and the only place the
    /// durable-`p5` decision is made; this accessor changes only WHEN it is called and how long the
    /// result lives. A producer added later inherits the shared location by construction rather than by
    /// remembering a convention.
    pub(crate) fn for_current_run() -> &'static RunArtifact {
        static CURRENT: std::sync::OnceLock<RunArtifact> = std::sync::OnceLock::new();
        CURRENT.get_or_init(|| RunArtifact::for_mode(&classify_current_run_mode()))
    }

    /// The ONLY way to construct a `RunArtifact` — gates the durable `p5` location behind
    /// [`RunMode::is_p5_dedicated_host_candidate`], so this decision can never be bypassed by a caller
    /// supplying its own baseline/`base_dir`, and can never drift out of sync with `RunMode`'s own
    /// classification (no separate/parallel check is reimplemented here).
    pub(crate) fn for_mode(mode: &RunMode) -> RunArtifact {
        if mode.is_p5_dedicated_host_candidate() {
            RunArtifact {
                base_dir: durable_p5_evidence_dir(),
                baseline: "p5".to_owned(),
                is_p5_dedicated_host: true,
            }
        } else {
            RunArtifact {
                base_dir: std::env::temp_dir().join(format!(
                    "grax-server-phase5-run-artifact-{}-{}",
                    std::process::id(),
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .expect("the system clock is after the Unix epoch")
                        .as_nanos()
                )),
                baseline: smoke_baseline_label(),
                is_p5_dedicated_host: false,
            }
        }
    }

    /// The directory `harness::sink`'s `read_bundle`/`write_fragment`/`reset_subject` should use as
    /// `base_dir`.
    pub(crate) fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    /// The baseline name `harness::sink`'s functions should use. ALWAYS exactly `"p5"` for
    /// `P5DedicatedHost` (never caller-suppliable), and NEVER `"p5"` for `Smoke` — the structural
    /// guarantee this story's own acceptance criterion requires.
    pub(crate) fn baseline(&self) -> &str {
        &self.baseline
    }

    /// Whether this artifact targets the durable, authoritative `p5` location.
    pub(crate) fn is_p5_dedicated_host(&self) -> bool {
        self.is_p5_dedicated_host
    }
}
