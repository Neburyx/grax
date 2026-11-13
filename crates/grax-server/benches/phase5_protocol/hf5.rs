//! HF-5 witness producer: the engine's own memory ceiling (`spec/perf-contract.md` §1) (21c-S28).
//!
//! **Engine-owned usage, never whole-process RSS.** This witness records the peak of the shared
//! [`grax_core::resource::MemoryGovernor`]'s ENGINE-OWNED usage — the bytes the database itself has
//! reserved — deliberately NOT the operating system's whole-process resident set (which would fold in
//! the test harness, Criterion's own machinery, the allocator's retained arenas, and every other
//! non-engine allocation). This sub-slice's own division text is explicit on the point: sample
//! `ExecutionService::reserved_bytes()`/`governor().in_use()`, "not whole-process RSS from `ps`".
//!
//! Those two named accessors are the SAME underlying value: `ExecutionService::reserved_bytes()` is
//! literally `self.governor.in_use()` (`crates/grax-server/src/service.rs`), so sampling either
//! satisfies the requirement identically. This module therefore adds no process-level memory probe
//! and no new dependency.
//!
//! **The peak comes from an ALREADY-AUDITED real workload, not a second dispatch.** 21c-S18's
//! [`run_audited_concurrency_point`](super::read_executor_scaling::run_audited_concurrency_point)
//! already runs a genuinely concurrent read workload against its own dedicated, scheduler-isolated
//! fixture while a concurrent sampler records `governor_in_use` in EVERY `BoundSample` — and it
//! already returns that same database's own `governor_cap`. HF-5's observation is exactly the maximum
//! of those already-collected samples paired with that already-returned ceiling, which is the
//! strongest available reading of the division's own "reuse audited real workload execution while
//! sampling the shared governor's engine-owned usage".
//!
//! [`observe_hf5_engine_memory_peak`] additionally runs
//! [`assert_bound_audit_holds`](super::read_executor_scaling::assert_bound_audit_holds) itself, so the
//! peak can never be read from a vacuously-idle sample set: 21c-S18's own non-vacuity assertion
//! requires at least one sample to have observed live work. The number this witness publishes is
//! therefore guaranteed to come from a genuinely concurrent, five-bound-audited execution.
//!
//! Comparing the peak to the ceiling is NOT this witness's job — 21e owns every pass/fail
//! disposition. This module emits a raw observation only.

use std::path::Path;

use super::dataset::DatasetProfile;
use super::evidence::{EvidenceKind, EvidenceSubject, MemoryEvidence};
use super::metadata::ReproducibilityMetadata;
use super::read_executor_scaling::{
    assert_bound_audit_holds, run_audited_concurrency_point, CONFIGURED_READ_CONCURRENCY,
};
use super::witnesses::{persist_hard_floor_witness, HardFloorWitnessError};
use super::workload::LogicalWorkload;

/// The offered client concurrency this witness observes its peak under — the SAME heavily
/// oversubscribed value 21c-S18 uses for its own queueing probe (eight times
/// [`CONFIGURED_READ_CONCURRENCY`]). A memory-ceiling witness wants the workload to genuinely exercise
/// concurrent admission and reservation rather than the single-request below-cap case, so the
/// oversubscribed point is the meaningful one to peak-sample. Named (not a literal) so the bench crate
/// root and the tests read the same value.
pub(crate) const HF5_OFFERED_CONCURRENCY: usize = 8 * CONFIGURED_READ_CONCURRENCY;

/// One HF-5 observation: the observed engine-owned peak and the ceiling it was observed against, plus
/// the provenance of the run that produced them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Hf5EngineMemoryPeak {
    /// The maximum `governor().in_use()` (== `ExecutionService::reserved_bytes()`) observed across the
    /// audited run's own samples.
    pub(crate) engine_owned_peak_bytes: u64,
    /// That same database's own configured `governor().cap()`.
    pub(crate) configured_ceiling_bytes: u64,
    /// The offered concurrency the peak was observed under.
    pub(crate) offered_concurrency: usize,
    /// How many samples the peak was taken over.
    pub(crate) sample_count: usize,
}

/// Observes the engine-owned memory peak of one AUDITED, genuinely concurrent read workload (see this
/// module's own doc for why the audited runner is reused rather than dispatching separately).
///
/// Panics — via [`assert_bound_audit_holds`] — if the audited run violated any of its five bounds or
/// produced a vacuously-idle sample set, so a witness is never emitted from a run whose own workload
/// could not be validated.
pub(crate) fn observe_hf5_engine_memory_peak(
    dataset_profile: &DatasetProfile,
    workload: &LogicalWorkload,
) -> Hf5EngineMemoryPeak {
    let audited = run_audited_concurrency_point(dataset_profile, workload, HF5_OFFERED_CONCURRENCY);
    // Reuses 21c-S18's own five-bound + non-vacuity assertions, so the peak below is guaranteed to be
    // taken over samples that genuinely observed live work.
    assert_bound_audit_holds(&audited, HF5_OFFERED_CONCURRENCY, workload);

    let engine_owned_peak_bytes = audited
        .samples
        .iter()
        .map(|sample| sample.governor_in_use)
        .max()
        .expect("assert_bound_audit_holds already proved the sample set is non-empty")
        as u64;

    Hf5EngineMemoryPeak {
        engine_owned_peak_bytes,
        configured_ceiling_bytes: audited.governor_cap as u64,
        offered_concurrency: HF5_OFFERED_CONCURRENCY,
        sample_count: audited.samples.len(),
    }
}

/// Persists an observed HF-5 peak as the durable engine-memory-ceiling witness.
///
/// The SINGLE place that maps an `Hf5EngineMemoryPeak` onto its evidence subject and kind, shared by
/// the `hf5_engine_memory_ceiling` benchmark and its integration test (round-1 review finding): when
/// each built its own record independently, a wrong subject or a wrong `EvidenceKind` in the
/// BENCHMARK could not be caught by any test, because the tests only ever exercised their own
/// separately-written literals. Routing both through this function makes the test's assertions on the
/// reloaded record genuine coverage of what the benchmark actually publishes.
pub(crate) fn persist_hf5_witness(
    base_dir: &Path,
    baseline: &str,
    metadata: &ReproducibilityMetadata,
    peak: &Hf5EngineMemoryPeak,
) -> Result<(), HardFloorWitnessError> {
    persist_hard_floor_witness(
        base_dir,
        baseline,
        metadata,
        EvidenceSubject::Hf5EngineRssCeiling,
        EvidenceKind::Memory(MemoryEvidence {
            engine_owned_rss_bytes: peak.engine_owned_peak_bytes,
            configured_ceiling_bytes: peak.configured_ceiling_bytes,
        }),
    )
}
