//! Phase 5 Slice 21c protocol/read-scaling benchmark harness (`grax-server`, `[[bench]]
//! name = "phase5_protocol"`).
//!
//! This is the harness's Cargo crate root. Story 21c-S1 registers only a temporary placeholder
//! measurement so the target is real, gate-visible, and lint-clean from day one; every later 21c
//! story extends this root to invoke its own new leg. Story 21c-S15 registers the canonical
//! `protocol_overhead` Criterion group, replacing the placeholder's own trivial timed computation with
//! four separately-named sub-benchmarks (`"embedded"`, `"direct_service"`, `"json_adapter"`,
//! `"protobuf_adapter"`) that repeatedly dispatch the SAME seeded workload through each already-tested
//! runner, at one fixed concurrency. Story 21c-S17 registers the second canonical
//! `read_executor_scaling` measurement (`harness::read_executor_scaling`), which varies concurrency — a
//! distinct axis `protocol_overhead` never touches. Story 21c-S22 turns `protocol_overhead`'s own raw
//! per-iteration latency samples — collected via a dedicated sampling loop entirely independent of
//! Criterion's own internal timing/warm-up/filter mechanics (`harness::protocol_overhead`) — into real,
//! layer-addressable `EvidenceSubject::ProtocolOverhead` evidence, replacing the earlier placeholder's
//! transitional, unconnected demonstration.
//!
//! No performance claim is made from this (or any) developer-machine run: this target's job through
//! most of 21c is to compile/lint cleanly under `cargo xtask gate` and to run under Criterion's
//! `--test` (mechanics-only) mode. The authoritative dedicated-host `p5` measurement is 21h's job.
//!
//! Story 21c-S2 adds the shared harness module tree (`harness`, below) — starting with the
//! benchmark-owned current-thread Tokio runtime factory (`harness::runtime`) every later async harness
//! component constructs its runtime through.
//!
//! `harness::metadata` holds the reproducibility-record data contract every later evidence/measurement
//! leg populates with real fixture/dataset values.
//!
//! `harness::run_mode` classifies this invocation as an ordinary developer smoke run or a named-baseline
//! run, so a default/`--test` invocation can never be mistaken for an authoritative `p5` dedicated-host
//! result.
//!
//! `harness::run_artifact` (21c-S21) derives WHERE a run's evidence sidecar is persisted and under WHAT
//! baseline name, EXCLUSIVELY from `harness::run_mode`'s own classification — its sole public
//! constructor, `RunArtifact::for_mode`, gates the durable, real, workspace-relative `p5` evidence
//! location behind `RunMode::is_p5_dedicated_host_candidate`, so no run `RunMode` itself would classify
//! as `DeveloperSmoke` or an unacknowledged/misnamed `NamedBaseline` can ever emit an artifact labeled
//! as the authoritative `p5` claim.
//!
//! `harness::evidence` holds the unevaluated evidence-record schema every later measurement/witness leg
//! populates with real observations, plus semantic validation (21c-S6) rejecting a duplicate hard-floor
//! subject within a bundle, a missing throughput unit, and (via `#[serde(deny_unknown_fields)]` on every
//! struct-shaped evidence type) a deserialized record carrying any undeclared extra field.
//!
//! `harness::sink` (21c-S7, evolved to persist full `Observation`s in 21c-S20) persists a
//! baseline-keyed evidence bundle, merging validated fragments in: a hard-floor subject's observation
//! is replaced by the newest witness; a canonical measurement's observation is appended (a scaling
//! curve legitimately accumulates many observations under one subject). `reset_subject` establishes an
//! explicit run boundary before a fresh accumulation begins. Every observation's embedded evidence
//! schema version and embedded metadata are each checked on both read and write, and every write is
//! atomic (temp file + rename).
//!
//! `harness::stats` (21c-S8) provides checked raw-sample aggregation: `latency_evidence_from_samples`
//! computes a genuine p99 from raw samples (reusing `harness::evidence::nearest_rank_p99`) rather than
//! accepting a caller-supplied value, and `checked_items_per_second` computes a throughput rate via
//! checked arithmetic, never a panic or silent overflow.
//!
//! `harness::fixture` (21c-S9) provides the benchmark-owned temporary database/service/runtime
//! lifecycle: `Fixture::new` creates a fresh `grax::Database`, starts a REAL `grax_server::
//! ExecutionService` against it, and a dedicated runtime, recording memory-reservation and live
//! open-read-transaction (snapshot) baselines immediately. `Fixture::teardown` is the explicit boundary
//! that attempts every release step regardless of an earlier failure (aggregating every violation): it
//! verifies both baselines are restored, gracefully shuts down the service via the public
//! `grax_server::shutdown` bridge, shuts down the runtime, and closes the portable
//! `OwnedTemporaryDatabase` lifecycle owner — its authority also provides best-effort fallback cleanup.
//!
//! `harness::dataset` (21c-S10) builds one deterministic seeded graph/index dataset directly against a
//! fixture's database: `build_dataset` creates nodes/edges in one write transaction (batched via
//! `WriteTxn::ingest`) and a property index reaching `Online`, returning a `DatasetFingerprint` whose
//! fields (node/edge counts, the index's own maintained live-entry-count statistic, a sample node's real
//! out-degree, and a key-based structure checksum) reproduce identically across two separate
//! constructions from the same `DatasetProfile`.
//!
//! `harness::workload` (21c-S11) holds one immutable `LogicalWorkload` (a fixed point-lookup statement
//! matching S10's `BenchNode`/`key` shape) every later CANONICAL cross-surface measurement leg (S12–S14)
//! derives its own request from — `to_embedded_request`/`to_service_request`/`to_json_request`/
//! `to_protobuf_request` each carry the same statement, parameter, seed identity, and expected result,
//! re-encoded per surface. No request is dispatched anywhere in this story; only argument-shape
//! construction. The hard-floor witnesses (21c-S24's HF-1, 21c-S25's HF-2, below) do NOT derive from
//! `LogicalWorkload` at all — each constructs its own independent statement instead (see
//! `harness::workload`'s own module doc for why neither can reuse this fixed shape).
//!
//! `harness::direct` (21c-S12) is the FIRST story to actually dispatch a query: `run_paired` executes the
//! workload against BOTH the embedded facade and `ExecutionService` over the same seeded fixture, proving
//! they return the same logical result while retaining a genuinely distinct per-leg `Stage` fact
//! (`Direct` vs the service's own `Lane("read")` classification). Still non-timing — no elapsed-time
//! measurement happens until S15's canonical registration.
//!
//! `harness::json` (21c-S13) drives the workload's JSON request through the REAL in-process `/query`
//! router (`grax_server::router`, via `tower::ServiceExt::oneshot`, no socket bind), proving the JSON
//! adapter leg agrees with the direct runner's own logical result while carrying its own JSON-specific
//! request/response encode/decode byte accounting.
//!
//! `harness::protobuf` (21c-S14) drives the workload's protobuf request directly through
//! `GrpcAdapter::run` (the tonic-generated `Grax` trait method, no transport/listener/socket at all),
//! proving the protobuf adapter leg agrees with the direct runner's own logical result while carrying its
//! own protobuf-specific request/response encode/decode byte accounting.
//!
//! `harness::hf1`/`harness::witnesses` (21c-S24) produce the FIRST P0A hard-floor witness: HF-1, point
//! lookup by index, hot. Unlike the two canonical measurements' own cross-surface/cross-concurrency
//! scope, `harness::hf1` builds its own independent LITERAL-valued statement (never S11's own
//! deliberately parameterized `LogicalWorkload`, which cannot reach an `IndexSeekScan`), structurally
//! proves it plans through a genuine index seek via a service-side `EXPLAIN`, then collects raw
//! embedded-facade samples through its own dedicated, Criterion-independent loop; see
//! `cap.a3.index_seek.inline_literal_equality` and `cap.a3.index_seek.parameterized`.
//! `harness::witnesses`
//! is the shared persistence tail this and every later HF-2..HF-6 producer story reuses.
//!
//! `harness::hf2` (21c-S25) produces HF-2: 1-hop expansion, hot, moderate degree. Mirrors `harness::hf1`'s
//! own structure, reusing `harness::witnesses::persist_hard_floor_witness` unmodified — its own contract
//! criterion is about the adjacency-scan expansion mechanism (an internal `grax-traverse` property
//! already independently tested), so it verifies the returned row count/shape at every sample instead of
//! a separate index-seek structural proof.
//!
//! `harness::hf3` (21c-S26) produces HF-3: sustained single-writer ingest, hot, batched commits — the
//! FIRST witness in this division to exercise the single-writer/MVCC model directly rather than reading
//! an already-built dataset. Seeds its own small, unlabeled node set (no property index needed), runs a
//! real sequence of `Durability::Immediate`-committed batched edge-ingest write transactions, and emits
//! ONE `ThroughputEvidence` observation (`items_completed`/`elapsed_nanos`/`unit`) over the whole
//! sequence — unlike the latency witnesses' own many-raw-samples design, `ThroughputEvidence`'s own
//! schema is a single triple, not a `Vec`.
//!
//! `harness::hf4` (21c-S27) produces HF-4: single small commit latency (`Immediate` fsync). Returns to
//! the many-raw-samples `LatencyEvidence` design (matching HF-1/HF-2) after HF-3's own single-throughput-
//! triple design: seeds two fixed endpoints once, then times `HF4_SAMPLE_SIZE` INDEPENDENT single-edge
//! commits individually, each spanning the full `begin_write`/`create_edge`/`commit` sequence through
//! genuine fsync completion — this harness's own direct storage-layer dispatch has no cancellation/
//! timeout mechanism that could truncate that interval, unlike the server's own bounded writer lane.
//!
//! The output names no storage engine and is not for comparisons or published figures.

// A `[[bench]]` target compiles as its own crate root, so `grax-server/src/lib.rs`'s
// `#![forbid(unsafe_code)]` does not cover it automatically; state the same repository-wide
// invariant explicitly here.
#![forbid(unsafe_code)]

// A crate root's `mod` resolves relative to its OWN directory (`benches/`), not a stem-named
// subdirectory of itself, so the path to the shared tree must be explicit.
#[path = "phase5_protocol/mod.rs"]
mod harness;

use criterion::{criterion_group, criterion_main, Criterion};
use harness::dataset::{build_dataset, DatasetProfile};
use harness::direct::{run_embedded, run_paired, run_service};
use harness::fixture::Fixture;
use harness::hf6::{run_hf6_sweep, seed_hf6_bootstrap_edge};
use harness::json::run_json;
use harness::larger_than_cache_dataset::{
    build_larger_than_cache_dataset, LargerThanCacheDatasetProfile,
};
use harness::metadata::{current_platform, ReproducibilityMetadata};
use harness::protobuf::run_protobuf;
use harness::read_executor_scaling::{
    assert_bound_audit_holds, config_with_concurrency, persist_read_executor_scaling_evidence,
    run_audited_concurrency_point, run_concurrency_point, ScalingPointSamples,
    CONFIGURED_READ_CONCURRENCY, CURVE_POINTS, OVERSUBSCRIBED_QUEUEING_PROBE,
};
use harness::run_mode::classify_current_run_mode;
use harness::stats::{checked_items_per_second, latency_evidence_from_samples};
use harness::workload::LogicalWorkload;
use std::hint::black_box;
use std::time::Instant;

/// The `protocol_overhead` group's pinned Criterion sample count (round-1 review finding, 21c-S15):
/// matches Criterion's own documented unconfigured default (`criterion::SamplingMode`'s default
/// config, `sample_size: 100` in the pinned `criterion-0.5.1` source), made EXPLICIT and applied via
/// `BenchmarkGroup::sample_size` so `ReproducibilityMetadata::sample_count` can never silently drift
/// from the group's actual configured sample count.
const PROTOCOL_OVERHEAD_SAMPLE_SIZE: usize = 100;

/// The canonical `protocol_overhead` measurement (21c-S15): four separately-named Criterion
/// sub-benchmarks — `"embedded"`, `"direct_service"`, `"json_adapter"`, `"protobuf_adapter"` — each
/// repeatedly dispatching the SAME seeded workload through its own already-tested runner, at one fixed
/// concurrency (no concurrency axis is varied here; that is 21c-S17's exclusive job). Runs on the
/// shared `harness::runtime` factory so that factory stays consumed. 21c-S22 additionally runs a
/// DEDICATED, Criterion-independent sampling loop for each layer (never `Bencher::iter_custom`, whose
/// closure Criterion may skip entirely under `--list`/`--ignored`/a name filter, or invoke ADDITIONAL
/// times during its own internal warm-up — either of which would corrupt or omit the evidence sample
/// set) to collect genuinely REAL raw per-iteration latency samples, converts them into
/// `EvidenceSubject::ProtocolOverhead` evidence, and persists them via `harness::protocol_overhead`.
fn protocol_overhead(c: &mut Criterion) {
    let rt = harness::runtime::current_thread_runtime();
    // A real read of the runtime's own flavor (not a hardcoded literal), so a future accidental drift
    // in `harness::runtime`'s construction would show up in recorded metadata too.
    let runtime_flavor = format!("{:?}", rt.handle().runtime_flavor());

    // Diagnostic only — this invocation's own run mode is never asserted against this function's own
    // transitional metadata below (a developer-smoke run's structurally-valid data must never be
    // conflatable with genuine `p5` evidence, so no
    // combinator is invented here).
    let run_mode = classify_current_run_mode();
    // Constructed ONCE and reused for BOTH the provenance gate below and this run's own evidence
    // persistence further down. It must be exactly one value, not two constructions of the "same"
    // thing: for a non-dedicated-host run `RunArtifact::for_mode` mints a process-and-timestamp-unique
    // scratch directory, so a second call would yield a genuinely DIFFERENT artifact — the gate would
    // then qualify one location while the evidence was written to, and cleaned up from, another.
    // THE run artifact for this whole invocation, shared by every producer (21c-S32).
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Resolved ABOVE this function's metadata record (21c-S35): the shared provenance gate must be
    // consulted before the fields it supplies are constructed, and resolving it early also means a
    // `p5` run that cannot substantiate its provenance aborts before any measurement.
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);
    eprintln!(
        "phase5_protocol run mode: {run_mode:?} (p5 dedicated-host candidate: {})",
        run_mode.is_p5_dedicated_host_candidate()
    );

    // Exercises the checked throughput aggregator (21c-S8) on illustrative placeholder counts — a real
    // read of its computed rate, not merely a construction site. This placeholder's own real consumer
    // is a later throughput-evidence story (e.g. HF-3's ingest-throughput witness, 21c-S26) — unlike
    // `latency_evidence_from_samples`, which 21c-S22's own real `protocol_overhead` evidence pipeline
    // below now genuinely consumes.
    let placeholder_rate = checked_items_per_second(1_000, 1_000_000_000)
        .expect("1,000 items over exactly one second is a well-defined, non-overflowing rate");
    assert_eq!(placeholder_rate, 1_000);

    // Creates and tears down the benchmark-owned fixture (21c-S9) OUTSIDE the timed closures below,
    // seeding it with one deterministic dataset (21c-S10), deriving a matching logical workload's
    // requests (21c-S11), and dispatching it against every execution path (21c-S12/S13/S14) before
    // teardown — all non-timing; timed measurement is this story's own `protocol_overhead` group,
    // registered further below.
    let fixture = Fixture::new();
    let _fixture_cleanup_authority = fixture.cleanup_authority();
    // Real reads of every accessor (not merely construction sites) — a fresh database has a positive
    // configured read-concurrency cap, its real started service reports its own idle state, and its
    // dedicated runtime is current-thread-flavored, matching 21c-S2's own factory contract.
    assert!(fixture.database().max_open_read_txns() > 0);
    let _ = fixture.service().state();
    assert_eq!(
        format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        format!("{:?}", rt.handle().runtime_flavor())
    );
    let _fixture_db_path = fixture.database_path().to_owned();

    // A real read of `build_dataset`'s own computed fingerprint (not merely a construction site) —
    // self-consistency checks against the profile's own inputs, matching S3/S8's own placeholder pattern.
    let dataset_profile = DatasetProfile {
        node_count: 32,
        edges_per_node: 4,
        seed: 0xD474_5E7C,
    };
    let fingerprint = build_dataset(fixture.database(), &dataset_profile);
    assert_eq!(
        fingerprint.node_count,
        u64::from(dataset_profile.node_count)
    );
    assert_eq!(
        fingerprint.edge_count,
        u64::from(dataset_profile.node_count) * u64::from(dataset_profile.edges_per_node)
    );
    assert_eq!(fingerprint.index_entry_count, fingerprint.node_count);
    assert_eq!(
        fingerprint.sample_node_out_degree,
        u64::from(dataset_profile.edges_per_node)
    );

    // Real reproducibility metadata (21c-S3), now that a real fixture/dataset exist — replacing the
    // earlier placeholder's fake `seed`/`dataset_node_count`/`store_cache_bytes`/`indexes`/
    // `sample_count` values with this measurement's OWN actual facts. `concurrency` stays explicitly
    // `1`: `protocol_overhead` varies NO concurrency axis (21c-S17's `read_executor_scaling`
    // exclusively owns that). `sample_count` is PINNED to `PROTOCOL_OVERHEAD_SAMPLE_SIZE` and applied
    // to the Criterion group below via `sample_size` (round-1 review finding: leaving `sample_count: 1`
    // while Criterion's own unconfigured default silently ran 100 samples would make this "real"
    // metadata field false — pinning both together keeps them from ever silently drifting apart).
    // `commit_id`/`platform` remain intentionally CALLER-SUPPLIED free text (per this field's own
    // established rationale, 21c-S3): neither is portably auto-detectable without a new dependency, so
    // neither is "real" in the same sense as the dataset-derived fields above — this story does not
    // claim otherwise. `storage_medium` and `commit_id` are genuinely operator-supplied/resolved via
    // the shared fail-closed provenance gate (21c-S35) rather than hardcoded placeholders, since
    // 21c-S22 is the FIRST story that can durably publish this metadata to the authoritative `p5`
    // location for a real dedicated-host run — S3's own established contract requires `storage_medium`
    // to be "always caller-supplied, never auto-defaulted to a placeholder that would defeat
    // validation's purpose."
    let metadata = ReproducibilityMetadata {
        seed: dataset_profile.seed,
        dataset_node_count: fingerprint.node_count as usize,
        dataset_edge_count: fingerprint.edge_count as usize,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "hot".to_owned(),
        indexes: vec!["BenchNode.key".to_owned()],
        service_config_fingerprint: grax_server::ServerConfig::default().fingerprint(),
        runtime_flavor,
        batch_size: 1,
        sample_count: PROTOCOL_OVERHEAD_SAMPLE_SIZE,
        concurrency: 1,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata.validate().expect(
        "the real metadata record built from the fixture/dataset is complete by construction",
    );
    // `validate()` deliberately does not check `seed`/`service_config_fingerprint` (every `u64` bit
    // pattern is a legitimate value for both), so assert their self-consistency directly here — the
    // only place in this compilation unit that reads them back.
    assert_eq!(metadata.seed, dataset_profile.seed);
    assert_eq!(
        metadata.service_config_fingerprint,
        grax_server::ServerConfig::default().fingerprint()
    );

    // A real read of every derived request bundle's every field (not merely a construction site or a
    // partial read — the dual-compilation dead-code discipline this sub-slice's own placeholder already
    // follows) — the workload targets key=0, matching the dataset just seeded above under the SAME seed
    // (21c-S11).
    let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);
    let embedded_request = workload.to_embedded_request();
    let service_request = workload.to_service_request();
    let json_request = workload.to_json_request();
    let protobuf_request = workload.to_protobuf_request();

    assert_eq!(
        embedded_request.statement,
        LogicalWorkload::POINT_LOOKUP_STATEMENT
    );
    assert!(matches!(
        embedded_request.parameters.get("key"),
        Some(grax::Value::Int(0))
    ));
    assert_eq!(embedded_request.seed_identity, dataset_profile.seed);
    assert_eq!(embedded_request.expected.row_count, 1);
    assert_eq!(embedded_request.expected.returned_key, 0);

    assert_eq!(service_request.mode, grax_server::QueryMode::Auto);
    assert_eq!(
        service_request.statement,
        LogicalWorkload::POINT_LOOKUP_STATEMENT
    );
    assert!(matches!(
        service_request.parameters.get("key"),
        Some(grax::Value::Int(0))
    ));
    assert_eq!(service_request.seed_identity, dataset_profile.seed);
    assert_eq!(service_request.expected.row_count, 1);

    assert_eq!(
        json_request.wire.statement,
        LogicalWorkload::POINT_LOOKUP_STATEMENT
    );
    assert_eq!(
        json_request.wire.params.get("key"),
        Some(&grax_wire::WireCell::Int(0))
    );
    assert_eq!(json_request.seed_identity, dataset_profile.seed);
    assert_eq!(json_request.expected.row_count, 1);

    assert_eq!(
        protobuf_request.wire.statement,
        LogicalWorkload::POINT_LOOKUP_STATEMENT
    );
    assert_eq!(protobuf_request.wire.parameters.len(), 1);
    assert_eq!(protobuf_request.seed_identity, dataset_profile.seed);
    assert_eq!(protobuf_request.expected.returned_key, 0);

    // Pre-flight correctness sanity check — dispatches every runner ONCE, OUTSIDE any timed closure,
    // asserting each agrees with the workload's own expected result (21c-S12/S13/S14). Catches a logic
    // regression with a clear assertion message immediately, before the FOUR timed sub-benchmarks below
    // repeat these exact same dispatch calls. Both legs must agree on the logical result while their
    // `Stage` facts remain genuinely distinct.
    let paired = run_paired(&fixture, &workload);
    assert_eq!(paired.embedded.row_count, workload.expected().row_count);
    assert_eq!(
        paired.embedded.returned_key,
        workload.expected().returned_key
    );
    assert_eq!(paired.service.row_count, workload.expected().row_count);
    assert_eq!(
        paired.service.returned_key,
        workload.expected().returned_key
    );
    assert_ne!(paired.embedded.stage, paired.service.stage);

    // Drives the workload's JSON request through the real in-process router (21c-S13), proving it agrees
    // with the direct runner's own logical result while carrying its own encode/decode byte accounting.
    let json_result = run_json(fixture.service(), fixture.runtime(), &workload);
    assert_eq!(json_result.row_count, workload.expected().row_count);
    assert_eq!(json_result.returned_key, workload.expected().returned_key);
    assert!(json_result.request_bytes > 0);
    assert!(json_result.response_bytes > 0);

    // Drives the workload's protobuf request directly through `GrpcAdapter::run` (21c-S14) — no
    // transport/listener/socket — proving parity with the direct runner plus its own byte accounting.
    let protobuf_result = run_protobuf(fixture.service(), fixture.runtime(), &workload);
    assert_eq!(protobuf_result.row_count, workload.expected().row_count);
    assert_eq!(
        protobuf_result.returned_key,
        workload.expected().returned_key
    );
    assert!(protobuf_result.request_bytes > 0);
    assert!(protobuf_result.response_bytes > 0);

    // The real evidence-emission step (this story's own single acceptance criterion): a DEDICATED,
    // Criterion-independent sampling loop per layer — never `Bencher::iter_custom` registered with
    // Criterion's own `bench_function`. Criterion's own warm-up phase calls the SAME user closure
    // registered with `bench_function` (confirmed against the vendored `criterion-0.5.1` source,
    // `routine.rs`'s `Function::warm_up`), so samples captured THERE would mix un-representative
    // warm-up timings into the evidence set; worse, Criterion's own `--list`/`--ignored`/a name filter
    // can skip invoking a registered closure ENTIRELY (verified empirically: both `--list` and a name
    // filter excluding `protocol_overhead` leave an `iter_custom`-based sample vector empty). In the
    // ABANDONED `iter_custom` design this sub-slice's own round-1 review rejected, that would have made
    // the persistence step observe empty samples AFTER already resetting the durable subject —
    // corrupting or erasing real prior evidence (this is now purely historical: the CURRENT design
    // below persists nothing until after Criterion's own official group and fixture teardown both
    // succeed, and validates every layer's samples are non-empty before any sidecar mutation at all). A
    // plain, unconditional Rust loop run exactly `PROTOCOL_OVERHEAD_SAMPLE_SIZE` times (matching
    // `metadata.sample_count`, pinned above) is immune to all of this: it always runs, in full,
    // regardless of any Criterion CLI flag.
    let embedded_samples_nanos = collect_layer_samples(|| {
        black_box(run_embedded(fixture.database(), &workload));
    });
    let direct_service_samples_nanos = collect_layer_samples(|| {
        black_box(run_service(fixture.service(), fixture.runtime(), &workload));
    });
    let json_adapter_samples_nanos = collect_layer_samples(|| {
        black_box(run_json(fixture.service(), fixture.runtime(), &workload));
    });
    let protobuf_adapter_samples_nanos = collect_layer_samples(|| {
        black_box(run_protobuf(
            fixture.service(),
            fixture.runtime(),
            &workload,
        ));
    });

    // `run_artifact` was already computed early (right after `run_mode`), before `metadata` was built —
    // reused here, not recomputed, so the SAME resolved location decided this run's `storage_medium`
    // requirement above.
    let layers = [
        harness::protocol_overhead::ProtocolLayerSamples {
            layer: "embedded",
            samples_nanos: embedded_samples_nanos,
        },
        harness::protocol_overhead::ProtocolLayerSamples {
            layer: "direct_service",
            samples_nanos: direct_service_samples_nanos,
        },
        harness::protocol_overhead::ProtocolLayerSamples {
            layer: "json_adapter",
            samples_nanos: json_adapter_samples_nanos,
        },
        harness::protocol_overhead::ProtocolLayerSamples {
            layer: "protobuf_adapter",
            samples_nanos: protobuf_adapter_samples_nanos,
        },
    ];

    // Criterion's OWN official timed measurement — entirely UNCHANGED from 21c-S15/S17's own
    // established `Bencher::iter` form, and entirely DECOUPLED from the evidence samples collected
    // above: this group exists for Criterion's own statistical/HTML reporting, never as this story's
    // own evidence source. `sample_size` is PINNED (round-1 review finding, 21c-S15) to
    // `PROTOCOL_OVERHEAD_SAMPLE_SIZE` — the SAME value recorded in `metadata.sample_count` above — so
    // the two can never silently drift apart the way an unconfigured Criterion default (100) would.
    let mut group = c.benchmark_group("protocol_overhead");
    group.sample_size(PROTOCOL_OVERHEAD_SAMPLE_SIZE);
    group.bench_function("embedded", |b| {
        b.iter(|| black_box(run_embedded(fixture.database(), &workload)))
    });
    group.bench_function("direct_service", |b| {
        b.iter(|| black_box(run_service(fixture.service(), fixture.runtime(), &workload)))
    });
    group.bench_function("json_adapter", |b| {
        b.iter(|| black_box(run_json(fixture.service(), fixture.runtime(), &workload)))
    });
    group.bench_function("protobuf_adapter", |b| {
        b.iter(|| {
            black_box(run_protobuf(
                fixture.service(),
                fixture.runtime(),
                &workload,
            ))
        })
    });
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    // The real evidence-persistence step (this story's own acceptance criterion) runs LAST — only
    // AFTER Criterion's own official measurement above and fixture teardown have BOTH already
    // succeeded (round-3 review finding: this sub-slice's own contract states "a noisy, incomplete,
    // stale, or developer-host run is a failed evidence run" — publishing durable `p5` evidence before
    // the rest of this invocation is known to have completed successfully would let a later panic or
    // teardown failure leave behind evidence from a run that never actually finished). `run_artifact`/
    // `layers`/`metadata` do not depend on `fixture`, which is already consumed by `teardown()` above.
    harness::protocol_overhead::persist_protocol_overhead_evidence(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        &layers,
    )
    .expect("persisting the real protocol_overhead evidence succeeds");
}

/// Runs `dispatch` exactly `PROTOCOL_OVERHEAD_SAMPLE_SIZE` times, timing each call individually with
/// `Instant`, returning every call's own nanosecond elapsed time. Entirely independent of Criterion's
/// own `Bencher`/`bench_function` machinery (see `protocol_overhead`'s own doc for why) — this is a
/// plain, unconditional Rust loop, so it always collects the full, real sample set regardless of any
/// Criterion CLI flag, and is never contaminated by Criterion's own internal warm-up phase.
fn collect_layer_samples(mut dispatch: impl FnMut()) -> Vec<u64> {
    let mut samples_nanos = Vec::with_capacity(PROTOCOL_OVERHEAD_SAMPLE_SIZE);
    for _ in 0..PROTOCOL_OVERHEAD_SAMPLE_SIZE {
        let start = Instant::now();
        dispatch();
        samples_nanos.push(start.elapsed().as_nanos() as u64);
    }
    samples_nanos
}

/// The HF-1 witness (21c-S24): point lookup by index, hot (`spec/perf-contract.md` §1, "p99 < 1 ms",
/// embedded, single query). Unlike `protocol_overhead`/`read_executor_scaling`'s own CANONICAL,
/// cross-surface/cross-concurrency measurements, this witness targets exactly ONE floor via its own
/// independent, LITERAL-valued statement (`harness::hf1`) — genuinely index-seek-eligible, unlike
/// S11's own deliberately parameterized `LogicalWorkload`; see
/// `cap.a3.index_seek.inline_literal_equality` and `cap.a3.index_seek.parameterized`. Registers ONE
/// trivial Criterion
/// `bench_function` purely for Criterion's own statistical/HTML reporting (matching
/// `protocol_overhead`'s own established S22 decoupling precedent) — decoupled from this witness's own
/// dedicated, Criterion-independent sampling loop, which is its sole real evidence source. Builds its
/// OWN fixture/dataset, matching every other registered function's own established
/// per-function-owns-its-fixture precedent (never sharing a fixture across registered functions).
fn hf1_indexed_point_lookup(c: &mut Criterion) {
    // THE run artifact for this whole invocation, shared by every producer (21c-S32) — never a
    // per-producer construction, which for a non-dedicated-host run would mint a separate
    // timestamp-unique directory and scatter this run's evidence across eight bundles.
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);

    let fixture = Fixture::new();
    let dataset_profile = DatasetProfile {
        node_count: 32,
        edges_per_node: 4,
        seed: 0xD474_5E7C,
    };
    let fingerprint = build_dataset(fixture.database(), &dataset_profile);
    let key_value = 0i64;

    // Pre-flight structural eligibility check, OUTSIDE any timed closure (21c-S24's own acceptance
    // criterion): the literal statement must genuinely plan through an IndexSeekScan, never a
    // silently-degraded LabelScan.
    harness::hf1::assert_index_seek_eligible(fixture.service(), fixture.runtime(), key_value);

    // Real reproducibility metadata (21c-S3), matching `protocol_overhead`'s own established
    // construction (21c-S15). `storage_medium` and `commit_id` both come from the shared fail-closed
    // provenance gate resolved above (21c-S35). This witness's own `persist_hard_floor_witness` call
    // below genuinely writes to `run_artifact.base_dir()`, which for a genuine acknowledged
    // dedicated-host run IS the real, durable, workspace-relative `p5` location — so
    // `ReproducibilityMetadata::storage_medium`'s own established "never auto-defaulted to a
    // placeholder" contract (21c-S3) is a LIVE constraint for this witness, which is exactly what that
    // gate enforces.
    let metadata = ReproducibilityMetadata {
        seed: dataset_profile.seed,
        dataset_node_count: fingerprint.node_count as usize,
        dataset_edge_count: fingerprint.edge_count as usize,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "hot".to_owned(),
        indexes: vec!["BenchNode.key".to_owned()],
        service_config_fingerprint: grax_server::ServerConfig::default().fingerprint(),
        runtime_flavor: format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        batch_size: 1,
        sample_count: harness::hf1::HF1_SAMPLE_SIZE,
        concurrency: 1,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata
        .validate()
        .expect("the real HF-1 metadata record is complete by construction");

    // The real evidence-collection step: a DEDICATED, Criterion-independent sampling loop (see
    // `harness::hf1`'s own module doc for why — this witness registers no `bench_function` for its own
    // evidence at all).
    let samples_nanos = harness::hf1::collect_hf1_samples(fixture.database(), key_value);

    // Criterion's OWN official timed measurement — purely for Criterion's own statistical/HTML
    // reporting, entirely decoupled from the evidence samples collected above, matching
    // `protocol_overhead`'s own established decoupling precedent.
    let mut group = c.benchmark_group("hf1_indexed_point_lookup");
    group.sample_size(harness::hf1::HF1_SAMPLE_SIZE);
    group.bench_function("indexed_point_lookup", |b| {
        b.iter(|| black_box(harness::hf1::run_hf1_query(fixture.database(), key_value)))
    });
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    // The real evidence-persistence step runs LAST — only AFTER Criterion's own official measurement
    // above and fixture teardown have BOTH already succeeded (matching 21c-S22's own round-3-corrected
    // discipline: this sub-slice's own contract states "a noisy, incomplete, stale, or developer-host
    // run is a failed evidence run").
    let latency = latency_evidence_from_samples(samples_nanos)
        .expect("HF1_SAMPLE_SIZE (> 0) samples is always non-empty");
    harness::witnesses::persist_hard_floor_witness(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        harness::evidence::EvidenceSubject::Hf1IndexedPointLookup,
        harness::evidence::EvidenceKind::Latency(latency),
    )
    .expect("persisting the HF-1 witness succeeds");
}

/// The HF-2 witness (21c-S25): 1-hop expansion, hot, moderate degree (`spec/perf-contract.md` §1, "p99
/// < 2 ms"). Mirrors `hf1_indexed_point_lookup`'s own already-twice-reviewed structure exactly: builds
/// its OWN fixture/dataset, runs the pre-flight degree/shape verification (via `collect_hf2_samples`'s
/// own internal per-sample assertion, since HF-2's contract criterion is about the adjacency-scan
/// expansion mechanism, not an index-seek plan shape — see `harness::hf2`'s own module doc for why no
/// separate `assert_*_eligible` pre-flight call exists here, unlike HF-1's), builds real metadata,
/// registers ONE trivial Criterion `bench_function` purely for Criterion's own statistical/HTML
/// reporting (decoupled from this witness's own dedicated sampling loop), tears down the fixture, THEN
/// persists the real HF-2 witness via the ALREADY-COMMITTED, unmodified `harness::witnesses::
/// persist_hard_floor_witness` (21c-S24).
fn hf2_one_hop_expansion(c: &mut Criterion) {
    // THE run artifact for this whole invocation, shared by every producer (21c-S32) — never a
    // per-producer construction, which for a non-dedicated-host run would mint a separate
    // timestamp-unique directory and scatter this run's evidence across eight bundles.
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);

    let fixture = Fixture::new();
    let dataset_profile = DatasetProfile {
        node_count: 32,
        edges_per_node: 4,
        seed: 0xD474_5E7C,
    };
    let fingerprint = build_dataset(fixture.database(), &dataset_profile);
    let key_value = 0i64;
    // `edges_per_node` (4) is explicitly within HF-2's own "≤ ~100" moderate-degree range.
    let expected_degree = dataset_profile.edges_per_node as usize;

    let metadata = ReproducibilityMetadata {
        seed: dataset_profile.seed,
        dataset_node_count: fingerprint.node_count as usize,
        dataset_edge_count: fingerprint.edge_count as usize,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "hot".to_owned(),
        indexes: vec!["BenchNode.key".to_owned()],
        service_config_fingerprint: grax_server::ServerConfig::default().fingerprint(),
        runtime_flavor: format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        batch_size: 1,
        sample_count: harness::hf2::HF2_SAMPLE_SIZE,
        concurrency: 1,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata
        .validate()
        .expect("the real HF-2 metadata record is complete by construction");

    let samples_nanos =
        harness::hf2::collect_hf2_samples(fixture.database(), key_value, expected_degree);

    let mut group = c.benchmark_group("hf2_one_hop_expansion");
    group.sample_size(harness::hf2::HF2_SAMPLE_SIZE);
    group.bench_function("one_hop_expansion", |b| {
        b.iter(|| {
            black_box(harness::hf2::run_hf2_query(
                fixture.database(),
                key_value,
                expected_degree,
            ))
        })
    });
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    let latency = latency_evidence_from_samples(samples_nanos)
        .expect("HF2_SAMPLE_SIZE (> 0) samples is always non-empty");
    harness::witnesses::persist_hard_floor_witness(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        harness::evidence::EvidenceSubject::Hf2OneHopExpansion,
        harness::evidence::EvidenceKind::Latency(latency),
    )
    .expect("persisting the HF-2 witness succeeds");
}

/// The HF-3 witness (21c-S26): sustained single-writer ingest, hot, batched commits
/// (`spec/perf-contract.md` §1, "≥ 50,000 edges/sec"). Unlike HF-1/HF-2 (both read-only over an
/// already-built dataset), this is the FIRST registered function in this division to exercise the
/// single-writer/MVCC model directly: seeds its own dedicated node set (`harness::hf3::seed_hf3_nodes`,
/// no property index — HF-3's own contract criterion is edge-ingest throughput, not point lookup),
/// selects the smoke or dedicated-host workload shape (`harness::hf3::hf3_workload_shape`, round-1
/// review finding — a small smoke-only shape cannot honestly represent HF-3's own "sustained" contract
/// wording for a genuine dedicated-host run), runs the real sustained batched ingest
/// (`harness::hf3::run_hf3_ingest_batches`, which itself verifies the observed commit count against
/// `batch_count` via `commit_seq`) to compute ONE `ThroughputEvidence` observation (never a `Vec` of
/// samples — `ThroughputEvidence`'s own schema is a single triple, 21c-S5), registers ONE trivial
/// Criterion `bench_function` purely for Criterion's own statistical/HTML reporting (a SEPARATE, tiny
/// one-edge-per-iteration batch against the SAME seeded node set — never reused as or double-counted
/// into the real measurement, which is captured BEFORE this group even runs), tears down the fixture,
/// THEN persists the real HF-3 witness via the ALREADY-COMMITTED, unmodified `harness::witnesses::
/// persist_hard_floor_witness` (21c-S24).
fn hf3_batched_ingest_throughput(c: &mut Criterion) {
    // THE run artifact for this whole invocation, shared by every producer (21c-S32) — never a
    // per-producer construction, which for a non-dedicated-host run would mint a separate
    // timestamp-unique directory and scatter this run's evidence across eight bundles.
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);
    let shape = harness::hf3::hf3_workload_shape(run_artifact.is_p5_dedicated_host());

    let fixture = Fixture::new();
    let (node_ids, rel) = harness::hf3::seed_hf3_nodes(fixture.database());

    let metadata = ReproducibilityMetadata {
        // No seeded-PRNG structural fingerprint claim for this witness (unlike `DatasetProfile::seed`,
        // 21c-S10) — `run_hf3_ingest_batches`'s own deterministic modulo-based edge spread needs no seed.
        seed: 0,
        dataset_node_count: harness::hf3::HF3_NODE_COUNT as usize,
        dataset_edge_count: shape.batch_size * shape.batch_count,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "hot".to_owned(),
        // Genuinely accurate, not a placeholder: this witness builds NO property index at all (see
        // `harness::hf3`'s own module doc for why) — "none" states that real fact, it does not stand in
        // for missing information the way `storage_medium`'s own reserved placeholder would.
        indexes: vec!["none".to_owned()],
        service_config_fingerprint: grax_server::ServerConfig::default().fingerprint(),
        runtime_flavor: format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        // The ACTUAL configured batch size this run exercises (smoke or dedicated-host) — never the
        // placeholder `1` other registered functions still carry for this field.
        batch_size: shape.batch_size,
        // This witness records exactly one throughput observation, so `1` genuinely describes it.
        sample_count: 1,
        concurrency: 1,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata
        .validate()
        .expect("the real HF-3 metadata record is complete by construction");

    // The real evidence-collection step: one sustained batched-ingest run, timed as a whole.
    let result = harness::hf3::run_hf3_ingest_batches(
        fixture.database(),
        &node_ids,
        rel,
        shape.batch_size,
        shape.batch_count,
    );
    // Defense in depth at this production call site too (round-1 review finding): `run_hf3_ingest_batches`
    // already asserts this invariant internally, but re-checking the exposed field here means a future
    // refactor that stops threading the internal assertion through is still caught right where the
    // evidence is actually persisted.
    assert_eq!(
        result.commits_performed, shape.batch_count as u64,
        "the HF-3 witness must observe exactly the configured batch_count as independently committed \
         transactions before its evidence is trusted"
    );

    // Criterion's OWN official timed measurement — a SEPARATE, tiny one-edge-per-iteration batch
    // against the same seeded node set, purely for Criterion's own statistical/HTML reporting, entirely
    // decoupled from `result` above (already computed and captured before this group ever runs).
    let mut group = c.benchmark_group("hf3_batched_ingest_throughput");
    group.bench_function("ingest_batch", |b| {
        b.iter(|| {
            let w = fixture
                .database()
                .storage()
                .begin_write()
                .expect("beginning a criterion-reporting HF-3 write transaction succeeds");
            w.ingest(|batch| {
                let src = node_ids[0];
                let dst = node_ids[1 % node_ids.len()];
                batch.create_edge(src, dst, rel, grax::PropMap::new())?;
                Ok(())
            })
            .expect("ingesting a criterion-reporting HF-3 edge succeeds");
            w.commit()
                .expect("committing a criterion-reporting HF-3 edge succeeds");
        })
    });
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    harness::witnesses::persist_hard_floor_witness(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        harness::evidence::EvidenceSubject::Hf3BatchedIngestThroughput,
        harness::evidence::EvidenceKind::Throughput(harness::evidence::ThroughputEvidence {
            items_completed: result.edges_committed,
            elapsed_nanos: result.elapsed_nanos,
            unit: "edges".to_owned(),
        }),
    )
    .expect("persisting the HF-3 witness succeeds");
}

/// The HF-4 witness (21c-S27): single small commit latency (`Immediate` fsync,
/// `spec/perf-contract.md` §1, "p99 < 5 ms"). Unlike HF-3's own single-throughput-triple design, this
/// witness returns to the many-raw-samples `LatencyEvidence` design (matching HF-1/HF-2): builds its own
/// minimal two-endpoint/one-bootstrap-edge scratch state (`harness::hf4::seed_hf4_endpoints`, no
/// pre-existing 21c-S10 dataset), collects `HF4_SAMPLE_SIZE` INDEPENDENT single-commit samples via its
/// own dedicated, Criterion-independent loop (`harness::hf4::collect_hf4_samples`), registers ONE
/// trivial Criterion `bench_function` purely for Criterion's own statistical/HTML reporting (a SEPARATE
/// one-commit-per-iteration closure against the SAME seeded endpoints, decoupled from the real
/// measurement), tears down the fixture, THEN persists the real HF-4 witness via the ALREADY-COMMITTED,
/// unmodified `harness::witnesses::persist_hard_floor_witness` (21c-S24).
fn hf4_immediate_commit_latency(c: &mut Criterion) {
    // THE run artifact for this whole invocation, shared by every producer (21c-S32) — never a
    // per-producer construction, which for a non-dedicated-host run would mint a separate
    // timestamp-unique directory and scatter this run's evidence across eight bundles.
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);

    let fixture = Fixture::new();
    let endpoints = harness::hf4::seed_hf4_endpoints(fixture.database());

    let metadata = ReproducibilityMetadata {
        // No seeded-PRNG shape claim — two fixed endpoints, no dataset-shape randomness.
        seed: 0,
        // The two seeded endpoints / the one bootstrap edge — genuine facts at metadata-construction
        // time (see `harness::hf4`'s own module doc for why a non-zero `dataset_edge_count` is required
        // here), never placeholders.
        dataset_node_count: 2,
        dataset_edge_count: 1,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "hot".to_owned(),
        // Genuinely accurate, not a placeholder: this witness builds NO property index at all.
        indexes: vec!["none".to_owned()],
        service_config_fingerprint: grax_server::ServerConfig::default().fingerprint(),
        runtime_flavor: format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        // One mutation (a single edge) per commit, genuinely.
        batch_size: 1,
        sample_count: harness::hf4::HF4_SAMPLE_SIZE,
        concurrency: 1,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata
        .validate()
        .expect("the real HF-4 metadata record is complete by construction");

    let samples_nanos = harness::hf4::collect_hf4_samples(fixture.database(), &endpoints);

    let mut group = c.benchmark_group("hf4_immediate_commit_latency");
    group.sample_size(harness::hf4::HF4_SAMPLE_SIZE);
    group.bench_function("immediate_commit", |b| {
        b.iter(|| harness::hf4::run_hf4_commit(fixture.database(), &endpoints))
    });
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    let latency = latency_evidence_from_samples(samples_nanos)
        .expect("HF4_SAMPLE_SIZE (> 0) samples is always non-empty");
    harness::witnesses::persist_hard_floor_witness(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        harness::evidence::EvidenceSubject::Hf4ImmediateCommitLatency,
        harness::evidence::EvidenceKind::Latency(latency),
    )
    .expect("persisting the HF-4 witness succeeds");
}

/// The canonical `read_executor_scaling` measurement (21c-S17): three separately-named curve points
/// (`"below_cap"`, `"at_cap"`, `"over_cap"`) against ONE fixed `CONFIGURED_READ_CONCURRENCY`, each
/// repeatedly dispatching its own offered count of genuinely concurrent requests against the SAME
/// seeded fixture/workload. This function's own dispatch mechanics live in
/// `harness::read_executor_scaling`; this Criterion GROUP REGISTRATION itself lives here in the
/// bench-only crate root (matching `protocol_overhead`'s own precedent, 21c-S15), so it is never
/// dead code in the separate `tests/phase5_protocol.rs` compilation, which never calls it.
fn read_executor_scaling(c: &mut Criterion) {
    let fixture = Fixture::with_config(config_with_concurrency(CONFIGURED_READ_CONCURRENCY));
    let dataset_profile = DatasetProfile {
        node_count: 32,
        edges_per_node: 4,
        seed: 0xD474_5E7C,
    };
    let fingerprint = build_dataset(fixture.database(), &dataset_profile);
    let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

    // Computed EARLY (depends only on the run mode) so `scaling_storage_medium` can refuse a reserved
    // placeholder BEFORE any measurement runs — the ordering every committed witness uses (S24..S27).
    // THE run artifact for this whole invocation, shared by every producer (21c-S32) — never a
    // per-producer construction, which for a non-dedicated-host run would mint a separate
    // timestamp-unique directory and scatter this run's evidence across eight bundles.
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);

    // Real reproducibility metadata (21c-S3) for this curve (21c-S23). `concurrency`/`sample_count`
    // here are CURVE-WIDE defaults — the persister overrides BOTH per point, matching
    // `ReproducibilityMetadata::concurrency`'s own documented intent ("21c-S17's scaling matrix will
    // vary this per curve point, each point its own record"). `storage_medium` and `commit_id` both
    // come from the shared fail-closed provenance gate resolved above (21c-S35).
    let metadata = ReproducibilityMetadata {
        seed: dataset_profile.seed,
        dataset_node_count: fingerprint.node_count as usize,
        dataset_edge_count: fingerprint.edge_count as usize,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "hot".to_owned(),
        indexes: vec!["BenchNode.key".to_owned()],
        // Fingerprints the configuration this curve ACTUALLY ran under
        // (`config_with_concurrency(CONFIGURED_READ_CONCURRENCY)`), NOT `ServerConfig::default()`
        // (round-1 review finding): `max_read_concurrency` participates in the fingerprint, so
        // defaulting it here would publish provenance claiming concurrency 8 alongside coordinates
        // that say 2 — contradictory metadata on every observation.
        service_config_fingerprint: config_with_concurrency(CONFIGURED_READ_CONCURRENCY)
            .fingerprint(),
        runtime_flavor: format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        batch_size: 1,
        sample_count: CONFIGURED_READ_CONCURRENCY,
        concurrency: CONFIGURED_READ_CONCURRENCY,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata
        .validate()
        .expect("the real read_executor_scaling metadata record is complete by construction");

    // Pre-flight correctness sanity check for all three points, OUTSIDE any timed closure — catches a
    // logic regression with a clear assertion message before Criterion's own timed loops run. Reads
    // `CURVE_POINTS` (the shared single source of truth) rather than its own literal list.
    for &(_name, offered) in &CURVE_POINTS {
        let results = run_concurrency_point(&fixture, &workload, offered);
        assert_eq!(results.len(), offered);
        for result in &results {
            assert_eq!(result.row_count, workload.expected().row_count);
            assert_eq!(result.returned_key, workload.expected().returned_key);
        }
    }

    // The untimed bound audit (21c-S18), now covering EVERY curve point (round-3-response finding 3:
    // the acceptance criterion is "every completed scaling point carries a successful bound audit", so
    // auditing one separate synthetic point was not enough). Each point is driven through the audited
    // runner — which builds its OWN dedicated, scheduler-isolated fixture internally (round-1 review
    // correction, see the runner's own doc for why) — asserting the SAME five bounds the dedicated
    // tests assert, via the SAME shared helper, OUTSIDE any timed closure. The TIMED sub-benchmarks
    // below (still driven by `run_concurrency_point` over THIS function's own `fixture`) are therefore
    // untouched by the sampler: no timed measurement observes a sampler task (the production seam
    // does add a couple of uncontended atomic operations per permit transition to the measured read path;
    // see `ActiveReadCounter`'s own doc. With this bench target's `occupier-hold` test seam compiled in,
    // each streaming read also takes one uncontended mutex to look for an armed hold, which the timed
    // sub-benchmarks never arm, so it is a small constant cost, not a wait). Wiring the audited variant into the
    // timed measurements themselves remains a LATER story's job — explicitly out of 21c-S23's own
    // scope. EMITTING evidence from the audited points IS 21c-S23's job, done below.
    let mut curve_samples = Vec::with_capacity(CURVE_POINTS.len());
    for &(_name, offered) in &CURVE_POINTS {
        let audited = run_audited_concurrency_point(&dataset_profile, &workload, offered);
        assert_bound_audit_holds(&audited, offered, &workload);
        // 21c-S23: this point's evidence comes from the run the audit just validated — never a
        // separate, differently-scheduled dispatch.
        curve_samples.push(ScalingPointSamples {
            configured_concurrency: CONFIGURED_READ_CONCURRENCY,
            offered_concurrency: offered,
            latencies_nanos: audited.latencies_nanos.clone(),
            elapsed_nanos: audited.elapsed_nanos,
        });
    }

    // One additional, deliberately oversubscribed probe (never a curve point, never timed): the same
    // five bounds PLUS the genuine-queueing observation, which needs a far wider queued window than
    // the curve's own `"over_cap"` point (4) reliably provides (round-1 review correction).
    let queueing_probe =
        run_audited_concurrency_point(&dataset_profile, &workload, OVERSUBSCRIBED_QUEUEING_PROBE);
    assert_bound_audit_holds(&queueing_probe, OVERSUBSCRIBED_QUEUEING_PROBE, &workload);
    assert!(
        queueing_probe
            .samples
            .iter()
            .any(|sample| sample.read_queue_depth > 0),
        "expected at least one audit sample to observe genuine queueing for an over-cap point"
    );

    // The three TIMED sub-benchmarks (21c-S17), registered from the SAME `CURVE_POINTS` array the
    // audit loop above consumes — identical Criterion behavior to three separate `bench_function`
    // calls (same group, same names, same closures), but it makes "every timed point is audited"
    // structurally impossible to break by editing one list and not the other.
    let mut group = c.benchmark_group("read_executor_scaling");
    for &(name, offered) in &CURVE_POINTS {
        group.bench_function(name, |b| {
            b.iter(|| run_concurrency_point(&fixture, &workload, offered))
        });
    }
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    // The real evidence-persistence step (21c-S23's own acceptance criterion) runs LAST — only AFTER
    // Criterion's own official measurement above and fixture teardown have BOTH already succeeded,
    // matching the discipline every committed witness follows: "a noisy, incomplete, stale, or
    // developer-host run is a failed evidence run".
    persist_read_executor_scaling_evidence(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        &curve_samples,
    )
    .expect("persisting the real read_executor_scaling curve succeeds");
}

/// The HF-5 witness (21c-S28): the engine's OWN memory ceiling (`spec/perf-contract.md` §1).
///
/// Reuses 21c-S18's audited real workload execution and its already-collected governor samples rather
/// than dispatching separately or probing whole-process RSS — see `harness::hf5`'s own module doc for
/// the full rationale, including why `ExecutionService::reserved_bytes()` and `governor().in_use()`
/// are the SAME value. Records the observed engine-owned PEAK against that same database's own
/// DEFAULT `governor().cap()`; comparing the two is 21e's job, never this witness's.
fn hf5_engine_memory_ceiling(c: &mut Criterion) {
    // THE run artifact for this whole invocation, shared by every producer (21c-S32) — never a
    // per-producer construction, which for a non-dedicated-host run would mint a separate
    // timestamp-unique directory and scatter this run's evidence across eight bundles.
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);

    let dataset_profile = DatasetProfile {
        node_count: 32,
        edges_per_node: 4,
        seed: 0xD474_5E7C,
    };
    let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

    // Resolved and validated BEFORE any measurement or fixture construction (round-1 review finding):
    // `hf5_storage_medium` PANICS on an authoritative `p5` run that lacks a genuine operator-supplied
    // medium, and doing that after the audited run would burn the full oversubscribed measurement and
    // begin a second fixture only to fail on a fact that was already knowable at entry.

    // The real observation: the peak comes from the AUDITED run's own governor samples (21c-S28).
    // `observe_hf5_engine_memory_peak` builds and tears down its OWN dedicated, scheduler-isolated
    // fixture internally (inherited from `run_audited_concurrency_point`'s round-1-corrected design).
    let peak = harness::hf5::observe_hf5_engine_memory_peak(&dataset_profile, &workload);

    // A separate small fixture funds this witness's own metadata facts and Criterion's own timed
    // reporting group below — deliberately NOT the audited run's internal fixture, which is private to
    // the runner.
    let fixture = Fixture::with_config(config_with_concurrency(CONFIGURED_READ_CONCURRENCY));
    let fingerprint = build_dataset(fixture.database(), &dataset_profile);

    let metadata = ReproducibilityMetadata {
        seed: dataset_profile.seed,
        dataset_node_count: fingerprint.node_count as usize,
        dataset_edge_count: fingerprint.edge_count as usize,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "hot".to_owned(),
        indexes: vec!["BenchNode.key".to_owned()],
        // Fingerprints the configuration the audited run ACTUALLY used
        // (`config_with_concurrency(CONFIGURED_READ_CONCURRENCY)`), never `ServerConfig::default()` —
        // `max_read_concurrency` participates in the fingerprint, so defaulting it would publish
        // provenance contradicting the run this witness actually observed (21c-S23's round-1 finding).
        service_config_fingerprint: config_with_concurrency(CONFIGURED_READ_CONCURRENCY)
            .fingerprint(),
        runtime_flavor: format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        batch_size: 1,
        // Genuine facts about the observation this witness publishes, not placeholders.
        sample_count: peak.sample_count,
        concurrency: peak.offered_concurrency,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata
        .validate()
        .expect("the real HF-5 metadata record is complete by construction");

    // Criterion's OWN official timed measurement — purely for Criterion's statistical/HTML reporting,
    // entirely decoupled from the evidence observed above, matching every committed witness.
    let mut group = c.benchmark_group("hf5_engine_memory_ceiling");
    group.bench_function("concurrent_read_reservation", |b| {
        b.iter(|| {
            black_box(run_concurrency_point(
                &fixture,
                &workload,
                CONFIGURED_READ_CONCURRENCY,
            ))
        })
    });
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    // Through the SHARED producer, never an inline record built here: the integration test drives this
    // exact function, so a wrong subject or evidence kind is caught by a test rather than being
    // invisible to one (round-1 review finding).
    harness::hf5::persist_hf5_witness(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        &peak,
    )
    .expect("persisting the HF-5 witness succeeds");
}

/// A caller-chosen ceiling for [`custom_capacity_fixture_smoke`]'s own demonstration `MemoryConfig`
/// 256 MiB funds the default eight readers beside a 32 MiB write lane
/// (`store_cache (64 MiB) + fixed_floors (1 MiB) + write lane (32 MiB) + 8 * 16 MiB = 225 MiB <= 256 MiB`,
/// `crates/grax-server/src/config.rs`'s `ServerConfig::validate`) while staying well under
/// `MemoryConfig::DEFAULT_TOTAL_CEILING` (1 GiB) — structurally distinct from the ceiling
/// `tests/phase5_protocol.rs`'s own connected test uses, so the two do not accidentally exercise the
/// exact same numbers twice.
const CUSTOM_CAPACITY_SMOKE_TOTAL_CEILING: usize = 256 << 20;

/// Gives `Fixture::with_custom_capacity` (21c-S29) a real, non-test construction site in THIS bench
/// target's own separate compilation ("B") — `cargo clippy --benches` otherwise reports it (and its
/// `BenchNoopEffectsSink` helper) as dead code, since `tests/phase5_protocol.rs`'s own connected test
/// exercises it only in the SEPARATE "T" compilation (see `crates/grax-server/tests/phase5_protocol.rs`'s
/// own module doc for why "B"/"T" are two independent crates over the identical module tree). Builds a
/// genuinely smaller-than-default `MemoryConfig` via `MemoryConfig::with_ceiling` — which computes
/// `store_cache` as a quarter of the supplied ceiling but does NOT itself validate the result;
/// `MemoryConfig::validate`'s own floor check runs later, inside `create_with_config` — asserts BOTH
/// `memory_capacity().store_cache` and `.total_ceiling` reach the started fixture unchanged — OUTSIDE any
/// timed closure, matching this sub-slice's own established "untimed audit exercise" convention (21c-S18)
/// — then registers one trivial, non-measuring `bench_function` purely so this is a well-formed Criterion
/// group member. A later story (21c-S31, HF-6) is this construction site's real, measured consumer; this
/// exercise makes no HF-6 correctness/liveness claim itself.
fn custom_capacity_fixture_smoke(c: &mut Criterion) {
    let memory = grax_storage::MemoryConfig::with_ceiling(CUSTOM_CAPACITY_SMOKE_TOTAL_CEILING);
    // A 32 MiB lane: 64 + 1 + 32 + 8 * 16 = 225 MiB funds the 256 MiB ceiling.
    let fixture = Fixture::with_custom_capacity(
        grax_server::ServerConfig::default(),
        memory,
        Fixture::lane_limits(32),
    );

    let capacity = fixture.database().memory_capacity();
    assert_eq!(capacity.store_cache, memory.store_cache);
    assert_eq!(capacity.total_ceiling, memory.total_ceiling);

    let mut group = c.benchmark_group("custom_capacity_fixture_smoke");
    group.bench_function("noop", |b| b.iter(|| black_box(())));
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");
}

/// Gives `build_larger_than_cache_dataset`/`LargerThanCacheDatasetProfile` (21c-S30) a real, non-test
/// construction site in THIS bench target's own separate compilation ("B") — the same
/// "dual-compilation dead-code trap" `custom_capacity_fixture_smoke` (21c-S29) already addresses.
/// Builds a SMALL dataset profile (small enough to run quickly on every developer/gate invocation —
/// this is a smoke exercise, not the real HF-6 measurement), asserts the returned `logical_bytes`
/// matches the arithmetic `node_count * payload_bytes_per_node` directly — OUTSIDE any timed closure,
/// matching this sub-slice's own established "untimed audit exercise" convention — then registers one
/// trivial, non-measuring `bench_function` purely so this is a well-formed Criterion group member. This
/// exercise does NOT itself prove "exceeds cache" — it builds against a plain `Fixture::new()` (the
/// storage layer's own DEFAULT capacity), not a `Fixture::with_custom_capacity`, so there is no fixture
/// ceiling here to compare against. This story's own connected test (`tests/phase5_protocol.rs`'s
/// `larger_than_cache_dataset_exceeds_the_fixtures_configured_store_cache`) IS what proves "exceeds
/// cache" for THIS story's own acceptance criterion; a LATER story (21c-S31) is the real HF-6
/// correctness/liveness READ SWEEP over such a dataset, a distinct claim this exercise does not make
/// either.
fn larger_than_cache_dataset_smoke(c: &mut Criterion) {
    let profile = LargerThanCacheDatasetProfile {
        node_count: 8,
        payload_bytes_per_node: 4096,
        seed: 0x1ACE_CACE,
    };
    let fixture = Fixture::new();
    let fingerprint = build_larger_than_cache_dataset(fixture.database(), &profile);
    assert_eq!(
        fingerprint.logical_bytes,
        u64::from(profile.node_count) * profile.payload_bytes_per_node as u64
    );
    assert_eq!(fingerprint.node_count, u64::from(profile.node_count));

    let mut group = c.benchmark_group("larger_than_cache_dataset_smoke");
    group.bench_function("noop", |b| b.iter(|| black_box(())));
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");
}

/// A caller-chosen ceiling for the HF-6 witness's own fixture. 224 MiB funds four
/// readers beside an 80 MiB write lane (`store_cache (56 MiB) + fixed_floors
/// (1 MiB) + write lane (80 MiB) + 4 * 16 MiB = 201 MiB <= 224 MiB`, `crates/grax-server/src/config.rs`'s
/// `ServerConfig::validate`) — structurally distinct from every other ceiling this sub-slice already
/// uses (21c-S29's own 256/384 MiB, 21c-S30's own 200 MiB), so no two exercises across this sub-slice
/// ever share the exact same numbers.
const HF6_TOTAL_CEILING: usize = 224 << 20;

/// The HF-6 witness's own dataset profile (21c-S31): `node_count * payload_bytes_per_node` =
/// `700 * 100_000` = `70_000_000` bytes, ~19.2% over the fixture's own 56 MiB (58,720,256-byte)
/// `store_cache` — a comfortable, non-brittle margin, and smaller in absolute byte count than 21c-S30's
/// own 62.5 MiB profile so this witness's own sweep (which does real per-node read work, unlike
/// 21c-S30's own construction-only test) stays reasonably fast.
fn hf6_dataset_profile() -> LargerThanCacheDatasetProfile {
    LargerThanCacheDatasetProfile {
        node_count: 700,
        payload_bytes_per_node: 100_000,
        seed: 0x6F0D_6F0D_1234_5678,
    }
}

/// The canonical HF-6 measurement (21c-S31): `spec/perf-contract.md` §1's "larger-than-cache
/// correctness & liveness". Builds a custom-capacity fixture and a genuinely larger-than-cache dataset
/// (an untimed, one-off setup, matching every other HF witness's own established convention), then
/// calls `run_hf6_sweep` ONCE, directly, OUTSIDE any Criterion closure — the REAL evidence-producing
/// call, matching HF-1/HF-2/HF-4's own established "a dedicated, Criterion-independent call is the
/// evidence producer, never `Bencher::iter_custom`" convention. The registered `bench_function` ALSO
/// independently re-invokes `run_hf6_sweep` inside its own timed closure — a SEPARATE, discarded
/// exercise (matching HF-3/HF-4's own precedent of re-running their own real operation inside
/// Criterion's own timed closure too, entirely independent of their own dedicated evidence call).
/// Persists the resulting `Hf6WorkloadOutcome` UNCONDITIONALLY — never asserting `Completed` or a
/// checksum match here (round-1 review finding: doing so would panic on exactly the adverse outcome
/// this witness exists to capture, silently never persisting it). Any success expectation lives ONLY
/// in the connected test (`tests/phase5_protocol.rs`).
fn hf6_larger_than_cache(c: &mut Criterion) {
    // THE run artifact for this whole invocation, shared by every producer (21c-S32) — never a
    // per-producer construction, which for a non-dedicated-host run would mint a separate
    // timestamp-unique directory and scatter this run's evidence across eight bundles.
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    // Both caller-supplied provenance facts come from the ONE shared fail-closed gate (21c-S35),
    // resolved BEFORE any measurement so a `p5` run that cannot substantiate its provenance aborts
    // without burning one. Replaces this witness's own former per-witness `storage_medium` guard, and
    // additionally guards `commit_id`, which no per-witness guard ever covered.
    let provenance = harness::provenance::resolve_current(run_artifact);

    let memory = grax_storage::MemoryConfig::with_ceiling(HF6_TOTAL_CEILING);
    // Four readers and an 80 MiB lane: 56 + 1 + 80 + 4 * 16 = 201 MiB funds the 224 MiB ceiling and
    // the 66.8 MiB dataset fits the lane.
    let config = grax_server::ServerConfig {
        max_read_concurrency: 4,
        ..grax_server::ServerConfig::default()
    };
    let fixture = Fixture::with_custom_capacity(config, memory, Fixture::lane_limits(80));
    let profile = hf6_dataset_profile();
    let dataset = build_larger_than_cache_dataset(fixture.database(), &profile);
    assert!(
        dataset.logical_bytes > fixture.database().memory_capacity().store_cache as u64,
        "the HF-6 dataset's logical_bytes ({}) must exceed the fixture's own authoritative \
         store_cache ({})",
        dataset.logical_bytes,
        fixture.database().memory_capacity().store_cache
    );
    // Untimed: purely so this witness's own ReproducibilityMetadata can report a genuinely non-zero
    // dataset_edge_count (see `harness::hf6`'s own module doc for why HF-6's own dataset is
    // deliberately edge-free otherwise).
    seed_hf6_bootstrap_edge(fixture.database());

    let configured_cache_bytes = fixture.database().memory_capacity().store_cache as u64;
    // Deliberately NO assertion here on `outcome.termination`/checksum equality — this producer's own
    // job is to record whatever ACTUALLY happened, even a genuine `TimedOut` or checksum mismatch
    // (round-1 review finding: asserting success here would panic on exactly the adverse outcome this
    // witness exists to capture, silently never persisting it — defeating HF-6's own "no correctness
    // loss, no unbounded memory" purpose). Any success expectation belongs ONLY in the connected test
    // (`tests/phase5_protocol.rs`), never in this evidence-producing path.
    let outcome = run_hf6_sweep(fixture.database(), &dataset, configured_cache_bytes);

    let metadata = ReproducibilityMetadata {
        seed: profile.seed,
        dataset_node_count: profile.node_count as usize,
        // Genuine: exactly one bootstrap edge, seeded above (see `harness::hf6`'s own module doc).
        dataset_edge_count: 1,
        store_cache_bytes: fixture.database().memory_capacity().store_cache,
        cache_state: "larger-than-cache".to_owned(),
        // Genuinely accurate: this witness builds no property index at all.
        indexes: vec!["none".to_owned()],
        service_config_fingerprint: fixture.service().config_fingerprint(),
        runtime_flavor: format!("{:?}", fixture.runtime().handle().runtime_flavor()),
        // The whole dataset is read in one sweep — one "batch" of node_count reads.
        batch_size: profile.node_count as usize,
        sample_count: 1,
        concurrency: 1,
        commit_id: provenance.commit_id.clone(),
        platform: current_platform(),
        storage_medium: provenance.storage_medium.clone(),
        dedicated_host_acknowledged: provenance.dedicated_host_acknowledged,
    };
    metadata
        .validate()
        .expect("the real HF-6 metadata record is complete by construction");

    let mut group = c.benchmark_group("hf6_larger_than_cache");
    group.bench_function("sweep", |b| {
        b.iter(|| run_hf6_sweep(fixture.database(), &dataset, configured_cache_bytes))
    });
    group.finish();

    fixture
        .teardown()
        .expect("the fixture's baseline is restored and its resources release cleanly");

    let evidence = harness::evidence::LargerThanCacheEvidence {
        dataset_bytes: outcome.dataset_bytes,
        configured_cache_bytes: outcome.configured_cache_bytes,
        expected_checksum: outcome.expected_checksum,
        observed_checksum: outcome.observed_checksum,
        termination: outcome.termination,
        peak_memory_bytes: outcome.peak_memory_bytes,
    };
    harness::witnesses::persist_hard_floor_witness(
        run_artifact.base_dir(),
        run_artifact.baseline(),
        &metadata,
        harness::evidence::EvidenceSubject::Hf6LargerThanCache,
        harness::evidence::EvidenceKind::LargerThanCache(evidence),
    )
    .expect("persisting the HF-6 witness succeeds");
}

/// The untimed evidence-producer orchestration for this sub-slice (21c-S32) — the closing obligation:
/// prove that ONE complete invocation yields a single evidence bundle covering every canonical and
/// hard-floor subject.
///
/// **Registers no Criterion measurement.** It takes `&mut Criterion` only to satisfy the
/// `criterion_group!` member signature and never calls `benchmark_group`, so it adds no third timed
/// group alongside `protocol_overhead` and `read_executor_scaling`.
///
/// **Evaluates no threshold, budget, or pass/fail disposition.** Every disposition belongs to 21e; this
/// asserts presence and validity only, never a performance verdict.
///
/// Registered LAST in `criterion_group!`, whose generated runner invokes its members in order, so every
/// producer has already published by the time this reads the bundle. It asserts rather than returning a
/// result because a benchmark binary has no other way to fail, and an incomplete evidence run must fail
/// loudly rather than publish silently.
fn developer_scale_evidence_orchestration(_c: &mut Criterion) {
    let run_artifact = harness::run_artifact::RunArtifact::for_current_run();
    let bundle = harness::sink::read_bundle(run_artifact.base_dir(), run_artifact.baseline())
        .expect("this run's own evidence bundle is readable");

    harness::witnesses::assert_evidence_run_is_complete(&bundle);

    // The run's OWN cleanup, performed here rather than by any producer (21c-S32): with one shared
    // location, a producer removing it would destroy its peers' evidence. Structurally confined to a
    // non-dedicated-host run, so the durable `p5` location is never a `remove_dir_all` target.
    if !run_artifact.is_p5_dedicated_host() {
        let _ = std::fs::remove_dir_all(run_artifact.base_dir());
    }
}

criterion_group!(
    benches,
    protocol_overhead,
    read_executor_scaling,
    hf1_indexed_point_lookup,
    hf2_one_hop_expansion,
    hf3_batched_ingest_throughput,
    hf4_immediate_commit_latency,
    hf5_engine_memory_ceiling,
    custom_capacity_fixture_smoke,
    larger_than_cache_dataset_smoke,
    hf6_larger_than_cache,
    // LAST: reads and validates what every producer above published (21c-S32).
    developer_scale_evidence_orchestration
);
criterion_main!(benches);
