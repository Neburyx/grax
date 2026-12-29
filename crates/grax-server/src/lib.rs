//! `grax-server` — the P0B-decided concurrency model: one `WriteGate` writer lane plus a
//! **semaphore-bounded `spawn_blocking` read executor** (`max_read_concurrency`), each active query
//! owning its snapshot and shipping owned row batches over a per-query bounded channel; slow-client
//! timeout reclaims the slot. HTTP (axum) / gRPC (tonic) surfaces land in P5.
#![forbid(unsafe_code)]

mod admin;
mod admission;
#[cfg(test)]
mod answer_memory_tests;
mod backup;
mod bootstrap;
mod capabilities;
mod config;
mod connection_clock;
mod connections;
mod failing_work;
mod grpc;
mod host;
mod host_log;
mod hosted;
mod http;
mod lifecycle;
mod listener;
mod listener_control;
#[cfg(unix)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "no setting names a log file yet")
)]
mod log_file;
mod metrics;
mod operator;
mod operator_routes;
mod operator_wire;
mod panic_hook;
mod param_bytes;
mod query_registry;
mod read_executor;
pub mod readiness;
mod request_body;
mod request_checks;
#[cfg(test)]
mod request_memory_tests;
mod resolver;
mod runtime_bridge;
mod service;
mod stall_guard;
mod stop_join;
mod write_limit;
mod writer;

/// Deterministic hook-driven acceptance proofs for the Slice 11b writer lane (serialization, bounded
/// FIFO submission, the commit-point timeout/durability boundary, the dedicated-thread starvation
/// probe, and per-job panic isolation). A crate-root module (compiled only under `cfg(test)`) so its
/// nextest paths are `phase5_gate::…` (selected by `test(/phase5_/)`) and it can reach the writer's
/// `#[cfg(test)]` latch/fault hooks — which an external integration test cannot. The public, hook-free
/// surface is exercised separately in `tests/phase5_gate.rs`.
#[cfg(test)]
mod phase5_gate;
/// Test-only shared `grax_query::querylog` capture (one process-global subscriber) used by the read-
/// and write-executor panic-redaction tests. Crate-root so both `read_executor::tests` and
/// `phase5_gate` share the single allowed global default.
#[cfg(test)]
mod querylog_capture;
/// Phase 5 server-layer stress tests (22h-s11): the analogue of `grax-storage`/`grax-traverse`/
/// `grax-query`'s own `stress_*.rs` suites, but for the shared `ExecutionService`/writer-lane/read-
/// executor/transport surface. Crate-root, `#[cfg(test)]`, for the same reason `phase5_gate` is.
#[cfg(test)]
mod stress_server;

pub use bootstrap::{
    bootstrap_sensitivity, compare_restart_required, parse_bootstrap_file_layer,
    resolve_and_validate_bootstrap, resolve_bootstrap_layers, validate_bootstrap_listener,
    validate_database_path, BootstrapConfigDigest, BootstrapConfigError, BootstrapConfigErrorKind,
    BootstrapConfigKey, BootstrapConfigSource, BootstrapDatabaseLayer, BootstrapExtendedKey,
    BootstrapFileLayer, BootstrapListenerError, BootstrapLogDestination, BootstrapLogFormat,
    BootstrapLogging, BootstrapLoggingError, BootstrapLoggingLayer, BootstrapOverride,
    BootstrapOverrideError, BootstrapOverrideErrorKind, BootstrapOverrideSource,
    BootstrapQueryLayer, BootstrapResolutionContext, BootstrapSchemaVersion, BootstrapSensitivity,
    BootstrapServerLayer, BootstrapShutdownLayer, BootstrapShutdownLimits, BootstrapStorageLayer,
    BootstrapValidationError, BootstrapValueSource, DatabasePathContext, DatabasePathError,
    EffectiveBootstrapConfig, EffectiveBootstrapEntry, EffectiveBootstrapSummary,
    ExtendedBootstrapEntry, ResolvedBootstrapCandidate, RestartRequiredDiff,
    ValidatedBootstrapPlan, ValidatedDatabasePath, SCHEMA_V1_VALUE_KEYS,
};
pub use config::ServerConfig;

/// Every metric name `GET /metrics` can give, for a test that checks names.
#[doc(hidden)]
pub fn scrape_metric_names() -> Vec<&'static str> {
    metrics::names()
}

/// What `params` is charged to the memory ceiling, for the test that holds it against what an
/// allocator counts.
#[doc(hidden)]
pub fn param_bytes_estimate(params: &std::collections::HashMap<String, grax_core::Value>) -> usize {
    param_bytes::param_bytes(params)
}

/// Every name of the configuration, the environment and the command line, for the check of the
/// public surface.
#[doc(hidden)]
pub fn configuration_surface_names() -> Vec<String> {
    let mut names = bootstrap::configuration_names();
    names.extend(host::surface_names().into_iter().map(str::to_owned));
    names
}
// The options of a hosted service; `CloseLimits` is storage's own, named here for hosts.
pub use grax_query::QueryThreads;
pub use grax_storage::{CloseLimits, CloseStep};
pub use host::{run_host, ExitClass, HostInput, HostRun, HostStop};
pub use host_log::{
    HostLog, HostLogMonitor, HostLogWriter, LogAttachError, LogCloser, LogOutcome, LogOutcomes,
};
pub use hosted::{
    CloseDetail, HostedOptions, LateClose, LateCloseStatus, ReleaseStatus, RetainedDatabase,
    ShutdownDeadlines,
};
// The minimal public shutdown facade: the step names, their
// outcomes and causes, the closed terminal status, an immutable post-hoc report, and one
// listener-free async trigger. Deliberately narrower than the internal `lifecycle`/
// `runtime_bridge` modules: no coordinator,
// internal result/failure/barrier-outcome type, listener spawn/join wrapper, or the listener-owning
// `shutdown_and_join` bridge is exported here — only this crate-root vocabulary and entry point.
pub use backup::BackupError;
pub use lifecycle::{FailureCause, ShutdownReport, ShutdownStatus, ShutdownStep, StepOutcome};
pub use operator::{CompactionError, OperationAtShutdown, OperationKind, OperationOutcome};
pub use operator_wire::{backup_document, compaction_document};
pub use runtime_bridge::{shutdown, shutdown_hosted, HostedShutdown, HostedShutdownError};
// The thin axum HTTP adapter (Phase 5 Slices 13b/14/18/19.3). `router` builds the complete in-process
// HTTP route surface — `POST /query`, `POST /query/cancel`, `GET /health`, `GET /ready`,
// `GET /metrics`, the Slice 18 admin routes (`POST`/`DELETE`/`GET /indexes`, `GET /index-jobs/{id}`, `GET /schema`)
// and `POST /admin/compaction` and `/admin/backup`, which this router refuses; handlers, uniform
// error enum, and app state stay crate-private. Slice 14a adds the exhaustive `http_status_for`
// mapping, re-exported so the external `tests/phase5_gate.rs` integration-test crate can exercise it
// directly. Slice 19.3 adds `HttpAdapter` — the production builder (with a read-only
// `execution_service()` identity accessor) that `router`/`router_with_request_limit` wrap.
pub use http::{http_status_for, router, HttpAdapter};
// The gRPC surface (Phase 5 Slices 19.1/19.2/19.3). `grpc_code_for` is the independent exhaustive
// `ErrorCode` → `tonic::Code` mapping and `status_for` builds the sanitized `tonic::Status` (both
// re-exported, like `http_status_for`, so the external `tests/phase5_gate.rs` crate can exercise
// them directly); `GRPC_FILE_DESCRIPTOR_SET` exposes the compiled `.grax.v1` descriptor for the
// exact-surface proof. `GrpcAdapter` (Slice 19.2) implements the generated `Grax` trait
// (`GraxServer<GrpcAdapter>`) over a shared `Arc<ExecutionService>` (with a read-only
// `execution_service()` identity accessor, Slice 19.3), with server-streaming `Run` (`RunStream`) and
// limits from `GrpcConfig`. Slice 19.3 adds `GrpcService` (the correlation + request-size-preflight
// Tower wrapper `GrpcAdapter::into_service()` builds) and the loopback-default `serve_grpc`/
// `bind_grpc_listener`/`GrpcListenerError` listener, mirroring the HTTP listener.
pub use grpc::{
    bind_grpc_listener, grpc_code_for, serve_grpc, status_for, Grax, GraxServer, GrpcAdapter,
    GrpcConfig, GrpcListenerError, GrpcService, RunStream,
    FILE_DESCRIPTOR_SET as GRPC_FILE_DESCRIPTOR_SET,
};
// The real loopback-default HTTP listener (Phase 5 Slice 14f). Re-exported from the crate root — like
// `router`/`ExecutionService` — so the external `tests/phase5_gate.rs` integration-test crate can bind
// a real socket and drive `serve_http` directly.
pub use listener::{
    bind_listener, serve_http, HttpConfig, Listener, ListenerError, ListenerOutcome,
};
// Only the consumer-facing handle + its typed error are public. `ServerReadExecutor` +
// `ServerReadMessage` stay crate-private so reads enter ONLY through `ExecutionService::execute_read`
// (never bypassing the service lifecycle or the Slice 10b admission gate).
#[cfg(feature = "occupier-hold")]
pub use read_executor::OccupierHoldGuard;
pub use read_executor::{ServerReadError, ServerReadHandle};
pub use resolver::NameTableError;
pub use service::{ExecutionService, QueryMode, QueryOutcome, ServerQueryError, ServiceState};
// The writer lane's typed terminal error is public (its handle stays crate-private — writes enter ONLY
// through `ExecutionService::execute_write`). A successful write carries the core-owned
// `StatementOutcome::Write`, re-exported here so the write outcome is nameable at the server surface
// without reaching for `grax_core` directly (Slice 11b).
pub use grax_core::{ErrorCode, StatementOutcome};
pub use writer::{AwaitedWrite, ServerWriteError, WriteStatus, WritesAtShutdown};

/// The memory charged for each place in a read's queue of batches, for tests that fill the ceiling.
#[doc(hidden)]
pub const fn read_queue_slot_bytes() -> usize {
    std::mem::size_of::<read_executor::ServerReadMessage>()
}
