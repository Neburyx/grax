//! The benchmark-owned current-thread Tokio runtime factory (Phase 5 Slice 21c's own locked
//! boundary, `plan/5/phase-5-slice-21-sub-slices.md`).
//!
//! Every async harness component in this sub-slice constructs its runtime through
//! [`current_thread_runtime`] rather than independently choosing a flavor — this is the one place the
//! current-thread-only discipline is enforced. Production `grax-server` code and the embedded `grax`
//! facade create no runtime of their own; this harness's runtime exists solely to drive the harness's
//! own `.await` points (e.g. calling into `ExecutionService`), never to host a second copy of the
//! server's own execution surface.

use tokio::runtime::Runtime;

/// Build one benchmark-owned current-thread Tokio runtime.
///
/// `enable_all()` (not merely the bare minimum `spawn_blocking` itself needs, which is only Tokio's
/// `rt` feature — confirmed by this crate's own `runtime_bridge.rs` doc comment) is used here in
/// anticipation of later 21c legs (e.g. the read-scaling runner, HF-4's commit-latency sampling) that
/// will need the time driver for timeouts/deadlines and the I/O driver for listener-adjacent work;
/// enabling both up front on one shared factory avoids every later leg re-deciding this. Never
/// `Builder::new_multi_thread()` — `tokio/rt-multi-thread` is forbidden everywhere in this workspace.
pub(crate) fn current_thread_runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build a benchmark-owned current-thread Tokio runtime")
}
