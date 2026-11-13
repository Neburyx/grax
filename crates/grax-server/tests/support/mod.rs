//! Shared integration-test support for the Phase 5 observability events (Slice 16a).
//!
//! This is a `tests/`-level shared submodule (`mod support;` from a top-level test file such as
//! `tests/phase5_gate.rs`) — NOT its own test binary. It provides a process-global capturing
//! `tracing` subscriber, installed exactly once via [`std::sync::OnceLock`] +
//! `tracing::subscriber::set_global_default`, that records every event at one of the three
//! observability targets — `grax_query::querylog`, `grax_server::access`, and
//! `grax_server::write_outcome` — into a shared `Mutex<Vec<CapturedEvent>>`.
//!
//! **Why a GLOBAL subscriber.** A read's/write's query-log event fires on a background thread (the
//! `spawn_blocking` read task or the dedicated writer thread), so a thread-local `with_default` on
//! the test thread would miss it — exactly the reason `src/querylog_capture.rs` uses a global too.
//! `tracing` permits one global default per process; every integration test that needs correlation
//! capture funnels through this one subscriber and isolates its own traffic by a unique MARKER.
//!
//! Integration tests run in parallel within one binary, so the shared buffer accumulates events from
//! ALL concurrently-running tests. A caller therefore filters by a unique marker (e.g. a query-log
//! event whose `normalized_statement` contains a per-test label) and joins other events to it by the
//! raw `request_id` field.
//!
//! Slice 16c adds the test-only [`client`] module used to classify post-dispatch transport loss as a
//! client-side `OutcomeUnknown`; the server capture remains the source of its definitive outcome.

// A shared test-support module grows across sub-slices (16c adds a client + more helper usage), so
// not every helper is exercised by the first consumer. Allow dead code here rather than sprinkling
// per-item `#[allow]`s that would churn as later slices wire the rest in.
#![allow(dead_code)]

pub mod client;
pub mod grpc;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

/// The `grax-query` per-statement query-log target.
pub const TARGET_QUERYLOG: &str = "grax_query::querylog";
/// The `grax-server` per-request access-log target (Phase 5 Slice 16a).
pub const TARGET_ACCESS: &str = "grax_server::access";
/// The `grax-server` per-write definitive-outcome target (emitted from Slice 16c; captured here from
/// 16a so the capture is ready for it).
pub const TARGET_WRITE_OUTCOME: &str = "grax_server::write_outcome";

/// The three observability targets this subscriber keeps.
const CAPTURED_TARGETS: [&str; 3] = [TARGET_QUERYLOG, TARGET_ACCESS, TARGET_WRITE_OUTCOME];

/// One captured event: its originating `target` plus every string/debug field rendered to a string.
#[derive(Clone, Debug)]
pub struct CapturedEvent {
    pub target: String,
    pub fields: BTreeMap<String, String>,
}

impl CapturedEvent {
    /// The raw value of `field`, if present.
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }

    /// Whether `field` is present and its rendered value contains `needle` — the standard
    /// unique-marker filter (e.g. a query-log event whose `normalized_statement` carries a per-test
    /// label).
    pub fn field_contains(&self, name: &str, needle: &str) -> bool {
        self.field(name).is_some_and(|v| v.contains(needle))
    }
}

struct RecordVisitor<'a>(&'a mut BTreeMap<String, String>);

impl Visit for RecordVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

#[derive(Clone, Default)]
struct CapturingSubscriber {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl Subscriber for CapturingSubscriber {
    fn enabled(&self, _m: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _s: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _s: &Id, _v: &Record<'_>) {}
    fn record_follows_from(&self, _s: &Id, _f: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let target = event.metadata().target();
        if CAPTURED_TARGETS.contains(&target) {
            let mut fields = BTreeMap::new();
            event.record(&mut RecordVisitor(&mut fields));
            self.events.lock().unwrap().push(CapturedEvent {
                target: target.to_string(),
                fields,
            });
        }
    }
    fn enter(&self, _s: &Id) {}
    fn exit(&self, _s: &Id) {}
}

/// Install (once) the process-global capturing subscriber and return its shared event buffer. Safe
/// to call from every test; the OnceLock guarantees exactly one `set_global_default`, and a losing
/// race (or an already-installed default) is ignored, mirroring `src/querylog_capture.rs`.
pub fn install_capture() -> Arc<Mutex<Vec<CapturedEvent>>> {
    static EVENTS: OnceLock<Arc<Mutex<Vec<CapturedEvent>>>> = OnceLock::new();
    EVENTS
        .get_or_init(|| {
            let sub = CapturingSubscriber::default();
            let events = sub.events.clone();
            let _ = tracing::subscriber::set_global_default(sub);
            events
        })
        .clone()
}

/// A cloned point-in-time snapshot of every captured event so far. Callers filter it by target +
/// marker; the returned `Vec` is detached, so it can be inspected without holding the buffer lock.
pub fn snapshot() -> Vec<CapturedEvent> {
    install_capture().lock().unwrap().clone()
}

/// Poll the shared capture until `ready` accepts the current snapshot (returning that snapshot) or
/// `timeout` elapses (returning the last snapshot taken, so a caller's own `.expect` fires with its
/// diagnostic message). Some observability events are emitted asynchronously and are NOT guaranteed
/// present the instant a client call returns: notably `grax_server::write_outcome`, which the writer
/// thread emits in its tail AFTER the response terminal has already been sent to the awaiting handler
/// (writer.rs tail order: send terminal → outcome event). A test asserting on such an event must wait
/// for it rather than [`snapshot`] once. The poll runs on the test thread while the writer makes
/// progress on its own dedicated OS thread, so a short blocking sleep here is correct.
pub fn wait_for(ready: impl Fn(&[CapturedEvent]) -> bool, timeout: Duration) -> Vec<CapturedEvent> {
    let deadline = Instant::now() + timeout;
    loop {
        let snap = snapshot();
        if ready(&snap) || Instant::now() >= deadline {
            return snap;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Every captured event at `target`, in capture order (a filtered [`snapshot`]).
pub fn events_for_target(target: &str) -> Vec<CapturedEvent> {
    snapshot()
        .into_iter()
        .filter(|e| e.target == target)
        .collect()
}

/// Assert no captured field's rendered value contains `secret` — the ADR-038 sentinel scan every
/// leak-path test runs over a captured event's fields.
pub fn assert_no_sentinel(fields: &BTreeMap<String, String>, secret: &str) {
    for (k, v) in fields {
        assert!(
            !v.contains(secret),
            "captured field {k}={v:?} leaked the sentinel {secret:?}"
        );
    }
}
