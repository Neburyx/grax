//! The query-log event (ADR-038). Emits one `tracing` event
//! per executed statement: a [`crate::redact::normalize`]d statement, parameter *names* only, a
//! [`crate::redact::plan_hash`], duration, and row count/error kind — never raw statement text or
//! raw parameter values unless [`QueryLogOpts`] explicitly opts in (ADR-038's "separate, explicit
//! debug-only opt-ins").
//!
//! **Why this lives in `grax-query`, not `grax`'s existing [`grax::log`] sink.** `grax` depends on
//! `grax-query` (never the reverse: `grax-query` does not depend on `grax`), and there is no
//! `Session`/`run` facade yet (P5) sitting between them that could intercept every statement
//! generically — every `execute*` entrypoint is still called directly by whoever holds a
//! `Database`/`WriteTxn`. So the emission point has to be *inside* `grax-query` itself, via the
//! `tracing` crate's global dispatcher (a real subscriber, e.g. `grax`'s `LogSink`-backed one, is
//! wired up independently and completely decoupled from this module — it just needs to be listening
//! on the `"grax_query::querylog"` target).
//!
//! **Deferred:** a fuller log schema would also carry `request_id` and resource-usage fields —
//! both need a `Session`/request concept this codebase does not have yet (P5). This slice logs
//! everything that *is* available at
//! the statement boundary today (normalized statement, param names, plan hash, duration, row count/
//! error kind); `request_id`/resource-usage are a P5-time addition to this same event, not a gap in
//! this slice's own scope.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use grax_core::Value;

use crate::execute::ExecError;
use crate::explain::render_plan;
use crate::physical::PhysicalParsedStatement;
use crate::redact::{normalize, plan_hash};

/// The threshold in nanoseconds; [`NEVER_SLOW`] while none is set.
static SLOW_QUERY_NANOS: AtomicU64 = AtomicU64::new(NEVER_SLOW);
const NEVER_SLOW: u64 = u64::MAX;

/// Mark every statement of this process that takes at least `threshold`; `None`, the default, marks
/// none. A marked statement is logged at `WARN` under the target `grax_query::querylog::slow`,
/// with the fields it would otherwise have.
///
/// The time is the event's own `duration_us`, which holds no wait in a queue. It holds a commit for
/// a write that commits itself or that a server commits with others, for a profiled write that
/// commits and for an index statement. It holds none for a statement in a caller's transaction,
/// whose commit comes later.
///
/// A marked event carries raw statement text or raw parameter values only where those opt-ins are
/// on, as any query event does. A statement that panicked is never marked.
pub fn set_slow_query_threshold(threshold: Option<Duration>) {
    let nanos = threshold.map_or(NEVER_SLOW, |threshold| {
        u64::try_from(threshold.as_nanos()).map_or(NEVER_SLOW - 1, |n| n.min(NEVER_SLOW - 1))
    });
    SLOW_QUERY_NANOS.store(nanos, Ordering::Relaxed);
}

fn is_slow(duration: Duration, threshold_nanos: u64) -> bool {
    threshold_nanos != NEVER_SLOW && duration.as_nanos() >= u128::from(threshold_nanos)
}

/// One query-log event, under the slow target at `WARN` when `$slow`. A target and a level are
/// fixed per call site, so there are two.
macro_rules! query_event {
    ($slow:expr, $level:ident, $($fields:tt)*) => {
        if $slow {
            tracing::warn!(target: "grax_query::querylog::slow", $($fields)*)
        } else {
            tracing::$level!(target: "grax_query::querylog", $($fields)*)
        }
    };
}

/// ADR-038's explicit, separate debug-only opt-ins. Both default to `false` — the redacted fields
/// (normalized statement, param names, plan hash, duration, row count/error kind) are always
/// logged; raw statement text and raw parameter values are logged **in addition**, never instead,
/// and only when a caller has explicitly turned them on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueryLogOpts {
    pub raw_statement: bool,
    pub raw_params: bool,
}

/// The per-statement query-log context (Phase 5 Slice 16a; ADR-028): the ADR-038 opt-ins **plus** an
/// optional `request_id`/correlation id, so that query lines and access lines can be joined on it.
/// It is deliberately
/// a `Copy` value carrying a borrowed `Option<&str>` (never a span field — the `fmt`/`json`
/// subscriber does not fold span fields into event fields, and the capture subscribers read only
/// event fields), so the id is emitted as a first-class event field on the one query-log emission
/// point. The lifetime matches the already-threaded `src: &str`; the id is owned upstream (a server
/// job / embedded `Session`/`WriteTxn` / `StreamProducer` holds an `Option<Arc<str>>`) and borrowed
/// only at this leaf.
#[derive(Clone, Copy, Debug, Default)]
pub struct QueryLogCtx<'a> {
    pub opts: QueryLogOpts,
    pub request_id: Option<&'a str>,
}

impl<'a> QueryLogCtx<'a> {
    /// The default opt-ins with a supplied correlation id.
    pub fn with_request_id(request_id: Option<&'a str>) -> Self {
        QueryLogCtx {
            opts: QueryLogOpts::default(),
            request_id,
        }
    }
}

/// A stable, static label for an [`ExecError`] variant — logged instead of the error's own `Display`
/// text. `ExecError::InvalidSkipLimit(Value)` embeds the actual out-of-range value in its `Display`
/// (`"SKIP/LIMIT must be a non-negative integer, got {0:?}"`) — a statement like `RETURN 1 SKIP
/// $secret_looking_literal` that fails this check would otherwise leak that literal through the
/// error-log path even at default (non-opt-in) settings, defeating the whole point of redacting the
/// statement text in the first place. Every other `ExecError` variant is a generic message/type name
/// today too, but keying off a fixed label — not `.to_string()` — makes that a structural guarantee
/// instead of an accident that breaks the next time someone adds a variant with typed error data.
fn error_kind(e: &ExecError) -> &'static str {
    match e {
        ExecError::UnknownParameter(_) => "unknown_parameter",
        ExecError::InvalidSkipLimit(_) => "invalid_skip_limit",
        ExecError::Unsupported(_) => "unsupported",
        ExecError::MissingIndex(_) => "missing_index",
        ExecError::HiddenSortName(_) => "hidden_sort_name",
        ExecError::DdlRequiresAutoCommit => "ddl_requires_auto_commit",
        ExecError::Traverse(_) => "traverse",
        ExecError::Storage(_) => "storage",
        ExecError::Index(_) => "index",
    }
}

/// Emit the query-log event for one executed statement. `outcome` is `Ok(row_count)` on success or
/// `Err(&ExecError)` on failure — never the raw result/error itself, so this function cannot
/// accidentally reach into a `ResultSet`'s hydrated rows or an error's `Display` text.
pub(crate) fn log_query(
    src: &str,
    params: &HashMap<String, Value>,
    physical: &PhysicalParsedStatement,
    duration: Duration,
    outcome: Result<u64, &ExecError>,
    ctx: QueryLogCtx<'_>,
) {
    log_split_query(src, params, physical, duration, outcome, ctx, 1);
}

/// [`log_query`] of a statement that folded on `threads` threads.
pub(crate) fn log_split_query(
    src: &str,
    params: &HashMap<String, Value>,
    physical: &PhysicalParsedStatement,
    duration: Duration,
    outcome: Result<u64, &ExecError>,
    ctx: QueryLogCtx<'_>,
    threads: usize,
) {
    let outcome = outcome.map_err(error_kind);
    emit(src, params, physical, duration, outcome, ctx, threads);
}

/// The query event of a statement that ran in a transaction someone else commits, owed until
/// [`PendingQueryLog::log`]. It holds what the run measured and the prepared plan; no text is made
/// for it before that call.
#[derive(Debug)]
pub struct PendingQueryLog {
    physical: PhysicalParsedStatement,
    duration: Duration,
    outcome: Result<u64, &'static str>,
}

impl PendingQueryLog {
    /// A run of `physical` that took `duration`: its row count, or how it failed.
    pub fn new(
        physical: PhysicalParsedStatement,
        duration: Duration,
        outcome: Result<u64, &ExecError>,
    ) -> Self {
        PendingQueryLog {
            physical,
            duration,
            outcome: outcome.map_err(error_kind),
        }
    }

    /// Count `time`, spent after the run, into the statement's duration: a commit it shared.
    pub fn add_time(&mut self, time: Duration) {
        self.duration = self.duration.saturating_add(time);
    }

    /// Make the event, from the statement and the parameters of the run.
    pub fn log(self, src: &str, params: &HashMap<String, Value>, ctx: QueryLogCtx<'_>) {
        let PendingQueryLog {
            physical,
            duration,
            outcome,
        } = self;
        emit(src, params, &physical, duration, outcome, ctx, 1);
    }
}

fn emit(
    src: &str,
    params: &HashMap<String, Value>,
    physical: &PhysicalParsedStatement,
    duration: Duration,
    outcome: Result<u64, &'static str>,
    ctx: QueryLogCtx<'_>,
    threads: usize,
) {
    let normalized = normalize(src);
    let hash = plan_hash(&render_plan(physical));
    let mut param_names: Vec<&str> = params.keys().map(String::as_str).collect();
    param_names.sort_unstable();

    let raw_statement = ctx.opts.raw_statement.then_some(src);
    let raw_params = ctx.opts.raw_params.then(|| params_debug(params));
    // The correlation id (Slice 16a) is recorded as a RAW `&str` (empty ⇔ absent) via `record_str`,
    // never `?Option` — a `Some("id")` Debug rendering would never join with an access-log line's raw
    // `"id"`. It is an event field, joinable with the `grax_server::access`/`write_outcome` lines.
    let request_id = ctx.request_id.unwrap_or("");
    let slow = is_slow(duration, SLOW_QUERY_NANOS.load(Ordering::Relaxed));

    match outcome {
        Ok(row_count) => {
            query_event!(
                slow,
                info,
                request_id,
                normalized_statement = %normalized,
                param_names = ?param_names,
                plan_hash = hash,
                duration_us = duration.as_micros() as u64,
                row_count,
                threads,
                status = "ok",
                raw_statement = ?raw_statement,
                raw_params = ?raw_params,
            );
        }
        Err(kind) => {
            query_event!(
                slow,
                warn,
                request_id,
                normalized_statement = %normalized,
                param_names = ?param_names,
                plan_hash = hash,
                duration_us = duration.as_micros() as u64,
                threads,
                status = "error",
                error_kind = kind,
                raw_statement = ?raw_statement,
                raw_params = ?raw_params,
            );
        }
    }
}

/// Emit the sanitized query-log event for a statement whose **streaming producer thread panicked**
/// (Phase 5 Slice 08c; ADR-038). A peer of `log_query` for the one case `log_query` can never
/// reach: a producer-thread panic unwinds past `execute_chunked_into_sink_logged`'s own `log_query`
/// call, so without this the panicked statement would leave NO query-log trace at all. The
/// swallowing facade ([`crate`]'s embedded `grax` crate) calls this from the `catch_unwind` handler
/// that isolates the producer panic; keeping it here preserves the single querylog emission point
/// inside `grax-query`.
///
/// **Intentional asymmetry with the eager path.** An eager panic propagates straight to the caller
/// on its own thread and — by that same unwinding — likewise emits no event; that is acceptable
/// because the caller directly observes the panic. A streaming producer panic is instead swallowed
/// onto a detached thread (the caller only ever sees a sanitized error), so this event is the ONLY
/// operator-visible record of it. It is therefore emitted here rather than left to the facade.
///
/// Sanitized exactly like every querylog event: `normalized_statement = normalize(src)`, parameter
/// *names* only, `status = "error"`, and `error_kind = "producer_panicked"`. The raw panic payload
/// is **never emitted**: this function neither accepts nor renders it, and the `opts` opt-ins govern
/// only the raw statement text and raw parameter values (exactly as in `log_query`), never any
/// payload. It carries **no `plan_hash`**: a panic can strike before or during planning, so no
/// physical plan is available to hash (the deliberate divergence from `log_query`, which always has
/// one). `panic_location` is an optional sanitized code position supplied by a process owner that
/// suppresses its raw panic hook; the embedded facade passes `None`.
pub fn log_query_panic(
    src: &str,
    params: &HashMap<String, Value>,
    ctx: QueryLogCtx<'_>,
    panic_location: Option<&str>,
) {
    let normalized = normalize(src);
    let mut param_names: Vec<&str> = params.keys().map(String::as_str).collect();
    param_names.sort_unstable();

    let raw_statement = ctx.opts.raw_statement.then_some(src);
    let raw_params = ctx.opts.raw_params.then(|| params_debug(params));
    // Correlation id (Slice 16a): a caught panic still correlates. Raw `&str`, empty ⇔ absent — the
    // panic payload itself is never rendered here (ADR-038), only this id + the sanitized fields.
    let request_id = ctx.request_id.unwrap_or("");
    let panic_location = panic_location.unwrap_or("");

    tracing::warn!(
        target: "grax_query::querylog",
        request_id,
        normalized_statement = %normalized,
        param_names = ?param_names,
        status = "error",
        error_kind = "producer_panicked",
        panic_location,
        raw_statement = ?raw_statement,
        raw_params = ?raw_params,
    );
}

/// A debug rendering of `params`' values — only ever computed when [`QueryLogOpts::raw_params`] is
/// set; the default path never calls this, so a raw value is never even transiently formatted into
/// a string that could be captured by a slower log sink before being dropped.
fn params_debug(params: &HashMap<String, Value>) -> String {
    let mut names: Vec<&String> = params.keys().collect();
    names.sort_unstable();
    let mut out = String::from("{");
    for (i, name) in names.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(name);
        out.push_str(": ");
        out.push_str(&format!("{:?}", params[*name]));
    }
    out.push('}');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_statement_is_slow_from_the_threshold_on_and_never_without_one() {
        let at = Duration::from_millis(5);
        let threshold = 5_000_000;
        assert!(!is_slow(at - Duration::from_nanos(1), threshold));
        assert!(is_slow(at, threshold));
        assert!(is_slow(at + Duration::from_nanos(1), threshold));
        assert!(is_slow(Duration::ZERO, 0));
        assert!(!is_slow(Duration::MAX, NEVER_SLOW));
    }
}
