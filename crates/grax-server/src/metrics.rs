//! `GET /metrics`: the registry of the store's metrics and its text exposition.
//!
//! A scrape takes the service's readiness answer, as `GET /health` does, and renders it with what
//! the registry holds. The scheduler's state, failure count and ceiling flag come from that answer;
//! its segment and wait counters and the failing work are read at the request, as are the counts of
//! the service's operations. A scrape reads nothing from the engine and waits on no read of it, so
//! it answers in every service state. The
//! service's [`Sampler`] fills the registry, apart from recovery, which the host writes once;
//! health and readiness are not stored.

mod catalogue;
#[cfg(test)]
mod completeness_tests;
#[cfg(test)]
mod index_tests;
mod memory;
pub(crate) mod operator;
#[cfg(test)]
mod operator_tests;
mod readiness;
#[cfg(test)]
mod readiness_tests;
mod registry;
mod sampler;
#[cfg(test)]
mod sampler_tests;
mod scheduler;
#[cfg(test)]
mod scheduler_tests;
#[cfg(test)]
mod shutdown_tests;
#[cfg(test)]
mod tests;

use std::time::Instant;

use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::{get, MethodRouter};

use crate::http::{finalize_with_correlation, AppState};
#[cfg(test)]
pub(crate) use sampler::plant_sample_hook;
pub(crate) use sampler::Sampler;
pub(crate) use scheduler::SchedulerReport;

/// The text exposition format version the body is written in.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The metrics a scrape shows that the catalogue does not hold: the registry's own and the
/// scheduler's. The operations' are listed where they are written.
const BESIDE_THE_CATALOGUE: &[&str] = &[
    "store_engine_info",
    "store_sample_age_seconds",
    "store_metric_unavailable",
    "store_metric_partial",
    "store_signal_unimplemented",
    "store_scheduler_state",
    "store_scheduler_consecutive_failures",
    "store_scheduler_backoff_at_ceiling",
    "store_scheduler_segments_started_total",
    "store_scheduler_idle_waits_total",
    "store_scheduler_failing_subjects",
    "store_scheduler_failures_truncated",
    "store_scheduler_tick_ended_by",
];

/// Every metric name a scrape can give.
pub(crate) fn names() -> Vec<&'static str> {
    let catalogued = catalogue::METRICS.iter().map(|metric| metric.name);
    catalogued
        .chain(BESIDE_THE_CATALOGUE.iter().copied())
        .chain(operator::NAMES)
        .collect()
}

/// The `GET /metrics` route.
///
/// The response cap of the other routes does not apply: the catalogue is closed, so the body is
/// bounded by construction.
pub(crate) fn route() -> MethodRouter<AppState> {
    get(|State(state): State<AppState>| async move {
        let request_id = state.service().next_request_id();
        let start = Instant::now();
        let service = state.service();
        let snapshot = service.readiness();
        let mut body = service.sampler().scrape(start, &snapshot);
        let report = service.scheduler_report();
        scheduler::write(&mut body, snapshot.scheduler, report.as_ref());
        service.operator().metrics.write(&mut body);
        let response = ([(header::CONTENT_TYPE, CONTENT_TYPE)], body).into_response();
        finalize_with_correlation(&request_id, "GET /metrics", "none", start, Ok(response))
    })
}
