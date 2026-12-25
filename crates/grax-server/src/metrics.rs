//! `GET /metrics`: the registry of the store's metrics and its text exposition.
//!
//! A scrape takes the service's readiness answer, as `GET /health` does, and renders it with what
//! the registry holds. It reads nothing from the engine and waits on no read of it, so it answers
//! in every service state. The service's [`Sampler`] fills the registry, apart from recovery,
//! which the host writes once; health is not stored.

mod catalogue;
#[cfg(test)]
mod completeness_tests;
#[cfg(test)]
mod index_tests;
mod memory;
mod registry;
mod sampler;
#[cfg(test)]
mod sampler_tests;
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

/// The text exposition format version the body is written in.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The `GET /metrics` route.
///
/// The response cap of the other routes does not apply: the catalogue is closed, so the body is
/// bounded by construction.
pub(crate) fn route() -> MethodRouter<AppState> {
    get(|State(state): State<AppState>| async move {
        let request_id = state.service().next_request_id();
        let start = Instant::now();
        let service = state.service();
        let body = service.sampler().scrape(start, &service.readiness());
        let response = ([(header::CONTENT_TYPE, CONTENT_TYPE)], body).into_response();
        finalize_with_correlation(&request_id, "GET /metrics", "none", start, Ok(response))
    })
}
