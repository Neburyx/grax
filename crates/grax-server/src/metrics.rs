//! `GET /metrics`: the registry of the store's metrics and its text exposition.
//!
//! A scrape renders what the registry holds. It reads nothing from the engine and waits on nothing
//! but the registry's own short lock, so it answers in every service state.

mod catalogue;
mod registry;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Instant;

use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::{get, MethodRouter};

use crate::http::{finalize_with_correlation, AppState};
use registry::Registry;

/// The text exposition format version the body is written in.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The `GET /metrics` route over a registry of its own.
///
/// The response cap of the other routes does not apply: the catalogue is closed, so the body is
/// bounded by construction.
pub(crate) fn route() -> MethodRouter<AppState> {
    let registry = Arc::new(Registry::new());
    get(move |State(state): State<AppState>| {
        let registry = Arc::clone(&registry);
        async move {
            let request_id = state.service().next_request_id();
            let start = Instant::now();
            let body = registry.render(start);
            let response = ([(header::CONTENT_TYPE, CONTENT_TYPE)], body).into_response();
            finalize_with_correlation(&request_id, "GET /metrics", "none", start, Ok(response))
        }
    })
}
