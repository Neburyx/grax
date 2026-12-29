//! The HTTP admin routes (Phase 5 Slice 18): the committing index-DDL convenience wrappers
//! (`POST`/`DELETE /indexes`) and the job-status read (`GET /index-jobs/{id}`) from 18.1, plus the
//! read-only enumeration endpoints (`GET /indexes`, `GET /schema`) from 18.2.
//!
//! **This is the ONE wire boundary for the admin surface.** `service.rs` stays wire-free (asserted by
//! `tests/service_wire_boundary.rs`); every `grax_wire` type — the request/response DTOs, the
//! `JobKind → WireJobKind` map, the `IndexJobState → WireIndexJobState` map, the decimal-string
//! `progress` encoding — lives HERE. The handlers reuse the shared `http.rs` seams (`AppState`
//! accessors, `HttpAdapterError`, `collect_request_body`, `committed_fallback_for`, `error_response`,
//! `json_response`, and the D7 correlation wrapper), so the admin routes funnel every failure through
//! the SAME uniform error path as `/query`.
//!
//! It also owns the shared `ServiceState → WireServiceState` health-lifecycle projection
//! (`health_service_state_to_wire`, Phase 5 Slice 20.2 S3l) — the single source of truth HTTP
//! `/health` (S3u) now calls; gRPC health (S3v) becomes its second consumer, so the two transports
//! agree on one wire-state mapping.
//!
//! **The DDL wrappers are injection-proof and equivalence-narrowed (decision D1).** Each validates
//! `{label, property}` as exactly one non-reserved identifier via `grax_query::validate_identifier`
//! (invalid → `InvalidArgument`/400), then synthesizes a RIGID `CREATE INDEX ON :Label(property)` /
//! `DROP INDEX ON :Label(property)` and drives it through the crate-private
//! `ExecutionService::execute_query_resolved(QueryMode::Write, ..)` — the SAME shared writer-lane
//! primitive `/query` DDL uses — so a well-formed input's durable registration is identical to the
//! statement path's. A durably-committed DDL whose detailed response cannot be encoded degrades to
//! `200`/`Committed` (ADR-037), never a client error.

use std::collections::HashMap;
use std::time::Instant;

use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::response::Response;

use grax::{PressureState, StorageHealthState};
use grax_core::StatementOutcome;
use grax_query::validate_identifier;
use grax_wire::{
    convert_outcome, decode_index_ddl_request, encode_buffered_json, encode_buffered_json_value,
    WireConditionObserved, WireError, WireIndexDescriptor, WireIndexJob, WireIndexJobState,
    WireIndexList, WireIndexState, WireJobKind, WireMemoryPressure, WireReadiness,
    WireReadinessHold, WireReadinessReason, WireReadinessResponse, WireResponse, WireResponseBody,
    WireSchemaResponse, WireServiceState, WireStorageHealth, WireStorageHealthState, WIRE_VERSION,
};

use crate::http::{
    collect_request_body, committed_fallback_for, finalize_with_correlation, json_response,
    AppState, HttpAdapterError,
};
use crate::readiness::{HeldCondition, ObservedCondition, Readiness, ReadinessSnapshot, Reason};
use crate::service::{IndexDescriptorView, IndexJobView, ResolvedQueryOutcome, ServiceState};
use crate::QueryMode;

/// Map the native `grax_storage::JobKind` onto the wire `WireJobKind` (Phase 5 Slice 18.1). Exhaustive
/// and wildcard-free — a future storage job kind must be classified here to compile — mirroring the
/// `ServiceState → WireServiceState` / `IndexJobState → WireIndexJobState` boundary maps.
fn job_kind_to_wire(kind: grax_storage::JobKind) -> WireJobKind {
    match kind {
        grax_storage::JobKind::Create => WireJobKind::Create,
        grax_storage::JobKind::Drop => WireJobKind::Drop,
    }
}

/// The single shared health lifecycle→wire projection; `admin.rs` is the wire boundary, not a
/// lifecycle authority. HTTP `/health` (S3u) is its real production caller; gRPC health (S3v) becomes
/// its second.
pub(crate) fn health_service_state_to_wire(state: ServiceState) -> WireServiceState {
    match state {
        ServiceState::Running => WireServiceState::Running,
        ServiceState::Draining => WireServiceState::Draining,
        ServiceState::Stopping => WireServiceState::Stopping,
        ServiceState::Stopped => WireServiceState::Stopped,
        ServiceState::Failed => WireServiceState::Failed,
    }
}

/// The service state, readiness answer and reasons of a health answer, from one snapshot.
pub(crate) fn health_readiness_to_wire(
    snapshot: &ReadinessSnapshot,
) -> (WireServiceState, WireReadiness, Vec<WireReadinessReason>) {
    let assessment = &snapshot.evaluation.assessment;
    (
        health_service_state_to_wire(snapshot.lifecycle),
        readiness_to_wire(assessment.readiness),
        assessment
            .reasons
            .iter()
            .copied()
            .map(reason_to_wire)
            .collect(),
    )
}

/// The `GET /ready` document: the readiness members of a health answer, mapped by the same
/// functions.
pub(crate) fn readiness_document(snapshot: &ReadinessSnapshot) -> WireReadinessResponse {
    let (_, readiness, reasons) = health_readiness_to_wire(snapshot);
    WireReadinessResponse {
        format_version: WIRE_VERSION,
        readiness,
        reasons,
        holds: health_holds_to_wire(snapshot),
        generation: snapshot.generation,
    }
}

/// The held conditions of a health answer, from the same snapshot as its reasons.
pub(crate) fn health_holds_to_wire(snapshot: &ReadinessSnapshot) -> Vec<WireReadinessHold> {
    snapshot.evaluation.held.iter().map(hold_to_wire).collect()
}

fn hold_to_wire(held: &HeldCondition) -> WireReadinessHold {
    WireReadinessHold {
        reason: reason_to_wire(held.reason),
        condition_observed: match held.observed {
            ObservedCondition::Absent => WireConditionObserved::Absent,
            ObservedCondition::Unknown => WireConditionObserved::Unknown,
        },
        // Up, so that what is still held never reads as no time left.
        remaining_ms: u64::try_from(held.remaining.as_nanos().div_ceil(1_000_000))
            .unwrap_or(u64::MAX),
    }
}

fn readiness_to_wire(readiness: Readiness) -> WireReadiness {
    match readiness {
        Readiness::Ready => WireReadiness::Ready,
        Readiness::Degraded => WireReadiness::Degraded,
        Readiness::NotReady => WireReadiness::NotReady,
    }
}

fn reason_to_wire(reason: Reason) -> WireReadinessReason {
    match reason {
        Reason::LifecycleFailed => WireReadinessReason::LifecycleFailed,
        Reason::Stopped => WireReadinessReason::Stopped,
        Reason::Stopping => WireReadinessReason::Stopping,
        Reason::Draining => WireReadinessReason::Draining,
        Reason::StorageFailed => WireReadinessReason::StorageFailed,
        Reason::WriteUnavailable => WireReadinessReason::WriteUnavailable,
        Reason::WriteCheckFailing => WireReadinessReason::WriteCheckFailing,
        Reason::ReadCheckFailing => WireReadinessReason::ReadCheckFailing,
        Reason::StorageUnknown => WireReadinessReason::StorageUnknown,
        Reason::Maintenance => WireReadinessReason::Maintenance,
        Reason::WriterStopped => WireReadinessReason::WriterStopped,
        Reason::SchedulerStopped => WireReadinessReason::SchedulerStopped,
        Reason::Stalled => WireReadinessReason::Stalled,
        Reason::MemoryPressure => WireReadinessReason::MemoryPressure,
        Reason::SchedulerFailing => WireReadinessReason::SchedulerFailing,
    }
}

/// The storage members of a health answer, both from one readiness snapshot. Only the age is of
/// this answer rather than of the snapshot.
pub(crate) fn health_storage_to_wire(
    snapshot: &ReadinessSnapshot,
) -> (WireStorageHealth, WireMemoryPressure) {
    let last = snapshot.last_reading;
    let health = WireStorageHealth {
        state: storage_health_state_to_wire(snapshot.evaluation.assessment.health),
        observed_state: last.map(|last| storage_health_state_to_wire(last.health)),
        observed_age_ms: last
            .map(|last| u64::try_from(last.observed_at.elapsed().as_millis()).unwrap_or(u64::MAX)),
        background_errors: last.and_then(|last| last.background_errors),
    };
    let pressure = match snapshot.published_pressure() {
        Some(PressureState::Normal) => WireMemoryPressure::Clear,
        Some(PressureState::Pressure) => WireMemoryPressure::Pressured,
        None => WireMemoryPressure::Unknown,
    };
    (health, pressure)
}

fn storage_health_state_to_wire(state: StorageHealthState) -> WireStorageHealthState {
    match state {
        StorageHealthState::Healthy => WireStorageHealthState::Healthy,
        StorageHealthState::Stalled => WireStorageHealthState::Stalled,
        StorageHealthState::WriteUnavailable => WireStorageHealthState::WriteUnavailable,
        StorageHealthState::Failed => WireStorageHealthState::Failed,
        // Storage may add states: one this build does not know is not claimed to be any other.
        _ => WireStorageHealthState::Unknown,
    }
}

/// `POST /indexes {label, property}` → a committing `CREATE INDEX` wrapper (Phase 5 Slice 18.1).
pub(crate) async fn handle_post_indexes(
    State(state): State<AppState>,
    request: Request,
) -> Response {
    let request_id = state.service().next_request_id();
    let start = Instant::now();
    let result = index_ddl_inner(&state, &request_id, request, WireJobKind::Create).await;
    finalize_with_correlation(&request_id, "POST /indexes", "write", start, result)
}

/// `DELETE /indexes {label, property}` → a committing `DROP INDEX` wrapper (Phase 5 Slice 18.1).
pub(crate) async fn handle_delete_indexes(
    State(state): State<AppState>,
    request: Request,
) -> Response {
    let request_id = state.service().next_request_id();
    let start = Instant::now();
    let result = index_ddl_inner(&state, &request_id, request, WireJobKind::Drop).await;
    finalize_with_correlation(&request_id, "DELETE /indexes", "write", start, result)
}

/// The shared committing-DDL body for both wrappers: collect (413) → validated decode (400) →
/// `validate_identifier` (400) → synthesize a rigid statement → drive the shared writer-lane
/// primitive (`execute_query_resolved`) → encode the `Ddl` body as `202 Accepted`, degrading to
/// `200`/`Committed` for a durably-committed-but-unencodable detail (ADR-037).
async fn index_ddl_inner(
    state: &AppState,
    request_id: &str,
    request: Request,
    kind: WireJobKind,
) -> Result<Response, HttpAdapterError> {
    // 1. Bounded body collection (413 before any decode), then version-validated structural decode.
    let governor = state.service().governor();
    let req = collect_request_body(request.into_body(), state.max_request_bytes(), governor, 0)
        .await?
        .decode(decode_index_ddl_request)?;

    // 2. Validate each field as exactly ONE non-reserved identifier (injection-proof, decision D1):
    //    a malformed field is a structured `InvalidArgument`/400, never interpolated into the query.
    validate_identifier(&req.label).map_err(|_| HttpAdapterError::InvalidArgument)?;
    validate_identifier(&req.property).map_err(|_| HttpAdapterError::InvalidArgument)?;

    // 3. Synthesize a RIGID statement — a validated single `Ident` lexes as exactly one identifier, so
    //    no interpolated lexable token escapes the identifier position and no trailing statement can
    //    be appended.
    let statement = match kind {
        WireJobKind::Create => format!("CREATE INDEX ON :{}({})", req.label, req.property),
        WireJobKind::Drop => format!("DROP INDEX ON :{}({})", req.label, req.property),
    };

    // 4. Drive the SAME shared writer-lane primitive `/query` DDL uses (threading the request id so the
    //    writer-lane query-log line joins this request's access line). No statement/params reach the
    //    access event (ADR-038); the query-log line's redaction is unchanged.
    let mut lane: Option<&'static str> = None;
    let outcome = state
        .service()
        .execute_query_resolved(
            QueryMode::Write,
            statement,
            HashMap::new(),
            Some(request_id),
            &mut lane,
        )
        .await
        .map_err(HttpAdapterError::Query)?;

    // A CREATE/DROP INDEX is Ddl-class, so it always routes to the writer lane and yields a completed
    // `StatementOutcome::Ddl`. Enforce that contract EXACTLY (decision D1): a read outcome, or a
    // Write/Plan outcome (which `ResolvedQueryOutcome::Write` structurally permits), is impossible for
    // a synthesized `CREATE`/`DROP INDEX` and is a broken invariant → `InternalError`/500 — NOT a 202.
    let ResolvedQueryOutcome::Write(resolved) = outcome else {
        return Err(HttpAdapterError::Internal);
    };
    if !matches!(resolved.outcome, StatementOutcome::Ddl { .. }) {
        return Err(HttpAdapterError::Internal);
    }

    // 5. Encode the detailed `Ddl` body as 202; a committed-but-unencodable detail degrades to
    //    200/`Committed` (ADR-037) — never a client error for a durable commit.
    let committed_fallback = committed_fallback_for(&resolved.outcome, lane);
    let conversion = match resolved.names {
        Ok(names) => convert_outcome(resolved.outcome, &names),
        Err(error) => Err(WireError::Codec(error.to_string())),
    };
    let encoded = conversion.and_then(|wire| {
        wire.validate_response_sizes(state.service().max_batch_bytes())?;
        encode_buffered_json(&wire, state.max_response_bytes())
    });
    match encoded {
        Ok(bytes) => Ok(json_response(StatusCode::ACCEPTED, bytes)),
        Err(_) if committed_fallback => {
            let committed = WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: WIRE_VERSION,
                body: WireResponseBody::Committed,
            };
            let bytes = encode_buffered_json(&committed, state.max_response_bytes()).expect(
                "Committed envelope always fits above the MIN_RESPONSE_BYTES floor enforced by router()",
            );
            Ok(json_response(StatusCode::OK, bytes))
        }
        Err(error) => Err(HttpAdapterError::Encode(error)),
    }
}

/// `GET /index-jobs/{id}` → the full durable status of one index job (Phase 5 Slice 18.1).
pub(crate) async fn handle_get_index_job(
    State(state): State<AppState>,
    Path(raw_id): Path<String>,
) -> Response {
    let request_id = state.service().next_request_id();
    let start = Instant::now();
    let result = get_index_job_inner(&state, &raw_id).await;
    finalize_with_correlation(&request_id, "GET /index-jobs/{id}", "read", start, result)
}

/// Parse `{id}` (malformed → `InvalidPathId`/400), fetch the durable job via the governed admin-read
/// accessor, and — WHILE HOLDING the reservation-carrying `AdminRead` (ADR-058) — map the native view
/// to `WireIndexJob` (native `JobKind`, `IndexJobState`, and the lossless decimal-string `progress`)
/// and cap-encode it. `Ok(None)` → `AdminNotFound`/404.
async fn get_index_job_inner(state: &AppState, raw_id: &str) -> Result<Response, HttpAdapterError> {
    let id: u32 = raw_id
        .parse()
        .map_err(|_| HttpAdapterError::InvalidPathId)?;
    let admin_read = state
        .service()
        .index_job(id)
        .await
        .map_err(HttpAdapterError::Admin)?;
    // Borrow the value through the `AdminRead`, so its grown reservation stays charged across the
    // native->wire mapping AND the encode; `admin_read` drops at the end of this function, POST-encode.
    match admin_read.value() {
        Some(view) => {
            let wire = index_job_to_wire(view);
            let bytes = encode_buffered_json_value(&wire, state.max_response_bytes())
                .map_err(HttpAdapterError::Encode)?;
            Ok(json_response(StatusCode::OK, bytes))
        }
        None => Err(HttpAdapterError::AdminNotFound),
    }
}

/// Map the wire-free [`IndexJobView`] to the wire `WireIndexJob` (Phase 5 Slice 18.1): apply the
/// native `JobKind → WireJobKind` and `IndexJobState → WireIndexJobState` boundary maps and encode the
/// `u64` `progress` as its canonical LOSSLESS decimal string (never a bare JSON number, ADR-039/047).
fn index_job_to_wire(view: &IndexJobView) -> WireIndexJob {
    WireIndexJob {
        format_version: WIRE_VERSION,
        job_id: view.job_id,
        kind: job_kind_to_wire(view.kind),
        index_id: view.index_id,
        generation: view.generation,
        label: view.label.clone(),
        property: view.property.clone(),
        state: WireIndexJobState::from(view.state),
        error: view.error.clone(),
        progress: view.progress.map(|p| p.to_string()),
    }
}

/// Map the native `grax_storage::IndexState` (a GENERATION's lifecycle state) onto the wire
/// `WireIndexState` (Phase 5 Slice 18.2). Exhaustive, wildcard-free — a future storage index state
/// must be classified here to compile — mirroring the other native→wire boundary maps.
fn index_state_to_wire(state: grax_storage::IndexState) -> WireIndexState {
    match state {
        grax_storage::IndexState::Building => WireIndexState::Building,
        grax_storage::IndexState::Online => WireIndexState::Online,
        grax_storage::IndexState::Failed => WireIndexState::Failed,
        grax_storage::IndexState::Dropping => WireIndexState::Dropping,
    }
}

/// Map the wire-free [`IndexDescriptorView`] onto the wire `WireIndexDescriptor` (Phase 5 Slice 18.2).
fn descriptor_to_wire(view: &IndexDescriptorView) -> WireIndexDescriptor {
    WireIndexDescriptor {
        label: view.label.clone(),
        property: view.property.clone(),
        index_id: view.index_id,
        generation: view.generation,
        state: index_state_to_wire(view.state),
    }
}

/// `GET /indexes` → every CURRENT logical index mapping (Phase 5 Slice 18.2).
pub(crate) async fn handle_get_indexes(State(state): State<AppState>) -> Response {
    let request_id = state.service().next_request_id();
    let start = Instant::now();
    let result = get_indexes_inner(&state).await;
    finalize_with_correlation(&request_id, "GET /indexes", "read", start, result)
}

/// Fetch the current index mappings through the governed admin-read accessor, then — WHILE HOLDING
/// the reservation-carrying `AdminRead` (ADR-058) — map each native view to `WireIndexDescriptor`
/// and cap-encode the versioned `WireIndexList`; `admin_read` drops post-encode.
async fn get_indexes_inner(state: &AppState) -> Result<Response, HttpAdapterError> {
    let admin_read = state
        .service()
        .list_indexes()
        .await
        .map_err(HttpAdapterError::Admin)?;
    let indexes = admin_read.value().iter().map(descriptor_to_wire).collect();
    let list = WireIndexList {
        format_version: WIRE_VERSION,
        indexes,
    };
    let bytes = encode_buffered_json_value(&list, state.max_response_bytes())
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(StatusCode::OK, bytes))
}

/// `GET /schema` → every interned label / relationship-type / property-key name (Phase 5 Slice 18.2).
pub(crate) async fn handle_get_schema(State(state): State<AppState>) -> Response {
    let request_id = state.service().next_request_id();
    let start = Instant::now();
    let result = get_schema_inner(&state).await;
    finalize_with_correlation(&request_id, "GET /schema", "read", start, result)
}

/// Fetch the schema through the governed admin-read accessor, then map it to the versioned
/// `WireSchemaResponse` and cap-encode WHILE HOLDING the `AdminRead` (ADR-058).
async fn get_schema_inner(state: &AppState) -> Result<Response, HttpAdapterError> {
    let admin_read = state
        .service()
        .schema()
        .await
        .map_err(HttpAdapterError::Admin)?;
    let view = admin_read.value();
    let schema = WireSchemaResponse {
        format_version: WIRE_VERSION,
        labels: view.labels.clone(),
        relationship_types: view.relationship_types.clone(),
        property_keys: view.property_keys.clone(),
    };
    let bytes = encode_buffered_json_value(&schema, state.max_response_bytes())
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(StatusCode::OK, bytes))
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    /// The native `JobKind → WireJobKind` map is exhaustive and pinned (change-detector). A future
    /// storage job kind fails to compile until it is classified here.
    #[test]
    fn job_kind_to_wire_is_exhaustive_and_pinned() {
        assert_eq!(
            job_kind_to_wire(grax_storage::JobKind::Create),
            WireJobKind::Create
        );
        assert_eq!(
            job_kind_to_wire(grax_storage::JobKind::Drop),
            WireJobKind::Drop
        );
    }

    /// The shared health `ServiceState → WireServiceState` projection maps every native state to its
    /// distinct expected wire state (five-row table), including the two distinct terminal
    /// states `Stopped`/`Failed`.
    #[test]
    fn health_projection_maps_every_state() {
        let table = [
            (ServiceState::Running, WireServiceState::Running),
            (ServiceState::Draining, WireServiceState::Draining),
            (ServiceState::Stopping, WireServiceState::Stopping),
            (ServiceState::Stopped, WireServiceState::Stopped),
            (ServiceState::Failed, WireServiceState::Failed),
        ];
        for (input, expected) in table {
            assert_eq!(health_service_state_to_wire(input), expected);
        }
    }

    /// The native `IndexState → WireIndexState` map is exhaustive and pinned (change-detector).
    #[test]
    fn index_state_to_wire_is_exhaustive_and_pinned() {
        assert_eq!(
            index_state_to_wire(grax_storage::IndexState::Building),
            WireIndexState::Building
        );
        assert_eq!(
            index_state_to_wire(grax_storage::IndexState::Online),
            WireIndexState::Online
        );
        assert_eq!(
            index_state_to_wire(grax_storage::IndexState::Failed),
            WireIndexState::Failed
        );
        assert_eq!(
            index_state_to_wire(grax_storage::IndexState::Dropping),
            WireIndexState::Dropping
        );
    }
}

#[cfg(test)]
mod readiness_wire_tests {
    use std::time::Duration;

    use super::{
        hold_to_wire, readiness_to_wire, reason_to_wire, HeldCondition, ObservedCondition,
        Readiness, Reason,
    };

    #[test]
    fn the_time_left_of_a_hold_is_rounded_up() {
        for (nanos, millis) in [(1, 1), (1_000_000, 1), (1_000_001, 2)] {
            let held = HeldCondition {
                reason: Reason::Stalled,
                observed: ObservedCondition::Absent,
                remaining: Duration::from_nanos(nanos),
            };
            assert_eq!(hold_to_wire(&held).remaining_ms, millis, "{nanos} ns");
        }
    }

    fn json(value: impl serde::Serialize) -> String {
        serde_json::to_string(&value).unwrap()
    }

    #[test]
    fn every_reason_and_answer_keeps_its_name_on_the_wire() {
        let reasons = [
            Reason::LifecycleFailed,
            Reason::Stopped,
            Reason::Stopping,
            Reason::Draining,
            Reason::StorageFailed,
            Reason::WriteUnavailable,
            Reason::WriteCheckFailing,
            Reason::ReadCheckFailing,
            Reason::StorageUnknown,
            Reason::Maintenance,
            Reason::WriterStopped,
            Reason::SchedulerStopped,
            Reason::Stalled,
            Reason::MemoryPressure,
            Reason::SchedulerFailing,
        ];
        assert!(reasons.windows(2).all(|pair| pair[0] < pair[1]));
        for reason in reasons {
            assert_eq!(json(reason_to_wire(reason)), json(reason.as_str()));
        }
        for readiness in [Readiness::Ready, Readiness::Degraded, Readiness::NotReady] {
            assert_eq!(json(readiness_to_wire(readiness)), json(readiness.as_str()));
        }
    }
}
