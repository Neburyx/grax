//! The two statements that the web page sends for nodes it knows by id, over HTTP and gRPC: what
//! they answer, and that their plan starts from the ids.

mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_response, proto, to_json, WireCell, WireExecutionMode, WireFramingPreference,
    WireQueryHandle, WireRequest, WireResponseBody, WIRE_VERSION,
};
use prost::Message as _;
use support::grpc;
use tower::ServiceExt as _;

const LOAD: &str = "MATCH (n) WHERE id(n) IN $ids RETURN id(n), n LIMIT 100";
const EXPAND: &str = "MATCH (n)-[r]-(m) WHERE id(n) = $id RETURN id(m), r, m LIMIT 101";

type Params = BTreeMap<String, WireCell>;

fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

async fn http(
    service: &Arc<ExecutionService>,
    statement: &str,
    params: &Params,
    mode: WireExecutionMode,
) -> WireResponseBody {
    let request = WireRequest {
        query_handle: handle(),
        requested_deadline: None,
        statement: statement.to_owned(),
        params: params.clone(),
        mode,
        framing: WireFramingPreference::Json,
        format_version: WIRE_VERSION,
    };
    let request = Request::post("/query")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(to_json(&request).unwrap()))
        .unwrap();
    let app = router(Arc::clone(service), 1024 * 1024);
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{statement}: {body:?}");
    decode_response(&body).expect("a response").body
}

async fn grpc_bodies(
    service: &Arc<ExecutionService>,
    statement: &str,
    params: &Params,
) -> Vec<proto::row_batch::Body> {
    let request = proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: statement.to_owned(),
        parameters: params
            .iter()
            .map(|(name, cell)| proto::Parameter {
                name: name.clone(),
                value: Some(proto::wire_cell_to_value(cell)),
            })
            .collect(),
        mode: proto::ExecutionMode::Read as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&handle())),
        ..Default::default()
    };
    let adapter = GrpcAdapter::new(Arc::clone(service), GrpcConfig::default());
    let outcome = grpc::call(adapter, "Run", grpc::frame(&request.encode_to_vec()))
        .await
        .finish()
        .await;
    assert_eq!(outcome.status, tonic::Code::Ok, "{statement}");
    outcome
        .decode_all::<proto::RowBatch>()
        .into_iter()
        .filter_map(|batch| batch.body)
        .collect()
}

/// The first column of the rows over HTTP, sorted, after checking that gRPC gives the same.
async fn first_column(
    service: &Arc<ExecutionService>,
    statement: &str,
    params: &Params,
) -> Vec<i64> {
    let body = http(service, statement, params, WireExecutionMode::Read).await;
    let WireResponseBody::Rows { rows, .. } = body else {
        panic!("{statement}: {body:?}");
    };
    let mut over_http: Vec<i64> = rows
        .iter()
        .map(|row| match row[0] {
            WireCell::Int(id) => id,
            ref other => panic!("{statement}: {other:?}"),
        })
        .collect();
    let mut over_grpc = Vec::new();
    for body in grpc_bodies(service, statement, params).await {
        if let proto::row_batch::Body::Rows(batch) = body {
            for row in batch.rows {
                match row.values[0].kind {
                    Some(proto::value::Kind::IntValue(id)) => over_grpc.push(id),
                    ref other => panic!("{statement}: {other:?}"),
                }
            }
        }
    }
    over_http.sort_unstable();
    over_grpc.sort_unstable();
    assert_eq!(over_http, over_grpc, "{statement}");
    over_http
}

/// Checks that both transports send a plan that looks the nodes up and scans nothing.
async fn assert_looks_up(service: &Arc<ExecutionService>, statement: &str, params: &Params) {
    let explain = format!("EXPLAIN {statement}");
    let body = http(service, &explain, params, WireExecutionMode::Read).await;
    let WireResponseBody::Plan { plan } = body else {
        panic!("{explain}: {body:?}");
    };
    let mut plans = vec![format!("{plan:?}")];
    for body in grpc_bodies(service, &explain, params).await {
        if let proto::row_batch::Body::Plan(plan) = body {
            plans.push(format!("{plan:?}"));
        }
    }
    assert_eq!(plans.len(), 2, "{explain}");
    for plan in plans {
        assert!(plan.contains("NodeByIdSeek"), "{explain}: {plan}");
        assert!(!plan.contains("Scan"), "{explain}: {plan}");
    }
}

#[tokio::test]
async fn the_web_pages_statements_by_id_answer_and_look_up() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("id-lookup-server").unwrap(),
    );
    let database = grax::Database::create(authority.path().unwrap()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    let none = Params::new();
    let create = "CREATE (a:P {k: 1})-[:R]->(:P {k: 2}), (:P {k: 3})-[:R]->(a), (:P {k: 4})";
    http(&service, create, &none, WireExecutionMode::Write).await;
    let mut id = Vec::new();
    for k in 1..=4 {
        let statement = format!("MATCH (n:P {{k: {k}}}) RETURN id(n)");
        id.extend(first_column(&service, &statement, &none).await);
    }

    // An id that no node has gives no row, and one named twice gives one.
    let ids = [id[3], id[1], id[1], 1000].map(WireCell::Int);
    let load = Params::from([("ids".to_owned(), WireCell::List(ids.to_vec()))]);
    let mut wanted = vec![id[1], id[3]];
    wanted.sort_unstable();
    assert_eq!(first_column(&service, LOAD, &load).await, wanted);
    assert_looks_up(&service, LOAD, &load).await;

    let expand = Params::from([("id".to_owned(), WireCell::Int(id[0]))]);
    let mut neighbours = vec![id[1], id[2]];
    neighbours.sort_unstable();
    assert_eq!(first_column(&service, EXPAND, &expand).await, neighbours);
    assert_looks_up(&service, EXPAND, &expand).await;

    // A plan asked for without the values is planned without them.
    assert_looks_up(&service, LOAD, &none).await;
}
