//! That a plain read through the service folds on the threads the service was given.

use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use tower::ServiceExt as _;

use grax::Database;
use grax_core::{PropMap, Value};
use grax_server::{router, ExecutionService, QueryThreads, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    to_json, WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest, WIRE_VERSION,
};

#[tokio::test]
async fn a_read_over_enough_nodes_is_split_and_gives_its_threads_back() {
    // The least number of nodes a server's statement is split over.
    const NODES: i64 = 100_000;
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("query-threads-split").unwrap(),
    );
    let database = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create database");
    let write = database.handle().storage().begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let group = write.intern_propkey("group").unwrap();
    for i in 0..NODES {
        let mut props = PropMap::new();
        props.insert(group, Value::Int(i % 7));
        write.create_node(vec![person], props).unwrap();
    }
    write.commit().unwrap();

    let service = ExecutionService::start(database.handle().clone(), ServerConfig::default())
        .expect("start service");
    let threads = Arc::new(QueryThreads::new(4, 3));
    service.adopt_query_threads(Arc::clone(&threads)).unwrap();

    let body = to_json(&WireRequest {
        query_handle: WireQueryHandle::from_bytes([1; 16]),
        requested_deadline: None,
        statement: "MATCH (p:Person) RETURN p.group AS g, count(*) AS c ORDER BY g".to_owned(),
        params: Default::default(),
        mode: WireExecutionMode::Read,
        framing: WireFramingPreference::Ndjson,
        format_version: WIRE_VERSION,
    })
    .unwrap();
    let request = Request::post("/query")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap();
    let response = router(Arc::clone(&service), 1 << 20)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let answer = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let answer = String::from_utf8(answer.to_vec()).unwrap();
    assert!(answer.contains("14285"), "{answer}");

    assert_eq!(threads.splits(), 1, "{answer}");
    assert_eq!(threads.free(), 3);
    drop(service);
    database.close().expect("close temporary database");
}
