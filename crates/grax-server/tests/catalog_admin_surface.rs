//! Index and schema state as a client of the server sees it: `/indexes`, `/index-jobs/{id}`,
//! `/schema`, statements over `/query` and gRPC `Run`, and gRPC `Schema`.

mod support;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::Router;
use grax::Database;
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_storage::IndexJobId;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_index_job, decode_index_list, decode_response, decode_schema_response, from_json, proto,
    to_json, WireCell, WireErrorCode, WireExecutionMode, WireFramingPreference,
    WireIndexDdlRequest, WireIndexDescriptor, WireIndexJob, WireIndexJobState, WireIndexState,
    WireJobKind, WireRequest, WireResponseBody, WireSchemaResponse, WireTerminalBody,
    WireTerminalEnvelope, WIRE_VERSION,
};
use prost::Message;
use tower::ServiceExt;

/// A database path of its own, removed when the test ends.
struct Store {
    cleanup: Option<TemporaryCleanupAuthority>,
    path: PathBuf,
}

impl Store {
    fn new(tag: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("catalog-surface-{tag}"))
                .expect("reserve a database path"),
        );
        let path = cleanup.path().expect("reserved path");
        Self {
            cleanup: Some(cleanup),
            path,
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            let removed = cleanup.checked_cleanup();
            if !std::thread::panicking() {
                removed.expect("remove the database");
            }
        }
    }
}

struct Server {
    app: Router,
    service: Arc<ExecutionService>,
    db: Database,
}

impl Server {
    fn start(db: Database) -> Self {
        let service = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
        Self {
            app: router(service.clone(), 1_000_000),
            service,
            db,
        }
    }

    async fn send(&self, method: &str, uri: &str, body: String) -> (StatusCode, Vec<u8>) {
        let request = Request::builder()
            .header("host", "localhost")
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("build request");
        let response = self.app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect body");
        (status, bytes.to_vec())
    }

    async fn query(&self, statement: &str) -> (StatusCode, Vec<u8>) {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let mut handle = [0; 16];
        handle[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        let request = WireRequest {
            query_handle: grax_wire::WireQueryHandle::from_bytes(handle),
            requested_deadline: None,
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Auto,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        self.send("POST", "/query", to_json(&request).expect("encode"))
            .await
    }

    /// A statement that must succeed.
    async fn run(&self, statement: &str) -> WireResponseBody {
        let (status, bytes) = self.query(statement).await;
        let text = String::from_utf8_lossy(&bytes).into_owned();
        assert_eq!(status, StatusCode::OK, "{statement}: {text}");
        decode_response(&bytes).expect("decode response").body
    }

    async fn rows(&self, statement: &str) -> Vec<Vec<WireCell>> {
        match self.run(statement).await {
            WireResponseBody::Rows { rows, .. } => rows,
            other => panic!("{statement}: expected rows, got {other:?}"),
        }
    }

    /// Whether the plan of `statement` reads through an index.
    async fn seeks(&self, statement: &str) -> bool {
        let explain = format!("EXPLAIN {statement}");
        let (status, bytes) = self.query(&explain).await;
        assert_eq!(status, StatusCode::OK, "{explain}");
        let text = String::from_utf8(bytes).expect("utf8");
        assert!(text.contains("Scan"), "no scan in the plan: {text}");
        text.contains("IndexSeekScan")
    }

    /// `POST` or `DELETE /indexes`; the acknowledged job.
    async fn ddl(&self, method: &str, label: &str, property: &str) -> Ack {
        let (status, bytes) = self.ddl_raw(method, label, property).await;
        let text = String::from_utf8_lossy(&bytes).into_owned();
        assert_eq!(status, StatusCode::ACCEPTED, "{method} {label}: {text}");
        ack(decode_response(&bytes).expect("decode response").body)
    }

    async fn ddl_raw(&self, method: &str, label: &str, property: &str) -> (StatusCode, Vec<u8>) {
        let body = to_json(&WireIndexDdlRequest {
            label: label.to_owned(),
            property: property.to_owned(),
            format_version: WIRE_VERSION,
        })
        .expect("encode");
        self.send(method, "/indexes", body).await
    }

    async fn indexes(&self) -> Vec<WireIndexDescriptor> {
        let (status, bytes) = self.send("GET", "/indexes", String::new()).await;
        assert_eq!(status, StatusCode::OK);
        decode_index_list(&bytes).expect("decode list").indexes
    }

    async fn job(&self, id: u32) -> WireIndexJob {
        let uri = format!("/index-jobs/{id}");
        let (status, bytes) = self.send("GET", &uri, String::new()).await;
        assert_eq!(status, StatusCode::OK, "job {id}");
        decode_index_job(&bytes).expect("decode job")
    }

    async fn job_reaches(&self, id: u32, state: WireIndexJobState) -> WireIndexJob {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            self.db.wake();
            let job = self.job(id).await;
            if job.state == state {
                return job;
            }
            assert!(Instant::now() < deadline, "job {id} stayed {:?}", job.state);
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Run the job's segments here, with the scheduler stopped, until it reads as `state`.
    async fn drive_job(&self, id: u32, state: WireIndexJobState) -> WireIndexJob {
        for _ in 0..100 {
            self.db
                .storage()
                .run_index_job_segment(IndexJobId(id), 100)
                .expect("run a segment");
            let job = self.job(id).await;
            if job.state == state {
                return job;
            }
        }
        panic!("job {id} did not reach {state:?}");
    }

    async fn schema(&self) -> WireSchemaResponse {
        let (status, bytes) = self.send("GET", "/schema", String::new()).await;
        assert_eq!(status, StatusCode::OK);
        decode_schema_response(&bytes).expect("decode schema")
    }

    async fn grpc_schema(&self) -> proto::SchemaResponse {
        let outcome = support::grpc::call_message(
            GrpcAdapter::new(self.service.clone(), GrpcConfig::default()),
            "Schema",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(outcome.status, tonic::Code::Ok);
        outcome.decode_one()
    }

    async fn grpc_run(&self, statement: &str) -> support::grpc::GrpcOutcome {
        static NEXT: AtomicU64 = AtomicU64::new(1 << 32);
        let mut handle = [0; 16];
        handle[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        let handle = grax_wire::WireQueryHandle::from_bytes(handle);
        support::grpc::call_message(
            GrpcAdapter::new(self.service.clone(), GrpcConfig::default()),
            "Run",
            &proto::RunRequest {
                format_version: WIRE_VERSION.0,
                statement: statement.to_owned(),
                mode: proto::ExecutionMode::Auto as i32,
                query_handle: Some(proto::wire_query_handle_to_proto(&handle)),
                ..Default::default()
            },
        )
        .await
    }
}

/// The code of a failed `/query`.
fn error_code(bytes: &[u8]) -> WireErrorCode {
    let text = std::str::from_utf8(bytes).expect("utf8");
    let envelope: WireTerminalEnvelope = from_json(text).expect("decode error");
    match envelope.body {
        WireTerminalBody::Error { code, .. } => code,
        other => panic!("expected an error, got {other:?}"),
    }
}

/// What a `Ddl` acknowledgement names.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Ack {
    job: u32,
    index: u32,
    generation: u32,
    state: WireIndexJobState,
}

fn ack(body: WireResponseBody) -> Ack {
    match body {
        WireResponseBody::Ddl {
            job_id,
            index_id,
            generation,
            state,
        } => Ack {
            job: job_id,
            index: index_id,
            generation,
            state,
        },
        other => panic!("expected a Ddl body, got {other:?}"),
    }
}

/// The `/indexes` entry an acknowledged registration on `Person(name)` should read as.
fn person_name(ack: Ack, state: WireIndexState) -> WireIndexDescriptor {
    WireIndexDescriptor {
        label: "Person".to_owned(),
        property: "name".to_owned(),
        index_id: ack.index,
        generation: ack.generation,
        state,
    }
}

async fn seed_people(server: &Server) {
    server.run("CREATE (:Person {name: 'Ada', age: 36})").await;
    server
        .run("CREATE (:Person {name: 'Grace', age: 45})")
        .await;
    server.run("CREATE (:Person {name: 'Alan', age: 41})").await;
}

/// No build or cleanup advances after this, so a registered state stays as it is.
fn stop_scheduler(db: &Database) {
    db.begin_shutdown();
    db.join().expect("join the scheduler");
}

#[tokio::test]
async fn a_dropped_index_leaves_the_list_at_once_and_a_new_create_is_a_new_index() {
    let store = Store::new("drop-recreate");
    let server = Server::start(Database::create(store.path()).expect("create"));
    seed_people(&server).await;
    stop_scheduler(&server.db);

    let first = server.ddl("POST", "Person", "name").await;
    assert_eq!(first.state, WireIndexJobState::Building);
    assert_eq!(
        server.indexes().await,
        [person_name(first, WireIndexState::Building)]
    );
    let names = server.schema().await;

    let drop = server.ddl("DELETE", "Person", "name").await;
    assert_eq!(drop.state, WireIndexJobState::Dropping);
    assert_eq!(
        server.indexes().await,
        [],
        "withdrawn before any cleanup ran"
    );
    let cleanup = server.job(drop.job).await;
    assert_eq!(
        (cleanup.kind, cleanup.state),
        (WireJobKind::Drop, WireIndexJobState::Dropping)
    );
    assert_eq!(server.schema().await, names, "a drop keeps the names");

    let second = server.ddl("POST", "Person", "name").await;
    assert_ne!(
        (second.index, second.generation),
        (first.index, first.generation)
    );
    assert_ne!(second.job, first.job);
    assert_eq!(
        server.indexes().await,
        [person_name(second, WireIndexState::Building)]
    );
    assert_eq!(
        server.job(first.job).await.state,
        WireIndexJobState::Cancelled
    );
    assert_eq!(
        server.job(drop.job).await.state,
        WireIndexJobState::Dropping
    );
}

#[tokio::test]
async fn statements_return_the_same_rows_without_an_index_while_it_builds_and_online() {
    const BY_NAME: &str = "MATCH (p:Person {name: 'Ada'}) RETURN p.age AS age ORDER BY age";

    async fn check(server: &Server, ages: &[i64], seeks: bool) {
        let expected: Vec<_> = ages.iter().map(|&age| vec![WireCell::Int(age)]).collect();
        assert_eq!(server.rows(BY_NAME).await, expected);
        assert_eq!(server.seeks(BY_NAME).await, seeks);
    }

    let store = Store::new("rows");
    // Built first and stopped, so the build waits for the second server over the same data.
    let server = Server::start(Database::create(store.path()).expect("create"));
    seed_people(&server).await;
    check(&server, &[36], false).await;
    stop_scheduler(&server.db);

    let create = server.ddl("POST", "Person", "name").await;
    server.run("CREATE (:Person {name: 'Ada', age: 7})").await;
    check(&server, &[7, 36], false).await;
    let Server { app, service, db } = server;
    std::mem::drop((app, service, db));

    let server = Server::start(Database::open(store.path()).expect("reopen"));
    server
        .job_reaches(create.job, WireIndexJobState::Online)
        .await;
    check(&server, &[7, 36], true).await;
    server.run("CREATE (:Person {name: 'Ada', age: 99})").await;
    server
        .run("MATCH (p:Person) WHERE p.age = 36 SET p.name = 'Lovelace'")
        .await;
    check(&server, &[7, 99], true).await;

    stop_scheduler(&server.db);
    let drop = server.ddl("DELETE", "Person", "name").await;
    check(&server, &[7, 99], false).await;
    assert_eq!(
        server.job(drop.job).await.state,
        WireIndexJobState::Dropping
    );
    server.drive_job(drop.job, WireIndexJobState::Removed).await;
    check(&server, &[7, 99], false).await;
}

#[tokio::test]
async fn a_pending_build_and_a_pending_drop_are_listed_and_finished_after_a_restart() {
    let store = Store::new("restart");
    let (build, dropped, drop, names) = {
        let server = Server::start(Database::create(store.path()).expect("create"));
        seed_people(&server).await;
        stop_scheduler(&server.db);
        let dropped = server.ddl("POST", "Person", "age").await;
        let drop = server.ddl("DELETE", "Person", "age").await;
        let build = server.ddl("POST", "Person", "name").await;
        assert_eq!(
            server.indexes().await,
            [person_name(build, WireIndexState::Building)]
        );
        (build, dropped, drop, server.schema().await)
    };

    let server = Server::start(Database::open(store.path()).expect("reopen"));
    let job = server
        .job_reaches(build.job, WireIndexJobState::Online)
        .await;
    assert_eq!(
        (job.kind, job.index_id, job.generation),
        (WireJobKind::Create, build.index, build.generation)
    );
    server
        .job_reaches(drop.job, WireIndexJobState::Removed)
        .await;
    assert_eq!(
        server.job(dropped.job).await.state,
        WireIndexJobState::Cancelled
    );
    assert_eq!(
        server.indexes().await,
        [person_name(build, WireIndexState::Online)]
    );
    assert_eq!(server.schema().await, names);
}

#[tokio::test]
async fn a_failed_build_is_listed_until_reclaimed_and_a_new_create_succeeds() {
    let store = Store::new("failed");
    let server = Server::start(Database::create(store.path()).expect("create"));
    server
        .run("CREATE (:Person {name: [1, 2, 3], age: 36})")
        .await;
    stop_scheduler(&server.db);

    let first = server.ddl("POST", "Person", "name").await;
    let failed = server.drive_job(first.job, WireIndexJobState::Failed).await;
    assert!(failed.error.is_some());
    assert_eq!(
        server.indexes().await,
        [person_name(first, WireIndexState::Failed)]
    );
    assert_eq!(
        server.rows("MATCH (p:Person) RETURN p.age").await,
        [[WireCell::Int(36)]]
    );
    let Server { app, service, db } = server;
    std::mem::drop((app, service, db));

    // The scheduler of the next server reclaims the failed generation.
    let server = Server::start(Database::open(store.path()).expect("reopen"));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        server.db.wake();
        let listed = server.indexes().await;
        if listed.is_empty() {
            break;
        }
        assert_eq!(listed, [person_name(first, WireIndexState::Failed)]);
        assert!(Instant::now() < deadline, "the failed build stayed listed");
        std::thread::sleep(Duration::from_millis(5));
    }

    server
        .run("MATCH (p:Person) WHERE p.age = 36 SET p.name = 'Ada'")
        .await;
    let second = server.ddl("POST", "Person", "name").await;
    assert_ne!(
        (second.index, second.generation),
        (first.index, first.generation)
    );
    server
        .job_reaches(second.job, WireIndexJobState::Online)
        .await;
    assert_eq!(
        server.indexes().await,
        [person_name(second, WireIndexState::Online)]
    );
    assert_eq!(server.job(first.job).await.state, WireIndexJobState::Failed);
}

#[tokio::test]
async fn only_committed_statements_add_schema_names_and_both_transports_list_the_same() {
    fn assert_names(schema: &WireSchemaResponse, labels: &[&str], types: &[&str], keys: &[&str]) {
        assert_eq!(schema.labels, labels);
        assert_eq!(schema.relationship_types, types);
        assert_eq!(schema.property_keys, keys);
    }

    async fn check(server: &Server, labels: &[&str], types: &[&str], keys: &[&str]) {
        assert_names(&server.schema().await, labels, types, keys);
        let grpc = server.grpc_schema().await;
        assert_eq!(grpc.labels, labels);
        assert_eq!(grpc.relationship_types, types);
        assert_eq!(grpc.property_keys, keys);
    }

    let store = Store::new("names");
    let server = Server::start(Database::create(store.path()).expect("create"));
    check(&server, &[], &[], &[]).await;
    server
        .run("CREATE (:Person {name: 'Ada'})-[:KNOWS]->(:Person {name: 'Grace'})")
        .await;
    check(&server, &["Person"], &["KNOWS"], &["name"]).await;

    server
        .rows("MATCH (n:Ghost)-[:HAUNTS]->(m) WHERE n.chill = 1 RETURN n")
        .await;
    // Fails after it has named a new property: Ada still has an edge.
    let (status, bytes) = server
        .query("MATCH (p:Person {name: 'Ada'}) SET p.unsaved = 1 DELETE p")
        .await;
    assert_ne!(status, StatusCode::OK);
    assert_eq!(error_code(&bytes), WireErrorCode::NodeHasEdges);
    let (status, _) = server.ddl_raw("DELETE", "Phantom", "nothing").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    check(&server, &["Person"], &["KNOWS"], &["name"]).await;

    server.ddl("POST", "Company", "founded").await;
    check(
        &server,
        &["Person", "Company"],
        &["KNOWS"],
        &["name", "founded"],
    )
    .await;
}

#[tokio::test]
async fn index_statements_over_grpc_change_what_the_http_admin_routes_show() {
    fn grpc_ack(outcome: &support::grpc::GrpcOutcome) -> Ack {
        assert_eq!(outcome.status, tonic::Code::Ok);
        match outcome.decode_one::<proto::RowBatch>().body {
            Some(proto::row_batch::Body::DdlResult(ddl)) => Ack {
                job: ddl.job_id,
                index: ddl.index_id,
                generation: ddl.generation,
                state: proto::proto_job_state_to_wire(
                    proto::IndexJobState::try_from(ddl.state).expect("job state"),
                )
                .expect("job state"),
            },
            other => panic!("expected a DdlResult, got {other:?}"),
        }
    }

    /// One error code over gRPC and over `POST /query`, and nothing changed by either.
    async fn refused_alike(server: &Server, statement: &str, code: WireErrorCode) {
        let listed = server.indexes().await;

        let outcome = server.grpc_run(statement).await;
        assert_ne!(outcome.status, tonic::Code::Ok, "{statement}");
        let detail = proto::ErrorDetail::decode(outcome.details.expect("error details"))
            .expect("decode ErrorDetail");
        let grpc = proto::ErrorCode::try_from(detail.code).expect("known code");
        assert_eq!(
            proto::proto_error_code_to_wire(grpc).expect("wire code"),
            code
        );

        let (status, bytes) = server.query(statement).await;
        assert_ne!(status, StatusCode::OK, "{statement}");
        assert_eq!(error_code(&bytes), code, "{statement}");

        assert_eq!(server.indexes().await, listed);
    }

    let store = Store::new("grpc");
    let server = Server::start(Database::create(store.path()).expect("create"));
    seed_people(&server).await;
    stop_scheduler(&server.db);

    let create = grpc_ack(&server.grpc_run("CREATE INDEX ON :Person(name)").await);
    assert_eq!(create.state, WireIndexJobState::Building);
    assert_eq!(
        server.indexes().await,
        [person_name(create, WireIndexState::Building)]
    );
    refused_alike(
        &server,
        "CREATE INDEX ON :Person(name)",
        WireErrorCode::IndexAlreadyExists,
    )
    .await;

    let drop = grpc_ack(&server.grpc_run("DROP INDEX ON :Person(name)").await);
    assert_eq!(drop.state, WireIndexJobState::Dropping);
    assert_eq!(server.indexes().await, []);
    assert_eq!(server.job(drop.job).await.kind, WireJobKind::Drop);
    refused_alike(
        &server,
        "DROP INDEX ON :Person(name)",
        WireErrorCode::IndexNotFound,
    )
    .await;
}

#[tokio::test]
async fn a_registration_that_fails_to_commit_is_listed_nowhere() {
    let store = Store::new("registration");
    let plan = grax_storage::FaultPlan::new();
    let storage =
        grax_storage::Database::create_with_fault_plan_for_test(store.path(), plan.clone())
            .expect("create");
    let server = Server::start(Database::from_storage_for_test(storage).expect("facade"));
    seed_people(&server).await;
    stop_scheduler(&server.db);
    let names = server.schema().await;

    plan.arm_next_commit_failure();
    let (status, _) = server.ddl_raw("POST", "Company", "founded").await;
    assert!(!status.is_success(), "{status}");
    assert_eq!(server.indexes().await, []);
    assert_eq!(server.schema().await, names);
    let (status, _) = server.send("GET", "/index-jobs/0", String::new()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let retry = server.ddl("POST", "Company", "founded").await;
    assert_eq!(retry.job, 0, "the failed registration took no job id");
    assert_eq!(server.indexes().await.len(), 1);
    assert_eq!(
        server.job(retry.job).await.state,
        WireIndexJobState::Building
    );
}
