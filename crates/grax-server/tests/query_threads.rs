//! That a plain read through the service folds on the threads the service was given, what
//! `EXPLAIN`, `PROFILE`, the query log and the metrics say of it, and that a split statement
//! fails, is cancelled and is shut down as one on its own thread is.

mod support;

use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::Router;
use prost::Message as _;
use tower::ServiceExt as _;

use grax::Database;
use grax_core::{PropMap, Value};
use grax_query::hooks;
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, QueryThreads, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    proto, to_json, WireCancelRequest, WireExecutionMode, WireFramingPreference, WireQueryHandle,
    WireRequest, WIRE_VERSION,
};
use support::grpc;

/// The least number of nodes a server's statement is split over.
const NODES: i64 = 100_000;
const GROUPED: &str = "MATCH (p:Person) RETURN p.group AS g, count(*) AS c ORDER BY g";
/// A chunk that a thread other than the statement's own comes to. Chunk 0 is the statement's.
const BESIDE: usize = 40;
/// Well under the time a held chunk lets go by itself.
const PROMPT: Duration = Duration::from_secs(15);

/// The fault at a chunk and the captured log are one to a process.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `text` with what follows each `before`, up to `after`, taken out: what one run differs in from
/// the next.
fn without(text: &str, before: &str, after: char) -> String {
    let mut parts = text.split(before);
    let mut kept = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        kept.push_str(before);
        kept.push_str(&part[part.find(after).unwrap_or(part.len())..]);
    }
    kept
}

/// The query log's lines so far, without their request ids and times.
fn query_log() -> Vec<String> {
    let log = log().0.lock().unwrap().clone();
    String::from_utf8(log)
        .unwrap()
        .lines()
        .filter(|line| line.contains("grax_query::querylog"))
        .map(|line| {
            line.split(' ')
                .filter(|field| {
                    !field.starts_with("request_id=") && !field.starts_with("duration_us=")
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

fn log() -> &'static Log {
    static LOG: OnceLock<Log> = OnceLock::new();
    LOG.get_or_init(|| {
        let log = Log::default();
        let writer = log.clone();
        tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .init();
        log
    })
}

struct Served {
    database: OwnedTemporaryDatabase<Database>,
    service: Arc<ExecutionService>,
    threads: Arc<QueryThreads>,
    app: Router,
    /// What the governor held before any statement.
    idle: usize,
    _cleanup: TemporaryCleanupAuthority,
}

impl Served {
    /// A service with three extra threads over `NODES` people.
    fn start(tag: &str) -> Self {
        log();
        hooks::clear();
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("query-threads-{tag}")).unwrap(),
        );
        let database = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
            .expect("create database");
        let write = database.handle().storage().begin_write().unwrap();
        let person = write.intern_label("Person").unwrap();
        let few = write.intern_label("Few").unwrap();
        let group = write.intern_propkey("group").unwrap();
        for i in 0..NODES {
            let mut props = PropMap::new();
            props.insert(group, Value::Int(i % 7));
            write.create_node(vec![person], props).unwrap();
        }
        write.create_node(vec![few], PropMap::new()).unwrap();
        write.commit().unwrap();

        // A held chunk's statement must outlast what a test does meanwhile.
        let config = ServerConfig {
            default_query_deadline: Duration::from_secs(120),
            ..ServerConfig::default()
        };
        let service =
            ExecutionService::start(database.handle().clone(), config).expect("start service");
        let idle = database.handle().governor().in_use();
        let threads = Arc::new(QueryThreads::new(4, 3));
        service.adopt_query_threads(Arc::clone(&threads)).unwrap();
        let app = router(Arc::clone(&service), 1 << 20);
        Self {
            database,
            service,
            threads,
            app,
            idle,
            _cleanup: cleanup,
        }
    }

    /// Nothing is left of the statements that ran.
    async fn at_rest(&self) {
        wait_until("the statements end", || {
            self.service.active_reads() == 0
                && self.threads.free() == 3
                && self.database.handle().governor().in_use() == self.idle
        })
        .await;
    }

    async fn metric(&self, series: &str) -> String {
        let (_, text) = get(&self.app, "/metrics").await;
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{series} ")))
            .unwrap_or_else(|| panic!("no {series} in {text}"))
            .to_owned()
    }

    fn close(self) {
        drop(self.app);
        drop(self.service);
        self.database.close().expect("close temporary database");
    }
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let until = Instant::now() + PROMPT;
    while !condition() {
        assert!(Instant::now() < until, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn get(app: &Router, path: &str) -> (StatusCode, String) {
    let request = Request::get(path)
        .header(header::HOST, "localhost")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

fn next_handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

/// The status and whole body of a statement over HTTP, its request id taken out.
async fn http(app: Router, handle: WireQueryHandle, statement: &'static str) -> (u16, String) {
    let body = to_json(&WireRequest {
        query_handle: handle,
        requested_deadline: None,
        statement: statement.to_owned(),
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
    let response = app.oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let id = response
        .headers()
        .get("x-request-id")
        .map(|id| id.to_str().unwrap().to_owned());
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    (status, id.map_or(body.clone(), |id| body.replace(&id, "")))
}

/// The gRPC status of a statement and the messages it gave.
async fn grpc_run(
    adapter: GrpcAdapter,
    handle: WireQueryHandle,
) -> (tonic::Code, String, Vec<proto::row_batch::Body>) {
    let request = proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: GROUPED.to_owned(),
        mode: proto::ExecutionMode::Read as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&handle)),
        ..Default::default()
    };
    let outcome = grpc::call(adapter, "Run", grpc::frame(&request.encode_to_vec()))
        .await
        .finish()
        .await;
    let messages = outcome
        .messages
        .into_iter()
        .filter_map(|message| proto::RowBatch::decode(message).expect("a row batch").body)
        .collect();
    let message = outcome.grpc_message.unwrap_or_default();
    (outcome.status, message, messages)
}

#[tokio::test]
async fn a_read_over_enough_nodes_is_split_and_says_so() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let served = Served::start("split");

    let (status, answer) = http(served.app.clone(), next_handle(), GROUPED).await;
    assert_eq!(status, 200);
    assert!(answer.contains("14285"), "{answer}");
    assert_eq!(served.threads.splits(), 1, "{answer}");
    served.at_rest().await;
    let logged = query_log();
    assert!(logged.last().unwrap().contains(" threads=4 "), "{logged:?}");

    let explain = "EXPLAIN MATCH (p:Person) RETURN p.group AS g, count(*) AS c ORDER BY g";
    let (_, plan) = http(served.app.clone(), next_handle(), explain).await;
    assert!(plan.contains("id ranges"), "{plan}");
    let profile = "PROFILE MATCH (p:Person) RETURN p.group AS g, count(*) AS c ORDER BY g";
    let (_, plan) = http(served.app.clone(), next_handle(), profile).await;
    assert!(plan.contains("not under PROFILE"), "{plan}");
    assert!(!plan.contains("id ranges"), "{plan}");
    let logged = query_log();
    assert!(logged.last().unwrap().contains(" threads=1 "), "{logged:?}");
    for unsplit in [
        "EXPLAIN MATCH (p:Few) RETURN count(p.group) AS c",
        "EXPLAIN MATCH (p:Person) RETURN p.group AS g",
        // Answered from the stored count.
        "EXPLAIN MATCH (p:Person) RETURN count(*) AS c",
    ] {
        let (status, plan) = http(served.app.clone(), next_handle(), unsplit).await;
        assert_eq!(status, 200, "{plan}");
        assert!(!plan.contains("split"), "{unsplit}: {plan}");
    }

    assert_eq!(served.threads.splits(), 1);
    assert_eq!(served.metric("store_query_extra_threads_in_use").await, "0");
    assert_eq!(
        served
            .metric("store_query_splits_without_threads_total")
            .await,
        "0"
    );
    served.at_rest().await;
    served.close();
}

#[tokio::test]
async fn a_panic_beside_the_statements_thread_is_the_same_as_one_on_it() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let served = Served::start("panic");
    let adapter = GrpcAdapter::new(Arc::clone(&served.service), GrpcConfig::default());

    let mut seen = Vec::new();
    // On the statement's own thread, then on one beside it.
    for at in [0, BESIDE] {
        let before = query_log().len();
        let fault = hooks::set(at, true);
        let over_http = http(served.app.clone(), next_handle(), GROUPED).await;
        assert!(fault.reached());
        served.at_rest().await;
        let fault = hooks::set(at, true);
        let over_grpc = grpc_run(adapter.clone(), next_handle()).await;
        assert!(fault.reached());
        served.at_rest().await;
        hooks::clear();

        let health = get(&served.app, "/health").await;
        let mut metrics = Vec::new();
        for series in [
            "store_query_extra_threads_in_use",
            "store_query_splits_without_threads_total",
            "store_service_state{state=\"ready\"}",
            "store_readiness{state=\"ready\"}",
        ] {
            let (_, text) = get(&served.app, "/metrics").await;
            metrics.extend(
                text.lines()
                    .filter(|line| line.starts_with(series))
                    .map(str::to_owned),
            );
        }
        let logged = query_log()[before..].to_vec();
        let over_grpc = (over_grpc.0, over_grpc.1, format!("{:?}", over_grpc.2));
        seen.push((
            (over_http.0, without(&over_http.1, "\"handle\":\"", '"')),
            (
                over_grpc.0,
                over_grpc.1,
                without(&over_grpc.2, "value: \"", '"'),
            ),
            (health.0, without(&health.1, "\"observed_age_ms\":", ',')),
            metrics,
            logged,
        ));
    }
    let [own, beside] = &seen[..] else {
        unreachable!()
    };
    assert_eq!(own, beside);
    let logged = &own.4;
    assert_eq!(logged.len(), 2, "{logged:?}");
    assert!(logged[0].contains("producer_panicked"), "{logged:?}");

    let (status, answer) = http(served.app.clone(), next_handle(), GROUPED).await;
    assert_eq!(status, 200);
    assert!(answer.contains("14285"), "{answer}");
    served.at_rest().await;
    drop(adapter);
    served.close();
}

/// Waits for the held chunk, and sees that its statement holds the extra threads.
async fn held(served: &Served, fault: &hooks::ChunkFault) {
    wait_until("the chunk is held", || fault.reached()).await;
    assert_eq!(served.threads.in_use(), 3);
    assert_eq!(served.metric("store_query_extra_threads_in_use").await, "3");
    hooks::clear();
}

#[tokio::test]
async fn a_split_statement_is_cancelled_by_its_id_and_by_its_client_leaving() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let served = Served::start("cancel");
    let adapter = GrpcAdapter::new(Arc::clone(&served.service), GrpcConfig::default());

    // HTTP, with a second statement that finds no threads while the first holds them.
    let fault = hooks::set(BESIDE, false);
    let handle = next_handle();
    let running = tokio::spawn(http(served.app.clone(), handle.clone(), GROUPED));
    held(&served, &fault).await;
    let (status, answer) = http(served.app.clone(), next_handle(), GROUPED).await;
    assert_eq!(status, 200);
    assert!(answer.contains("14285"), "{answer}");
    let logged = query_log();
    assert!(logged.last().unwrap().contains(" threads=1 "), "{logged:?}");
    assert_eq!(
        served
            .metric("store_query_splits_without_threads_total")
            .await,
        "1"
    );
    let cancel = to_json(&WireCancelRequest {
        format_version: WIRE_VERSION,
        handle,
        control: Default::default(),
    })
    .unwrap();
    let request = Request::post("/query/cancel")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(cancel))
        .unwrap();
    let response = served.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let (_, answer) = tokio::time::timeout(PROMPT, running)
        .await
        .unwrap()
        .unwrap();
    assert!(answer.contains("cancelled"), "{answer}");
    served.at_rest().await;
    let logged = query_log();
    let last = logged.last().unwrap();
    assert!(
        last.contains("error_kind") && last.contains(" threads=4 "),
        "{last}"
    );

    // gRPC.
    let fault = hooks::set(BESIDE, false);
    let handle = next_handle();
    let running = tokio::spawn(grpc_run(adapter.clone(), handle.clone()));
    held(&served, &fault).await;
    let cancel = proto::CancelRequest {
        format_version: WIRE_VERSION.0,
        handle: Some(proto::wire_query_handle_to_proto(&handle)),
        control: None,
    };
    let outcome = grpc::call_message(adapter.clone(), "Cancel", &cancel).await;
    assert_eq!(outcome.status, tonic::Code::Ok);
    let (code, message, messages) = tokio::time::timeout(PROMPT, running)
        .await
        .unwrap()
        .unwrap();
    let ended = format!("{code:?} {message} {messages:?}").to_lowercase();
    assert!(ended.contains("cancel"), "{ended}");
    served.at_rest().await;

    // The client leaves.
    let fault = hooks::set(BESIDE, false);
    let running = tokio::spawn(http(served.app.clone(), next_handle(), GROUPED));
    held(&served, &fault).await;
    running.abort();
    served.at_rest().await;

    drop(adapter);
    served.close();
}

#[tokio::test]
async fn a_shutdown_ends_a_held_split_statement_and_lets_go_of_the_store() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let served = Served::start("shutdown");
    let fault = hooks::set(BESIDE, false);
    let running = tokio::spawn(http(served.app.clone(), next_handle(), GROUPED));
    held(&served, &fault).await;

    let shutdown = grax_server::shutdown(Arc::clone(&served.service));
    tokio::time::timeout(PROMPT, shutdown)
        .await
        .expect("the shutdown ends")
        .unwrap();
    let (_, answer) = tokio::time::timeout(PROMPT, running)
        .await
        .unwrap()
        .unwrap();
    assert!(answer.contains("cancelled"), "{answer}");
    assert_eq!(served.threads.free(), 3);

    // Nothing of the service holds the database now.
    let Served {
        database,
        service,
        app,
        ..
    } = served;
    let storage = database.handle().storage().clone();
    drop((app, service, database));
    storage.close().expect("the store's lock is released");
}
