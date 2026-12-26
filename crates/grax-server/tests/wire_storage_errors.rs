//! What each transport answers when the store itself fails a request: an I/O error, data that cannot
//! be decoded, is damaged or disagrees with itself, and a counter at its limit, plus a request with
//! the wrong media type.
//! Each answer holds the code and its fixed message and nothing of the statement, the store's path
//! or the engine's own text, and each write that fails here leaves every stored row as it was. An
//! error of the engine's own commit leaves the outcome unknown instead: see `unknown_commit.rs`.

#[path = "support/grpc.rs"]
mod grpc;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use grax::Database;
use grax_core::{EdgeId, ErrorCode, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_storage::{FaultPlan, FaultStatusKind, StorageError};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_error_response, decode_index_list, decode_terminal_envelope, from_json, proto, to_json,
    WireCancelRequest, WireEffectiveDeadline, WireErrorCode, WireErrorResponse, WireExecutionMode,
    WireFramingPreference, WireIndexState, WireNdjsonRecord, WireQueryHandle, WireRequest,
    WireTerminalBody, WIRE_VERSION,
};
use prost::Message as _;
use tower::ServiceExt as _;

/// Every stored row, by column family.
type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// Sent inside failing statements and inside the injected engine text.
const MARKER: &str = "Zq7Marker";

/// Text of the engine, of its files and of a failure's own description.
const INTERNAL: [&str; 9] = [
    "rocksdb", "RocksDB", "IO error", "No space", "forced", ".sst", "checksum", "NodeId", "stat_",
];

#[derive(Clone, Copy)]
struct Expected {
    code: WireErrorCode,
    detail_code: proto::ErrorCode,
    message: &'static str,
    http: StatusCode,
    grpc: tonic::Code,
}

const IO_ERROR: Expected = Expected {
    code: WireErrorCode::IoError,
    detail_code: proto::ErrorCode::IoError,
    message: "The storage operation failed.",
    http: StatusCode::INTERNAL_SERVER_ERROR,
    grpc: tonic::Code::Unavailable,
};
const CODEC_ERROR: Expected = Expected {
    code: WireErrorCode::CodecError,
    detail_code: proto::ErrorCode::CodecError,
    message: "Stored data could not be encoded or decoded.",
    http: StatusCode::INTERNAL_SERVER_ERROR,
    grpc: tonic::Code::DataLoss,
};
const CORRUPTION: Expected = Expected {
    code: WireErrorCode::Corruption,
    detail_code: proto::ErrorCode::Corruption,
    message: "The database contains invalid or corrupted data.",
    http: StatusCode::INTERNAL_SERVER_ERROR,
    grpc: tonic::Code::DataLoss,
};
const CAPACITY_ERROR: Expected = Expected {
    code: WireErrorCode::CapacityError,
    detail_code: proto::ErrorCode::CapacityError,
    message: "A persistent identifier or counter reached capacity.",
    http: StatusCode::INTERNAL_SERVER_ERROR,
    grpc: tonic::Code::ResourceExhausted,
};

/// The deadline of a request that asks for none: the server's default.
const DEADLINE_MS: u64 = 30_000;

/// What has reached the client when a statement fails.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// Nothing: a terminal or one terminal record over HTTP, a failed status over gRPC.
    Nothing,
    /// The column names: over a stream the header comes before the terminal record, and gRPC
    /// answers `OK` with the error inside the stream.
    Columns,
}

/// The ids of what the store is seeded with: an `Item` with a `name`, linked to a `Hub`.
struct Ids {
    item: LabelId,
    name: PropKeyId,
    links: RelTypeId,
    hub: NodeId,
    edge: EdgeId,
}

/// A store that is seeded, indexed and closed, ready to be tampered with and served.
struct Seeded {
    path: PathBuf,
    ids: Ids,
    authority: TemporaryCleanupAuthority,
}

struct Served {
    service: Arc<ExecutionService>,
    app: axum::Router,
    database: Database,
    plan: FaultPlan,
    path: PathBuf,
    ids: Ids,
    _authority: TemporaryCleanupAuthority,
}

impl Seeded {
    async fn new(label: &str) -> Seeded {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(label).unwrap());
        let path = authority.path().unwrap().to_owned();
        let storage = grax_storage::Database::create(&path).unwrap();
        let write = storage.begin_write().unwrap();
        let item = write.intern_label("Item").unwrap();
        let hub_label = write.intern_label("Hub").unwrap();
        let name = write.intern_propkey("name").unwrap();
        let links = write.intern_reltype("LINKS").unwrap();
        let mut props = PropMap::new();
        props.insert(name, Value::Str("a".into()));
        let from = write.create_node(vec![item], props).unwrap();
        let hub = write.create_node(vec![hub_label], PropMap::new()).unwrap();
        let edge = write.create_edge(from, hub, links, PropMap::new()).unwrap();
        write.commit().unwrap();
        let ids = Ids {
            item,
            name,
            links,
            hub,
            edge,
        };
        let seeded = Seeded {
            path,
            ids,
            authority,
        };
        let database = Database::from_storage_for_test(storage).unwrap();
        let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
        let app = router(Arc::clone(&service), 1 << 20);
        let (status, body) = query(&app, "CREATE INDEX ON :Item(name)", handle(), false).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        wait_for_index(&app).await;
        drop((app, service));
        seeded
    }

    fn serve(self) -> Served {
        let plan = FaultPlan::new();
        let storage = open_when_free(|| {
            grax_storage::Database::open_with_fault_plan_for_test(&self.path, plan.clone())
        });
        self.served(storage, plan)
    }

    fn served(self, storage: grax_storage::Database, plan: FaultPlan) -> Served {
        let database = Database::from_storage_for_test(storage).unwrap();
        let service = ExecutionService::start(database.clone(), ServerConfig::default()).unwrap();
        let app = router(Arc::clone(&service), 1 << 20);
        Served {
            service,
            app,
            database,
            plan,
            path: self.path,
            ids: self.ids,
            _authority: self.authority,
        }
    }
}

/// Opens a store once a stopped service's threads, which may hold it a moment longer, let go.
fn open_when_free(
    open: impl Fn() -> Result<grax_storage::Database, StorageError>,
) -> grax_storage::Database {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match open() {
            Ok(storage) => return storage,
            Err(error) => assert!(
                error.code() == ErrorCode::DatabaseBusy && Instant::now() < deadline,
                "open: {error:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

async fn wait_for_index(app: &axum::Router) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (status, body) = send(app, "GET", "/indexes", None, String::new()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let list = decode_index_list(body.as_bytes()).unwrap();
        let states: Vec<_> = list.indexes.iter().map(|index| index.state).collect();
        if states == [WireIndexState::Online] {
            return;
        }
        assert!(Instant::now() < deadline, "the index stayed {states:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

async fn send(
    app: &axum::Router,
    method: &str,
    uri: &str,
    media_type: Option<&str>,
    body: String,
) -> (StatusCode, String) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "localhost");
    if let Some(media_type) = media_type {
        request = request.header(header::CONTENT_TYPE, media_type);
    }
    let response = app.clone().oneshot(request.body(Body::from(body)).unwrap());
    let response = response.await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

fn run_request(statement: &str, handle: WireQueryHandle, stream: bool) -> String {
    to_json(&WireRequest {
        query_handle: handle,
        requested_deadline: None,
        statement: statement.to_owned(),
        params: BTreeMap::new(),
        mode: WireExecutionMode::Auto,
        framing: if stream {
            WireFramingPreference::Ndjson
        } else {
            WireFramingPreference::Json
        },
        format_version: WIRE_VERSION,
    })
    .unwrap()
}

async fn query(
    app: &axum::Router,
    statement: &str,
    handle: WireQueryHandle,
    stream: bool,
) -> (StatusCode, String) {
    let body = run_request(statement, handle, stream);
    send(app, "POST", "/query", Some("application/json"), body).await
}

impl Served {
    fn rows(&self) -> Rows {
        self.database.storage().store_rows_for_test().unwrap()
    }

    fn assert_redacted(&self, what: &str, answer: &[u8]) {
        let answer = String::from_utf8_lossy(answer);
        let path = self.path.to_string_lossy();
        for secret in INTERNAL
            .into_iter()
            .chain([MARKER, path.as_ref(), "MATCH", "CREATE"])
        {
            assert!(!answer.contains(secret), "{what}: {secret} in {answer}");
        }
    }

    /// The one answer of a statement that fails while it runs, as JSON or as a stream.
    async fn assert_http(&self, statement: &str, stream: bool, sent: Sent, expected: Expected) {
        let what = format!("HTTP stream={stream}: {statement}");
        let handle = handle();
        let (status, body) = query(&self.app, statement, handle.clone(), stream).await;
        assert_eq!(status, expected.http, "{what}: {body}");
        self.assert_redacted(&what, body.as_bytes());
        let terminal = if stream {
            let mut records: Vec<WireNdjsonRecord> = body
                .lines()
                .map(|line| from_json(line).unwrap_or_else(|e| panic!("{what}: {e:?}: {body}")))
                .collect();
            let Some(WireNdjsonRecord::Terminal(terminal)) = records.pop() else {
                panic!("{what}: no terminal record: {body}");
            };
            match sent {
                Sent::Nothing => assert!(records.is_empty(), "{what}: {body}"),
                Sent::Columns => assert!(
                    matches!(records[..], [WireNdjsonRecord::Header(_)]),
                    "{what}: {body}"
                ),
            }
            terminal
        } else {
            decode_terminal_envelope(body.as_bytes())
                .unwrap_or_else(|e| panic!("{what}: {e:?}: {body}"))
        };
        assert_eq!(terminal.format_version, WIRE_VERSION, "{what}");
        assert_eq!(terminal.handle, Some(handle), "{what}");
        let deadline = WireEffectiveDeadline {
            timeout_ms: DEADLINE_MS,
            clamped: false,
        };
        assert_eq!(terminal.effective_deadline, Some(deadline), "{what}");
        assert_eq!(
            terminal.body,
            WireTerminalBody::Error {
                code: expected.code,
                message: expected.message.to_owned(),
            },
            "{what}"
        );
    }

    async fn call<M: prost::Message>(&self, method: &str, request: &M) -> grpc::GrpcOutcome {
        let adapter = GrpcAdapter::new(Arc::clone(&self.service), GrpcConfig::default());
        grpc::call_message_with_header(adapter, method, request, "host", "localhost").await
    }

    /// A failure carried by the gRPC status.
    fn assert_status(&self, what: &str, outcome: &grpc::GrpcOutcome, expected: Expected) {
        assert_eq!(outcome.status, expected.grpc, "{what}");
        assert_eq!(
            outcome.grpc_message.as_deref(),
            Some(expected.message),
            "{what}"
        );
        assert!(outcome.messages.is_empty(), "{what}");
        assert!(outcome.request_id.is_some(), "{what}");
        let details = outcome.details.clone().expect("details");
        self.assert_redacted(what, &details);
        assert_eq!(
            proto::ErrorDetail::decode(details).unwrap(),
            proto::ErrorDetail {
                format_version: WIRE_VERSION.0,
                code: expected.detail_code as i32,
                message: expected.message.to_owned(),
                partial_plan: None,
            },
            "{what}"
        );
    }

    async fn assert_grpc(&self, statement: &str, sent: Sent, expected: Expected) {
        let what = format!("gRPC: {statement}");
        let handle = proto::wire_query_handle_to_proto(&handle());
        let request = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            mode: proto::ExecutionMode::Auto as i32,
            query_handle: Some(handle.clone()),
            ..Default::default()
        };
        let outcome = self.call("Run", &request).await;
        if sent == Sent::Nothing {
            self.assert_status(&what, &outcome, expected);
            return;
        }
        assert_eq!(outcome.status, tonic::Code::Ok, "{what}");
        assert!(outcome.request_id.is_some(), "{what}");
        for message in &outcome.messages {
            self.assert_redacted(&what, message);
        }
        let mut batches = outcome.decode_all::<proto::RowBatch>();
        assert_eq!(batches.len(), 2, "{what}: {batches:?}");
        let Some(proto::row_batch::Body::Terminal(terminal)) = batches.pop().unwrap().body else {
            panic!("{what}: no terminal");
        };
        assert!(
            matches!(batches[0].body, Some(proto::row_batch::Body::Header(_))),
            "{what}"
        );
        assert_eq!(terminal.format_version, WIRE_VERSION.0, "{what}");
        assert_eq!(terminal.handle, Some(handle), "{what}");
        let deadline = terminal.effective_deadline.expect("a deadline");
        assert_eq!(
            (deadline.timeout_ms, deadline.clamped),
            (DEADLINE_MS, false),
            "{what}"
        );
        let Some(proto::terminal_envelope::Body::Error(error)) = terminal.body else {
            panic!("{what}: not an error terminal");
        };
        assert_eq!(
            (error.code, error.message.as_str()),
            (expected.detail_code as i32, expected.message),
            "{what}"
        );
    }

    /// Both transports, both HTTP framings.
    async fn assert_everywhere(&self, statement: &str, sent: Sent, expected: Expected) {
        self.assert_http(statement, false, sent, expected).await;
        self.assert_http(statement, true, sent, expected).await;
        self.assert_grpc(statement, sent, expected).await;
    }

    /// `GET /schema` and the `Schema` call.
    async fn assert_schema(&self, expected: Expected) {
        let (status, body) = send(&self.app, "GET", "/schema", None, String::new()).await;
        assert_eq!(status, expected.http, "{body}");
        self.assert_redacted("HTTP schema", body.as_bytes());
        let document = WireErrorResponse {
            format_version: WIRE_VERSION,
            code: expected.code,
            message: expected.message.to_owned(),
            partial_plan: None,
        };
        assert_eq!(decode_error_response(body.as_bytes()), Ok(document));
        let request = proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        };
        let outcome = self.call("Schema", &request).await;
        self.assert_status("gRPC schema", &outcome, expected);
    }

    async fn assert_still_serves(&self) {
        let (status, body) = send(&self.app, "GET", "/health", None, String::new()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let request = proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        };
        let outcome = self.call("Health", &request).await;
        assert_eq!(outcome.status, tonic::Code::Ok);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_failing_read_of_the_store_is_an_io_error_and_writes_nothing() {
    let served = Seeded::new("fault-read").await.serve();
    let before = served.rows();
    let statements = [
        format!("MATCH (n) WHERE '{MARKER}' <> '' RETURN n"),
        format!("MATCH (n:Item) SET n.name = '{MARKER}'"),
        format!("CREATE (:Item {{name: '{MARKER}'}})"),
        "MATCH (n:Item) DETACH DELETE n".to_owned(),
        format!("CREATE INDEX ON :Item({MARKER})"),
        "DROP INDEX ON :Item(name)".to_owned(),
    ];
    served.database.storage().force_read_failures_for_test(true);
    for statement in &statements {
        served
            .assert_everywhere(statement, Sent::Nothing, IO_ERROR)
            .await;
    }
    served.assert_schema(IO_ERROR).await;
    served
        .database
        .storage()
        .force_read_failures_for_test(false);

    assert_eq!(served.rows(), before);
    served.assert_still_serves().await;
    // The index is part of what is compared.
    assert!(before
        .iter()
        .any(|(family, rows)| *family == "prop_index" && !rows.is_empty()));
    assert_writes_on_a_sound_store(&statements[1..]).await;
}

/// The failure is injected before the engine's commit is called. It stops the store taking writes,
/// so each case has its own store.
#[tokio::test(flavor = "current_thread")]
async fn a_failure_ahead_of_the_engines_commit_answers_its_code_and_writes_nothing() {
    let statement = format!("CREATE (:Item {{name: '{MARKER}'}})");
    assert_writes_on_a_sound_store(std::slice::from_ref(&statement)).await;
    for (kind, text, expected) in [
        (
            FaultStatusKind::Io,
            "IO error: No space left on device",
            IO_ERROR,
        ),
        (FaultStatusKind::Corruption, "Corruption", CORRUPTION),
    ] {
        for transport in ["json", "stream", "grpc"] {
            let served = Seeded::new("fault-commit").await.serve();
            let before = served.rows();
            served
                .plan
                .arm_next_commit_failure_with_status(kind, format!("{text}: {MARKER}"));
            match transport {
                "grpc" => {
                    served
                        .assert_grpc(&statement, Sent::Nothing, expected)
                        .await
                }
                _ => {
                    let stream = transport == "stream";
                    served
                        .assert_http(&statement, stream, Sent::Nothing, expected)
                        .await;
                }
            }
            assert_eq!(served.rows(), before, "{transport}");
            served.assert_still_serves().await;
        }
    }
}

/// Each of these writes changes a store that nothing is wrong with, so a store it left as it was
/// is a store it was kept from changing.
async fn assert_writes_on_a_sound_store(statements: &[String]) {
    for statement in statements {
        let served = Seeded::new("fault-sound").await.serve();
        let before = served.rows();
        let (status, body) = query(&served.app, statement, handle(), false).await;
        assert_eq!(status, StatusCode::OK, "{statement}: {body}");
        assert_ne!(served.rows(), before, "{statement}");
    }
}

/// The names of the live table files of `family`.
fn table_files(storage: &grax_storage::Database, family: &str) -> Vec<String> {
    let files = storage.live_table_files_for_test().unwrap().into_iter();
    let files = files.filter(|file| file.family == family);
    files.map(|file| file.name).collect()
}

/// A served store whose `family` table files had a byte flipped while it was closed.
///
/// Soon after an ordinary open the engine rewrites flushed tables on its own, which would replace a
/// file under the test, or copy its blocks out before they are damaged. So no open from the flush on
/// compacts, and the damage is done before anything can read the files.
async fn damaged(label: &str, family: &str) -> Served {
    let seeded = Seeded::new(label).await;
    let open = || grax_storage::Database::open_uncompacted_for_test(&seeded.path, true);
    let storage = open_when_free(open);
    storage.flush_for_test().unwrap();
    let files = table_files(&storage, family);
    drop(storage);
    assert!(!files.is_empty(), "no table file of {family}");
    for name in &files {
        let path = seeded.path.join(name.trim_start_matches('/'));
        let mut contents = std::fs::read(&path).unwrap();
        contents[10] ^= 0xFF;
        std::fs::write(&path, contents).unwrap();
    }
    let storage = open_when_free(open);
    assert_eq!(table_files(&storage, family), files);
    seeded.served(storage, FaultPlan::new())
}

#[tokio::test(flavor = "current_thread")]
async fn a_damaged_table_is_corruption() {
    // The label names, which a schema listing reads.
    let served = damaged("fault-damaged-names", "label_rev").await;
    served.assert_schema(CORRUPTION).await;
    served.assert_still_serves().await;

    // The nodes, which a match reads after its column names are out.
    let served = damaged("fault-damaged-nodes", "nodes").await;
    let statement = format!("MATCH (n) WHERE '{MARKER}' <> '' RETURN n");
    served
        .assert_everywhere(&statement, Sent::Columns, CORRUPTION)
        .await;
    served.assert_still_serves().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_row_that_cannot_be_decoded_is_a_codec_error() {
    let seeded = Seeded::new("fault-node-row").await;
    grax_storage::Database::plant_malformed_node_key_for_test(&seeded.path).unwrap();
    let served = seeded.serve();
    let before = served.rows();
    let read = format!("MATCH (n) WHERE '{MARKER}' <> '' RETURN n");
    served
        .assert_everywhere(&read, Sent::Columns, CODEC_ERROR)
        .await;
    let write = format!("MATCH (n) SET n.name = '{MARKER}'");
    served
        .assert_everywhere(&write, Sent::Nothing, CODEC_ERROR)
        .await;
    assert_eq!(served.rows(), before);
    served.assert_still_serves().await;
    assert_writes_on_a_sound_store(&[write]).await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_index_definition_that_cannot_be_decoded_fails_a_write_whole() {
    let seeded = Seeded::new("fault-index-definition").await;
    let (item, name) = (seeded.ids.item, seeded.ids.name);
    grax_storage::Database::plant_malformed_index_definition_for_test(&seeded.path, item, name)
        .unwrap();
    let served = seeded.serve();
    let before = served.rows();
    let statements = [
        format!("MATCH (n:Item) SET n.name = '{MARKER}'"),
        "MATCH (n:Item) REMOVE n.name".to_owned(),
        format!("CREATE (:Hub), (:Item {{name: '{MARKER}'}})"),
    ];
    for statement in &statements {
        served
            .assert_everywhere(statement, Sent::Nothing, CODEC_ERROR)
            .await;
        assert_eq!(served.rows(), before, "{statement}");
    }
    served.assert_still_serves().await;
    assert_writes_on_a_sound_store(&statements).await;
}

/// A row of the hub's that names its incoming relationship as an outgoing one outlives the
/// relationship, so the hub still looks connected once the delete has removed it. The store
/// disagrees with itself, and no other statement would help.
#[tokio::test(flavor = "current_thread")]
async fn a_leftover_relationship_row_fails_a_detach_delete_whole() {
    let served = Seeded::new("fault-stray-row").await.serve();
    let (hub, links, edge) = (served.ids.hub, served.ids.links, served.ids.edge);
    served
        .database
        .storage()
        .plant_stray_adjacency_for_test(hub, links, edge)
        .unwrap();
    let before = served.rows();
    let statement = format!("MATCH (n:Hub) WHERE '{MARKER}' <> '' DETACH DELETE n");
    served
        .assert_everywhere(&statement, Sent::Nothing, CORRUPTION)
        .await;
    assert_eq!(served.rows(), before);
    served.assert_still_serves().await;
    // Damage that a check of Grax's own finds does not stop later writes.
    let (status, body) = query(&served.app, "CREATE (:Hub)", handle(), false).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_ne!(served.rows(), before);
    assert_writes_on_a_sound_store(&[statement]).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_full_counter_is_a_capacity_error_and_writes_nothing() {
    let served = Seeded::new("fault-counter").await.serve();
    served
        .database
        .storage()
        .plant_reltype_count_for_test(served.ids.links, u64::MAX)
        .unwrap();
    let before = served.rows();
    let statement = format!("MATCH (n:Hub) CREATE (n)-[:LINKS {{m: '{MARKER}'}}]->(n)");
    served
        .assert_everywhere(&statement, Sent::Nothing, CAPACITY_ERROR)
        .await;
    assert_eq!(served.rows(), before);
    served.assert_still_serves().await;
    assert_writes_on_a_sound_store(&[statement]).await;
}

/// HTTP only: the gRPC service has no media-type refusal of its own.
#[tokio::test(flavor = "current_thread")]
async fn a_request_that_does_not_say_it_is_json_is_refused_and_changes_nothing() {
    let served = Seeded::new("fault-media-type").await.serve();
    let before = served.rows();
    let statement = run_request(&format!("CREATE (:{MARKER})"), handle(), false);
    let index = format!(
        r#"{{"label":"{MARKER}","property":"p","format_version":{}}}"#,
        WIRE_VERSION.0
    );
    let drop = format!(
        r#"{{"label":"Item","property":"name","format_version":{}}}"#,
        WIRE_VERSION.0
    );
    let cancel = to_json(&WireCancelRequest {
        format_version: WIRE_VERSION,
        handle: handle(),
        control: Default::default(),
    })
    .unwrap();
    let document = WireErrorResponse {
        format_version: WIRE_VERSION,
        code: WireErrorCode::InvalidArgument,
        message: "The operation received an invalid argument.".to_owned(),
        partial_plan: None,
    };
    for (method, uri, body) in [
        ("POST", "/query", &statement),
        ("POST", "/indexes", &index),
        ("DELETE", "/indexes", &drop),
        ("POST", "/query/cancel", &cancel),
    ] {
        for media_type in [None, Some("text/plain")] {
            let what = format!("{method} {uri} {media_type:?}");
            let (status, answer) = send(&served.app, method, uri, media_type, body.clone()).await;
            assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{what}");
            served.assert_redacted(&what, answer.as_bytes());
            let decoded = decode_error_response(answer.as_bytes());
            assert_eq!(decoded.as_ref(), Ok(&document), "{what}: {answer}");
        }
    }
    assert_eq!(served.rows(), before);
    // The same requests change the store once they say what they are.
    for (method, uri, body) in [
        ("POST", "/query", statement),
        ("DELETE", "/indexes", drop),
        ("POST", "/indexes", index),
    ] {
        let changed = served.rows();
        let (status, answer) = send(&served.app, method, uri, Some("application/json"), body).await;
        assert!(status.is_success(), "{method} {uri}: {status} {answer}");
        assert_ne!(served.rows(), changed, "{method} {uri}");
    }
    // The cancel names no running query: the control refuses it, after the body was accepted.
    let json = Some("application/json");
    let (status, answer) = send(&served.app, "POST", "/query/cancel", json, cancel).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
    assert_eq!(decode_error_response(answer.as_bytes()), Ok(document));
}
