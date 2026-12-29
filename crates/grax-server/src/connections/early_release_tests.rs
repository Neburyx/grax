//! What a request cut off before its answer leaves behind. A request the server is still working on
//! has nothing to write, so no limit on writing fails its connection: only its client leaving cuts it
//! off. Every route with a body (`/query`, `/query/cancel`, `/indexes`, `/admin/*`) collects it with
//! `collect_request_body`, so `/query` stands for all of them.

#![cfg(test)]

use std::sync::atomic::AtomicUsize;

use grax_wire::WireCell;

use super::*;
use crate::writer::Latch;

/// Opens the latch when dropped, so that a failed test does not leave the writer held.
struct OpenOnDrop(Arc<Latch>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// One write over HTTP/2, with a query handle of its own.
async fn send_write(listener: &Listener, grpc: bool, statement: &str, handle: u8) -> Client {
    send_statement(listener, grpc, statement, handle, None).await
}

/// One statement in write mode, from a client that takes `room` bytes of an answer.
async fn send_statement(
    listener: &Listener,
    grpc: bool,
    statement: &str,
    handle: u8,
    room: Option<u32>,
) -> Client {
    let handle = WireQueryHandle::from_bytes([handle; 16]);
    let (path, content_type, body) = if grpc {
        let message = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            mode: proto::ExecutionMode::Write as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(&handle)),
            ..Default::default()
        }
        .encode_to_vec();
        let mut framed = vec![0];
        framed.extend(u32::try_from(message.len()).unwrap().to_be_bytes());
        framed.extend(message);
        ("/grax.v1.Grax/Run", "application/grpc", framed)
    } else {
        let request = WireRequest {
            query_handle: handle,
            requested_deadline: None,
            statement: statement.to_owned(),
            params: std::collections::BTreeMap::<String, WireCell>::new(),
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let body = to_json(&request).expect("encode request");
        ("/query", "application/json", body.into_bytes())
    };
    send_with(listener.bound_addr(), path, content_type, body, room).await
}

/// A write, or an index statement, still waiting for the writer is not run once its client has left.
#[tokio::test]
async fn a_statement_still_queued_when_its_client_leaves_is_not_run() {
    let db = TemporaryDatabase::create("queued");
    let database = db.handle();
    let (arrived, arrivals) = mpsc::channel();
    let writer = Arc::new(Latch::new(arrived));
    let sent = Arc::new(AtomicUsize::new(0));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&writer)),
        try_send_invocations: Some(Arc::clone(&sent)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        database.clone(),
        ServerConfig::default(),
        TestHook::default(),
        hook,
    )
    .expect("service starts");
    // Declared after the service, so it opens before the service's drop joins the writer.
    let _open = OpenOnDrop(Arc::clone(&writer));
    let connections = Connections::new(4);
    let (http, grpc) = both(&service, &connections).await;

    let mut first = send_write(&http, false, "CREATE INDEX ON :Kept(v)", 1).await;
    until("the writer is held", || arrivals.try_recv().is_ok()).await;

    let create = "CREATE (:Dropped)";
    let index = "CREATE INDEX ON :Dropped(v)";
    let cases = [
        (false, create),
        (true, create),
        (false, index),
        (true, index),
    ];
    for (case, (over_grpc, statement)) in cases.into_iter().enumerate() {
        let listener = if over_grpc { &grpc } else { &http };
        let handle = 2 + case as u8;
        let client = send_write(listener, over_grpc, statement, handle).await;
        let queued = case + 2;
        until("it is queued", || sent.load(Ordering::SeqCst) == queued).await;
        drop(client);
        until("its slot is given back", || connections.open() == 1).await;
    }
    // `/index-jobs` only reads, so it puts nothing in the writer's queue.
    for (case, (method, label)) in [("POST", "Dropped"), ("DELETE", "Kept")]
        .into_iter()
        .enumerate()
    {
        let version = WIRE_VERSION.0;
        let body = format!(r#"{{"format_version":{version},"label":"{label}","property":"v"}}"#);
        let mut socket = connect(&http).await;
        let request = http1(method, "/indexes", &body, body.len());
        socket.write_all(request.as_bytes()).await.expect("sent");
        let queued = case + 6;
        until("it is queued", || sent.load(Ordering::SeqCst) == queued).await;
        drop(socket);
        until("its slot is given back", || connections.open() == 1).await;
    }
    writer.open();
    assert_eq!(first.answer().await.0, 200);
    // The writer takes its jobs in order, so those before this one are done with when it answers.
    let mut last = send_write(&http, false, "CREATE (:Kept)", 100).await;
    assert_eq!(last.answer().await.0, 200);

    assert_eq!(database.storage().node_count().expect("count"), 1);
    let indexes = database.indexes().expect("indexes");
    let labels: Vec<_> = indexes.value().iter().map(|index| &index.label).collect();
    assert_eq!(labels, ["Kept"], "a queued index statement ran");
    drop(indexes);
    assert_eq!(service.query_registry_counts_for_test().0, 0);
    drop((first, last, database));
    stop(service, (http, grpc)).await;
    drop(db);
}

fn http1(method: &str, path: &str, body: &str, length: usize) -> String {
    format!(
        "{method} {path} HTTP/1.1\r\nhost: localhost\r\nContent-Type: application/json\r\n\
         content-length: {length}\r\n\r\n{body}"
    )
}

#[tokio::test]
async fn a_client_that_leaves_halfway_through_its_body_leaves_nothing_behind() {
    let db = TemporaryDatabase::create("half-body");
    let database = db.handle();
    let service =
        ExecutionService::start(database.clone(), ServerConfig::default()).expect("service starts");
    let connections = Connections::new(4);
    let (http, grpc) = both(&service, &connections).await;
    let held = service.reserved_bytes();
    let body = query().replace("RETURN 1 AS n", "CREATE (:Dropped)");
    let half = &body[..body.len() / 2];

    let mut socket = connect(&http).await;
    let request = http1("POST", "/query", half, body.len());
    socket.write_all(request.as_bytes()).await.expect("sent");
    until("the body is awaited", || connections.calls() == 1).await;
    drop(socket);
    until("the slot is given back", || connections.open() == 0).await;

    let (sender, connection) = bounded(h2::client::handshake(connect(&http).await))
        .await
        .expect("h2");
    let connection = tokio::spawn(connection);
    let request = axum::http::Request::post("http://localhost/query")
        .header("content-type", "application/json")
        .body(())
        .expect("a request");
    let mut sender = bounded(sender.ready()).await.expect("the connection");
    let (_response, mut sent) = sender.send_request(request, false).expect("a request");
    sent.send_data(Bytes::from(half.to_owned()), false)
        .expect("half");
    until("the body is awaited", || connections.calls() == 1).await;
    connection.abort();
    until("the slot is given back", || connections.open() == 0).await;
    assert_eq!(service.query_registry_counts_for_test().0, 0);
    assert_eq!(service.reserved_bytes(), held);
    assert_eq!(database.storage().node_count().expect("count"), 0);
    drop(database);
    stop(service, (http, grpc)).await;
    drop(db);
}

/// A client that grants no room: the connection is failed once nothing has moved for the limit. A
/// write has committed by then, and nothing of either request is left held.
#[tokio::test]
async fn an_answer_that_is_not_taken_is_given_up_with_all_it_holds() {
    let db = TemporaryDatabase::create("not-taken");
    let database = db.handle();
    let config = ServerConfig {
        slow_client_timeout: Duration::from_millis(200),
        ..ServerConfig::default()
    };
    let service = ExecutionService::start(database.clone(), config).expect("service starts");
    let connections = Connections::new(4);
    let (http, grpc) = both(&service, &connections).await;

    let cases = [
        (&http, false, "CREATE (n:Kept) RETURN 1 AS n"),
        (&grpc, true, "CREATE (n:Kept) RETURN 1 AS n"),
        (&grpc, true, "UNWIND [1, 2, 3] AS n RETURN n"),
    ];
    for (case, (listener, over_grpc, statement)) in cases.into_iter().enumerate() {
        let handle = 1 + case as u8;
        let mut client = send_statement(listener, over_grpc, statement, handle, Some(0)).await;
        // The head of a success arrives, with no room for any of what follows it.
        let head = bounded(&mut client.response).await.expect("a head");
        assert_eq!(head.status(), 200);
        assert_eq!(head.headers().get("grpc-status"), None);
        bounded(&mut client.connection).await.expect("closed");
        until("the slot is given back", || connections.open() == 0).await;
        until("nothing is registered", || {
            service.query_registry_counts_for_test().0 == 0
                && service.active_reads() == 0
                && service.active_writes() == 0
        })
        .await;
    }
    assert_eq!(database.storage().node_count().expect("count"), 2);
    drop(database);
    stop(service, (http, grpc)).await;
    drop(db);
}
