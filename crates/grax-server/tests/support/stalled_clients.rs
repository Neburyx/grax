//! Plain-socket HTTP and gRPC clients that can stop taking a response, or take it slowly.

#![allow(dead_code)]

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use prost::Message as _;

use grax::Database;
use grax_core::{PropMap, Value};
use grax_wire::{
    from_json, proto, to_json, WireExecutionMode, WireFramingPreference, WireNdjsonRecord,
    WireQueryHandle, WireRequest, WireTerminalBody, WIRE_VERSION,
};

/// With `BLOB` bytes a row, far more than the socket buffers and the flow-control windows between
/// the server and a client hold.
pub const ROWS: i64 = 4_000;
pub const BLOB: usize = 8 * 1024;
pub const SCAN: &str = "MATCH (p:Person) RETURN p.blob AS blob";

/// Only a hang reaches it.
pub const PATIENT: Duration = Duration::from_secs(30);

pub fn seed(db: &Database, rows: i64) {
    let write = db.storage().begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let seq = write.intern_propkey("seq").unwrap();
    let blob = write.intern_propkey("blob").unwrap();
    for i in 0..rows {
        let mut props = PropMap::new();
        props.insert(seq, Value::Int(i));
        props.insert(blob, Value::Str("x".repeat(BLOB)));
        write.create_node(vec![person], props).unwrap();
    }
    write.commit().unwrap();
}

pub async fn wait_until(bound: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + bound;
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

pub fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, PATIENT).expect("connect");
    stream.set_read_timeout(Some(PATIENT)).unwrap();
    stream
}

/// A handle of its own for each request: a server refuses one it has already seen.
pub fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

/// Some bytes, or none once the server has closed or reset the connection. A server that sends
/// nothing and does neither fails the test.
pub fn read_some(stream: &mut TcpStream, into: &mut [u8]) -> usize {
    match stream.read(into) {
        Ok(read) => read,
        Err(error) if error.kind() == ErrorKind::ConnectionReset => 0,
        Err(error) => panic!("the client got no end: {error}"),
    }
}

// ---- HTTP -------------------------------------------------------------------------------------

fn query_body(statement: &str, framing: WireFramingPreference) -> String {
    to_json(&WireRequest {
        query_handle: handle(),
        requested_deadline: None,
        statement: statement.to_owned(),
        params: Default::default(),
        mode: WireExecutionMode::Read,
        framing,
        format_version: WIRE_VERSION,
    })
    .unwrap()
}

pub fn send_http(address: SocketAddr, framing: WireFramingPreference) -> TcpStream {
    let body = query_body(SCAN, framing);
    let mut stream = connect(address);
    write!(
        stream,
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    stream
}

/// Read slowly at this many bytes a second for this long, then as fast as it comes.
pub type Pace = Option<(usize, Duration)>;

pub fn keep_pace(pace: Pace, began: Instant, read: usize) {
    if let Some((rate, slow_for)) = pace {
        if began.elapsed() < slow_for {
            std::thread::sleep(Duration::from_secs_f64(read as f64 / rate as f64));
        }
    }
}

pub fn read_to_close(stream: &mut TcpStream, pace: Pace) -> Vec<u8> {
    let mut response = Vec::new();
    let mut chunk = [0; 16 * 1024];
    let began = Instant::now();
    loop {
        match read_some(stream, &mut chunk) {
            0 => return response,
            read => {
                response.extend_from_slice(&chunk[..read]);
                keep_pace(pace, began, read);
            }
        }
    }
}

/// The terminal record of the response, or nothing if the body was cut short.
pub fn read_http(stream: &mut TcpStream, pace: Pace) -> Option<WireTerminalBody> {
    let response = read_to_close(stream, pace);
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "the stream never started: {}",
        String::from_utf8_lossy(&response[..response.len().min(200)])
    );
    // The last chunk of a whole body is empty.
    if !response.ends_with(b"\r\n0\r\n\r\n") {
        return None;
    }
    let text = String::from_utf8_lossy(&response);
    let record = text
        .lines()
        .rev()
        .find(|line| line.starts_with('{'))
        .expect("a record");
    match from_json::<WireNdjsonRecord>(record) {
        Ok(WireNdjsonRecord::Terminal(envelope)) => Some(envelope.body),
        other => panic!("a whole body without a terminal record: {other:?}"),
    }
}

/// The rows of a complete result.
pub fn read_http_rows(stream: &mut TcpStream, pace: Pace) -> Option<u64> {
    match read_http(stream, pace) {
        Some(WireTerminalBody::Clean { stats }) => Some(stats.rows_returned),
        _ => None,
    }
}

// ---- gRPC -------------------------------------------------------------------------------------

pub const DATA: u8 = 0;
pub const HEADERS: u8 = 1;
pub const RST_STREAM: u8 = 3;
pub const SETTINGS: u8 = 4;
pub const PING: u8 = 6;
pub const WINDOW_UPDATE: u8 = 8;
pub const END_STREAM: u8 = 1;
pub const END_HEADERS: u8 = 4;

pub fn frame(kind: u8, flags: u8, stream: u8, body: &[u8]) -> Vec<u8> {
    let length = u32::try_from(body.len()).unwrap().to_be_bytes();
    let head = [
        length[1], length[2], length[3], kind, flags, 0, 0, 0, stream,
    ];
    [&head[..], body].concat()
}

/// The `INITIAL_WINDOW_SIZE` setting.
fn initial_window(window: u32) -> Vec<u8> {
    [&4u16.to_be_bytes()[..], &window.to_be_bytes()].concat()
}

fn preface() -> Vec<u8> {
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    bytes.extend(frame(SETTINGS, 0, 0, &[]));
    bytes
}

const GRPC_HEADERS: [(&str, &str); 2] = [("content-type", "application/grpc"), ("te", "trailers")];

/// The one message of a `Run` call.
pub fn run_message(statement: &str) -> Vec<u8> {
    let request = proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: statement.to_owned(),
        mode: proto::ExecutionMode::Read as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&handle())),
        ..Default::default()
    }
    .encode_to_vec();
    let length = u32::try_from(request.len()).unwrap().to_be_bytes();
    [&[0][..], &length, &request].concat()
}

/// A `Run` call on the protocol's initial flow-control windows.
pub fn send_grpc(address: SocketAddr) -> TcpStream {
    send_grpc_with_window(address, None)
}

/// As [`send_grpc`], with another initial window for the call.
fn send_grpc_with_window(address: SocketAddr, window: Option<u32>) -> TcpStream {
    let mut bytes = preface();
    if let Some(window) = window {
        bytes.extend(frame(SETTINGS, 0, 0, &initial_window(window)));
    }
    bytes.extend(request_head(1, "/grax.v1.Grax/Run", &GRPC_HEADERS));
    bytes.extend(frame(DATA, END_STREAM, 1, &run_message(SCAN)));
    let mut stream = connect(address);
    stream.write_all(&bytes).unwrap();
    stream
}

/// The headers of a `POST` as the first call of a connection.
fn request_head(stream: u8, path: &str, headers: &[(&str, &str)]) -> Vec<u8> {
    let mut block = Vec::new();
    let pseudo = [
        (":method", "POST"),
        (":scheme", "http"),
        (":path", path),
        (":authority", "localhost"),
    ];
    for (name, value) in pseudo.iter().chain(headers) {
        block.push(0);
        for text in [name, value] {
            block.push(u8::try_from(text.len()).unwrap());
            block.extend_from_slice(text.as_bytes());
        }
    }
    frame(HEADERS, END_HEADERS, stream, &block)
}

/// A buffered `/query` read over HTTP/2, all of it but the last `held` bytes of its body, which are
/// returned to be sent.
pub fn send_h2_query(
    address: SocketAddr,
    window: Option<u32>,
    held: usize,
) -> (TcpStream, Vec<u8>) {
    let body = query_body(SCAN, WireFramingPreference::Json);
    send_h2_body(address, window, body.as_bytes(), held)
}

/// A streamed `/query` read of `statement` over HTTP/2.
pub fn send_h2_stream(address: SocketAddr, statement: &str) -> TcpStream {
    let body = query_body(statement, WireFramingPreference::Ndjson);
    send_h2_body(address, None, body.as_bytes(), 0).0
}

fn send_h2_body(
    address: SocketAddr,
    window: Option<u32>,
    body: &[u8],
    held: usize,
) -> (TcpStream, Vec<u8>) {
    let (sent, rest) = body.split_at(body.len() - held);
    let mut bytes = preface();
    if let Some(window) = window {
        bytes.extend(frame(SETTINGS, 0, 0, &initial_window(window)));
    }
    let json = [("content-type", "application/json")];
    bytes.extend(request_head(1, "/query", &json));
    let end = if rest.is_empty() { END_STREAM } else { 0 };
    bytes.extend(frame(DATA, end, 1, sent));
    let mut stream = connect(address);
    stream.write_all(&bytes).unwrap();
    (stream, rest.to_vec())
}

/// Open a second `/query` call whose body does not arrive, which the server waits for.
pub fn send_unfinished_h2_request(stream: &mut TcpStream) {
    let json = [("content-type", "application/json")];
    stream.write_all(&request_head(3, "/query", &json)).unwrap();
}

/// Read to the response headers, which show the answer has been built.
pub fn read_to_h2_headers(stream: &mut TcpStream) {
    while !matches!(read_frame(stream).expect("a response"), (HEADERS, _, 1, _)) {}
}

/// The call's response body, or nothing if it was reset or cut short.
pub fn read_h2_body(stream: &mut TcpStream, pace: Pace) -> Option<Vec<u8>> {
    let mut read = Vec::new();
    let began = Instant::now();
    loop {
        match read_frame(stream) {
            None | Some((RST_STREAM, _, 1, _)) => return None,
            Some((DATA, flags, 1, body)) => {
                read.extend_from_slice(&body);
                keep_pace(pace, began, body.len());
                grant(stream, u32::try_from(body.len()).unwrap());
                if flags & END_STREAM != 0 {
                    return Some(read);
                }
            }
            Some((HEADERS, flags, 1, _)) if flags & END_STREAM != 0 => return Some(read),
            Some(_) => {}
        }
    }
}

pub fn read_frame(stream: &mut TcpStream) -> Option<(u8, u8, u8, Vec<u8>)> {
    let mut read_all = |into: &mut [u8]| {
        let mut at = 0;
        while at < into.len() {
            match read_some(stream, &mut into[at..]) {
                0 => return false,
                read => at += read,
            }
        }
        true
    };
    let mut head = [0; 9];
    if !read_all(&mut head) {
        return None;
    }
    let mut body = vec![0; u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize];
    read_all(&mut body).then(|| (head[3], head[4], head[8], body))
}

pub fn grant(stream: &mut TcpStream, bytes: u32) {
    // The server may have closed the connection by now.
    let increment = bytes.to_be_bytes();
    let _ = stream.write_all(&frame(WINDOW_UPDATE, 0, 0, &increment));
    let _ = stream.write_all(&frame(WINDOW_UPDATE, 0, 1, &increment));
}

/// Let the server send this much more of the one call before it is granted any.
pub fn widen(stream: &mut TcpStream, window: u32) {
    stream
        .write_all(&frame(SETTINGS, 0, 0, &initial_window(window)))
        .unwrap();
    stream
        .write_all(&frame(WINDOW_UPDATE, 0, 0, &window.to_be_bytes()))
        .unwrap();
}

/// The terminal message of the stream, or nothing if the stream was reset or cut short.
pub fn read_grpc(stream: &mut TcpStream, pace: Pace) -> Option<WireTerminalBody> {
    let mut data = Vec::new();
    let began = Instant::now();
    loop {
        match read_frame(stream) {
            None | Some((RST_STREAM, _, 1, _)) => return None,
            Some((DATA, _, 1, body)) => {
                keep_pace(pace, began, body.len());
                grant(stream, u32::try_from(body.len()).unwrap());
                data.extend(body);
            }
            Some((HEADERS, flags, 1, _)) if flags & END_STREAM != 0 => break,
            Some(_) => {}
        }
    }
    let mut last = None;
    let mut rest = data.as_slice();
    while let [_, a, b, c, d, after @ ..] = rest {
        let length = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
        // A message cut short: the stream ended with a status instead of a result.
        if after.len() < length {
            return None;
        }
        let (message, after) = after.split_at(length);
        last = Some(message);
        rest = after;
    }
    let last = proto::RowBatch::decode(last.expect("a message")).expect("a row batch");
    match last.body {
        Some(proto::row_batch::Body::Terminal(terminal)) => Some(
            proto::proto_to_terminal_envelope(&terminal)
                .expect("a terminal")
                .body,
        ),
        other => panic!("a whole stream without a terminal message: {other:?}"),
    }
}

/// The rows of a complete result.
pub fn read_grpc_rows(stream: &mut TcpStream, pace: Pace) -> Option<u64> {
    match read_grpc(stream, pace) {
        Some(WireTerminalBody::Clean { stats }) => Some(stats.rows_returned),
        _ => None,
    }
}

/// Wait, up to `bound`, for the server to have closed the connection, without reading from it: a
/// write to it then fails.
pub async fn wait_for_close(stream: &mut TcpStream, bound: Duration) -> bool {
    let ping = frame(PING, 0, 0, &[0; 8]);
    wait_until(bound, || stream.write_all(&ping).is_err()).await
}

/// A `Run` call that grants the server no window at all, read up to the response headers.
pub fn send_grpc_without_window(address: SocketAddr) -> TcpStream {
    let mut stream = send_grpc_with_window(address, Some(0));
    while !matches!(
        read_frame(&mut stream).expect("a response"),
        (HEADERS, _, 1, _)
    ) {}
    stream
}

/// The HTTP/2 preface of a client that makes no call.
pub fn send_grpc_preface(address: SocketAddr) -> TcpStream {
    let mut stream = connect(address);
    stream.write_all(&preface()).unwrap();
    stream
}

/// Read the response up to its first message, which shows the call is being served.
pub fn read_first_grpc_data(stream: &mut TcpStream) {
    loop {
        if let (DATA, _, 1, _) = read_frame(stream).expect("a response") {
            return;
        }
    }
}
