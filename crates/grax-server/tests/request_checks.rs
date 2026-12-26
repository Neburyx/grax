//! What the HTTP listener requires of a request, over a real socket and for every route, and that
//! no route is added where it is not required.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use grax::Database;
use grax_server::{ExecutionService, HttpConfig, Listener, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    to_json, WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest, WIRE_VERSION,
};

mod support;

/// Every route: its pattern as the router has it, and a path that matches it.
const ROUTES: [(&str, &str); 10] = [
    ("/query", "/query"),
    ("/query/cancel", "/query/cancel"),
    ("/health", "/health"),
    ("/ready", "/ready"),
    ("/metrics", "/metrics"),
    ("/indexes", "/indexes"),
    ("/index-jobs/{id}", "/index-jobs/1"),
    ("/schema", "/schema"),
    ("/admin/compaction", "/admin/compaction"),
    ("/admin/backup", "/admin/backup"),
];
const UNROUTED: &str = "/nothing";

const JSON: &str = "Content-Type: application/json";
const PATIENT: Duration = Duration::from_secs(30);

/// Serve a new database on the HTTP listener and run `client` against it.
fn against_a_listener(tag: &str, client: impl FnOnce(SocketAddr) + Send + 'static) {
    support::install_capture();
    let cleanup =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).expect("reserve"));
    let db = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
        .expect("create database");
    let service = ExecutionService::start(db.handle().clone(), ServerConfig::default())
        .expect("service starts");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let listener = Listener::bind_http(service.clone(), HttpConfig::default())
            .await
            .expect("HTTP binds");
        let address = listener.bound_addr();
        tokio::task::spawn_blocking(move || client(address))
            .await
            .expect("client");
        grax_server::shutdown(service).await.expect("shutdown runs");
    });
    drop(runtime);
    db.close().expect("close database");
}

struct Answer {
    status: u16,
    /// Header lines, in lower case.
    headers: Vec<String>,
    body: String,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(": "))
    }

    fn assert_protected(&self, what: &str) {
        for (name, value) in [
            ("cache-control", "no-store"),
            ("x-content-type-options", "nosniff"),
            ("cross-origin-resource-policy", "same-origin"),
        ] {
            assert_eq!(self.header(name), Some(value), "{what}: {name}");
        }
        let shared = self
            .headers
            .iter()
            .find(|line| line.starts_with("access-control-"));
        assert_eq!(shared, None, "{what}");
    }
}

fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, PATIENT).expect("connect");
    stream.set_read_timeout(Some(PATIENT)).expect("timeout");
    stream
}

/// One HTTP/1.1 exchange. `headers` are whole lines, sent besides `Host` and the body's length.
fn send(address: SocketAddr, method: &str, path: &str, headers: &[&str], body: &str) -> Answer {
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Length: {}\r\n",
        body.len()
    );
    for line in headers {
        request.push_str(line);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    request.push_str(body);
    exchange(address, &request)
}

/// Send the whole of `request`, which asks to close, and read the answer.
fn exchange(address: SocketAddr, request: &str) -> Answer {
    let mut stream = connect(address);
    stream.write_all(request.as_bytes()).expect("write");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("read");
    let (head, body) = answer.split_once("\r\n\r\n").expect("a whole head");
    let mut lines = head.lines();
    let status = lines.next().and_then(|line| line.split(' ').nth(1));
    Answer {
        status: status.expect("status").parse().expect("status number"),
        headers: lines.map(str::to_ascii_lowercase).collect(),
        body: body.to_owned(),
    }
}

/// A request body for `POST /query`, with a handle of its own.
fn query(statement: &str, framing: WireFramingPreference) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut handle = [0; 16];
    handle[..8].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    to_json(&WireRequest {
        query_handle: WireQueryHandle::from_bytes(handle),
        requested_deadline: None,
        statement: statement.into(),
        params: BTreeMap::new(),
        mode: WireExecutionMode::Auto,
        framing,
        format_version: WIRE_VERSION,
    })
    .expect("encode")
}

fn run(address: SocketAddr, statement: &str) -> Answer {
    let body = query(statement, WireFramingPreference::Json);
    let answer = send(address, "POST", "/query", &[JSON], &body);
    assert_eq!(answer.status, 200, "{statement}: {}", answer.body);
    answer
}

/// Assert that the database holds `count` nodes labelled `Written`.
fn assert_written(address: SocketAddr, count: usize) {
    let answer = run(address, "MATCH (n:Written) RETURN count(n) AS written");
    let row = format!("\"rows\":[[{count}]]");
    assert!(answer.body.contains(&row), "{}", answer.body);
}

#[test]
fn a_write_needs_the_json_content_type() {
    against_a_listener("checks-type", |address| {
        let refused: [&[&str]; 7] = [
            &[],
            &["Content-Type: text/plain"],
            &["Content-Type: text/plain; charset=application/json"],
            &["Content-Type: application/x-www-form-urlencoded"],
            &["Content-Type: application/json-patch+json"],
            &[JSON, "Content-Type: text/plain"],
            &[JSON, JSON],
        ];
        for headers in refused {
            let body = query("CREATE (:Written)", WireFramingPreference::Json);
            let answer = send(address, "POST", "/query", headers, &body);
            assert_eq!(answer.status, 415, "{headers:?}");
            assert!(answer.body.contains("\"code\":\"INVALID_ARGUMENT\""));
            answer.assert_protected("a refusal");
        }
        assert_written(address, 0);

        for line in [JSON, "Content-Type: Application/JSON ; charset=utf-8"] {
            let body = query("CREATE (:Written)", WireFramingPreference::Json);
            let answer = send(address, "POST", "/query", &[line], &body);
            assert_eq!(answer.status, 200, "{line}: {}", answer.body);
        }
        assert_written(address, 2);
    });
}

#[test]
fn a_refusal_does_not_wait_for_the_body() {
    against_a_listener("checks-unread", |address| {
        for (lines, expected) in [
            ("Host: localhost\r\nContent-Type: text/plain", "415"),
            (
                "Host: evil.example\r\nContent-Type: application/json",
                "403",
            ),
            (
                "Host: localhost\r\nOrigin: null\r\nContent-Type: application/json",
                "403",
            ),
        ] {
            let mut stream = connect(address);
            let head = format!("POST /query HTTP/1.1\r\n{lines}\r\nContent-Length: 10\r\n\r\n");
            stream.write_all(head.as_bytes()).expect("write the head");
            // No byte of the body is sent and the connection stays open: a server that read the
            // body first would not answer within the timeout.
            let mut status = String::new();
            BufReader::new(&stream)
                .read_line(&mut status)
                .expect("an answer");
            assert!(
                status.starts_with(&format!("HTTP/1.1 {expected}")),
                "{status}"
            );
        }
    });
}

#[test]
fn every_route_requires_the_type_of_every_method_but_get_and_head() {
    against_a_listener("checks-routes", |address| {
        let paths = ROUTES.iter().map(|(_, path)| *path).chain([UNROUTED]);
        for path in paths {
            for method in ["POST", "PUT", "PATCH", "DELETE", "OPTIONS"] {
                for headers in [&[][..], &["Content-Type: text/plain"]] {
                    let answer = send(address, method, path, headers, "{}");
                    assert_eq!(answer.status, 415, "{method} {path} {headers:?}");
                    answer.assert_protected(path);
                }
                let answer = send(address, method, path, &[JSON], "{}");
                assert_ne!(answer.status, 415, "{method} {path}");
                answer.assert_protected(path);
            }
            for method in ["GET", "HEAD"] {
                let answer = send(address, method, path, &[], "");
                assert_ne!(answer.status, 415, "{method} {path}");
                answer.assert_protected(path);
            }
        }
    });
}

#[test]
fn every_kind_of_answer_carries_the_headers() {
    against_a_listener("checks-headers", |address| {
        run(address, "CREATE (:Written)").assert_protected("a write");
        let body = query("MATCH (n) RETURN n", WireFramingPreference::Ndjson);
        let stream = send(address, "POST", "/query", &[JSON], &body);
        assert_eq!(stream.status, 200);
        stream.assert_protected("a stream");

        let index = r#"{"label":"Written","property":"id","format_version":VERSION}"#
            .replace("VERSION", &WIRE_VERSION.0.to_string());
        let created = send(address, "POST", "/indexes", &[JSON], &index);
        assert_eq!(created.status, 202, "{}", created.body);
        created.assert_protected("an accepted index");

        for (method, path, status) in [
            ("GET", "/health", 200),
            ("GET", "/schema", 200),
            ("GET", "/index-jobs/x", 400),
            ("GET", UNROUTED, 404),
            ("GET", "/query", 405),
        ] {
            let answer = send(address, method, path, &[], "");
            assert_eq!(answer.status, status, "{method} {path}");
            answer.assert_protected(path);
        }
        let asked = send(
            address,
            "OPTIONS",
            "/query",
            &["Access-Control-Request-Method: POST"],
            "",
        );
        asked.assert_protected("a preflight");
    });
}

#[test]
fn a_refusal_writes_the_access_line_of_any_request() {
    against_a_listener("checks-access", |address| {
        let answer = send(address, "POST", "/query", &[], "{}");
        let id = answer.header("x-request-id").expect("a request id");
        let events = support::events_for_target(support::TARGET_ACCESS);
        let lines: Vec<_> = events
            .iter()
            .filter(|event| event.field("request_id") == Some(id))
            .collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert_eq!(lines[0].field("op"), Some("request check"));
        assert_eq!(lines[0].field("status"), Some("415"));
        assert_eq!(lines[0].field("code"), Some("Some(InvalidArgument)"));
        assert_eq!(lines[0].field("lane"), Some("none"));
    });
}

/// One exchange with exactly the header lines given: neither `Host` nor a type is added.
fn send_bare(address: SocketAddr, method: &str, target: &str, lines: &[&str]) -> Answer {
    let mut request =
        format!("{method} {target} HTTP/1.1\r\nConnection: close\r\nContent-Length: 0\r\n");
    for line in lines {
        request.push_str(line);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    exchange(address, &request)
}

/// Assert that `lines` are refused as not permitted, on every route and for reads and writes.
fn assert_not_permitted(address: SocketAddr, lines: &[&str]) {
    let paths = ROUTES.iter().map(|(_, path)| *path).chain([UNROUTED]);
    for path in paths {
        for method in ["GET", "POST", "DELETE", "OPTIONS"] {
            let lines: Vec<_> = lines.iter().copied().chain([JSON]).collect();
            let answer = send_bare(address, method, path, &lines);
            assert_eq!(answer.status, 403, "{method} {path} {lines:?}");
            assert!(
                answer.body.contains("\"code\":\"NOT_PERMITTED\""),
                "{}",
                answer.body
            );
            answer.assert_protected("a refusal");
        }
    }
}

#[test]
fn a_host_that_is_an_address_or_localhost_is_accepted() {
    against_a_listener("checks-host-accepted", |address| {
        for host in [
            "localhost",
            "LocalHost.",
            "localhost:7474",
            "127.0.0.1",
            "127.0.0.1:1",
            "10.1.2.3:7474",
            "[::1]",
            "[::1]:7474",
        ] {
            let line = format!("Host: {host}");
            let answer = send_bare(address, "GET", "/health", &[&line]);
            assert_eq!(answer.status, 200, "{host}");
        }
    });
}

#[test]
fn any_other_host_is_refused_on_every_route() {
    against_a_listener("checks-host-refused", |address| {
        let refused: [&[&str]; 12] = [
            &[],
            &["Host: localhost", "Host: localhost"],
            &["Host: localhost", "Host: evil.example"],
            &["Host:"],
            &["Host: evil.example:7474"],
            &["Host: localhost.evil.example"],
            &["Host: 127.0.0.1.evil.example"],
            &["Host: localhost@evil.example"],
            &["Host: evil.example@127.0.0.1"],
            &["Host: localhost:port"],
            &["Host: 127.1"],
            &["Host: ::1"],
        ];
        for lines in refused {
            assert_not_permitted(address, lines);
        }
        // A target that names a server must name the one `Host` does.
        for (target, status) in [
            ("http://evil.example/health", 403),
            ("http://127.0.0.1/health", 403),
            ("http://localhost/health", 200),
        ] {
            let answer = send_bare(address, "GET", target, &["Host: localhost"]);
            assert_eq!(answer.status, status, "{target}");
        }
    });
}

/// `POST /query` that creates one node, with the header lines given and no others.
fn create_with(address: SocketAddr, lines: &[&str]) -> Answer {
    let body = query("CREATE (:Written)", WireFramingPreference::Json);
    let mut request = format!(
        "POST /query HTTP/1.1\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for line in lines {
        request.push_str(line);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    request.push_str(&body);
    exchange(address, &request)
}

#[test]
fn a_request_with_an_origin_is_refused_on_every_route() {
    against_a_listener("checks-origin", |address| {
        for origins in [
            &["Origin: null"][..],
            &["Origin:"],
            &["Origin: http://evil.example"],
            // The one the request is addressed to is refused like any other.
            &["Origin: http://localhost:7474"],
            &["Origin: https://localhost:7474"],
            &["Origin: http://localhost:7475"],
            &["Origin: http://localhost"],
            &["Origin: http://127.0.0.1:7474"],
            &["Origin: localhost:7474"],
            &["Origin: http://localhost:7474/"],
            &["Origin: http://localhost:7474/console"],
            &["Origin: http://localhost:7474, http://localhost:7474"],
            &[
                "Origin: http://localhost:7474",
                "Origin: http://localhost:7474",
            ],
            &["Origin: http://localhost:7474", "Origin: null"],
        ] {
            let lines: Vec<_> = ["Host: localhost:7474"]
                .into_iter()
                .chain(origins.iter().copied())
                .collect();
            assert_not_permitted(address, &lines);
            for content_type in [JSON, "Content-Type: text/plain"] {
                let lines: Vec<_> = lines.iter().copied().chain([content_type]).collect();
                let answer = create_with(address, &lines);
                assert_eq!(answer.status, 403, "{lines:?}");
                answer.assert_protected("an origin");
            }
        }
        assert_written(address, 0);
    });
}

#[test]
fn the_server_name_is_required_over_http2_too() {
    against_a_listener("checks-h2-name", |address| {
        for (names, permitted) in [
            (&[(":authority", "localhost")][..], true),
            (&[(":authority", "[::1]:7474")], true),
            (&[("host", "127.0.0.1")], true),
            (&[(":authority", "localhost"), ("host", "localhost")], true),
            (&[(":authority", "evil.example")], false),
            (
                &[(":authority", "localhost"), ("host", "evil.example")],
                false,
            ),
            (
                &[(":authority", "evil.example"), ("host", "localhost")],
                false,
            ),
            (&[("host", "localhost"), ("host", "localhost")], false),
            (&[], false),
            (
                &[
                    (":authority", "localhost:7474"),
                    ("origin", "http://localhost:7474"),
                ],
                false,
            ),
        ] {
            let body = query("RETURN 1 AS n", WireFramingPreference::Json);
            let mut headers = names.to_vec();
            headers.push(("content-type", "application/json"));
            let (_, answer) = send_h2_with(address, &headers, &body);
            let expected = if permitted {
                "\"rows\":[[1]]"
            } else {
                "\"code\":\"NOT_PERMITTED\""
            };
            assert!(answer.contains(expected), "{names:?}: {answer}");
        }
    });
}

/// `text` as HPACK writes a string in an answer (RFC 7541, appendix B), for the letters used here.
fn huffman(text: &str) -> Vec<u8> {
    let (mut bytes, mut held, mut length) = (Vec::new(), 0_u32, 0);
    for letter in text.chars() {
        let five = "012aceiost".find(letter).map(|at| (at, 5));
        let six = || {
            let at = "-./3456789=A_bdfghlmnpr".find(letter);
            (0x16 + at.expect("a letter of the table"), 6)
        };
        let (code, bits) = five.unwrap_or_else(six);
        held = (held << bits) | u32::try_from(code).unwrap();
        length += bits;
        while length >= 8 {
            length -= 8;
            bytes.push((held >> length) as u8);
        }
    }
    if length > 0 {
        bytes.push((held << (8 - length)) as u8 | (0xff >> length));
    }
    bytes
}

/// One `POST /query` over HTTP/2 without TLS, written by hand: the header block and the data of
/// the answer.
fn send_h2(address: SocketAddr, content_type: &str, body: &str) -> (Vec<u8>, String) {
    let headers = [(":authority", "localhost"), ("content-type", content_type)];
    send_h2_with(address, &headers, body)
}

/// [`send_h2`] with the headers that follow the method, scheme and path given.
fn send_h2_with(address: SocketAddr, headers: &[(&str, &str)], body: &str) -> (Vec<u8>, String) {
    const DATA: u8 = 0;
    const HEADERS: u8 = 1;
    const SETTINGS: u8 = 4;
    const END_STREAM: u8 = 1;
    const END_HEADERS: u8 = 4;

    fn frame(kind: u8, flags: u8, stream: u8, body: &[u8]) -> Vec<u8> {
        let length = u32::try_from(body.len()).unwrap().to_be_bytes();
        let head = [
            length[1], length[2], length[3], kind, flags, 0, 0, 0, stream,
        ];
        [&head[..], body].concat()
    }

    let mut block = Vec::new();
    let first = [
        (":method", "POST"),
        (":scheme", "http"),
        (":path", "/query"),
    ];
    for (name, value) in first.iter().chain(headers).copied() {
        // A literal header, with neither a table nor compression.
        block.push(0);
        for text in [name, value] {
            block.push(u8::try_from(text.len()).unwrap());
            block.extend_from_slice(text.as_bytes());
        }
    }
    let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    bytes.extend(frame(SETTINGS, 0, 0, &[]));
    bytes.extend(frame(HEADERS, END_HEADERS, 1, &block));
    bytes.extend(frame(DATA, END_STREAM, 1, body.as_bytes()));
    let mut stream = connect(address);
    stream.write_all(&bytes).expect("write");

    let (mut headers, mut data) = (Vec::new(), Vec::new());
    let mut first = true;
    loop {
        let mut head = [0; 9];
        stream.read_exact(&mut head).expect("a frame");
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut payload = vec![0; length as usize];
        stream.read_exact(&mut payload).expect("its payload");
        let (kind, flags, id) = (head[3], head[4], head[8]);
        assert!(!first || kind == SETTINGS, "not HTTP/2");
        first = false;
        if id == 1 && kind == HEADERS {
            headers.extend_from_slice(&payload);
        }
        if id == 1 && kind == DATA {
            data.extend_from_slice(&payload);
        }
        if id == 1 && (kind == DATA || kind == HEADERS) && flags & END_STREAM != 0 {
            break;
        }
    }
    (headers, String::from_utf8(data).expect("a text answer"))
}

#[test]
fn the_type_is_required_over_http2_too() {
    against_a_listener("checks-h2", |address| {
        let body = query("CREATE (:Written)", WireFramingPreference::Json);
        let (headers, refused) = send_h2(address, "text/plain", &body);
        // `:status` is name 8 of the fixed table; the other values are sent as strings.
        for value in ["415", "no-store", "nosniff", "same-origin"] {
            let written = huffman(value);
            let found = headers.windows(written.len()).any(|at| at == written);
            assert!(found, "{value}: {headers:02x?}");
        }
        let status = [&[0x48, 0x83][..], &huffman("415")].concat();
        assert!(headers.starts_with(&status), "{headers:02x?}");
        assert!(
            refused.contains("\"code\":\"INVALID_ARGUMENT\""),
            "{refused}"
        );
        assert_written(address, 0);

        send_h2(address, "application/json", &body);
        assert_written(address, 1);
    });
}

/// `text` without its inline test modules. A `mod name;` under `cfg(test)` has no body here, so
/// the lines after it are kept.
fn without_test_modules(text: &str) -> String {
    let mut code = String::new();
    let mut lines = text.lines();
    let mut gated = false;
    while let Some(line) = lines.next() {
        let module = line.starts_with("mod ") || line.starts_with("pub(crate) mod ");
        if gated && module && line.ends_with('{') {
            // Its end is the next brace at the margin.
            lines.by_ref().find(|line| *line == "}");
            gated = false;
            continue;
        }
        gated = line == "#[cfg(test)]" || (gated && line.starts_with("#["));
        code.push_str(line);
        code.push('\n');
    }
    code
}

/// The non-test source of every file of this crate, with its path under `src`.
fn sources(directory: &Path, under: &str, found: &mut Vec<(String, String)>) {
    for entry in std::fs::read_dir(directory).expect("read the sources") {
        let entry = entry.expect("an entry");
        let name = format!("{under}{}", entry.file_name().to_string_lossy());
        if entry.path().is_dir() {
            sources(&entry.path(), &format!("{name}/"), found);
        } else if name.ends_with(".rs") && !name.ends_with("tests.rs") {
            let text = std::fs::read_to_string(entry.path()).expect("read a source");
            found.push((name, without_test_modules(&text)));
        }
    }
}

#[test]
fn no_route_is_added_outside_the_checks() {
    const CHECKS: &str = ".layer(crate::request_checks::layer(";
    const ADDING: [&str; 7] = [
        ".route(",
        ".route_service(",
        ".nest(",
        ".nest_service(",
        ".merge(",
        ".fallback",
        ".method_not_allowed_fallback(",
    ];
    let mut found = Vec::new();
    sources(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        "",
        &mut found,
    );

    // A function far below the `mod name;` lines of its file: the whole file was read.
    let host = found.iter().find(|(name, _)| name == "host.rs");
    assert!(host.expect("host.rs").1.contains("\nfn setting("));

    let mut routes = BTreeSet::new();
    let mut checked = 0;
    for (name, code) in &found {
        if name != "listener.rs" {
            assert!(!code.contains("axum::serve("), "{name} serves a router");
        } else {
            assert!(!code.contains(".layer("), "{name} adds a layer");
        }
        for other in ["Router::default(", "Router::<", "axum::serve;"] {
            assert!(!code.contains(other), "{name} has `{other}`");
        }
        if name != "http.rs" {
            assert!(!code.contains("Router::new("), "{name} makes a router");
            for adding in ADDING {
                assert!(!code.contains(adding), "{name} has `{adding}`");
            }
            continue;
        }
        assert_eq!(code.matches("Router::new(").count(), 1, "one router");
        assert_eq!(code.matches(CHECKS).count(), 1, "checked once");
        checked += 1;
        let (before, after) = code.split_once(CHECKS).expect("the layer");
        for adding in ADDING.into_iter().chain([".layer("]) {
            assert!(!after.contains(adding), "`{adding}` after the checks");
        }
        for added in before.split(".route(").skip(1) {
            let pattern = added.trim_start().strip_prefix('"').expect("a literal");
            routes.insert(pattern.split('"').next().expect("its end").to_owned());
        }
    }
    assert_eq!(checked, 1, "http.rs was read");
    let listed = ROUTES
        .iter()
        .map(|(route, _)| (*route).to_owned())
        .collect();
    assert_eq!(routes, listed, "add each route to `ROUTES`");
}
