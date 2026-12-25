//! `grax connect` and large answers: the client accepts every answer a server with default settings
//! may send, and says what happened when an answer is too large all the same.

#![forbid(unsafe_code)]

#[path = "support/mod.rs"]
mod support;
use support::process as support_process;

use std::io::{BufRead as _, Read as _, Write as _};

/// The default of `grax-server`'s `HttpConfig::max_response_bytes`, which bounds the whole body.
const SERVER_DEFAULT_MAX_RESPONSE_BYTES: usize = 10 * 1024 * 1024;
const FIVE_MIB: usize = 5 * 1024 * 1024;

const READ_STATEMENT: &str = "MATCH (n:Person) RETURN n.name;";
const WRITE_STATEMENT: &str = "CREATE (n:Person) RETURN n;";

#[derive(Clone, Copy)]
enum Kind {
    Rows,
    Write,
}

/// A success envelope of exactly `len` bytes that echoes the request's query handle, as a server
/// does.
fn answer(kind: Kind, handle: &grax_wire::WireQueryHandle, len: usize) -> Vec<u8> {
    const CELL: usize = 1_000_000;
    let encode = |last: usize, full: usize| {
        let mut rows = vec![vec![grax_wire::WireCell::Str("a".repeat(CELL))]; full];
        rows.push(vec![grax_wire::WireCell::Str("z".repeat(last))]);
        let columns = vec!["v".to_string()];
        let stats = grax_wire::WireStats {
            rows_returned: rows.len() as u64,
        };
        let body = match kind {
            Kind::Rows => grax_wire::WireResponseBody::Rows {
                columns,
                rows,
                stats,
            },
            Kind::Write => grax_wire::WireResponseBody::Write {
                columns,
                rows,
                stats,
            },
        };
        serde_json::to_vec(&grax_wire::WireResponse {
            handle: Some(handle.clone()),
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body,
        })
        .expect("encode response")
    };
    // The last cell takes the remainder, which stays under the limit on a single value.
    let full = len / CELL;
    let overhead = encode(0, full).len();
    let body = encode(len - overhead, full);
    assert_eq!(body.len(), len);
    body
}

/// Serves one request with the status and body `respond` builds from the request's query handle,
/// declaring `declared` bytes of body, or else the body's own length.
fn serve_once(
    declared: Option<usize>,
    respond: impl FnOnce(grax_wire::WireQueryHandle) -> (&'static str, Vec<u8>) + Send + 'static,
) -> (String, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut reader = std::io::BufReader::new(&mut stream);
        let mut content_length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).expect("read a request line");
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some(value) = line.strip_prefix("Content-Length:") {
                content_length = value.trim().parse().expect("a request length");
            }
        }
        let mut request = vec![0; content_length];
        reader.read_exact(&mut request).expect("read the request");
        let request: serde_json::Value = serde_json::from_slice(&request).expect("request JSON");
        let handle =
            serde_json::from_value(request["query_handle"].clone()).expect("a query handle");
        let (status, body) = respond(handle);
        let head = format!(
            "{status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            declared.unwrap_or(body.len())
        );
        // A client that refuses the answer closes before the body has been sent.
        let _ = stream
            .write_all(head.as_bytes())
            .and_then(|()| stream.write_all(&body));
    });
    (format!("http://{addr}"), server)
}

struct Run {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

fn run(
    statement: &str,
    respond: impl FnOnce(grax_wire::WireQueryHandle) -> (&'static str, Vec<u8>) + Send + 'static,
) -> Run {
    run_declaring(statement, None, respond)
}

fn run_declaring(
    statement: &str,
    declared: Option<usize>,
    respond: impl FnOnce(grax_wire::WireQueryHandle) -> (&'static str, Vec<u8>) + Send + 'static,
) -> Run {
    let (url, server) = serve_once(declared, respond);
    let output = support_process::run_grax_null_stdin(&["connect", &url, "-c", statement]);
    server.join().expect("server thread must not panic");
    Run {
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

#[test]
fn a_read_answer_as_large_as_a_default_server_sends_is_shown() {
    let run = run(READ_STATEMENT, |handle| {
        let body = answer(Kind::Rows, &handle, SERVER_DEFAULT_MAX_RESPONSE_BYTES);
        ("HTTP/1.1 200 OK", body)
    });
    assert_eq!(run.code, Some(0), "stderr {}", run.stderr);
    assert!(run.stdout.contains("Rows: 11"), "stderr {}", run.stderr);
}

#[test]
fn a_write_answer_over_one_mib_is_shown() {
    let run = run(WRITE_STATEMENT, |handle| {
        ("HTTP/1.1 200 OK", answer(Kind::Write, &handle, FIVE_MIB))
    });
    assert_eq!(run.code, Some(0), "stderr {}", run.stderr);
    assert!(run.stdout.contains("Rows: 6"), "stderr {}", run.stderr);
}

#[test]
fn a_read_answer_over_the_limit_says_so_and_names_limit() {
    let run = run(READ_STATEMENT, |handle| {
        let body = answer(Kind::Rows, &handle, SERVER_DEFAULT_MAX_RESPONSE_BYTES + 1);
        ("HTTP/1.1 200 OK", body)
    });
    assert_eq!(run.code, Some(1), "stderr {}", run.stderr);
    for wanted in ["too large", "10485761 bytes", "10485760 bytes", "LIMIT"] {
        assert!(
            run.stderr.contains(wanted),
            "{wanted:?} in {:?}",
            run.stderr
        );
    }
}

#[test]
fn a_write_answer_over_the_limit_is_reported_as_committed() {
    let run = run(WRITE_STATEMENT, |handle| {
        let len = SERVER_DEFAULT_MAX_RESPONSE_BYTES + 1;
        ("HTTP/1.1 200 OK", answer(Kind::Write, &handle, len))
    });
    // The exit code of a write that was committed and cannot be shown.
    assert_eq!(run.code, Some(3), "stderr {}", run.stderr);
    assert_eq!(run.stdout, "");
    for wanted in [
        "the change was committed, but its result could not be shown",
        "too large",
        "do not run the write again",
        "LIMIT",
    ] {
        assert!(
            run.stderr.contains(wanted),
            "{wanted:?} in {:?}",
            run.stderr
        );
    }
    assert!(!run.stderr.contains("cannot know"), "{:?}", run.stderr);
}

/// Without the request's own handle at the start of the body, nothing shows that the answer is the
/// server's result for this write.
#[test]
fn an_oversized_answer_that_is_not_for_this_write_leaves_the_outcome_unknown() {
    let run = run(WRITE_STATEMENT, |_| {
        let other = grax_wire::WireQueryHandle::from_bytes([7; 16]);
        let len = SERVER_DEFAULT_MAX_RESPONSE_BYTES + 1;
        ("HTTP/1.1 200 OK", answer(Kind::Write, &other, len))
    });
    assert_eq!(run.code, Some(2), "stderr {}", run.stderr);
    assert!(run.stderr.contains("cannot know"), "{:?}", run.stderr);
}

const DEADLINE: Option<grax_wire::WireEffectiveDeadline> = Some(grax_wire::WireEffectiveDeadline {
    timeout_ms: u64::MAX,
    clamped: false,
});

/// `envelope` followed by blanks up to one byte more than the client reads.
fn oversized(envelope: serde_json::Result<Vec<u8>>) -> Vec<u8> {
    let mut body = envelope.expect("encode envelope");
    body.resize(SERVER_DEFAULT_MAX_RESPONSE_BYTES + 1, b' ');
    body
}

fn assert_unknown(run: &Run) {
    assert_eq!(run.code, Some(2), "stderr {}", run.stderr);
    assert!(run.stderr.contains("cannot know"), "{:?}", run.stderr);
}

/// A deadline makes the opening of the envelope longer.
#[test]
fn an_oversized_commit_acknowledgement_with_a_deadline_is_reported_as_committed() {
    let run = run(WRITE_STATEMENT, |handle| {
        let body = oversized(serde_json::to_vec(&grax_wire::WireResponse {
            handle: Some(handle),
            effective_deadline: DEADLINE,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Committed,
        }));
        ("HTTP/1.1 200 OK", body)
    });
    assert_eq!(run.code, Some(3), "stderr {}", run.stderr);
}

#[test]
fn an_oversized_failure_status_with_this_writes_handle_leaves_the_outcome_unknown() {
    let run = run(WRITE_STATEMENT, |handle| {
        let len = SERVER_DEFAULT_MAX_RESPONSE_BYTES + 1;
        (
            "HTTP/1.1 500 Internal Server Error",
            answer(Kind::Write, &handle, len),
        )
    });
    assert_unknown(&run);
}

#[test]
fn an_oversized_failure_terminal_under_a_success_status_leaves_the_outcome_unknown() {
    let run = run(WRITE_STATEMENT, |handle| {
        let body = oversized(serde_json::to_vec(&grax_wire::WireTerminalEnvelope {
            handle: Some(handle),
            effective_deadline: DEADLINE,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireTerminalBody::Reason {
                reason: grax_wire::WireTerminalReason::Cancelled,
                stats: grax_wire::WireTerminalStats { rows_returned: 0 },
            },
        }));
        ("HTTP/1.1 200 OK", body)
    });
    assert_unknown(&run);
}

#[test]
fn an_oversized_answer_cut_off_inside_the_handle_leaves_the_outcome_unknown() {
    let len = SERVER_DEFAULT_MAX_RESPONSE_BYTES + 1;
    let run = run_declaring(WRITE_STATEMENT, Some(len), move |handle| {
        let mut body = answer(Kind::Write, &handle, len);
        body.truncate(40);
        ("HTTP/1.1 200 OK", body)
    });
    assert_unknown(&run);
}

#[test]
fn a_read_the_server_refuses_for_its_size_names_limit() {
    let run = run(READ_STATEMENT, |_| {
        let code = grax_wire::WireErrorCode::ResponseBufferOverflow;
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code,
            message: grax_core::ErrorCode::from(code)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let body = serde_json::to_vec(&failure).expect("encode failure");
        ("HTTP/1.1 500 Internal Server Error", body)
    });
    assert_eq!(run.code, Some(1), "stderr {}", run.stderr);
    assert!(run.stderr.contains("LIMIT"), "{:?}", run.stderr);
}

/// Padding every row to the widest cell would make this answer's table about 300 MB. The wide cells
/// are not in the last column, which is never padded.
#[test]
fn a_large_table_with_wide_cells_among_short_rows_stays_bounded() {
    const WIDE: usize = 600_000;
    const SHORT_ROWS: usize = 500;
    let run = run(READ_STATEMENT, |handle| {
        let text = |value: String| grax_wire::WireCell::Str(value);
        let wide = vec![text("w".repeat(WIDE)), text("s".into())];
        let mut rows = vec![wide.clone(), wide];
        rows.resize(SHORT_ROWS + 2, vec![text("s".into()), text("s".into())]);
        let stats = grax_wire::WireStats {
            rows_returned: rows.len() as u64,
        };
        let body = serde_json::to_vec(&grax_wire::WireResponse {
            handle: Some(handle),
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["v".to_string(), "n".to_string()],
                rows,
                stats,
            },
        })
        .expect("encode response");
        assert!(body.len() > 1024 * 1024 && body.len() < SERVER_DEFAULT_MAX_RESPONSE_BYTES);
        ("HTTP/1.1 200 OK", body)
    });
    assert_eq!(run.code, Some(0), "stderr {}", run.stderr);
    assert!(run.stdout.contains("Rows: 502"), "stderr {}", run.stderr);
    // Each wide cell once, and each other row padded to a few hundred characters at most.
    assert!(
        run.stdout.len() < 2_000_000,
        "{} bytes of output",
        run.stdout.len()
    );
}
