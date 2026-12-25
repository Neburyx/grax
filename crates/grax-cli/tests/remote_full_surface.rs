//! Process-level integration coverage for Phase 6 Slice 5, sub-slice 5c, Story 21 (AC10, the
//! one-shell-vocabulary half): the then-complete Story 21 remote shell vocabulary -- read,
//! write with returned rows, direct DDL, create/drop sugar, the three admin GETs (`:schema`,
//! `:indexes`, `:index-job`), `:help`, `:source`, `:format`, `:quit`, and the rejected
//! `:begin`/`:commit`/`:rollback` trio -- proven end to end against the real compiled binary, each
//! test asserting its own complete expected request log. Phase 6 Slice 6b extended this file twice:
//! Story 4 (AC9) added `:explain`/`:profile` to the asserted `:help` text (at the time, this file did
//! not itself dispatch either sugar command -- that identity proof lived only in `main.rs`'s own unit
//! tests, per that pass's own division; Phase 6 Slice 6c, Pass P6 later closed that gap -- see below),
//! and Story 8 (AC4) added a genuinely stateful loopback fixture whose own test dispatches a LITERAL
//! `PROFILE`-write, then a literal read, proving the CLI's own remote plan consumption is causally
//! derived from a recorded mutation rather than a canned response -- see
//! `start_stateful_profile_server`'s own doc comment. Phase 6 Slice 6c, Story 2 (AC4) added a third
//! extension: `timing_off_sends_no_request_and_suppresses_elapsed_in_a_later_remote_read` proves
//! `:timing off` sends no request of its own and suppresses the remote read's elapsed component,
//! exactly comparable via `assert_eq!` (with timing off, `render_table_timed` emits no
//! non-deterministic segment at all, unlike `source_format_and_quit`'s own elapsed-bearing block).
//! Phase 6 Slice 6c, Pass P6 added a fourth extension,
//! `remote_ordered_command_inventory_covers_every_connection_neutral_command_and_rejects_the_transaction_trio`,
//! which DOES dispatch both the `:explain` and `:profile` sugar forms against a real scripted
//! server -- the first remote-backend coverage of either sugar command anywhere in this crate.
//! Unlike `local_open_dispatch.rs`'s and `remote_mutation_exit.rs`'s own duplicated scripted
//! servers (which discard method/path, since they only ever needed to prove POST /query
//! occurred), this file's own scripted server records the exact method and path of every accepted
//! connection, since Story 21's own requirement is a complete ordered request log across mixed
//! GET/POST vocabulary. Phase 6 Slice 8, sub-slice 8b, Stories 3-4 extracted that server (and the
//! plain subprocess helper every integration target in this crate had independently duplicated)
//! into `tests/support/{database,loopback,process}.rs`, reversing the "no shared test-support
//! module exists" precedent this file's own doc comment used to state; the new `phase6_gate`
//! canonical witnesses consume the same extracted fixtures.

#![forbid(unsafe_code)]

use std::io::Write as _;

#[path = "support/mod.rs"]
mod support;
use support::database as support_database;
use support::loopback as support_loopback;
use support::process as support_process;

// `tmp`/`run_grax_with_stdin`/`RecordedRequest`/`start_scripted_loopback_server`/
// `drain_requests`/`assert_request_log` delegate to the shared support fixtures above --
// byte-identical logic to what this file previously duplicated locally.
// `start_stateful_profile_server` (Story 8's own one-off stateful fixture) has no shared
// counterpart and remains local.
type RecordedRequest = support_loopback::RecordedRequest;

fn tmp(tag: &str) -> std::path::PathBuf {
    support_database::tmp_path(tag)
}

fn run_grax_with_stdin(args: &[&str], input: &[u8]) -> std::process::Output {
    support_process::run_grax_with_stdin(args, input)
}

fn start_scripted_loopback_server(
    script: Vec<(&'static str, Vec<u8>)>,
) -> (
    String,
    std::sync::mpsc::Receiver<RecordedRequest>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::thread::JoinHandle<()>,
) {
    support_loopback::start_scripted_loopback_server(script)
}

fn drain_requests(
    rx: std::sync::mpsc::Receiver<RecordedRequest>,
    handle: std::thread::JoinHandle<()>,
    n: usize,
) -> Vec<RecordedRequest> {
    support_loopback::drain_requests(rx, handle, n)
}

fn assert_request_log(
    requests: &[RecordedRequest],
    expected: &[(&str, &str)],
    accepted: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    support_loopback::assert_request_log(requests, expected, accepted)
}

/// A one-node profiled plan document (Phase 6 Slice 6b, Story 8): the response
/// [`start_stateful_profile_server`] returns for the recognized `PROFILE` write, mirroring
/// `remote_backend.rs`'s own established profiled-fixture shape (every node carries a
/// `WirePlanProfile`, per `check_plan`'s own uniformity guarantee).
fn stateful_profile_write_plan() -> grax_wire::WirePlanDocument {
    grax_wire::WirePlanDocument {
        segments: vec![grax_wire::WirePlanNode {
            id: 0,
            name: "CreateNode".to_string(),
            args: Vec::new(),
            children: Vec::new(),
            profile: Some(grax_wire::WirePlanProfile {
                rows: 1,
                work: 1,
                time_coarse: "1".to_string(),
            }),
        }],
    }
}

/// A stateful loopback fixture (Phase 6 Slice 6b, Story 8, AC4) -- unlike
/// [`start_scripted_loopback_server`] and every other fixture in this crate, whose replies are fixed
/// at construction time regardless of what the client actually sent, this one decodes each request's
/// real `WireRequest` and lets its SECOND response depend on whether the first was recognized as
/// `write_statement` dispatched in `Write` mode, AND the second was recognized as `read_statement`
/// dispatched in `Read` mode -- both requests are decoded and checked, not just the first (round-1
/// review finding: checking only the first request left the second response derivable from a
/// mutation regardless of what the "follow-up read" actually was, which does not prove AC4's own
/// "derives the follow-up read response" clause). If a hypothetical CLI regression sent the wrong
/// statement text or mode for either request, the read response reports zero rows instead of one --
/// a canned response could never distinguish that failure from success, which is the entire reason
/// AC4 requires this fixture rather than another scripted one. No `grax-server` dependency: this is
/// the identical hand-rolled HTTP/1.1 parsing/writing every fixture in this file already uses,
/// reusing [`start_scripted_loopback_server`]'s own request-line/header/body parsing and its own
/// `EXTRA_ACCEPT_WINDOW` audit loop verbatim. Each of the two expected connections is itself bounded
/// by [`ACCEPT_TIMEOUT`] (round-1 review finding: an unbounded `accept()` would otherwise hang this
/// thread -- and, via `drain_requests`'s blocking `rx.recv()`, the test itself -- forever if a
/// regression caused the client to skip a dispatch, instead of failing promptly and legibly).
fn start_stateful_profile_server(
    write_statement: &'static str,
    read_statement: &'static str,
) -> (
    String,
    std::sync::mpsc::Receiver<RecordedRequest>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::thread::JoinHandle<()>,
) {
    use std::io::{BufRead as _, Read as _};

    /// How long to wait for each of the two *expected* connections before giving up -- generous
    /// relative to a real local dispatch's own round trip (well under a second), but bounded so a
    /// missing dispatch fails this fixture's own thread (and hence the test, via `drain_requests`'s
    /// closed-channel `recv` error) promptly instead of hanging.
    const ACCEPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let (tx, rx) = std::sync::mpsc::channel();
    let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepted_thread = std::sync::Arc::clone(&accepted);
    let handle = std::thread::spawn(move || {
        let accept_bounded = |listener: &std::net::TcpListener,
                              timeout: std::time::Duration|
         -> Option<std::net::TcpStream> {
            listener
                .set_nonblocking(true)
                .expect("set loopback listener non-blocking for a bounded accept");
            let deadline = std::time::Instant::now() + timeout;
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = listener.set_nonblocking(false);
                        // Restore blocking I/O on the ACCEPTED SOCKET, not just on the listener.
                        // macOS (like the BSDs it derives from) lets an accepted socket inherit
                        // O_NONBLOCK from a non-blocking listener, which POSIX does not require and
                        // Linux does not do. Left inherited, every `read_line`/`read_exact` in
                        // `read_one` below returns `WouldBlock` the moment the client's bytes have
                        // not landed yet -- and each of those reads discards its error -- so the
                        // fixture silently parses an EMPTY method/path/body, fails to recognise the
                        // statement it was built to recognise, and serves the wrong (zero-row)
                        // response or drops the channel. Measured at 3 failures in 25 runs of this
                        // one test under CPU load before this line; the identical accept loop in
                        // `local_open_dispatch.rs` already does exactly this, for the same reason.
                        stream
                            .set_nonblocking(false)
                            .expect("accepted connections are handled with ordinary blocking I/O");
                        return Some(stream);
                    }
                    Err(_) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Err(_) => return None,
                }
            }
        };
        let read_one = |listener: &std::net::TcpListener| -> Option<(
            std::net::TcpStream,
            String,
            String,
            Vec<u8>,
        )> {
            let mut stream = accept_bounded(listener, ACCEPT_TIMEOUT)?;
            let mut reader = std::io::BufReader::new(&mut stream);
            let mut request_line = String::new();
            let _ = reader.read_line(&mut request_line);
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_string();
            let path = parts.next().unwrap_or("").to_string();
            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).is_err()
                    || line.trim_end_matches(['\r', '\n']).is_empty()
                {
                    break;
                }
                if let Some((name, value)) = line.trim_end_matches(['\r', '\n']).split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                }
            }
            let mut body = vec![0u8; content_length];
            let _ = reader.read_exact(&mut body);
            drop(reader);
            Some((stream, method, path, body))
        };
        let write_one = |stream: &mut std::net::TcpStream, body: &[u8]| {
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(body);
            let _ = stream.flush();
        };

        let Some((mut write_stream, method, path, body)) = read_one(&listener) else {
            return;
        };
        accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let _ = tx.send(RecordedRequest { method, path });
        let mutated = serde_json::from_slice::<grax_wire::WireRequest>(&body)
            .map(|request| {
                request.statement == write_statement
                    && request.mode == grax_wire::WireExecutionMode::Write
            })
            .unwrap_or(false);
        let plan = stateful_profile_write_plan();
        let plan_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Plan { plan },
        };
        write_one(
            &mut write_stream,
            &serde_json::to_vec(&plan_response).expect("encode plan response"),
        );

        let Some((mut read_stream, method, path, body)) = read_one(&listener) else {
            return;
        };
        accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let _ = tx.send(RecordedRequest { method, path });
        let recognized_follow_up_read = serde_json::from_slice::<grax_wire::WireRequest>(&body)
            .map(|request| {
                request.statement == read_statement
                    && request.mode == grax_wire::WireExecutionMode::Read
            })
            .unwrap_or(false);
        let rows = if mutated && recognized_follow_up_read {
            let mut props = std::collections::BTreeMap::new();
            props.insert(
                "name".to_string(),
                grax_wire::WireCell::Str("Echo".to_string()),
            );
            vec![vec![grax_wire::WireCell::Node(grax_wire::WireNode {
                db: grax_core::DatabaseId(1),
                id: grax_core::NodeId(1u64),
                labels: vec!["Person".to_string()],
                props,
            })]]
        } else {
            Vec::new()
        };
        let read_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["p".to_string()],
                stats: grax_wire::WireStats {
                    rows_returned: rows.len() as u64,
                },
                rows,
            },
        };
        write_one(
            &mut read_stream,
            &serde_json::to_vec(&read_response).expect("encode read response"),
        );

        listener
            .set_nonblocking(true)
            .expect("set loopback listener non-blocking for the extra accept window");
        let deadline = std::time::Instant::now() + support_loopback::EXTRA_ACCEPT_WINDOW;
        while std::time::Instant::now() < deadline {
            if let Ok((extra, _)) = listener.accept() {
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                drop(extra);
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        if let Ok((extra, _)) = listener.accept() {
            accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            drop(extra);
        }
    });
    (format!("http://{addr}"), rx, accepted, handle)
}

/// Phase 6 Slice 6b, Story 8 (AC4): the stateful fixture's second response is causally derived from
/// whether the first (a `PROFILE` write) was recognized AND the second was recognized as the
/// expected follow-up read -- not scripted independently of either. The `(:Person {name:"Echo"})`
/// row in the second block exists in the response *because* the fixture recorded the write and
/// recognized the read, not because it was hardcoded regardless of either dispatch's own content.
#[test]
fn remote_profile_write_then_read_observes_the_recorded_mutation_not_a_canned_response() {
    let write_statement = "PROFILE CREATE (p:Person {name: 'Echo'}) RETURN p";
    let read_statement = "MATCH (p:Person) WHERE p.name = 'Echo' RETURN p";
    let (url, rx, accepted, handle) =
        start_stateful_profile_server(write_statement, read_statement);

    let input = format!("{write_statement};\n{read_statement};\n:quit\n");
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());
    let requests = drain_requests(rx, handle, 2);

    assert!(
        output.status.success(),
        "expected both statements to succeed, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_request_log(
        &requests,
        &[("POST", "/query"), ("POST", "/query")],
        &accepted,
    );

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let plan = stateful_profile_write_plan();
    let expected_plan_block = grax_cli::render_plan_table(&plan);
    assert!(
        stdout.starts_with(&expected_plan_block),
        "expected the PROFILE write's own profiled plan to render first, got: {stdout:?}"
    );
    for marker in ["rows=", "work=", "time="] {
        assert!(
            expected_plan_block.contains(marker),
            "a PROFILE plan must carry rows/work/time for every operator"
        );
    }

    // Phase 6 Slice 6c, Story 3: with timing on (the default), a PROFILE write's own plan block is
    // now followed by a "PROFILE elapsed: ..." summary line before the statement separator and the
    // next statement's own rendering -- locate the read block after that summary line specifically,
    // not merely after the first newline (which would now land inside the summary line itself).
    let after_plan = &stdout[expected_plan_block.len()..];
    let summary_prefix = "\nPROFILE elapsed: ";
    assert!(
        after_plan.starts_with(summary_prefix),
        "expected a PROFILE elapsed summary line immediately after the plan block, got: \
         {after_plan:?}"
    );
    let after_summary_label = &after_plan[summary_prefix.len()..];
    let summary_line_end = after_summary_label
        .find('\n')
        .expect("expected a newline after the PROFILE elapsed summary line");
    let read_block = &after_summary_label[summary_line_end + 1..];
    let expected_read_prefix = table_prefix(
        vec!["p".to_string()],
        vec![vec![grax_wire::WireCell::Node(grax_wire::WireNode {
            db: grax_core::DatabaseId(1),
            id: grax_core::NodeId(1u64),
            labels: vec!["Person".to_string()],
            props: std::collections::BTreeMap::from([(
                "name".to_string(),
                grax_wire::WireCell::Str("Echo".to_string()),
            )]),
        })]],
    );
    assert!(
        read_block.starts_with(&expected_read_prefix),
        "expected the read to reflect the recorded write's own mutation -- one (:Person \
         {{name:\"Echo\"}}) row, not zero -- got: {read_block:?}"
    );
}

fn rows_response(n: i64) -> Vec<u8> {
    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(n)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    serde_json::to_vec(&response).expect("encode rows response")
}

fn write_response(n: i64) -> Vec<u8> {
    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Write {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(n)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    serde_json::to_vec(&response).expect("encode write response")
}

fn ddl_response(job_id: u32, index_id: u32) -> Vec<u8> {
    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Ddl {
            job_id,
            index_id,
            generation: 1,
            state: grax_wire::WireIndexJobState::Online,
        },
    };
    serde_json::to_vec(&response).expect("encode ddl response")
}

fn ddl_presentation(job_id: u32, index_id: u32) -> grax_cli::DdlPresentation {
    grax_cli::DdlPresentation {
        job_id,
        index_id,
        generation: 1,
        state: grax_wire::WireIndexJobState::Online,
    }
}

/// Builds the exact table text `render_wire_table` (the production remote-path renderer, private to
/// `remote_backend.rs`) would produce for `columns`/`rows`, minus everything from the FINAL
/// `"Elapsed: "` onward -- the real round-trip duration is non-deterministic, so only the
/// deterministic prefix is comparable, matching this codebase's own established convention for table
/// output. Uses `rfind`, not `find`/`split` (holistic-review finding: a `WireCell`'s own rendered text
/// could theoretically contain the literal substring `"Elapsed: "`, which `find`/`split`'s
/// first-occurrence semantics would then use as the cut point instead of the real footer, silently
/// mis-locating the block boundary rather than failing loudly). `render_table` never emits anything
/// after its own footer's `"Elapsed: "` marker, so the rightmost occurrence in this locally-rendered
/// text is always the true footer, regardless of any cell content that happens to precede it.
fn table_prefix(columns: Vec<String>, rows: Vec<Vec<grax_wire::WireCell>>) -> String {
    let mut presented_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let mut presented_row = Vec::with_capacity(row.len());
        for cell in row {
            let text = grax_cli::wire_cell_table_text(&cell).expect("render a plain cell");
            presented_row.push(grax_cli::PresentedCell { text, wire: cell });
        }
        presented_rows.push(presented_row);
    }
    let rendered = grax_cli::render_table(&grax_cli::TablePresentation {
        columns,
        rows: presented_rows,
        elapsed: std::time::Duration::ZERO,
    });
    let anchor = rendered
        .rfind("Elapsed: ")
        .expect("render_table's own output always contains \"Elapsed: \"");
    rendered[..anchor].to_string()
}

/// Given `stdout` and a byte offset `start` at which a `render_table`-shaped elapsed-bearing block
/// begins with the known deterministic `prefix`, returns the offset immediately after that block's
/// own trailing newline (written by `write_rendered_table`) -- letting a caller chain exact-position
/// assertions across a full session's stdout despite one non-deterministic `"Elapsed: ...s"` segment
/// per read/write statement.
fn elapsed_block_end(stdout: &str, start: usize, prefix: &str) -> usize {
    assert!(
        stdout[start..].starts_with(prefix),
        "expected the block at offset {start} to start with the known deterministic prefix, got: \
         {stdout:?}"
    );
    let after_prefix = start + prefix.len();
    let newline_offset = stdout[after_prefix..]
        .find('\n')
        .expect("an elapsed-bearing table block always ends with a newline");
    after_prefix + newline_offset + 1
}

/// The exact `HELP_TEXT` constant `main.rs` writes for `:help` (duplicated, matching this crate's
/// other integration tests' own established convention of hardcoding this known literal -- see
/// `local_open_dispatch.rs`'s own `:help` test).
const HELP_TEXT: &str =
    ":help - show this help\n:quit - exit the shell\n:connect <url> - switch to a remote backend\n\
:open <path> - switch to a local embedded database\n\
:format table|json|ndjson - \
select output format (default: table)\n:timing on|off - show or hide elapsed time (default: on)\n\
:source <file> - run statements from a file\n:schema - show \
interned labels, relationship types, and property keys\n:indexes - show current logical index \
mappings\n:index-job <job-id> - show one durable index job's state, progress, and error\n\
:create-index <label> <property> - synthesize and run CREATE INDEX ON :label(property)\n\
:drop-index <label> <property> - synthesize and run DROP INDEX ON :label(property)\n\
:explain <query> - synthesize and run EXPLAIN <query> (plan only, never executes)\n\
:profile <query> - synthesize and run PROFILE <query> (executes; renders the profiled plan)\n\
:unwind <row-list> <consumer-clause> - bind a bounded scalar row list as r and run UNWIND $rows AS \
r <consumer-clause>\n\
:begin - start \
an explicit write transaction\n:commit - commit the active transaction\n:rollback - discard the \
active transaction";

/// Phase 6 Slice 5, sub-slice 5c, Story 21 (AC10): read, write with returned rows, direct DDL, and
/// both `:create-index`/`:drop-index` sugar forms, dispatched in one connected shell session, each
/// rendered through the shared renderers (`render_table` for the wire-rows cases, `render_ddl_table`
/// for the DDL/sugar cases, both reused verbatim -- `grax-cli` has an auto-detected `[lib]` target via
/// `src/lib.rs`, confirmed by the pre-existing `local_open_dispatch.rs`'s own direct
/// `grax_cli::render_schema` call). Stdout is reconstructed and compared EXACTLY, position by
/// position, in order -- not independent `contains` checks -- via `elapsed_block_end` for the two
/// elapsed-bearing blocks and an exact tail comparison for the three fully deterministic DDL blocks.
#[test]
fn read_write_ddl_and_sugar_dispatch_through_the_shared_renderers() {
    let script = vec![
        ("HTTP/1.1 200 OK", rows_response(1)),
        ("HTTP/1.1 200 OK", write_response(2)),
        ("HTTP/1.1 200 OK", ddl_response(1, 1)),
        ("HTTP/1.1 200 OK", ddl_response(2, 2)),
        ("HTTP/1.1 200 OK", ddl_response(3, 3)),
    ];
    let (url, rx, accepted, handle) = start_scripted_loopback_server(script);

    let input = "RETURN 1;\n\
                 CREATE (n:Person) RETURN n;\n\
                 CREATE INDEX ON :Person(name);\n\
                 :create-index Company name\n\
                 :drop-index Company name\n\
                 :quit\n";
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());
    let requests = drain_requests(rx, handle, 5);

    assert!(
        output.status.success(),
        "expected every statement to succeed, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_request_log(
        &requests,
        &[
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
        ],
        &accepted,
    );

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let read_prefix = table_prefix(
        vec!["n".to_string()],
        vec![vec![grax_wire::WireCell::Int(1)]],
    );
    let write_prefix = table_prefix(
        vec!["n".to_string()],
        vec![vec![grax_wire::WireCell::Int(2)]],
    );
    let direct_ddl = grax_cli::render_ddl_table(&ddl_presentation(1, 1));
    let create_sugar_ddl = grax_cli::render_ddl_table(&ddl_presentation(2, 2));
    let drop_sugar_ddl = grax_cli::render_ddl_table(&ddl_presentation(3, 3));

    let after_read = elapsed_block_end(&stdout, 0, &read_prefix);
    let after_write = elapsed_block_end(&stdout, after_read, &write_prefix);
    let expected_tail = format!("{direct_ddl}\n{create_sugar_ddl}\n{drop_sugar_ddl}\n");
    assert_eq!(
        &stdout[after_write..],
        expected_tail,
        "expected the three DDL statements' own exact rendered output, in order, with nothing else \
         following the write's own block"
    );
}

/// Phase 6 Slice 5, sub-slice 5c, Story 21 (AC10): `:schema`, `:indexes`, `:index-job`, and `:help` --
/// exactly three GETs (never a fourth for `:help`, which sends no request at all). Stdout is compared
/// for EXACT equality against the concatenation of the three real renderer outputs plus `:help`'s own
/// real text, in order -- no substring check (per Cluster 4/5's own hard-won lesson on why those are
/// insufficient, and this cluster's own round-1 review finding on the same theme), mirroring
/// `local_open_dispatch.rs`'s own established `remote_administration_commands_render_through_the_
/// real_renderers_with_one_get_each` convention exactly, extended with `:help`.
#[test]
fn schema_indexes_index_job_and_help() {
    let schema = grax_wire::WireSchemaResponse {
        format_version: grax_wire::WireVersion::CURRENT,
        labels: vec!["Person".to_string(), "Company".to_string()],
        relationship_types: vec!["KNOWS".to_string()],
        property_keys: vec!["name".to_string(), "age".to_string()],
    };
    let indexes = grax_wire::WireIndexList {
        format_version: grax_wire::WireVersion::CURRENT,
        indexes: vec![grax_wire::WireIndexDescriptor {
            label: "Person".to_string(),
            property: "name".to_string(),
            index_id: 1,
            generation: 1,
            state: grax_wire::WireIndexState::Online,
        }],
    };
    let index_job = grax_wire::WireIndexJob {
        format_version: grax_wire::WireVersion::CURRENT,
        job_id: 42,
        kind: grax_wire::WireJobKind::Create,
        index_id: 7,
        generation: 3,
        label: "Person".to_string(),
        property: "name".to_string(),
        state: grax_wire::WireIndexJobState::Failed,
        error: Some("build failed: disk full".to_string()),
        progress: Some("123456789012345".to_string()),
    };

    let script = vec![
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&schema).expect("encode schema"),
        ),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&indexes).expect("encode indexes"),
        ),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&index_job).expect("encode index job"),
        ),
    ];
    let (url, rx, accepted, handle) = start_scripted_loopback_server(script);

    let output = run_grax_with_stdin(
        &["connect", &url],
        b":schema\n:indexes\n:index-job 42\n:help\n:quit\n",
    );
    let requests = drain_requests(rx, handle, 3);

    assert!(
        output.status.success(),
        "expected every command to succeed, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_request_log(
        &requests,
        &[
            ("GET", "/schema"),
            ("GET", "/indexes"),
            ("GET", "/index-jobs/42"),
        ],
        &accepted,
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let expected = format!(
        "{}\n{}\n{}\n{}\n",
        grax_cli::render_schema(&schema),
        grax_cli::render_indexes(&indexes),
        grax_cli::render_index_job(&index_job),
        HELP_TEXT,
    );
    assert_eq!(
        stdout, expected,
        "expected stdout to be exactly the three renderers' own real output plus :help's own real \
         text, in order, and nothing else"
    );
}

/// Phase 6 Slice 5, sub-slice 5c, Story 21 (AC10): `:source`, `:format`, and `:quit` -- exactly two
/// `POST /query` requests (the sourced read and the later JSON-formatted read), proving `:format` and
/// `:quit` send no request of their own. Stdout is reconstructed and compared exactly: the sourced
/// read's own elapsed-bearing table block, followed immediately by the second read's own exact
/// `render_json` output, with nothing else.
#[test]
fn source_format_and_quit() {
    let script = vec![
        ("HTTP/1.1 200 OK", rows_response(1)),
        ("HTTP/1.1 200 OK", rows_response(2)),
    ];
    let (url, rx, accepted, handle) = start_scripted_loopback_server(script);

    let script_path = tmp("sourced-read");
    std::fs::write(&script_path, "RETURN 1;\n").expect("write sourced script");

    let input = format!(
        ":source {}\n:format json\nRETURN 2;\n:quit\n",
        script_path.to_str().unwrap()
    );
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());
    let requests = drain_requests(rx, handle, 2);

    let _ = std::fs::remove_file(&script_path);

    assert!(
        output.status.success(),
        "expected every statement to succeed, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_request_log(
        &requests,
        &[("POST", "/query"), ("POST", "/query")],
        &accepted,
    );

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let sourced_prefix = table_prefix(
        vec!["n".to_string()],
        vec![vec![grax_wire::WireCell::Int(1)]],
    );
    let json_expected =
        grax_cli::render_json(&["n".to_string()], &[vec![grax_wire::WireCell::Int(2)]])
            .expect("render the canonical JSON output");

    let after_sourced = elapsed_block_end(&stdout, 0, &sourced_prefix);
    let expected_tail = format!("{json_expected}\n");
    assert_eq!(
        &stdout[after_sourced..],
        expected_tail,
        "expected the second, JSON-formatted read's own exact output immediately after the sourced \
         read's own block, with nothing else"
    );
}

/// Phase 6 Slice 6, sub-slice 6c, Story 2 (AC4): `:timing off` sends no request of its own (exactly
/// one `POST /query` total, for the one real read), and the read's own rendering has no elapsed
/// component at all -- unlike `source_format_and_quit`'s own table block, this one needs no
/// non-deterministic-suffix split: with timing off, `render_table_timed` never emits an `Elapsed`
/// segment, so the entire block is exactly reproducible and comparable with `assert_eq!`.
#[test]
fn timing_off_sends_no_request_and_suppresses_elapsed_in_a_later_remote_read() {
    let script = vec![("HTTP/1.1 200 OK", rows_response(1))];
    let (url, rx, accepted, handle) = start_scripted_loopback_server(script);

    let input = ":timing off\nRETURN 1;\n:quit\n";
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());
    let requests = drain_requests(rx, handle, 1);

    assert!(
        output.status.success(),
        "expected the read to succeed, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_request_log(&requests, &[("POST", "/query")], &accepted);

    let expected = grax_cli::render_table_timed(
        &grax_cli::TablePresentation {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_cli::PresentedCell {
                text: grax_cli::wire_cell_table_text(&grax_wire::WireCell::Int(1))
                    .expect("render a plain cell"),
                wire: grax_wire::WireCell::Int(1),
            }]],
            elapsed: std::time::Duration::ZERO,
        },
        grax_cli::TimingSelection::Off,
    );
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert_eq!(
        stdout,
        format!("{expected}\n"),
        ":timing off must suppress the elapsed component of the remote read's own rendering, with \
         nothing else in stdout"
    );
    assert!(
        !stdout.contains("Elapsed"),
        "sanity check: the exact-comparison expected string above must genuinely contain no \
         Elapsed marker, got: {stdout:?}"
    );
}

/// Phase 6 Slice 5, sub-slice 5c, Story 21 (AC10): `:begin`, `:commit`, `:rollback` are each rejected
/// with the exact approved embedded-only message, send zero requests, and neither block nor alter the
/// two real reads surrounding them in the same mixed session -- this test owns pinning the
/// complete, ordered request log of that mixed session. Rejections print to STDERR (not stdout);
/// stderr is compared for exact equality against the three rejection lines and nothing else, and
/// stdout is reconstructed exactly as the two reads' own blocks back to back with nothing in
/// between.
#[test]
fn begin_commit_rollback_are_rejected_with_no_request_and_no_transaction_state() {
    let script = vec![
        ("HTTP/1.1 200 OK", rows_response(1)),
        ("HTTP/1.1 200 OK", rows_response(2)),
    ];
    let (url, rx, accepted, handle) = start_scripted_loopback_server(script);

    let output = run_grax_with_stdin(
        &["connect", &url],
        b"RETURN 1;\n:commit\n:rollback\nRETURN 2;\n:begin\n:quit\n",
    );
    let requests = drain_requests(rx, handle, 2);

    assert_request_log(
        &requests,
        &[("POST", "/query"), ("POST", "/query")],
        &accepted,
    );
    assert_eq!(
        output.status.code(),
        Some(1),
        "expected the three rejections to make the overall run report failure, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    let expected_stderr = "error: transactions require embedded mode (`grax open`)\n".repeat(3)
        + "error: stopped because `:begin` did not start a transaction: the rest of the input was \
           not run\n";
    assert_eq!(
        stderr, expected_stderr,
        "expected the three rejection lines and the stop at `:begin`"
    );

    // The second read's own success below proves session continuity: the three rejections neither
    // crashed nor blocked the shell. It does NOT, by itself, prove no transaction state was entered --
    // `RemoteBackend::transaction_is_active()` is a hardcoded `false` literal, so `dispatch_line`'s own
    // idle/active routing (`main.rs`) always consults that same hardcoded value regardless of any
    // hypothetical hidden state, and would route the second read through the idle path either way
    // (round-2 review finding: the original comment here reasoned backwards from this same fact).
    // "No transaction state" is instead proven structurally, by the dispatch code's own control flow
    // (`main.rs`'s shared `:begin`/`:commit`/`:rollback` arms check `transaction_capable()` and return
    // this exact rejection BEFORE ever calling `begin_transaction`/`commit_transaction`/
    // `rollback_transaction` at all -- no backend transaction method is ever invoked) plus the exact
    // stderr match above (the incapable-backend diagnostic, not a transaction-specific one), together
    // with the existing internal unit test that asserts only `transaction_capable()` is called for
    // this exact scenario.
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let first_prefix = table_prefix(
        vec!["n".to_string()],
        vec![vec![grax_wire::WireCell::Int(1)]],
    );
    let second_prefix = table_prefix(
        vec!["n".to_string()],
        vec![vec![grax_wire::WireCell::Int(2)]],
    );
    let after_first = elapsed_block_end(&stdout, 0, &first_prefix);
    let after_second = elapsed_block_end(&stdout, after_first, &second_prefix);
    assert_eq!(
        after_second,
        stdout.len(),
        "expected nothing to follow the second read's own block, got: {stdout:?}"
    );
}

/// A one-node, non-profiled plan document (Phase 6 Slice 6, sub-slice 6c, Story 8) -- the response
/// the new ordered-inventory test below returns for the `:explain` sugar command, mirroring this
/// file's own existing `stateful_profile_write_plan` shape but with `profile: None`, matching a real
/// EXPLAIN admission's own document contract (an explained node carries no `WirePlanProfile`).
fn explain_plan() -> grax_wire::WirePlanDocument {
    grax_wire::WirePlanDocument {
        segments: vec![grax_wire::WirePlanNode {
            id: 0,
            name: "AllNodesScan".to_string(),
            args: Vec::new(),
            children: Vec::new(),
            profile: None,
        }],
    }
}

/// Phase 6 Slice 6, sub-slice 6c, Story 8 (AC7): one explicit ordered walk over 11 of the 12
/// CONNECTION-NEUTRAL commands (`:quit` is the 12th, sent last) against one scripted server,
/// followed by the transaction trio. This test does not itself dispatch `:open`/`:connect` as
/// mid-session commands -- this session's own `connect` invocation is only the process-level
/// entrypoint, not a proof that the `:connect` COMMAND was reached -- nor does its embedded
/// counterpart (`local_open_dispatch.rs`'s
/// `embedded_ordered_command_inventory_covers_every_connection_neutral_command_and_a_connect_switch`)
/// dispatch `:open` as a mid-session command; both commands have their own separate, pre-existing
/// switch coverage elsewhere in this crate (see that embedded test's own doc comment for the
/// complete pointer). The transaction trio (each rejected, zero requests) follows. A gap analysis
/// of this file found no existing test combining more
/// than ~5 distinct commands in one session, and found `:explain`/`:profile`'s own SUGAR forms
/// (as opposed to the literal `EXPLAIN`/`PROFILE` keyword) never dispatched against a remote target
/// anywhere in this crate before this pass -- this test closes both gaps at once. `:timing off` is
/// set partway through and never re-enabled, so every later plan/table render is fully
/// deterministic (fact 5 of this pass's own plan: `remote_backend.rs`'s own `.then_some(..)` means
/// no summary line is ever attached while timing is off) and the entire session's stdout is
/// reconstructed and compared with one exact `assert_eq!`, not independent substring checks.
#[test]
fn remote_ordered_command_inventory_covers_every_connection_neutral_command_and_rejects_the_transaction_trio(
) {
    let schema = grax_wire::WireSchemaResponse {
        format_version: grax_wire::WireVersion::CURRENT,
        labels: vec!["Company".to_string()],
        relationship_types: Vec::new(),
        property_keys: vec!["name".to_string()],
    };
    let indexes = grax_wire::WireIndexList {
        format_version: grax_wire::WireVersion::CURRENT,
        indexes: Vec::new(),
    };
    let index_job = grax_wire::WireIndexJob {
        format_version: grax_wire::WireVersion::CURRENT,
        job_id: 42,
        kind: grax_wire::WireJobKind::Create,
        index_id: 7,
        generation: 3,
        label: "Company".to_string(),
        property: "name".to_string(),
        state: grax_wire::WireIndexJobState::Online,
        error: None,
        progress: None,
    };

    let script_path = tmp("inventory-sourced-read");
    std::fs::write(&script_path, "RETURN 2;\n").expect("write sourced script");

    let script = vec![
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&schema).expect("encode schema"),
        ),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&indexes).expect("encode indexes"),
        ),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&index_job).expect("encode index job"),
        ),
        ("HTTP/1.1 200 OK", ddl_response(1, 1)),
        ("HTTP/1.1 200 OK", ddl_response(2, 1)),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Plan {
                    plan: explain_plan(),
                },
            })
            .expect("encode explain plan response"),
        ),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Plan {
                    plan: stateful_profile_write_plan(),
                },
            })
            .expect("encode profile plan response"),
        ),
        ("HTTP/1.1 200 OK", rows_response(2)),
    ];
    let (url, rx, accepted, handle) = start_scripted_loopback_server(script);

    let input = format!(
        ":help\n\
         :schema\n\
         :indexes\n\
         :index-job 42\n\
         :create-index Company name\n\
         :drop-index Company name\n\
         :format json\n\
         :format table\n\
         :timing off\n\
         :explain MATCH (n) RETURN n;\n\
         :profile CREATE (m:Marker) RETURN m;\n\
         :source {}\n\
         :commit\n\
         :rollback\n\
         :begin\n\
         :quit\n",
        script_path.to_str().unwrap()
    );
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());
    let requests = drain_requests(rx, handle, 8);

    let _ = std::fs::remove_file(&script_path);

    assert_eq!(
        output.status.code(),
        Some(1),
        "expected the three rejected transaction commands to make the overall run report \
         failure, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_request_log(
        &requests,
        &[
            ("GET", "/schema"),
            ("GET", "/indexes"),
            ("GET", "/index-jobs/42"),
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
        ],
        &accepted,
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    let expected_stderr = "error: transactions require embedded mode (`grax open`)\n".repeat(3)
        + "error: stopped because `:begin` did not start a transaction: the rest of the input was \
           not run\n";
    assert_eq!(
        stderr, expected_stderr,
        "expected the three rejection lines and the stop at `:begin`"
    );

    let create_sugar_ddl = grax_cli::render_ddl_table(&ddl_presentation(1, 1));
    let drop_sugar_ddl = grax_cli::render_ddl_table(&ddl_presentation(2, 1));
    let explain_block = grax_cli::render_plan_table(&explain_plan());
    let profile_block = grax_cli::render_plan_table(&stateful_profile_write_plan());
    let sourced_read = grax_cli::render_table_timed(
        &grax_cli::TablePresentation {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_cli::PresentedCell {
                text: grax_cli::wire_cell_table_text(&grax_wire::WireCell::Int(2))
                    .expect("render a plain cell"),
                wire: grax_wire::WireCell::Int(2),
            }]],
            elapsed: std::time::Duration::ZERO,
        },
        grax_cli::TimingSelection::Off,
    );

    let expected_stdout = format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n",
        HELP_TEXT,
        grax_cli::render_schema(&schema),
        grax_cli::render_indexes(&indexes),
        grax_cli::render_index_job(&index_job),
        create_sugar_ddl,
        drop_sugar_ddl,
        explain_block,
        profile_block,
        sourced_read,
    );
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert_eq!(
        stdout, expected_stdout,
        "expected the complete ordered inventory's own stdout, exactly, with nothing else"
    );
}
