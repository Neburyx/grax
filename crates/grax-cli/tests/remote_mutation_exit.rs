//! Process-level integration coverage for Phase 6 Slice 5, sub-slice 5c, Story 19 (AC6, the
//! process-level half): every non-interactive adapter (`-c`, piped stdin, `:source`) reports the
//! correct, pairwise-distinct exit status for a definitive remote-mutation success (`0`), a
//! definitive remote-mutation failure (`1`), and an uncertain remote-mutation outcome (`2`) -- and a
//! later successful statement never erases an earlier uncertainty, for both the top-level
//! accumulator and the sourced-file accumulator.
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 6/7: `tmp`/`run_grax`/`run_grax_with_stdin` now delegate to
//! the shared `tests/support/{database,process}.rs` facade -- naming-only differences (the
//! generated temp file's tag prefix and extension for `tmp`; otherwise identical behavior). This
//! file's own scripted-response server keeps its local `ScriptedResponse`/
//! `start_scripted_loopback_server` -- like `local_open_dispatch.rs`'s own analogous richer
//! scripted-response fixture, it needs `CloseWithoutResponding`/`RespondRaw` variants the shared
//! `support::loopback::start_scripted_loopback_server` (plain `(status, body)` pairs only) does
//! not support, and support's own five files stay unchanged by this pass.

#![forbid(unsafe_code)]

use std::io::Write as _;

#[path = "support/mod.rs"]
mod support;
use support::database as support_database;
use support::process as support_process;

fn tmp(tag: &str) -> std::path::PathBuf {
    support_database::tmp_path(tag)
}

fn run_grax(args: &[&str]) -> std::process::Output {
    support_process::run_grax_null_stdin(args)
}

/// Spawn the binary, write `input` to its stdin, then close that handle before waiting so the child
/// observes EOF after exactly the supplied bytes.
fn run_grax_with_stdin(args: &[&str], input: &[u8]) -> std::process::Output {
    support_process::run_grax_with_stdin(args, input)
}

/// One scripted server behavior for one accepted connection, in
/// [`start_scripted_loopback_server`]'s own accept-order sequence -- duplicated (trimmed to the two
/// variants this file needs) from `local_open_dispatch.rs`'s own established precedent.
enum ScriptedResponse {
    /// Read the request fully, then reply with this exact status line and raw body bytes, with a
    /// `Content-Length` header matching the body's own real length.
    Respond(&'static str, Vec<u8>),
    /// Read the request fully, then close the connection without writing any response at all -- the
    /// post-dispatch transport-loss scenario.
    CloseWithoutResponding,
    /// Read the request fully, then write these exact bytes verbatim -- no `Content-Length` is computed
    /// for the caller. Added by sub-slice 5e's holistic-review follow-up so a response can DECLARE a
    /// length it does not send, which is the only way to reach the over-cap rejection path from a real
    /// process.
    RespondRaw(&'static [u8]),
}

/// A loopback server that accepts a fixed *sequence* of connections, replying to each with the next
/// entry of `script` in order -- a `connect <url>` session is fixed to one URL for its whole
/// lifetime, so proving a sequence of distinct outcomes across one session's successive statements
/// requires one fixed listener address serving that sequence.
fn start_scripted_loopback_server(
    script: Vec<ScriptedResponse>,
) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{BufRead as _, Read as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let handle = std::thread::spawn(move || {
        for step in script {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut reader = std::io::BufReader::new(&mut stream);
            let mut request_line = String::new();
            let _ = reader.read_line(&mut request_line);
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
            let mut request_body = vec![0u8; content_length];
            let _ = reader.read_exact(&mut request_body);

            match step {
                ScriptedResponse::Respond(status_line, body) => {
                    let _ = write!(
                        stream,
                        "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                         Connection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(&body);
                    let _ = stream.flush();
                }
                ScriptedResponse::CloseWithoutResponding => {
                    // `stream` drops here, closing the connection with no response written at all.
                }
                ScriptedResponse::RespondRaw(raw) => {
                    let _ = stream.write_all(raw);
                    let _ = stream.flush();
                }
            }
        }
    });
    (format!("http://{addr}"), handle)
}

const WRITE_STATEMENT: &str = "CREATE (n:Person) RETURN n;";

fn committed_response() -> Vec<u8> {
    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Committed,
    };
    serde_json::to_vec(&response).expect("encode committed response")
}

fn definitive_failure_response() -> Vec<u8> {
    let failure = grax_wire::WireErrorResponse {
        format_version: grax_wire::WireVersion::CURRENT,
        code: grax_wire::WireErrorCode::InvalidQuery,
        message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::InvalidQuery)
            .public_message()
            .to_string(),
        partial_plan: None,
    };
    serde_json::to_vec(&failure).expect("encode failure response")
}

/// Phase 6 Slice 5, sub-slice 5c, Story 19 (AC6): `-c` reports exit status `0` for a definitive
/// remote-mutation success, `1` for a definitive remote-mutation failure, and `2` for an uncertain
/// (post-dispatch transport loss) outcome -- pairwise distinct, asserted explicitly rather than left
/// implicit in three separate test functions.
#[test]
fn dash_c_reports_pairwise_distinct_statuses_for_success_failure_and_uncertainty() {
    let (url, handle) = start_scripted_loopback_server(vec![ScriptedResponse::Respond(
        "HTTP/1.1 200 OK",
        committed_response(),
    )]);
    let success = run_grax(&["connect", &url, "-c", WRITE_STATEMENT]);
    handle.join().expect("server thread must not panic");
    let success_code = success.status.code();

    let (url, handle) = start_scripted_loopback_server(vec![ScriptedResponse::Respond(
        "HTTP/1.1 500 Internal Server Error",
        definitive_failure_response(),
    )]);
    let failure = run_grax(&["connect", &url, "-c", WRITE_STATEMENT]);
    handle.join().expect("server thread must not panic");
    let failure_code = failure.status.code();

    let (url, handle) =
        start_scripted_loopback_server(vec![ScriptedResponse::CloseWithoutResponding]);
    let uncertain = run_grax(&["connect", &url, "-c", WRITE_STATEMENT]);
    handle.join().expect("server thread must not panic");
    let uncertain_code = uncertain.status.code();

    assert_eq!(
        success_code,
        Some(0),
        "expected a definitive success to exit 0, stderr {:?}",
        String::from_utf8_lossy(&success.stderr)
    );
    assert_eq!(
        failure_code,
        Some(1),
        "expected a definitive failure to exit 1, stderr {:?}",
        String::from_utf8_lossy(&failure.stderr)
    );
    assert_eq!(
        uncertain_code,
        Some(2),
        "expected an uncertain outcome to exit 2, stderr {:?}",
        String::from_utf8_lossy(&uncertain.stderr)
    );

    assert_ne!(
        success_code, failure_code,
        "0 and 1 must be pairwise distinct"
    );
    assert_ne!(
        success_code, uncertain_code,
        "0 and 2 must be pairwise distinct"
    );
    assert_ne!(
        failure_code, uncertain_code,
        "1 and 2 must be pairwise distinct"
    );
}

/// Phase 6 Slice 5, sub-slice 5c, Story 19 (AC6): piped stdin preserves exit status `2` across a
/// later successful statement -- `run_plain_shell`'s own top-level `RecoverableFailure` accumulation
/// (Phase 6 Slice 5, sub-slice 5c, Story 16) proven end to end with a genuinely reachable
/// `OutcomeUnknown`, now that Story 17 lifted the mutation admission gate.
#[test]
fn piped_stdin_preserves_status_2_through_a_later_successful_statement() {
    let (url, handle) = start_scripted_loopback_server(vec![
        ScriptedResponse::CloseWithoutResponding,
        ScriptedResponse::Respond("HTTP/1.1 200 OK", committed_response()),
    ]);

    let input = format!("{WRITE_STATEMENT}\n{WRITE_STATEMENT}\n:quit\n");
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());
    handle.join().expect("server thread must not panic");

    assert_eq!(
        output.status.code(),
        Some(2),
        "expected the earlier uncertainty to survive the later success, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Phase 6 Slice 5, sub-slice 5c, Story 19 (AC6): an uncertain statement inside a `:source`d file,
/// followed by a later successful top-level statement, still exits `2` -- proving `source_file`'s own
/// accumulator (Story 16's own round-1 review fix: `file_failure.or(...)`, not a hardcoded overwrite)
/// combined with the top-level accumulator correctly preserves uncertainty across the sourced-file
/// boundary, end to end, with a genuinely reachable `OutcomeUnknown` for the first time.
#[test]
fn sourced_statement_preserves_status_2_through_a_later_successful_top_level_statement() {
    let (url, handle) = start_scripted_loopback_server(vec![
        ScriptedResponse::CloseWithoutResponding,
        ScriptedResponse::Respond("HTTP/1.1 200 OK", committed_response()),
    ]);

    let script_path = tmp("sourced-uncertain-statement");
    std::fs::write(&script_path, format!("{WRITE_STATEMENT}\n")).expect("write sourced script");

    let input = format!(
        ":source {}\n{WRITE_STATEMENT}\n:quit\n",
        script_path.to_str().unwrap()
    );
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());
    handle.join().expect("server thread must not panic");

    let _ = std::fs::remove_file(&script_path);

    assert_eq!(
        output.status.code(),
        Some(2),
        "expected the sourced statement's own uncertainty to survive the later top-level success, \
         stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Sub-slice 5e holistic-review follow-up (the end-to-end half of the `ProtocolOrConsumer` exit-code
/// fix): a mutation whose response declares a `Content-Length` above the client's cap exits **2**, not
/// **1**, from a real `grax` process.
///
/// This is the case the fix is about, and nothing here covered it before:
/// `dash_c_reports_pairwise_distinct_statuses_for_success_failure_and_uncertainty` reaches exit 1 with a
/// *definitive server failure* and exit 2 with a *transport loss*, so both of its paths were already
/// correct and neither touched this one. The over-cap response is rejected by `read_response` after the
/// status line and headers and BEFORE a single body byte, so the client cannot know whether the write
/// committed -- reporting a definitive failure would tell a script the write did not happen.
///
/// The declared length is deliberately larger than `MAX_RESPONSE_BYTES` while the actual body sent is
/// empty, which is exactly what makes it an over-cap *declaration* rather than a truncated read: the
/// cap check fires on the header alone, so the client never waits for the un-sent body.
#[test]
fn dash_c_reports_status_2_for_a_mutation_whose_response_declares_an_over_cap_length() {
    const OVER_CAP: &[u8] =
        b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\nConnection: close\r\n\r\n";

    let (url, handle) =
        start_scripted_loopback_server(vec![ScriptedResponse::RespondRaw(OVER_CAP)]);
    let output = run_grax(&["connect", &url, "-c", WRITE_STATEMENT]);
    handle.join().expect("server thread must not panic");

    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    assert_eq!(
        output.status.code(),
        Some(2),
        "an over-cap declared response length leaves a DISPATCHED mutation's commit status unknown, so \
         the process must exit 2 (uncertain), never 1 (definitive failure), stderr {stderr:?}"
    );
    assert!(
        stderr.contains("the client cannot know whether the mutation committed"),
        "the diagnostic must state the uncertainty rather than reading as a purely client-side \
         problem, stderr {stderr:?}"
    );
}

/// A server that accepts and never answers ends an administration command after the response bound.
#[test]
fn command_mode_administration_command_ends_when_the_server_never_answers() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let url = format!(
        "http://{}",
        listener.local_addr().expect("loopback address")
    );
    std::thread::spawn(move || {
        let held: Vec<_> = listener.incoming().collect();
        drop(held);
    });

    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(["connect", &url, "-c", ":schema"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("failed to spawn the grax binary");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while child.try_wait().expect("poll the grax binary").is_none() {
        if std::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("`:schema` against a silent server did not end");
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let output = child.wait_with_output().expect("collect the output");

    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("error: :schema failed: no complete answer from {url} within 30 s; nothing was changed\n")
    );
}
