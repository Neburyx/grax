//! Process-level integration coverage for the `grax open <path>` command boundary — proves
//! sub-slice 1b's AC3 (an open failure is actionable and never shows a usable prompt), the
//! immediate-EOF positive control, the single-statement read/execute/render happy path and its
//! failure branches (AC1), and the stream-exhaustion statement loop over the same open database
//! (AC2), by spawning the actual compiled binary.

#![forbid(unsafe_code)]

use std::io::Write as _;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    from_json, WireCell, WireNdjsonRecord, WireResponse, WireResponseBody, WireTerminalBody,
};

#[path = "support/mod.rs"]
mod support;
use support::database as support_database;
use support::diagnostics::{expected_unbound_create_warning, source_announcement};
use support::loopback as support_loopback;
use support::process as support_process;

// Phase 6 Slice 8, sub-slice 8b, Story 3: `tmp`/`run_grax_with_stdin` now delegate to the shared
// `tests/support/{database,process}.rs` fixtures (identical behavior; only the tag string in the
// generated temp filename differs), so this file's own `sugar_registration_ids_feed_directly_into_index_job`
// and `embedded_ordered_command_inventory_covers_every_connection_neutral_command_and_a_connect_switch`
// consume the same facility the new `phase6_gate`/`phase6_snap` canonical witnesses do. `run_grax`/
// `run_grax_null_stdin` have no canonical-witness counterpart yet and remain local.
fn tmp(tag: &str) -> PathBuf {
    support_database::tmp_path(tag)
}

fn empty_database_fixture(tag: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(database);
    (authority, path)
}

fn run_grax(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(args)
        .output()
        .expect("failed to spawn the grax binary")
}

fn run_grax_null_stdin(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("failed to spawn the grax binary")
}

fn run_grax_with_stdin(args: &[&str], input: &[u8]) -> std::process::Output {
    support_process::run_grax_with_stdin(args, input)
}

/// Like [`run_grax_with_stdin`], but also sets one environment variable on the child -- kept as a
/// separate helper rather than adding an `env` parameter to every existing call site.
fn run_grax_with_stdin_and_env(
    args: &[&str],
    input: &[u8],
    env_key: &str,
    env_value: &std::ffi::OsStr,
) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(args)
        .env(env_key, env_value)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to spawn the grax binary");
    {
        let mut stdin = child.stdin.take().expect("child stdin was piped");
        stdin
            .write_all(input)
            .expect("failed to write to child stdin");
    }
    child
        .wait_with_output()
        .expect("failed to wait for the grax binary")
}

/// Create a real database seeded with `(Ada:Person)-[:KNOWS {since: 2020}]->(Bob:Person)` and
/// return its path, with the creating handle already dropped.
fn seeded_person_knows_fixture(tag: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let db =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();

    let w = db.handle().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let since = w.intern_propkey("since").unwrap();

    let mut ada_props = grax::PropMap::new();
    ada_props.insert(name, grax::Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], ada_props).unwrap();

    let mut bob_props = grax::PropMap::new();
    bob_props.insert(name, grax::Value::Str("Bob".to_string()));
    let bob = w.create_node(vec![person], bob_props).unwrap();

    let mut knows_props = grax::PropMap::new();
    knows_props.insert(since, grax::Value::Int(2020));
    w.create_edge(ada, bob, knows, knows_props).unwrap();

    w.commit().unwrap();
    drop(db);
    (authority, path)
}

fn owned_seeded_person_knows_fixture(tag: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    let db = owned.handle();

    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let since = w.intern_propkey("since").unwrap();

    let mut ada_props = grax::PropMap::new();
    ada_props.insert(name, grax::Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], ada_props).unwrap();

    let mut bob_props = grax::PropMap::new();
    bob_props.insert(name, grax::Value::Str("Bob".to_string()));
    let bob = w.create_node(vec![person], bob_props).unwrap();

    let mut knows_props = grax::PropMap::new();
    knows_props.insert(since, grax::Value::Int(2020));
    w.create_edge(ada, bob, knows, knows_props).unwrap();

    w.commit().unwrap();
    drop(owned);
    (authority, path)
}

/// Create a real database seeded with one `(Ada:Person)-[:KNOWS {since: 2020}]->(Ada:Person)`
/// self-loop, where `Ada`'s properties additionally carry the full canonical special-value set --
/// the same fixture shape 3a's `machine_rendering.rs` proved directly against the renderer
/// functions, reused here to prove the same fidelity through the actual `:format` command
/// boundary. Returns the seeded path together with the database's own id (captured before drop,
/// stable across reopen), the node id, and the edge id.
fn tagged_command_fixture(
    tag: &str,
) -> (
    TemporaryCleanupAuthority,
    PathBuf,
    grax::DatabaseId,
    grax::NodeId,
    grax::EdgeId,
) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let db =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    let expected_db = db.handle().database_id();

    let w = db.handle().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let large_pos_key = w.intern_propkey("large_pos").unwrap();
    let large_neg_key = w.intern_propkey("large_neg").unwrap();
    let nan_key = w.intern_propkey("nan").unwrap();
    let pos_inf_key = w.intern_propkey("pos_inf").unwrap();
    let neg_inf_key = w.intern_propkey("neg_inf").unwrap();
    let neg_zero_key = w.intern_propkey("neg_zero").unwrap();
    let raw_bytes_key = w.intern_propkey("raw_bytes").unwrap();
    let tags_key = w.intern_propkey("tags").unwrap();
    let since = w.intern_propkey("since").unwrap();

    let mut nested = std::collections::BTreeMap::new();
    nested.insert("k".to_string(), grax::Value::Int(1));

    let mut ada_props = grax::PropMap::new();
    ada_props.insert(large_pos_key, grax::Value::Int(9_007_199_254_740_992_i64));
    ada_props.insert(large_neg_key, grax::Value::Int(-9_007_199_254_740_992_i64));
    ada_props.insert(nan_key, grax::Value::Float(f64::NAN));
    ada_props.insert(pos_inf_key, grax::Value::Float(f64::INFINITY));
    ada_props.insert(neg_inf_key, grax::Value::Float(f64::NEG_INFINITY));
    ada_props.insert(neg_zero_key, grax::Value::Float(-0.0_f64));
    ada_props.insert(
        raw_bytes_key,
        grax::Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]),
    );
    ada_props.insert(tags_key, grax::Value::Map(nested));
    let ada = w.create_node(vec![person], ada_props).unwrap();

    let mut knows_props = grax::PropMap::new();
    knows_props.insert(since, grax::Value::Int(2020));
    let ada_knows_ada = w.create_edge(ada, ada, knows, knows_props).unwrap();

    w.commit().unwrap();
    drop(db);
    (authority, path, expected_db, ada, ada_knows_ada)
}

/// Create a real database seeded with
/// `(Ada:Person)-[:KNOWS {since: 2020}]->(Bob:Person)-[:KNOWS {since: 2021}]->(Cyd:Person)`
/// and return its path, with the creating handle already dropped.
fn seeded_person_knows_chain_fixture(tag: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let db =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();

    let w = db.handle().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let since = w.intern_propkey("since").unwrap();

    let mut ada_props = grax::PropMap::new();
    ada_props.insert(name, grax::Value::Str("Ada".to_string()));
    let ada = w.create_node(vec![person], ada_props).unwrap();

    let mut bob_props = grax::PropMap::new();
    bob_props.insert(name, grax::Value::Str("Bob".to_string()));
    let bob = w.create_node(vec![person], bob_props).unwrap();

    let mut cyd_props = grax::PropMap::new();
    cyd_props.insert(name, grax::Value::Str("Cyd".to_string()));
    let cyd = w.create_node(vec![person], cyd_props).unwrap();

    let mut first_knows_props = grax::PropMap::new();
    first_knows_props.insert(since, grax::Value::Int(2020));
    w.create_edge(ada, bob, knows, first_knows_props).unwrap();

    let mut second_knows_props = grax::PropMap::new();
    second_knows_props.insert(since, grax::Value::Int(2021));
    w.create_edge(bob, cyd, knows, second_knows_props).unwrap();

    w.commit().unwrap();
    drop(db);
    (authority, path)
}

/// Sub-slice 3d (AC3, no-prompt portion): a non-interactive session emits no prompt at all --
/// immediate EOF with nothing dispatched produces empty stdout, not the interactive prompt text.
#[test]
fn successful_open_with_immediate_eof_exits_cleanly_without_output() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("immediate-eof").unwrap());
    let path = authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned);

    let output = run_grax_null_stdin(&["open", path.to_str().unwrap()]);

    assert!(output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"");

    authority.checked_cleanup().unwrap();
}

#[test]
fn nonexistent_database_reports_path_and_engine_error_without_prompt() {
    let path = tmp("missing");

    let engine_message = match grax::Database::open(&path) {
        Ok(_) => panic!("expected open of a nonexistent path to fail"),
        Err(error) => error.to_string(),
    };
    assert!(!path.exists());

    let output = run_grax(&["open", path.to_str().unwrap()]);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    let expected_stderr = format!("error: failed to open database {path:?}: {engine_message}\n");
    assert_eq!(output.stderr, expected_stderr.as_bytes());

    let stdout_text = String::from_utf8_lossy(&output.stdout);
    let stderr_text = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout_text.contains("grax> "));
    assert!(!stderr_text.contains("grax> "));

    let _ = std::fs::remove_file(&path);
}

#[test]
fn missing_arguments_print_usage_and_fail() {
    for args in [Vec::<&str>::new(), vec!["open"]] {
        let output = run_grax(&args);
        assert!(!output.status.success());
        assert_eq!(output.stdout, b"");
        assert_eq!(output.stderr, b"Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n");
    }
}

#[test]
fn unknown_subcommand_and_extra_argument_print_usage_and_fail() {
    // Phase 6 Slice 5, sub-slice 5b, Story 5: `connect` is now a recognized subcommand (see
    // `connect_subcommand_selects_the_remote_backend` below), so this exercises a genuinely
    // unrecognized one instead.
    let unknown = run_grax(&["frobnicate", "somewhere"]);
    assert!(!unknown.status.success());
    assert_eq!(unknown.stdout, b"");
    assert_eq!(
        unknown.stderr,
        b"Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n"
    );

    // The existence of this path is irrelevant: rejection must happen at argv validation, before
    // any `Database::open` attempt.
    let extra = run_grax(&["open", "/does/not/matter", "extra"]);
    assert!(!extra.status.success());
    assert_eq!(extra.stdout, b"");
    assert_eq!(
        extra.stderr,
        b"Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n"
    );
}

/// Phase 6 Slice 5, sub-slice 5b, Story 6: `connect <url>` is recognized and routes to a real
/// `RemoteBackend` that genuinely attempts the real HTTP round trip -- proven end to end through a
/// `-c` statement's own reported outcome, not by inspecting internal state directly from this
/// integration test. `example.invalid` (RFC 2606: reserved, guaranteed to never resolve) proves a
/// real connection attempt happens without needing a live server; the exact underlying OS
/// resolver-error text is platform-specific, so only the stable, portable prefix naming the
/// connection target is asserted.
#[test]
fn connect_subcommand_selects_the_remote_backend() {
    let output = run_grax(&["connect", "http://example.invalid:9999", "-c", "RETURN 1;"]);
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    let stderr = String::from_utf8(output.stderr).expect("stderr must be valid UTF-8");
    assert!(
        stderr.starts_with("error: failed to connect to http://example.invalid:9999: "),
        "unexpected stderr: {stderr:?}"
    );
}

/// A minimal, single-accept loopback HTTP/1.1 server, so a real remote session can be driven end to
/// end from this integration test without a real `grax-server` instance. Duplicated from (rather
/// than reused from) `remote_backend.rs`'s own `LoopbackServer`: that one is `#[cfg(test)]`-private
/// to its own module, unreachable from a separate integration-test binary.
fn start_single_read_loopback_server(
    response: &WireResponse,
) -> (String, std::thread::JoinHandle<()>) {
    start_single_read_loopback_server_with_raw_body(
        serde_json::to_vec(response).expect("encode response"),
    )
}

/// Like [`start_single_read_loopback_server`], but takes the raw response body bytes directly
/// instead of a typed [`WireResponse`] -- needed when a test must control the exact byte-level
/// spacing/field order of the server's response (Phase 6 Slice 5, sub-slice 5b, Story 13), which a
/// typed value serialized through `serde_json` cannot express (it always produces the same
/// canonical layout the client's own encoder would).
fn start_single_read_loopback_server_with_raw_body(
    body: Vec<u8>,
) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{BufRead as _, Read as _, Write as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let handle = std::thread::spawn(move || {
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
        let _ = write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(&body);
        let _ = stream.flush();
    });
    (format!("http://{addr}"), handle)
}

/// Phase 6 Slice 5, sub-slice 5b, Story 7: `:quit` (the interactive dispatch route, distinct from
/// `-c`'s own separate end-of-command auto-shutdown that every other `connect_*` test above already
/// exercises) reaches the shared shutdown path -- which calls `RemoteBackend::shutdown` -- cleanly,
/// with no panic, after a real completed remote read. `RemoteBackend::shutdown` is already `Ok(())`
/// (Story 5): there is no connection pool to release, since `run_read` opens one connection per
/// statement and always sends `Connection: close` (Story 6) -- this story's own value is proving the
/// dispatch *route*, not strengthening an implementation that was already correct.
#[test]
fn quit_after_a_completed_remote_read_shuts_down_cleanly_with_no_extra_request() {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let output = run_grax_with_stdin(&["connect", &url], b"RETURN 1;\n:quit\n");

    assert!(
        output.status.success(),
        "expected a clean exit, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    // Exact table structure, not `stdout.contains('1')` -- a lone `1` could come from `Rows: 1` or
    // from the elapsed-time text, not necessarily the rendered row itself (the same imprecision
    // Story 20's own review round 1 found and fixed in this file; flagged here by sub-slice 5b's
    // holistic review as a pre-existing instance of the same defect class that predates that fix).
    let stdout = String::from_utf8_lossy(&output.stdout);
    let table_prefix = "n\n1\n\nRows: 1 | Elapsed: ";
    let after_table_prefix = stdout.strip_prefix(table_prefix).unwrap_or_else(|| {
        panic!("expected the RETURN 1 result rendered before the prompt, got: {stdout:?}")
    });
    let elapsed_line_end = after_table_prefix.find('\n').unwrap_or_else(|| {
        panic!("expected the table footer's elapsed-time line to end in a newline, got: {stdout:?}")
    });
    let elapsed_text = &after_table_prefix[..elapsed_line_end];
    assert!(
        looks_like_a_duration_debug_value(elapsed_text),
        "expected the skipped elapsed-time field to look like a real `Duration` debug value, got \
         {elapsed_text:?} in stdout: {stdout:?}"
    );
    let after_table_render = &after_table_prefix[elapsed_line_end + 1..];
    assert!(
        after_table_render.is_empty(),
        "expected nothing else after the one table rendering (no other statement runs before \
         `:quit`), got: {after_table_render:?} in stdout: {stdout:?}"
    );

    // The server only ever accepts one connection at all; a wrongly-issued second request attempt
    // (e.g. from `:quit` itself) would hang trying to connect (nothing else is listening) rather
    // than silently succeed -- the process's own clean, non-hanging exit above is already evidence
    // there was no such attempt. Joining the server thread here confirms it (and thus the one real
    // request) completed without panicking.
    handle
        .join()
        .expect("loopback server thread must not panic");
}

/// Phase 6 Slice 5, sub-slice 5d, Story 4 (AC1): a real `:connect <url>` mid-session switches the
/// shell's own selected target -- the story's own literal "Green-alone" requirement ("focused tests
/// exercise a real `:connect` transition and the following statement"). Starts on an embedded target
/// (`grax open`), issues `:connect` to a real, single-accept loopback HTTP server, then dispatches a
/// read that must reach that server (not the embedded database) to succeed at all.
#[test]
fn connect_switches_target_and_next_statement_runs_on_it() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("connect-switch").unwrap());
    let path = authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned);

    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let input = format!(":connect {url}\nRETURN 1;\n:quit\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected a clean exit after the switch, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("n\n1\n"),
        "expected the post-switch statement's own rendered result (proving it ran against the newly \
         selected remote target, not the embedded one it started on), got: {stdout:?}"
    );

    // A real request only reaches the loopback server at all if the switch actually took effect --
    // joining it here (rather than merely checking the process exit status) confirms the one expected
    // request genuinely completed without panicking, matching this file's own established convention.
    handle
        .join()
        .expect("loopback server thread must not panic");

    authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 5 (AC1): the mirror image of
/// `connect_switches_target_and_next_statement_runs_on_it` -- a real `:open <path>` mid-session
/// switches the shell's own selected target from remote to embedded, proving `attempt_switch`/
/// `LeaveReason::Switch` work identically in the opposite direction, not merely for `:connect`. Starts
/// on a remote target (`grax connect <unreachable-url>`, never actually dialed -- `:open`'s own guard
/// and `attempt_switch`'s own teardown of a `RemoteBackend` are both pure/local, no network I/O), then
/// dispatches a write that must reach the embedded database to succeed at all.
#[test]
fn open_switches_target_and_next_statement_runs_on_it() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("open-switch").unwrap());
    let path = authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned);

    let input = format!(
        ":open {}\nCREATE (m:Marker {{n: 701}}) RETURN m;\n:quit\n",
        path.to_str().unwrap()
    );
    let output = run_grax_with_stdin(&["connect", "http://198.51.100.1"], input.as_bytes());

    assert!(
        output.status.success(),
        "expected a clean exit after the switch, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("n:701"),
        "expected the post-switch statement's own rendered result (proving it ran against the newly \
         selected embedded target, not the remote one it started on), got: {stdout:?}"
    );

    authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 7 (AC1): the full embedded/remote alternation the story's own
/// change-proof describes -- `:connect → :open → :connect`, with a genuine READ *and* a genuine WRITE
/// dispatched through the ordinary top-level dispatcher/renderer after EVERY transition (holistic
/// sub-slice review finding: the original version of this test, despite its own name, only ever
/// dispatched a read after each transition -- the sole write in the whole sequence was the very FIRST
/// line, before any switch at all, so a regression to mutation routing specifically after a switch
/// could have escaped while this test stayed green), no switch-specific query path. Reopening the SAME
/// embedded database file at step 3 (rather than a second, distinct file) also proves the first
/// embedded residence released the file completely (Story 4's `attempt_switch` teardown path), since a
/// still-held file handle would make the second `open_prepared_database` fail.
#[test]
fn shell_alternates_connect_open_connect_with_reads_and_writes_after_each() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("alternation").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    fn read_response(n: i64) -> Vec<u8> {
        serde_json::to_vec(&WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![WireCell::Int(n)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        })
        .expect("encode read response")
    }
    fn write_response(n: i64) -> Vec<u8> {
        serde_json::to_vec(&WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: WireResponseBody::Write {
                columns: vec!["n".to_string()],
                rows: vec![vec![WireCell::Int(n)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        })
        .expect("encode write response")
    }

    let (url_a, rx_a, accepted_a, handle_a) = start_recording_loopback_server(vec![
        ("HTTP/1.1 200 OK", read_response(1)),
        ("HTTP/1.1 200 OK", write_response(811)),
    ]);
    let (url_b, rx_b, accepted_b, handle_b) = start_recording_loopback_server(vec![
        ("HTTP/1.1 200 OK", read_response(2)),
        ("HTTP/1.1 200 OK", write_response(831)),
    ]);

    let input = format!(
        "CREATE (m:Marker {{n: 801}}) RETURN m;\n\
         :connect {url_a}\n\
         RETURN 1;\n\
         CREATE (m:Marker {{n: 811}}) RETURN m;\n\
         :open {path}\n\
         MATCH (m:Marker) RETURN m;\n\
         CREATE (m:Marker {{n: 821}}) RETURN m;\n\
         :connect {url_b}\n\
         RETURN 2;\n\
         CREATE (m:Marker {{n: 831}}) RETURN m;\n\
         :quit\n",
        url_a = url_a,
        path = path.to_str().unwrap(),
        url_b = url_b,
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected a clean exit after alternating targets, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);

    let create_pos = stdout.find("n:801").unwrap_or_else(|| {
        panic!("expected the initial embedded write's own rendered result, got: {stdout:?}")
    });
    let remaining = &stdout[create_pos..];
    let connect_a_read_pos = create_pos
        + remaining.find("n\n1\n").unwrap_or_else(|| {
            panic!(
                "expected the first remote target's own rendered READ result after :connect, got: \
                 {stdout:?}"
            )
        });
    let remaining = &stdout[connect_a_read_pos..];
    let connect_a_write_pos = connect_a_read_pos
        + remaining.find("n\n811\n").unwrap_or_else(|| {
            panic!(
                "expected a genuine WRITE dispatched against the first remote target -- not just a \
                 read -- to render, got: {stdout:?}"
            )
        });
    let remaining = &stdout[connect_a_write_pos..];
    let match_pos = connect_a_write_pos
        + remaining.find("n:801").unwrap_or_else(|| {
            panic!(
                "expected the reopened embedded database's own marker read after :open, proving \
                 the write survived the close/reopen, got: {stdout:?}"
            )
        });
    let remaining = &stdout[match_pos..];
    let embedded_write_pos = match_pos
        + remaining.find("n:821").unwrap_or_else(|| {
            panic!(
                "expected a genuine WRITE dispatched against the reopened embedded target to \
                 render, got: {stdout:?}"
            )
        });
    let remaining = &stdout[embedded_write_pos..];
    let connect_b_read_pos = embedded_write_pos
        + remaining.find("n\n2\n").unwrap_or_else(|| {
            panic!(
                "expected the second remote target's own distinct rendered READ result after the \
                 final :connect, got: {stdout:?}"
            )
        });
    let remaining = &stdout[connect_b_read_pos..];
    let connect_b_write_pos = connect_b_read_pos
        + remaining.find("n\n831\n").unwrap_or_else(|| {
            panic!(
                "expected a genuine WRITE dispatched against the second remote target -- not just a \
                 read -- to render, got: {stdout:?}"
            )
        });
    assert!(
        create_pos < connect_a_read_pos
            && connect_a_read_pos < connect_a_write_pos
            && connect_a_write_pos < match_pos
            && match_pos < embedded_write_pos
            && embedded_write_pos < connect_b_read_pos
            && connect_b_read_pos < connect_b_write_pos,
        "expected all seven results in source order (the initial write, then a read AND a write \
         after every one of the three transitions), got: {stdout:?}"
    );

    let requests_a = drain_recorded_requests(rx_a, handle_a, 2);
    assert_recorded_request_log(
        &requests_a,
        &[("POST", "/query"), ("POST", "/query")],
        &accepted_a,
    );
    let requests_b = drain_recorded_requests(rx_b, handle_b, 2);
    assert_recorded_request_log(
        &requests_b,
        &[("POST", "/query"), ("POST", "/query")],
        &accepted_b,
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 18 (AC7), scope bullet 2 ("verify each old database can be
/// reopened without a leaked scheduler or retained handle"): generalizes Story 7's own single reopen
/// (above) to ALL THREE switched-away embedded databases in one repeated sequence, each revisited later
/// -- not merely the first two, so no departure is left unchecked. `grax_storage`'s own process-global
/// `PathLock` (acquired for a `Database`'s whole lifetime, released only once every owning `Arc` clone
/// of `DatabaseInner` -- including the scheduler worker thread's own clone -- has dropped) means a
/// scheduler/storage handle that never released at all would make the LATER reopen of that same path
/// fail fast with a surfaced `DatabaseBusy`-shaped error, not merely hang, so a clean exit plus each
/// reopened database's own durable marker read is direct, non-vacuous proof that no handle leaked from
/// ANY of the three departures. This proves only that no storage-owning handle remains BY THE TIME OF
/// THE LATER REOPEN -- not that a `JoinHandle` was specifically joined, nor exactly when release
/// happened: it does not distinguish an explicit `attempt_switch`-driven `join()` from
/// `IndexScheduler`'s own idempotent `Drop` impl (`crates/grax-storage/src/scheduler.rs`) running later
/// as a safety net once the old `PreparedTarget` is eventually dropped -- both converge on the same
/// successful-reopen outcome here. Scope bullet 1 ("...has completed shutdown and join before the
/// switch reports success") is instead proved directly, with that ordering distinction intact, by
/// `switch_success_is_reported_only_after_the_old_schedulers_own_shutdown_and_join_complete` in
/// `crates/grax-cli/src/main.rs`, which observes `join()`'s own specific `MemoryOwner::JobStaging`
/// reservation release rather than mere scheduler-thread exit.
#[test]
fn repeated_embedded_switches_join_every_scheduler_and_permit_every_old_path_to_reopen_with_durability(
) {
    let authority_a = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("scheduler-join-a").unwrap(),
    );
    let path_a = authority_a.path().unwrap();
    let owned_a =
        OwnedTemporaryDatabase::create(&authority_a, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned_a);
    let authority_b = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("scheduler-join-b").unwrap(),
    );
    let path_b = authority_b.path().unwrap();
    let owned_b =
        OwnedTemporaryDatabase::create(&authority_b, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned_b);
    let authority_c = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("scheduler-join-c").unwrap(),
    );
    let path_c = authority_c.path().unwrap();
    let owned_c =
        OwnedTemporaryDatabase::create(&authority_c, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned_c);

    let input = format!(
        "CREATE (m:Marker {{n: 1801}}) RETURN m;\n\
         :open {path_b}\n\
         CREATE (m:Marker {{n: 1802}}) RETURN m;\n\
         :open {path_c}\n\
         CREATE (m:Marker {{n: 1803}}) RETURN m;\n\
         :open {path_a}\n\
         MATCH (m:Marker) RETURN m;\n\
         :open {path_b}\n\
         MATCH (m:Marker) RETURN m;\n\
         :open {path_c}\n\
         MATCH (m:Marker) RETURN m;\n\
         :quit\n",
        path_a = path_a.to_str().unwrap(),
        path_b = path_b.to_str().unwrap(),
        path_c = path_c.to_str().unwrap(),
    );
    let output = run_grax_with_stdin(&["open", path_a.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected a clean exit after three departures and three later reopens of the same paths, got \
         status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (m:Marker {n: 1801}) RETURN m");
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 1802}) RETURN m",
    ));
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 1803}) RETURN m",
    ));
    assert_eq!(
        output.stderr, expected_stderr,
        "expected no error diagnostic at all -- a leaked scheduler on A, B, or C would surface as a \
         DatabaseBusy-shaped error on the reopen attempt below"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let create_a_pos = stdout
        .find("n:1801")
        .unwrap_or_else(|| panic!("expected A's own initial write to render, got: {stdout:?}"));
    let remaining = &stdout[create_a_pos..];
    let create_b_pos = create_a_pos
        + remaining.find("n:1802").unwrap_or_else(|| {
            panic!(
                "expected B's own initial write to render after the first :open, got: {stdout:?}"
            )
        });
    let remaining = &stdout[create_b_pos..];
    let create_c_pos = create_b_pos
        + remaining.find("n:1803").unwrap_or_else(|| {
            panic!(
                "expected C's own initial write to render after the second :open, got: {stdout:?}"
            )
        });
    let remaining = &stdout[create_c_pos..];
    let reopen_a_pos = create_c_pos
        + remaining.find("n:1801").unwrap_or_else(|| {
            panic!(
                "expected A's marker to be read back after reopening it -- the FIRST switched-away \
                 database -- proving both a leak-free reopen and write durability, got: {stdout:?}"
            )
        });
    let remaining = &stdout[reopen_a_pos..];
    let reopen_b_pos = reopen_a_pos
        + remaining.find("n:1802").unwrap_or_else(|| {
            panic!(
            "expected B's marker to be read back after reopening it -- the SECOND switched-away \
                 database -- proving both a leak-free reopen and write durability, got: {stdout:?}"
        )
        });
    let remaining = &stdout[reopen_b_pos..];
    let reopen_c_pos = reopen_b_pos
        + remaining.find("n:1803").unwrap_or_else(|| {
            panic!(
                "expected C's marker to be read back after reopening it -- the THIRD and FINAL \
                 switched-away database -- proving both a leak-free reopen and write durability, \
                 got: {stdout:?}"
            )
        });
    assert!(
        create_a_pos < create_b_pos
            && create_b_pos < create_c_pos
            && create_c_pos < reopen_a_pos
            && reopen_a_pos < reopen_b_pos
            && reopen_b_pos < reopen_c_pos,
        "expected all six results in source order (three initial writes, then the three later \
         reopen reads -- one for EVERY switched-away database, not just the first two), got: \
         {stdout:?}"
    );

    authority_a.checked_cleanup().unwrap();
    authority_b.checked_cleanup().unwrap();
    authority_c.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 8 (AC2): `:schema`, `:indexes`, and `:index-job` consult only
/// `ShellSession`'s currently borrowed backend at dispatch time -- proven by running all three, in
/// order, on the embedded target, then on a remote target with distinguishable canned data, then back
/// on the SAME reopened embedded database, and confirming the output always reflects whichever target
/// was selected at that moment (never a stale prior reference, never a blend of both). The remote leg's
/// exact recorded request log (one GET per admin command, nothing else) proves no hidden extra request
/// and no request at all during the embedded legs.
#[test]
fn administration_commands_stay_bound_to_the_current_target_across_switches() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("admin-switch").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    let db = db_owned.handle();
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_reltype("KNOWS").unwrap();
    w.intern_propkey("name").unwrap();
    w.intern_propkey("since").unwrap();
    w.commit().unwrap();
    let registration = db.create_index_named("Person", "name").unwrap();
    let embedded_job_id = registration.job_id.get();
    let embedded_index_id = registration.record.index_id.get();
    let embedded_generation = registration.record.generation.get();
    drop(db_owned);

    let remote_schema = grax_wire::WireSchemaResponse {
        format_version: grax_wire::WireVersion::CURRENT,
        labels: vec!["RemoteLabel".to_string()],
        relationship_types: vec!["REMOTE_REL".to_string()],
        property_keys: vec!["remote_prop".to_string()],
    };
    let remote_indexes = grax_wire::WireIndexList {
        format_version: grax_wire::WireVersion::CURRENT,
        indexes: vec![grax_wire::WireIndexDescriptor {
            label: "RemoteLabel".to_string(),
            property: "remote_prop".to_string(),
            index_id: 77,
            generation: 1,
            state: grax_wire::WireIndexState::Online,
        }],
    };
    let remote_index_job = grax_wire::WireIndexJob {
        format_version: grax_wire::WireVersion::CURRENT,
        job_id: 999,
        kind: grax_wire::WireJobKind::Create,
        index_id: 77,
        generation: 1,
        label: "RemoteLabel".to_string(),
        property: "remote_prop".to_string(),
        state: grax_wire::WireIndexJobState::Online,
        error: None,
        progress: None,
    };
    let script = vec![
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&remote_schema).expect("encode schema"),
        ),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&remote_indexes).expect("encode indexes"),
        ),
        (
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&remote_index_job).expect("encode index job"),
        ),
    ];
    let (url, rx, accepted, handle) = start_recording_loopback_server(script);

    let input = format!(
        ":schema\n:indexes\n:index-job {embedded_job_id}\n\
         :connect {url}\n\
         :schema\n:indexes\n:index-job 999\n\
         :open {path}\n\
         :schema\n:indexes\n:index-job {embedded_job_id}\n\
         :quit\n",
        url = url,
        path = path.to_str().unwrap(),
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected every administration command to succeed across every target, got status {:?}, \
         stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let requests = drain_recorded_requests(rx, handle, 3);
    assert_recorded_request_log(
        &requests,
        &[
            ("GET", "/schema"),
            ("GET", "/indexes"),
            ("GET", "/index-jobs/999"),
        ],
        &accepted,
    );

    let stdout = String::from_utf8_lossy(&output.stdout);

    let embedded_schema_block = "Labels (1):\n  \"Person\"\nRelationship types (1):\n  \"KNOWS\"\n\
         Property keys (2):\n  \"name\"\n  \"since\"\n";
    let embedded_indexes_prefix = format!(
        "Indexes (1):\n  label=\"Person\" property=\"name\" index_id={embedded_index_id} \
         generation={embedded_generation} state="
    );
    let embedded_job_prefix = format!(
        "Job {embedded_job_id}: kind=CREATE index_id={embedded_index_id} \
         generation={embedded_generation} label=\"Person\" property=\"name\" state="
    );

    // Full-line validation (not merely a prefix) for the two embedded-side lines whose trailing
    // fields depend on background-scheduler timing: `:indexes`'s own descriptor line (only `state`
    // varies) and `:index-job`'s own line (`state`/`progress` both vary; `error` never does for a
    // healthy build/no-op drop). Round-1 review finding: the original prefix-only checks never
    // validated anything past `state=`, so a malformed or missing `progress`/`error` field could have
    // passed silently.
    let embedded_index_line_building = format!(
        "  label=\"Person\" property=\"name\" index_id={embedded_index_id} \
         generation={embedded_generation} state=BUILDING"
    );
    let embedded_index_line_online = format!(
        "  label=\"Person\" property=\"name\" index_id={embedded_index_id} \
         generation={embedded_generation} state=ONLINE"
    );
    fn assert_embedded_index_job_line_valid(line: &str, prefix: &str) {
        let suffix = line
            .strip_prefix(prefix)
            .unwrap_or_else(|| panic!("expected {line:?} to start with {prefix:?}"));
        let mut top = suffix.splitn(2, ' ');
        let state = top.next().unwrap_or("");
        assert!(
            state == "BUILDING" || state == "ONLINE",
            "expected state BUILDING or ONLINE, got {state:?} in line: {line:?}"
        );
        let rest = top
            .next()
            .unwrap_or_else(|| panic!("missing progress/error fields in line: {line:?}"));
        let mut fields = rest.split_whitespace();
        let progress = fields
            .next()
            .unwrap_or_else(|| panic!("missing progress field in line: {line:?}"));
        let progress_value = progress
            .strip_prefix("progress=")
            .unwrap_or_else(|| panic!("malformed progress field {progress:?} in line: {line:?}"));
        assert!(
            progress_value == "<none>"
                || (!progress_value.is_empty()
                    && progress_value.chars().all(|c| c.is_ascii_digit())),
            "expected progress=<none> or a non-empty decimal progress value, got {progress:?} in \
             line: {line:?}"
        );
        let error = fields
            .next()
            .unwrap_or_else(|| panic!("missing error field in line: {line:?}"));
        assert_eq!(
            error, "error=<none>",
            "expected no error for a healthy build, got {error:?} in line: {line:?}"
        );
        assert!(
            fields.next().is_none(),
            "unexpected trailing content in line: {line:?}"
        );
    }

    // Phase 1 (embedded, before the switch). Rough anchor positions first (used only to bound the
    // search for phase 2's own start below), full-line/field validation follows once that bound is
    // known -- round-2 review finding: the original version validated phase 1's full descriptor/job
    // lines by searching the ENTIRE stdout, so a malformed phase-1 line could pass unnoticed as long
    // as phase 3's own (correct) occurrence of the identical content existed anywhere else in stdout.
    let phase1_schema_pos = stdout.find(embedded_schema_block).unwrap_or_else(|| {
        panic!("expected the embedded schema block before the switch, got: {stdout:?}")
    });
    let phase1_indexes_pos = stdout
        .find(embedded_indexes_prefix.as_str())
        .unwrap_or_else(|| {
            panic!("expected the embedded indexes listing before the switch, got: {stdout:?}")
        });
    let phase1_job_pos = stdout
        .find(embedded_job_prefix.as_str())
        .unwrap_or_else(|| {
            panic!("expected the embedded index-job listing before the switch, got: {stdout:?}")
        });
    let phase1_end = phase1_schema_pos
        .max(phase1_indexes_pos)
        .max(phase1_job_pos);

    // Phase 2 (remote): exact renderer output for the canned DTOs, appearing strictly after phase 1.
    let expected_remote = format!(
        "{}\n{}\n{}\n",
        grax_cli::render_schema(&remote_schema),
        grax_cli::render_indexes(&remote_indexes),
        grax_cli::render_index_job(&remote_index_job),
    );
    let phase2_pos = stdout[phase1_end..]
        .find(expected_remote.as_str())
        .map(|p| p + phase1_end)
        .unwrap_or_else(|| {
            panic!(
                "expected the remote target's own exact rendered output after the switch, got: \
                 {stdout:?}"
            )
        });
    assert!(
        phase2_pos > phase1_end,
        "expected the remote output strictly after phase 1's own markers, got: {stdout:?}"
    );

    // Now that phase 2's own start is known, scope phase 1's full-line/field validation to strictly
    // BEFORE it -- a malformed phase-1 line can no longer be masked by a correct phase-3 occurrence.
    let phase1_region = &stdout[..phase2_pos];
    assert!(
        phase1_region
            .lines()
            .any(|l| l == embedded_index_line_building || l == embedded_index_line_online),
        "expected the embedded index's own full descriptor line (state BUILDING or ONLINE) before \
         the switch, got: {stdout:?}"
    );
    let phase1_job_line = phase1_region
        .lines()
        .find(|l| l.starts_with(embedded_job_prefix.as_str()))
        .unwrap_or_else(|| {
            panic!("expected the embedded index-job's own full line before the switch, got: {stdout:?}")
        });
    assert_embedded_index_job_line_valid(phase1_job_line, embedded_job_prefix.as_str());

    // Phase 3 (embedded again, after :open): the same phase-1 markers reappear strictly after phase 2.
    let phase3_start = phase2_pos + expected_remote.len();
    let phase3_region = &stdout[phase3_start..];
    assert!(
        phase3_region.contains(embedded_schema_block),
        "expected the reopened embedded database's own schema block again, got: {stdout:?}"
    );
    assert!(
        phase3_region
            .lines()
            .any(|l| l == embedded_index_line_building || l == embedded_index_line_online),
        "expected the reopened embedded database's own full index descriptor line again, got: \
         {stdout:?}"
    );
    let phase3_job_line = phase3_region
        .lines()
        .find(|l| l.starts_with(embedded_job_prefix.as_str()))
        .unwrap_or_else(|| {
            panic!("expected the reopened embedded database's own full index-job line again, got: {stdout:?}")
        });
    assert_embedded_index_job_line_valid(phase3_job_line, embedded_job_prefix.as_str());

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 9 (AC2): `:create-index`/`:drop-index` synthesize a literal DDL
/// statement and dispatch it through the SAME ordinary statement dispatcher literal DDL uses. Dispatches
/// one literal DDL statement immediately followed by one equivalent sugar command, for both create and
/// drop, on EACH side of a `:connect` (round-1 review finding: the original version exercised only sugar
/// and never compared it against literal DDL at all). The remote leg's own recorded REQUEST BODIES are
/// decoded and their `statement` field compared against the exact expected literal/synthesized DDL text
/// (round-2 review finding: canned responses are assigned purely by connection order/count, so without
/// inspecting the body, any four `POST /query` requests -- correct or not -- would have produced the
/// same passing result). The embedded phase's own registrations are independently confirmed durable and
/// correctly targeted by reopening the database and reading each job back via [`grax::Database::
/// index_job`] (round-2 review finding: the embedded assertions never verified the registered
/// label/property at all, so a wrong-but-self-consistent pair could otherwise have passed). The full
/// stdout is reconstructed and compared for EXACT equality (round-1 review finding: `ends_with` alone
/// could not rule out extraneous content earlier in the tail).
#[test]
fn index_ddl_sugar_stays_bound_to_the_current_target_across_a_switch() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ddl-sugar-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let script = vec![
        ("HTTP/1.1 200 OK", ddl_response(301, 31)),
        ("HTTP/1.1 200 OK", ddl_response(302, 32)),
        ("HTTP/1.1 200 OK", ddl_response(303, 31)),
        ("HTTP/1.1 200 OK", ddl_response(304, 32)),
    ];
    let (url, rx, accepted, handle) = start_recording_loopback_server(script);

    let input = format!(
        "CREATE INDEX ON :LiteralEmbedded(prop);\n\
         :create-index SugarEmbedded prop\n\
         DROP INDEX ON :LiteralEmbedded(prop);\n\
         :drop-index SugarEmbedded prop\n\
         :connect {url}\n\
         CREATE INDEX ON :LiteralRemote(prop);\n\
         :create-index SugarRemote prop\n\
         DROP INDEX ON :LiteralRemote(prop);\n\
         :drop-index SugarRemote prop\n\
         :quit\n",
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected every literal/sugar DDL command to succeed across both targets, got status {:?}, \
         stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let requests = drain_recorded_requests(rx, handle, 4);
    assert_recorded_request_log(
        &requests,
        &[
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
            ("POST", "/query"),
        ],
        &accepted,
    );

    // Decode each recorded request body and confirm the exact statement text the server actually
    // received, in order -- proving the sugar commands' own synthesized statement (not merely "some
    // POST /query") reached the remote target unchanged.
    // The wire request carries the statement WITHOUT its trailing `;` terminator (confirmed
    // empirically here -- the dispatcher strips it before transmission, for both the literal and the
    // sugar-synthesized text alike).
    let expected_remote_statements = [
        "CREATE INDEX ON :LiteralRemote(prop)",
        "CREATE INDEX ON :SugarRemote(prop)",
        "DROP INDEX ON :LiteralRemote(prop)",
        "DROP INDEX ON :SugarRemote(prop)",
    ];
    for (request, expected_statement) in requests.iter().zip(expected_remote_statements.iter()) {
        let body_text =
            std::str::from_utf8(&request.body).expect("recorded request body is valid UTF-8");
        let decoded: grax_wire::WireRequest =
            grax_wire::from_json(body_text).expect("decode recorded request body as JSON");
        assert_eq!(
            decoded.statement, *expected_statement,
            "expected the remote request body's own statement text to match exactly"
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let job_lines: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Job ")).collect();
    assert_eq!(
        job_lines.len(),
        8,
        "expected exactly eight 'Job ' lines total: four embedded (literal create, sugar create, \
         literal drop, sugar drop) before the switch, and four remote (same order) after it, got: \
         {stdout:?}"
    );

    struct Registration {
        job_id: u32,
        index_id: u32,
        generation: u32,
        state: String,
    }
    fn parse_registration(line: &str) -> Registration {
        let rest = line
            .strip_prefix("Job ")
            .unwrap_or_else(|| panic!("not a Job line: {line:?}"));
        let (job_id, rest) = rest
            .split_once(": ")
            .unwrap_or_else(|| panic!("malformed registration line: {line:?}"));
        let mut fields = rest.split_whitespace();
        let index_id = fields
            .next()
            .and_then(|f| f.strip_prefix("index_id="))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("missing/bad index_id in line: {line:?}"));
        let generation = fields
            .next()
            .and_then(|f| f.strip_prefix("generation="))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("missing/bad generation in line: {line:?}"));
        let state = fields
            .next()
            .and_then(|f| f.strip_prefix("state="))
            .unwrap_or_else(|| panic!("missing state in line: {line:?}"))
            .to_string();
        assert!(
            fields.next().is_none(),
            "unexpected trailing content in registration line: {line:?}"
        );
        Registration {
            job_id: job_id
                .parse()
                .unwrap_or_else(|_| panic!("bad job id in line: {line:?}")),
            index_id,
            generation,
            state,
        }
    }

    // Embedded phase (the first four "Job " lines): literal and sugar produce the identical
    // BUILDING/DROPPING registration shape, each drop targeting its own create's index, with all four
    // job ids distinct -- proving sugar and literal DDL remain equivalent on the pre-switch target.
    let literal_create = parse_registration(job_lines[0]);
    let sugar_create = parse_registration(job_lines[1]);
    let literal_drop = parse_registration(job_lines[2]);
    let sugar_drop = parse_registration(job_lines[3]);
    assert_eq!(literal_create.state, "BUILDING", "line: {:?}", job_lines[0]);
    assert_eq!(sugar_create.state, "BUILDING", "line: {:?}", job_lines[1]);
    assert_eq!(literal_drop.state, "DROPPING", "line: {:?}", job_lines[2]);
    assert_eq!(sugar_drop.state, "DROPPING", "line: {:?}", job_lines[3]);
    assert_eq!(
        literal_drop.index_id, literal_create.index_id,
        "expected the literal drop to target the literal create's own index, got: {stdout:?}"
    );
    assert_eq!(
        sugar_drop.index_id, sugar_create.index_id,
        "expected the sugar drop to target the sugar create's own index, got: {stdout:?}"
    );
    assert_ne!(
        literal_create.index_id, sugar_create.index_id,
        "expected literal and sugar to target independent indexes, got: {stdout:?}"
    );
    let embedded_job_ids = [
        literal_create.job_id,
        sugar_create.job_id,
        literal_drop.job_id,
        sugar_drop.job_id,
    ];
    for i in 0..embedded_job_ids.len() {
        for j in (i + 1)..embedded_job_ids.len() {
            assert_ne!(
                embedded_job_ids[i], embedded_job_ids[j],
                "expected all four embedded job ids to be distinct, got: {stdout:?}"
            );
        }
    }

    // Reopen the embedded database and confirm each embedded job was durably registered against the
    // RIGHT label/property (round-2 review finding: the CLI's own DDL-dispatch rendering never prints
    // label/property, so nothing above could otherwise catch a wrong-but-self-consistent pair).
    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    fn assert_job_targets(
        db: &grax::Database,
        job_id: u32,
        expected_label: &str,
        expected_property: &str,
        expected_index_id: u32,
        expected_generation: u32,
    ) {
        let read = db.index_job(job_id).unwrap();
        let job = read
            .value()
            .as_ref()
            .unwrap_or_else(|| panic!("expected job {job_id} to durably exist"));
        assert_eq!(job.label, expected_label, "job {job_id}'s own label");
        assert_eq!(
            job.property, expected_property,
            "job {job_id}'s own property"
        );
        assert_eq!(
            job.index_id, expected_index_id,
            "job {job_id}'s own index_id"
        );
        assert_eq!(
            job.generation, expected_generation,
            "job {job_id}'s own generation"
        );
    }
    assert_job_targets(
        reopened,
        literal_create.job_id,
        "LiteralEmbedded",
        "prop",
        literal_create.index_id,
        literal_create.generation,
    );
    assert_job_targets(
        reopened,
        sugar_create.job_id,
        "SugarEmbedded",
        "prop",
        sugar_create.index_id,
        sugar_create.generation,
    );
    assert_job_targets(
        reopened,
        literal_drop.job_id,
        "LiteralEmbedded",
        "prop",
        literal_drop.index_id,
        literal_drop.generation,
    );
    assert_job_targets(
        reopened,
        sugar_drop.job_id,
        "SugarEmbedded",
        "prop",
        sugar_drop.index_id,
        sugar_drop.generation,
    );
    drop(reopened_owned);

    // Full exact stdout equality: the four embedded lines (reused verbatim, already field-validated
    // above) followed by the four remote lines' own real `render_ddl_table` output, and nothing else.
    let expected = format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n",
        job_lines[0],
        job_lines[1],
        job_lines[2],
        job_lines[3],
        grax_cli::render_ddl_table(&ddl_presentation(301, 31)),
        grax_cli::render_ddl_table(&ddl_presentation(302, 32)),
        grax_cli::render_ddl_table(&ddl_presentation(303, 31)),
        grax_cli::render_ddl_table(&ddl_presentation(304, 32)),
    );
    assert_eq!(
        stdout, expected,
        "expected stdout to be exactly the four embedded 'Job ' lines followed by the four remote \
         commands' own exact rendered output (literal create, sugar create, literal drop, sugar \
         drop, in order on each side), and nothing else"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 10 (AC3): a candidate-construction failure (an invalid remote
/// URL, or a local path that fails to open) never runs old-backend teardown, changes the owned target,
/// or resets persistent state. A distinct write-and-return probe follows EACH of the two failures
/// (round-1 review finding: a single statement at the very end could not independently attribute
/// preservation to each failure, and `RETURN 1`/similar target-agnostic statements prove only that
/// *some* backend works, not that the ORIGINAL one is still selected) -- each probe's own marker is
/// independently confirmed durable in the ORIGINAL database file by reopening it in a fresh process
/// after the first process exits. `:format json` is selected before the failures and a final `RETURN 1`
/// after them proves persistent state also survived. The overall exit status is asserted non-zero
/// (round-1 review finding: the two recoverable failures must still determine the final exit code, per
/// this file's own `command_switch_preserves_a_resumed_failure_across_a_later_switch` precedent), and
/// each diagnostic's exact text is asserted to match production's own construction-failure message
/// verbatim, which by construction never mentions the old connection at all.
#[test]
fn switch_construction_failure_at_top_level_preserves_target_and_persistent_state() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("construct-failure-top-level").unwrap(),
    );
    let path = authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned);

    let bad_url = "https://bad-scheme";
    let nonexistent_path = std::env::temp_dir().join(format!(
        "grax-cli-s10-nonexistent-{}-{}.grax",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&nonexistent_path);
    let engine_message = match grax::Database::open(&nonexistent_path) {
        Ok(_) => panic!("expected open of a nonexistent path to fail"),
        Err(error) => error.to_string(),
    };
    assert!(!nonexistent_path.exists());

    let input = format!(
        ":format json\n\
         :connect {bad_url}\n\
         CREATE (m:Marker {{n: 911}}) RETURN m;\n\
         :open {nonexistent_path}\n\
         CREATE (m:Marker {{n: 912}}) RETURN m;\n\
         RETURN 1;\n\
         :quit\n",
        nonexistent_path = nonexistent_path.to_str().unwrap(),
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    let expected_connect_diagnostic = format!(
        "error: connect URL {bad_url:?} must start with \"http://\"; no TLS dialing path exists\n"
    );
    let expected_open_diagnostic =
        format!("error: failed to open database {nonexistent_path:?}: {engine_message}\n",);
    let mut expected_stderr: Vec<u8> = expected_connect_diagnostic.into_bytes();
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 911}) RETURN m",
    ));
    expected_stderr.extend_from_slice(expected_open_diagnostic.as_bytes());
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 912}) RETURN m",
    ));
    assert_eq!(
        output.stderr, expected_stderr,
        "expected exactly the two construction-failure diagnostics, in order, naming only the \
         attempted target -- never claiming the previous connection closed"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("disconnect") && !stderr.contains("closed"),
        "the diagnostic must never claim the previous connection closed, got: {stderr:?}"
    );
    assert!(
        !output.status.success(),
        "expected the two recoverable construction failures to survive to the final exit status \
         despite every later statement succeeding, got status {:?}, stderr {:?}",
        output.status,
        stderr
    );

    // `:format json` is selected FIRST, before either failure (round-2 review finding: the earlier
    // revision selected it only after both failures, which could never prove persistent state actually
    // SURVIVED them -- it would pass even if a regression reset persistent state on every failure,
    // since the format would simply be freshly reselected afterward). All three following statements
    // (both probes and the final `RETURN 1;`) therefore render in JSON, with no reselection anywhere.
    let stdout = String::from_utf8_lossy(&output.stdout);
    let json_lines: Vec<&str> = stdout
        .lines()
        .filter(|l| l.contains("\"kind\":\"rows\""))
        .collect();
    assert_eq!(
        json_lines.len(),
        3,
        "expected exactly three JSON rows responses (the two probes, then the final RETURN 1;), \
         proving :format json was never reselected, got: {stdout:?}"
    );
    fn decode_rows(line: &str) -> WireResponse {
        from_json(&line[line.find('{').unwrap_or(0)..])
            .expect("the :format json output must decode as a WireResponse")
    }
    let after_remote_failure = decode_rows(json_lines[0]);
    match after_remote_failure.body {
        WireResponseBody::Rows { rows, .. } => match &rows[0][0] {
            WireCell::Node(node) => assert_eq!(
                node.props.get("n"),
                Some(&WireCell::Int(911)),
                "expected the probe immediately after the remote construction failure to have \
                 succeeded against the still-selected embedded target, got: {json_lines:?}"
            ),
            other => panic!("expected a Node cell, got {other:?}"),
        },
        other => panic!("expected a Rows body, got: {other:?}"),
    }
    let after_local_failure = decode_rows(json_lines[1]);
    match after_local_failure.body {
        WireResponseBody::Rows { rows, .. } => match &rows[0][0] {
            WireCell::Node(node) => assert_eq!(
                node.props.get("n"),
                Some(&WireCell::Int(912)),
                "expected the probe immediately after the local construction failure to have \
                 succeeded against the still-selected embedded target, got: {json_lines:?}"
            ),
            other => panic!("expected a Node cell, got {other:?}"),
        },
        other => panic!("expected a Rows body, got: {other:?}"),
    }
    let final_statement = decode_rows(json_lines[2]);
    match final_statement.body {
        WireResponseBody::Rows { rows, .. } => {
            assert_eq!(
                rows,
                vec![vec![WireCell::Int(1)]],
                "expected the final RETURN 1; to still render in JSON with no reselection"
            );
        }
        other => panic!("expected a Rows body, got: {other:?}"),
    }

    // Reopen the ORIGINAL database file in a fresh process and confirm both markers are durably
    // present -- the definitive target-correctness proof: a regression that silently redirected either
    // probe to some OTHER (also successful) target would leave no trace here.
    let verify_output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (m:Marker) RETURN m;\n:quit\n",
    );
    assert!(verify_output.status.success());
    let verify_stdout = String::from_utf8_lossy(&verify_output.stdout);
    assert!(
        verify_stdout.contains("n:911") && verify_stdout.contains("n:912"),
        "expected both probe markers to be durably present in the ORIGINAL database file, got: \
         {verify_stdout:?}"
    );

    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&nonexistent_path);
}

/// Phase 6 Slice 5, sub-slice 5d, Story 10 (AC3): the sourced-file mirror of
/// `switch_construction_failure_at_top_level_preserves_target_and_persistent_state` -- both failed
/// switch attempts are dispatched from *inside* a `:source`d file, each immediately followed by its own
/// write-and-return probe in the SAME file (round-1 review finding: the original version placed only
/// one target-agnostic statement after both failures combined, which could not independently attribute
/// "source position survived" to each failure, nor prove the ORIGINAL target specifically). A
/// construction failure returns `Continue`, so `source_file`'s own per-line loop simply advances to the
/// next line exactly as it would after any other statement-level failure (no `resume_open_sources`
/// mechanism is invoked or needed here, unlike a genuinely successful switch). Both markers are
/// independently confirmed durable in the ORIGINAL database file by reopening it in a fresh process
/// after the first process exits, and the overall exit status is asserted non-zero.
#[test]
fn switch_construction_failure_inside_sourced_file_preserves_position_and_target() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("construct-failure-sourced").unwrap(),
    );
    let path = authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(owned);

    let bad_url = "https://bad-scheme";
    let nonexistent_path = std::env::temp_dir().join(format!(
        "grax-cli-s10-nonexistent-sourced-{}-{}.grax",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&nonexistent_path);
    let engine_message = match grax::Database::open(&nonexistent_path) {
        Ok(_) => panic!("expected open of a nonexistent path to fail"),
        Err(error) => error.to_string(),
    };

    let script_path = tmp("construct-failure-sourced-script");
    std::fs::write(
        &script_path,
        format!(
            ":connect {bad_url}\n\
             CREATE (m:Marker {{n: 921}}) RETURN m;\n\
             :open {nonexistent_path}\n\
             CREATE (m:Marker {{n: 922}}) RETURN m;\n",
            nonexistent_path = nonexistent_path.to_str().unwrap(),
        ),
    )
    .unwrap();

    let input = format!(":source {}\n:quit\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    let expected_connect_diagnostic = format!(
        "error: connect URL {bad_url:?} must start with \"http://\"; no TLS dialing path exists\n"
    );
    let expected_open_diagnostic =
        format!("error: failed to open database {nonexistent_path:?}: {engine_message}\n",);
    let mut expected_stderr: Vec<u8> = expected_connect_diagnostic.into_bytes();
    expected_stderr.extend_from_slice(&source_announcement(&script_path));
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 921}) RETURN m",
    ));
    expected_stderr.extend_from_slice(expected_open_diagnostic.as_bytes());
    expected_stderr.extend_from_slice(&source_announcement(&script_path));
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 922}) RETURN m",
    ));
    assert_eq!(
        output.stderr, expected_stderr,
        "expected exactly the two construction-failure diagnostics, in order"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "expected the two recoverable construction failures to survive to the final exit status, \
         got status {:?}, stderr {:?}",
        output.status,
        stderr
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let after_remote_failure_pos = stdout.find("n:921").unwrap_or_else(|| {
        panic!(
            "expected the sourced file's own probe immediately after the remote construction \
             failure to still execute -- proving the source position was never abandoned, got: \
             {stdout:?}"
        )
    });
    let after_local_failure_pos = stdout.find("n:922").unwrap_or_else(|| {
        panic!(
            "expected the sourced file's own probe immediately after the local construction \
             failure to still execute -- proving the source position was never abandoned, got: \
             {stdout:?}"
        )
    });
    assert!(
        after_remote_failure_pos < after_local_failure_pos,
        "expected the two probes in dispatch order, got: {stdout:?}"
    );

    // Reopen the ORIGINAL database file in a fresh process and confirm both markers are durably
    // present in it specifically (not merely that some write succeeded somewhere).
    let verify_output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (m:Marker) RETURN m;\n:quit\n",
    );
    assert!(verify_output.status.success());
    let verify_stdout = String::from_utf8_lossy(&verify_output.stdout);
    assert!(
        verify_stdout.contains("n:921") && verify_stdout.contains("n:922"),
        "expected both probe markers to be durably present in the ORIGINAL database file, got: \
         {verify_stdout:?}"
    );

    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
    let _ = std::fs::remove_file(&nonexistent_path);
}

/// Phase 6 Slice 5, sub-slice 5d, Story 11 (AC4): switching refuses to run at all while a REAL embedded
/// transaction is active (not merely a mock capability flag), and the same live transaction remains
/// fully usable -- read-your-own-write still succeeds -- after each refusal. Because the guard runs
/// before any candidate is even constructed, "no candidate is published" is structural; this test's own
/// job is proving that holds for a genuine embedded transaction, across BOTH `:connect` and `:open`, and
/// that neither refusal implicitly commits or rolls back (an implicit rollback would make the
/// read-your-own-write below fail to find the marker at all; there is no way to implicitly commit
/// without calling `commit_transaction`, which neither guard branch ever does).
#[test]
fn switch_refuses_and_preserves_an_active_transaction_across_both_commands() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("txn-refusal").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);
    let other_path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-refusal-other").unwrap(),
    );
    let other_path = other_path_authority.path().unwrap();
    let other_db_owned = OwnedTemporaryDatabase::create(&other_path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(other_db_owned);

    // Round-2 review finding: the two read-your-own-write probes must be DISTINGUISHABLE from each
    // other (not two copies of the identical query), so a bug that ran the wrong probe twice while
    // skipping the other could not hide behind an otherwise-matching segment count/content check. The
    // first probe returns the bare scalar property (renders as a plain "931"); the second returns the
    // whole node (renders as "(:Marker {n:931})", the same shape as the initial CREATE's own output) --
    // two structurally different renderings of the same underlying uncommitted row.
    let input = format!(
        ":begin\n\
         CREATE (m:Marker {{n: 931}}) RETURN m;\n\
         :connect http://198.51.100.1\n\
         MATCH (m:Marker) RETURN m.n;\n\
         :open {other_path}\n\
         MATCH (m:Marker) RETURN m;\n\
         :rollback\n\
         :quit\n",
        other_path = other_path.to_str().unwrap(),
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    let expected_connect_diagnostic =
        "error: :connect \"http://198.51.100.1\": commit or rollback \
the active transaction before switching targets\n";
    let expected_open_diagnostic = format!(
        "error: :open {:?}: commit or rollback the active transaction before switching targets\n",
        other_path.to_str().unwrap()
    );
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (m:Marker {n: 931}) RETURN m");
    expected_stderr.extend_from_slice(expected_connect_diagnostic.as_bytes());
    expected_stderr.extend_from_slice(expected_open_diagnostic.as_bytes());
    assert_eq!(
        output.stderr, expected_stderr,
        "expected exactly the two active-transaction refusal diagnostics, in order"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "expected the two recoverable refusals to survive to the final exit status, got status \
         {:?}, stderr {stderr:?}",
        output.status
    );

    // Round-1/round-2 review findings: a raw total substring count could not independently attribute
    // each occurrence to a specific statement -- a skipped probe combined with a coincidental
    // duplicate elsewhere (or the WRONG probe running twice, since both originally issued the
    // identical query) could preserve the same total. Each dispatched statement's own rendered table
    // ends with a "Rows: 1 | Elapsed: ...\n" footer (this file's own established convention), so
    // splitting on that footer yields one segment per statement; requiring an exact segment count AND
    // that each segment matches its OWN expected shape (the CREATE and the second probe both render
    // the full node "(:Marker {n:931})"; the first probe, a distinct scalar-property query, renders
    // only the bare value "931" and must NOT contain the node's own bracketed form) closes the gap --
    // a bug that ran the wrong probe twice while skipping the other now produces a segment whose shape
    // doesn't match what that position requires.
    let stdout = String::from_utf8_lossy(&output.stdout);
    let segments: Vec<&str> = stdout.split("Rows: 1 | Elapsed:").collect();
    assert_eq!(
        segments.len(),
        4,
        "expected exactly three dispatched statements each returning one row (the initial CREATE, \
         then one MATCH after each refusal), got: {stdout:?}"
    );
    assert!(
        segments[0].contains("(:Marker {n:931})"),
        "expected the initial CREATE's own node rendering, got segment: {:?}",
        segments[0]
    );
    assert!(
        segments[1].contains("m.n")
            && segments[1].contains("931")
            && !segments[1].contains("(:Marker"),
        "expected the FIRST probe (a scalar `m.n` read, distinct from the second probe's own full-\
         node read) immediately after the :connect refusal to render just the bare value, proving \
         it -- specifically -- ran and the transaction was still visible to itself, got segment: \
         {:?}",
        segments[1]
    );
    assert!(
        segments[2].contains("(:Marker {n:931})"),
        "expected the SECOND probe (a full-node read, distinct from the first probe's own scalar \
         read) immediately after the :open refusal to render the whole node, proving it --\
         specifically -- ran and the transaction was still visible to itself, got segment: {:?}",
        segments[2]
    );

    path_authority.checked_cleanup().unwrap();
    other_path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 12 (AC4): refusal lasts only while the transaction is active --
/// an explicit `:commit` returns the backend to idle, after which the UNCHANGED normal switching
/// coordinator succeeds with no new or duplicated guard. Committed data is confirmed durable by
/// reopening the ORIGINAL database in a fresh second process.
#[test]
fn switch_succeeds_after_explicit_commit_and_committed_data_persists() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-commit-then-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let input = format!(
        ":begin\n\
         CREATE (m:Marker {{n: 941}}) RETURN m;\n\
         :commit\n\
         :connect {url}\n\
         RETURN 1;\n\
         :quit\n",
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected the switch to succeed once the transaction was explicitly committed, got status \
         {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("n\n1\n"),
        "expected the post-switch statement to reach the newly selected remote target, got: \
         {stdout:?}"
    );
    handle
        .join()
        .expect("loopback server thread must not panic");

    let verify_output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (m:Marker) RETURN m;\n:quit\n",
    );
    assert!(verify_output.status.success());
    let verify_stdout = String::from_utf8_lossy(&verify_output.stdout);
    assert!(
        verify_stdout.contains("n:941"),
        "expected the committed marker to be durably present in the original database, got: \
         {verify_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 12 (AC4): the mirror image of
/// `switch_succeeds_after_explicit_commit_and_committed_data_persists` -- an explicit `:rollback`
/// likewise returns the backend to idle and lets the unchanged coordinator succeed, but the rolled-back
/// data must NOT be durable afterward.
#[test]
fn switch_succeeds_after_explicit_rollback_and_rolled_back_data_does_not_persist() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-rollback-then-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);
    let other_path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-rollback-then-switch-other").unwrap(),
    );
    let other_path = other_path_authority.path().unwrap();
    let other_db_owned = OwnedTemporaryDatabase::create(&other_path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(other_db_owned);

    let input = format!(
        ":begin\n\
         CREATE (m:Marker {{n: 942}}) RETURN m;\n\
         :rollback\n\
         :open {other_path}\n\
         CREATE (x:Confirm {{tag: \"reached-other\"}}) RETURN x;\n\
         :quit\n",
        other_path = other_path.to_str().unwrap(),
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected the switch to succeed once the transaction was explicitly rolled back, got \
         status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("reached-other"),
        "expected the post-switch statement to reach the newly selected embedded target, got: \
         {stdout:?}"
    );

    // Round-1 review finding: rendering "reached-other" in the FIRST process's own stdout does not by
    // itself prove `:open` actually published `other_path` as the selected target -- if `:open`
    // silently stayed on the original database, the write would land (and later render) there instead,
    // with no observable difference from this test's own earlier checks alone. Reopening BOTH databases
    // independently and confirming the confirmation marker exists in `other_path` specifically, and
    // NOT in the original, closes that gap. Round-2 review finding: the original database's own
    // verification query filtered on `:Marker` only, so a `:Confirm` node could never appear in its
    // output regardless of where it actually landed -- that check was vacuously true. Querying
    // `:Confirm` on the ORIGINAL database explicitly (asserting `Rows: 0`, not merely the absence of a
    // substring that query could never produce anyway) is the real, non-vacuous other side of the
    // proof.
    let verify_original = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (m:Marker) RETURN m;\nMATCH (x:Confirm) RETURN x;\n:quit\n",
    );
    assert!(verify_original.status.success());
    let verify_original_stdout = String::from_utf8_lossy(&verify_original.stdout);
    assert!(
        !verify_original_stdout.contains("n:942"),
        "expected the rolled-back marker to be ABSENT from the original database, got: \
         {verify_original_stdout:?}"
    );
    assert!(
        !verify_original_stdout.contains("reached-other"),
        "expected the post-switch write to be ABSENT from the ORIGINAL database (it must have \
         reached the newly selected target instead), got: {verify_original_stdout:?}"
    );
    assert!(
        verify_original_stdout.contains("x\n\nRows: 0 | Elapsed:"),
        "expected the explicit :Confirm query against the ORIGINAL database to find zero rows \
         (the real, non-vacuous other side of the two-sided location proof -- a query that can \
         only ever be empty regardless of where the write actually landed would prove nothing), \
         got: {verify_original_stdout:?}"
    );
    let verify_other = run_grax_with_stdin(
        &["open", other_path.to_str().unwrap()],
        b"MATCH (x:Confirm) RETURN x;\n:quit\n",
    );
    assert!(verify_other.status.success());
    let verify_other_stdout = String::from_utf8_lossy(&verify_other.stdout);
    assert!(
        verify_other_stdout.contains("reached-other"),
        "expected the post-switch write to be durably present in the NEWLY SELECTED database \
         specifically, got: {verify_other_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    other_path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 13 (AC5/AC2): the full nested-source-plus-switch propagation
/// proof. An OUTER script sources an INNER script; the INNER script performs the switch. Round-1 review
/// finding: the original design distinguished the three post-switch statements by which CANNED RESPONSE
/// VALUE they rendered -- but the scripted server assigns responses purely by connection arrival order
/// and discards the request body entirely, so the "value N came from statement N" claim was never
/// actually verified; a wrongly-ordered dispatch would still produce values 1, 2, 3 in the order they
/// happened to connect, passing vacuously. Recording each request's own BODY (`start_recording_
/// loopback_server`, Cluster B) and decoding its `statement` field closes this: the three post-switch
/// statements are now textually DISTINCT (`RETURN 101;`/`RETURN 102;`/`RETURN 103;`), so the exact
/// recorded statement sequence is itself the proof of dispatch order, independent of response content.
#[test]
fn nested_sourced_switch_propagates_through_all_frames_and_to_the_top_level_caller() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("nested-source-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let ok_response = serde_json::to_vec(&WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    })
    .unwrap();
    let script = vec![
        ("HTTP/1.1 200 OK", ok_response.clone()),
        ("HTTP/1.1 200 OK", ok_response.clone()),
        ("HTTP/1.1 200 OK", ok_response),
    ];
    let (url, rx, accepted, handle) = start_recording_loopback_server(script);

    let inner_path = tmp("nested-source-switch-inner");
    std::fs::write(
        &inner_path,
        format!(
            "CREATE (m:Marker {{n: 811}}) RETURN m;\n\
             :connect {url}\n\
             RETURN 101;\n"
        ),
    )
    .unwrap();
    let outer_path = tmp("nested-source-switch-outer");
    std::fs::write(
        &outer_path,
        format!(
            "CREATE (m:Marker {{n: 812}}) RETURN m;\n\
             :source {}\n\
             RETURN 102;\n",
            inner_path.to_str().unwrap()
        ),
    )
    .unwrap();

    let input = format!(
        ":source {}\n\
         RETURN 103;\n\
         :quit\n",
        outer_path.to_str().unwrap()
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected a clean exit after the nested resumption, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let requests = drain_recorded_requests(rx, handle, 3);
    assert_recorded_request_log(
        &requests,
        &[("POST", "/query"), ("POST", "/query"), ("POST", "/query")],
        &accepted,
    );
    let statements: Vec<String> = requests
        .iter()
        .map(|r| {
            let text = std::str::from_utf8(&r.body).expect("recorded request body is valid UTF-8");
            let decoded: grax_wire::WireRequest =
                grax_wire::from_json(text).expect("decode recorded request body as JSON");
            decoded.statement
        })
        .collect();
    assert_eq!(
        statements,
        vec![
            "RETURN 101".to_string(),
            "RETURN 102".to_string(),
            "RETURN 103".to_string(),
        ],
        "expected the INNER file's own post-switch statement first (innermost resumption), then \
         the OUTER file's own post-switch statement (cascading outward), then the TOP-LEVEL \
         caller's own statement after :source finished (proving it reached the same newly \
         selected target) -- in exactly that order"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let outer_pre_pos = stdout.find("n:812").unwrap_or_else(|| {
        panic!("expected the outer file's own pre-source line, got: {stdout:?}")
    });
    let inner_pre_pos = stdout.find("n:811").unwrap_or_else(|| {
        panic!("expected the inner file's own pre-switch line, got: {stdout:?}")
    });
    assert!(
        outer_pre_pos < inner_pre_pos,
        "expected the outer file's own pre-source line before the inner file's own pre-switch \
         line, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&inner_path);
    let _ = std::fs::remove_file(&outer_path);
}

/// Phase 6 Slice 6, sub-slice 6c, Story 2 (AC4): the `-c` one-shot mirror of
/// `nested_source_shares_timing_with_later_results`, using the identical doubly-nested outer/inner
/// `:source` shape `command_mode_sourced_switch_propagates_through_nested_frames` (immediately below)
/// already established for switching -- but proving a `:timing off` set inside the innermost file
/// propagates both to the outer file's own resumption and to the process's overall rendering, driven
/// entirely through `-c` (no piped stdin at all).
#[test]
fn command_mode_sourced_timing_off_propagates_through_nested_frames() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("nested-source-timing-cmd").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let inner_path = tmp("nested-source-timing-cmd-inner");
    std::fs::write(&inner_path, ":timing off\nRETURN 1;\n").unwrap();
    let outer_path = tmp("nested-source-timing-cmd-outer");
    std::fs::write(
        &outer_path,
        format!(":source {}\nRETURN 2;\n", inner_path.to_str().unwrap()),
    )
    .unwrap();

    let output = run_grax(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        &format!(":source {}", outer_path.to_str().unwrap()),
    ]);

    assert!(
        output.status.success(),
        "expected a clean exit after the nested resumption in command mode, got status {:?}, \
         stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let footers: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Rows: ")).collect();
    assert_eq!(
        footers.len(),
        2,
        "expected exactly two rendered row footers (the inner file's read, then the outer file's \
         read after :source returns), got: {stdout:?}"
    );
    for footer in &footers {
        assert!(
            !footer.contains("Elapsed"),
            ":timing off, set inside the innermost sourced file, must suppress Elapsed both there \
             and after resumption in the outer file, got footer: {footer:?}"
        );
    }

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&inner_path);
    let _ = std::fs::remove_file(&outer_path);
}

/// Phase 6 Slice 5, sub-slice 5d, Story 13 (AC5/AC2): the `-c` one-shot mirror of
/// `nested_sourced_switch_propagates_through_all_frames_and_to_the_top_level_caller` -- the identical
/// nested outer/inner fixture, driven via `-c ":source <outer>"` instead of piped stdin (no
/// top-level-after step: a `-c` command has no "further top-level statement" concept, since the single
/// `-c` argument IS the entire top-level program), proving the SAME innermost-first, cascading-outward
/// resumption holds through `run_command_target`'s own dispatch path. Uses the same recorded-request-
/// body technique as the stdin variant, for the same round-1 review reason.
#[test]
fn command_mode_sourced_switch_propagates_through_nested_frames() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("nested-source-switch-cmd").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let ok_response = serde_json::to_vec(&WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    })
    .unwrap();
    let script = vec![
        ("HTTP/1.1 200 OK", ok_response.clone()),
        ("HTTP/1.1 200 OK", ok_response),
    ];
    let (url, rx, accepted, handle) = start_recording_loopback_server(script);

    let inner_path = tmp("nested-source-switch-cmd-inner");
    std::fs::write(
        &inner_path,
        format!(
            "CREATE (m:Marker {{n: 821}}) RETURN m;\n\
             :connect {url}\n\
             RETURN 201;\n"
        ),
    )
    .unwrap();
    let outer_path = tmp("nested-source-switch-cmd-outer");
    std::fs::write(
        &outer_path,
        format!(
            "CREATE (m:Marker {{n: 822}}) RETURN m;\n\
             :source {}\n\
             RETURN 202;\n",
            inner_path.to_str().unwrap()
        ),
    )
    .unwrap();

    let output = run_grax(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        &format!(":source {}", outer_path.to_str().unwrap()),
    ]);

    assert!(
        output.status.success(),
        "expected a clean exit after the nested resumption in command mode, got status {:?}, \
         stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let requests = drain_recorded_requests(rx, handle, 2);
    assert_recorded_request_log(
        &requests,
        &[("POST", "/query"), ("POST", "/query")],
        &accepted,
    );
    let statements: Vec<String> = requests
        .iter()
        .map(|r| {
            let text = std::str::from_utf8(&r.body).expect("recorded request body is valid UTF-8");
            let decoded: grax_wire::WireRequest =
                grax_wire::from_json(text).expect("decode recorded request body as JSON");
            decoded.statement
        })
        .collect();
    assert_eq!(
        statements,
        vec!["RETURN 201".to_string(), "RETURN 202".to_string()],
        "expected the INNER file's own post-switch statement first (innermost resumption), then \
         the OUTER file's own post-switch statement (cascading outward), in exactly that order"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let outer_pre_pos = stdout.find("n:822").unwrap_or_else(|| {
        panic!("expected the outer file's own pre-source line, got: {stdout:?}")
    });
    let inner_pre_pos = stdout.find("n:821").unwrap_or_else(|| {
        panic!("expected the inner file's own pre-switch line, got: {stdout:?}")
    });
    assert!(
        outer_pre_pos < inner_pre_pos,
        "expected the outer file's own pre-source line before the inner file's own pre-switch \
         line, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&inner_path);
    let _ = std::fs::remove_file(&outer_path);
}

/// Phase 6 Slice 5, sub-slice 5d, Story 14 (AC5/AC2): `:format json` is selected exactly once, before a
/// REAL SUCCESSFUL switch, and the input never reissues `:format` afterward -- the final statement still
/// rendering in JSON is therefore the observable behavior the story's own change-proof describes
/// (format is not reinitialized by the new per-target executor). Round-1 review finding: a black-box
/// test cannot fully verify the STRUCTURAL claim that `format` lives only in the persistent outer
/// session (an internal reset immediately followed by re-restoration from some other source would look
/// identical from outside) -- that structural guarantee is Story 1's own placement design, confirmed by
/// source inspection in this cluster's own plan document, not by this test alone. What this test DOES
/// verify behaviorally: exactly one `"kind":"rows"` line exists (not zero -- format wasn't lost; not
/// two or more -- no hidden second render), and its content is the post-switch statement's own real
/// result.
#[test]
fn format_persists_across_a_successful_switch_without_reselection() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("format-persists-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let input = format!(":format json\n:connect {url}\nRETURN 1;\n:quit\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected the switch and the final statement to both succeed, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let json_lines: Vec<&str> = stdout
        .lines()
        .filter(|l| l.contains("\"kind\":\"rows\""))
        .collect();
    assert_eq!(
        json_lines.len(),
        1,
        "expected exactly one JSON rows response: the input selects :format json exactly once and \
         never reselects it, so the post-switch statement rendering in JSON at all (not zero, not \
         more than one) is the observable behavior this story's own change-proof describes, got: \
         {stdout:?}"
    );
    let decoded: WireResponse = from_json(&json_lines[0][json_lines[0].find('{').unwrap_or(0)..])
        .expect("the :format json output must decode as a WireResponse");
    match decoded.body {
        WireResponseBody::Rows { rows, .. } => {
            assert_eq!(rows, vec![vec![WireCell::Int(1)]]);
        }
        other => panic!("expected a Rows body, got: {other:?}"),
    }

    handle
        .join()
        .expect("loopback server thread must not panic");

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 2 (AC4): `:timing off` is selected exactly once, before a
/// real successful switch, and is never reselected -- mirroring `format_persists_across_a_
/// successful_switch_without_reselection` exactly, but observing the OTHER session-state field. The
/// default table format's `Rows: N | Elapsed: ...` footer (gated by Phase 6 Slice 6c, Pass P1) is the
/// black-box observable: its `Elapsed` component must be absent from the post-switch statement's own
/// rendering, and its row count must still be present.
#[test]
fn timing_persists_across_a_successful_switch_without_reselection() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("timing-persists-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let input = format!(":timing off\n:connect {url}\nRETURN 1;\n:quit\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected the switch and the final statement to both succeed, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Rows: 1"),
        "expected the post-switch statement to still render its row count, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("Elapsed"),
        "expected :timing off (selected before the switch, never reselected) to still suppress the \
         elapsed component after the switch, got: {stdout:?}"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 2 (AC4): mirrors `switch_construction_failure_at_top_level_
/// preserves_target_and_persistent_state` exactly, but observes timing instead of format. `:timing
/// off` is selected FIRST, before either construction failure, so every probe statement rendering
/// with no `Elapsed` component afterward proves the selection survived both failures rather than
/// having been freshly reselected.
#[test]
fn timing_persists_across_a_failed_switch_and_the_session_remains_usable() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("timing-persists-failed-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let bad_url = "https://bad-scheme";
    let nonexistent_path = std::env::temp_dir().join(format!(
        "grax-cli-6c-p2-nonexistent-{}-{}.grax",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&nonexistent_path);
    let engine_message = match grax::Database::open(&nonexistent_path) {
        Ok(_) => panic!("expected open of a nonexistent path to fail"),
        Err(error) => error.to_string(),
    };
    assert!(!nonexistent_path.exists());

    let input = format!(
        ":timing off\n\
         :connect {bad_url}\n\
         RETURN 1;\n\
         :open {nonexistent_path}\n\
         RETURN 2;\n\
         RETURN 3;\n\
         :quit\n",
        nonexistent_path = nonexistent_path.to_str().unwrap(),
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    let expected_connect_diagnostic = format!(
        "error: connect URL {bad_url:?} must start with \"http://\"; no TLS dialing path exists\n"
    );
    let expected_open_diagnostic =
        format!("error: failed to open database {nonexistent_path:?}: {engine_message}\n",);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stderr,
        format!("{expected_connect_diagnostic}{expected_open_diagnostic}"),
        "expected exactly the two construction-failure diagnostics, in order"
    );
    assert!(
        !output.status.success(),
        "expected the two recoverable construction failures to survive to the final exit status, \
         got status {:?}, stderr {stderr:?}",
        output.status,
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let row_footers: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Rows: ")).collect();
    assert_eq!(
        row_footers.len(),
        3,
        "expected exactly three rendered row footers (the two probes, then the final RETURN 3;), \
         got: {stdout:?}"
    );
    for footer in &row_footers {
        assert!(
            !footer.contains("Elapsed"),
            ":timing off (selected before either construction failure, never reselected) must \
             still suppress the elapsed component after both failures, got footer: {footer:?}"
        );
    }

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 14 (AC5): `run_plain_target`'s own `overall_failure`
/// accumulator (structurally identical to, but distinct from, `run_command_target`'s own -- the one
/// Story 4's own fix targeted) must ALSO survive a successful switch. A deterministic, side-effect-free
/// recoverable failure (`:rollback` with no active transaction) is recorded, then a REAL successful
/// switch and later successful work follow, reaching clean EOF with no explicit `:quit` -- the overall
/// exit status must still reflect the earlier failure despite everything after it succeeding.
#[test]
fn accumulated_plain_input_failure_survives_a_later_successful_switch() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("plain-failure-survives-switch").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let input = format!(":rollback\n:connect {url}\nRETURN 1;\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        !output.status.success(),
        "expected the earlier recoverable failure to survive to the final exit status despite the \
         later successful switch and successful work, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stderr,
        b"error: :rollback: no active transaction\n".to_vec()
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("n\n1\n"),
        "expected the later successful statement to still reach the newly selected remote target, \
         got: {stdout:?}"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, sub-slice 5d, Story 4: a `:connect` dispatched from *inside* a `:source`d file
/// resumes the file's own remaining lines against the newly selected target, ahead of Story 13's own
/// more exhaustive scenario matrix -- proves the `drive_source_frame`/`resume_open_sources` mechanism
/// this story adds genuinely works, not merely that a top-level switch does. If the switch silently
/// abandoned the sourced file's remaining line instead of resuming it, the loopback server would never
/// receive its one expected request; in that case this test fails cleanly on the missing-output
/// assertion below (the stdin already queued up `:quit` as the next top-level line once the abandoned
/// frame is skipped, so `run_plain_target` reaches a clean exit rather than hanging) -- independently
/// confirmed by a non-committed local revert of the resumption fix (see this story's own plan
/// document's "Verification" section).
#[test]
fn connect_inside_sourced_file_resumes_remaining_lines_on_the_new_target() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("connect-resume-outer").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let script_path = tmp("connect-resume-script");
    std::fs::write(
        &script_path,
        format!("CREATE (m:Marker {{n: 501}}) RETURN m;\n:connect {url}\nRETURN 1;\n"),
    )
    .unwrap();

    let input = format!(":source {}\n:quit\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        output.status.success(),
        "expected a clean exit after the resumed switch, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let marker_pos = stdout.find("n:501").unwrap_or_else(|| {
        panic!("expected the embedded marker statement's own output, got: {stdout:?}")
    });
    let remote_pos = stdout.find("n\n1\n").unwrap_or_else(|| {
        panic!("expected the resumed post-switch statement's own rendered result, got: {stdout:?}")
    });
    assert!(
        marker_pos < remote_pos,
        "expected the embedded statement to render before the resumed remote one, got: {stdout:?}"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Phase 6 Slice 5, sub-slice 5d, Story 4 (round-1 review finding, round-2 review correction to this
/// comment's own narrative): a recoverable failure produced *while resuming* after one switch must
/// survive being combined with a *second*, later switch, not just a plain exit. The exact sequence:
/// the first `:connect` (to an unreachable target) itself produces no failure at all; only afterward,
/// while `resume_open_sources` resumes the inner file's own next line, does `:begin` return its
/// capability error before any network I/O -- and `resume_open_sources` combines that failure
/// with the *second* `:connect` (to a real loopback server) it then reaches in the very same call,
/// producing one `Leave(Switch(..), ..., Occurred)`. `run_command`'s own outer loop previously had no
/// persistent failure accumulator of its own: `run_command_target` discarded exactly this combined
/// `Switch` outcome's own `RecoverableFailure` entirely, silently losing it the moment the second
/// switch was handled, rather than only when the shell actually exited. The final statement (against
/// the loopback target) still succeeds -- proving the overall exit reports failure despite it.
#[test]
fn command_switch_preserves_a_resumed_failure_across_a_later_switch() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("connect-nested-switch-failure").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (final_url, handle) = start_single_read_loopback_server(&response);

    // RFC 5737 TEST-NET-2: guaranteed non-routable. Neither `RemoteBackend::new` (Story 3, a pure
    // string check) nor `RemoteBackend::begin_transaction` (a hardcoded `Err`, checked only after
    // `dispatch_line`'s own capability gate already refused it) ever attempts to dial this address --
    // it is chosen defensively, not because any current code path could reach it.
    let inner_path = tmp("connect-nested-switch-failure-inner");
    std::fs::write(&inner_path, ":connect http://198.51.100.1\n:begin\n").unwrap();

    let outer_path = tmp("connect-nested-switch-failure-outer");
    std::fs::write(
        &outer_path,
        format!(
            ":source {}\n:connect {final_url}\nRETURN 1;\n",
            inner_path.to_str().unwrap()
        ),
    )
    .unwrap();

    let output = run_grax(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        &format!(":source {}", outer_path.to_str().unwrap()),
    ]);

    assert!(
        !output.status.success(),
        "expected the resumed :begin capability failure to survive the second, later switch, got \
         status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("n\n1\n"),
        "expected the final statement to still run successfully against the newly selected target, \
         got: {stdout:?}"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&inner_path);
    let _ = std::fs::remove_file(&outer_path);
}

/// Phase 6 Slice 5, sub-slice 5b, Story 20 (AC3): re-proves `:begin`/`:commit`/`:rollback`'s refusal
/// against the now-LIVE HTTP `RemoteBackend` (Story 3 originally proved this against the pre-Story-6
/// stub backend). `RemoteBackend::transaction_capable()` returns `false` unconditionally, and
/// `dispatch_line`'s own `:begin`/`:commit`/`:rollback` arms (`crates/grax-cli/src/main.rs`) each
/// check capability FIRST, before calling any other backend method -- there is no code path from any
/// of these three commands to an HTTP request when that check returns false. The server here handles
/// exactly ONE connection ever: if a refusal wrongly attempted a request, that connection would be
/// consumed there, leaving nothing for the later read to connect to, so the read would fail rather
/// than the test silently passing.
#[test]
fn remote_transaction_control_is_refused_with_the_exact_approved_message_and_the_session_stays_usable(
) {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let output = run_grax_with_stdin(
        &["connect", &url],
        b":begin\n:commit\n:rollback\nRETURN 1;\n:quit\n",
    );

    // Non-zero because each of the three refused commands is a recoverable failure
    // (`RecoverableFailure::Occurred.fold_into` -> `ExitCode::FAILURE` at `:quit`'s own eventual
    // shutdown, `main.rs`'s own pre-existing, already-established behavior) -- the real AC3-relevant
    // proof is the exact stderr text and the later read's own successful rendering, not this exit
    // code by itself.
    assert!(
        !output.status.success(),
        "expected the exit code to report the three refused commands' own recoverable failures, \
         got status {:?}, stdout {:?}",
        output.status,
        String::from_utf8_lossy(&output.stdout)
    );

    // Exact match, not `.contains(...)`: the approved message must appear with NO
    // `:begin:`/`:commit:`/`:rollback:` prefix (unlike the separate active-state diagnostics, which
    // do carry one but are never reached here) and no other diagnostic interleaved -- one line per
    // refused command, in order, and nothing else.
    let approved_line = "error: transactions require embedded mode (`grax open`)\n";
    let expected_stderr = approved_line.repeat(3);
    assert_eq!(
        output.stderr,
        expected_stderr.as_bytes(),
        "expected stderr to be exactly the approved message repeated three times, got: {:?}",
        String::from_utf8_lossy(&output.stderr)
    );

    // Round-1 Codex review finding: `stdout.contains('1')` is not precise proof -- a lone `1` could
    // come from `Rows: 1` or from the elapsed-time text, not necessarily the rendered row itself.
    // Assert the exact table structure instead (this file's own established pattern from Cluster 5's
    // `looks_like_a_duration_debug_value`), then require nothing else follows it: this is the only
    // statement dispatched after the three refusals, so stdout must be exactly this one table
    // rendering, with no other content before or after it.
    let stdout = String::from_utf8_lossy(&output.stdout);
    let table_prefix = "n\n1\n\nRows: 1 | Elapsed: ";
    let after_table_prefix = stdout.strip_prefix(table_prefix).unwrap_or_else(|| {
        panic!(
            "expected the later RETURN 1 read's table rendering to prove the session remained idle \
             and usable after all three refusals, got: {stdout:?}"
        )
    });
    let elapsed_line_end = after_table_prefix.find('\n').unwrap_or_else(|| {
        panic!("expected the table footer's elapsed-time line to end in a newline, got: {stdout:?}")
    });
    let elapsed_text = &after_table_prefix[..elapsed_line_end];
    assert!(
        looks_like_a_duration_debug_value(elapsed_text),
        "expected the skipped elapsed-time field to look like a real `Duration` debug value, got \
         {elapsed_text:?} in stdout: {stdout:?}"
    );
    let after_table_render = &after_table_prefix[elapsed_line_end + 1..];
    assert!(
        after_table_render.is_empty(),
        "expected nothing else after the one table rendering (no other statement runs), got: \
         {after_table_render:?} in stdout: {stdout:?}"
    );

    // The server only ever accepts ONE connection at all; if any of the three refused commands had
    // wrongly issued a request, that connection would have been consumed there instead of by the
    // later read, which would then fail to connect (nothing else listening) rather than succeed.
    // Joining the server thread here confirms the one real request (from the read alone) completed
    // without panicking.
    handle
        .join()
        .expect("loopback server thread must not panic");
}

/// Phase 6 Slice 5, sub-slice 5b, Story 13 (AC1): a remote `:format json` read renders through the
/// client's own canonical `grax_cli::render_json` encoder, never echoing the server's own response
/// bytes verbatim. The server's raw body here is a deliberately pretty-printed, field-reordered (but
/// still valid) `WireResponse` JSON string -- a typed value serialized through `serde_json` would
/// always match the client's own canonical layout and prove nothing, so this uses
/// `start_single_read_loopback_server_with_raw_body` instead.
#[test]
fn remote_json_format_renders_canonical_json_never_echoed_server_bytes() {
    // Deliberately: multi-line, indented, and with `body` ordered before `format_version` --
    // structurally unlike anything `to_json`'s own compact, field-declaration-order output would
    // ever produce. The cell itself is the plain bare `1` a js-safe `WireCell::Int` actually
    // (de)serializes as (`crates/grax-wire/src/cell.rs`'s own `SerializeUnchecked` impl) -- an
    // earlier draft of this fixture used a `{"kind":"int","value":1}` tagged shape, which is not
    // this wire format's real `Int` representation at all and silently decoded as an unrelated
    // `WireCell::Map` instead, masking the very canonicalization property this test exists to prove.
    let server_body = format!(
        r#"{{
  "body"           :   {{
    "kind": "rows",
    "columns": [
      "n"
    ],
    "rows": [
      [
        1
      ]
    ],
    "stats": {{
      "rows_returned": 1
    }}
  }},
  "format_version": {}
}}"#,
        grax_wire::WireVersion::CURRENT.0
    )
    .into_bytes();
    let (url, handle) = start_single_read_loopback_server_with_raw_body(server_body);

    let output = run_grax_with_stdin(&["connect", &url], b":format json\nRETURN 1;\n:quit\n");

    assert!(
        output.status.success(),
        "expected a clean exit, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);

    // Round-2 Codex review finding: even the full expected line, checked via `contains`, would
    // still pass if stdout carried the canonical line PLUS extra unexpected content (garbage, an
    // echoed request, a duplicate line) before or after it. Round-3 finding: filtering to
    // `{`-prefixed lines still lets an unrelated NON-`{`-prefixed line pass through unnoticed
    // (e.g. `unexpected\n{expected}\n`). Compare the COMPLETE stdout exactly -- the canonical
    // rendering plus the one trailing newline `println!` (this CLI's own output mechanism) always
    // appends -- rather than filtering lines at all.
    let expected_json =
        grax_cli::render_json(&["n".to_string()], &[vec![grax_wire::WireCell::Int(1)]])
            .expect("build the expected canonical JSON line");
    assert_eq!(
        stdout,
        format!("{expected_json}\n"),
        "expected stdout to be exactly the canonical rendering plus one trailing newline"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");
}

/// A loopback server that answers every connection it receives (up to `max_requests`, generously
/// above what a correct client would ever open) with the same scripted response, and reports the
/// TOTAL number of connections it actually accepted once its observation window closes -- unlike a
/// single-accept server, this can positively catch a second, wrongly-issued request rather than
/// merely being unable to respond to one (Phase 6 Slice 5, sub-slice 5b, Story 14, round-1 review
/// finding: a single-`accept()` helper never actually counts anything, so a second, fire-and-forget
/// request could pass undetected). Waits up to `initial_wait` for the FIRST connection (generous,
/// since spawning the real `grax` process and letting it connect can itself take a while); after
/// EACH connection is fully serviced (request read, response flushed), the deadline is reset to a
/// full `settle` window measured from that moment -- round-2 review finding: resetting it any
/// earlier (e.g. right at `accept()`) would let a slow response consume part or all of the window a
/// genuinely delayed second connection needs to arrive within, undermining the very cardinality
/// proof this helper exists for.
fn start_counting_loopback_server(
    response: &WireResponse,
    max_requests: usize,
    initial_wait: std::time::Duration,
    settle: std::time::Duration,
) -> (
    String,
    std::sync::mpsc::Receiver<usize>,
    std::thread::JoinHandle<()>,
) {
    use std::io::{BufRead as _, Read as _, Write as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    listener
        .set_nonblocking(true)
        .expect("set the listener non-blocking so the accept loop can poll with a deadline");
    let addr = listener.local_addr().expect("read loopback local addr");
    let body = serde_json::to_vec(response).expect("encode response");
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let mut count = 0usize;
        let mut deadline = std::time::Instant::now() + initial_wait;
        while count < max_requests && std::time::Instant::now() < deadline {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    count += 1;
                    stream
                        .set_nonblocking(false)
                        .expect("accepted connections are handled with ordinary blocking I/O");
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
                        if let Some((name, value)) =
                            line.trim_end_matches(['\r', '\n']).split_once(':')
                        {
                            if name.eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    let mut request_body = vec![0u8; content_length];
                    let _ = reader.read_exact(&mut request_body);
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                         Connection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(&body);
                    let _ = stream.flush();
                    // Round-2 Codex review finding: resetting the deadline BEFORE servicing this
                    // connection would let the loop exit immediately after a slow first response,
                    // without ever giving an already-queued second connection its own full `settle`
                    // window. Reset it here instead, only once this connection's own response has
                    // actually been sent, so a second connection genuinely gets a full `settle`
                    // window measured from the moment this one finished, not from when it started.
                    deadline = std::time::Instant::now() + settle;
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
        let _ = tx.send(count);
    });
    (format!("http://{addr}"), rx, handle)
}

/// Phase 6 Slice 5, sub-slice 5b, Story 14 (AC1): a remote `:format ndjson` read renders the exact
/// Header/Row/Stats record shape end to end through the real process, and the server observes
/// exactly one request despite the NDJSON format selection (proving NDJSON is a purely local
/// re-presentation of the same single buffered response, not a second request) -- proven by a real
/// accept-loop count, not merely a single-accept server's inability to answer a second connection.
#[test]
fn remote_ndjson_format_renders_header_row_stats_with_one_request() {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, request_count, handle) = start_counting_loopback_server(
        &response,
        4, // generously above what a correct client would ever open for one statement
        std::time::Duration::from_secs(10), // generous: process spawn + connect
        std::time::Duration::from_millis(300), // tight: how long to wait for a SECOND request
    );

    let output = run_grax_with_stdin(&["connect", &url], b":format ndjson\nRETURN 1;\n:quit\n");

    assert!(
        output.status.success(),
        "expected a clean exit, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);

    // Round-1 Codex review finding: finding each record independently via `.find()` would still
    // pass on reordered or duplicated records. Round-2 finding: even a single `contains(&block)`
    // check on the full expected block would still pass if stdout ALSO carried extra NDJSON-shaped
    // records before or after it. Round-3 finding: filtering to `{`-prefixed lines still lets an
    // unrelated NON-`{`-prefixed line pass through unnoticed. Compare the COMPLETE stdout exactly --
    // the three-record block `grax_cli::render_ndjson` produces (already `\n`-terminated per record)
    // plus the one further trailing newline `println!` (this CLI's own output mechanism) always
    // appends -- rather than filtering lines at all. An end-to-end proof of the whole pipeline's
    // wiring, not a re-test of `render_ndjson`'s own internal correctness (already unit-tested
    // independently in this cluster's own
    // `execute_idle_statement_with_ndjson_format_renders_header_row_stats_in_order`).
    let expected_ndjson = grax_cli::render_ndjson(&["n".to_string()], &[vec![WireCell::Int(1)]])
        .expect("build the expected exact NDJSON block");
    assert_eq!(
        stdout,
        format!("{expected_ndjson}\n"),
        "expected stdout to be exactly the three-record NDJSON block plus one trailing newline"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");
    let observed_requests = request_count
        .recv()
        .expect("server thread must report its count");
    assert_eq!(
        observed_requests, 1,
        "expected exactly one HTTP request for the one NDJSON-formatted read, observed {observed_requests}"
    );
}

/// One scripted server behavior for one accepted connection, in
/// [`start_scripted_loopback_server`]'s own accept-order sequence (Phase 6 Slice 5, sub-slice 5b,
/// Story 12).
enum ScriptedResponse {
    /// Read the request fully, then reply with this exact status line and raw body bytes, with a
    /// `Content-Length` header matching the body's own real length.
    Respond(&'static str, Vec<u8>),
    /// Read the request fully, then reply with this status line and a `Content-Length` header
    /// declaring `declared_len` bytes while actually writing back `actual_body` (which may be
    /// shorter) -- used for the cap-overflow scenario, where the declared length alone (checked
    /// before any body byte is read) is what `read_response`'s pre-existing cap rejects.
    RespondWithDeclaredLength {
        status_line: &'static str,
        actual_body: Vec<u8>,
        declared_len: usize,
    },
    /// Read the request fully, then close the connection without writing any response at all -- the
    /// connection-refused/incomplete-body transport-failure scenario (mirrors
    /// `remote_backend.rs`'s own `#[cfg(test)]`-private `LoopbackServer::start_and_close_immediately`
    /// technique, reimplemented here per the same duplication precedent Story 7 already established).
    CloseWithoutResponding,
}

/// A loopback server that accepts a fixed *sequence* of connections, replying to each with the next
/// entry of `script` in order -- unlike [`start_single_read_loopback_server`] (Story 7, one accept
/// only), a `:connect <url>` session is fixed to one URL for its whole lifetime, so proving recovery
/// across several distinct failure classes within one live interactive session requires one fixed
/// listener address serving a sequence of distinct scripted responses across that session's
/// successive statements (Phase 6 Slice 5, sub-slice 5b, Story 12).
fn start_scripted_loopback_server(
    script: Vec<ScriptedResponse>,
) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{BufRead as _, Read as _, Write as _};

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
                ScriptedResponse::RespondWithDeclaredLength {
                    status_line,
                    actual_body,
                    declared_len,
                } => {
                    let _ = write!(
                        stream,
                        "{status_line}\r\nContent-Type: application/json\r\nContent-Length: \
                         {declared_len}\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(&actual_body);
                    let _ = stream.flush();
                }
                ScriptedResponse::CloseWithoutResponding => {
                    // `stream` drops here, closing the connection with no response written at all.
                }
            }
        }
    });
    (format!("http://{addr}"), handle)
}

/// One request recorded by [`start_recording_loopback_server`] -- unlike this file's own
/// [`start_scripted_loopback_server`] above (which discards method/path), Phase 6 Slice 5,
/// sub-slice 5d, Cluster B (Stories 8-9) needs the exact accepted method and path, so this is a
/// deliberate, minimal duplication of `remote_full_surface.rs`'s own identically-shaped
/// `RecordedRequest`/server, under distinct names to avoid colliding with this file's own existing
/// scripted-server vocabulary (this crate's test files intentionally share no test-support module --
/// see `start_single_read_loopback_server`'s own doc comment above).
struct RecordedRequest {
    method: String,
    path: String,
    /// The raw request body bytes -- round-2 review finding: without this, canned responses are
    /// assigned purely by connection order/count, so a test could not distinguish "the right
    /// statement was sent" from "some `POST /query` was sent, with the right response replayed back
    /// regardless of what was actually asked for."
    body: Vec<u8>,
}

/// After the scripted sequence completes, how long to keep polling the still-open listener for a
/// surplus (retry) connection before giving up -- mirrors `remote_full_surface.rs`'s own identical
/// constant.
const EXTRA_ACCEPT_WINDOW: std::time::Duration = std::time::Duration::from_millis(200);

/// A loopback server that accepts a fixed SEQUENCE of connections, replying to each with the next
/// `(status_line, body)` entry of `script` in order, recording every accepted connection's real
/// method and path onto the returned channel in arrival order, then polling for
/// [`EXTRA_ACCEPT_WINDOW`] so a surplus connection has somewhere to land and be counted -- ported
/// verbatim from `remote_full_surface.rs`'s own `start_scripted_loopback_server`.
fn start_recording_loopback_server(
    script: Vec<(&'static str, Vec<u8>)>,
) -> (
    String,
    std::sync::mpsc::Receiver<RecordedRequest>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::thread::JoinHandle<()>,
) {
    use std::io::{BufRead as _, Read as _, Write as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let (tx, rx) = std::sync::mpsc::channel();
    let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepted_thread = std::sync::Arc::clone(&accepted);
    let handle = std::thread::spawn(move || {
        for (status_line, body) in script {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
            let mut request_body = vec![0u8; content_length];
            let _ = reader.read_exact(&mut request_body);

            let _ = tx.send(RecordedRequest {
                method,
                path,
                body: request_body,
            });

            let _ = write!(
                stream,
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(&body);
            let _ = stream.flush();
        }

        listener
            .set_nonblocking(true)
            .expect("set loopback listener non-blocking for the extra accept window");
        let deadline = std::time::Instant::now() + EXTRA_ACCEPT_WINDOW;
        while std::time::Instant::now() < deadline {
            if let Ok((extra, _)) = listener.accept() {
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                drop(extra);
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // Final drain: a connection arriving during the loop's last `sleep` (after its final
        // in-window `accept()` but before `deadline`) would otherwise go uncounted.
        if let Ok((extra, _)) = listener.accept() {
            accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            drop(extra);
        }
    });
    (format!("http://{addr}"), rx, accepted, handle)
}

/// Drains exactly `n` recorded requests in arrival order from `rx`, then joins `handle` -- which does
/// not return until the extra-accept-window has fully elapsed, making a subsequent `accepted.load()`
/// check a genuine "no hidden retries" proof. Ported from `remote_full_surface.rs`'s own
/// `drain_requests`.
fn drain_recorded_requests(
    rx: std::sync::mpsc::Receiver<RecordedRequest>,
    handle: std::thread::JoinHandle<()>,
    n: usize,
) -> Vec<RecordedRequest> {
    let mut requests = Vec::with_capacity(n);
    for _ in 0..n {
        requests.push(
            rx.recv()
                .expect("loopback server must receive this request"),
        );
    }
    handle.join().expect("server thread must not panic");
    requests
}

/// Ported from `remote_full_surface.rs`'s own `assert_request_log`.
fn assert_recorded_request_log(
    requests: &[RecordedRequest],
    expected: &[(&str, &str)],
    accepted: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    let actual: Vec<(&str, &str)> = requests
        .iter()
        .map(|r| (r.method.as_str(), r.path.as_str()))
        .collect();
    assert_eq!(actual, expected, "unexpected request log");
    assert_eq!(
        accepted.load(std::sync::atomic::Ordering::SeqCst),
        expected.len(),
        "expected exactly {} accepted connections, no hidden retries",
        expected.len()
    );
}

/// Ported from `remote_full_surface.rs`'s own `ddl_response`: a canned `WireResponseBody::Ddl` reply
/// for a scripted remote DDL/sugar dispatch.
fn ddl_response(job_id: u32, index_id: u32) -> Vec<u8> {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Ddl {
            job_id,
            index_id,
            generation: 1,
            state: grax_wire::WireIndexJobState::Online,
        },
    };
    serde_json::to_vec(&response).expect("encode ddl response")
}

/// Ported from `remote_full_surface.rs`'s own `ddl_presentation`: the exact expected
/// [`grax_cli::DdlPresentation`] for a `ddl_response` with the same `(job_id, index_id)`.
fn ddl_presentation(job_id: u32, index_id: u32) -> grax_cli::DdlPresentation {
    grax_cli::DdlPresentation {
        job_id,
        index_id,
        generation: 1,
        state: grax_wire::WireIndexJobState::Online,
    }
}

/// Phase 6 Slice 5, sub-slice 5b, Story 12 (AC5): drives one live interactive `:connect` session
/// through every remote failure taxonomy case a `classify_response`-backed `run_read` (Story 11) and
/// `read_response`'s own pre-existing cap/connection-error handling (Story 6) can produce, asserting
/// the process exits cleanly (never crashes or hangs) and that a final scripted success still renders
/// -- proving each case is `LineOutcome::Continue`, not a shell-ending `Break`/`Exit`, matching
/// `dispatch_line`'s own existing behavior for every backend statement error (unchanged production
/// code; this test proves the property holds across the specific remote taxonomy, not just asserts it
/// from source). A request-serialization failure is not exercised here: `run_read` always sends
/// an empty `params` map and an already-valid-UTF-8 `String` statement, so `grax_wire::to_json`
/// cannot fail through this live path today. "Invalid URL/unsupported scheme" and
/// "connection-refused" are exercised by the two
/// standalone tests below instead, since a rejected/never-connected `connect` never reaches a live
/// session to recover *within*.
#[test]
fn every_remote_failure_taxonomy_case_returns_continue_and_a_later_read_still_succeeds() {
    fn success_response(n: i64) -> Vec<u8> {
        let response = WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![WireCell::Int(n)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        serde_json::to_vec(&response).expect("encode response")
    }
    fn well_formed_failure() -> Vec<u8> {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::InvalidQuery,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::InvalidQuery)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        serde_json::to_vec(&failure).expect("encode failure")
    }
    fn consumer_shape_failure() -> Vec<u8> {
        // A declared row count that disagrees with the delivered rows -- `ConsumerError::
        // RowCountMismatch`, a well-formed-shaped but consumer-invalid response.
        let response = WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 5 },
            },
        };
        serde_json::to_vec(&response).expect("encode response")
    }
    // `WireResponse`'s own `Serialize` impl always encodes the CURRENT version regardless of the
    // in-memory field value (see Story 11's own identical note in `remote_backend.rs`'s test module),
    // so an unsupported version must be a hand-crafted raw JSON string, not a serialized struct.
    let unsupported_version_body =
        format!(r#"{{"format_version":{},"body":null}}"#, u32::MAX).into_bytes();

    let script = vec![
        ScriptedResponse::Respond("HTTP/1.1 200 OK", success_response(1)), // baseline success
        ScriptedResponse::CloseWithoutResponding, // connection/transport failure
        ScriptedResponse::Respond("HTTP/1.1 500 Internal Server Error", well_formed_failure()), // definitive server failure
        ScriptedResponse::Respond("HTTP/1.1 200 OK", well_formed_failure()), // status/body mismatch
        ScriptedResponse::Respond("HTTP/1.1 200 OK", unsupported_version_body), // unsupported version
        ScriptedResponse::Respond("HTTP/1.1 200 OK", b"not json".to_vec()), // complete malformed payload
        ScriptedResponse::Respond("HTTP/1.1 200 OK", consumer_shape_failure()), // consumer-shape failure
        ScriptedResponse::RespondWithDeclaredLength {
            status_line: "HTTP/1.1 200 OK",
            actual_body: Vec::new(),
            declared_len: 2 * 1024 * 1024, // exceeds MAX_RESPONSE_BYTES (1 MiB)
        }, // cap overflow
        ScriptedResponse::Respond("HTTP/1.1 200 OK", success_response(2)), // final recovery success
    ];
    let statement_count = script.len();
    let (url, handle) = start_scripted_loopback_server(script);

    let mut input = String::new();
    for _ in 0..statement_count {
        input.push_str("RETURN 1;\n");
    }
    input.push_str(":quit\n");

    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());

    // The session's own overall exit code reports failure because SOME earlier statement failed
    // (`RecoverableFailure::Occurred.fold_into` -> `ExitCode::FAILURE`, `main.rs`'s own existing,
    // pre-established, deliberate behavior) -- AC5's actual requirement is that the shell itself
    // never exits *early* (a `Break`/`Exit` outcome mid-script), which is what the rendered final
    // success below proves: every statement after every failure still ran, including the last one.
    assert!(
        !output.status.success(),
        "expected the overall exit code to report the recoverable failures that occurred, got \
         status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    // A precise structural check (column header, the exact cell value, the blank line, then the
    // footer), not a bare `contains('2')` -- a lone digit could otherwise coincidentally match the
    // baseline success's own "Rows: 1 | Elapsed: ...s" footer text, which is not proof the FINAL
    // row actually rendered.
    assert!(
        stdout.contains("n\n2\n\nRows: 1 | Elapsed: "),
        "expected the final scripted success's exact rendered table (RETURN 1 => 2) -- proving the \
         shell reached and executed the last statement despite every intervening failure -- got: \
         {stdout:?}"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");
}

/// Phase 6 Slice 5, sub-slice 5d, Story 3 (AC3): an invalid URL / unsupported scheme is now rejected
/// by `authority`'s own client-side check at `RemoteBackend::new` -- i.e. before the shell is ever
/// admitted, not merely before the first connection attempt (superseding sub-slice 5b, Story 12's own
/// `invalid_url_is_classified_without_exiting_the_shell`, which proved the pre-Story-3 lazy-rejection
/// behavior this story replaces). Supplies a real one-shot command (`-c :help`) rather than no input at
/// all: with no input supplied, empty stdout would be vacuous -- a shell that *was* admitted and then
/// hit immediate EOF would also produce empty stdout, so absence of output alone cannot distinguish
/// "rejected before admission" from "admitted, then given nothing to do." `:help` is guaranteed to
/// produce real stdout the instant dispatch is reached (round-1 review finding), so its total absence
/// is the actual proof that dispatch never happened. `-c` (not piped stdin) also sidesteps the
/// broken-pipe race `run_grax_with_stdin` would otherwise create against a near-instant startup
/// rejection (the child may exit, closing its own stdin fd, before the parent's `stdin.write_all`
/// completes), following `nonexistent_database_reports_path_and_engine_error_without_prompt`'s own
/// no-stdin-at-all precedent for a startup-rejection scenario.
#[test]
fn invalid_connect_url_is_rejected_before_shell_admission() {
    let output = run_grax(&["connect", "https://example.invalid", "-c", ":help"]);

    assert!(
        !output.status.success(),
        "expected the malformed connect URL to be rejected before shell admission, got status {:?}, \
         stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout, b"",
        "expected :help's own output to never appear -- proving command dispatch was never reached"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("must start with \"http://\""),
        "expected authority's own scheme-rejection diagnostic, got stderr: {stderr:?}"
    );
}

/// Phase 6 Slice 5, sub-slice 5b, Story 12 (AC5): a connection-refused transport failure (nothing
/// listening on the target port at all) is a well-formed-but-unreachable URL, which Story 3's own
/// startup validation must *not* reject -- `authority` checks scheme only, not reachability, so this
/// case is still classified lazily, on the first live statement, exactly as before Story 3. Proves the
/// shell is admitted and recovers afterward (unlike the invalid-scheme case above, which is now
/// rejected before admission and never reaches a statement to recover from at all): the one statement
/// fails, and `:help`'s own text appearing afterward is the proof the shell kept dispatching rather
/// than exiting early.
#[test]
fn connection_refused_is_classified_without_exiting_the_shell() {
    // Bind then immediately drop a listener to obtain a port nothing is listening on afterward,
    // rather than a hardcoded port number that could collide with something else on the host.
    let addr = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        listener.local_addr().expect("read loopback local addr")
    };
    let url = format!("http://{addr}");

    let output = run_grax_with_stdin(&["connect", &url], b"RETURN 1;\n:help\n:quit\n");

    assert!(
        !output.status.success(),
        "expected the exit code to report the one statement's failure, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(":quit - exit the shell"),
        "expected `:help`'s own text after the failed statement, proving the shell kept dispatching \
         rather than exiting early -- got: {stdout:?}"
    );
}

/// Whether `text` looks like a real `std::time::Duration`'s `Debug` output -- the only legitimate
/// shape for the one dynamic field a table render's footer carries. `Duration`'s own `Debug` impl
/// always emits a numeric value (optionally with a decimal point) immediately followed by exactly
/// one of these unit suffixes; anything else (in particular, unexpected trailing content on the same
/// line) is rejected. Checked longest-suffix-first so `"ms"`/`"ns"` are never mistaken for a bare
/// `"s"` suffix.
fn looks_like_a_duration_debug_value(text: &str) -> bool {
    const UNITS: [&str; 4] = ["ns", "\u{b5}s", "ms", "s"];
    let Some(unit) = UNITS.iter().find(|unit| text.ends_with(*unit)) else {
        return false;
    };
    is_a_plain_decimal_number(&text[..text.len() - unit.len()])
}

/// Whether `text` is a plain decimal number of the exact shape `Duration`'s own `Debug` impl emits:
/// one or more digits, optionally followed by exactly one `.` and one or more further digits --
/// never zero, two, or more `.` characters, and never a leading/trailing/standalone `.` (round-3
/// Codex review finding: an earlier draft of this check only verified the character set, so
/// malformed values like `"1..2"`, `"."`, and `"..."` were incorrectly accepted).
fn is_a_plain_decimal_number(text: &str) -> bool {
    let mut parts = text.splitn(2, '.');
    let has_valid_digits = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit());
    let Some(integer_part) = parts.next() else {
        return false;
    };
    if !has_valid_digits(integer_part) {
        return false;
    }
    match parts.next() {
        None => true,
        Some(fractional_part) => has_valid_digits(fractional_part),
    }
}

/// Phase 6 Slice 5, sub-slice 5b, Story 15 (AC1): `:source` reuses the exact same nested-source
/// orchestration for a remote session as it already does for an embedded one (`dispatch_line`'s own
/// `:source` arm is entirely backend-agnostic -- confirmed by reading it directly, no production
/// change was needed for this story). A real sourced file with two read statements and a mid-file
/// `:format json` proves: (a) exactly one independent HTTP request per completed read (the scripted
/// server has exactly two entries, so a skipped or duplicated request would hang or fail the client
/// rather than silently pass -- the same reasoning `every_remote_failure_taxonomy_case_returns_
/// continue_and_a_later_read_still_succeeds` above already relies on for this same helper), and (b)
/// a local format change made mid-file takes effect on the very next remote read, mirroring the
/// embedded path's own existing `nested_source_shares_format_with_later_results`.
#[test]
fn remote_source_runs_two_reads_with_one_request_each_and_a_mid_file_format_change() {
    let script_path = tmp("remote-source-script");
    std::fs::write(
        &script_path,
        "RETURN 1;\n\
         :format json\n\
         RETURN 2;\n",
    )
    .unwrap();

    fn rows_response(n: i64) -> Vec<u8> {
        let response = WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![WireCell::Int(n)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        serde_json::to_vec(&response).expect("encode response")
    }
    let (url, handle) = start_scripted_loopback_server(vec![
        ScriptedResponse::Respond("HTTP/1.1 200 OK", rows_response(1)),
        ScriptedResponse::Respond("HTTP/1.1 200 OK", rows_response(2)),
    ]);

    let input = format!(":source {}\n:quit\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["connect", &url], input.as_bytes());

    assert!(
        output.status.success(),
        "expected a clean exit (both reads succeed), got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);

    // Round-1 Codex review finding: a `.find(...)` substring check on each rendering separately
    // would still pass if stdout also carried unexpected content around either one (the same
    // substring gap Cluster 4's own review found and fixed). Anchor the ENTIRE stdout instead --
    // the only legitimately dynamic component is the table's own elapsed-time text, so that alone
    // is skipped by locating its line's own trailing newline; everything else, including the exact
    // canonical JSON line for the second read, is required to match exactly.
    let table_prefix = "n\n1\n\nRows: 1 | Elapsed: ";
    let after_table_prefix = stdout.strip_prefix(table_prefix).unwrap_or_else(|| {
        panic!("expected stdout to start with the first read's table rendering, got: {stdout:?}")
    });
    let elapsed_line_end = after_table_prefix.find('\n').unwrap_or_else(|| {
        panic!("expected the table footer's elapsed-time line to end in a newline, got: {stdout:?}")
    });
    // Round-2 Codex review finding: skipping to the next newline unconditionally would let
    // unexpected trailing content on the SAME line as the elapsed value slip past unnoticed (e.g.
    // "Elapsed: 1msUNEXPECTED\n{expected_json}\n" would still have satisfied the exact-suffix check
    // below). Validate the skipped text actually looks like a real `std::time::Duration` `Debug`
    // value (its only legitimate shape here) before trusting the newline as the real boundary.
    let elapsed_text = &after_table_prefix[..elapsed_line_end];
    assert!(
        looks_like_a_duration_debug_value(elapsed_text),
        "expected the skipped elapsed-time field to look like a real `Duration` debug value \
         (e.g. \"935.375\u{b5}s\"), got {elapsed_text:?} in stdout: {stdout:?}"
    );
    let after_table_render = &after_table_prefix[elapsed_line_end + 1..];

    let expected_json = grax_cli::render_json(&["n".to_string()], &[vec![WireCell::Int(2)]])
        .expect("build the expected canonical JSON line");
    assert_eq!(
        after_table_render,
        format!("{expected_json}\n"),
        "expected stdout to be exactly the first read's table rendering (elapsed time excepted) \
         followed immediately by the second read's exact canonical JSON line and nothing else, got: \
         {stdout:?}"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");
    let _ = std::fs::remove_file(&script_path);
}

/// Phase 6 Slice 5, sub-slice 5b, Cluster 6 (Stories 17-19, AC2): `:schema`, `:indexes`, and
/// `:index-job <id>` each issue one bounded `GET` against a connected remote session and render the
/// decoded response through the exact same renderers the embedded path already uses
/// (`grax_cli::render_schema`/`render_indexes`/`render_index_job`), unchanged. Unlike the table
/// renderer these three carry no dynamic component at all, so the full session's stdout is compared
/// for EXACT equality against the concatenation of the three real renderer outputs -- no substring
/// or filtered-line check (per Cluster 4/5's own hard-won lesson on why those are insufficient).
#[test]
fn remote_administration_commands_render_through_the_real_renderers_with_one_get_each() {
    let schema = grax_wire::WireSchemaResponse {
        format_version: grax_wire::WireVersion::CURRENT,
        labels: vec!["Person".to_string()],
        relationship_types: vec!["KNOWS".to_string()],
        property_keys: vec!["name".to_string()],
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
        index_id: 1,
        generation: 1,
        label: "Person".to_string(),
        property: "name".to_string(),
        state: grax_wire::WireIndexJobState::Online,
        error: None,
        progress: Some("100".to_string()),
    };

    let (url, handle) = start_scripted_loopback_server(vec![
        ScriptedResponse::Respond(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&schema).expect("encode schema"),
        ),
        ScriptedResponse::Respond(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&indexes).expect("encode indexes"),
        ),
        ScriptedResponse::Respond(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&index_job).expect("encode index job"),
        ),
    ]);

    let output = run_grax_with_stdin(
        &["connect", &url],
        b":schema\n:indexes\n:index-job 42\n:quit\n",
    );

    assert!(
        output.status.success(),
        "expected a clean exit (all three administration reads succeed), got status {:?}, stderr \
         {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);

    let expected = format!(
        "{}\n{}\n{}\n",
        grax_cli::render_schema(&schema),
        grax_cli::render_indexes(&indexes),
        grax_cli::render_index_job(&index_job),
    );
    assert_eq!(
        stdout, expected,
        "expected stdout to be exactly the three renderers' own real output, in order, and nothing \
         else"
    );

    handle
        .join()
        .expect("loopback server thread must not panic");
}

#[test]
fn valid_statement_renders_real_node_and_edge_table() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("node-edge");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // Column 0 ("a") is 22-`char`-wide, set by the 22-`char` node cell; its header pad is 21
    // spaces, plus the " | " separator's own leading space, for 22 total spaces before "|".
    let pad = " ".repeat(21);
    let expected_prefix = format!(
        "a{pad} | r\n(:Person {{name:\"Ada\"}}) | [:KNOWS {{since:2020}}]\n\nRows: 1 | Elapsed: "
    );
    assert!(
        stdout.starts_with(&expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    // No prompt is written, so one finite statement's full output ends with "{elapsed}\n" and
    // nothing more -- the loop discovers EOF and exits without writing anything further.
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn var_length_relationship_variable_binds_and_renders_a_relationship_list() {
    let (path_authority, path) = seeded_person_knows_chain_fixture("var-length-relationship-list");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a:Person {name: 'Ada'})-[p:KNOWS*1..2]->(b) RETURN p;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let expected_prefix = "p\n[[:KNOWS {since:2020}]]\n[[:KNOWS {since:2020}], [:KNOWS {since:2021}]]\n\nRows: 2 | Elapsed: ";
    assert!(
        stdout.starts_with(expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    drop(stdout);
    path_authority.checked_cleanup().unwrap();
}

#[test]
fn second_statement_observes_first_statement_autocommit() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("stream-reuse").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"CREATE (n:Person {name: 'Ada'}) RETURN n;\nMATCH (n:Person) WHERE n.name = 'Ada' RETURN n;\n",
    );

    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (n:Person {name: 'Ada'}) RETURN n")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // A single-column table's sole column is also its last column, so `append_line` never pads
    // it: no header/cell padding reasoning is needed here, unlike the two-column node+edge test.
    let one_table = "n\n(:Person {name:\"Ada\"})\n\nRows: 1 | Elapsed: ";
    let expected_prefix = one_table;
    assert!(
        stdout.starts_with(expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let after_first_elapsed = &stdout[expected_prefix.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let first_elapsed = &after_first_elapsed[..split_at];
    assert!(!first_elapsed.is_empty());
    assert!(!first_elapsed.contains('\n'));

    let after_first_table = &after_first_elapsed[split_at + 1..];
    let second_expected_prefix = one_table;
    assert!(
        after_first_table.starts_with(second_expected_prefix),
        "unexpected second statement output: {after_first_table:?}"
    );
    let after_second_elapsed = &after_first_table[second_expected_prefix.len()..];
    assert!(after_second_elapsed.ends_with('\n'));
    let second_elapsed = &after_second_elapsed[..after_second_elapsed.len() - 1];
    assert!(!second_elapsed.is_empty());
    assert!(!second_elapsed.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn spanless_execution_failure_is_reported_and_shell_continues() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("later-failure");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\nRETURN $missing;\nMATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
    );

    // Sub-slice 3d Story 2 (AC4): the recovered third statement's success cannot erase the second
    // statement's earlier execution failure -- the overall run still fails.
    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: unknown parameter $missing\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let pad = " ".repeat(21);
    let table = format!(
        "a{pad} | r\n(:Person {{name:\"Ada\"}}) | [:KNOWS {{since:2020}}]\n\nRows: 1 | Elapsed: "
    );
    assert!(stdout.starts_with(&table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let first_elapsed = &after_first_elapsed[..split_at];
    assert!(!first_elapsed.is_empty());
    assert!(!first_elapsed.contains('\n'));

    // The failed second line produces no stdout bytes (its message is on stderr only), so the
    // first table's trailing newline is immediately followed by the recovered third statement's
    // table.
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(&table),
        "unexpected stdout after the first table: {after_first_table:?}"
    );
    let after_second_elapsed = &after_first_table[table.len()..];
    assert!(after_second_elapsed.ends_with('\n'));
    let second_elapsed = &after_second_elapsed[..after_second_elapsed.len() - 1];
    assert!(!second_elapsed.is_empty());
    assert!(!second_elapsed.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn invalid_statement_reports_engine_message_and_recovers_to_eof() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("exec-failure").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b"RETURN @\n");

    // Sub-slice 3d Story 2 (AC4): a lexical fault makes the overall run fail.
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement failed: unexpected character '@' at 7..8\nRETURN @\n       ^\n"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn located_execution_failure_recovers_and_renders_next_valid_statement() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("located-recovery");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"RETURN @\nMATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
    );

    // Sub-slice 3d Story 2 (AC4): the recovered second statement's success cannot erase the first
    // statement's earlier lexical fault -- the overall run still fails.
    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: unexpected character '@' at 7..8\nRETURN @\n       ^\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let pad = " ".repeat(21);
    let table = format!(
        "a{pad} | r\n(:Person {{name:\"Ada\"}}) | [:KNOWS {{since:2020}}]\n\nRows: 1 | Elapsed: "
    );
    assert!(stdout.starts_with(&table), "unexpected stdout: {stdout:?}");
    let elapsed_and_tail = &stdout[table.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn invalid_utf8_statement_reports_read_error_and_fails() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("read-failure").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &[0xFF, b'\n']);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: failed to read statement: stream did not contain valid UTF-8\n"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn unknown_meta_command_reports_error_and_recovers_to_eof() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unknown-meta-command").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":bogus\n");

    // Sub-slice 3d Story 2 (AC6): an unrecognized meta-command makes the overall run fail.
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"error: unknown command \":bogus\"\n");

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d (AC3, no-prompt portion): `:quit` on a non-interactive stream produces no output
/// at all -- there was never a prompt to suppress a "second" instance of.
#[test]
fn quit_exits_cleanly_with_no_output() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("quit").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":quit\n");

    assert!(output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"");

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn help_lists_only_current_commands_and_continues_to_eof() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("help").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":help\n");

    assert!(output.status.success());
    assert_eq!(
        output.stdout,
        b":help - show this help\n:quit - exit the shell\n\
:connect <url> - switch to a remote backend\n\
:open <path> - switch to a local embedded database\n\
:format table|json|ndjson - select output format (default: table)\n\
:timing on|off - show or hide elapsed time (default: on)\n\
:source <file> - run statements from a file\n\
:schema - show interned labels, relationship types, and property keys\n\
:indexes - show current logical index mappings\n\
:index-job <job-id> - show one durable index job's state, progress, and error\n\
:create-index <label> <property> - synthesize and run CREATE INDEX ON :label(property)\n\
:drop-index <label> <property> - synthesize and run DROP INDEX ON :label(property)\n\
:explain <query> - synthesize and run EXPLAIN <query> (plan only, never executes)\n\
:profile <query> - synthesize and run PROFILE <query> (executes; renders the profiled plan)\n\
:unwind <row-list> <consumer-clause> - bind a bounded scalar row list as r and run UNWIND $rows AS r <consumer-clause>\n\
:begin - start an explicit write transaction\n\
:commit - commit the active transaction\n\
:rollback - discard the active transaction\n"
    );
    assert_eq!(output.stderr, b"");

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 7, Test 7.1 (AC6): a STRUCTURAL proof that `:help` lists each of
/// the complete 18-command inventory exactly once -- independent of any hardcoded literal duplicate
/// of `HELP_TEXT` (this crate's other exact-match `:help` tests, including the one immediately
/// above, compare against a hardcoded copy that already happens not to duplicate anything; that
/// alone cannot catch a regression that duplicated a real line AND its hardcoded test copy
/// identically). This test instead parses the REAL binary's own `:help` output independently: each
/// line's leading whitespace-delimited token must start with `:`, there must be exactly 18 lines, and
/// the resulting 18 tokens must be exactly the known 18-command set with no duplicate and nothing
/// missing -- order-independent, since `:help`'s own presentation order does not match AC7's own
/// inventory-listing order.
#[test]
fn help_lists_the_complete_eighteen_command_inventory_exactly_once() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("help-inventory").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":help\n");
    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines.len(),
        18,
        "expected exactly 18 help lines, got {}: {stdout:?}",
        lines.len()
    );

    let mut tokens: Vec<&str> = lines
        .iter()
        .map(|line| {
            let token = line
                .split_whitespace()
                .next()
                .unwrap_or_else(|| panic!("a help line must have a leading token, got: {line:?}"));
            assert!(
                token.starts_with(':'),
                "expected every help line's leading token to start with ':', got {token:?} in \
                 line {line:?}"
            );
            token
        })
        .collect();
    tokens.sort_unstable();
    tokens.dedup();
    assert_eq!(
        tokens.len(),
        18,
        "expected 18 distinct command tokens with no duplicate, got {}: {tokens:?}",
        tokens.len()
    );

    let mut expected = vec![
        ":help",
        ":quit",
        ":open",
        ":connect",
        ":schema",
        ":indexes",
        ":index-job",
        ":create-index",
        ":drop-index",
        ":format",
        ":timing",
        ":explain",
        ":profile",
        ":unwind",
        ":begin",
        ":commit",
        ":rollback",
        ":source",
    ];
    expected.sort_unstable();
    assert_eq!(
        tokens, expected,
        "expected the help inventory to be exactly the documented 18-command set"
    );

    path_authority.checked_cleanup().unwrap();
}

/// The two-column node+edge table shared by several tests below: `MATCH (a:Person)-[r:KNOWS]->
/// (b:Person) RETURN a, r` against `seeded_person_knows_fixture`'s Ada-KNOWS->Bob data, exactly as
/// established by `valid_statement_renders_real_node_and_edge_table`.
fn ada_knows_bob_table() -> String {
    let pad = " ".repeat(21);
    format!(
        "a{pad} | r\n(:Person {{name:\"Ada\"}}) | [:KNOWS {{since:2020}}]\n\nRows: 1 | Elapsed: "
    )
}

#[test]
fn multiline_statement_executes_exactly_once() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("multiline-exactly-once");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a:Person)-[r:KNOWS]->(b:Person)\nRETURN a, r;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // No error appears while the statement is still incomplete after line 1 -- proving AC1's "no
    // error while incomplete, executes exactly once."
    let expected_prefix = ada_knows_bob_table();
    assert!(
        stdout.starts_with(&expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    // Isolating the elapsed text and requiring it to contain no further newline rules out a second
    // table (or any other content) sneaking in after the first -- proving "exactly once," not just
    // "at least once."
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn semicolon_and_escaped_quote_inside_a_multiline_string_do_not_terminate_early() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("multiline-string").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();

    let w = db.handle().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let mut props = grax::PropMap::new();
    props.insert(name, grax::Value::Str("a;\nb'c".to_string()));
    w.create_node(vec![person], props).unwrap();
    w.commit().unwrap();
    drop(db);

    // Line 1 leaves the string open after an embedded raw `;`; line 2 continues it past an escaped
    // quote (which must not close the string) before the real closing quote and the real terminator.
    // Matching a seeded node named exactly this string's unescaped value proves the *live shell's*
    // boundary detection respects string/escape content, not just the pure classifier (already
    // proven in story 1).
    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a:Person) WHERE a.name = 'a;\nb\\'c' RETURN a;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // The string's embedded raw newline renders as the two-character escape `\n` (not a real
    // newline), so the cell stays one line.
    let expected_prefix = "a\n(:Person {name:\"a;\\nb'c\"})\n\nRows: 1 | Elapsed: ";
    assert!(
        stdout.starts_with(expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d (AC3, no-prompt portion): the two statements dispatch back-to-back with no prompt
/// text anywhere -- renamed from its prompt-premised predecessor, whose name was about proving no
/// *extra* prompt appeared between the two dispatches.
#[test]
fn two_terminated_statements_on_one_physical_line_dispatch_serially() {
    let (path_authority, path) = seeded_person_knows_chain_fixture("two-per-line");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a:Person {name: 'Ada'}) RETURN a; MATCH (a:Person {name: 'Bob'}) RETURN a;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let ada_table = "a\n(:Person {name:\"Ada\"})\n\nRows: 1 | Elapsed: ";
    let bob_table_with_sep = "\na\n(:Person {name:\"Bob\"})\n\nRows: 1 | Elapsed: ";
    assert!(
        stdout.starts_with(ada_table),
        "unexpected stdout: {stdout:?}"
    );
    let after_first_elapsed = &stdout[ada_table.len()..];
    let split_at = after_first_elapsed
        .find(bob_table_with_sep)
        .expect("expected the second table to follow immediately, with no prompt in between");
    let first_elapsed = &after_first_elapsed[..split_at];
    assert!(!first_elapsed.is_empty());
    assert!(!first_elapsed.contains('\n'));

    let after_second_table = &after_first_elapsed[split_at + bob_table_with_sep.len()..];
    assert!(after_second_table.ends_with('\n'));
    let second_elapsed = &after_second_table[..after_second_table.len() - 1];
    assert!(!second_elapsed.is_empty());
    assert!(!second_elapsed.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn execution_failure_does_not_discard_a_queued_residual_statement() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("failure-then-residual");

    // "RETURN $missing" fails at runtime (not a lexical fault); its residual, left incomplete on
    // the same physical line, must still be retained and completed by the next line -- proving the
    // queue advances independent of execution outcome.
    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"RETURN $missing; MATCH (a:Person)-[r:KNOWS]->(b:Person)\n RETURN a, r;\n",
    );

    // Sub-slice 3d Story 2 (AC4): the retained residual's later success cannot erase the earlier
    // execution failure -- the overall run still fails.
    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: unknown parameter $missing\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let expected_prefix = ada_knows_bob_table();
    assert!(
        stdout.starts_with(&expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn colon_prefixed_line_during_active_accumulation_is_query_source_not_a_metacommand() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("colon-continuation");

    // Line 2 (":Person)-[r:KNOWS]->(b:Person) RETURN a, r;") begins with ':', but the accumulator
    // is Active after line 1 ("MATCH (a", pending), so it must be treated as query source, not
    // intercepted as an unknown meta-command.
    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a\n:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let expected_prefix = ada_knows_bob_table();
    assert!(
        stdout.starts_with(&expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn pre_dispatch_multiline_lexical_fault_uses_only_executable_source() {
    let (path_authority, path) = empty_database_fixture("predispatch-multiline-fault");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b"MATCH (a)\nRETURN @\n");

    // Sub-slice 3d Story 2 (AC4): a pre-dispatch lexical fault makes the overall run fail.
    assert!(!output.status.success());
    // No prompt is written and no dispatch occurs -- the fault is diagnosed using only the
    // accumulated executable source, on its own physical line, never reaching `grax`.
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement failed: unexpected character '@' at 17..18\nRETURN @\n       ^\n"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn plain_eof_with_valid_unterminated_source_reports_incomplete_and_exits_nonzero() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("eof-unterminated-source").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    // "RETURN 1" is lexically valid and would already parse as a complete statement, but it has no
    // framing terminator, so real end-of-input here must be diagnosed as incomplete, not dispatched.
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b"RETURN 1\n");

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement incomplete at end of input: \"RETURN 1\"\n"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn plain_eof_with_unterminated_string_reports_incomplete_and_exits_nonzero() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("eof-unterminated-string").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b"RETURN 'abc\n");

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement incomplete at end of input: \"RETURN 'abc\"\n"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn plain_eof_with_incomplete_residual_after_a_dispatched_statement_reports_incomplete() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("eof-incomplete-residual").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    // "RETURN 1" dispatches and succeeds; its residual (" RETURN 2") is left incomplete on the
    // same physical line and must still be reported at end of input, not silently discarded and not
    // merged into the already-dispatched statement's diagnostic.
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b"RETURN 1; RETURN 2\n");

    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement incomplete at end of input: \" RETURN 2\"\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let expected_prefix = "expr\n1\n\nRows: 1 | Elapsed: ";
    assert!(
        stdout.starts_with(expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn plain_eof_with_syntactically_unfinished_source_reports_incomplete_and_exits_nonzero() {
    let path_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("eof-unfinished").unwrap());
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    // "MATCH (a" is neither a definitive lexical fault nor already syntactically complete; it is
    // the third AC9 sub-case ("syntactically... unfinished", distinct from the already-covered
    // "otherwise syntactically complete" case).
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b"MATCH (a\n");

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement incomplete at end of input: \"MATCH (a\"\n"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn piped_run_with_a_sentinel_history_file_set_behaves_identically_and_never_touches_it() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("piped-history-sentinel-db").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let history_sentinel = tmp("piped-history-sentinel-file");

    let output = run_grax_with_stdin_and_env(
        &["open", path.to_str().unwrap()],
        b":quit\n",
        "GRAX_HISTORY_FILE",
        history_sentinel.as_os_str(),
    );

    // Byte-for-byte identical to `quit_exits_cleanly_with_no_output`'s assertions: a piped run
    // selects the plain reader, which performs no history I/O, so configuring a history path must
    // not change the observable output.
    assert!(output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"");

    assert!(
        !history_sentinel.exists(),
        "a piped run must never touch GRAX_HISTORY_FILE"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn whitespace_only_line_between_a_metacommand_and_a_statement_does_not_shift_its_diagnostic_span() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("whitespace-then-metacommand-then-fault").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    // A whitespace-only line, then a real meta-command (proving Fresh state still permits it), then
    // a definitive fault whose span must be reported relative to its own line only.
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b"   \n:help\nRETURN @\n");

    // Sub-slice 3d Story 2 (AC4): the trailing lexical fault makes the overall run fail.
    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: unexpected character '@' at 7..8\nRETURN @\n       ^\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 2 (AC6): an invalid `:format` argument is a meta-command/format error, which
/// must make the overall piped run fail even though the shell recovers and continues (caught
/// missing from this story's own test audit during Round-1 review).
#[test]
fn invalid_format_argument_makes_the_piped_run_fail() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("invalid-format-argument").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":format bogus\n");

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: unknown format \"bogus\" (expected table, json, or ndjson)\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 5 (AC5): mirrors `invalid_format_argument_makes_the_piped_
/// run_fail` exactly, for `:timing` -- missing and invalid arguments each report the exact,
/// actionable diagnostic and fail the run, with no backend operation performed for either.
#[test]
fn invalid_timing_argument_makes_the_piped_run_fail() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("invalid-timing-argument").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":timing bogus\n");
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: unknown timing selection \"bogus\" (expected on or off)\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 5 (AC5): a trailing extra token after a valid `on`/`off`
/// word (`:timing on extra`) is rejected as invalid, not silently accepted by a parser that reads
/// only the first token and ignores the rest -- `arg` after trimming is the whole `"on extra"`
/// string, which matches neither `"on"` nor `"off"`.
#[test]
fn extra_timing_argument_makes_the_piped_run_fail() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("extra-timing-argument").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":timing on extra\n");
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: unknown timing selection \"on extra\" (expected on or off)\n"
    );

    path_authority.checked_cleanup().unwrap();
}

#[test]
fn missing_timing_argument_makes_the_piped_run_fail() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("missing-timing-argument").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":timing\n");
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: :timing requires an argument: on or off\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 5 (AC5): an invalid `:timing` argument retains the prior
/// selection (observed via a later read's own footer) and, inside an active transaction, leaves it
/// usable afterward -- a later statement and the eventual `:commit` both still succeed.
#[test]
fn invalid_timing_argument_retains_the_prior_selection_and_leaves_an_active_transaction_usable() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("invalid-timing-retains-selection").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let input = b":timing off\n\
                  :timing bogus\n\
                  :begin\n\
                  :timing also-bogus\n\
                  RETURN 1;\n\
                  :commit\n\
                  :quit\n";
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input);

    assert!(
        !output.status.success(),
        "the two recoverable invalid-argument failures must survive to the final exit status"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stderr,
        "error: unknown timing selection \"bogus\" (expected on or off)\n\
         error: unknown timing selection \"also-bogus\" (expected on or off)\n"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Rows: 1") && !stdout.contains("Elapsed"),
        "expected :timing off (selected before either invalid attempt) to persist through both, \
         got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 2 (Round-2 review regression coverage): the same script as
/// `terminal_source_failure_does_not_affect_the_terminal_exit_status` in `terminal_shell.rs`
/// (`RETURN $missing;` then `:quit`, both inside the sourced file, so `:quit` dispatches from
/// *within* `source_file`'s own loop) run under the PIPED reader instead -- proving the two readers
/// make opposite decisions about the identical `CleanQuit(SUCCESS, RecoverableFailure::Occurred)`
/// that `source_file` propagates: the terminal reader discards the `Occurred` and exits `SUCCESS`
/// (proven in `terminal_shell.rs`); the piped reader folds it and must exit `FAILURE` here.
#[test]
fn piped_source_fail_then_quit_still_fails() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("piped-source-fail-then-quit").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let script_path = tmp("piped-source-fail-then-quit-script");
    std::fs::write(&script_path, "RETURN $missing;\n:quit\n").unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unknown parameter $missing"),
        "expected the sourced statement's failure to be reported, got: {stderr:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3b (AC1): a new shell that never sends `:format` still renders a query as a table --
/// the session's default presentation.
#[test]
fn default_format_is_table() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("default-table");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let expected_prefix = ada_knows_bob_table();
    assert!(
        stdout.starts_with(&expected_prefix),
        "expected the default (no `:format` sent) session to render a table, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3b (AC2, with incidental AC4 coverage): selecting `:format json`, then `:format
/// ndjson`, then `:format table` in turn changes the rendering of the identical repeated query --
/// the same logical `ResultCell` values observed through three different presentations, ending back
/// at the original table rendering.
#[test]
fn format_selection_changes_output_per_format() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("format-sequence");

    let query = "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n";
    let mut input = Vec::new();
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":format table\n");
    input.extend_from_slice(query.as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // Every asserted line/marker below is a genuine substring of `stdout`, so pointer arithmetic
    // against `stdout`'s own backing buffer gives each one's real byte offset -- robust against any
    // marker text appearing to also matching earlier/later by coincidence.
    let offset_of = |s: &str| -> usize { s.as_ptr() as usize - stdout.as_ptr() as usize };
    // Every record here begins with `{`, so slicing from the first `{` recovers the real payload
    // regardless of any leading text `.lines()` might otherwise include on that line.
    fn json_object(line: &str) -> &str {
        let start = line.find('{').unwrap_or(0);
        &line[start..]
    }

    // --- Phase 1 (default, before any `:format`): table ---
    let table_marker = ada_knows_bob_table();
    let table_pos_1 = stdout
        .find(&table_marker)
        .expect("expected an initial table render before any :format command");

    // --- Phase 2 (`:format json`): a single-line JSON document ---
    let json_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"rows\""))
        .unwrap_or_else(|| panic!("expected a JSON rows response line, got: {stdout:?}"));
    let json_pos = offset_of(json_line);
    assert!(
        json_pos > table_pos_1,
        "the JSON output must follow the initial table output"
    );
    let decoded_json: WireResponse = from_json(json_object(json_line))
        .expect("the :format json output must decode as a WireResponse");
    match decoded_json.body {
        WireResponseBody::Rows { columns, rows, .. } => {
            assert_eq!(columns, vec!["a".to_string(), "r".to_string()]);
            assert_eq!(rows.len(), 1, "expected exactly one matched row");
        }
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    }

    // --- Phase 3 (`:format ndjson`): header/row/stats records ---
    let header_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"header\""))
        .unwrap_or_else(|| panic!("expected an NDJSON header line, got: {stdout:?}"));
    let header_pos = offset_of(header_line);
    assert!(
        header_pos > json_pos,
        "the NDJSON output must follow the JSON output"
    );
    let row_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"row\""))
        .unwrap_or_else(|| panic!("expected an NDJSON row line, got: {stdout:?}"));
    let stats_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"terminal\""))
        .unwrap_or_else(|| panic!("expected an NDJSON terminal line, got: {stdout:?}"));
    let decoded_header: WireNdjsonRecord =
        from_json(json_object(header_line)).expect("the NDJSON header line must decode");
    match decoded_header {
        WireNdjsonRecord::Header(header) => {
            assert_eq!(header.columns, vec!["a".to_string(), "r".to_string()]);
        }
        other => panic!("expected WireNdjsonRecord::Header, got {other:?}"),
    }
    let decoded_row: WireNdjsonRecord =
        from_json(json_object(row_line)).expect("the NDJSON row line must decode");
    match decoded_row {
        WireNdjsonRecord::Row(row) => {
            assert_eq!(row.values.len(), 2, "expected one cell per column (a, r)");
        }
        other => panic!("expected WireNdjsonRecord::Row, got {other:?}"),
    }

    // --- Phase 4 (`:format table`): table presentation restored ---
    let stats_pos = offset_of(stats_line);
    let table_pos_2 = stdout
        .rfind(&table_marker)
        .expect("expected a final table render after re-selecting table");
    assert!(
        table_pos_2 > stats_pos,
        "the restored table output must follow the NDJSON output"
    );
    assert!(
        table_pos_2 > table_pos_1,
        "the restored table render must be a distinct, later occurrence"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 2 (AC4): mirrors `format_selection_changes_output_per_format`
/// exactly, but for timing -- default-on, then `:timing off`, then `:timing on` again, driven through
/// the real piped-stdin adapter (`run_grax_with_stdin`'s real `Stdio::piped` with an explicit EOF
/// close, not `-c`).
#[test]
fn timing_selection_changes_output_per_phase() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("timing-sequence").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let query = "RETURN 1;\n";
    let mut input = Vec::new();
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":timing off\n");
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":timing on\n");
    input.extend_from_slice(query.as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let footers: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Rows: ")).collect();
    assert_eq!(
        footers.len(),
        3,
        "expected exactly three rendered row footers (default-on, off, re-enabled-on), got: \
         {stdout:?}"
    );
    assert!(
        footers[0].contains("Elapsed"),
        "phase 1 (default, before any :timing command) must show Elapsed, got: {footers:?}"
    );
    assert!(
        !footers[1].contains("Elapsed"),
        "phase 2 (:timing off) must suppress Elapsed, got: {footers:?}"
    );
    assert!(
        footers[2].contains("Elapsed"),
        "phase 3 (:timing on) must restore Elapsed, got: {footers:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4a (Story 1): `:schema` -------------------------------------------------

/// AC1: `:schema` against a freshly created, empty database renders all three dictionaries with a
/// deterministic zero count and no name lines.
#[test]
fn schema_command_on_empty_database_prints_deterministic_empty_sections() {
    let (path_authority, path) = empty_database_fixture("schema-empty");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":schema\n");

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");
    assert_eq!(
        output.stdout,
        b"Labels (0):\nRelationship types (0):\nProperty keys (0):\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC1: `:schema` against a populated database lists every interned label, relationship type, and
/// property key in the storage-defined (insertion) order -- never re-sorted. A further statement
/// dispatched afterward still executes normally -- ordinary post-success continuation, not a proof
/// of AC3 (snapshot isolation under a concurrent commit; see
/// `admin_read_shares_one_snapshot_immune_to_a_commit_that_lands_mid_projection` in
/// `crates/grax/src/db.rs`) or AC5's failure-recovery guarantee (see
/// `schema_command_reports_and_recovers_from_a_real_read_admission_failure` in
/// `crates/grax-cli/src/main.rs`).
#[test]
fn schema_command_lists_interned_dictionaries_in_insertion_order() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("schema-populated");

    let mut input = Vec::new();
    input.extend_from_slice(b":schema\n");
    input.extend_from_slice(b"MATCH (a:Person) RETURN a.name;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with(
            "Labels (1):\n  \"Person\"\nRelationship types (1):\n  \"KNOWS\"\n\
Property keys (2):\n  \"name\"\n  \"since\"\n"
        ),
        "expected the schema listing before the query's own output, got: {stdout:?}"
    );
    assert!(
        stdout.contains("Ada") || stdout.contains("Bob"),
        "expected the subsequent statement to still execute after :schema, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: `:schema`'s output shape never depends on the active `:format` selection -- it is always
/// the same plain-text rendering, exactly like `:help`.
#[test]
fn schema_command_ignores_active_format_selection() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("schema-ignores-format");

    let mut input = Vec::new();
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(b":schema\n");
    input.extend_from_slice(b"MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("Labels (1):\n  \"Person\"\n"),
        "expected :schema's plain-text rendering even after :format json, got: {stdout:?}"
    );
    assert!(
        stdout.contains("\"kind\":\"rows\""),
        "expected the subsequent query to still render as JSON, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: `:schema extra` is not a recognized zero-argument invocation -- no argument contract is
/// invented for it, it is rejected exactly like any other unknown command, and no read is
/// performed (falling into the existing `report_unknown_meta_command` path, not `:schema`'s own
/// success rendering). The shell remains usable for a further statement afterward.
#[test]
fn schema_extra_argument_is_rejected_as_unknown_command() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("schema-extra-arg");

    let mut input = Vec::new();
    input.extend_from_slice(b":schema extra\n");
    input.extend_from_slice(b"MATCH (a:Person) RETURN a.name;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    assert!(
        !output.stdout.windows(6).any(|w| w == b"Labels"),
        "an unrecognized :schema invocation must never perform a read or render a listing"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unknown command"),
        "expected the existing unknown-command diagnostic, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("Ada") || stdout.contains("Bob"),
        "expected the subsequent statement to still execute after the rejection, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4a (Story 2): `:indexes` -------------------------------------------------

/// AC2: `:indexes` against a freshly created, empty database renders a deterministic zero count
/// and no mapping lines.
#[test]
fn indexes_command_on_empty_database_prints_deterministic_empty_sections() {
    let (path_authority, path) = empty_database_fixture("indexes-empty");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":indexes\n");

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");
    assert_eq!(output.stdout, b"Indexes (0):\n");

    path_authority.checked_cleanup().unwrap();
}

/// AC2/AC5: `:indexes` against a database with one real index lists it with resolved
/// label/property names, and the shell remains usable for a further statement afterward. The
/// exact catalog `state` token is not asserted as a single fixed value here -- the compiled
/// binary's own background scheduler starts as soon as it opens the database, with no test hook to
/// stop it first (unlike the in-process `main.rs` unit tests), so whether the scheduler has already
/// ticked by the time `:indexes` runs is nondeterministic; the facade-level tests
/// (`crates/grax/src/db.rs`, `crates/grax/tests/embedded_gate.rs`) already pin an exact state
/// deterministically by stopping the scheduler before it can ever tick. The permissible set here is
/// still narrowed to `BUILDING`/`ONLINE` (not all 4 states): this index is created on an empty
/// database (an empty backfill cannot fail its value-encoding step, so `FAILED` is not reachable)
/// and is never dropped (so `DROPPING` is not reachable either) -- only the *timing* of
/// `Building` -> `Online` is nondeterministic, not which states are possible at all.
#[test]
fn indexes_command_lists_a_created_index_with_resolved_names() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("indexes-populated").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    db.handle().create_index_named("Person", "age").unwrap();
    drop(db);

    let mut input = Vec::new();
    input.extend_from_slice(b":indexes\n");
    input.extend_from_slice(b"RETURN 1;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("Indexes (1):\n  label=\"Person\" property=\"age\" index_id="),
        "expected the resolved label/property before the numeric fields, got: {stdout:?}"
    );
    assert!(
        stdout.contains("state=BUILDING") || stdout.contains("state=ONLINE"),
        "a freshly created index on an empty database, never dropped, can only legitimately be \
         BUILDING or ONLINE -- FAILED requires a backfill encoding failure (impossible against an \
         empty database) and DROPPING requires an explicit DROP INDEX this test never issues; got: \
         {stdout:?}"
    );
    assert!(
        stdout.contains("expr\n1\n\nRows: 1 | Elapsed: "),
        "expected the subsequent RETURN 1; statement's own rendered table, not merely some '1' \
         character (which Indexes (1): would already satisfy), got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: `:indexes`'s output shape never depends on the active `:format` selection.
#[test]
fn indexes_command_ignores_active_format_selection() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("indexes-ignores-format").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    db.handle().create_index_named("Person", "age").unwrap();
    drop(db);

    let mut input = Vec::new();
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(b":indexes\n");
    input.extend_from_slice(b"RETURN 1;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("Indexes (1):\n  label=\"Person\" property=\"age\""),
        "expected :indexes's plain-text rendering even after :format json, got: {stdout:?}"
    );
    assert!(
        stdout.contains("\"kind\":\"rows\""),
        "expected the subsequent query to still render as JSON, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: `:indexes extra` is rejected exactly like any other unknown command, with no read
/// performed. The shell remains usable for a further statement afterward.
#[test]
fn indexes_extra_argument_is_rejected_as_unknown_command() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("indexes-extra-arg");

    let mut input = Vec::new();
    input.extend_from_slice(b":indexes extra\n");
    input.extend_from_slice(b"MATCH (a:Person) RETURN a.name;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    assert!(
        !output.stdout.windows(7).any(|w| w == b"Indexes"),
        "an unrecognized :indexes invocation must never perform a read or render a listing"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unknown command"),
        "expected the existing unknown-command diagnostic, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("Ada") || stdout.contains("Bob"),
        "expected the subsequent statement to still execute after the rejection, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4b: `:index-job <job-id>` -----------------------------------------------

/// AC4: a never-registered job id is an ordinary not-found outcome, distinct from a usage
/// failure -- the CLI reports a dedicated "no such job" diagnostic, not the generic
/// unknown-command message, and performs no rendering. The shell remains usable afterward.
#[test]
fn index_job_command_reports_not_found_for_a_never_existing_id() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("index-job-not-found");

    let mut input = Vec::new();
    input.extend_from_slice(b":index-job 999999\n");
    input.extend_from_slice(b"MATCH (a:Person) RETURN a.name;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    assert!(
        !output.stdout.windows(3).any(|w| w == b"Job"),
        "a never-existing job id must never render a Job listing, got: {:?}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("no such job"),
        "expected the dedicated not-found diagnostic, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("Ada") || stdout.contains("Bob"),
        "expected the subsequent statement to still execute after the not-found result, got: \
         {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: a genuinely PRUNED job id -- one that existed, was driven to a terminal state, and was
/// then physically removed via retention pruning -- receives the SAME not-found outcome as a
/// never-existing id. Round-1 holistic review finding: the story's other not-found coverage only
/// ever used a never-registered id; this proves the distinct "pruned" case AC4 calls out
/// separately actually produces the same graceful outcome through real pruning machinery
/// (`WriteLimits::max_index_job_history` + `Database::prune_index_job_history`), not merely an
/// assumption that it must, because the code path happens to look identical.
#[test]
fn index_job_command_reports_not_found_for_a_genuinely_pruned_id() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("index-job-pruned").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let limits = grax_storage::WriteLimits {
        max_index_job_history: 1,
        ..grax_storage::WriteLimits::default()
    };
    let database = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = database.handle();

    // First cycle: create+drop with no nodes cancels the create job (terminal) in the same commit
    // as the drop, and the cleanup job completes in one segment -- two cheap terminal jobs, the
    // oldest of which (`create1`) this test will prove was pruned.
    let w = db.begin_write().unwrap();
    let label1 = w.intern_label("First").unwrap();
    let prop1 = w.intern_propkey("p").unwrap();
    w.commit().unwrap();
    let create1 = db.create_index(label1, prop1).unwrap();
    let drop1 = db.drop_index(label1, prop1).unwrap();
    let outcome = db.run_index_job_segment(drop1, 100).unwrap();
    assert_eq!(outcome, grax_storage::SegmentOutcome::Completed);
    let pruned_id = create1.get();

    // Second cycle: pushes the terminal-job count past `max_index_job_history: 1`, so pruning has
    // something newer to keep instead of the first cycle's jobs.
    let w = db.begin_write().unwrap();
    let label2 = w.intern_label("Second").unwrap();
    let prop2 = w.intern_propkey("p").unwrap();
    w.commit().unwrap();
    let _create2 = db.create_index(label2, prop2).unwrap();
    let drop2 = db.drop_index(label2, prop2).unwrap();
    let outcome = db.run_index_job_segment(drop2, 100).unwrap();
    assert_eq!(outcome, grax_storage::SegmentOutcome::Completed);

    let removed = db.prune_index_job_history().unwrap();
    assert!(
        removed >= 1,
        "expected pruning to remove at least the oldest terminal job"
    );
    drop(database);

    let mut input = Vec::new();
    input.extend_from_slice(format!(":index-job {pruned_id}\n").as_bytes());
    input.extend_from_slice(b"RETURN 1;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    assert!(
        !output.stdout.windows(3).any(|w| w == b"Job"),
        "a pruned job id must never render a Job listing, got: {:?}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("no such job"),
        "expected the same not-found diagnostic a never-existing id also produces, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("expr\n1\n\nRows: 1 | Elapsed: "),
        "expected the subsequent statement to still execute after the not-found result, got: \
         {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: a missing job-id argument is a usage failure, distinct from not-found -- no read is
/// attempted (the dedicated "requires a job id" diagnostic proves the argument-validation branch
/// fired, never `Database::index_job`). The shell remains usable afterward.
#[test]
fn index_job_missing_argument_is_rejected_without_a_read() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("index-job-missing-arg");

    let mut input = Vec::new();
    input.extend_from_slice(b":index-job\n");
    input.extend_from_slice(b"MATCH (a:Person) RETURN a.name;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("requires a job id"),
        "expected the dedicated missing-argument diagnostic, got: {stderr:?}"
    );
    assert!(
        !stderr.contains("no such job"),
        "a missing argument must never be reported as a not-found lookup, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("Ada") || stdout.contains("Bob"),
        "expected the subsequent statement to still execute after the rejection, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: an extra job-id argument is a usage failure, distinct from both not-found and a
/// malformed single argument. The shell remains usable afterward.
#[test]
fn index_job_extra_argument_is_rejected_without_a_read() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("index-job-extra-arg");

    let mut input = Vec::new();
    input.extend_from_slice(b":index-job 1 2\n");
    input.extend_from_slice(b"MATCH (a:Person) RETURN a.name;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("takes exactly one argument"),
        "expected the dedicated extra-argument diagnostic, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("Ada") || stdout.contains("Bob"),
        "expected the subsequent statement to still execute after the rejection, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC4: both a non-numeric token and a `u32`-overflowing decimal string are "malformed/
/// out-of-range" arguments, rejected via the same `.parse::<u32>()` code path and diagnostic. The
/// shell remains usable afterward.
#[test]
fn index_job_malformed_argument_is_rejected_without_a_read() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("index-job-malformed-arg");

    let mut input = Vec::new();
    input.extend_from_slice(b":index-job not-a-number\n");
    input.extend_from_slice(b":index-job 99999999999999999999\n");
    input.extend_from_slice(b"MATCH (a:Person) RETURN a.name;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert_eq!(
        stderr.matches("job id must be a valid u32").count(),
        2,
        "expected both the non-numeric and the overflowing argument to hit the same \
         malformed/out-of-range diagnostic, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("Ada") || stdout.contains("Bob"),
        "expected the subsequent statement to still execute after both rejections, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3b (AC3): JSON and NDJSON output observed through the real `:format` command retain
/// sub-slice 3a's canonical, HTTP-shared `grax-wire` mapping -- real graph/database identity and
/// the full canonical tagged-value set, round-tripped through the actual command boundary rather
/// than a direct call to `render_json_from_storage`/`render_ndjson_from_storage`.
#[test]
fn command_boundary_json_and_ndjson_preserve_canonical_tagged_fidelity() {
    let (path_authority, path, expected_db, expected_node, expected_edge) =
        tagged_command_fixture("command-boundary-tagged");

    let query = "MATCH (n:Person)-[r:KNOWS]->(m:Person) RETURN n, r, \
n.large_pos AS large_pos, n.large_neg AS large_neg, n.nan AS nan, n.pos_inf AS pos_inf, \
n.neg_inf AS neg_inf, n.neg_zero AS neg_zero, n.raw_bytes AS raw_bytes, n.tags AS tags;\n";
    let mut input = Vec::new();
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(query.as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    fn json_object(line: &str) -> &str {
        let start = line.find('{').unwrap_or(0);
        &line[start..]
    }

    let expected_columns = vec![
        "n".to_string(),
        "r".to_string(),
        "large_pos".to_string(),
        "large_neg".to_string(),
        "nan".to_string(),
        "pos_inf".to_string(),
        "neg_inf".to_string(),
        "neg_zero".to_string(),
        "raw_bytes".to_string(),
        "tags".to_string(),
    ];

    let assert_row = |row: &[WireCell]| {
        match &row[0] {
            WireCell::Node(n) => {
                assert_eq!(n.db, expected_db, "node db mismatch");
                assert_eq!(n.id, expected_node, "node id mismatch");
                assert_eq!(n.labels, vec!["Person".to_string()]);
            }
            other => panic!("expected WireCell::Node, got {other:?}"),
        }
        match &row[1] {
            WireCell::Edge(e) => {
                assert_eq!(e.db, expected_db, "edge db mismatch");
                assert_eq!(e.id, expected_edge, "edge id mismatch");
                assert_eq!(e.src, expected_node);
                assert_eq!(e.dst, expected_node);
                assert_eq!(e.ty, "KNOWS");
            }
            other => panic!("expected WireCell::Edge, got {other:?}"),
        }
        assert_eq!(row[2], WireCell::Int(9_007_199_254_740_992_i64));
        assert_eq!(row[3], WireCell::Int(-9_007_199_254_740_992_i64));
        assert_eq!(row[4], WireCell::Float(f64::NAN));
        assert_eq!(row[5], WireCell::Float(f64::INFINITY));
        assert_eq!(row[6], WireCell::Float(f64::NEG_INFINITY));
        assert_eq!(row[7], WireCell::Float(-0.0_f64));
        assert_eq!(row[8], WireCell::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]));
        let mut expected_tags = std::collections::BTreeMap::new();
        expected_tags.insert("k".to_string(), WireCell::Int(1));
        assert_eq!(row[9], WireCell::Map(expected_tags));
    };

    // --- `:format json` ---
    let json_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"rows\""))
        .unwrap_or_else(|| panic!("expected a JSON rows response line, got: {stdout:?}"));
    let decoded_json: WireResponse = from_json(json_object(json_line))
        .expect("the :format json output must decode as a WireResponse");
    match decoded_json.body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => {
            assert_eq!(columns, expected_columns);
            assert_eq!(rows.len(), 1);
            assert_eq!(stats.rows_returned, 1);
            assert_row(&rows[0]);
        }
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    }

    // --- `:format ndjson` ---
    let header_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"header\""))
        .unwrap_or_else(|| panic!("expected an NDJSON header line, got: {stdout:?}"));
    let row_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"row\""))
        .unwrap_or_else(|| panic!("expected an NDJSON row line, got: {stdout:?}"));
    let stats_line = stdout
        .lines()
        .find(|line| line.contains("\"kind\":\"terminal\""))
        .unwrap_or_else(|| panic!("expected an NDJSON terminal line, got: {stdout:?}"));

    let decoded_header: WireNdjsonRecord =
        from_json(json_object(header_line)).expect("the NDJSON header line must decode");
    match decoded_header {
        WireNdjsonRecord::Header(header) => assert_eq!(header.columns, expected_columns),
        other => panic!("expected WireNdjsonRecord::Header, got {other:?}"),
    }
    let decoded_row: WireNdjsonRecord =
        from_json(json_object(row_line)).expect("the NDJSON row line must decode");
    match decoded_row {
        WireNdjsonRecord::Row(row) => assert_row(&row.values),
        other => panic!("expected WireNdjsonRecord::Row, got {other:?}"),
    }
    let decoded_terminal: WireNdjsonRecord =
        from_json(json_object(stats_line)).expect("the NDJSON terminal line must decode");
    match decoded_terminal {
        WireNdjsonRecord::Terminal(envelope) => match envelope.body {
            WireTerminalBody::Clean { stats } => assert_eq!(stats.rows_returned, 1),
            other => panic!("expected a Clean terminal body, got {other:?}"),
        },
        other => panic!("expected WireNdjsonRecord::Terminal, got {other:?}"),
    }

    drop(stdout);
    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3b (AC4): after round-tripping through JSON and NDJSON, re-selecting `table` restores
/// exactly the original human presentation. Unlike S1's incidental check (which matched both
/// occurrences against the same hardcoded literal), this test captures the first render's body
/// dynamically, from the actual process output, and asserts the later, post-round-trip render is
/// byte-identical to it -- normalizing only the inherently variable elapsed value.
#[test]
fn table_presentation_is_unchanged_after_round_tripping_through_machine_formats() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("table-restore-regression");

    let query = "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n";
    let mut input = Vec::new();
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(query.as_bytes());
    input.extend_from_slice(b":format table\n");
    input.extend_from_slice(query.as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    // Splits one table render into (body_and_footer_prefix, elapsed_value): everything up to and
    // including the literal "Rows: 1 | Elapsed: " footer marker, then everything after it up to
    // the next newline (the same shape `valid_statement_renders_real_node_and_edge_table` already
    // pins for a single render).
    fn split_table_render(rendered: &str) -> (&str, &str) {
        const MARKER: &str = "Rows: 1 | Elapsed: ";
        let marker_end = rendered
            .find(MARKER)
            .expect("expected a Rows/Elapsed footer")
            + MARKER.len();
        let (body_and_footer_prefix, rest) = rendered.split_at(marker_end);
        let elapsed_end = rest
            .find('\n')
            .expect("expected a newline terminating the elapsed value");
        (body_and_footer_prefix, &rest[..elapsed_end])
    }

    // First render: no prompt precedes it, so it starts at the very beginning of stdout.
    let (body_1, elapsed_1) = split_table_render(&stdout);

    // Second render: search for the SAME body text from the end of stdout. If restoration were
    // broken (wrong renderer, stale format, altered table shape), this would either find nothing
    // past the first occurrence or fail to find the marker inside the JSON/NDJSON payloads that
    // sit between the two table renders.
    let second_body_start = stdout
        .rfind(body_1)
        .expect("expected a second, later table render with an identical body");
    assert!(
        second_body_start > 0,
        "the second table render must be a distinct, later occurrence, not the first one again"
    );
    let (body_2, elapsed_2) = split_table_render(&stdout[second_body_start..]);

    assert_eq!(
        body_1, body_2,
        "the restored table's body and footer prefix must be byte-identical to the original"
    );
    assert!(!elapsed_1.is_empty() && !elapsed_1.contains('\n'));
    assert!(!elapsed_2.is_empty() && !elapsed_2.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3c (AC-a): a file containing multiple terminated statements executes each exactly
/// once and in source order. Each statement `RETURN`s its own newly created node, so the sequence
/// of rendered results in the combined output directly proves ordering: `:source` must produce
/// the three results in the exact order the file lists them, with no duplicate and no
/// merged/reordered occurrence.
#[test]
fn source_executes_statements_once_in_order() {
    let (path_authority, path) = empty_database_fixture("source-order");

    let script_path = tmp("source-order-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 1}) RETURN m;\n\
         CREATE (m:Marker {n: 2}) RETURN m;\n\
         CREATE (m:Marker {n: 3}) RETURN m;\n",
    )
    .unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    let mut expected_stderr = Vec::new();
    for n in [1, 2, 3] {
        expected_stderr.extend_from_slice(&source_announcement(&script_path));
        expected_stderr.extend_from_slice(&expected_unbound_create_warning(&format!(
            "CREATE (m:Marker {{n: {n}}}) RETURN m"
        )));
    }
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    for marker in ["n:1", "n:2", "n:3"] {
        assert_eq!(
            stdout.matches(marker).count(),
            1,
            "expected exactly one occurrence of {marker:?} in the combined output, got: {stdout:?}"
        );
    }
    let pos_1 = stdout.find("n:1").unwrap();
    let pos_2 = stdout.find("n:2").unwrap();
    let pos_3 = stdout.find("n:3").unwrap();
    assert!(
        pos_1 < pos_2 && pos_2 < pos_3,
        "expected the three results in source order, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-b): a sourced file's statement-boundary classifications match interactive
/// input exactly -- a multiline statement, two statements on one physical line, a string literal
/// containing a semicolon (which must not be treated as a terminator), and a statement whose
/// residual carries across a physical-line boundary to complete on a later line. Each case
/// creates a `Marker` node with a distinct `n` value and returns it, so the sequence of rendered
/// results in the combined output proves every case dispatched exactly once, in order.
#[test]
fn source_framing_matches_interactive_classifications() {
    let (path_authority, path) = empty_database_fixture("source-framing");

    let script_path = tmp("source-framing-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker\n\
         \x20 {n: 201}) RETURN m;\n\
         CREATE (m:Marker {n: 202}) RETURN m; CREATE (m:Marker {n: 203}) RETURN m;\n\
         CREATE (m:Marker {n: 204, tag: 'has;semicolon'}) RETURN m;\n\
         CREATE (m:Marker {n: 205}) RETURN m; CREATE (m:Marker\n\
         \x20 {n: 206}) RETURN m;\n",
    )
    .unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    let mut expected_stderr = Vec::new();
    for statement in [
        "CREATE (m:Marker\n\x20 {n: 201}) RETURN m",
        "CREATE (m:Marker {n: 202}) RETURN m",
        " CREATE (m:Marker {n: 203}) RETURN m",
        "CREATE (m:Marker {n: 204, tag: 'has;semicolon'}) RETURN m",
        "CREATE (m:Marker {n: 205}) RETURN m",
        " CREATE (m:Marker\n\x20 {n: 206}) RETURN m",
    ] {
        expected_stderr.extend_from_slice(&source_announcement(&script_path));
        expected_stderr.extend_from_slice(&expected_unbound_create_warning(statement));
    }
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    let markers = ["n:201", "n:202", "n:203", "n:204", "n:205", "n:206"];
    for marker in markers {
        assert_eq!(
            stdout.matches(marker).count(),
            1,
            "expected exactly one occurrence of {marker:?} in the combined output, got: {stdout:?}"
        );
    }
    let positions: Vec<usize> = markers
        .iter()
        .map(|marker| stdout.find(marker).unwrap())
        .collect();
    assert!(
        positions.is_sorted(),
        "expected all six framing cases in source order, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-b): a lexical fault on one physical line is reported and framing continues
/// with the file's next physical line -- the file is not aborted by a bad statement.
#[test]
fn source_lexical_fault_is_reported_and_file_continues() {
    let (path_authority, path) = empty_database_fixture("source-fault");

    let script_path = tmp("source-fault-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 301}) RETURN m;\n\
         RETURN @;\n\
         CREATE (m:Marker {n: 302}) RETURN m;\n",
    )
    .unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC6): a sourced-file lexical fault makes the overall run fail, even
    // though the file itself continues past it.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unexpected character '@'"),
        "expected the lexical fault to be reported, got stderr: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    for marker in ["n:301", "n:302"] {
        assert_eq!(
            stdout.matches(marker).count(),
            1,
            "expected exactly one occurrence of {marker:?}, got: {stdout:?}"
        );
    }
    assert!(
        stdout.find("n:301").unwrap() < stdout.find("n:302").unwrap(),
        "expected the statement after the fault to still execute, in order, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-b): a genuinely incomplete trailing statement at end-of-file is classified
/// (via the same shared `finalize()` seam piped end-of-input already uses) and reported, but is
/// never dispatched -- a file boundary is not an implicit statement terminator.
#[test]
fn source_incomplete_final_statement_is_classified_and_not_dispatched() {
    let (path_authority, path) = empty_database_fixture("source-incomplete");

    let script_path = tmp("source-incomplete-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 401}) RETURN m;\n\
         CREATE (m:Marker {n: 402}) RETURN m",
    )
    .unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC5): a sourced file's own incomplete-at-EOF trailing statement makes
    // the overall run fail.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("incomplete"),
        "expected the trailing statement to be reported as incomplete, got stderr: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert_eq!(
        stdout.matches("n:401").count(),
        1,
        "expected the first, complete statement to execute exactly once, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("n:402"),
        "the incomplete trailing statement must never be dispatched, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Phase 6 Slice 6, sub-slice 6c, Story 2 (AC4): mirrors `nested_source_shares_format_with_later_
/// results` exactly, but for timing instead of format -- a mid-file `:timing off` affects only later
/// sourced results, and the selection persists (shared, not copied/reset) after `:source` returns to
/// the top-level session.
#[test]
fn nested_source_shares_timing_with_later_results() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("source-timing-share").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let script_path = tmp("source-timing-share-script");
    std::fs::write(
        &script_path,
        "RETURN 701;\n\
         :timing off\n\
         RETURN 702;\n",
    )
    .unwrap();

    let mut input = format!(":source {}\n", script_path.to_str().unwrap());
    input.push_str("RETURN 31415;\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let footers: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Rows: ")).collect();
    assert_eq!(
        footers.len(),
        3,
        "expected exactly three rendered row footers (the two sourced statements, then the \
         top-level statement after :source returns), got: {stdout:?}"
    );
    assert!(
        footers[0].contains("Elapsed"),
        "before the mid-file :timing off, the default-on footer must still show Elapsed, got: \
         {footers:?}"
    );
    assert!(
        !footers[1].contains("Elapsed"),
        "after the mid-file :timing off (still inside the sourced file), Elapsed must be \
         suppressed, got: {footers:?}"
    );
    assert!(
        !footers[2].contains("Elapsed"),
        "after :source returns, the timing selection must persist for the top-level statement -- a \
         copied-then-discarded selection would silently fall back to timing on here instead, got: \
         {footers:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-c): a mid-file `:format` change affects only later sourced results, and the
/// selection persists (shared, not copied/reset) after `:source` returns to the top-level session
/// -- a later top-level statement also observes the new format. This test drives that session
/// through the piped reader (sub-slice 3d), not the terminal reader.
#[test]
fn nested_source_shares_format_with_later_results() {
    let (path_authority, path) = empty_database_fixture("source-format-share");

    let script_path = tmp("source-format-share-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 701}) RETURN m;\n\
         :format json\n\
         CREATE (m:Marker {n: 702}) RETURN m;\n",
    )
    .unwrap();

    let mut input = format!(":source {}\n", script_path.to_str().unwrap());
    input.push_str("RETURN 31415;\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    let mut expected_stderr = source_announcement(&script_path);
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 701}) RETURN m",
    ));
    expected_stderr.extend_from_slice(&source_announcement(&script_path));
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 702}) RETURN m",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    // Before the mid-file `:format json`, table is still active.
    assert_eq!(
        stdout.matches("n:701").count(),
        1,
        "expected exactly one table-rendered result before the format change, got: {stdout:?}"
    );
    let table_pos = stdout.find("n:701").unwrap();

    // After `:format json` (still inside the same sourced file), the node's own property is
    // JSON-tagged (`"props":{"n":702}`), not table text.
    assert_eq!(
        stdout.matches("\"n\":702").count(),
        1,
        "expected exactly one JSON-rendered result after the format change, got: {stdout:?}"
    );
    let json_pos_702 = stdout.find("\"n\":702").unwrap();
    assert!(
        table_pos < json_pos_702,
        "expected the JSON result to follow the table result, got: {stdout:?}"
    );

    // After `:source` returns, the format selection persists: the later top-level statement's
    // scalar result is still JSON (`"rows":[[31415]]`), not a table -- a copied-then-discarded
    // format would silently fall back to table here instead.
    assert_eq!(
        stdout.matches("[[31415]]").count(),
        1,
        "expected exactly one JSON-rendered top-level result after :source returns, got: {stdout:?}"
    );
    let json_pos_top_level = stdout.find("[[31415]]").unwrap();
    assert!(
        json_pos_702 < json_pos_top_level,
        "expected the top-level result to follow the sourced JSON result, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c: a self-sourcing file (a genuine cycle) is bounded by `MAX_SOURCE_DEPTH` rather
/// than hanging or overflowing the stack. After the nesting limit is reported, the shell remains
/// usable (this test drives it via the piped reader, sub-slice 3d).
#[test]
fn source_nesting_limit_returns_to_caller() {
    let (path_authority, path) = empty_database_fixture("source-nesting-limit");

    let script_path = tmp("source-nesting-limit-script");
    let self_source_line = format!(":source {}\n", script_path.to_str().unwrap());
    std::fs::write(&script_path, &self_source_line).unwrap();

    let mut input = self_source_line;
    input.push_str("RETURN 271828;\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC6): a source-command failure (the nesting limit) makes the overall
    // run fail, even though the shell itself remains usable afterward.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("nesting"),
        "expected a nesting-limit diagnostic, got stderr: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("271828"),
        "expected the shell to remain usable after the nesting limit was hit, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c: a `:quit` inside a *nested* sourced file (an outer file sources an inner file,
/// and `:quit` is the inner file's own line) stops the inner file's own processing immediately,
/// propagates through the outer file (which never reaches its own trailing statement), and
/// propagates again through the enclosing `:source` command to end the whole session (driven via
/// the piped reader here, sub-slice 3d) -- a statement queued after `:source` at the top level
/// never executes either. This is the genuinely two-level case; nothing here is satisfied by a
/// single, non-nested `:source`.
#[test]
fn quit_in_nested_source_ends_the_session() {
    let (path_authority, path) = empty_database_fixture("source-nested-quit");

    let inner_path = tmp("source-nested-quit-inner");
    std::fs::write(
        &inner_path,
        "CREATE (m:Marker {n: 601}) RETURN m;\n\
         :quit\n\
         CREATE (m:Marker {n: 602}) RETURN m;\n",
    )
    .unwrap();

    let outer_path = tmp("source-nested-quit-outer");
    std::fs::write(
        &outer_path,
        format!(
            "CREATE (m:Marker {{n: 600}}) RETURN m;\n\
             :source {}\n\
             CREATE (m:Marker {{n: 603}}) RETURN m;\n",
            inner_path.to_str().unwrap()
        ),
    )
    .unwrap();

    let mut input = format!(":source {}\n", outer_path.to_str().unwrap());
    input.push_str("RETURN 999999;\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("n:600"),
        "expected the outer file's statement before the nested :source to execute, got: {stdout:?}"
    );
    assert!(
        stdout.contains("n:601"),
        "expected the inner file's statement before :quit to execute, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("n:602"),
        "the inner file's statement after :quit must never execute, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("n:603"),
        "the outer file's statement after the nested :source must never execute -- :quit must \
         propagate through the outer file too, not just end the inner file, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("999999"),
        "the top-level statement after :source must never execute -- :quit ends the whole \
         session, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&inner_path);
    let _ = std::fs::remove_file(&outer_path);
}

/// Sub-slice 3c (AC-d): every category of source-command failure remains attributable to
/// `:source` and, where a path exists, the specific file -- a missing argument, a missing or
/// unreadable file, a lexical fault, an incomplete trailing statement, a parse failure, an
/// execution failure, and the nesting-limit safety bound (now identifying the specific path, per
/// this story's own upgrade). Successful statements surrounding each failure inside the sourced
/// file still execute exactly once, in order, proving a failure never aborts the rest of the file.
#[test]
fn source_failure_attribution_matrix() {
    let (path_authority, path) = empty_database_fixture("source-failure-matrix");

    // --- Phase 1: missing argument ---
    let missing_arg_output = run_grax_with_stdin(&["open", path.to_str().unwrap()], b":source\n");
    // Sub-slice 3d Story 2 (AC6): a source-command argument error makes the overall run fail.
    assert!(!missing_arg_output.status.success());
    let missing_arg_stderr =
        String::from_utf8(missing_arg_output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        missing_arg_stderr.contains(":source"),
        "expected the missing-argument diagnostic to identify :source, got: {missing_arg_stderr:?}"
    );

    // --- Phase 2: missing/unreadable file ---
    const NONEXISTENT: &str = "/definitely/nonexistent/path-xyz123.grax";
    let unreadable_output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        format!(":source {NONEXISTENT}\n").as_bytes(),
    );
    // Sub-slice 3d Story 2 (AC6): a source-command file-read failure makes the overall run fail.
    assert!(!unreadable_output.status.success());
    let unreadable_stderr =
        String::from_utf8(unreadable_output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        unreadable_stderr.contains(":source") && unreadable_stderr.contains(NONEXISTENT),
        "expected the unreadable-file diagnostic to identify :source and the path, got: {unreadable_stderr:?}"
    );

    // --- Phase 3: framing, parse, execution, and incomplete-at-EOF failures within one file,
    // interleaved with successful statements that must still run exactly once, in order. ---
    let script_path = tmp("source-failure-matrix-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 811}) RETURN m;\n\
         RETURN @;\n\
         CREATE (m:Marker {n: 812}) RETURN m;\n\
         RETURN 1 +;\n\
         CREATE (m:Marker {n: 813}) RETURN m;\n\
         RETURN $missing;\n\
         CREATE (m:Marker {n: 814}) RETURN m",
    )
    .unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());
    // Sub-slice 3d Story 2 (AC4): the interleaved successful statements cannot erase any of the
    // four failures below -- the overall run still fails.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    // Each of the four statement-level failures below must be preceded by its own "in :source
    // {script_path:?}:" attribution line (Story 4's SourceContext mechanism) -- not merely
    // present somewhere in stderr. Attribution and diagnostic positions are checked pairwise, in
    // the file's own statement order, so a missing or misplaced attribution for any one category
    // fails the assertion rather than being masked by another category's attribution line.
    // Core-P6B Slice 2, sub-slice 2b, Story 5: the three interleaved successful `CREATE`s now
    // *also* get their own "in :source ...:" attribution line, immediately before their own
    // success-side warning -- filtered out here since this matrix is specifically about failure
    // attribution, not the warning (which has its own dedicated coverage elsewhere).
    let announce = format!("in :source {:?}:", script_path.to_str().unwrap());
    let announce_positions: Vec<usize> = stderr
        .match_indices(&announce)
        .map(|(i, _)| i)
        .filter(|&i| {
            stderr[i + announce.len()..]
                .trim_start()
                .starts_with("error:")
        })
        .collect();
    assert_eq!(
        announce_positions.len(),
        4,
        "expected exactly one attribution line per failure category, got: {stderr:?}"
    );

    let diagnostics = [
        "unexpected character '@'",
        "expected an expression",
        "unknown parameter $missing",
        "incomplete",
    ];
    let mut previous_end = 0;
    for (announce_pos, diagnostic) in announce_positions.iter().zip(diagnostics) {
        assert!(
            *announce_pos >= previous_end,
            "expected attribution lines in source order, got: {stderr:?}"
        );
        let diagnostic_pos = stderr[*announce_pos..]
            .find(diagnostic)
            .map(|offset| announce_pos + offset)
            .unwrap_or_else(|| panic!("expected {diagnostic:?} to be reported, got: {stderr:?}"));
        assert!(
            *announce_pos < diagnostic_pos,
            "expected the attribution line to immediately precede {diagnostic:?}, got: {stderr:?}"
        );
        previous_end = diagnostic_pos;
    }

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    for marker in ["n:811", "n:812", "n:813"] {
        assert_eq!(
            stdout.matches(marker).count(),
            1,
            "expected exactly one occurrence of {marker:?} despite surrounding failures, got: {stdout:?}"
        );
    }
    let positions = [
        stdout.find("n:811").unwrap(),
        stdout.find("n:812").unwrap(),
        stdout.find("n:813").unwrap(),
    ];
    assert!(
        positions.is_sorted(),
        "expected the successful statements in source order, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("n:814"),
        "the incomplete trailing statement must never be dispatched, got: {stdout:?}"
    );

    // --- Phase 4: the nesting-limit safety bound now identifies the specific rejected path. ---
    let cycle_script_path = tmp("source-failure-matrix-cycle-script");
    let self_source_line = format!(":source {}\n", cycle_script_path.to_str().unwrap());
    std::fs::write(&cycle_script_path, &self_source_line).unwrap();

    let cycle_output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        self_source_line.as_bytes(),
    );
    // Sub-slice 3d Story 2 (AC6): the nesting-limit source-command failure makes the overall run
    // fail.
    assert!(!cycle_output.status.success());
    let cycle_stderr =
        String::from_utf8(cycle_output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        cycle_stderr.contains("nesting limit exceeded")
            && cycle_stderr.contains(cycle_script_path.to_str().unwrap()),
        "expected the nesting-limit diagnostic to identify the specific rejected path, got: {cycle_stderr:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
    let _ = std::fs::remove_file(&cycle_script_path);
}

/// Sub-slice 3c (AC-d): a later successful statement cannot erase an earlier source-command
/// failure. One sourced file fails, then succeeds, then fails again -- all three outcomes must
/// remain visible: both failures present on stderr (neither overwritten nor merged into one),
/// and the success rendered exactly once on stdout. `run_grax_with_stdin` captures stdout and
/// stderr as two independently-buffered pipes, so this test deliberately proves presence/count on
/// each stream rather than claiming a specific cross-stream interleaving order, which two
/// separate pipes cannot establish.
#[test]
fn source_mixed_success_does_not_erase_earlier_failure() {
    let (path_authority, path) = empty_database_fixture("source-mixed-success");

    let script_path = tmp("source-mixed-success-script");
    std::fs::write(
        &script_path,
        "RETURN $missing;\n\
         CREATE (m:Marker {n: 821}) RETURN m;\n\
         RETURN $missing;\n",
    )
    .unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC4): the intervening success cannot erase either failure -- the
    // overall run still fails.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert_eq!(
        stderr.matches("unknown parameter $missing").count(),
        2,
        "expected both failures to remain visible, neither erased by the intervening success, \
         got stderr: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert_eq!(
        stdout.matches("n:821").count(),
        1,
        "expected the successful statement between the two failures to render exactly once, \
         got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-d): a statement-level failure inside a *nested* sourced file remains
/// attributable to the specific innermost file it occurred in -- not just to `:source` generally,
/// and not to the outer file that sourced it. The outer file's statements before and after the
/// nested `:source` still execute, proving the failure inside the inner file does not abort the
/// outer file either.
#[test]
fn source_nested_failure_is_attributed_to_the_specific_inner_file() {
    let (path_authority, path) = empty_database_fixture("source-nested-attribution");

    let inner_path = tmp("source-nested-attribution-inner");
    std::fs::write(
        &inner_path,
        "CREATE (m:Marker {n: 902}) RETURN m;\n\
         RETURN @;\n",
    )
    .unwrap();

    let outer_path = tmp("source-nested-attribution-outer");
    std::fs::write(
        &outer_path,
        format!(
            "CREATE (m:Marker {{n: 901}}) RETURN m;\n\
             :source {}\n\
             CREATE (m:Marker {{n: 903}}) RETURN m;\n",
            inner_path.to_str().unwrap()
        ),
    )
    .unwrap();

    let input = format!(":source {}\n", outer_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC4): the inner file's failure propagates through the outer file's
    // own aggregate, making the overall run fail.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    // Core-P6B Slice 2, sub-slice 2b, Story 5 (round-1 review finding): the inner file's own
    // successful `CREATE` (n: 902) now legitimately gets its own attribution line too,
    // immediately before its own warning -- so this must find the SPECIFIC inner-file
    // announcement immediately preceding the lexical fault itself, not merely the first
    // occurrence of the inner announcement string anywhere. The original version would still
    // pass even if the fault's own attribution vanished entirely, since the successful CREATE's
    // attribution alone would still satisfy a bare `contains`/`find` check.
    let announce = format!("in :source {:?}:", inner_path.to_str().unwrap());
    let announce_pos = stderr
        .match_indices(&announce)
        .map(|(i, _)| i)
        .find(|&i| {
            stderr[i + announce.len()..]
                .trim_start()
                .starts_with("error:")
        })
        .unwrap_or_else(|| {
            panic!(
                "expected an inner-file attribution line immediately followed by the lexical \
                 fault, got stderr: {stderr:?}"
            )
        });
    let fault_pos = stderr[announce_pos..]
        .find("unexpected character '@'")
        .map(|offset| announce_pos + offset)
        .expect("expected the lexical fault to be reported");
    assert!(
        announce_pos < fault_pos,
        "expected the attribution line to immediately precede the diagnostic, got: {stderr:?}"
    );
    // Core-P6B Slice 2, sub-slice 2b, Story 5: the outer file's own two successful `CREATE`s now
    // legitimately get their own "in :source {outer}:" attribution line, immediately before their
    // own success-side warning -- so the real, still-required property is that the outer
    // attribution is never immediately followed by a *failure* diagnostic (an error), not that
    // the outer attribution never appears at all.
    let outer_announce = format!("in :source {:?}:", outer_path.to_str().unwrap());
    for (i, _) in stderr.match_indices(&outer_announce) {
        let after = stderr[i + outer_announce.len()..].trim_start();
        assert!(
            !after.starts_with("error:"),
            "the outer file must not be attributed for a failure that occurred inside the inner \
             file, got stderr: {stderr:?}"
        );
    }

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    for marker in ["n:901", "n:902", "n:903"] {
        assert_eq!(
            stdout.matches(marker).count(),
            1,
            "expected exactly one occurrence of {marker:?} despite the nested failure, got: {stdout:?}"
        );
    }
    let positions = [
        stdout.find("n:901").unwrap(),
        stdout.find("n:902").unwrap(),
        stdout.find("n:903").unwrap(),
    ];
    assert!(
        positions.is_sorted(),
        "expected the outer and inner statements to execute in source order, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&inner_path);
    let _ = std::fs::remove_file(&outer_path);
}

/// Sub-slice 3c (AC-d): a value stored deeper than the wire ceiling, written directly through the
/// storage API (bypassing the query parser), fails attributably without aborting the sourced file.
/// Phase RESTORE S2 (owner ruling OR-1): the execution-time `max_result_nesting_depth` cap
/// (`spec/resultcell-semantics.md` §5) now refuses the value during hydration, before the
/// presentation layer sees it, so the asserted diagnostic is that resource-limit failure.
#[test]
fn source_presentation_failure_is_attributable_and_does_not_abort_the_file() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("source-presentation-failure").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    let w = db.handle().begin_write().unwrap();
    let label = w.intern_label("Deep").unwrap();
    let deep_key = w.intern_propkey("deep").unwrap();
    let mut deep_value = grax::Value::Int(1);
    for _ in 0..(grax_wire::MAX_NESTING_DEPTH + 8) {
        deep_value = grax::Value::List(vec![deep_value]);
    }
    let mut props = grax::PropMap::new();
    props.insert(deep_key, deep_value);
    w.create_node(vec![label], props).unwrap();
    w.commit().unwrap();
    drop(db);

    let script_path = tmp("source-presentation-failure-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 951}) RETURN m;\n\
         :format json\n\
         MATCH (n:Deep) RETURN n;\n\
         :format table\n\
         CREATE (m:Marker {n: 952}) RETURN m;\n",
    )
    .unwrap();

    let input = format!(":source {}\n", script_path.to_str().unwrap());
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC6): a failed statement makes the overall run fail, even though the
    // file itself continues past it.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    let announce = format!("in :source {:?}:", script_path.to_str().unwrap());
    assert!(
        stderr.contains(&announce),
        "expected the attribution line, got stderr: {stderr:?}"
    );
    let diagnostic = "error: statement failed: resource cap exceeded: max_result_nesting_depth";
    let diagnostic_pos = stderr.find(diagnostic).unwrap_or_else(|| {
        panic!("expected the nesting resource-limit failure to be reported, got stderr: {stderr:?}")
    });
    assert_eq!(
        stderr.matches(diagnostic).count(),
        1,
        "expected exactly one nesting resource-limit failure, got stderr: {stderr:?}"
    );
    assert!(
        stderr[..diagnostic_pos].ends_with(&format!("{announce}\n")),
        "expected the attribution line to identify the specific source file and immediately \
         precede the resource-limit diagnostic, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    for marker in ["n:951", "n:952"] {
        assert_eq!(
            stdout.matches(marker).count(),
            1,
            "expected the statements surrounding the failed statement to still execute, \
             got: {stdout:?}"
        );
    }
    assert!(
        stdout.find("n:951").unwrap() < stdout.find("n:952").unwrap(),
        "expected the surrounding statements in source order, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-e): a sourced file's genuinely incomplete trailing statement never merges
/// with later top-level input (piped, per sub-slice 3d, in this test). The sourced file's own
/// accumulator (Phase 6 Slice 5, Story 20: a session-owned frame, pushed when `:source` begins and
/// popped when it returns -- previously a plain local variable, dropped the same way when
/// `:source` returned) is discarded when `:source` returns, so the next top-level statement starts
/// fresh, not combined with any leftover text from the file.
#[test]
fn source_failure_does_not_merge_boundaries() {
    let (path_authority, path) = empty_database_fixture("source-no-merge");

    let script_path = tmp("source-no-merge-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 1001}) RETURN m;\n\
         CREATE (m:Marker {n: 1002}) RETURN m",
    )
    .unwrap();

    let mut input = format!(":source {}\n", script_path.to_str().unwrap());
    input.push_str("CREATE (m:Marker {n: 1003}) RETURN m;\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC5): the sourced file's own incomplete-at-EOF trailing statement
    // makes the overall run fail, even though the following top-level statement still executes.
    assert!(!output.status.success());
    assert!(
        !output.stderr.is_empty(),
        "expected the incomplete-at-EOF diagnostic"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert_eq!(
        stdout.matches("n:1001").count(),
        1,
        "expected the sourced file's complete statement to execute exactly once, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("n:1002"),
        "the sourced file's incomplete trailing statement must never be dispatched, got: {stdout:?}"
    );
    assert_eq!(
        stdout.matches("n:1003").count(),
        1,
        "expected the following top-level statement to execute exactly once, on its own -- \
         not merged with the sourced file's leftover text, got: {stdout:?}"
    );
    assert!(
        stdout.find("n:1001").unwrap() < stdout.find("n:1003").unwrap(),
        "expected the sourced result before the top-level one, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-e): after a *lexical fault* inside a sourced file -- a different failure
/// category than incomplete-at-EOF, broadening which failure types are proven not to wedge the
/// shell -- the shell (driven via the piped reader here, sub-slice 3d) remains fully usable: a
/// following statement executes normally and the session still ends in an orderly fashion via
/// `:quit`. Sub-slice 3d Story 2: the process's own exit status still reflects the earlier
/// source-command failure -- "remains usable" describes the shell's continued operation, not its
/// final exit code.
#[test]
fn shell_remains_usable_after_source_failure() {
    let (path_authority, path) = empty_database_fixture("source-remains-usable");

    let script_path = tmp("source-remains-usable-script");
    std::fs::write(&script_path, "RETURN @;\n").unwrap();

    let mut input = format!(":source {}\n", script_path.to_str().unwrap());
    input.push_str("RETURN 2024;\n:quit\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(
        !output.status.success(),
        "expected an orderly :quit exit whose status still reflects the earlier source-command \
         failure (sub-slice 3d, Story 2)"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert_eq!(
        stdout.matches("2024").count(),
        1,
        "expected the following top-level statement to execute normally, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3c (AC-e): `:source` implies no file-wide transaction. A sourced file's earlier
/// commit survives a later failure in the *same* file: querying it back afterward, at the top
/// level (via the piped reader here, sub-slice 3d), still finds the durably-committed node.
#[test]
fn earlier_source_commit_survives_later_failure() {
    let (path_authority, path) = empty_database_fixture("source-commit-survives");

    let script_path = tmp("source-commit-survives-script");
    std::fs::write(
        &script_path,
        "CREATE (m:Marker {n: 1001}) RETURN m;\n\
         RETURN $missing;\n",
    )
    .unwrap();

    let mut input = format!(":source {}\n", script_path.to_str().unwrap());
    input.push_str("MATCH (m:Marker {n: 1001}) RETURN m;\n");
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    // Sub-slice 3d Story 2 (AC4): the durable commit surviving does not erase the later failure
    // from the overall run's exit status.
    assert!(!output.status.success());

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unknown parameter $missing"),
        "expected the later statement's failure to be reported, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert_eq!(
        stdout.matches("n:1001").count(),
        2,
        "expected the node from the sourced CREATE and the later top-level MATCH to both \
         render it -- the commit must survive the later failure in the same file, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3d Story 3 (AC1): a successful `-c "<statement>"` renders exactly once and returns
/// success, with no prompt (`run_command` never reaches `run_plain_shell`/`run_terminal_shell` at
/// all, so there is no prompt-writing code path to even suppress).
#[test]
fn command_statement_executes_once_and_renders_a_result() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-success").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", "RETURN 1;"]);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");
    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let expected_prefix = "expr\n1\n\nRows: 1 | Elapsed: ";
    assert!(
        stdout.starts_with(expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(elapsed_and_tail.ends_with('\n'));
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(!elapsed_text.is_empty());
    assert!(!elapsed_text.contains('\n'));

    path_authority.checked_cleanup().unwrap();
}

/// Core-P6B Slice 2, sub-slice 2b, Story 5 (acceptance bullet 3): a real one-shot embedded CLI
/// invocation of the authority hazard statement -- executed and committed through the shipped
/// binary, not an in-process fixture -- exits successfully, preserves normal result output with
/// no warning text, shows the focused warning exactly once on the diagnostic stream, and the
/// mutation is durably visible after reopen.
#[test]
fn command_statement_unbound_create_diagnostic_renders_once_on_stderr_and_the_write_commits() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-unbound-create-diagnostic").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    let db = db_owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let mut key1 = grax::PropMap::new();
    key1.insert(key, grax::Value::Int(1));
    w.create_node(vec![person], key1).unwrap();
    let mut key2 = grax::PropMap::new();
    key2.insert(key, grax::Value::Int(2));
    w.create_node(vec![person], key2).unwrap();
    w.commit().unwrap();
    drop(db_owned);

    let statement = "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})";
    let output = run_grax_null_stdin(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        &format!("{statement};"),
    ]);

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // The statement carries no `RETURN`, so its own normal render is just the empty-table/footer
    // shape every other no-projection write in this file renders. Round-4 review finding: a
    // nonempty/single-line check on the elapsed tail still admitted `"1msEXTRA"`-shaped values
    // (including one ending in the diagnostic's own message), so the tail is now validated
    // against `looks_like_a_duration_debug_value` -- the exact `Duration::Debug` shape this
    // file's own adjacent tests already use to pin an elapsed value precisely -- leaving nothing
    // in the tail unconstrained. The identity string (round-4 review finding: dropped by the
    // round-3 fix) and the public message are both rejected explicitly, matching the requirement
    // that no warning identity or message text appears.
    let expected_prefix = "\n\n\nRows: 1 | Elapsed: ";
    assert!(
        stdout.starts_with(expected_prefix),
        "expected the ordinary write's own unchanged render, got: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(
        elapsed_and_tail.ends_with('\n'),
        "expected exactly one trailing newline, got: {stdout:?}"
    );
    let elapsed_text = &elapsed_and_tail[..elapsed_and_tail.len() - 1];
    assert!(
        looks_like_a_duration_debug_value(elapsed_text),
        "expected exactly one `Duration::Debug`-shaped elapsed value and nothing else, got: \
         {stdout:?}"
    );
    assert!(
        !stdout.contains(grax_core::DiagnosticIdentity::UnboundCreateNode.as_str())
            && !stdout.contains(grax_core::DiagnosticIdentity::UnboundCreateNode.public_message()),
        "normal stdout must carry no warning identity or message text, got: {stdout:?}"
    );

    let expected_stderr = expected_unbound_create_warning(statement);
    assert_eq!(
        output.stderr, expected_stderr,
        "expected exactly one complete located warning on stderr"
    );

    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();

    let reopened = reopened_owned.handle();
    let rows = reopened
        .session()
        .run(
            "MATCH (x:Person {key: 1})-[:KNOWS]->(y:Person {key: 2}) RETURN y",
            std::collections::HashMap::new(),
        )
        .unwrap();
    assert_eq!(
        rows.rows.len(),
        1,
        "expected the ambiguous statement's write to have durably committed"
    );
    drop(rows);
    drop(reopened_owned);

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 3 (AC1): `-c ":quit"` is a legitimate, successful one-shot -- the supplied
/// text need not be a query statement at all.
#[test]
fn command_statement_quit_is_a_successful_one_shot() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-quit").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", ":quit"]);

    assert!(output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"");

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 3 (AC2): a `-c` value that is a pre-dispatch lexical fault emits the same
/// located diagnostic the piped/terminal readers already use, and the process fails.
#[test]
fn command_statement_lexical_fault_is_reported_and_fails() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-lexical-fault").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", "RETURN @"]);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement failed: unexpected character '@' at 7..8\nRETURN @\n       ^\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 3 (AC2): a `-c` value that fails at execution (not a lexical fault) is
/// reported and the process fails.
#[test]
fn command_statement_execution_failure_is_reported_and_fails() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-execution-failure").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", "RETURN $missing;"]);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement failed: unknown parameter $missing\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 3 (AC2): a genuinely incomplete `-c` value -- no more input will ever arrive
/// to complete it, since `-c` never reads stdin -- is classified via the exact same `finalize()`
/// seam real end-of-stream uses, reported, and fails.
#[test]
fn command_statement_incomplete_value_is_reported_and_fails() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-incomplete").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", "RETURN 1"]);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(
        output.stderr,
        b"error: statement incomplete at end of input: \"RETURN 1\"\n"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 3 (AC2): `-c` never reads or falls through to stdin, even when stdin has
/// more valid, immediately-available statements -- a fallthrough bug would render the piped
/// statement's result too, or hang waiting for more of it.
#[test]
fn command_statement_never_reads_or_falls_through_to_stdin() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-no-fallthrough").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap(), "-c", "RETURN 1;"],
        b"RETURN 2;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");
    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // If the piped `RETURN 2;` were ever dispatched, its own render would start with "expr\n2\n" --
    // checking for the complete one-statement shape (starts with the `-c` statement's own render,
    // ends with exactly one elapsed value and nothing else) proves no second render occurred,
    // without the false positive a bare `contains('2')` would produce against the elapsed-time
    // value itself (e.g. "126.125µs" contains the digit '2').
    let expected_prefix = "expr\n1\n\nRows: 1 | Elapsed: ";
    assert!(
        stdout.starts_with(expected_prefix),
        "unexpected stdout: {stdout:?}"
    );
    let elapsed_and_tail = &stdout[expected_prefix.len()..];
    assert!(
        elapsed_and_tail.ends_with('\n')
            && !elapsed_and_tail[..elapsed_and_tail.len() - 1].contains('\n'),
        "the piped statement must never execute, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d Story 3 (AC6, command-route): a `-c ":source <file>"` whose file fails makes the
/// one-shot invocation fail -- reusing Story 2's exact `RecoverableFailure` aggregation through
/// `:source`, not a command-specific status rule.
#[test]
fn command_statement_sourced_failure_still_fails() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-sourced-failure").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let script_path = tmp("command-statement-sourced-failure-script");
    std::fs::write(&script_path, "RETURN $missing;\n").unwrap();

    let command = format!(":source {}", script_path.to_str().unwrap());
    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", &command]);

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unknown parameter $missing"),
        "expected the sourced statement's failure to be reported, got: {stderr:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3d holistic review: a `-c ":source <file>"` whose file both fails AND ends with the
/// file's own `:quit` -- so `:quit` dispatches from *within* `source_file`'s own loop, propagating a
/// `LineOutcome::Leave(LeaveReason::CleanQuit, SUCCESS, RecoverableFailure::Occurred)` (Phase 6 Slice
/// 5, sub-slice 5d, Story 3b: `LineOutcome::CleanQuit`, at the time this test was written) up to
/// `run_command`'s early `Leave` match arm -- still fails. This is the exact code path S2's own
/// regression (a `source_file`-propagated clean quit carrying an accumulated failure) was caught and
/// fixed for,
/// now proven through `run_command` (S3), the one caller that path's original test coverage did not
/// exercise (`run_command` didn't exist when that coverage was written). A regression that returned
/// `run_command`'s early-arm `code` raw, without folding `status`, would pass every other `-c` test
/// but fail this one.
#[test]
fn command_statement_sourced_failure_then_quit_still_fails() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-statement-sourced-failure-quit").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let script_path = tmp("command-statement-sourced-failure-quit-script");
    std::fs::write(&script_path, "RETURN $missing;\n:quit\n").unwrap();

    let command = format!(":source {}", script_path.to_str().unwrap());
    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", &command]);

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unknown parameter $missing"),
        "expected the sourced statement's failure to be reported, got: {stderr:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3d holistic review: the sub-slice's own governing contract calls `-c` "an explicit
/// single-statement invocation" -- a `-c` value containing more than one top-level `;`-terminated
/// statement returns before any dispatch, proven here by reopening the same database afterward
/// and confirming NEITHER statement's side effect (a `CREATE`) was ever committed, not just that the
/// process failed.
#[test]
fn command_argument_multiple_statements_are_rejected_without_executing() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-multiple-statements").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        "CREATE (m:Marker {n: 1}) RETURN m; CREATE (m:Marker {n: 2}) RETURN m;",
    ]);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"error: -c accepts exactly one statement\n");

    // Reopen the same database and confirm neither CREATE ever committed -- the rejection must
    // happen before any dispatch, not merely report failure after the fact. A zero-row `MATCH`
    // still renders a header and a "Rows: 0" footer (see `table_rendering::renders_zero_rows_with_header_only_widths`),
    // so this checks for the absence of either marker's own value, not for empty stdout.
    let followup = run_grax_null_stdin(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        "MATCH (m:Marker) RETURN m;",
    ]);
    assert!(followup.status.success());
    let followup_stdout = String::from_utf8(followup.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !followup_stdout.contains("n:1") && !followup_stdout.contains("n:2"),
        "expected neither rejected statement's CREATE to have committed, got: {followup_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Pass P7 (holistic-closeout gap): `:explain`'s own argument IS
/// lexable query text, so a `-c` value that smuggles a second statement past the `EXPLAIN ` prefix
/// (`-c ':explain <q1>; <q2>;'`) must be rejected exactly like a plain multi-statement `-c` value --
/// confirmed empirically before this fix landed that the second statement's own side effect (a
/// `CREATE`) silently committed and the process exited 0. Mirrors
/// `command_argument_multiple_statements_are_rejected_without_executing`'s own exact structure.
#[test]
fn command_explain_sugar_with_a_smuggled_second_statement_is_rejected_without_executing() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-explain-sugar-smuggled-statement").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        ":explain RETURN 1; CREATE (n:Unexpected) RETURN n;",
    ]);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"error: -c accepts exactly one statement\n");

    let followup = run_grax_null_stdin(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        "MATCH (n:Unexpected) RETURN n;",
    ]);
    assert!(followup.status.success());
    let followup_stdout = String::from_utf8(followup.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !followup_stdout.contains("Unexpected"),
        "expected the smuggled CREATE to never have committed, got: {followup_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// The mirror image of the test above, for `:profile` (Phase 6 Slice 6, sub-slice 6c, Pass P7).
#[test]
fn command_profile_sugar_with_a_smuggled_second_statement_is_rejected_without_executing() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-profile-sugar-smuggled-statement").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        ":profile RETURN 1; CREATE (n:Unexpected) RETURN n;",
    ]);

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"error: -c accepts exactly one statement\n");

    let followup = run_grax_null_stdin(&[
        "open",
        path.to_str().unwrap(),
        "-c",
        "MATCH (n:Unexpected) RETURN n;",
    ]);
    assert!(followup.status.success());
    let followup_stdout = String::from_utf8(followup.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !followup_stdout.contains("Unexpected"),
        "expected the smuggled CREATE to never have committed, got: {followup_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// A control case for the fix above: a genuine single-statement `:explain` sugar `-c` value must
/// still dispatch normally, proving the new probe scoping doesn't reject legitimate use (Phase 6
/// Slice 6, sub-slice 6c, Pass P7).
#[test]
fn command_explain_sugar_with_exactly_one_statement_still_dispatches() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-explain-sugar-single-statement").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", ":explain RETURN 1;"]);

    assert!(
        output.status.success(),
        "expected a genuine single-statement :explain sugar invocation to succeed, stderr {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("Projection") || stdout.contains("Unit"),
        "expected a real rendered EXPLAIN plan tree, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Sub-slice 3d holistic review (round 2): the single-statement probe must never run for a
/// colon-prefixed `command` -- `:source <path>` treats everything after `source ` as a raw path,
/// which may itself legitimately contain a `;` (a valid filename character on this platform). A
/// probe that lexed the whole meta-command line as query source would misclassify that path's own
/// `;` as a second statement's boundary and wrongly reject a single, valid `:source` invocation.
#[test]
fn command_statement_source_path_containing_a_semicolon_is_not_rejected() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("command-source-semicolon-path").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let script_path = tmp("command-source-semicolon;marker");
    std::fs::write(&script_path, "CREATE (m:Marker {n: 1}) RETURN m;\n").unwrap();

    let command = format!(":source {}", script_path.to_str().unwrap());
    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", &command]);

    assert!(output.status.success());
    let mut expected_stderr = source_announcement(&script_path);
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:Marker {n: 1}) RETURN m",
    ));
    assert_eq!(output.stderr, expected_stderr);
    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("n:1"),
        "expected the sourced file's own statement to execute despite its path containing a \
         semicolon, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Sub-slice 3d Story 3: argv validation for `-c` -- a missing value, an unrecognized flag in its
/// place, a duplicate `-c`, and a trailing extra argument are all rejected through the existing
/// usage-failure contract, before any `Database::open` attempt.
#[test]
fn command_argument_validation_matrix() {
    let missing_value = run_grax(&["open", "/does/not/matter", "-c"]);
    assert!(!missing_value.status.success());
    assert_eq!(missing_value.stdout, b"");
    assert_eq!(
        missing_value.stderr,
        b"Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n"
    );

    let unrecognized_flag = run_grax(&["open", "/does/not/matter", "--foo"]);
    assert!(!unrecognized_flag.status.success());
    assert_eq!(unrecognized_flag.stdout, b"");
    assert_eq!(
        unrecognized_flag.stderr,
        b"Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n"
    );

    let duplicate = run_grax(&[
        "open",
        "/does/not/matter",
        "-c",
        "RETURN 1;",
        "-c",
        "RETURN 2;",
    ]);
    assert!(!duplicate.status.success());
    assert_eq!(duplicate.stdout, b"");
    assert_eq!(
        duplicate.stderr,
        b"Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n"
    );

    let trailing = run_grax(&["open", "/does/not/matter", "-c", "RETURN 1;", "extra"]);
    assert!(!trailing.status.success());
    assert_eq!(trailing.stdout, b"");
    assert_eq!(
        trailing.stderr,
        b"Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n"
    );
}

/// Sub-slice 3d Story 3: invalid UTF-8 in the `-c` value itself is an argv-shape-valid but
/// content-invalid case -- a dedicated diagnostic distinct from the generic usage message, mirroring
/// the piped reader's own precedent of treating invalid UTF-8 as its own diagnostic category (see
/// `invalid_utf8_statement_reports_read_error_and_fails`).
#[cfg(unix)]
#[test]
fn command_argument_invalid_utf8_is_rejected_with_a_dedicated_diagnostic() {
    use std::os::unix::ffi::OsStrExt;

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_grax"))
        .arg("open")
        .arg("/does/not/matter")
        .arg("-c")
        .arg(std::ffi::OsStr::from_bytes(&[0xFF]))
        .output()
        .expect("failed to spawn the grax binary");

    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert_eq!(output.stderr, b"error: -c argument is not valid UTF-8\n");
}

/// Phase 6 Slice 4c, Story 1 (AC1): `:begin` followed by an ordinary `CREATE ... RETURN` and then a
/// `MATCH` for that same, still-uncommitted node -- read-your-own-writes within one transaction,
/// across two separate prompts/lines, entirely before any `:commit` exists (Story 2). Uses only the
/// already-committed `Person`/`name` dictionary entries from `seeded_person_knows_fixture`, per this
/// story's own deliberate scope limit: catalog-aware rendering for a name first interned *inside*
/// the transaction is Stories 3-4's job, not this one's.
#[test]
fn begin_then_multiple_statements_share_one_transaction_read_your_own_writes() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("txn-read-your-own-writes");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Carol'}) RETURN p;\n\
          MATCH (p:Person) WHERE p.name = 'Carol' RETURN p;\n:rollback\n",
    );

    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:Person {name: 'Carol'}) RETURN p")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let table = "p\n(:Person {name:\"Carol\"})\n\nRows: 1 | Elapsed: ";
    assert!(stdout.starts_with(table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(table),
        "expected the MATCH inside the same transaction to see the uncommitted CREATE, got: \
         {after_first_table:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 1 (AC1): a transaction begun at the top level is the *same* transaction
/// a `:source`d file's statements run against, and stays the same transaction after `:source`
/// returns -- proven by creating the node inside the sourced file and reading it back at the top
/// level afterward, all before any `:commit`/`:rollback`. Reading it back within the same process is
/// not enough on its own: an ordinary auto-committed write would *also* be visible to a later
/// same-process read, so that alone cannot distinguish "ran inside the shared transaction" from "the
/// sourced statement wrongly fell through to the idle auto-commit path." The decisive check is the
/// final reopen in a fresh process: since the whole sequence ends with `:rollback`, the sourced
/// `CREATE` must never have persisted -- if it had run via auto-commit instead of the shared
/// transaction, `:rollback` (which only discards `txn`'s own uncommitted overlay) would have had
/// nothing to undo, and the write would still be there after reopen.
#[test]
fn begin_across_source_boundary_shares_the_same_transaction() {
    let (path_authority, path) = owned_seeded_person_knows_fixture("txn-source-boundary");
    let script_path = tmp("txn-source-boundary-script");
    std::fs::write(&script_path, "CREATE (p:Person {name: 'Erin'}) RETURN p;\n").unwrap();

    let input = format!(
        ":begin\n:source {}\nMATCH (p:Person) WHERE p.name = 'Erin' RETURN p;\n:rollback\n",
        script_path.to_str().unwrap()
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    let mut expected_stderr = source_announcement(&script_path);
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (p:Person {name: 'Erin'}) RETURN p",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let table = "p\n(:Person {name:\"Erin\"})\n\nRows: 1 | Elapsed: ";
    assert!(stdout.starts_with(table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the sourced statement's elapsed time");
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(table),
        "expected the top-level MATCH to see the sourced file's uncommitted CREATE, got: \
         {after_first_table:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Erin' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Erin"),
        "expected the sourced file's CREATE to have run inside the shared transaction (and \
         therefore be discarded by the later :rollback), not via auto-commit, got: \
         {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Phase 6 Slice 4c, Story 1 (AC1): a transaction control command issued *inside* a `:source`d file
/// affects the shared, session-wide transaction, not some file-local state -- `:begin` inside the
/// file leaves the transaction active after `:source` returns (proven by a top-level statement
/// afterward reading the file's own uncommitted write), and the top level can still explicitly
/// `:rollback` it. The reopen at the end proves the file-issued `:begin` really produced a real,
/// rollback-controlled transaction rather than routing the file's `CREATE` through auto-commit.
#[test]
fn transaction_control_issued_inside_source_affects_the_shared_session_transaction() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-control-inside-source");
    let script_path = tmp("txn-control-inside-source-script");
    std::fs::write(
        &script_path,
        ":begin\nCREATE (p:Person {name: 'Ivan'}) RETURN p;\n",
    )
    .unwrap();

    let input = format!(
        ":source {}\nMATCH (p:Person) WHERE p.name = 'Ivan' RETURN p;\n:rollback\n",
        script_path.to_str().unwrap()
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    let mut expected_stderr = source_announcement(&script_path);
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (p:Person {name: 'Ivan'}) RETURN p",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let table = "p\n(:Person {name:\"Ivan\"})\n\nRows: 1 | Elapsed: ";
    assert!(stdout.starts_with(table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the sourced statement's elapsed time");
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(table),
        "expected the top-level MATCH to see the file-issued :begin's own transaction and its \
         uncommitted CREATE, got: {after_first_table:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Ivan' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Ivan"),
        "expected the file-issued :begin's transaction to have been discarded by the top-level \
         :rollback, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// Phase 6 Slice 4c, Story 1 (AC6): a nested `:begin` (issued while a transaction is already active)
/// does not replace the original transaction -- proven by creating an uncommitted marker before the
/// nested `:begin` attempt, confirming it is still visible immediately afterward (a silent
/// replacement would have lost it), and confirming a later `:rollback` still discards it, proving the
/// slot held one genuine, rollback-controlled transaction throughout, not a corrupted or duplicated
/// one. This is the stronger identity proof the in-process
/// `dispatch_line_nested_begin_is_rejected_without_replacing_the_transaction_slot` test cannot make
/// on its own, since it has no way to inspect rendered content.
#[test]
fn nested_begin_does_not_replace_or_lose_the_original_transactions_writes() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-nested-begin-identity");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Judy'}) RETURN p;\n:begin\n\
          MATCH (p:Person) WHERE p.name = 'Judy' RETURN p;\n:rollback\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (p:Person {name: 'Judy'}) RETURN p");
    expected_stderr.extend_from_slice(b"error: :begin: a transaction is already active\n");
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let table = "p\n(:Person {name:\"Judy\"})\n\nRows: 1 | Elapsed: ";
    assert!(stdout.starts_with(table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(table),
        "expected the marker created before the rejected nested :begin to still be visible \
         through the same transaction afterward, got: {after_first_table:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Judy' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Judy"),
        "expected the final :rollback to still discard the marker, proving the slot held one \
         genuine transaction throughout, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 1 (AC2, rollback half): `:rollback` discards every write made inside the
/// transaction it closes -- proven within the same process, by a same-session `MATCH` after
/// `:rollback` finding nothing (the idle auto-commit path, since `:rollback` consumed the
/// transaction and left the shell idle).
#[test]
fn explicit_rollback_discards_all_uncommitted_writes() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-rollback-discards");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Frank'}) RETURN p;\n:rollback\n\
          MATCH (p:Person) WHERE p.name = 'Frank' RETURN p;\n",
    );

    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:Person {name: 'Frank'}) RETURN p")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let created_table = "p\n(:Person {name:\"Frank\"})\n\nRows: 1 | Elapsed: ";
    assert!(
        stdout.starts_with(created_table),
        "unexpected stdout: {stdout:?}"
    );
    let after_first_elapsed = &stdout[created_table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let after_rollback = &after_first_elapsed[split_at + 1..];
    assert!(
        after_rollback.starts_with("p\n\nRows: 0 | Elapsed: "),
        "expected the post-rollback MATCH to find nothing, got: {after_rollback:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 1 (AC2): `:quit` with an active transaction is an implicit rollback --
/// proven by reopening the same database file in a fresh process afterward and confirming the
/// uncommitted `CREATE`'s value never reached durable storage, not merely that the first process
/// exited successfully.
#[test]
fn quit_with_active_transaction_never_persists() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-quit-never-persists");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Grace'}) RETURN p;\n:quit\n",
    );
    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:Person {name: 'Grace'}) RETURN p")
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Grace' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Grace"),
        "expected the transaction's CREATE to never have committed, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 1 (AC2): a clean end-of-input with an active transaction (no explicit
/// `:quit`) is also an implicit rollback -- the same proof as
/// `quit_with_active_transaction_never_persists`, but via plain stream exhaustion instead.
#[test]
fn eof_with_active_transaction_never_persists() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-eof-never-persists");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Heidi'}) RETURN p;\n",
    );
    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:Person {name: 'Heidi'}) RETURN p")
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Heidi' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Heidi"),
        "expected the transaction's CREATE to never have committed, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, Story 17 (AC4): the third cell of the shutdown/rollback matrix
/// `quit_with_active_transaction_never_persists`/`eof_with_active_transaction_never_persists`
/// (Phase 6 Slice 4c, Story 1) leave uncovered -- a genuinely *incomplete* statement pending at
/// end of input, with an active transaction *also* holding an uncommitted write. Proves the
/// rollback half of Story 17's own text: the uncommitted `CREATE` never reaches durable storage
/// (reopen shows it absent, not merely that the first process reported the expected diagnostic and
/// exit code). This test does *not* decisively prove the teardown half on its own -- a real process
/// exiting, and `run_grax_with_stdin` returning rather than hanging, is also consistent with the
/// scheduler simply tearing itself down via `Drop` regardless of whether `shutdown_after_
/// incomplete_input` ever explicitly called `Backend::shutdown` at all; that decisive, in-process
/// proof (asserting the scheduler's own state transition directly) is
/// `shutdown_after_incomplete_input_stops_the_scheduler_and_drains_the_slot` in `main.rs::tests`.
#[test]
fn incomplete_eof_with_active_transaction_never_persists() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-incomplete-eof-never-persists");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Ivy'}) RETURN p;\nRETURN 1\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (p:Person {name: 'Ivy'}) RETURN p");
    expected_stderr
        .extend_from_slice(b"error: statement incomplete at end of input: \"RETURN 1\"\n");
    assert_eq!(output.stderr, expected_stderr);
    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("p\n(:Person {name:\"Ivy\"})\n\nRows: 1 | Elapsed: "),
        "expected the CREATE inside the still-open transaction to have executed and rendered \
         before the trailing incomplete statement was reached, got: {stdout:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Ivy' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Ivy"),
        "expected the transaction's CREATE to never have committed, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 1 (AC6): `:begin extra` is rejected exactly like any other unrecognized
/// meta-command, and -- critically, run against an *active* transaction holding an uncommitted
/// marker, not an idle one -- genuinely leaves that transaction's state untouched: the exact-literal
/// `Some("begin")` match never fires for `"begin extra"`, so it falls through to the generic
/// unknown-command arm before ever reaching the `txn.is_some()` check, touching nothing. Proven by
/// the marker staying visible immediately afterward and by a later real `:rollback` still discarding
/// it (so the transaction was never corrupted, replaced, or silently committed by the rejected
/// command).
#[test]
fn begin_extra_argument_is_rejected_and_leaves_the_active_transaction_intact() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-begin-extra-arg-active");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Karl'}) RETURN p;\n:begin extra\n\
          MATCH (p:Person) WHERE p.name = 'Karl' RETURN p;\n:rollback\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (p:Person {name: 'Karl'}) RETURN p");
    expected_stderr.extend_from_slice(b"error: unknown command \":begin extra\"\n");
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let table = "p\n(:Person {name:\"Karl\"})\n\nRows: 1 | Elapsed: ";
    assert!(stdout.starts_with(table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(table),
        "expected the marker to still be visible through the untouched transaction after the \
         rejected :begin extra, got: {after_first_table:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Karl' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Karl"),
        "expected the final :rollback to still discard the marker, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 1 (AC6): `:rollback extra` is rejected exactly like any other
/// unrecognized meta-command, and -- run against an *active* transaction holding an uncommitted
/// marker -- genuinely leaves it untouched: the exact-literal `Some("rollback")` match never fires
/// for `"rollback extra"`, so the real rollback arm (and its `txn.take()`) never runs. Proven by the
/// marker staying visible immediately afterward and by a later real `:rollback` still discarding it.
#[test]
fn rollback_extra_argument_is_rejected_and_leaves_the_active_transaction_intact() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-rollback-extra-arg-active");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Liam'}) RETURN p;\n:rollback extra\n\
          MATCH (p:Person) WHERE p.name = 'Liam' RETURN p;\n:rollback\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (p:Person {name: 'Liam'}) RETURN p");
    expected_stderr.extend_from_slice(b"error: unknown command \":rollback extra\"\n");
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let table = "p\n(:Person {name:\"Liam\"})\n\nRows: 1 | Elapsed: ";
    assert!(stdout.starts_with(table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(table),
        "expected the marker to still be visible through the untouched transaction after the \
         rejected :rollback extra, got: {after_first_table:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Liam' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Liam"),
        "expected the final, real :rollback to still discard the marker -- proving the earlier \
         :rollback extra never actually rolled anything back -- got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 2 (AC2): `:commit` makes a single statement's write durable -- proven
/// by reopening the database in a fresh process afterward and finding it.
#[test]
fn commit_makes_a_single_statements_write_durable_after_reopen() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-commit-single");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Mia'}) RETURN p;\n:commit\n",
    );
    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:Person {name: 'Mia'}) RETURN p")
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Mia' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout.starts_with("p\n(:Person {name:\"Mia\"})\n\nRows: 1 | Elapsed: "),
        "expected the committed CREATE to have persisted, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 2 (AC2): `:commit` makes *every* successful statement in the block
/// durable, not just the last one -- two separate `CREATE`s in the same block, both still present
/// after a fresh reopen.
#[test]
fn commit_makes_every_statement_in_the_block_durable_after_reopen() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-commit-multi");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Mia'}) RETURN p;\n\
          CREATE (p:Person {name: 'Nora'}) RETURN p;\n:commit\n",
    );
    assert!(output.status.success());
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (p:Person {name: 'Mia'}) RETURN p");
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (p:Person {name: 'Nora'}) RETURN p",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Mia' RETURN p;\n\
          MATCH (p:Person) WHERE p.name = 'Nora' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout.contains("Mia"),
        "expected the block's first CREATE to have persisted, got: {reopened_stdout:?}"
    );
    assert!(
        reopened_stdout.contains("Nora"),
        "expected the block's second CREATE to have persisted, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6b, Story 3 (AC5): `:profile` inside `:begin` -- sugared, not literal -- follows
/// 6a's own transaction contract exactly like a literal write does. The `:profile`-synthesized
/// `CREATE`'s mutation must be visible to a later statement inside the same, still-open block, and
/// `:rollback` must discard it.
///
/// The `:profile` line's own rendered output is a profiled plan tree with an unpinned shape (a
/// concern 6a's own plan-rendering tests already cover, not this one) whose node names/argument
/// values are unconstrained strings (`grax-wire`'s `WirePlanNode`/`WirePlanArg`), so in principle
/// nothing rules out one of them coincidentally containing table-like substrings. Rather than
/// relying on that never happening, this test anchors from the *tail*: the post-rollback `MATCH` is
/// the last statement dispatched, so its own rendered table is unconditionally the true suffix of
/// stdout, found via `rfind` (the rightmost match can only be the genuine one, since nothing real
/// follows the last statement's own output) and confirmed to actually be the last thing in stdout.
/// The visibility `MATCH`'s own table is then located the same way, within the prefix strictly
/// before the post-rollback table, and confirmed *adjacent* to it (nothing else in between) -- a
/// coincidental earlier match deeper in the plan-tree text sits at a smaller byte offset than the
/// genuine, adjacent occurrence, so `rfind` plus the adjacency check can never select it instead.
#[test]
fn begin_then_profile_sugar_write_is_visible_within_the_transaction_and_rollback_discards_it() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-profile-sugar-rollback");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\n:profile CREATE (p:Person {name: 'Quinn'}) RETURN p;\n\
          MATCH (p:Person) WHERE p.name = 'Quinn' RETURN p;\n:rollback\n\
          MATCH (p:Person) WHERE p.name = 'Quinn' RETURN p;\n",
    );

    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("PROFILE CREATE (p:Person {name: 'Quinn'}) RETURN p")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    let miss_table = "p\n\nRows: 0 | Elapsed: ";
    let miss_at = stdout.rfind(miss_table).unwrap_or_else(|| {
        panic!("expected the post-rollback MATCH to find nothing, got: {stdout:?}")
    });
    let after_miss = &stdout[miss_at + miss_table.len()..];
    assert!(
        after_miss.ends_with('\n') && !after_miss[..after_miss.len() - 1].contains('\n'),
        "expected the post-rollback MATCH's table to be the last thing in stdout, got: {stdout:?}"
    );

    let visible_table = "p\n(:Person {name:\"Quinn\"})\n\nRows: 1 | Elapsed: ";
    let visible_at = stdout[..miss_at].rfind(visible_table).unwrap_or_else(|| {
        panic!(
            "expected the MATCH inside the same transaction to see the :profile sugar's own \
             uncommitted CREATE, got: {stdout:?}"
        )
    });
    let between = &stdout[visible_at + visible_table.len()..miss_at];
    assert!(
        between.ends_with('\n') && !between[..between.len() - 1].contains('\n'),
        "expected the visibility MATCH's table to be immediately followed by the post-rollback \
         MATCH's table with nothing else in between, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6b, Story 3 (AC5): `:commit` makes a `:profile`-sugared write durable, proven by
/// reopening the database in a fresh process afterward and finding it -- the mirror of
/// `commit_makes_a_single_statements_write_durable_after_reopen`, with the write made through the
/// `:profile` sugar arm instead of literal statement text.
#[test]
fn commit_makes_a_profile_sugar_write_durable_after_reopen() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-profile-sugar-commit");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\n:profile CREATE (p:Person {name: 'Rex'}) RETURN p;\n:commit\n",
    );
    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("PROFILE CREATE (p:Person {name: 'Rex'}) RETURN p")
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Rex' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout.starts_with("p\n(:Person {name:\"Rex\"})\n\nRows: 1 | Elapsed: "),
        "expected the :profile sugar's committed CREATE to have persisted, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6b, Story 5 (AC6, idle-embedded half): `EXPLAIN CREATE INDEX` plans without ever
/// registering the index -- the embedded plan-outcome path already handles any statement kind
/// uniformly (no production change needed at this layer), so this is a regression test for behavior
/// that already works, proving it end-to-end through the real compiled binary rather than only at the
/// `grax-query`/`grax` layer.
#[test]
fn explain_of_create_index_plans_without_registering_the_index() {
    let (path_authority, path) = empty_database_fixture("explain-ddl-no-registration");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"EXPLAIN CREATE INDEX ON :ExplainDdlProbe(mark);\n:indexes\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with(
            "CreateIndex[0](label=Unknown(\"ExplainDdlProbe\"), prop=Unknown(\"mark\"))"
        ),
        "expected the EXPLAIN plan tree itself to actually render (a positive check -- a no-op \
         EXPLAIN would satisfy the :indexes check below too), got: {stdout:?}"
    );
    assert!(
        stdout.ends_with("Indexes (0):\n"),
        "expected :indexes to report zero registered indexes after only an EXPLAIN -- the plan \
         itself legitimately names the target label/property (that's what EXPLAIN is for), but no \
         job may have been registered as a side effect, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6b, Story 6 (AC2, idle-embedded half): a literal `PROFILE` of a real read renders a
/// tree whose real operators carry rows/work/coarse-time markers -- proving AC2's structural claim
/// against an actual profiled execution, not a canned fixture. `:profile` sugar's own identical reach
/// to this same dispatch call was already proven generically, for arbitrary statement text, by Pass
/// P2's `dispatch_line_profile_sugar_synthesizes_and_dispatches_identically_to_literal_prefix`; this
/// test does not re-prove that identity, only that the literal path renders the required structure.
#[test]
fn profile_of_a_read_renders_a_tree_with_real_operator_metrics() {
    let (path_authority, path) = seeded_person_knows_fixture("profile-read-real-metrics");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"PROFILE MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n",
    );

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    for marker in ["rows=", "work=", "time="] {
        assert!(
            stdout.contains(marker),
            "a PROFILE of a real read must carry rows/work/time for its real operators, got: \
             {stdout:?}"
        );
    }

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 3 (AC1): a PROFILE's own "PROFILE elapsed" summary line
/// appears only when `:timing` is on, while per-node metrics stay visible either way.
#[test]
fn profile_summary_appears_only_when_timing_is_on() {
    let (path_authority, path) = seeded_person_knows_fixture("profile-summary-timing");

    let input = b":timing off\n\
                  PROFILE MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n\
                  :timing on\n\
                  PROFILE MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n";
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let summary_positions: Vec<usize> = stdout
        .match_indices("PROFILE elapsed")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        summary_positions.len(),
        1,
        "expected exactly one PROFILE elapsed summary (the second statement, with timing on), \
         got: {stdout:?}"
    );
    // The 3-node plan (Projection/Expand/LabelScan) carries the marker once per node; both
    // statements together produce 6 occurrences regardless of timing.
    for marker in ["rows=", "work=", "time="] {
        assert_eq!(
            stdout.matches(marker).count(),
            6,
            "expected per-node metrics for both statements regardless of timing, marker {marker:?}, \
             got: {stdout:?}"
        );
    }

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 3 (AC1): an EXPLAIN's own "Planning elapsed" summary line
/// appears only when `:timing` is on.
#[test]
fn explain_summary_appears_only_when_timing_is_on() {
    let (path_authority, path) = seeded_person_knows_fixture("explain-summary-timing");

    let input = b":timing off\n\
                  EXPLAIN MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n\
                  :timing on\n\
                  EXPLAIN MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r;\n";
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let summary_positions: Vec<usize> = stdout
        .match_indices("Planning elapsed")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        summary_positions.len(),
        1,
        "expected exactly one Planning elapsed summary (the second statement, with timing on), \
         got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 4 (AC2): a genuine active-transaction partial-PROFILE
/// failure's own "PROFILE elapsed" summary appears only when `:timing` is on, while the partial tree
/// and the typed error remain unaffected either way. Each attempt runs in its own `:begin`/
/// `:rollback` bracket (a poisoned transaction cannot be reused for a second attempt), seeding its
/// own `:Marker` node fresh, matching `embedded_backend.rs`'s own real-engine fixture statement.
#[test]
fn active_partial_profile_summary_appears_only_when_timing_is_on() {
    let (path_authority, path) = empty_database_fixture("active-partial-profile-summary");

    const FAILING: &str =
        "PROFILE MATCH (a:Marker) CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a});";
    let input = format!(
        ":begin\n\
         CREATE (m:Marker);\n\
         :timing off\n\
         {FAILING}\n\
         :rollback\n\
         :begin\n\
         CREATE (m:Marker);\n\
         :timing on\n\
         {FAILING}\n\
         :rollback\n\
         :quit\n"
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_partial_profile_diagnostics_ordered_off_then_on(&stderr);

    path_authority.checked_cleanup().unwrap();
}

/// Round-1 review finding (blocking): the original aggregate-count assertions (exactly two error
/// lines, exactly one summary line, at least one `rows=` marker) could not distinguish "summary on
/// the second attempt" from "summary on the first" or from "the partial tree missing from one
/// attempt entirely" -- an inverted on/off wiring bug would still satisfy every one of those counts.
/// This helper instead splits `stderr` into its own two ordered diagnostic BLOCKS (delimited by the
/// exact typed-error line every partial-profile diagnostic ends on) and asserts each block's own
/// summary presence and tree content independently, by position.
fn assert_partial_profile_diagnostics_ordered_off_then_on(stderr: &str) {
    const ERROR_LINE: &str = "error: statement failed: PROFILE execution failed: TypeError";
    let positions: Vec<usize> = stderr.match_indices(ERROR_LINE).map(|(i, _)| i).collect();
    assert_eq!(
        positions.len(),
        2,
        "expected exactly two partial-profile diagnostics (timing off, then timing on), got: \
         {stderr:?}"
    );
    let first_block = &stderr[..positions[0]];
    let second_block = &stderr[positions[0] + ERROR_LINE.len()..positions[1]];

    assert!(
        !first_block.contains("PROFILE elapsed"),
        "the FIRST attempt (timing off) must show no summary, got block: {first_block:?}"
    );
    assert!(
        first_block.contains("rows="),
        "the FIRST attempt's own partial tree must still be present, got block: {first_block:?}"
    );
    assert!(
        second_block.contains("PROFILE elapsed"),
        "the SECOND attempt (timing on) must show the summary, got block: {second_block:?}"
    );
    assert!(
        second_block.contains("rows="),
        "the SECOND attempt's own partial tree must still be present, got block: {second_block:?}"
    );
}

/// Phase 6 Slice 6, sub-slice 6c, Story 4 (AC2): the idle-dispatch mirror of `active_partial_
/// profile_summary_appears_only_when_timing_is_on` -- proves the SAME `report_statement_diagnostic`
/// call site the idle branch shares with the remote backend correctly threads the session's current
/// timing selection through to a genuine idle partial-PROFILE failure's own summary line. A `:Marker`
/// seeded by a prior, separately-committed idle write lets both attempts' own profiled `MATCH`
/// genuinely start before the property-value type error aborts each one.
#[test]
fn idle_partial_profile_summary_appears_only_when_timing_is_on() {
    let (path_authority, path) = empty_database_fixture("idle-partial-profile-summary");

    const FAILING: &str =
        "PROFILE MATCH (a:Marker) CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a});";
    let input = format!(
        "CREATE (m:Marker);\n\
         :timing off\n\
         {FAILING}\n\
         :timing on\n\
         {FAILING}\n\
         :quit\n"
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_partial_profile_diagnostics_ordered_off_then_on(&stderr);

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6b, Story 7 (AC3, idle-embedded half): a literal `PROFILE` of an ordinary graph
/// write, dispatched *idle* (no `:begin` -- distinct from Pass P2's own active-transaction `:profile`
/// tests), executes exactly once and durably persists. The idle path already executes any statement
/// class uniformly through `Session::run_statement_controlled` (unchanged by this pass); this test is
/// the first proof of that guarantee through the real compiled binary's own idle dispatch, not a
/// re-proof of the facade-level guarantee `grax/tests/embedded_gate.rs` already established. A double
/// execution of this `CREATE` would leave two nodes, not one, so the reopened row count is the actual
/// "executes once" proof, not merely "executed at least once".
#[test]
fn idle_profile_of_a_graph_write_executes_once_and_persists_after_reopen() {
    let (path_authority, path) = empty_database_fixture("idle-profile-write-execute-once");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"PROFILE CREATE (p:Person {name: 'Sam'}) RETURN p;\n",
    );
    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("PROFILE CREATE (p:Person {name: 'Sam'}) RETURN p")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    for marker in ["rows=", "work=", "time="] {
        assert!(
            stdout.contains(marker),
            "an idle PROFILE of a write must render a profiled tree (proving it executed, not \
             merely planned), got: {stdout:?}"
        );
    }

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Sam' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout.starts_with("p\n(:Person {name:\"Sam\"})\n\nRows: 1 | Elapsed: "),
        "expected exactly one durably persisted node after reopen (a double execution would leave \
         two), got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 2 (AC6): `:commit extra` is rejected exactly like any other
/// unrecognized meta-command, and -- run against an *active* transaction holding an uncommitted
/// marker -- genuinely leaves it untouched: the exact-literal `Some("commit")` match never fires
/// for `"commit extra"`, so the real commit arm (and its `txn.take()`) never runs. Proven by the
/// marker staying visible immediately afterward and by a later real `:commit` still durably
/// persisting it (reopen-verified) -- the opposite polarity of Story 1's `:begin`/`:rollback`
/// extra-argument tests, since a real `:commit` here must *persist* the marker, not discard it.
#[test]
fn commit_extra_argument_is_rejected_and_leaves_the_active_transaction_intact() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-commit-extra-arg-active");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:Person {name: 'Oscar'}) RETURN p;\n:commit extra\n\
          MATCH (p:Person) WHERE p.name = 'Oscar' RETURN p;\n:commit\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr =
        expected_unbound_create_warning("CREATE (p:Person {name: 'Oscar'}) RETURN p");
    expected_stderr.extend_from_slice(b"error: unknown command \":commit extra\"\n");
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let table = "p\n(:Person {name:\"Oscar\"})\n\nRows: 1 | Elapsed: ";
    assert!(stdout.starts_with(table), "unexpected stdout: {stdout:?}");
    let after_first_elapsed = &stdout[table.len()..];
    let split_at = after_first_elapsed
        .find('\n')
        .expect("expected a newline after the first statement's elapsed time");
    let after_first_table = &after_first_elapsed[split_at + 1..];
    assert!(
        after_first_table.starts_with(table),
        "expected the marker to still be visible through the untouched transaction after the \
         rejected :commit extra, got: {after_first_table:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Oscar' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout.contains("Oscar"),
        "expected the final, real :commit to have durably persisted the marker -- proving the \
         earlier :commit extra never touched it -- got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 2 (AC4, shallow command-state-level half only): an execution failure
/// inside the active transaction poisons it, so `:commit` afterward is a recoverable failure --
/// and the shell returns to genuine idle. Neither half of this alone is decisive: a same-process
/// `CREATE ... RETURN` rendering successfully only proves the statement *executed*, not that it ran
/// inside a real transaction (it would render identically via idle auto-commit if the second
/// `:begin` had silently failed some other way); a fresh-process reopen showing the marker *absent*
/// is vacuous on its own if the `CREATE` never actually produced a row in the first place (a failed
/// statement leaves no row to be absent, trivially). Combined, they are decisive: the same-process
/// rendered row proves the marker really was created, and the reopen absence then proves it was
/// created inside a genuine, later-rolled-back transaction rather than durably auto-committed --
/// since if it had gone through auto-commit, the marker would still be there regardless of what the
/// trailing `:rollback` did. Also rejects the specific silent-failure shapes those two checks alone
/// would miss: the second `:begin` reporting "already active" (meaning `:commit` failed to clear
/// `txn`) or the final `:rollback` reporting "no active transaction" (meaning the second `:begin`
/// never actually took effect). This test does not assert on `:commit failed:`'s exact appended
/// error text -- the detailed `RollbackOnly` classification is Story 6's job.
#[test]
fn commit_after_a_poisoned_block_reports_failure_and_returns_to_idle() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-commit-poisoned");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nRETURN $missing;\n:commit\n\
          :begin\nCREATE (p:Person {name: 'Priya'}) RETURN p;\n:rollback\n",
    );

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert!(
        stderr.contains("unknown parameter $missing"),
        "expected the RETURN $missing execution failure to be reported, got: {stderr:?}"
    );
    assert!(
        stderr.contains("error: :commit failed:"),
        "expected the poisoned block's :commit to be reported as a failure, got: {stderr:?}"
    );
    assert!(
        !stderr.contains("error: :begin: a transaction is already active"),
        "expected the second :begin to succeed (txn must have been cleared by the failed \
         :commit), got: {stderr:?}"
    );
    assert!(
        !stderr.contains("error: :rollback: no active transaction"),
        "expected the final :rollback to see a genuinely active transaction, got: {stderr:?}"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("p\n(:Person {name:\"Priya\"})\n\nRows: 1 | Elapsed: "),
        "expected the second block's CREATE to have actually succeeded and produced a row -- \
         without this, the later reopen's absence check would be vacuous, got: {stdout:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Priya' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("Priya"),
        "expected the second :begin to have produced a genuine transaction (discarded by the \
         final :rollback), not fallen through to idle auto-commit, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 6 (AC4): the gap `commit_after_a_poisoned_block_reports_failure_and_
/// returns_to_idle`'s own doc comment leaves open -- a *plain statement* (not `:commit`) against a
/// poisoned block reports the exact, complete `RollbackOnly` diagnostic, and `:rollback` (not a
/// second, fresh `:begin`) is the recovery path, leaving the shell genuinely usable afterward.
#[test]
fn begin_then_a_genuine_execution_failure_poisons_the_block_and_rollback_recovers() {
    let (path_authority, path) = seeded_person_knows_fixture("txn-genuine-exec-failure");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nRETURN $missing;\nRETURN 2;\n:rollback\nRETURN 3;\n",
    );

    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: unknown parameter $missing\n\
          error: statement failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("expr\n3\n\nRows: 1 | Elapsed: "),
        "expected the post-:rollback statement to succeed and render, proving the shell is \
         genuinely usable again, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, Story 10 (AC4): the same rollback-only lifecycle
/// `commit_after_a_poisoned_block_reports_failure_and_returns_to_idle` and
/// `begin_then_a_genuine_execution_failure_poisons_the_block_and_rollback_recovers` already prove
/// separately, now driven end-to-end through `EmbeddedBackend`'s transaction state machine (Story 9)
/// in one sequence, touching every property Story 10 names: a genuine execution failure poisons the
/// first block; a following *plain statement* reports the full rollback-only diagnostic (not just
/// `:commit`'s own error text); `:commit` is itself rejected as rollback-only *and* still clears the
/// transaction slot ("failed commit cleanup" -- the next `:begin` succeeds, not "already active");
/// a second block creates a real mutation, is poisoned the same way, and recovers via an explicit
/// `:rollback` -- proven decisive, not merely present, because the reopen check below asserts that
/// mutation is *absent*; and a third, fresh transaction is genuinely usable -- its own `CREATE`+
/// `:commit` durably persists, proven by that same reopen finding it present. The two reopen
/// findings together (one marker absent, a *different* marker present) are what makes this
/// decisive: idle auto-commit cannot explain "some CREATEs against this database persisted and a
/// specific other one did not" -- only a real rolled-back transaction alongside a real committed one
/// can.
#[test]
fn poisoned_block_recovers_via_failed_commit_or_explicit_rollback_and_a_fresh_transaction_is_usable(
) {
    let (path_authority, path) = empty_database_fixture("txn-rollback-only-recovery");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\n\
          RETURN $missing;\n\
          RETURN 2;\n\
          :commit\n\
          :begin\n\
          CREATE (m:RollbackMarker {name: 'discarded'}) RETURN m;\n\
          RETURN $missing;\n\
          :rollback\n\
          :begin\n\
          CREATE (m:CommitMarker {name: 'kept'}) RETURN m;\n\
          :commit\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr: Vec<u8> = b"error: statement failed: unknown parameter $missing\n\
          error: statement failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n\
          error: :commit failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n"
        .to_vec();
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:RollbackMarker {name: 'discarded'}) RETURN m",
    ));
    expected_stderr.extend_from_slice(b"error: statement failed: unknown parameter $missing\n");
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (m:CommitMarker {name: 'kept'}) RETURN m",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("m\n(:RollbackMarker {name:\"discarded\"})\n\nRows: 1 | Elapsed: "),
        "expected the second block's CREATE to have actually succeeded and produced a row -- \
         without this, the later reopen's absence check would be vacuous, got: {stdout:?}"
    );
    assert!(
        stdout.contains("m\n(:CommitMarker {name:\"kept\"})\n\nRows: 1 | Elapsed: "),
        "expected the third, fresh transaction's CREATE to succeed and render, proving the shell \
         is usable after both recovery paths, got: {stdout:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (m:RollbackMarker) RETURN m;\nMATCH (m:CommitMarker) RETURN m;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !reopened_stdout.contains("discarded"),
        "expected the explicitly rolled-back block's CREATE to have been discarded, not \
         durably committed, got: {reopened_stdout:?}"
    );
    assert!(
        reopened_stdout.contains("kept"),
        "expected the fresh transaction's CREATE to have durably committed, got: \
         {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Closes a cross-story gap the sub-slice 4c holistic review flagged: no existing test combined
/// this poisoning/`:rollback`-recovery scenario (Stories 5-6) with a *subsequent, fresh* `:begin`
/// block that renders a brand-new, never-before-committed label/property (Story 3), proving the
/// two mechanisms are genuinely independent, not merely reasoned about as independent: the poisoned
/// block's `self.failed` flag lives on its own, now-dropped `grax::WriteTxn` instance and cannot
/// leak into the fresh instance a later `:begin` allocates, and rendering a brand-new schema name
/// works identically whether or not an earlier, unrelated block in the same session was poisoned.
#[test]
fn begin_then_a_poisoned_block_recovers_and_a_fresh_block_renders_a_brand_new_label() {
    let (path_authority, path) = empty_database_fixture("txn-poison-recovery-then-fresh-schema");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nRETURN $missing;\n:rollback\n\
          :begin\nCREATE (p:CombinedTestLabel {combinedProp: 1}) RETURN p;\n:commit\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr: Vec<u8> =
        b"error: statement failed: unknown parameter $missing\n".to_vec();
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (p:CombinedTestLabel {combinedProp: 1}) RETURN p",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("p\n(:CombinedTestLabel {combinedProp:1})\n\nRows: 1 | Elapsed: "),
        "expected the fresh block's own brand-new label to render correctly, unaffected by the \
         earlier, unrelated block's poisoning and recovery, got: {stdout:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:CombinedTestLabel) RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout
            .starts_with("p\n(:CombinedTestLabel {combinedProp:1})\n\nRows: 1 | Elapsed: "),
        "expected the fresh block's :commit to have durably persisted the brand-new label, got: \
         {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 6 (AC4): a parse/lexical fault inside an active block does not poison
/// it -- unlike `begin_then_a_genuine_execution_failure_poisons_the_block_and_rollback_recovers`
/// above, a later mutating statement still succeeds and `:commit` still durably persists it.
#[test]
fn begin_then_a_parse_failure_does_not_poison_the_block() {
    let (path_authority, path) = empty_database_fixture("txn-parse-failure-does-not-poison");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nRETURN @\nCREATE (p:Person {name: 'Zoe'}) RETURN p;\n:commit\n",
    );

    assert!(!output.status.success());
    let mut expected_stderr: Vec<u8> =
        b"error: statement failed: unexpected character '@' at 7..8\nRETURN @\n       ^\n".to_vec();
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (p:Person {name: 'Zoe'}) RETURN p",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("p\n(:Person {name:\"Zoe\"})\n\nRows: 1 | Elapsed: "),
        "expected the CREATE after the lexical fault to have succeeded, proving the block was \
         never poisoned, got: {stdout:?}"
    );

    let reopened = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:Person) WHERE p.name = 'Zoe' RETURN p;\n",
    );
    assert!(reopened.status.success());
    assert_eq!(reopened.stderr, b"");
    let reopened_stdout = String::from_utf8(reopened.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout.starts_with("p\n(:Person {name:\"Zoe\"})\n\nRows: 1 | Elapsed: "),
        "expected the :commit to have durably persisted Zoe -- a poisoned block would instead \
         have failed :commit and left no row here, got: {reopened_stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 6 (AC7): direct `CREATE INDEX` text inside an active block is rejected
/// with the exact `DdlRequiresAutoCommit` diagnostic, emits no job id, creates no durable job/index
/// row, and poisons the block under the same rollback-only rule `begin_then_a_genuine_execution_
/// failure_poisons_the_block_and_rollback_recovers` above already proves for a non-DDL statement.
#[test]
fn begin_then_direct_create_index_reports_ddl_requires_autocommit_and_poisons_the_block() {
    let (path_authority, path) = empty_database_fixture("txn-direct-create-index-rejected");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":indexes\n:begin\nCREATE INDEX ON :Person(name);\nRETURN 2;\n:rollback\n:indexes\n",
    );

    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: index DDL requires auto-commit (no WriteTxn); use execute_ddl\n\
          error: statement failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n"
    );
    assert!(
        !output.stdout.windows(3).any(|w| w == b"Job"),
        "a rejected direct DDL must never render a Job listing (no id is ever allocated for it), \
         got: {:?}",
        String::from_utf8_lossy(&output.stdout)
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert_eq!(
        stdout, "Indexes (0):\nIndexes (0):\n",
        "expected both the pre-:begin baseline and the post-:rollback listing to show zero \
         indexes -- the rejected CREATE INDEX must create no durable index/job row, got: {stdout:?}"
    );

    // Durable confirmation on a FRESH handle (Phase 6 sub-slice 4d holistic review): the catalog's
    // own empty count above is a strong but indirect signal that no job was allocated either (the
    // Mutation Coordinator registers a job and its catalog row atomically, in the same commit) --
    // this reads the JOB table directly, mirroring the equally-rigorous check the sibling
    // `begin_then_direct_drop_index_reports_ddl_requires_autocommit_and_poisons_the_block` test
    // (Phase 6 Slice 4d Story 12) already performs for its own DROP case. A fresh database's very
    // first registered job always gets job id 0 (Story 1's own established fact), so its continued
    // absence proves the rejected CREATE INDEX never allocated one.
    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    assert!(
        reopened.handle().index_job(0).unwrap().value().is_none(),
        "the rejected in-transaction CREATE INDEX must never have allocated a job"
    );
    drop(reopened);

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4d, Story 12 (AC5): direct `DROP INDEX` text inside an active block is rejected with
/// the exact `DdlRequiresAutoCommit` diagnostic, emits no job id, creates no durable job row, and
/// poisons the block under the same rollback-only rule the `CREATE INDEX` case above already proves.
/// Unlike that case, this one starts from a REAL, already-committed index (a `DROP` needs a target),
/// and additionally proves the rejected in-transaction drop leaves that pre-existing index completely
/// unaltered: identical identity (`index_id`/`generation`/`label`/`property`) before and after, never
/// transitioned toward `DROPPING`.
#[test]
fn begin_then_direct_drop_index_reports_ddl_requires_autocommit_and_poisons_the_block() {
    let (path_authority, path) = empty_database_fixture("txn-direct-drop-index-rejected");

    const LABEL: &str = "S12DdlTxnDropRejectedMarker";
    let mut input = Vec::new();
    input.extend_from_slice(format!("CREATE INDEX ON :{LABEL}(email);\n").as_bytes());
    input.extend_from_slice(b":indexes\n:begin\n");
    input.extend_from_slice(format!("DROP INDEX ON :{LABEL}(email);\n").as_bytes());
    input.extend_from_slice(b"RETURN 2;\n:rollback\n:indexes\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: index DDL requires auto-commit (no WriteTxn); use execute_ddl\n\
          error: statement failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let lines: Vec<&str> = stdout.lines().collect();

    // The real CREATE INDEX's own registration is the only "Job " line anywhere in this run -- the
    // rejected in-transaction DROP INDEX must never render a second one.
    let job_lines: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|l| l.starts_with("Job "))
        .collect();
    assert_eq!(
        job_lines.len(),
        1,
        "expected exactly one Job registration line (the real pre-transaction CREATE INDEX's own), \
         got: {stdout:?}"
    );
    assert!(
        job_lines[0].starts_with("Job 0:") && job_lines[0].contains("state=BUILDING"),
        "expected the real CREATE INDEX's own registration line, got: {:?}",
        job_lines[0]
    );

    // The two `:indexes` snapshots -- "before" (right after the real CREATE, pre-:begin) and "after"
    // (post-:rollback) -- each contribute exactly one index descriptor line.
    let indexes_lines: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|l| l.trim_start().starts_with("label="))
        .collect();
    assert_eq!(
        indexes_lines.len(),
        2,
        "expected exactly one index descriptor line per :indexes call (2 calls), got: {stdout:?}"
    );

    // Same identity (index_id/generation/label/property) both before and after: the rejected
    // in-transaction DROP created no second index and did not replace this one. `state` is
    // deliberately not required to be identical between the two snapshots -- the background
    // scheduler may legitimately advance Building -> Online independently of anything this test does
    // -- but the "after" state must never be DROPPING, which is the one observable signal a real drop
    // registration would eventually produce.
    fn identity_of(line: &str) -> &str {
        line.split(" state=").next().unwrap()
    }
    assert_eq!(
        identity_of(indexes_lines[0]),
        identity_of(indexes_lines[1]),
        "expected the same single index (identical label/property/index_id/generation) before and \
         after the rejected in-transaction DROP, got: {stdout:?}"
    );
    assert!(
        !indexes_lines[1].contains("state=DROPPING"),
        "the rejected in-transaction DROP must never transition the pre-existing index toward \
         DROPPING, got: {:?}",
        indexes_lines[1]
    );

    // Durable confirmation on a FRESH handle: only the one real CREATE INDEX (job id 0) exists; the
    // rejected DROP never allocated a second job (id 1, the next sequential id after the real
    // CREATE's own 0).
    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    assert_eq!(
        reopened.handle().indexes().unwrap().value().len(),
        1,
        "expected only the one real CREATE INDEX to have durably registered a catalog row"
    );
    assert!(
        reopened.handle().index_job(1).unwrap().value().is_none(),
        "the rejected in-transaction DROP must never have allocated a second job"
    );
    drop(reopened);

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 7 (AC8): `:schema` while a transaction is active reads only the
/// committed snapshot -- a brand-new label/property interned by that same block's own uncommitted
/// `CREATE` is absent while the block is open, and present only after `:commit` -- and leaves the
/// transaction itself untouched: a further in-transaction statement referencing that same label
/// still succeeds, and the eventual `:commit` still succeeds.
#[test]
fn begin_then_schema_reads_only_the_committed_snapshot_and_the_transaction_survives() {
    let (path_authority, path) = empty_database_fixture("txn-schema-committed-only");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:BrandNewLabel {brandNewProp: 1}) RETURN p;\n:schema\n\
          MATCH (p:BrandNewLabel) RETURN p;\n:commit\n:schema\n",
    );

    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:BrandNewLabel {brandNewProp: 1}) RETURN p")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // The complete, exact empty-sections text -- no label/property name of any kind appears in it,
    // so this alone already decisively proves the still-open block's own uncommitted label/property
    // is absent from the first :schema call (the CREATE statement's own preceding row render
    // legitimately mentions "BrandNewLabel", but that is Story 3's own established behavior, not a
    // schema leak, and is a distinct substring from this one).
    let first_schema = "Labels (0):\nRelationship types (0):\nProperty keys (0):\n";
    assert!(
        stdout.contains(first_schema),
        "expected the still-open block's own uncommitted label/property to be absent from the \
         first :schema call, got: {stdout:?}"
    );

    // Both the earlier CREATE and this MATCH render the identical row: two occurrences, not one,
    // are the decisive proof the MATCH itself found a real row -- a single occurrence (the CREATE's
    // own) would also satisfy a plain `contains` check even if the MATCH had returned zero rows.
    assert_eq!(
        stdout
            .matches("p\n(:BrandNewLabel {brandNewProp:1})\n\nRows: 1 | Elapsed: ")
            .count(),
        2,
        "expected both the CREATE's own row and the post-:schema MATCH's row, proving :schema did \
         not disturb the live transaction, got: {stdout:?}"
    );

    let after_commit = &stdout[stdout.rfind("Labels").unwrap()..];
    assert!(
        after_commit.contains("BrandNewLabel") && after_commit.contains("brandNewProp"),
        "expected the second, post-:commit :schema call to now show the committed label and \
         property, got: {after_commit:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 7 (AC8): `:indexes`/`:index-job` report the same real, committed index
/// whether or not a transaction happens to be open at the same time, and neither disturbs that
/// transaction -- a subsequent statement and the eventual explicit `:commit` both still succeed.
/// Unlike `:schema`, no uncommitted index can exist to hide (Story 6 already proved direct `CREATE
/// INDEX` inside a block is rejected outright), so this test's job is narrower: same committed state
/// either way, transaction survives.
#[test]
fn begin_then_indexes_and_index_job_read_the_same_committed_state_and_the_transaction_survives() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-indexes-committed-only").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    let registration = db.handle().create_index_named("Person", "age").unwrap();
    let job_id = registration.job_id.get();
    let index_id = registration.record.index_id.0;
    let generation = registration.record.generation.0;
    drop(db);

    let input = format!(
        ":indexes\n:index-job {job_id}\n:begin\n:indexes\n:index-job {job_id}\nRETURN 99;\n:commit\n"
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // Full stable prefixes, including the concrete index_id/generation this registration actually
    // allocated -- not merely the string "index_id=" -- so a mid-transaction call reporting some
    // *other* index/job would fail this check even though it would still satisfy a weaker
    // "index_id=" substring match. `state=`/`progress=`/`error=` are left unconstrained (scheduler
    // tick timing, not under test control), matching this file's own established idiom.
    let indexes_prefix =
        format!("Indexes (1):\n  label=\"Person\" property=\"age\" index_id={index_id} generation={generation} state=");
    assert_eq!(
        stdout.matches(indexes_prefix.as_str()).count(),
        2,
        "expected an identical :indexes prefix, naming the same index_id/generation, both before \
         and during the active transaction, got: {stdout:?}"
    );
    let job_prefix = format!(
        "Job {job_id}: kind=CREATE index_id={index_id} generation={generation} label=\"Person\" \
         property=\"age\" state="
    );
    assert_eq!(
        stdout.matches(job_prefix.as_str()).count(),
        2,
        "expected an identical :index-job prefix, naming the same index_id/generation, both \
         before and during the active transaction, got: {stdout:?}"
    );
    assert!(
        stdout.contains("expr\n99\n\nRows: 1 | Elapsed: "),
        "expected the plain statement after the mid-transaction admin calls to still execute, \
         proving the transaction is still alive, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 5, Story 14 (AC4): re-proves the same committed-snapshot-only, transaction-
/// surviving property `begin_then_schema_reads_only_the_committed_snapshot_and_the_transaction_
/// survives` and `begin_then_indexes_and_index_job_read_the_same_committed_state_and_the_
/// transaction_survives` (Phase 6 Slice 4c, Story 7) already prove separately, now through the
/// `Backend`-routed administration methods Stories 11-13 introduced -- combining all three
/// commands (`:schema`, `:indexes`, `:index-job`) in one sequence against one still-open block that
/// holds genuinely uncommitted state, so a single held transaction (not two separately-opened
/// blocks) is what all three inspections run against and none of them clear or poison.
#[test]
fn begin_then_all_three_administration_commands_read_committed_state_and_the_transaction_survives()
{
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-all-administration-committed-only").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    let registration = db.handle().create_index_named("Person", "age").unwrap();
    let job_id = registration.job_id.get();
    let index_id = registration.record.index_id.0;
    let generation = registration.record.generation.0;
    drop(db);

    let input = format!(
        ":begin\n\
         CREATE (p:BrandNewLabel {{brandNewProp: 1}}) RETURN p;\n\
         :schema\n\
         :indexes\n\
         :index-job {job_id}\n\
         RETURN 99;\n\
         :commit\n\
         :schema\n"
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:BrandNewLabel {brandNewProp: 1}) RETURN p")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    // The still-open block's own uncommitted label/property is absent from the mid-transaction
    // :schema call -- the exact pre-existing (`Person`/`age`, from the index registered before
    // `open`) schema text, so the uncommitted `BrandNewLabel`/`brandNewProp` names appear nowhere
    // in it. `Labels (1)`/`Property keys (1)` (not `(2)`) is itself already decisive: a leaked
    // uncommitted name would make either section report a second entry.
    let mid_transaction_schema =
        "Labels (1):\n  \"Person\"\nRelationship types (0):\nProperty keys (1):\n  \"age\"\n";
    assert!(
        stdout.contains(mid_transaction_schema),
        "expected the still-open block's own uncommitted label/property to be absent from the \
         mid-transaction :schema call, got: {stdout:?}"
    );

    // :indexes/:index-job report the same pre-existing, committed index/job while the transaction
    // is open -- the exact index_id/generation this registration actually allocated, not merely
    // the string "index_id=".
    let indexes_prefix = format!(
        "Indexes (1):\n  label=\"Person\" property=\"age\" index_id={index_id} \
         generation={generation} state="
    );
    assert!(
        stdout.contains(&indexes_prefix),
        "expected :indexes to report the pre-existing index while the transaction is open, got: \
         {stdout:?}"
    );
    let job_prefix = format!(
        "Job {job_id}: kind=CREATE index_id={index_id} generation={generation} label=\"Person\" \
         property=\"age\" state="
    );
    assert!(
        stdout.contains(&job_prefix),
        "expected :index-job to report the pre-existing job while the transaction is open, got: \
         {stdout:?}"
    );

    // The transaction is still alive after all three admin calls: the plain statement succeeds,
    // and the eventual :commit succeeds (no error text anywhere in stderr, checked above).
    assert!(
        stdout.contains("expr\n99\n\nRows: 1 | Elapsed: "),
        "expected the plain statement after the mid-transaction admin calls to still execute, \
         proving the transaction is still alive, got: {stdout:?}"
    );

    // The post-:commit :schema call now shows the committed label and property.
    let after_commit = &stdout[stdout.rfind("Labels").unwrap()..];
    assert!(
        after_commit.contains("BrandNewLabel") && after_commit.contains("brandNewProp"),
        "expected the final, post-:commit :schema call to now show the committed label and \
         property, got: {after_commit:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 3 (AC3, table): a statement whose label/property key was never
/// committed anywhere -- unlike every Story 1/2 transaction test above, which deliberately used
/// only the pre-committed `Person`/`name` schema, per those stories' own documented scope limit --
/// renders correctly in table output while the transaction is still open, before any `:commit`.
/// This is the CLI-level, user-facing proof of the fix Story 3 lands in `grax_cli::RenderSource`
/// and `grax::WriteTxn::{catalog, node, edge}`.
#[test]
fn begin_then_a_statement_referencing_a_brand_new_label_renders_correctly_before_commit() {
    let (path_authority, path) = empty_database_fixture("txn-brand-new-label-renders");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\nCREATE (p:BrandNewLabel {brandNewProp: 1}) RETURN p;\n:rollback\n",
    );

    assert!(output.status.success());
    assert_eq!(
        output.stderr,
        expected_unbound_create_warning("CREATE (p:BrandNewLabel {brandNewProp: 1}) RETURN p")
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("p\n(:BrandNewLabel {brandNewProp:1})\n\nRows: 1 | Elapsed: "),
        "expected the never-committed label/property key to render correctly through the active \
         transaction, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 4c, Story 4 (AC3, JSON/NDJSON): the same proof as
/// `begin_then_a_statement_referencing_a_brand_new_label_renders_correctly_before_commit`, but for
/// both machine formats -- a statement whose label/property key was never committed anywhere
/// renders correctly in JSON, then in NDJSON, while the transaction is still open, before any
/// `:commit`. This is the CLI-level, user-facing proof of the fix Story 4 completes in
/// `render_json_from_storage`/`render_ndjson_from_storage`.
#[test]
fn begin_then_a_statement_referencing_a_brand_new_label_renders_correctly_in_json_and_ndjson_before_commit(
) {
    let (path_authority, path) = empty_database_fixture("txn-brand-new-label-renders-json-ndjson");

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":begin\n\
          :format json\n\
          CREATE (p:BrandNewLabelJson {brandNewPropJson: 1}) RETURN p;\n\
          :format ndjson\n\
          CREATE (p:BrandNewLabelNdjson {brandNewPropNdjson: 2}) RETURN p;\n\
          :rollback\n",
    );

    assert!(output.status.success());
    let mut expected_stderr = expected_unbound_create_warning(
        "CREATE (p:BrandNewLabelJson {brandNewPropJson: 1}) RETURN p",
    );
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (p:BrandNewLabelNdjson {brandNewPropNdjson: 2}) RETURN p",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.contains("BrandNewLabelJson") && stdout.contains("brandNewPropJson"),
        "expected the never-committed label/property key to render correctly in JSON through the \
         active transaction, got: {stdout:?}"
    );
    assert!(
        stdout.contains("BrandNewLabelNdjson") && stdout.contains("brandNewPropNdjson"),
        "expected the never-committed label/property key to render correctly in NDJSON through the \
         active transaction, got: {stdout:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4d, Story 6: ordinary reads/writes moved to the outcome-aware facade --------

/// AC6: an ordinary write's own render and a follow-up read's render are both correct (and the
/// write durably commits, confirmed by both an in-session accumulating read AND a fresh read after
/// closing and reopening the database) through the new `Session::run_statement_controlled` routing,
/// across all three output formats. Each write `RETURN`s a distinct literal so its own render is
/// unambiguous and never confused with the following read's render. Each format phase adds one more
/// durable row, and the following format's read shows the accumulated total -- proving the write
/// from a PRIOR format phase survived, not just the read issued in the same phase. (This test
/// originally included a trailing DDL leg proving DDL stayed on the legacy rejecting route,
/// unaffected by this story's own Read/Write-only routing swap -- that leg was updated once already,
/// from `CREATE INDEX` to `DROP INDEX`, when Phase 6 Slice 4d Story 7 routed the former; Story 9
/// then routed the latter too, at which point no DDL verb remained on the legacy route for this leg
/// to exercise, so it was removed. `CREATE INDEX`/`DROP INDEX` routing has its own dedicated
/// coverage in Stories 7/9's own tests.)
#[test]
fn ordinary_reads_and_writes_render_identically_through_the_outcome_aware_facade_in_all_formats() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("s6-outcome-aware-matrix").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    const MARKER: &str = "S6OutcomeAwareMarker";
    let mut input = Vec::new();
    // --- Phase 1 (table, the default format): one write (with its own distinct RETURN literal),
    // one read. ---
    input.extend_from_slice(
        format!("CREATE (:{MARKER} {{name: 'Ada'}}) RETURN 'CommitOk' AS result;\n").as_bytes(),
    );
    input.extend_from_slice(format!("MATCH (n:{MARKER}) RETURN n.name;\n").as_bytes());
    // --- Phase 2 (json): a second write, then a read showing both rows. ---
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(
        format!("CREATE (:{MARKER} {{name: 'Bob'}}) RETURN 'WroteBob' AS result;\n").as_bytes(),
    );
    input.extend_from_slice(
        format!("MATCH (n:{MARKER}) RETURN n.name ORDER BY n.name;\n").as_bytes(),
    );
    // --- Phase 3 (ndjson): a third write, then a read showing all three rows. ---
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(
        format!("CREATE (:{MARKER} {{name: 'Carol'}}) RETURN 'WroteCarol' AS result;\n").as_bytes(),
    );
    input.extend_from_slice(
        format!("MATCH (n:{MARKER}) RETURN n.name ORDER BY n.name;\n").as_bytes(),
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    // Every statement in this run succeeds -- no failing statement (see this test's own doc comment
    // for why the DDL leg this run originally included was removed).
    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    // --- Phase 1 (table): the write's own render shows "CommitOk" (deliberately disjoint from
    // "Ada" -- a write literal containing "Ada" would make the read's own `contains("Ada")` check
    // below vacuously true even if the read rendered nothing); the read after it shows exactly one
    // row, "Ada". The `:format json` command text is INPUT, never echoed to stdout, so the table
    // segment's own end is found via the first JSON response's own `"kind":"rows"` tag instead. ---
    let json_boundary = stdout.find("\"kind\":\"rows\"").unwrap_or_else(|| {
        panic!("expected a JSON response to follow the table segment, got: {stdout:?}")
    });
    let table_segment = &stdout[..json_boundary];
    assert!(
        table_segment.contains("CommitOk"),
        "expected the write's own table render to show CommitOk, got: {table_segment:?}"
    );
    assert!(
        table_segment.contains("Ada")
            && !table_segment.contains("Bob")
            && !table_segment.contains("Carol"),
        "expected only Ada to be visible in the table-format segment, got: {table_segment:?}"
    );
    assert_eq!(
        table_segment.matches("Rows: 1").count(),
        2,
        "expected both the write's own render and the read's render to report one row each, got: \
         {table_segment:?}"
    );

    // --- Phase 2 (json): the write's own response shows "WroteBob"; the read after it shows both
    // "Ada" and "Bob". Both responses are `"kind":"rows"` lines, in dispatch order (write, then
    // read). ---
    let json_rows_lines: Vec<&str> = stdout
        .lines()
        .filter(|line| line.contains("\"kind\":\"rows\""))
        .collect();
    assert_eq!(
        json_rows_lines.len(),
        2,
        "expected exactly one write response and one read response in json format, got: {stdout:?}"
    );
    let decode_response = |line: &str| -> WireResponse {
        let start = line.find('{').unwrap_or(0);
        from_json(&line[start..]).expect("the :format json output must decode as a WireResponse")
    };
    match decode_response(json_rows_lines[0]).body {
        WireResponseBody::Rows { columns, rows, .. } => {
            assert_eq!(columns, vec!["result".to_string()]);
            assert_eq!(rows.len(), 1, "expected the write's own single RETURN row");
            match &rows[0][0] {
                WireCell::Str(s) => assert_eq!(s, "WroteBob"),
                other => panic!("expected a string cell, got {other:?}"),
            }
        }
        other => panic!("expected WireResponseBody::Rows for the write, got {other:?}"),
    }
    match decode_response(json_rows_lines[1]).body {
        WireResponseBody::Rows { columns, rows, .. } => {
            assert_eq!(columns, vec!["n.name".to_string()]);
            let names: Vec<String> = rows
                .iter()
                .map(|row| match &row[0] {
                    WireCell::Str(s) => s.clone(),
                    other => panic!("expected a string cell, got {other:?}"),
                })
                .collect();
            assert_eq!(
                names,
                vec!["Ada".to_string(), "Bob".to_string()],
                "expected the durably-committed first write plus the second, in order"
            );
        }
        other => panic!("expected WireResponseBody::Rows for the read, got {other:?}"),
    }

    // --- Phase 3 (ndjson): the write's own header/row/terminal show "WroteCarol"; the read after it
    // shows all three names. Records are collected in dispatch order (write, then read) -- the
    // `"kind":"header"`/`"row"`/`"terminal"` tags are NDJSON-specific and never appear in the table or
    // JSON phases' own output, so no phase boundary is needed to isolate them. ---
    let ndjson_records: Vec<WireNdjsonRecord> = stdout
        .lines()
        .filter(|line| {
            line.contains("\"kind\":\"header\"")
                || line.contains("\"kind\":\"row\"")
                || line.contains("\"kind\":\"terminal\"")
        })
        .map(|line| {
            let start = line.find('{').unwrap_or(0);
            from_json(&line[start..]).expect("each NDJSON record line must decode")
        })
        .collect();
    // The ndjson phase's own two record groups (write, then read) are exactly: header/row/terminal,
    // header/row/row/row/terminal -- 3 + 5 = 8 records, and nothing else can appear.
    assert_eq!(
        ndjson_records.len(),
        8,
        "expected exactly 8 NDJSON records (write: header/row/terminal, read: header/3 rows/terminal)"
    );
    match &ndjson_records[0] {
        WireNdjsonRecord::Header(header) => {
            assert_eq!(header.columns, vec!["result".to_string()])
        }
        other => panic!("expected the write's own Header, got {other:?}"),
    }
    match &ndjson_records[1] {
        WireNdjsonRecord::Row(row) => match &row.values[0] {
            WireCell::Str(s) => assert_eq!(s, "WroteCarol"),
            other => panic!("expected a string cell, got {other:?}"),
        },
        other => panic!("expected the write's own Row, got {other:?}"),
    }
    match &ndjson_records[3] {
        WireNdjsonRecord::Header(header) => {
            assert_eq!(header.columns, vec!["n.name".to_string()])
        }
        other => panic!("expected the read's own Header, got {other:?}"),
    }
    let ndjson_read_rows: Vec<String> = ndjson_records[4..7]
        .iter()
        .map(|record| match record {
            WireNdjsonRecord::Row(row) => match &row.values[0] {
                WireCell::Str(s) => s.clone(),
                other => panic!("expected a string cell, got {other:?}"),
            },
            other => panic!("expected a Row, got {other:?}"),
        })
        .collect();
    assert_eq!(
        ndjson_read_rows,
        vec!["Ada".to_string(), "Bob".to_string(), "Carol".to_string()],
        "expected all three durably-committed writes, in order, got: {stdout:?}"
    );

    // Durability, confirmed on a FRESH handle after closing and reopening the database (not merely
    // the same in-process session the writes ran in): all three rows are present.
    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    let after_reopen = reopened
        .session()
        .run(
            &format!("MATCH (n:{MARKER}) RETURN n.name ORDER BY n.name"),
            grax::params! {},
        )
        .unwrap();
    let reopened_names: Vec<String> = after_reopen
        .rows
        .iter()
        .map(|row| match &row[0] {
            grax::ResultCell::Value(grax::Value::Str(s)) => s.clone(),
            other => panic!("expected a string value, got {other:?}"),
        })
        .collect();
    assert_eq!(
        reopened_names,
        vec!["Ada".to_string(), "Bob".to_string(), "Carol".to_string()],
        "expected all three writes to survive closing and reopening the database"
    );
    drop(after_reopen);
    drop(reopened_owned);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4d, Story 7: idle CREATE INDEX routes and renders its BUILDING registration ----

/// AC1: a literal `CREATE INDEX ON :Label(prop)` at the idle shell returns and renders the durably
/// registered job id, index id, and generation, with state `BUILDING` (never `ONLINE`), in table,
/// JSON, and NDJSON formats. This is a process-level test (`run_grax_with_stdin` spawns a real child
/// `grax` process with its own `Database::open`, its own scheduler, and its own post-commit
/// scheduler wake -- normal, unrelated system behavior this test neither stops nor needs to stop).
/// The "no follow-up poll" half of this story's own contract is a structural property of the call
/// chain (`Session::run_statement_controlled` -> ... -> `execute_create_index`, one commit, one
/// returned record, one field copy, as a reading of that source shows); this
/// black-box test instruments no storage reads and so cannot itself distinguish "rendered from the
/// commit's own fields" from "rendered from a read-back" by watching output alone -- the proof is
/// the source trace, not anything this test's own timing could establish. What this test DOES prove,
/// directly: the real end-to-end render is correct in all three formats and durable. (This test
/// originally included a trailing `DROP INDEX` leg asserting it stayed on the legacy rejecting
/// route, unaffected by this story's own `CreateIndex`-only routing -- Phase 6 Slice 4d Story 9
/// later routes `DROP INDEX` through this same facade too, which removed that leg's own premise;
/// `DROP INDEX` gets its own dedicated coverage in Story 9's own test instead.)
#[test]
fn create_index_at_idle_renders_the_captured_building_registration() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("s7-create-index-idle").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    const LABEL1: &str = "S7DdlTableMarker";
    const LABEL2: &str = "S7DdlJsonMarker";
    const LABEL3: &str = "S7DdlNdjsonMarker";
    let mut input = Vec::new();
    // --- Phase 1 (table, the default format). ---
    input.extend_from_slice(format!("CREATE INDEX ON :{LABEL1}(email);\n").as_bytes());
    // --- Phase 2 (json). ---
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(format!("CREATE INDEX ON :{LABEL2}(email);\n").as_bytes());
    // --- Phase 3 (ndjson). ---
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(format!("CREATE INDEX ON :{LABEL3}(email);\n").as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    // All three CREATE INDEX statements succeed -- no failing statement in this run (Phase 6 Slice
    // 4d Story 9 later routes DROP INDEX through the same facade too, so this test no longer uses a
    // trailing DROP INDEX as an "unaffected by this story's own routing" leg -- that assumption
    // stopped holding the moment Story 9 landed; DROP INDEX gets its own dedicated coverage there).
    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    // --- Phase 1 (table): "Job <id>: index_id=<id> generation=<gen> state=BUILDING". The
    // `:format json` command text is INPUT, never echoed to stdout, so the table segment's own end
    // is found via the first JSON response's own `"kind":"ddl"` tag instead. ---
    let json_boundary = stdout.find("\"kind\":\"ddl\"").unwrap_or_else(|| {
        panic!("expected a JSON ddl response to follow the table segment, got: {stdout:?}")
    });
    let table_segment = &stdout[..json_boundary];
    assert!(
        table_segment.starts_with("Job ") && table_segment.contains("state=BUILDING"),
        "expected the table render to show a BUILDING registration, got: {table_segment:?}"
    );
    assert!(
        !table_segment.contains("ONLINE"),
        "must never claim the index is online, got: {table_segment:?}"
    );

    // --- Phases 2/3 (json, ndjson): each renders a single `"kind":"ddl"` line -- a Ddl registration
    // has no rows to stream, so NDJSON renders the identical single-line document JSON does. ---
    let ddl_lines: Vec<&str> = stdout
        .lines()
        .filter(|line| line.contains("\"kind\":\"ddl\""))
        .collect();
    assert_eq!(
        ddl_lines.len(),
        2,
        "expected exactly one json and one ndjson ddl response, got: {stdout:?}"
    );
    let mut seen_job_ids = std::collections::BTreeSet::new();
    for line in &ddl_lines {
        let start = line.find('{').unwrap_or(0);
        let decoded: WireResponse =
            from_json(&line[start..]).expect("each ddl response line must decode");
        match decoded.body {
            WireResponseBody::Ddl { job_id, state, .. } => {
                assert_eq!(
                    state,
                    grax_wire::WireIndexJobState::Building,
                    "expected WireIndexJobState::Building, got {state:?}"
                );
                seen_job_ids.insert(job_id);
            }
            other => panic!("expected WireResponseBody::Ddl, got {other:?}"),
        }
    }
    assert_eq!(
        seen_job_ids.len(),
        2,
        "expected two distinct job ids for the two json/ndjson CREATE INDEX statements, got: \
         {seen_job_ids:?}"
    );

    // Durability, confirmed on a FRESH handle after closing and reopening the database (not merely
    // the same in-process session): all three CREATE INDEX statements (table, json, ndjson) each
    // registered a durable catalog row. The catalog *count* is unaffected by whether the background
    // scheduler has advanced any job past Building, so this check needs no scheduler-stopping of its
    // own.
    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        reopened.indexes().unwrap().value().len(),
        3,
        "expected all three CREATE INDEX statements to have durably registered a catalog row"
    );
    drop(reopened_owned);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4d, Story 9: idle DROP INDEX routes and renders its DROPPING registration -----

/// AC2: a literal `DROP INDEX ON :Label(prop)` at the idle shell, following a `CREATE INDEX` on the
/// same label/property, returns and renders a durable job id DISTINCT from the create's own, with
/// state `DROPPING` (never `REMOVED`), with no wait for cleanup used to construct the output.
#[test]
fn drop_index_at_idle_renders_a_distinct_dropping_registration() {
    let (path_authority, path) = empty_database_fixture("s9-drop-index-idle");

    const LABEL: &str = "S9DdlCreateThenDropMarker";
    let mut input = Vec::new();
    input.extend_from_slice(format!("CREATE INDEX ON :{LABEL}(email);\n").as_bytes());
    input.extend_from_slice(format!("DROP INDEX ON :{LABEL}(email);\n").as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    // Each render is "Job <id>: index_id=<id> generation=<gen> state=<STATE>" on its own line
    // (table format's own one-line-per-statement convention).
    let lines: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Job ")).collect();
    assert_eq!(
        lines.len(),
        2,
        "expected exactly one CREATE render and one DROP render, got: {stdout:?}"
    );
    assert!(
        lines[0].contains("state=BUILDING"),
        "expected the create's own render to show BUILDING, got: {:?}",
        lines[0]
    );
    assert!(
        lines[1].contains("state=DROPPING"),
        "expected the drop's own render to show DROPPING, got: {:?}",
        lines[1]
    );
    assert!(
        !lines[1].contains("REMOVED"),
        "must never claim cleanup is removed, got: {:?}",
        lines[1]
    );

    // Extract each render's own job id ("Job <id>: ...") and confirm they're distinct.
    let job_id_of = |line: &str| -> u32 {
        line.strip_prefix("Job ")
            .and_then(|rest| rest.split(':').next())
            .and_then(|id| id.parse().ok())
            .unwrap_or_else(|| panic!("could not parse job id from line: {line:?}"))
    };
    let create_job_id = job_id_of(lines[0]);
    let drop_job_id = job_id_of(lines[1]);
    assert_ne!(
        create_job_id, drop_job_id,
        "the drop's own job id must be distinct from the create's"
    );

    // Durability, confirmed on a FRESH handle after closing and reopening the database: both job
    // rows exist under their own distinct ids -- no wait for cleanup. The reopened handle's own
    // background scheduler starts fresh and may legitimately race ahead of this read (dropping an
    // index over an empty database can complete near-instantly), so only the job ROW's continued
    // existence is asserted here -- never its specific state, which the scheduler is free to have
    // already advanced past `Dropping` by the time this read runs. The `DROPPING` claim itself was
    // already proven above, from the original render captured at dispatch time, directly from the
    // one commit's own returned fields -- not from this read.
    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    assert!(
        reopened
            .handle()
            .index_job(create_job_id)
            .unwrap()
            .value()
            .is_some(),
        "the create's own job row must be durable"
    );
    assert!(
        reopened
            .handle()
            .index_job(drop_job_id)
            .unwrap()
            .value()
            .is_some(),
        "the drop's own job row must be durable"
    );
    drop(reopened);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4d, Story 10: idle DDL failures never fabricate registration output ----------

/// AC4 (local-shell presentation portion): a duplicate `CREATE INDEX`, a `DROP INDEX` naming a
/// never-created index, and a syntactically malformed DDL statement, run through the real idle
/// `dispatch_line`/worker path, each produce NO registration line (no job id, no `BUILDING`, no
/// `DROPPING`) in stdout, and register no new durable job row. Story 4 already proved the underlying
/// facade-layer contract (`Err`, never `Ok(StatementOutcome::Ddl)`) in isolation; this proves the
/// CLI's own presentation layer built on top of it never fabricates a registration line for any of
/// these failures.
#[test]
fn ddl_failures_at_idle_never_fabricate_registration_output() {
    let (path_authority, path) = empty_database_fixture("s10-ddl-failure-no-fabrication");

    const LABEL: &str = "S10DdlDuplicateMarker";

    // --- Invocation 1 (control), its own separate process: a real, successful CREATE INDEX against
    // a fresh database, with nothing else in the run. Proves the test can actually detect a genuine
    // registration line, so the completely EMPTY stdout asserted for invocation 2 below is
    // meaningful, not vacuous -- and since the control runs in its OWN process, there is no
    // ambiguity about which statement could have produced any output in either invocation
    // (unlike a single combined run, where a fabricated line from a failing leg could not be
    // distinguished from the control's own genuine one just by counting/content-matching lines).
    let control_output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        format!("CREATE INDEX ON :{LABEL}(email);\n").as_bytes(),
    );
    assert!(control_output.status.success());
    assert_eq!(control_output.stderr, b"");
    let control_stdout =
        String::from_utf8(control_output.stdout).expect("stdout should be valid UTF-8");
    let control_lines: Vec<&str> = control_stdout.lines().collect();
    assert_eq!(
        control_lines.len(),
        1,
        "expected exactly one line from the control invocation, got: {control_stdout:?}"
    );
    assert!(
        control_lines[0].starts_with("Job 0:") && control_lines[0].contains("state=BUILDING"),
        "expected the control's own registration line for job 0, got: {:?}",
        control_lines[0]
    );

    // --- Invocation 2, a SEPARATE process, reopening the SAME database the control already
    // registered an index against: the three failure legs only, no successful statement at all. ---
    let mut failure_input = Vec::new();
    // Leg 1: a duplicate CREATE INDEX on the same label/property must fail.
    failure_input.extend_from_slice(format!("CREATE INDEX ON :{LABEL}(email);\n").as_bytes());
    // Leg 2: DROP INDEX naming a never-created index must fail.
    failure_input.extend_from_slice(b"DROP INDEX ON :S10DdlNeverCreatedMarker(x);\n");
    // Leg 3: syntactically malformed DDL (missing the ON keyword) must fail at parse time.
    failure_input.extend_from_slice(b"CREATE INDEX :S10DdlMalformedMarker(x);\n");

    let failure_output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &failure_input);

    // All three statements fail, so the overall exit status is non-success (matching this crate's
    // established "any failed statement fails the whole run" convention).
    assert!(!failure_output.status.success());
    assert_eq!(
        failure_output.stdout,
        b"",
        "no failing statement may render ANY stdout output, got: {:?}",
        String::from_utf8_lossy(&failure_output.stdout)
    );

    // Exactly one diagnostic per failing leg confirms all three actually ran and failed for their
    // own distinct reason -- not merely that the run's overall exit status was non-success (which
    // alone would not distinguish "all three legs ran and each failed" from "the shell aborted
    // after the first failure and the other two legs never dispatched at all").
    let failure_stderr =
        String::from_utf8(failure_output.stderr).expect("stderr should be valid UTF-8");
    let diagnostic_count = failure_stderr.matches("error: statement failed:").count();
    assert_eq!(
        diagnostic_count, 3,
        "expected exactly 3 distinct diagnostics (one per failing leg), got: {failure_stderr:?}"
    );
    assert!(
        failure_stderr
            .contains("error: statement failed: DDL execution failed: IndexAlreadyExists"),
        "expected the duplicate CREATE INDEX's own diagnostic, got: {failure_stderr:?}"
    );
    assert!(
        failure_stderr.contains("error: statement failed: DDL execution failed: IndexNotFound"),
        "expected the missing DROP INDEX's own diagnostic, got: {failure_stderr:?}"
    );
    assert!(
        failure_stderr.contains("error: statement failed: expected On but found Colon"),
        "expected the malformed DDL's own parse-error diagnostic, got: {failure_stderr:?}"
    );

    // Durability, confirmed on a FRESH handle after both invocations: only the control's own CREATE
    // INDEX registered a durable catalog/job row; none of the three failing legs registered
    // anything (job id 1 -- the next sequential id after the control's own 0 -- was never
    // allocated).
    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    assert_eq!(
        reopened.handle().indexes().unwrap().value().len(),
        1,
        "expected only the control's own CREATE INDEX to have durably registered a catalog row"
    );
    assert!(
        reopened.handle().index_job(1).unwrap().value().is_none(),
        "no second job (duplicate create, missing drop, or malformed DDL) may have been registered"
    );
    drop(reopened);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4d, Story 11: returned DDL ids feed directly into :index-job ------------------

/// AC3: the job id printed by an idle `CREATE INDEX`/`DROP INDEX` registration is immediately
/// accepted by `:index-job <id>`, and whatever state `:index-job` separately observes there is its
/// own later read -- never a rewrite of the original `BUILDING`/`DROPPING` registration output.
#[test]
fn ddl_registration_ids_feed_directly_into_index_job() {
    let (path_authority, path) = empty_database_fixture("s11-ddl-id-feeds-index-job");

    const LABEL: &str = "S11DdlIndexJobFeedMarker";

    // --- Invocation 1 (capture): register a CREATE then a DROP on the same label/property (Story
    // 9's own established two-statement setup), and extract each render's own printed job id. This
    // invocation's own stdout is the "original captured BUILDING/DROPPING output" AC3 refers to --
    // asserted here, before invocation 2 even runs, and never touched again. ---
    let mut capture_input = Vec::new();
    capture_input.extend_from_slice(format!("CREATE INDEX ON :{LABEL}(email);\n").as_bytes());
    capture_input.extend_from_slice(format!("DROP INDEX ON :{LABEL}(email);\n").as_bytes());

    let capture_output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &capture_input);
    assert!(capture_output.status.success());
    assert_eq!(capture_output.stderr, b"");

    let capture_stdout =
        String::from_utf8(capture_output.stdout).expect("stdout should be valid UTF-8");
    let capture_lines: Vec<&str> = capture_stdout
        .lines()
        .filter(|l| l.starts_with("Job "))
        .collect();
    assert_eq!(
        capture_lines.len(),
        2,
        "expected exactly one CREATE render and one DROP render, got: {capture_stdout:?}"
    );
    assert!(
        capture_lines[0].contains("state=BUILDING"),
        "expected the create's own render to show BUILDING, got: {:?}",
        capture_lines[0]
    );
    assert!(
        capture_lines[1].contains("state=DROPPING"),
        "expected the drop's own render to show DROPPING, got: {:?}",
        capture_lines[1]
    );

    let job_id_of = |line: &str| -> u32 {
        line.strip_prefix("Job ")
            .and_then(|rest| rest.split(':').next())
            .and_then(|id| id.parse().ok())
            .unwrap_or_else(|| panic!("could not parse job id from line: {line:?}"))
    };
    let create_job_id = job_id_of(capture_lines[0]);
    let drop_job_id = job_id_of(capture_lines[1]);
    assert_ne!(create_job_id, drop_job_id);

    // --- Invocation 2 (compose), reopening the same database: feed each extracted id into
    // `:index-job <id>` and confirm both are accepted. ---
    let compose_input = format!(":index-job {create_job_id}\n:index-job {drop_job_id}\n");
    let compose_output =
        run_grax_with_stdin(&["open", path.to_str().unwrap()], compose_input.as_bytes());
    assert!(compose_output.status.success());
    assert_eq!(compose_output.stderr, b"");

    let compose_stdout =
        String::from_utf8(compose_output.stdout).expect("stdout should be valid UTF-8");
    // `render_index_job`'s own line shape ("Job <id>: kind=... index_id=... generation=... label=...
    // property=... state=... progress=... error=...") is lexically distinguishable from
    // `render_ddl_registration`'s table format (no `kind=` token) -- so there is no ambiguity about
    // which command's own output is being read here.
    let index_job_lines: Vec<&str> = compose_stdout
        .lines()
        .filter(|l| l.starts_with("Job ") && l.contains("kind="))
        .collect();
    assert_eq!(
        index_job_lines.len(),
        2,
        "expected exactly one :index-job render per fed id, got: {compose_stdout:?}"
    );
    assert!(
        !compose_stdout.contains("no such job"),
        "both fed ids must be accepted, got: {compose_stdout:?}"
    );

    // Each :index-job render's own id/kind/label is internally consistent with the registration
    // that produced it. `state` is deliberately never asserted here -- the reopened
    // handle's own background scheduler may have legitimately advanced either job past whatever
    // transient state invocation 1 originally observed (the same scheduler-race hazard Story 9's own
    // plan documents), and AC3 itself frames this as "the separately observed durable state," not a
    // value this test is entitled to pin.
    let create_render = index_job_lines
        .iter()
        .find(|l| l.starts_with(&format!("Job {create_job_id}:")))
        .unwrap_or_else(|| panic!("no :index-job render for the create's own id {create_job_id}"));
    assert!(
        create_render.contains("kind=CREATE"),
        "expected the create job's own :index-job render to show kind=CREATE, got: {create_render:?}"
    );
    assert!(
        create_render.contains(&format!("label={LABEL:?}")),
        "expected the create job's own :index-job render to show the correct label, got: \
         {create_render:?}"
    );

    let drop_render = index_job_lines
        .iter()
        .find(|l| l.starts_with(&format!("Job {drop_job_id}:")))
        .unwrap_or_else(|| panic!("no :index-job render for the drop's own id {drop_job_id}"));
    assert!(
        drop_render.contains("kind=DROP"),
        "expected the drop job's own :index-job render to show kind=DROP, got: {drop_render:?}"
    );
    assert!(
        drop_render.contains(&format!("label={LABEL:?}")),
        "expected the drop job's own :index-job render to show the correct label, got: \
         {drop_render:?}"
    );

    // The original captured BUILDING/DROPPING output, asserted above from invocation 1's own stdout,
    // is unaffected by invocation 2 having run afterward -- it was a separate process's own already-
    // captured `Output` value, never re-read or mutated by anything that follows.
    assert!(capture_lines[0].contains("state=BUILDING"));
    assert!(capture_lines[1].contains("state=DROPPING"));

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4e, Story 1: :create-index sugar matches literal CREATE INDEX registration -----

/// AC1: a valid `:create-index Label property` and its literal `CREATE INDEX ON :Label(property)`
/// equivalent each return their own durable job id and initial `BUILDING` state through the identical
/// renderer -- proving the sugar reaches the same shared active-versus-idle statement dispatch literal
/// text already uses, not a native CLI index-registration branch of its own.
#[test]
fn create_index_sugar_matches_literal_create_index_registration() {
    let (path_authority, path) = empty_database_fixture("s1-create-index-sugar-parity");

    const SUGAR_LABEL: &str = "S1CreateIndexSugarMarker";
    const SUGAR_PROPERTY: &str = "email";
    const LITERAL_LABEL: &str = "S1CreateIndexLiteralMarker";
    const LITERAL_PROPERTY: &str = "handle";
    let mut input = Vec::new();
    input.extend_from_slice(format!(":create-index {SUGAR_LABEL} {SUGAR_PROPERTY}\n").as_bytes());
    input.extend_from_slice(
        format!("CREATE INDEX ON :{LITERAL_LABEL}({LITERAL_PROPERTY});\n").as_bytes(),
    );

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let job_lines: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Job ")).collect();
    assert_eq!(
        job_lines.len(),
        2,
        "expected exactly one registration line per statement (sugar, then literal), got: {stdout:?}"
    );

    // Parse "Job <id>: index_id=<id> generation=<gen> state=<STATE>" field-by-field -- not merely a
    // `state=BUILDING` substring -- so a regression that scrambled index_id/generation would be
    // caught, not just a wrong final state token.
    struct Registration {
        job_id: u32,
        index_id: u32,
        generation: u32,
        state: String,
    }
    fn parse_registration(line: &str) -> Registration {
        let rest = line
            .strip_prefix("Job ")
            .unwrap_or_else(|| panic!("not a Job line: {line:?}"));
        let (job_id, rest) = rest
            .split_once(": ")
            .unwrap_or_else(|| panic!("malformed registration line: {line:?}"));
        let mut fields = rest.split_whitespace();
        let index_id = fields
            .next()
            .and_then(|f| f.strip_prefix("index_id="))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("missing/bad index_id in line: {line:?}"));
        let generation = fields
            .next()
            .and_then(|f| f.strip_prefix("generation="))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("missing/bad generation in line: {line:?}"));
        let state = fields
            .next()
            .and_then(|f| f.strip_prefix("state="))
            .unwrap_or_else(|| panic!("missing state in line: {line:?}"))
            .to_string();
        Registration {
            job_id: job_id
                .parse()
                .unwrap_or_else(|_| panic!("bad job id in line: {line:?}")),
            index_id,
            generation,
            state,
        }
    }

    let sugar = parse_registration(job_lines[0]);
    let literal = parse_registration(job_lines[1]);

    assert_eq!(
        sugar.state, "BUILDING",
        "expected the sugar's own registration to show BUILDING, got: {:?}",
        job_lines[0]
    );
    assert_eq!(
        literal.state, "BUILDING",
        "expected the literal's own registration to show BUILDING, got: {:?}",
        job_lines[1]
    );
    assert_ne!(
        sugar.job_id, literal.job_id,
        "the sugar's own job id must be distinct from the literal's"
    );
    assert_ne!(
        sugar.index_id, literal.index_id,
        "the sugar's own index id must be distinct from the literal's (distinct targets)"
    );

    // Durability, confirmed on a FRESH handle: both the sugar-synthesized CREATE INDEX and the
    // literal CREATE INDEX each durably registered their own JOB row (not merely a catalog row),
    // under their own expected label/property -- proving the sugar's returned id genuinely belongs
    // to the target it named, not merely that two rows exist.
    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();

    let sugar_admin = reopened.handle().index_job(sugar.job_id).unwrap();
    let sugar_job = sugar_admin
        .value()
        .as_ref()
        .unwrap_or_else(|| panic!("the sugar's own job row must be durable"));
    assert_eq!(sugar_job.index_id, sugar.index_id);
    assert_eq!(sugar_job.generation, sugar.generation);
    assert_eq!(sugar_job.label, SUGAR_LABEL);
    assert_eq!(sugar_job.property, SUGAR_PROPERTY);

    let literal_admin = reopened.handle().index_job(literal.job_id).unwrap();
    let literal_job = literal_admin
        .value()
        .as_ref()
        .unwrap_or_else(|| panic!("the literal's own job row must be durable"));
    assert_eq!(literal_job.index_id, literal.index_id);
    assert_eq!(literal_job.generation, literal.generation);
    assert_eq!(literal_job.label, LITERAL_LABEL);
    assert_eq!(literal_job.property, LITERAL_PROPERTY);

    assert_eq!(
        reopened.handle().indexes().unwrap().value().len(),
        2,
        "expected both the sugar's own and the literal's own CREATE INDEX to have durably \
         registered a catalog row"
    );
    drop(sugar_admin);
    drop(literal_admin);
    drop(reopened);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4e, Story 2: :drop-index sugar matches literal DROP INDEX registration --------

/// AC2: a valid `:drop-index Label property` and its literal `DROP INDEX ON :Label(property)`
/// equivalent each return their own durable job id and initial `DROPPING` state through the identical
/// renderer -- proving the sugar reaches the same shared active-versus-idle statement dispatch Story 1
/// already wired `:create-index` through.
#[test]
fn drop_index_sugar_matches_literal_drop_index_registration() {
    let (path_authority, path) = empty_database_fixture("s2-drop-index-sugar-parity");

    const SUGAR_LABEL: &str = "S2DropIndexSugarMarker";
    const SUGAR_PROPERTY: &str = "email";
    const LITERAL_LABEL: &str = "S2DropIndexLiteralMarker";
    const LITERAL_PROPERTY: &str = "handle";

    let mut input = Vec::new();
    // Setup: one real index per target, created via :create-index sugar for one and a literal
    // CREATE INDEX for the other -- either is a legitimate, already-proven (Story 1) way to obtain a
    // real target for this story's own DROP-side proof.
    input.extend_from_slice(format!(":create-index {SUGAR_LABEL} {SUGAR_PROPERTY}\n").as_bytes());
    input.extend_from_slice(
        format!("CREATE INDEX ON :{LITERAL_LABEL}({LITERAL_PROPERTY});\n").as_bytes(),
    );
    // The drop legs under test: sugar drops the SUGAR target, literal drops the LITERAL target.
    input.extend_from_slice(format!(":drop-index {SUGAR_LABEL} {SUGAR_PROPERTY}\n").as_bytes());
    input.extend_from_slice(
        format!("DROP INDEX ON :{LITERAL_LABEL}({LITERAL_PROPERTY});\n").as_bytes(),
    );

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let job_lines: Vec<&str> = stdout.lines().filter(|l| l.starts_with("Job ")).collect();
    assert_eq!(
        job_lines.len(),
        4,
        "expected exactly one registration line per statement (2 creates, 2 drops), got: {stdout:?}"
    );

    // Field-by-field parse, mirroring Story 1's own established `Registration` shape.
    struct Registration {
        job_id: u32,
        index_id: u32,
        generation: u32,
        state: String,
    }
    fn parse_registration(line: &str) -> Registration {
        let rest = line
            .strip_prefix("Job ")
            .unwrap_or_else(|| panic!("not a Job line: {line:?}"));
        let (job_id, rest) = rest
            .split_once(": ")
            .unwrap_or_else(|| panic!("malformed registration line: {line:?}"));
        let mut fields = rest.split_whitespace();
        let index_id = fields
            .next()
            .and_then(|f| f.strip_prefix("index_id="))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("missing/bad index_id in line: {line:?}"));
        let generation = fields
            .next()
            .and_then(|f| f.strip_prefix("generation="))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("missing/bad generation in line: {line:?}"));
        let state = fields
            .next()
            .and_then(|f| f.strip_prefix("state="))
            .unwrap_or_else(|| panic!("missing state in line: {line:?}"))
            .to_string();
        Registration {
            job_id: job_id
                .parse()
                .unwrap_or_else(|_| panic!("bad job id in line: {line:?}")),
            index_id,
            generation,
            state,
        }
    }

    let sugar_create = parse_registration(job_lines[0]);
    let literal_create = parse_registration(job_lines[1]);
    let sugar_drop = parse_registration(job_lines[2]);
    let literal_drop = parse_registration(job_lines[3]);

    assert_eq!(
        sugar_drop.state, "DROPPING",
        "expected the sugar drop's own registration to show DROPPING, got: {:?}",
        job_lines[2]
    );
    assert_eq!(
        literal_drop.state, "DROPPING",
        "expected the literal drop's own registration to show DROPPING, got: {:?}",
        job_lines[3]
    );

    // Distinct job ids: each drop gets its own fresh job, never reusing or mutating its own create's.
    assert_ne!(sugar_drop.job_id, literal_drop.job_id);
    assert_ne!(sugar_drop.job_id, sugar_create.job_id);
    assert_ne!(literal_drop.job_id, literal_create.job_id);

    // Each drop's own index_id matches its OWN create's index_id -- proving it dropped the target it
    // named, not the other one.
    assert_eq!(
        sugar_drop.index_id, sugar_create.index_id,
        "the sugar drop must target the same index its own sugar create registered"
    );
    assert_eq!(
        literal_drop.index_id, literal_create.index_id,
        "the literal drop must target the same index its own literal create registered"
    );

    // Durability + ownership, confirmed on a FRESH handle: both drop jobs are durable, under their
    // own expected label/property -- not merely that a job row with that id exists.
    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();

    let sugar_drop_admin = reopened.handle().index_job(sugar_drop.job_id).unwrap();
    let sugar_drop_job = sugar_drop_admin
        .value()
        .as_ref()
        .unwrap_or_else(|| panic!("the sugar drop's own job row must be durable"));
    assert_eq!(sugar_drop_job.index_id, sugar_drop.index_id);
    assert_eq!(sugar_drop_job.generation, sugar_drop.generation);
    assert_eq!(sugar_drop_job.label, SUGAR_LABEL);
    assert_eq!(sugar_drop_job.property, SUGAR_PROPERTY);

    let literal_drop_admin = reopened.handle().index_job(literal_drop.job_id).unwrap();
    let literal_drop_job = literal_drop_admin
        .value()
        .as_ref()
        .unwrap_or_else(|| panic!("the literal drop's own job row must be durable"));
    assert_eq!(literal_drop_job.index_id, literal_drop.index_id);
    assert_eq!(literal_drop_job.generation, literal_drop.generation);
    assert_eq!(literal_drop_job.label, LITERAL_LABEL);
    assert_eq!(literal_drop_job.property, LITERAL_PROPERTY);

    drop(sugar_drop_admin);
    drop(literal_drop_admin);
    drop(reopened);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4e, Story 3: index sugar validation is pre-dispatch and transaction-safe -------

/// The negative-argument matrix Story 3 proves twice: once at the idle shell
/// (`index_sugar_rejects_invalid_arguments_before_dispatch`) and once, unchanged, inside an active
/// transaction (`invalid_index_sugar_inside_active_transaction_does_not_poison_it`) -- the division's
/// own AC5 text requires exercising "the matrix" (not a smaller sample) inside a transaction. Each
/// entry is `(command, argument text, expected diagnostic substring)`, covering `:create-index` in
/// full (missing argument, extra argument, malformed label, malformed property, reserved label,
/// reserved property, and two injection-shaped inputs -- one caught by arity before any identifier is
/// validated, one caught by `validate_identifier`'s own character-level gate) plus two confirming
/// cases proving `:drop-index` shares the identical validation rather than a re-implementation.
const INVALID_INDEX_SUGAR_CASES: &[(&str, &str, &str)] = &[
    ("create-index", "", "requires exactly two arguments"),
    (
        "create-index",
        "OnlyOneLabel",
        "requires exactly two arguments",
    ),
    (
        "create-index",
        "Label prop extra",
        "takes exactly two arguments",
    ),
    ("create-index", "1BadStart prop", "invalid label"),
    ("create-index", "Label 1BadStart", "invalid property"),
    ("create-index", "MATCH prop", "invalid label"),
    ("create-index", "Label WHERE", "invalid property"),
    // Injection-shaped, multi-token: an attempted second clause takes the arity error path before
    // `validate_identifier` ever runs on any single token.
    (
        "create-index",
        "Person email);DROP INDEX ON :X(y",
        "takes exactly two arguments",
    ),
    // Injection-shaped, single-token: statement-breaking characters smuggled into one token are
    // rejected by `validate_identifier`'s own character-level gate, not by arity.
    ("create-index", "Person email);--", "invalid property"),
    // Confirming cases: :drop-index shares the identical validation.
    (
        "drop-index",
        "OnlyOneLabel",
        "requires exactly two arguments",
    ),
    ("drop-index", "MATCH prop", "invalid label"),
];

/// Assert `stderr` contains exactly one diagnostic per [`INVALID_INDEX_SUGAR_CASES`] entry, in
/// order, each starting with its own command's `"error: :{command} "` prefix and containing its own
/// expected substring -- shared by both this story's tests (the idle-shell run and the
/// active-transaction run), so the two never drift on what "correctly rejected" means.
fn assert_invalid_index_sugar_diagnostics(stderr: &str) {
    let stderr_lines: Vec<&str> = stderr.lines().collect();
    assert_eq!(
        stderr_lines.len(),
        INVALID_INDEX_SUGAR_CASES.len(),
        "expected exactly one diagnostic per invalid case, got: {stderr:?}"
    );
    for ((command, arg, expected_substring), line) in
        INVALID_INDEX_SUGAR_CASES.iter().zip(stderr_lines.iter())
    {
        assert!(
            line.starts_with(&format!("error: :{command} ")),
            "expected the diagnostic for :{command} {arg:?} to start with its own command prefix, \
             got: {line:?}"
        );
        assert!(
            line.contains(expected_substring),
            "expected the diagnostic for :{command} {arg:?} to mention {expected_substring:?}, got: \
             {line:?}"
        );
    }
}

/// AC5: missing, extra, malformed, or reserved identifiers passed to `:create-index`/`:drop-index`
/// produce actionable usage failures that distinguish an arity failure from an identifier-specific
/// one, dispatch no statement, and create no durable job -- proven in full for `:create-index`, with
/// two confirming cases proving `:drop-index` shares the identical validation rather than a
/// re-implementation of its own.
#[test]
fn index_sugar_rejects_invalid_arguments_before_dispatch() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("s3-index-sugar-invalid-args").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let mut input = Vec::new();
    for (command, arg, _) in INVALID_INDEX_SUGAR_CASES {
        if arg.is_empty() {
            input.extend_from_slice(format!(":{command}\n").as_bytes());
        } else {
            input.extend_from_slice(format!(":{command} {arg}\n").as_bytes());
        }
    }

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    assert_eq!(
        output.stdout,
        b"",
        "no invalid sugar invocation may render ANY stdout output, got: {:?}",
        String::from_utf8_lossy(&output.stdout)
    );

    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    assert_invalid_index_sugar_diagnostics(&stderr);

    // Durable confirmation on a FRESH handle: none of the invalid invocations allocated any job or
    // registered any index -- not merely that their own stdout/stderr looked clean.
    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        reopened.indexes().unwrap().value().len(),
        0,
        "no invalid sugar invocation may have registered a durable catalog row"
    );
    assert!(
        reopened.index_job(0).unwrap().value().is_none(),
        "no invalid sugar invocation may have allocated a durable job (job id 0 -- the very first \
         sequential id -- was never allocated)"
    );
    drop(reopened_owned);

    path_authority.checked_cleanup().unwrap();
}

/// AC5: the SAME complete negative matrix [`INVALID_INDEX_SUGAR_CASES`] proven at the idle shell
/// above, run unchanged inside an active `:begin` block, is a pre-dispatch usage failure for every
/// one of its cases -- none of them poisons the transaction (unlike a genuine execution-boundary
/// error, which 4c's own already-landed regression tests prove DOES poison it), dispatches no
/// statement, or creates a job. A subsequent ordinary write inside the SAME still-open transaction
/// succeeds and commits normally, and reopening confirms the write persisted while no index job was
/// ever allocated.
#[test]
fn invalid_index_sugar_inside_active_transaction_does_not_poison_it() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("s3-index-sugar-invalid-in-txn").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let mut input = Vec::new();
    input.extend_from_slice(b":begin\n");
    for (command, arg, _) in INVALID_INDEX_SUGAR_CASES {
        if arg.is_empty() {
            input.extend_from_slice(format!(":{command}\n").as_bytes());
        } else {
            input.extend_from_slice(format!(":{command} {arg}\n").as_bytes());
        }
    }
    input.extend_from_slice(b"CREATE (p:S3TxnSafeMarker {ok: true}) RETURN p;\n:commit\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).expect("stderr should be valid UTF-8");
    let warning = String::from_utf8(expected_unbound_create_warning(
        "CREATE (p:S3TxnSafeMarker {ok: true}) RETURN p",
    ))
    .expect("warning should be valid UTF-8");
    assert!(
        stderr.ends_with(&warning),
        "expected the ordinary write's own diagnostic to follow the whole invalid-sugar matrix, \
         got: {stderr:?}"
    );
    assert_invalid_index_sugar_diagnostics(&stderr[..stderr.len() - warning.len()]);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        stdout.starts_with("p\n(:S3TxnSafeMarker {ok:true})\n\nRows: 1 | Elapsed: "),
        "expected the ordinary write after the whole invalid-sugar matrix to have succeeded, proving \
         the transaction was never poisoned, got: {stdout:?}"
    );

    // :commit itself must have succeeded (a poisoned transaction would instead fail :commit and
    // leave no row here) -- mirroring 4c's own established "poisoned block" regression test pattern
    // of a follow-up CLI reopen with a MATCH.
    let reopened_cli = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b"MATCH (p:S3TxnSafeMarker) RETURN p;\n",
    );
    assert!(reopened_cli.status.success());
    assert_eq!(reopened_cli.stderr, b"");
    let reopened_stdout =
        String::from_utf8(reopened_cli.stdout).expect("stdout should be valid UTF-8");
    assert!(
        reopened_stdout.starts_with("p\n(:S3TxnSafeMarker {ok:true})\n\nRows: 1 | Elapsed: "),
        "expected the :commit to have durably persisted the write, got: {reopened_stdout:?}"
    );

    // Durable confirmation, via a raw handle, that none of the invalid-sugar matrix's own invocations
    // ever allocated an index job.
    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert!(
        reopened.index_job(0).unwrap().value().is_none(),
        "no invalid sugar invocation inside the transaction may have allocated a durable job"
    );
    assert_eq!(
        reopened.indexes().unwrap().value().len(),
        0,
        "no invalid sugar invocation inside the transaction may have registered a catalog row"
    );
    drop(reopened_owned);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4e, Story 4: valid sugar locked to authoritative in-transaction DDL rejection ---

/// AC4: valid `:create-index` text inside an active block reaches the SAME `WriteTxn`-based rejection
/// literal `CREATE INDEX` already receives (4d Story 12) -- the CLI's own meta-command layer performs
/// no transaction-state check of its own; only the shared dispatch's existing `txn.as_mut()` branch
/// decides routing. Rejected with the exact `DdlRequiresAutoCommit` diagnostic, no job id, no durable
/// job row, and poisons the block under the same rollback-only rule any other execution-boundary
/// failure obeys.
#[test]
fn begin_then_create_index_sugar_reports_ddl_requires_autocommit_and_poisons_the_block() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-create-index-sugar-rejected").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    let output = run_grax_with_stdin(
        &["open", path.to_str().unwrap()],
        b":indexes\n:begin\n:create-index Person name\nRETURN 2;\n:rollback\n:indexes\n",
    );

    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: index DDL requires auto-commit (no WriteTxn); use execute_ddl\n\
          error: statement failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n"
    );
    assert!(
        !output.stdout.windows(3).any(|w| w == b"Job"),
        "a rejected sugar DDL must never render a Job listing (no id is ever allocated for it), \
         got: {:?}",
        String::from_utf8_lossy(&output.stdout)
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert_eq!(
        stdout, "Indexes (0):\nIndexes (0):\n",
        "expected both the pre-:begin baseline and the post-:rollback listing to show zero \
         indexes -- the rejected :create-index sugar must create no durable index/job row, got: \
         {stdout:?}"
    );

    // Durable confirmation on a FRESH handle: the rejected sugar never allocated a job (job id 0 --
    // the very first sequential id on this fresh database -- was never allocated).
    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert!(
        reopened.index_job(0).unwrap().value().is_none(),
        "the rejected in-transaction :create-index sugar must never have allocated a job"
    );
    drop(reopened_owned);

    path_authority.checked_cleanup().unwrap();
}

/// AC4: valid `:drop-index` text inside an active block reaches the same `WriteTxn`-based rejection
/// literal `DROP INDEX` already receives (4d Story 12), and leaves a real, pre-existing index
/// completely unaltered: identical identity (`index_id`/`generation`/`label`/`property`) before and
/// after, never transitioned toward `DROPPING`.
#[test]
fn begin_then_drop_index_sugar_reports_ddl_requires_autocommit_and_poisons_the_block() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("txn-drop-index-sugar-rejected").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db_owned = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    drop(db_owned);

    const LABEL: &str = "S4DdlTxnSugarDropRejectedMarker";
    let mut input = Vec::new();
    // A real, successfully-committed CREATE first -- a drop needs a target. Uses :create-index sugar
    // itself (Story 1 already proved it renders identically to literal CREATE INDEX).
    input.extend_from_slice(format!(":create-index {LABEL} email\n").as_bytes());
    input.extend_from_slice(b":indexes\n:begin\n");
    input.extend_from_slice(format!(":drop-index {LABEL} email\n").as_bytes());
    input.extend_from_slice(b"RETURN 2;\n:rollback\n:indexes\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(!output.status.success());
    assert_eq!(
        output.stderr,
        b"error: statement failed: index DDL requires auto-commit (no WriteTxn); use execute_ddl\n\
          error: statement failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    let lines: Vec<&str> = stdout.lines().collect();

    // The real setup CREATE's own registration is the only "Job " line anywhere in this run -- the
    // rejected in-transaction :drop-index sugar must never render a second one.
    let job_lines: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|l| l.starts_with("Job "))
        .collect();
    assert_eq!(
        job_lines.len(),
        1,
        "expected exactly one Job registration line (the real setup :create-index's own), got: \
         {stdout:?}"
    );
    assert!(
        job_lines[0].starts_with("Job 0:") && job_lines[0].contains("state=BUILDING"),
        "expected the real setup :create-index's own registration line, got: {:?}",
        job_lines[0]
    );

    // The two `:indexes` snapshots -- "before" (right after the real create, pre-:begin) and "after"
    // (post-:rollback) -- each contribute exactly one index descriptor line.
    let indexes_lines: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|l| l.trim_start().starts_with("label="))
        .collect();
    assert_eq!(
        indexes_lines.len(),
        2,
        "expected exactly one index descriptor line per :indexes call (2 calls), got: {stdout:?}"
    );

    // Same identity (index_id/generation/label/property) both before and after: the rejected
    // in-transaction :drop-index sugar created no second index and did not replace this one. `state`
    // is deliberately not required to be identical between the two snapshots -- the background
    // scheduler may legitimately advance Building -> Online independently -- but the "after" state
    // must never be DROPPING, the one observable signal a real drop registration would produce.
    fn identity_of(line: &str) -> &str {
        line.split(" state=").next().unwrap()
    }
    assert_eq!(
        identity_of(indexes_lines[0]),
        identity_of(indexes_lines[1]),
        "expected the same single index (identical label/property/index_id/generation) before and \
         after the rejected in-transaction :drop-index sugar, got: {stdout:?}"
    );
    assert!(
        !indexes_lines[1].contains("state=DROPPING"),
        "the rejected in-transaction :drop-index sugar must never transition the pre-existing index \
         toward DROPPING, got: {:?}",
        indexes_lines[1]
    );

    // Durable confirmation on a FRESH handle: only the real setup :create-index (job id 0) exists;
    // the rejected :drop-index sugar never allocated a second job (id 1, the next sequential id).
    let reopened_owned =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        reopened.indexes().unwrap().value().len(),
        1,
        "expected only the real setup :create-index to have durably registered a catalog row"
    );
    assert!(
        reopened.index_job(1).unwrap().value().is_none(),
        "the rejected in-transaction :drop-index sugar must never have allocated a second job"
    );
    drop(reopened_owned);

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4e, Story 5: sugar registration ids feed directly into :index-job -------------

/// AC3: a `:create-index`/`:drop-index` sugar registration's own render never claims population or
/// reclamation is complete (no `ONLINE`/`REMOVED` anywhere in it), and the exact job id it prints is
/// immediately accepted by `:index-job` -- a separate later observation whose own state is never a
/// rewrite of the original registration output. Mirrors 4d Story 11's own established two-invocation
/// composition proof for literal DDL, with sugar as the input.
#[test]
fn sugar_registration_ids_feed_directly_into_index_job() {
    let (path_authority, path) = empty_database_fixture("s5-sugar-id-feeds-index-job");

    const LABEL: &str = "S5SugarIndexJobFeedMarker";
    const PROPERTY: &str = "email";

    // --- Invocation 1 (capture): sugar create then sugar drop on the same target, alone in their own
    // process. This invocation's own stdout is the "original captured BUILDING/DROPPING output" --
    // asserted here, before invocation 2 even runs, and never touched again. ---
    let mut capture_input = Vec::new();
    capture_input.extend_from_slice(format!(":create-index {LABEL} {PROPERTY}\n").as_bytes());
    capture_input.extend_from_slice(format!(":drop-index {LABEL} {PROPERTY}\n").as_bytes());

    let capture_output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &capture_input);
    assert!(capture_output.status.success());
    assert_eq!(capture_output.stderr, b"");

    let capture_stdout =
        String::from_utf8(capture_output.stdout).expect("stdout should be valid UTF-8");
    let capture_lines: Vec<&str> = capture_stdout
        .lines()
        .filter(|l| l.starts_with("Job "))
        .collect();
    assert_eq!(
        capture_lines.len(),
        2,
        "expected exactly one create render and one drop render, got: {capture_stdout:?}"
    );
    assert!(
        capture_lines[0].contains("state=BUILDING"),
        "expected the sugar create's own render to show BUILDING, got: {:?}",
        capture_lines[0]
    );
    assert!(
        capture_lines[1].contains("state=DROPPING"),
        "expected the sugar drop's own render to show DROPPING, got: {:?}",
        capture_lines[1]
    );
    // Neither line -- nor anywhere else in this invocation's own stdout -- claims population or
    // reclamation is complete.
    assert!(
        !capture_stdout.contains("ONLINE"),
        "a sugar registration must never claim ONLINE, got: {capture_stdout:?}"
    );
    assert!(
        !capture_stdout.contains("REMOVED"),
        "a sugar registration must never claim REMOVED, got: {capture_stdout:?}"
    );

    let job_id_of = |line: &str| -> u32 {
        line.strip_prefix("Job ")
            .and_then(|rest| rest.split(':').next())
            .and_then(|id| id.parse().ok())
            .unwrap_or_else(|| panic!("could not parse job id from line: {line:?}"))
    };
    let create_job_id = job_id_of(capture_lines[0]);
    let drop_job_id = job_id_of(capture_lines[1]);
    assert_ne!(create_job_id, drop_job_id);

    // --- Invocation 2 (compose), reopening the same database: feed each extracted id into
    // `:index-job <id>` and confirm both are accepted. ---
    let compose_input = format!(":index-job {create_job_id}\n:index-job {drop_job_id}\n");
    let compose_output =
        run_grax_with_stdin(&["open", path.to_str().unwrap()], compose_input.as_bytes());
    assert!(compose_output.status.success());
    assert_eq!(compose_output.stderr, b"");

    let compose_stdout =
        String::from_utf8(compose_output.stdout).expect("stdout should be valid UTF-8");
    // `render_index_job`'s own line shape ("Job <id>: kind=... index_id=... generation=... label=...
    // property=... state=... progress=... error=...") is lexically distinguishable from
    // `render_ddl_registration`'s table format (no `kind=` token).
    let index_job_lines: Vec<&str> = compose_stdout
        .lines()
        .filter(|l| l.starts_with("Job ") && l.contains("kind="))
        .collect();
    assert_eq!(
        index_job_lines.len(),
        2,
        "expected exactly one :index-job render per fed id, got: {compose_stdout:?}"
    );
    assert!(
        !compose_stdout.contains("no such job"),
        "both fed ids must be accepted, got: {compose_stdout:?}"
    );

    // Each :index-job render's own id/kind/label is internally consistent with the registration
    // that produced it. `state` is deliberately never asserted here -- the reopened handle's own
    // background scheduler may have legitimately advanced either job past whatever transient state
    // invocation 1 originally observed.
    let create_render = index_job_lines
        .iter()
        .find(|l| l.starts_with(&format!("Job {create_job_id}:")))
        .unwrap_or_else(|| panic!("no :index-job render for the create's own id {create_job_id}"));
    assert!(
        create_render.contains("kind=CREATE"),
        "expected the create job's own :index-job render to show kind=CREATE, got: {create_render:?}"
    );
    assert!(
        create_render.contains(&format!("label={LABEL:?}")),
        "expected the create job's own :index-job render to show the correct label, got: \
         {create_render:?}"
    );

    let drop_render = index_job_lines
        .iter()
        .find(|l| l.starts_with(&format!("Job {drop_job_id}:")))
        .unwrap_or_else(|| panic!("no :index-job render for the drop's own id {drop_job_id}"));
    assert!(
        drop_render.contains("kind=DROP"),
        "expected the drop job's own :index-job render to show kind=DROP, got: {drop_render:?}"
    );
    assert!(
        drop_render.contains(&format!("label={LABEL:?}")),
        "expected the drop job's own :index-job render to show the correct label, got: \
         {drop_render:?}"
    );

    // The original captured BUILDING/DROPPING output, asserted above from invocation 1's own stdout,
    // is unaffected by invocation 2 having run afterward -- it was a separate process's own already-
    // captured `Output` value, never re-read or mutated by anything that follows.
    assert!(capture_lines[0].contains("state=BUILDING"));
    assert!(capture_lines[1].contains("state=DROPPING"));

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4e, Story 6: literal/sugar parity in table, JSON, and NDJSON -------------------

/// AC6 (format-parity portion): a `:create-index` registration renders the identical shape a literal
/// `CREATE INDEX` registration already renders, in table, JSON, and NDJSON -- since format selection
/// is decided entirely by `run_controlled_and_render`'s own `FormatSelection` match, unaffected by
/// whether the statement text was typed literally or synthesized from sugar. Mirrors 4d Story 7's own
/// established per-format structure.
#[test]
fn literal_and_sugar_create_index_registrations_have_identical_shape_across_formats() {
    let (path_authority, path) = empty_database_fixture("s6-create-index-format-parity");

    const TABLE_LITERAL: &str = "S6CreateTableLiteralMarker";
    const TABLE_SUGAR: &str = "S6CreateTableSugarMarker";
    const JSON_LITERAL: &str = "S6CreateJsonLiteralMarker";
    const JSON_SUGAR: &str = "S6CreateJsonSugarMarker";
    const NDJSON_LITERAL: &str = "S6CreateNdjsonLiteralMarker";
    const NDJSON_SUGAR: &str = "S6CreateNdjsonSugarMarker";

    let mut input = Vec::new();
    // --- Phase 1 (table, the default format): one literal, one sugar. ---
    input.extend_from_slice(format!("CREATE INDEX ON :{TABLE_LITERAL}(email);\n").as_bytes());
    input.extend_from_slice(format!(":create-index {TABLE_SUGAR} email\n").as_bytes());
    // --- Phase 2 (json): one literal, one sugar. ---
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(format!("CREATE INDEX ON :{JSON_LITERAL}(email);\n").as_bytes());
    input.extend_from_slice(format!(":create-index {JSON_SUGAR} email\n").as_bytes());
    // --- Phase 3 (ndjson): one literal, one sugar. ---
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(format!("CREATE INDEX ON :{NDJSON_LITERAL}(email);\n").as_bytes());
    input.extend_from_slice(format!(":create-index {NDJSON_SUGAR} email\n").as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    // --- Phase 1 (table): both the literal's and the sugar's own render show BUILDING. The
    // `:format json` command text is INPUT, never echoed to stdout, so the table segment's own end
    // is found via the first JSON response's own `"kind":"ddl"` tag instead. ---
    let json_boundary = stdout.find("\"kind\":\"ddl\"").unwrap_or_else(|| {
        panic!("expected a JSON ddl response to follow the table segment, got: {stdout:?}")
    });
    let table_segment = &stdout[..json_boundary];
    let table_job_lines: Vec<&str> = table_segment
        .lines()
        .filter(|l| l.starts_with("Job "))
        .collect();
    assert_eq!(
        table_job_lines.len(),
        2,
        "expected one literal and one sugar table render, got: {table_segment:?}"
    );
    assert!(
        table_job_lines[0].contains("state=BUILDING")
            && table_job_lines[1].contains("state=BUILDING"),
        "expected both the literal's and the sugar's own table render to show BUILDING, got: \
         {table_job_lines:?}"
    );

    let job_id_of = |line: &str| -> u32 {
        line.strip_prefix("Job ")
            .and_then(|rest| rest.split(':').next())
            .and_then(|id| id.parse().ok())
            .unwrap_or_else(|| panic!("could not parse job id from line: {line:?}"))
    };

    // --- Phases 2/3 (json, ndjson): each renders a single `"kind":"ddl"` line, in dispatch order
    // (json literal, json sugar, ndjson literal, ndjson sugar) -- NDJSON renders the identical
    // single-line document JSON does (an already-established 4d fact, not re-derived here).
    let ddl_lines: Vec<&str> = stdout
        .lines()
        .filter(|line| line.contains("\"kind\":\"ddl\""))
        .collect();
    assert_eq!(
        ddl_lines.len(),
        4,
        "expected 2 json + 2 ndjson ddl responses (literal, sugar each), got: {stdout:?}"
    );
    let decode = |line: &str| -> WireResponse {
        let start = line.find('{').unwrap_or(0);
        from_json(&line[start..]).expect("each ddl response line must decode")
    };
    let mut seen_job_ids = std::collections::BTreeSet::new();
    seen_job_ids.insert(job_id_of(table_job_lines[0]));
    seen_job_ids.insert(job_id_of(table_job_lines[1]));
    for (line, label) in ddl_lines.iter().zip(
        [
            "json literal",
            "json sugar",
            "ndjson literal",
            "ndjson sugar",
        ]
        .iter(),
    ) {
        match decode(line).body {
            WireResponseBody::Ddl { job_id, state, .. } => {
                assert_eq!(
                    state,
                    grax_wire::WireIndexJobState::Building,
                    "expected WireIndexJobState::Building for {label}, got {state:?}"
                );
                seen_job_ids.insert(job_id);
            }
            other => panic!("expected WireResponseBody::Ddl for {label}, got {other:?}"),
        }
    }
    assert_eq!(
        seen_job_ids.len(),
        6,
        "expected six distinct job ids across all six registrations, got: {seen_job_ids:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// AC6 (format-parity portion): a `:drop-index` registration renders the identical shape a literal
/// `DROP INDEX` registration already renders, in table, JSON, and NDJSON. Mirrors 3.2's own structure
/// exactly (4d Story 7's established per-format technique), with a real target per format/verb
/// pairing registered first (a drop needs a target).
#[test]
fn literal_and_sugar_drop_index_registrations_have_identical_shape_across_formats() {
    let (path_authority, path) = empty_database_fixture("s6-drop-index-format-parity");

    const TABLE_LITERAL: &str = "S6DropTableLiteralMarker";
    const TABLE_SUGAR: &str = "S6DropTableSugarMarker";
    const JSON_LITERAL: &str = "S6DropJsonLiteralMarker";
    const JSON_SUGAR: &str = "S6DropJsonSugarMarker";
    const NDJSON_LITERAL: &str = "S6DropNdjsonLiteralMarker";
    const NDJSON_SUGAR: &str = "S6DropNdjsonSugarMarker";
    const TARGETS: &[&str] = &[
        TABLE_LITERAL,
        TABLE_SUGAR,
        JSON_LITERAL,
        JSON_SUGAR,
        NDJSON_LITERAL,
        NDJSON_SUGAR,
    ];

    let mut input = Vec::new();
    // Setup: register all six targets first (plain literal CREATE, table format -- not itself part
    // of this story's own parity claim).
    for label in TARGETS {
        input.extend_from_slice(format!("CREATE INDEX ON :{label}(email);\n").as_bytes());
    }
    // --- Phase 1 (table, the default format): drop the table-format pair, literal then sugar. ---
    input.extend_from_slice(format!("DROP INDEX ON :{TABLE_LITERAL}(email);\n").as_bytes());
    input.extend_from_slice(format!(":drop-index {TABLE_SUGAR} email\n").as_bytes());
    // --- Phase 2 (json): drop the json-format pair. ---
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(format!("DROP INDEX ON :{JSON_LITERAL}(email);\n").as_bytes());
    input.extend_from_slice(format!(":drop-index {JSON_SUGAR} email\n").as_bytes());
    // --- Phase 3 (ndjson): drop the ndjson-format pair. ---
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(format!("DROP INDEX ON :{NDJSON_LITERAL}(email);\n").as_bytes());
    input.extend_from_slice(format!(":drop-index {NDJSON_SUGAR} email\n").as_bytes());

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    assert!(output.status.success());
    assert_eq!(output.stderr, b"");

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    let json_boundary = stdout.find("\"kind\":\"ddl\"").unwrap_or_else(|| {
        panic!("expected a JSON ddl response to follow the table segment, got: {stdout:?}")
    });
    let table_segment = &stdout[..json_boundary];
    let table_job_lines: Vec<&str> = table_segment
        .lines()
        .filter(|l| l.starts_with("Job "))
        .collect();
    // The 6 setup creates (BUILDING) come first, then the table-format drop pair (DROPPING).
    assert_eq!(
        table_job_lines.len(),
        8,
        "expected 6 setup creates plus 2 table-format drops, got: {table_segment:?}"
    );
    let table_drop_literal = table_job_lines[6];
    let table_drop_sugar = table_job_lines[7];
    assert!(
        table_drop_literal.contains("state=DROPPING")
            && table_drop_sugar.contains("state=DROPPING"),
        "expected both the literal's and the sugar's own table drop render to show DROPPING, got: \
         {table_drop_literal:?}, {table_drop_sugar:?}"
    );

    let ddl_lines: Vec<&str> = stdout
        .lines()
        .filter(|line| line.contains("\"kind\":\"ddl\""))
        .collect();
    assert_eq!(
        ddl_lines.len(),
        4,
        "expected 2 json + 2 ndjson ddl drop responses (literal, sugar each), got: {stdout:?}"
    );
    let decode = |line: &str| -> WireResponse {
        let start = line.find('{').unwrap_or(0);
        from_json(&line[start..]).expect("each ddl response line must decode")
    };
    for (line, label) in ddl_lines.iter().zip(
        [
            "json literal",
            "json sugar",
            "ndjson literal",
            "ndjson sugar",
        ]
        .iter(),
    ) {
        match decode(line).body {
            WireResponseBody::Ddl { state, .. } => {
                assert_eq!(
                    state,
                    grax_wire::WireIndexJobState::Dropping,
                    "expected WireIndexJobState::Dropping for {label}, got {state:?}"
                );
            }
            other => panic!("expected WireResponseBody::Ddl for {label}, got {other:?}"),
        }
    }

    path_authority.checked_cleanup().unwrap();
}

// ---- Phase 6 Slice 4e, Story 7: shell recovery after recoverable sugar failures --------------------

/// AC6 (recoverability portion): after each of the three shapes a recoverable sugar failure can take
/// -- an idle pre-dispatch usage rejection (Story 3), an idle engine-level rejection (the
/// `IndexAlreadyExists` category 4d Story 10 already established for literal DDL), and an
/// active-transaction execution-boundary rejection (Story 4's own `DdlRequiresAutoCommit`, requiring
/// `:rollback`) -- the shell keeps working: a subsequent statement executes and renders correctly in
/// whatever format was selected at the time.
#[test]
fn shell_remains_usable_after_recoverable_sugar_failures_in_every_selected_format() {
    let (path_authority, path) = empty_database_fixture("s7-sugar-failure-recovery");

    const EXISTING_LABEL: &str = "S7SugarRecoveryExistingMarker";
    const EXISTING_PROPERTY: &str = "email";

    let mut input = Vec::new();
    // Setup: a real target for Leg 2's own duplicate-create and Leg 3's own drop.
    input.extend_from_slice(
        format!(":create-index {EXISTING_LABEL} {EXISTING_PROPERTY}\n").as_bytes(),
    );

    // --- Leg 1 (idle, pre-dispatch usage failure), under :format json. ---
    input.extend_from_slice(b":format json\n");
    input.extend_from_slice(b":create-index MATCH prop\n");
    input.extend_from_slice(b"RETURN 'Leg1Recovered' AS result;\n");

    // --- Leg 2 (idle, engine-level failure: duplicate create), under :format ndjson. ---
    input.extend_from_slice(b":format ndjson\n");
    input.extend_from_slice(
        format!(":create-index {EXISTING_LABEL} {EXISTING_PROPERTY}\n").as_bytes(),
    );
    input.extend_from_slice(b"RETURN 'Leg2Recovered' AS result;\n");

    // --- Leg 3 (active-transaction execution-boundary failure), format unchanged (ndjson): a valid
    // drop is dispatched and rejected with DdlRequiresAutoCommit, poisoning the block; :rollback
    // recovers it. ---
    input.extend_from_slice(b":begin\n");
    input.extend_from_slice(
        format!(":drop-index {EXISTING_LABEL} {EXISTING_PROPERTY}\n").as_bytes(),
    );
    input.extend_from_slice(b"RETURN 2;\n");
    input.extend_from_slice(b":rollback\n");
    input.extend_from_slice(b"RETURN 'Leg3Recovered' AS result;\n");

    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], &input);

    // Multiple recoverable failures occurred across the three legs; the whole run's own exit status
    // is non-success (this crate's established "any failed statement fails the whole run"
    // convention) -- but every leg's own recovery statement still ran and rendered, proven below.
    assert!(!output.status.success());

    // Each leg's own failure produced its own diagnostic -- confirming the "recovery" claim below is
    // meaningful (the failure genuinely happened) rather than vacuous. Four diagnostics total, not
    // one per leg: Leg 1's pre-dispatch rejection uses the `:create-index`-prefixed usage-failure
    // format (Stories 1/3's own established shape, never the `"error: statement failed:"` prefix);
    // Leg 2's dispatched engine failure uses that prefix once; Leg 3 uses it twice (the
    // `DdlRequiresAutoCommit` rejection itself, then the subsequent `RETURN 2;`'s own rollback-only
    // diagnostic -- matching 4d Story 12's own established two-line shape for this exact scenario).
    assert_eq!(
        output.stderr,
        b"error: :create-index invalid label \"MATCH\": 'MATCH' is a reserved word and cannot be \
          used as an identifier\n\
          error: statement failed: DDL execution failed: IndexAlreadyExists\n\
          error: statement failed: index DDL requires auto-commit (no WriteTxn); use execute_ddl\n\
          error: statement failed: write transaction is rollback-only after an earlier error; \
          call rollback()\n"
    );

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    fn json_object(line: &str) -> &str {
        let start = line.find('{').unwrap_or(0);
        &line[start..]
    }

    // --- Leg 1's own recovery: a "kind":"rows" JSON response containing "Leg1Recovered". The CLI's
    // own tabular JSON renderer uses this tag for both reads and writes alike (established
    // precedent: `ordinary_reads_and_writes_render_identically_through_the_outcome_aware_facade_
    // in_all_formats`). ---
    let leg1_line = stdout
        .lines()
        .find(|l| l.contains("\"kind\":\"rows\""))
        .unwrap_or_else(|| panic!("expected Leg 1's own JSON recovery response, got: {stdout:?}"));
    let leg1_response: WireResponse =
        from_json(json_object(leg1_line)).expect("Leg 1's own JSON response must decode");
    match leg1_response.body {
        WireResponseBody::Rows { rows, .. } => match &rows[0][0] {
            WireCell::Str(s) => assert_eq!(s, "Leg1Recovered"),
            other => panic!("expected a string cell for Leg 1, got {other:?}"),
        },
        other => panic!("expected WireResponseBody::Rows for Leg 1, got {other:?}"),
    }

    // --- Leg 2's own recovery: NDJSON header/row/stats records, the row carrying "Leg2Recovered". ---
    let leg2_row_line = stdout
        .lines()
        .find(|l| l.contains("\"kind\":\"row\""))
        .unwrap_or_else(|| panic!("expected Leg 2's own NDJSON row record, got: {stdout:?}"));
    let leg2_row: WireNdjsonRecord =
        from_json(json_object(leg2_row_line)).expect("Leg 2's own NDJSON row record must decode");
    match leg2_row {
        WireNdjsonRecord::Row(row) => match &row.values[0] {
            WireCell::Str(s) => assert_eq!(s, "Leg2Recovered"),
            other => panic!("expected a string cell for Leg 2, got {other:?}"),
        },
        other => panic!("expected WireNdjsonRecord::Row for Leg 2, got {other:?}"),
    }

    // --- Leg 3's own recovery: a SECOND NDJSON row record, carrying "Leg3Recovered" -- proving
    // format selection survived an entire failed-then-rolled-back transaction. ---
    let leg3_row_line = stdout
        .lines()
        .filter(|l| l.contains("\"kind\":\"row\""))
        .nth(1)
        .unwrap_or_else(|| panic!("expected Leg 3's own NDJSON row record, got: {stdout:?}"));
    let leg3_row: WireNdjsonRecord =
        from_json(json_object(leg3_row_line)).expect("Leg 3's own NDJSON row record must decode");
    match leg3_row {
        WireNdjsonRecord::Row(row) => match &row.values[0] {
            WireCell::Str(s) => assert_eq!(s, "Leg3Recovered"),
            other => panic!("expected a string cell for Leg 3, got {other:?}"),
        },
        other => panic!("expected WireNdjsonRecord::Row for Leg 3, got {other:?}"),
    }

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 6, sub-slice 6c, Story 8 (AC7): the embedded half of the ordered 12-command
/// connection-neutral inventory (the remote half lives in `remote_full_surface.rs`'s
/// `remote_ordered_command_inventory_covers_every_connection_neutral_command_and_rejects_the_transaction_trio`),
/// plus one `:connect` switch closing "connection-neutral commands work through both backends" from
/// a single continuous embedded-anchored session. Unlike the remote test's full exact-reconstruction
/// design, this test relies on the overall run's own success status to prove every reachability-only
/// command (`:help`/`:schema`/`:indexes`/`:format`/`:timing`/`:source`) dispatched without error --
/// their own exact rendered content already has dedicated proof elsewhere in this file and in
/// `presentation_lifetime.rs` -- and reserves targeted content assertions for what genuinely differs
/// from the remote half: `:index-job`'s real (not "no such job") record, `:create-index`/
/// `:drop-index`'s deterministic registration lines (fact 7 of this pass's own plan), `:explain`'s
/// truthful non-execution, `:profile`'s truthful execution once committed, and -- unlike remote,
/// where the trio is uniformly rejected -- embedded `:begin`/`:commit`/`:rollback` each genuinely
/// SUCCEEDING (a committed write persists; a rolled-back write does not).
///
/// Neither this test nor its remote counterpart dispatches `:open` as a mid-session COMMAND (only
/// this session's own initial `open` subcommand at the process level, and one `:connect` switch
/// here) -- `:open` as a command has its own separate, pre-existing coverage
/// (`open_switches_target_and_next_statement_runs_on_it` and the other switch tests in this file,
/// plus Story 7's own real-PTY switch coverage), so the two ordered inventories together do not by
/// themselves complete AC7's full 18-command matrix (Phase 6b Slice 4, sub-slice 4i, Story 4b adds
/// the 18th, embedded-only `:unwind`); they complete it together WITH that pre-existing
/// coverage, per this pass's own plan document.
#[test]
fn embedded_ordered_command_inventory_covers_every_connection_neutral_command_and_a_connect_switch()
{
    let (path_authority, path) = empty_database_fixture("embedded-inventory");

    let remote_read = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(99)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let script = vec![(
        "HTTP/1.1 200 OK",
        serde_json::to_vec(&remote_read).expect("encode remote read"),
    )];
    let (url, rx, accepted, handle) = start_recording_loopback_server(script);

    let script_path = tmp("embedded-inventory-sourced-read");
    std::fs::write(&script_path, "RETURN 5;\n").expect("write sourced script");

    let input = format!(
        ":help\n\
         :schema\n\
         :indexes\n\
         :create-index Marker name\n\
         :index-job 0\n\
         :drop-index Marker name\n\
         :format json\n\
         :format table\n\
         :timing off\n\
         :explain CREATE (m:Marker) RETURN m;\n\
         MATCH (m:Marker) RETURN m;\n\
         :begin\n\
         :profile CREATE (m:Marker) RETURN m;\n\
         :commit\n\
         MATCH (m:Marker) RETURN m;\n\
         :begin\n\
         CREATE (s:ShouldNotPersist);\n\
         :rollback\n\
         MATCH (s:ShouldNotPersist) RETURN s;\n\
         :source {}\n\
         :connect {}\n\
         RETURN 99;\n\
         :quit\n",
        script_path.to_str().unwrap(),
        url,
    );
    let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());

    let _ = std::fs::remove_file(&script_path);

    assert!(
        output.status.success(),
        "expected every command in the full ordered inventory (including the connect switch) to \
         succeed, stderr {:?}, stdout {:?}",
        String::from_utf8_lossy(&output.stderr),
        String::from_utf8_lossy(&output.stdout)
    );
    let mut expected_stderr = expected_unbound_create_warning("EXPLAIN CREATE (m:Marker) RETURN m");
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "PROFILE CREATE (m:Marker) RETURN m",
    ));
    expected_stderr.extend_from_slice(&expected_unbound_create_warning(
        "CREATE (s:ShouldNotPersist)",
    ));
    assert_eq!(output.stderr, expected_stderr);

    let requests = drain_recorded_requests(rx, handle, 1);
    assert_recorded_request_log(&requests, &[("POST", "/query")], &accepted);

    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");

    let create_index_at = stdout
        .find("Job 0: index_id=0 generation=0 state=BUILDING")
        .unwrap_or_else(|| panic!(":create-index's own deterministic line is missing: {stdout:?}"));

    let index_job_at = stdout[create_index_at..]
        .find("Job 0: kind=CREATE index_id=0 generation=0 label=\"Marker\" property=\"name\"")
        .map(|p| p + create_index_at)
        .unwrap_or_else(|| {
            panic!(":index-job 0 must find the real record, not \"no such job\": {stdout:?}")
        });
    assert!(
        !stdout[create_index_at..index_job_at + 1].contains("no such job"),
        ":index-job 0 must not report \"no such job\" for a job that genuinely exists"
    );

    let drop_index_at = stdout[index_job_at..]
        .find("Job 1: index_id=0")
        .map(|p| p + index_job_at)
        .unwrap_or_else(|| panic!(":drop-index's own registration line is missing: {stdout:?}"));

    // :explain must never execute: the plan renders (a "Create[" node appears), and the following
    // MATCH finds no :Marker node yet.
    let explain_plan_at = stdout[drop_index_at..]
        .find("Create[")
        .map(|p| p + drop_index_at)
        .unwrap_or_else(|| panic!(":explain's own rendered plan tree is missing: {stdout:?}"));
    let after_explain = &stdout[explain_plan_at..];
    let pre_profile_rows_at = after_explain.find("Rows: 0").unwrap_or_else(|| {
        panic!(":explain must never execute, expected Rows: 0 got: {after_explain:?}")
    });

    // :profile (inside :begin/:commit) must genuinely execute and persist: another "Create[" plan
    // renders, and the following MATCH (after :commit) finds exactly one :Marker node.
    let after_pre_profile = &after_explain[pre_profile_rows_at..];
    let profile_plan_at = after_pre_profile.find("Create[").unwrap_or_else(|| {
        panic!(":profile's own rendered plan tree is missing: {after_pre_profile:?}")
    });
    let after_profile_plan = &after_pre_profile[profile_plan_at..];
    let post_commit_rows_at = after_profile_plan.find("Rows: 1").unwrap_or_else(|| {
        panic!(
            ":profile followed by :commit must genuinely persist, expected Rows: 1 got: \
                 {after_profile_plan:?}"
        )
    });

    // :rollback must genuinely discard: the post-rollback MATCH for :ShouldNotPersist finds nothing.
    let after_commit_read = &after_profile_plan[post_commit_rows_at..];
    let rollback_check_at = after_commit_read.find("s\n\nRows: 0").unwrap_or_else(|| {
        panic!(
            ":rollback must genuinely discard the uncommitted write, expected Rows: 0 for \
                 :ShouldNotPersist got: {after_commit_read:?}"
        )
    });

    // The final :connect switch dispatches one real remote read, rendered exactly (timing has been
    // off since earlier in this session and persists across the switch).
    let after_rollback_check = &after_commit_read[rollback_check_at..];
    let expected_remote_read = grax_cli::render_table_timed(
        &grax_cli::TablePresentation {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_cli::PresentedCell {
                text: grax_cli::wire_cell_table_text(&WireCell::Int(99))
                    .expect("render a plain cell"),
                wire: WireCell::Int(99),
            }]],
            elapsed: std::time::Duration::ZERO,
        },
        grax_cli::TimingSelection::Off,
    );
    assert!(
        after_rollback_check.ends_with(&format!("{expected_remote_read}\n")),
        "expected the connect-switch read's own exact rendering to be the last thing in stdout, \
         got: {after_rollback_check:?}"
    );

    path_authority.checked_cleanup().unwrap();
}

/// Phase 6b Slice 4, sub-slice 4i, Story 4b: a real process-level round trip through the compiled
/// binary for the `:unwind` convenience command -- a bounded scalar row list, dispatched with a
/// `CREATE` consumer clause, reads and mutates through the actual engine (not an in-process
/// fixture), commits durably, and never echoes the row payload anywhere on stdout/stderr.
///
/// Holistic-review Finding 2 strengthened this beyond the original version: each row value is now
/// both a distinctive marker (so its exact absence from stdout/stderr is checked, not merely the
/// absence of `UNWIND`/`$rows`) and a genuinely injection-looking payload -- quotes, a `CREATE`
/// keyword, and a second node pattern, all inside one bound string value -- so a regression that
/// ever string-concatenated row data into statement text (instead of binding it as `$rows`) would
/// either corrupt the persisted value, execute the embedded `CREATE (:Hacked ...)`, or leak the
/// marker into output; this test asserts none of the three ever happens, and that each row's own
/// property value survives storage and reopen byte-for-byte.
#[test]
fn unwind_command_creates_one_node_per_row_and_commits_durably() {
    let path_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unwind-command-create").unwrap(),
    );
    let path = path_authority.path().unwrap();
    let db = OwnedTemporaryDatabase::create(&path_authority, |path| {
        grax_storage::Database::create(path)
    })
    .unwrap();
    let w = db.handle().begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.commit().unwrap();
    drop(db);

    const ROW_A: &str = "MARK-A-payload: '); CREATE (:Hacked {pwned: 1}) //";
    const ROW_B: &str = "MARK-B-payload: '); CREATE (:Hacked {pwned: 2}) //";
    let statement = format!(":unwind [\"{ROW_A}\", \"{ROW_B}\"] CREATE (:Person {{key: r}})");
    let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", &statement]);

    assert!(
        output.status.success(),
        "expected a successful exit, got status {:?}, stderr {:?}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stderr, b"");
    let stdout = String::from_utf8(output.stdout).expect("stdout should be valid UTF-8");
    assert!(
        !stdout.contains("UNWIND") && !stdout.contains("$rows"),
        "the synthesized statement text must never appear on stdout, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("MARK-A-payload") && !stdout.contains("MARK-B-payload"),
        "neither row's own marker may ever appear on stdout, got: {stdout:?}"
    );
    assert!(
        !stdout.contains("Hacked"),
        "the injection-looking row text must never be parsed as a second statement/clause, got: \
         {stdout:?}"
    );

    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax_storage::Database::open(path))
            .unwrap();
    let view = reopened.handle().snapshot_read().unwrap();
    assert_eq!(
        view.node_count().unwrap(),
        2,
        "both rows must have created their own node, durably -- exactly two, not three, which \
         would mean the embedded CREATE (:Hacked ...) inside a row value actually executed"
    );
    drop(view);
    drop(reopened);

    let reopened =
        OwnedTemporaryDatabase::create(&path_authority, |path| grax::Database::open(path)).unwrap();
    assert!(
        reopened
            .handle()
            .session()
            .run(
                "MATCH (h:Hacked) RETURN h",
                std::collections::HashMap::new()
            )
            .unwrap()
            .rows
            .is_empty(),
        "no :Hacked node may exist -- the injection-looking row text must never execute as code"
    );
    let result = reopened
        .handle()
        .session()
        .run(
            "MATCH (p:Person) RETURN p.key AS key",
            std::collections::HashMap::new(),
        )
        .unwrap();
    let mut persisted_keys: Vec<String> = result
        .rows
        .into_iter()
        .map(|mut row| match row.remove(0) {
            grax_core::ResultCell::Value(grax_core::Value::Str(s)) => s,
            other => panic!("expected a string property value, got {other:?}"),
        })
        .collect();
    persisted_keys.sort();
    let mut expected = vec![ROW_A.to_string(), ROW_B.to_string()];
    expected.sort();
    assert_eq!(
        persisted_keys, expected,
        "each row's own persisted property value must survive storage and reopen byte-for-byte, \
         with no truncation, corruption, or injected clause ever having executed"
    );
    drop(stdout);
    drop(reopened);
    path_authority.checked_cleanup().unwrap();
}

/// Phase 6 Slice 8, sub-slice 8b, Story 8 (AC8b-11): explicit `bolt://` rejection, with a real
/// zero-I/O proof rather than merely the absent-stdout proof
/// `invalid_connect_url_is_rejected_before_shell_admission` (above) already gives for `https://`.
/// `authority`'s own scheme check (`remote_backend.rs`) is a plain `strip_prefix("http://")`, so
/// any scheme other than exactly `http://` -- `bolt://` included -- takes the identical rejection
/// path; this binds a genuine OS-assigned loopback listener on the exact host:port the CLI is told
/// to connect to, so "no I/O occurred" is a real observed absence of any accepted connection, not
/// an inference from missing output alone.
mod phase6_boundary {
    use super::*;

    #[test]
    fn bolt_is_rejected_before_io() {
        let output = support_loopback::assert_no_remote_request_during(|url| {
            let bolt_url = url.replacen("http://", "bolt://", 1);
            // A real statement, not `:help`: `:help` never dispatches over the network even when
            // a connect target IS admitted, so it could not discriminate correct rejection from a
            // regression that wrongly admits `bolt://` -- both would show zero requests either
            // way. `RETURN 1;` genuinely requires a remote round trip once admitted, so the audit
            // thread's silence here is real evidence, not a vacuous absence.
            run_grax(&["connect", &bolt_url, "-c", "RETURN 1;"])
        });

        assert!(
            !output.status.success(),
            "expected the bolt:// connect URL to be rejected before shell admission, got status \
             {:?}, stderr {:?}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            output.stdout, b"",
            "expected the statement's own rendered output to never appear -- proving dispatch \
             was never reached"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("must start with \"http://\""),
            "expected authority's own scheme-rejection diagnostic, got stderr: {stderr:?}"
        );
    }
}

/// Sets the length of every non-empty write-ahead log of the closed store to `length` of its old one.
fn cut_logs(store: &std::path::Path, length: impl Fn(u64) -> u64) {
    let mut cut = 0;
    for entry in std::fs::read_dir(store).unwrap() {
        let path = entry.unwrap().path();
        let held = std::fs::metadata(&path).unwrap().len();
        if path.extension().is_some_and(|extension| extension == "log") && held > 0 {
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            file.set_len(length(held)).unwrap();
            cut += 1;
        }
    }
    assert!(cut > 0, "no log held anything");
}

fn assert_open_fails_saying(store: &std::path::Path, expected: &str) {
    let output = run_grax_null_stdin(&["open", store.to_str().unwrap()]);
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("error: failed to open database"),
        "{stderr}"
    );
    assert!(stderr.contains(expected), "{stderr}");
}

#[test]
fn a_corrupt_store_is_reported_with_what_to_do_about_it() {
    let (_authority, path) = empty_database_fixture("open-corrupt");
    cut_logs(&path, |held| held - 3);
    assert_open_fails_saying(
        &path,
        "engine-reported corruption at open; keep a copy of the directory as it is, restore from a \
         backup, do not delete files in it and do not run a repair tool",
    );
}

#[test]
fn a_store_that_lost_its_schema_says_damage_reads_the_same_way() {
    let (_authority, path) = empty_database_fixture("open-no-schema");
    cut_logs(&path, |_| 0);
    assert_open_fails_saying(
        &path,
        "no on-disk schema found, expected 4; a damaged or incomplete copy of a store reads the \
         same way",
    );
}
