//! Runs that nobody watches (piped input and `-c`, with the files they `:source`) must not go on
//! writing after a `:begin` that did not start a transaction.
#![forbid(unsafe_code)]

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Output;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/mod.rs"]
mod support;
use support::process::{run_grax_null_stdin, run_grax_with_stdin};

fn database(tag: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    drop(
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap(),
    );
    (authority, path)
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// A server that drops every connection and counts them: one is one statement sent.
fn counting_server() -> (Arc<AtomicUsize>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&connections);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            counted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    (connections, url)
}

fn count_of_marks(path: &str) -> String {
    let output = run_grax_null_stdin(&["open", path, "-c", "MATCH (m:Mark) RETURN count(*) AS c;"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let stdout = String::from_utf8(output.stdout).unwrap();
    stdout.lines().nth(1).unwrap().to_string()
}

#[test]
fn a_refused_begin_stops_piped_input() {
    let (connections, url) = counting_server();
    let output = run_grax_with_stdin(&["connect", &url], b":begin\nCREATE (:Mark);\n:rollback\n");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        stderr(&output),
        "error: transactions require embedded mode (`grax open`)\n\
         error: stopped because `:begin` did not start a transaction: the rest of the input was \
         not run\n"
    );
    assert_eq!(
        connections.load(Ordering::SeqCst),
        0,
        "a statement was sent"
    );
}

#[test]
fn a_refused_begin_stops_a_file_sourced_by_a_command() {
    let (connections, url) = counting_server();
    let script = support::database::tmp_path("refused-begin-script");
    std::fs::write(&script, ":begin\nCREATE (:Mark);\n").unwrap();
    let command = format!(":source {}", script.display());
    let output = run_grax_null_stdin(&["connect", &url, "-c", &command]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("and of the input was not run"),
        "{}",
        stderr(&output)
    );
    assert_eq!(
        connections.load(Ordering::SeqCst),
        0,
        "a statement was sent"
    );
    std::fs::remove_file(&script).unwrap();
}

#[test]
fn trailing_space_a_semicolon_and_leading_space_are_accepted() {
    for (tag, begin) in [
        ("begin-space", ":begin "),
        ("begin-semicolon", ":begin;"),
        ("begin-spaced-semicolon", ":begin ; \t"),
        ("begin-indented", "  :begin"),
    ] {
        let (authority, path) = database(tag);
        let path_str = path.to_str().unwrap();
        let input = format!(
            "{begin}\nCREATE (:Mark);\n:rollback;\n:begin\nCREATE (:Mark);\n:commit \n\
             :quit; \nCREATE (:Mark);\n"
        );
        let output = run_grax_with_stdin(&["open", path_str], input.as_bytes());
        assert_eq!(
            output.status.code(),
            Some(0),
            "{begin:?}: {}",
            stderr(&output)
        );
        assert_eq!(stderr(&output), "", "{begin:?}");
        assert_eq!(count_of_marks(path_str), "1", "{begin:?}");
        authority.checked_cleanup().unwrap();
    }
}
