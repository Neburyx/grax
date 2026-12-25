//! A write that commits on its own and whose result then cannot be shown must not look like a write
//! that failed: a script that repeats it would make the change twice.
#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/mod.rs"]
mod support;
use support::process::{run_grax_null_stdin, run_grax_with_stdin};

const SAVED: &str = "the change was committed, but its result could not be shown";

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

fn count_of_docs(path: &str) -> String {
    let output = run_grax_null_stdin(&["open", path, "-c", "MATCH (d:Doc) RETURN count(*) AS c;"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let stdout = String::from_utf8(output.stdout).unwrap();
    stdout.lines().nth(1).unwrap().to_string()
}

/// A value over the size limit of JSON output: the write commits and its row cannot be encoded.
#[test]
fn a_committed_row_too_large_to_encode_is_reported_as_saved() {
    let (authority, path) = database("committed-too-large");
    let path_str = path.to_str().unwrap();
    let body = "x".repeat(1_100_000);
    // The statement that fails first must not hide the later one behind exit code 1.
    let input = format!(":format json\nRETURN @;\nCREATE (d:Doc {{body: \"{body}\"}}) RETURN d;\n");
    let output = run_grax_with_stdin(&["open", path_str], input.as_bytes());
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    assert!(stderr(&output).contains(SAVED), "{}", stderr(&output));
    assert_eq!(count_of_docs(path_str), "1");

    // A read of the same value changed nothing: an ordinary failure.
    let output = run_grax_with_stdin(
        &["open", path_str],
        b":format json\nMATCH (d:Doc) RETURN d;\n",
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(!stderr(&output).contains(SAVED), "{}", stderr(&output));
    authority.checked_cleanup().unwrap();
}

/// Nobody reads standard output, as after `| head`.
#[test]
fn a_committed_write_with_closed_output_is_reported_as_saved() {
    let (authority, path) = database("committed-closed-output");
    let path_str = path.to_str().unwrap();
    for (statement, code) in [
        ("CREATE (d:Doc) RETURN d;", 3),
        (":unwind [1] CREATE (d:Doc {n: r})", 3),
        ("RETURN 1;", 1),
    ] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let output = Command::new(env!("CARGO_BIN_EXE_grax"))
            .args(["open", path_str, "-c", statement])
            .stdin(Stdio::null())
            .stdout(writer)
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        let stderr = stderr(&output);
        assert_eq!(output.status.code(), Some(code), "{statement}: {stderr}");
        assert_eq!(stderr.contains(SAVED), code == 3, "{statement}: {stderr}");
    }
    assert_eq!(count_of_docs(path_str), "2");
    authority.checked_cleanup().unwrap();
}

/// The reader takes the start of a long table and leaves, so the write of a later row fails.
#[test]
fn a_committed_write_cut_off_among_its_rows_is_reported_as_saved() {
    let (authority, path) = database("committed-cut-off");
    let path_str = path.to_str().unwrap();
    let numbers: Vec<String> = (0..2_000).map(|n| n.to_string()).collect();
    // Far more than a pipe holds, so the shell is still writing rows when the reader leaves.
    let input = format!(
        ":unwind [{}] CREATE (d:Doc {{n: r, body: \"{}\"}}) RETURN d\n",
        numbers.join(","),
        "x".repeat(300)
    );
    let (mut reader, writer) = std::io::pipe().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(["open", path_str])
        .stdin(Stdio::piped())
        .stdout(writer)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let mut start = [0; 100];
    reader.read_exact(&mut start).unwrap();
    drop(reader);
    let output = child.wait_with_output().unwrap();
    let stderr = stderr(&output);
    assert!(
        start.starts_with(b"d\n(:Doc"),
        "{:?}",
        String::from_utf8_lossy(&start)
    );
    assert_eq!(output.status.code(), Some(3), "{stderr}");
    assert!(stderr.contains(SAVED), "{stderr}");
    assert_eq!(count_of_docs(path_str), "2000");
    authority.checked_cleanup().unwrap();
}

/// The command that stops the script must not hide what happened earlier on the same line.
#[test]
fn a_stop_on_the_same_line_keeps_the_committed_exit_code() {
    for (tag, command) in [("stop-pending", ":begin"), ("stop-complete", ":begin;")] {
        let (authority, path) = database(tag);
        let body = "x".repeat(1_100_000);
        let input =
            format!(":format json\nCREATE (d:Doc {{body: \"{body}\"}}) RETURN d; {command}\n");
        let output = run_grax_with_stdin(&["open", path.to_str().unwrap()], input.as_bytes());
        assert_eq!(
            output.status.code(),
            Some(3),
            "{command}: {}",
            stderr(&output)
        );
        assert!(stderr(&output).contains(SAVED), "{command}");
        authority.checked_cleanup().unwrap();
    }
}
