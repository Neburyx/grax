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

/// Runs `input` as piped input against a new database and returns the exit code, standard error and
/// the number of marks that were saved.
fn piped(tag: &str, input: &str) -> (Option<i32>, String, String) {
    let (authority, path) = database(tag);
    let path_str = path.to_str().unwrap();
    let output = run_grax_with_stdin(&["open", path_str], input.as_bytes());
    let marks = count_of_marks(path_str);
    authority.checked_cleanup().unwrap();
    (output.status.code(), stderr(&output), marks)
}

/// Each script asks for a transaction in a way that starts none, so nothing it writes afterwards
/// may be saved. `saved` counts the writes that came before the request.
#[test]
fn a_begin_that_is_not_understood_stops_piped_input() {
    let after = "RETURN 1;\nCREATE (:Mark);\n:rollback\n";
    for (tag, start, saved) in [
        ("same-line", ":begin; CREATE (:Mark);", "0"),
        ("unterminated", "CREATE (:Mark)\n:begin", "0"),
        ("unterminated-semicolon", "CREATE (:Mark)\n:begin;", "0"),
        ("glued", "CREATE (:Mark); :begin", "1"),
        ("glued-semicolon", "CREATE (:Mark); :begin;", "1"),
        ("glued-upper", "CREATE (:Mark); :BEGIN", "1"),
        ("two-semicolons", ":begin;;", "0"),
        ("upper", ":BEGIN", "0"),
        ("indented-upper", "  :Begin", "0"),
        ("extra-word", ":begin transaction", "0"),
    ] {
        let (code, stderr, marks) = piped(tag, &format!("{start}\n{after}"));
        assert_eq!(code, Some(1), "{start:?}: {stderr}");
        assert!(
            stderr.contains("`:begin` did not start a transaction"),
            "{start:?}: {stderr}"
        );
        assert_eq!(marks, saved, "{start:?}: {stderr}");
    }
}

#[test]
fn a_rollback_or_commit_that_is_not_understood_stops_piped_input() {
    for (tag, end, name) in [
        ("rollback-two", ":rollback;;", "rollback"),
        ("rollback-upper", ":ROLLBACK", "rollback"),
        ("commit-extra", ":commit now", "commit"),
        ("rollback-glued", "RETURN 1; :rollback", "rollback"),
    ] {
        let input = format!(":begin\nCREATE (:Mark);\n{end}\n:commit\nCREATE (:Mark);\n");
        let (code, stderr, marks) = piped(tag, &input);
        assert_eq!(code, Some(1), "{end:?}: {stderr}");
        assert!(
            stderr.contains(&format!("`:{name}` was not carried out")),
            "{end:?}: {stderr}"
        );
        assert_eq!(marks, "0", "{end:?}: {stderr}");
    }
}

#[test]
fn a_byte_order_mark_does_not_hide_the_first_command() {
    let script = "\u{feff}:begin\nCREATE (:Mark);\n:rollback\n";
    let (code, stderr, marks) = piped("bom-piped", script);
    assert_eq!((code, stderr.as_str(), marks.as_str()), (Some(0), "", "0"));

    let file = support::database::tmp_path("bom-script");
    std::fs::write(&file, script).unwrap();
    let (code, stderr, marks) = piped("bom-sourced", &format!(":source {}\n", file.display()));
    assert_eq!((code, stderr.as_str(), marks.as_str()), (Some(0), "", "0"));
    std::fs::remove_file(&file).unwrap();
}

#[test]
fn a_commit_or_rollback_after_an_unterminated_line_stops_piped_input() {
    for name in ["commit", "rollback"] {
        let input = format!("CREATE (:Mark)\n:{name};\nRETURN 1;\nCREATE (:Mark);\n");
        let (code, stderr, marks) = piped(&format!("unterminated-{name}"), &input);
        assert_eq!(code, Some(1), "{name}: {stderr}");
        assert!(
            stderr.contains(&format!("`:{name}` was not carried out")),
            "{name}: {stderr}"
        );
        assert_eq!(marks, "0", "{name}: {stderr}");
    }
}

/// A label that reads like a command in another case stays part of the statement it continues.
#[test]
fn a_continuation_line_starting_with_a_label_is_still_query_text() {
    let (code, stderr, marks) = piped(
        "label-continuation",
        "CREATE (m\n:Commit\n);\nCREATE (n\n:Rollback {id: 1});\nCREATE (:Mark);\n",
    );
    assert_eq!(code, Some(0), "{stderr}");
    assert_eq!(marks, "1", "{stderr}");
}

#[test]
fn any_unknown_command_stops_piped_input() {
    for (tag, command) in [
        ("misspelled", ":beign"),
        ("spaced", ": begin"),
        ("indented", "  :beign"),
        ("other", ":nonsense"),
    ] {
        let (code, stderr, marks) = piped(tag, &format!("{command}\nRETURN 1;\nCREATE (:Mark);\n"));
        assert_eq!(code, Some(1), "{command:?}: {stderr}");
        assert!(
            stderr.contains("stopped at an unknown command")
                && stderr.contains("the rest of the input was not run"),
            "{command:?}: {stderr}"
        );
        assert_eq!(marks, "0", "{command:?}: {stderr}");
    }
}

#[test]
fn a_command_after_a_statement_on_one_line_stops_piped_input() {
    for (tag, rest) in [
        ("glued-unknown", ":beign"),
        ("glued-unknown-semicolon", ":beign;"),
        ("glued-spaced", ": begin"),
        ("glued-quit", ":quit"),
        ("glued-open", ":open elsewhere"),
        ("glued-unlexable", ":open ~/elsewhere"),
    ] {
        let (code, stderr, marks) = piped(tag, &format!("RETURN 1; {rest}\nCREATE (:Mark);\n"));
        assert_eq!(code, Some(1), "{rest:?}: {stderr}");
        assert!(
            stderr.contains("a command must be on its own line"),
            "{rest:?}: {stderr}"
        );
        assert_eq!(marks, "0", "{rest:?}: {stderr}");
    }
}
