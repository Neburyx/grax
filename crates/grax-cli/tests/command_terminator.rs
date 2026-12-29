//! `-c` takes one statement, so the end of the argument ends it: its `;` is optional.
#![forbid(unsafe_code)]

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/mod.rs"]
mod support;
use support::process::run_grax_null_stdin;

#[test]
fn a_command_statement_runs_without_its_semicolon() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("no-semicolon").unwrap());
    let path = authority.path().unwrap();
    drop(
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap(),
    );
    let run = |command: &str| {
        let output = run_grax_null_stdin(&["open", path.to_str().unwrap(), "-c", command]);
        (
            output.status.code(),
            String::from_utf8(output.stdout).unwrap(),
            String::from_utf8(output.stderr).unwrap(),
        )
    };

    for command in [
        "CREATE (:Mark {name: \"a;b\"})",
        "CREATE (:Mark)\n",
        ":explain MATCH (m:Mark) RETURN m",
        ":profile MATCH (m:Mark) RETURN m",
        "  :explain MATCH (m:Mark) RETURN m",
        " \t:profile MATCH (m:Mark) RETURN m",
        "MATCH (m:Mark) RETURN m // done",
        "MATCH (m:Mark) RETURN m; // done",
        "MATCH (m:Mark) RETURN m; /* done; */",
        ":explain MATCH (m:Mark) RETURN m // done",
        "// nothing but a comment",
        ":unwind [1, /* ] */ 2] RETURN r",
    ] {
        let (code, _, stderr) = run(command);
        assert_eq!(code, Some(0), "{command:?}: {stderr}");
    }

    let (code, _, stderr) = run(":unwind [1] // no consumer");
    assert_eq!(code, Some(1));
    assert_eq!(
        stderr,
        "error: :unwind: requires a consumer clause after the row list\n"
    );
    let (code, _, stderr) = run("RETURN 1 /* open");
    assert_eq!(code, Some(1), "{stderr}");

    // A second statement is still refused before anything runs.
    let (code, _, stderr) = run("CREATE (:Mark); CREATE (:Mark)");
    assert_eq!(code, Some(1));
    assert_eq!(stderr, "error: -c accepts exactly one statement\n");

    let (code, stdout, stderr) = run("MATCH (m:Mark) RETURN count(*) AS c");
    assert_eq!(code, Some(0), "{stderr}");
    assert_eq!(stdout.lines().nth(1), Some("2"), "{stdout}");
    authority.checked_cleanup().unwrap();
}
