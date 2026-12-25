//! The holds, the listener failures and the shutdown failures of `GRAX_HOST_SELECTOR`, through the
//! built server: each hold says when it is reached and lets go when told, and each failure ends
//! the run with its class and the database released, for another run to open.
#![cfg(unix)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use grax_storage::Database;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/query.rs"]
mod query;
#[path = "support/stop.rs"]
mod stop;

use query::{http, BOUND};

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-holds-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(root.join("holds")).unwrap();
        std::fs::write(root.join("grax.toml"), "config_version = 1\n").unwrap();
        Self { root, cleanup }
    }

    fn holds(&self) -> PathBuf {
        self.root.join("holds")
    }

    /// The server with `selector`, told to hold in the fixture's directory.
    fn server(&self, selector: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
        for (name, _) in std::env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"GRAX_") {
                command.env_remove(name);
            }
        }
        command
            .args(["--config", "grax.toml"])
            .current_dir(&self.root)
            .env("GRAX_HOST_HOLD_DIR", self.holds());
        if !selector.is_empty() {
            command.env("GRAX_HOST_SELECTOR", selector);
        }
        command
    }

    /// Another run of the server opens what this one left, and reads `rows` nodes of it.
    fn reopens(&self, rows: usize) {
        let (code, _, error) = stop::run_binary_with(&mut self.server(""), move |text| {
            let answer = http(address(text), 9, "MATCH (n:A) RETURN n", "read");
            assert_eq!(
                answer.matches(r#""labels":["A"]"#).count(),
                rows,
                "{answer}"
            );
        });
        assert_eq!(code, Some(0), "{error}");
        assert!(error.contains("database=opened"), "{error}");
        assert!(error.ends_with("release=released\n"), "{error}");
    }

    /// The path is free, so the run left no claim on it.
    fn remove(self) {
        drop(Database::open(self.root.join("grax.db")).expect("the database is free"));
        std::fs::remove_dir_all(&self.root).unwrap();
        self.cleanup.checked_cleanup().unwrap();
    }
}

/// The address a line of `text` gives for HTTP.
fn address(text: &str) -> SocketAddr {
    let said = "event=listening protocol=http address=";
    let line = text.lines().find_map(|line| line.split_once(said));
    line.expect("an address line").1.parse().unwrap()
}

fn wait_for(path: &Path) {
    let until = Instant::now() + BOUND;
    while !path.exists() {
        assert!(Instant::now() < until, "{} never came", path.display());
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Send each statement on a thread of its own, see every hold reached with nothing answered, then
/// let the holds go and have the answers.
fn hold_and_release(
    selector: &str,
    before: &'static [&'static str],
    held: &'static [(&'static str, &'static str, &'static str)],
) {
    let fixture = Fixture::new(selector);
    let directory = fixture.holds();
    let (code, _, error) = stop::run_binary_with(&mut fixture.server(selector), move |text| {
        let address = address(text);
        let mut call = 0;
        for statement in before {
            call += 1;
            http(address, call, statement, "write");
        }
        let sent: Vec<_> = held
            .iter()
            .map(|&(hold, statement, mode)| {
                call += 1;
                let sent = std::thread::spawn(move || http(address, call, statement, mode));
                wait_for(&directory.join(format!("arrived-{hold}")));
                (hold, sent)
            })
            .collect();
        for (hold, sent) in sent {
            // An index is built beside the statement that asked for it, which may be answered.
            assert!(hold == "maintenance" || !sent.is_finished(), "{hold}");
            std::fs::write(directory.join(format!("release-{hold}")), "").unwrap();
            sent.join().expect("an answer");
        }
    });
    assert_eq!(code, Some(0), "{error}");
    let said = format!("event=selector name={selector}");
    assert!(error.contains(&said), "{error}");
    assert!(error.ends_with("release=released\n"), "{error}");
    fixture.remove();
}

#[test]
fn a_held_read_is_answered_once_released() {
    hold_and_release("hold-read", &[], &[("read", "MATCH (n) RETURN n", "read")]);
}

#[test]
fn a_held_commit_is_answered_once_released() {
    hold_and_release("hold-commit", &[], &[("commit", "CREATE (:A)", "write")]);
}

#[test]
fn a_held_index_segment_goes_on_once_released() {
    hold_and_release(
        "hold-maintenance",
        &["CREATE (:P {v: 1})"],
        &[("maintenance", "CREATE INDEX ON :P(v)", "write")],
    );
}

#[test]
fn a_read_and_a_commit_are_held_at_the_same_time() {
    hold_and_release(
        "hold-read-and-commit",
        &[],
        &[
            ("commit", "CREATE (:A)", "write"),
            ("read", "MATCH (n) RETURN n", "read"),
        ],
    );
}

#[test]
fn a_listener_that_panics_while_serving_ends_the_server() {
    let fixture = Fixture::new("listener-panic");
    let mut child = fixture
        .server("listener-panic")
        .env("GRAX_SERVER_LISTEN", "127.0.0.1:0")
        .env("GRAX_SERVER_GRPC_LISTEN", "127.0.0.1:0")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let until = Instant::now() + BOUND;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= until {
            let _ = child.kill();
            panic!("the server did not end by itself");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    let error = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(6), "{error}");
    let said = "event=failed exit=task_panicked detail=listener protocol=http outcome=Panicked";
    assert!(error.contains(said), "{error}");
    assert!(!error.contains("selected panic"), "{error}");
    assert!(error.ends_with("release=released\n"), "{error}");
    fixture.reopens(0);
    fixture.remove();
}

#[test]
fn a_listener_that_fails_at_the_join_fails_the_shutdown() {
    let fixture = Fixture::new("listener-join-fail");
    let server = &mut fixture.server("listener-join-fail");
    let (code, _, error) = stop::run_binary_with(server, |text| {
        http(address(text), 1, "CREATE (:A)", "write");
    });
    assert_eq!(code, Some(7), "{error}");
    let said = "event=failed exit=shutdown_step_failed detail=listener protocol=http \
                outcome=TransportError";
    assert!(error.contains(said), "{error}");
    assert!(error.ends_with("release=released\n"), "{error}");
    fixture.reopens(1);
    fixture.remove();
}

/// Commit a row on a server with `selector`, stop it, and see it end as a failed shutdown step
/// with each of `said` and the database released, the row in it.
fn fails_its_shutdown(selector: &str, said: &[&str]) {
    let fixture = Fixture::new(selector);
    let (code, _, error) = stop::run_binary_with(&mut fixture.server(selector), |text| {
        http(address(text), 1, "CREATE (:A)", "write");
    });
    assert_eq!(code, Some(7), "{error}");
    for said in said {
        assert!(error.contains(said), "{said}: {error}");
    }
    assert!(!error.contains("selected "), "{error}");
    assert!(error.ends_with("release=released\n"), "{error}");
    fixture.reopens(1);
    fixture.remove();
}

#[test]
fn a_durability_step_that_fails_ends_the_server_with_the_row_kept() {
    fails_its_shutdown(
        "step-fail",
        &["event=failed exit=shutdown_step_failed detail=shutdown step=FinishCommits "],
    );
}

#[test]
fn a_shutdown_whose_barriers_are_lost_waits_and_closes_late_with_the_row_kept() {
    fails_its_shutdown(
        "barrier-panic",
        &[
            "event=waiting detail=shutdown\n",
            "event=failed exit=shutdown_step_failed detail=unfinished_work late_close=ran ",
        ],
    );
}

#[test]
fn a_hold_without_its_directory_is_refused_before_the_database() {
    let fixture = Fixture::new("no-directory");
    let output = fixture
        .server("hold-read")
        .env_remove("GRAX_HOST_HOLD_DIR")
        .output()
        .unwrap();
    let error = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(2), "{error}");
    let said =
        "event=failed exit=configuration_invalid detail=selector error=\"no_hold_directory\"";
    assert!(error.contains(said), "{error}");
    assert!(!fixture.root.join("grax.db").exists());
    std::fs::remove_dir_all(&fixture.root).unwrap();
    fixture.cleanup.checked_cleanup().unwrap();
}
