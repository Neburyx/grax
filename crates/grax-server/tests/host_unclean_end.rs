//! The `grax-server` binary ending while a flush of the storage engine cannot finish: it keeps its
//! exit code, does not wait, and loses nothing it acknowledged.
#![cfg(unix)]

use std::net::SocketAddr;
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_testkit::engine_files::next_table_files;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/query.rs"]
mod query;
#[path = "support/stop.rs"]
mod stop;

use query::http;

const NAMES: [&str; 3] = ["Ada", "Grace", "Edsger"];
/// From the signal to the end of the process. The close gives up after one second.
const END: Duration = Duration::from_secs(30);

fn server(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    command.args(["--config", "grax.toml"]).current_dir(root);
    command
}

/// The address a line of `text` gives for HTTP.
fn address(text: &str) -> SocketAddr {
    let said = "event=listening protocol=http address=";
    let line = text.lines().find_map(|line| line.split_once(said));
    line.expect("an address line").1.parse().unwrap()
}

/// Commit the names over HTTP, then run `then`, stop the server and give its exit number and
/// standard error. It must end within [`END`] of the signal.
fn commit_and_stop(root: &Path, then: impl FnOnce() + Send + 'static) -> (Option<i32>, String) {
    let signalled = Arc::new(Mutex::new(None));
    let at = Arc::clone(&signalled);
    let (code, _, error) = stop::run_binary_with(&mut server(root), move |text| {
        for (call, name) in (1..).zip(NAMES) {
            let write = format!("CREATE (:Person {{name: \"{name}\"}})");
            http(address(text), call, &write, "write");
        }
        then();
        *at.lock().unwrap() = Some(Instant::now());
    });
    let taken = signalled.lock().unwrap().expect("it served").elapsed();
    assert!(taken < END, "{taken:?}: {error}");
    (code, error)
}

/// Start the server over what is there, and see every committed name in it.
fn assert_committed(root: &Path) {
    let (code, _, error) = stop::run_binary_with(&mut server(root), |text| {
        let read = "MATCH (p:Person) RETURN p.name";
        let answer = http(address(text), 1, read, "read");
        for name in NAMES {
            assert!(answer.contains(&format!(r#"["{name}"]"#)), "{answer}");
        }
    });
    assert_eq!(code, Some(0), "{error}");
    assert!(error.contains(" database=opened"), "{error}");
}

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-unclean-end-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        // One second is the shortest the close can be given. The teardown limit is far above
        // [`END`], so that a server ended by its watchdog, which waits that long and 5 s more, is
        // not taken for one that ended by itself.
        let config = "config_version = 1\n[storage]\nclose_time_limit_ms = 1000\n\
                      [shutdown]\nruntime_teardown_ms = 60000\n";
        std::fs::write(root.join("grax.toml"), config).unwrap();
        Self { root, cleanup }
    }

    fn remove(self) {
        std::fs::remove_dir_all(&self.root).unwrap();
        self.cleanup.checked_cleanup().unwrap();
    }
}

/// The engine's table files are pipes that nothing reads, so the flush of the close does not
/// return: the database is held when the server ends.
#[test]
fn a_server_that_ends_with_a_stuck_flush_keeps_its_code_and_every_commit() {
    let fixture = Fixture::new("held");
    let store = fixture.root.join("grax.db");
    let blocked = store.clone();
    let (code, error) = commit_and_stop(&fixture.root, move || {
        let made = Command::new("mkfifo")
            .args(next_table_files(&blocked))
            .status()
            .expect("mkfifo runs");
        assert!(made.success(), "mkfifo failed");
    });
    assert_eq!(code, Some(7), "{error}");
    let said = " event=database_close status=not_completed close=LimitSpent";
    assert!(error.contains(said), "{error}");
    let last = error.lines().last().unwrap();
    assert!(
        last.contains(" event=exit exit=shutdown_step_failed "),
        "{error}"
    );
    assert!(last.ends_with(" release=not_completed"), "{error}");

    for entry in std::fs::read_dir(&store).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_fifo() {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
    assert_committed(&fixture.root);
    fixture.remove();
}

/// The same with nothing in the way of the flush: the database is released.
#[test]
fn a_server_that_releases_the_database_exits_cleanly() {
    let fixture = Fixture::new("released");
    let (code, error) = commit_and_stop(&fixture.root, || {});
    assert_eq!(code, Some(0), "{error}");
    let last = error.lines().last().unwrap();
    assert!(last.ends_with(" release=released"), "{error}");
    assert_committed(&fixture.root);
    fixture.remove();
}
