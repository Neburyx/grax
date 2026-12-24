//! The host creates its database, opens it again, and leaves it free, through the public entry and
//! the binary.

use std::ffi::OsStr;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{run_host, ExitClass, HostInput, HostRun, ReleaseStatus};
use grax_storage::{path_is_claimed_for_test, Database as Storage};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const CHILD: &str = "GRAX_TEST_HOST_CHILD";
const CASE: &str = "GRAX_TEST_HOST_CASE";
const DIRECTORY: &str = "GRAX_TEST_HOST_DIRECTORY";

/// The bound of a child that itself waits for nothing bounded.
const CHILD_BOUND: Duration = Duration::from_secs(60);

/// Run `body` in a bounded child of this test binary, so that a run that does not return fails the
/// test. `test` is the calling test's name.
fn in_child(test: &str, bound: Duration, body: fn()) {
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    child(test, bound, &[]);
}

/// One such child, with `environment` beside what marks it.
fn child(test: &str, bound: Duration, environment: &[(&str, &OsStr)]) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, "1")
        .envs(environment.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let bound = Instant::now() + bound;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= bound {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    let shown = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "{shown}");
    assert!(shown.contains("1 passed"), "the test did not run: {shown}");
}

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!(
                "host-open-{}",
                ID.fetch_add(1, Ordering::Relaxed)
            ))
            .unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        Self { root, cleanup }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = self.cleanup.checked_cleanup();
    }
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn run(directory: &Path) -> (HostRun, String) {
    let error = Captured::default();
    let run = run_host(HostInput::new(
        Vec::new(),
        Vec::new(),
        Some(directory.to_path_buf()),
        Box::new(io::sink()),
        Box::new(error.clone()),
    ));
    let text = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
    (run, text)
}

/// The second line says what was done with the database, the last what became of it.
fn assert_run(text: &str, state: &str) {
    let lines: Vec<_> = text.lines().collect();
    assert!(lines[1].ends_with(" event=identity"), "{}", lines[1]);
    assert_eq!(
        lines[2],
        format!("engine_identity=rocksdb database={state}")
    );
    assert_eq!(
        *lines.last().unwrap(),
        "engine_identity=rocksdb event=database_close status=released",
        "{text}"
    );
}

/// The identity of the database, read with the path free, which it must be.
fn identity(path: &Path) -> impl PartialEq + std::fmt::Debug {
    assert!(!path_is_claimed_for_test(path).unwrap());
    Storage::open(path).unwrap().database_id()
}

/// One child per run, so that no process opens the database twice. The claim on a path is per
/// process, so each child checks its own.
#[test]
fn an_absent_database_is_created_and_the_next_run_opens_the_same_one() {
    const TEST: &str = "an_absent_database_is_created_and_the_next_run_opens_the_same_one";
    if let Some(case) = std::env::var_os(CASE) {
        let root = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
        return match case.to_str().unwrap() {
            "0" => created_by_the_first_run(&root),
            "1" => opened_by_the_next_run(&root),
            other => panic!("no case {other}"),
        };
    }
    let fixture = Fixture::new();
    let path = fixture.root.join("grax.db");
    let run = |case: &str| {
        let environment = [
            (CASE, OsStr::new(case)),
            (DIRECTORY, fixture.root.as_os_str()),
        ];
        child(TEST, CHILD_BOUND, &environment);
    };
    run("0");
    let created = identity(&path);
    run("1");
    assert_eq!(identity(&path), created);
}

fn created_by_the_first_run(root: &Path) {
    let (mut first, text) = run(root);
    assert_eq!(first.exit_class(), ExitClass::Clean, "{text}");
    assert_eq!(
        first.close_status(),
        Some(ReleaseStatus::Released { overran: false })
    );
    assert_eq!(first.close_detail(), None);
    assert!(first.take_retained_database().is_none());
    assert_run(&text, "created");
    // Opens it in this process while the run is still held.
    identity(&root.join("grax.db"));
}

fn opened_by_the_next_run(root: &Path) {
    let (second, text) = run(root);
    assert_eq!(second.exit_class(), ExitClass::Clean, "{text}");
    assert_run(&text, "opened");
    identity(&root.join("grax.db"));
}

#[test]
fn a_directory_that_is_not_a_database_is_refused_by_storage_and_named_by_variant_only() {
    in_child(
        "a_directory_that_is_not_a_database_is_refused_by_storage_and_named_by_variant_only",
        CHILD_BOUND,
        refused_directory,
    );
}

fn refused_directory() {
    let fixture = Fixture::new();
    let path = fixture.root.join("grax.db");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("secret_marker"), b"kept").unwrap();
    let (run, text) = run(&fixture.root);
    assert_eq!(run.exit_class(), ExitClass::StorageRefused, "{text}");
    assert_eq!(run.close_status(), None);
    assert_eq!(
        text,
        "engine_identity=rocksdb event=starting\n\
engine_identity=rocksdb event=failed exit=storage_refused detail=io error=Io \
detected_kind=directory detected_engine=unobserved detected_schema=unobserved \
open_phase=BeforeEngine\n"
    );
    assert_eq!(std::fs::read(path.join("secret_marker")).unwrap(), b"kept");
    assert_eq!(std::fs::read_dir(&path).unwrap().count(), 1);
}

#[test]
fn the_binary_creates_and_then_opens_the_database() {
    // Above the two bounds of 60 seconds that the body puts on the binary.
    in_child(
        "the_binary_creates_and_then_opens_the_database",
        Duration::from_secs(150),
        binary_twice,
    );
}

fn binary_twice() {
    let fixture = Fixture::new();
    let mut identities = Vec::new();
    for state in ["created", "opened"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
        for (name, _) in std::env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"GRAX_") {
                command.env_remove(name);
            }
        }
        let mut child = command
            .current_dir(&fixture.root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let bound = Instant::now() + Duration::from_secs(60);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= bound {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the binary did not exit");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        let text = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(0), "{text}");
        assert_eq!(output.stdout, b"");
        assert_run(&text, state);
        identities.push(identity(&fixture.root.join("grax.db")));
    }
    assert_eq!(identities[0], identities[1]);
}
