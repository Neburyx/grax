//! A database that is held, by a handle in this process or by another process, is refused as a lock
//! conflict, and its holder keeps it.

#[path = "support/stop.rs"]
mod stop;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{run_host, ExitClass, HostInput, HostRun};
use grax_storage::{path_is_claimed_for_test, Database as Storage, StorageError};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use stop::StopAtListening;

/// Set in the child that runs a test's body.
const CHILD: &str = "GRAX_TEST_LOCK_CHILD";

/// The database a child holds open, set only in that child.
const HELD: &str = "GRAX_TEST_LOCK_HELD";

/// The bound of one run of the binary or one step of the holder. A run of the host in the test's
/// own process is bounded by the body's.
const STEP: Duration = Duration::from_secs(30);

/// How long a holder stays when nothing releases it. Above the steps of the test that uses it.
const HOLDER_LIFE: Duration = Duration::from_secs(200);

/// The bound of a test's body: above the steps it takes.
const BODY: Duration = Duration::from_secs(240);

/// A child of this test binary or the `grax-server` binary, killed when dropped.
struct Spawned(Child);

impl Spawned {
    fn new(command: &mut Command) -> Self {
        Self(
            command
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    /// Its output once it ends. One that does not end in time is killed and fails the test. The
    /// pipes are read afterwards, so this is for a child that says little.
    fn finish(mut self, bound: Duration) -> Output {
        let deadline = Instant::now() + bound;
        let status = loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "the child did not exit");
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut output = Output {
            status,
            stdout: Vec::new(),
            stderr: Vec::new(),
        };
        io::Read::read_to_end(self.0.stdout.as_mut().unwrap(), &mut output.stdout).unwrap();
        io::Read::read_to_end(self.0.stderr.as_mut().unwrap(), &mut output.stderr).unwrap();
        output
    }
}

impl Drop for Spawned {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// This test binary running `test` alone, with `name` set.
fn this_test(test: &str, name: &str, value: impl AsRef<std::ffi::OsStr>) -> Spawned {
    Spawned::new(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(name, value),
    )
}

fn passed(output: &Output) {
    let shown = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "{shown}");
    assert!(shown.contains("1 passed"), "the test did not run: {shown}");
}

/// Run `body` in a bounded child, so that a host run that does not return fails the test. `test` is
/// the calling test's name.
fn in_child(test: &str, body: fn()) {
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    passed(&this_test(test, CHILD, "1").finish(BODY));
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
                "host-held-{}",
                ID.fetch_add(1, Ordering::Relaxed)
            ))
            .unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        Self { root, cleanup }
    }

    /// The default database of the host started here.
    fn store(&self) -> PathBuf {
        self.root.join("grax.db")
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
    let stop = grax_server::HostStop::new();
    grax_storage::raise_open_file_limit();
    let input = HostInput::new(
        stop::ANY_PORTS.map(Into::into).to_vec(),
        Vec::new(),
        Some(directory.to_path_buf()),
        Box::new(io::sink()),
        Box::new(StopAtListening {
            stream: error.clone(),
            stop: stop.clone(),
        }),
    );
    let run = run_host(input.with_stop(stop));
    let text = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
    (run, text)
}

/// Everything a refused run says, which names no path.
fn refusal(phase: &str) -> String {
    format!(
        "engine_identity=rocksdb event=starting\n\
engine_identity=rocksdb event=failed exit=storage_refused detail=lock_conflict \
error=DatabaseBusy detected_kind=directory detected_engine=rocksdb detected_schema=unobserved \
open_phase={phase} health=unknown\n"
    )
}

fn assert_refused(directory: &Path, phase: &str) {
    let (run, text) = run(directory);
    assert_eq!(run.exit_class(), ExitClass::StorageRefused, "{text}");
    assert_eq!(run.close_status(), None);
    assert_eq!(text, refusal(phase));
}

/// The binary started in `directory`, whose database another process holds.
fn assert_binary_refused(directory: &Path) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    let output = Spawned::new(command.current_dir(directory)).finish(STEP);
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(output.stdout, b"");
    // The holder is in another process than this one, so the engine's lock is what refuses.
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        refusal("EngineOpen")
    );
}

/// A database with one node, open.
fn create_written(path: &Path) -> Storage {
    let database = Storage::create(path).unwrap();
    database
        .create_node(Vec::new(), grax_core::PropMap::new())
        .unwrap();
    database
}

#[test]
fn a_handle_in_this_process_keeps_its_claim_and_the_host_runs_after_its_release() {
    in_child(
        "a_handle_in_this_process_keeps_its_claim_and_the_host_runs_after_its_release",
        held_here,
    );
}

fn held_here() {
    let fixture = Fixture::new();
    let database = create_written(&fixture.store());
    let rows = database.store_rows_for_test().unwrap();

    for _ in 0..2 {
        assert_refused(&fixture.root, "BeforeEngine");
        assert!(path_is_claimed_for_test(&fixture.store()).unwrap());
        assert_eq!(database.store_rows_for_test().unwrap(), rows);
    }
    assert_binary_refused(&fixture.root);
    assert!(path_is_claimed_for_test(&fixture.store()).unwrap());
    assert_eq!(database.store_rows_for_test().unwrap(), rows);

    drop(database);
    let (run, text) = run(&fixture.root);
    assert_eq!(run.exit_class(), ExitClass::Clean, "{text}");
    assert!(!path_is_claimed_for_test(&fixture.store()).unwrap());
}

/// A file beside the store, through which the holder and its parent take turns.
fn marker(store: &Path, name: &str) -> PathBuf {
    store.with_extension(name)
}

/// Publish `name` whole, so that a reader never sees part of it.
fn publish(store: &Path, name: &str) {
    let temporary = marker(store, "tmp");
    std::fs::write(&temporary, name).unwrap();
    std::fs::rename(&temporary, marker(store, name)).unwrap();
}

/// Wait for `name`, or fail after `bound`.
fn await_marker(store: &Path, name: &str, bound: Duration) {
    let deadline = Instant::now() + bound;
    while !marker(store, name).exists() {
        assert!(Instant::now() < deadline, "no `{name}` in time");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The holder. Run without its variable it does nothing, so a bare run of the test passes. It holds
/// the store it is given, answers one request to show that it still does, and releases when told.
#[test]
fn holder_entry() {
    let Some(store) = std::env::var_os(HELD).map(PathBuf::from) else {
        return;
    };
    let database = Storage::open(&store).unwrap();
    let rows = database.store_rows_for_test().unwrap();
    publish(&store, "ready");

    await_marker(&store, "check", HOLDER_LIFE);
    assert!(path_is_claimed_for_test(&store).unwrap());
    assert_eq!(database.store_rows_for_test().unwrap(), rows);
    database
        .create_node(Vec::new(), grax_core::PropMap::new())
        .unwrap();
    publish(&store, "checked");

    await_marker(&store, "stop", HOLDER_LIFE);
    drop(database);
}

#[test]
fn another_process_keeps_the_store_it_holds_and_the_host_returns() {
    in_child(
        "another_process_keeps_the_store_it_holds_and_the_host_returns",
        held_elsewhere,
    );
}

fn held_elsewhere() {
    let fixture = Fixture::new();
    let store = fixture.store();
    drop(create_written(&store));
    // Dropped, and so killed, before the fixture is removed.
    let holder = this_test("holder_entry", HELD, &store);
    await_marker(&store, "ready", STEP);

    assert_refused(&fixture.root, "EngineOpen");

    assert_binary_refused(&fixture.root);

    // The host took no claim here, and a third contender is still refused.
    assert!(!path_is_claimed_for_test(&store).unwrap());
    let third = Storage::open(&store).map(drop);
    assert!(
        matches!(third, Err(StorageError::DatabaseBusy { .. })),
        "{third:?}"
    );

    publish(&store, "check");
    await_marker(&store, "checked", STEP);
    publish(&store, "stop");
    passed(&holder.finish(STEP));
    // The node the store was made with and the one the holder wrote after the refusals.
    let rows = Storage::open(&store)
        .unwrap()
        .store_rows_for_test()
        .unwrap();
    let nodes = rows.iter().find(|(family, _)| *family == "nodes").unwrap();
    assert_eq!(nodes.1.len(), 2);
}
