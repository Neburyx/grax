//! Process-global proofs of the host entry, each in its own bounded child.

use std::io::{self, Write};
use std::panic::{self, catch_unwind};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::{
    after_panics, contained, logging, printable_location, run_host, Diagnostics, ExitClass,
    Failure, HostInput, Panics,
};
use crate::panic_hook::{take_stashed_location, ExecutionUnitPanicGuard};

const CHILD: &str = "GRAX_TEST_HOST_CHILD";
const SECRET: &str = "SECRET_STARTUP_PAYLOAD";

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

fn panicking_run() -> (ExitClass, String) {
    run_with(|| panic!("{SECRET}"))
}

fn run_with(probe: fn()) -> (ExitClass, String) {
    let error = Captured::default();
    grax_storage::raise_open_file_limit();
    let mut input = HostInput::new(
        Vec::new(),
        Vec::new(),
        None,
        Box::new(io::sink()),
        Box::new(error.clone()),
    );
    input.startup_probe = Some(probe);
    let class = run_host(input).exit_class();
    let text = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
    (class, text)
}

static EARLIER: AtomicUsize = AtomicUsize::new(0);
static LATER: AtomicUsize = AtomicUsize::new(0);

fn child_body() {
    panic::set_hook(Box::new(|_| {
        EARLIER.fetch_add(1, Ordering::SeqCst);
    }));
    let (class, text) = panicking_run();
    assert_eq!(class, ExitClass::TaskPanicked);
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert_eq!(lines[0], "engine_identity=rocksdb event=starting");
    let location = lines[1]
        .strip_prefix(
            "engine_identity=rocksdb event=failed exit=task_panicked detail=startup location=",
        )
        .unwrap_or_else(|| panic!("{text}"));
    assert!(location.starts_with("tests.rs:"), "{location}");
    assert!(!text.contains(SECRET), "{text}");
    assert_eq!(EARLIER.load(Ordering::SeqCst), 0, "a contained panic");

    // A panic that is not the host's still reaches the hook that was there.
    assert!(catch_unwind(|| panic!("elsewhere")).is_err());
    assert_eq!(EARLIER.load(Ordering::SeqCst), 1);
    stale_locations_are_not_reported();

    // A later run does not install again over a hook set since.
    panic::set_hook(Box::new(|_| {
        LATER.fetch_add(1, Ordering::SeqCst);
    }));
    let (class, text) = panicking_run();
    assert_eq!(class, ExitClass::TaskPanicked);
    assert!(
        text.ends_with("location=unknown health=unknown\n"),
        "{text}"
    );
    assert_eq!(LATER.load(Ordering::SeqCst), 1);
    let _ = panic::take_hook();
}

struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        panic!("{SECRET}");
    }
}

/// `resume_unwind` does not run the hook, so it has no location of its own.
fn stale_locations_are_not_reported() {
    // A location left on this thread by some other contained panic.
    let leave = || {
        let _guard = ExecutionUnitPanicGuard::new();
        assert!(catch_unwind(|| panic!("left behind")).is_err());
    };
    leave();
    let bypassed: Result<(), _> = contained(|| panic::resume_unwind(Box::new(SECRET)));
    assert_eq!(bypassed, Err(None));
    leave();
    let (class, text) = run_with(|| panic::resume_unwind(Box::new(SECRET)));
    assert_eq!(class, ExitClass::TaskPanicked);
    assert!(
        text.ends_with("location=unknown health=unknown\n"),
        "{text}"
    );

    // Disposing of a payload that panics again leaves none behind either.
    assert!(contained(|| panic::panic_any(Bomb)).is_err());
    assert_eq!(take_stashed_location(), None);
    assert!(contained(|| ()).is_ok());
}

fn unguarded_run() {
    use crate::panic_hook::tests::{earlier_calls, install_over_counter, MARKER};

    install_over_counter();
    grax_storage::raise_open_file_limit();
    let mut input = HostInput::new(
        Vec::new(),
        Vec::new(),
        None,
        Box::new(io::sink()),
        Box::new(io::sink()),
    );
    input.unguarded_probe = Some(|| panic!("{MARKER}"));
    assert!(catch_unwind(panic::AssertUnwindSafe(|| run_host(input))).is_err());
    assert_eq!(earlier_calls(), 0);
    // The thread is the caller's again.
    assert!(catch_unwind(|| panic!("elsewhere")).is_err());
    assert_eq!(earlier_calls(), 1);
}

#[test]
fn an_unguarded_panic_in_run_host_writes_no_message() {
    use crate::panic_hook::tests::{assert_one_line, in_child};

    if let Some(lines) = in_child(
        "host::tests::an_unguarded_panic_in_run_host_writes_no_message",
        unguarded_run,
    ) {
        assert_one_line(&lines, "host", "tests.rs");
    }
}

#[test]
fn a_printed_location_is_a_bounded_file_name_and_line() {
    for (location, printed) in [
        ("crates/grax-server/src/host.rs:12", "host.rs:12"),
        ("/Users/private name/src/stream.rs:7", "stream.rs:7"),
        ("C:\\Users\\private\\stream.rs:7", "stream.rs:7"),
        ("/a/bad name\n\tx=1\u{1b}.rs:3", "bad_name__x_1_.rs:3"),
        ("src/é.rs:4", "_.rs:4"),
        ("", "unknown"),
        ("<unknown>", "unknown"),
    ] {
        assert_eq!(printable_location(location), printed, "{location:?}");
    }
    let long = format!("/x/{}:9", "a".repeat(65));
    assert_eq!(printable_location(&long), format!("{}:9", "a".repeat(64)));
}

#[test]
fn a_startup_panic_is_contained_and_leaves_other_panics_alone() {
    if std::env::var_os(CHILD).is_some() {
        return child_body();
    }
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "host::tests::a_startup_panic_is_contained_and_leaves_other_panics_alone",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env("RUST_BACKTRACE", "0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let bound = Instant::now() + Duration::from_secs(60);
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
    assert!(!shown.contains(SECRET), "{shown}");
}

#[test]
fn a_panic_replaces_only_a_clean_class_and_a_failed_step() {
    use ExitClass::{
        Clean, ConfigurationInvalid, ListenerBindFailure, ServiceRefused, ShutdownStepFailed,
        StorageRefused, TaskPanicked,
    };

    let none = Panics::default();
    let signals = Panics {
        signals: true,
        ..none
    };
    let log = Panics { log: true, ..none };
    let threads = Panics {
        threads: true,
        ..none
    };
    let every = Panics {
        signals: true,
        log: true,
        threads: true,
    };
    // The line names the first of these that happened.
    let sources = [
        (none, ""),
        (signals, "detail=signals thread=grax-signals"),
        (log, "detail=log_close log=panicked"),
        (threads, "detail=panic source=thread"),
        (every, "detail=signals thread=grax-signals"),
    ];
    for (class, after) in [
        (Clean, TaskPanicked),
        (ConfigurationInvalid, ConfigurationInvalid),
        (StorageRefused, StorageRefused),
        (ServiceRefused, ServiceRefused),
        (ListenerBindFailure, ListenerBindFailure),
        (TaskPanicked, TaskPanicked),
        (ShutdownStepFailed, TaskPanicked),
    ] {
        for (panics, said_of_it) in sources {
            let error = Captured::default();
            let mut diagnostics = Diagnostics {
                stream: logging::SharedStream::new(Box::new(error.clone())),
                abandoned: false,
                required: None,
                engine: "rocksdb",
                health: None,
                watchdog: super::watchdog::Watchdog::default(),
            };

            let decided = after_panics(class, false, panics, &mut diagnostics);

            let expected = if panics.any() { after } else { class };
            assert_eq!(decided, expected, "{class:?} {panics:?}");
            let line =
                format!(
                "engine_identity=rocksdb event=failed exit=task_panicked {said_of_it} health=unknown\n"
            );
            let said = String::from_utf8(error.0.lock().unwrap().clone()).unwrap();
            let changed = decided != class;
            assert_eq!(
                said,
                if changed { line.as_str() } else { "" },
                "{class:?} {panics:?}"
            );
            // A failure not yet said takes the same class, and keeps its own words.
            let failure = panics.raise(Failure::new("shutdown", "x").with_class(class));
            assert_eq!(failure.class, expected, "{class:?} {panics:?}");
            assert_eq!(failure.detail, "shutdown");
        }
    }
}
