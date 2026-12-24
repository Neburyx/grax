//! `grax-server` itself, failing in the ways the selectors and a taken port reach, over a database
//! it creates and over one that is there: it ends by itself with the class's exit number, says that
//! it released the database, and the path opens again.
//!
//! The operating system frees a lock with the process that held it, so it is the `released` line,
//! not the open, that shows the release; that no claim and no clone is left is shown in process.
#![cfg(unix)]

use std::io::Read;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use grax_storage::Database;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Longest one run of the binary may take.
const BOUND: Duration = Duration::from_secs(30);

const PANICKED: (i32, &str) = (6, "task_panicked");
const REFUSED: (i32, &str) = (4, "service_refused");

/// A selector, the exit it gives and the start of its `detail=`.
type Selected = (&'static str, (i32, &'static str), &'static str);

const REFUSALS: [Selected; 8] = [
    ("scheduler-fail", (3, "storage_refused"), "io "),
    ("facade-refused", REFUSED, "service error=Resource"),
    ("log-refused", REFUSED, "logging error=AlreadyInitialized"),
    ("identity-line", REFUSED, "logging error=BrokenPipe"),
    ("grpc-line", REFUSED, "logging error=BrokenPipe"),
    ("report-line", REFUSED, "logging error=BrokenPipe"),
    ("service-claimed", REFUSED, "service error=Core"),
    ("service-capacity", REFUSED, "service error=Resource"),
];

const PANICS: [Selected; 5] = [
    (
        "scheduler-panic",
        PANICKED,
        "startup location=scheduler.rs:",
    ),
    ("facade-panic", PANICKED, "startup location=selectors.rs:"),
    ("service-panic", PANICKED, "startup location=hosted.rs:"),
    ("handover-panic", PANICKED, "serving location=selectors.rs:"),
    ("serving-panic", PANICKED, "serving location=selectors.rs:"),
];

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    /// With `existing`, the database is there before the run.
    fn new(label: &str, existing: bool) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-partial-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let fixture = Self { root, cleanup };
        if existing {
            drop(Database::create(fixture.database()).unwrap());
        }
        fixture
    }

    /// Where the binary puts its database when it is run in `root`.
    fn database(&self) -> PathBuf {
        self.root.join("grax.db")
    }

    fn remove(self) {
        std::fs::remove_dir_all(&self.root).unwrap();
        self.cleanup.checked_cleanup().unwrap();
    }
}

/// What a run of the binary left.
struct Ran {
    code: Option<i32>,
    output: String,
    error: String,
}

impl Ran {
    /// The lines of standard error that hold `part`.
    fn said(&self, part: &str) -> usize {
        said(&self.error, part)
    }
}

fn said(text: &str, part: &str) -> usize {
    text.lines().filter(|line| line.contains(part)).count()
}

fn drain(stream: impl Read + Send + 'static) -> JoinHandle<String> {
    std::thread::spawn(move || {
        let mut stream = stream;
        let mut text = String::new();
        stream.read_to_string(&mut text).unwrap();
        text
    })
}

/// Run the binary in `root` on any free ports, then `settings`, and wait for it to end by itself.
/// It is sent no signal: a run that serves is ended at the bound and fails the test.
fn run(root: &Path, selector: Option<&str>, settings: &[&str]) -> Ran {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    if let Some(selector) = selector {
        command.env("GRAX_HOST_SELECTOR", selector);
    }
    let ports = ["server.listen", "server.grpc_listen"];
    for port in ports {
        if !settings.iter().any(|setting| setting.starts_with(port)) {
            command.args(["--set", &format!("{port}=127.0.0.1:0")]);
        }
    }
    for setting in settings {
        command.args(["--set", setting]);
    }
    let mut child = command
        .current_dir(root)
        .env("RUST_BACKTRACE", "0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let output = drain(child.stdout.take().unwrap());
    let error = drain(child.stderr.take().unwrap());
    let bound = Instant::now() + BOUND;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() >= bound {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let output = output.join().unwrap();
    let error = error.join().unwrap();
    let Some(status) = status else {
        panic!("{selector:?} {settings:?}: the run did not end by itself: {error}");
    };
    Ran {
        code: status.code(),
        output,
        error,
    }
}

/// One failed start: its exit, its one failure line, the release it says and a path that opens.
fn assert_failed(
    fixture: &Fixture,
    ran: &Ran,
    (code, class): (i32, &str),
    detail: &str,
    context: &str,
) {
    let error = &ran.error;
    assert_eq!(ran.code, Some(code), "{context}: {error}");
    assert_eq!(ran.said("event=failed "), 1, "{context}: {error}");
    let failed = format!("event=failed exit={class} detail={detail}");
    assert_eq!(ran.said(&failed), 1, "{context}: {error}");
    let released = "event=database_close status=released";
    assert_eq!(ran.said(released), 1, "{context}: {error}");
    assert_opens(fixture, context);
}

fn assert_opens(fixture: &Fixture, context: &str) {
    drop(Database::open(fixture.database()).unwrap_or_else(|why| panic!("{context}: {why}")));
}

fn selected(cases: &[Selected]) {
    for &(name, exit, detail) in cases {
        for existing in [false, true] {
            let fixture = Fixture::new(name, existing);
            let context = format!("{name} existing={existing}");
            let ran = run(&fixture.root, Some(name), &[]);
            let selector = format!("event=selector name={name}");
            assert_eq!(ran.said(&selector), 1, "{context}: {}", ran.error);
            assert_failed(&fixture, &ran, exit, detail, &context);
            fixture.remove();
        }
    }
}

#[test]
fn a_refused_start_exits_with_its_class_and_releases_the_database() {
    selected(&REFUSALS);
}

#[test]
fn a_panicking_start_exits_with_its_class_and_releases_the_database() {
    selected(&PANICS);
}

#[test]
fn a_taken_port_exits_with_its_class_and_releases_the_database() {
    for (protocol, key) in [("http", "server.listen"), ("grpc", "server.grpc_listen")] {
        for existing in [false, true] {
            let fixture = Fixture::new(protocol, existing);
            let context = format!("{protocol} taken existing={existing}");
            let taken = TcpListener::bind("127.0.0.1:0").unwrap();
            let setting = format!("{key}={}", taken.local_addr().unwrap());
            let ran = run(&fixture.root, None, &[&setting]);
            let detail = format!("listener protocol={protocol} error=AddrInUse");
            assert_failed(
                &fixture,
                &ran,
                (5, "listener_bind_failure"),
                &detail,
                &context,
            );
            let error = &ran.error;
            assert_eq!(ran.said("event=selector "), 0, "{context}: {error}");
            // HTTP is bound first: it listens, and is stopped, only when gRPC's port is the taken one.
            let started = usize::from(protocol == "grpc");
            let listening = "event=listening protocol=";
            assert_eq!(ran.said(listening), started, "{context}: {error}");
            let ended = "event=listener protocol=http outcome=Stopped";
            assert_eq!(ran.said(ended), started, "{context}: {error}");
            fixture.remove();
        }
    }
}

/// A required line refused with the log in JSON on standard output, where it goes to both streams:
/// each refuses it, and the failure is said in JSON on both.
#[test]
fn a_line_refused_on_both_streams_in_json_releases_the_database() {
    for existing in [false, true] {
        let fixture = Fixture::new("json", existing);
        let context = format!("json existing={existing}");
        let settings = ["logging.format=json", "logging.destination=stdout"];
        let ran = run(&fixture.root, Some("identity-line"), &settings);
        let (output, error) = (&ran.output, &ran.error);
        assert_eq!(ran.code, Some(4), "{context}: {error}");
        let failed = r#""event":"failed","exit":"service_refused","detail":"logging""#;
        for text in [output, error] {
            assert_eq!(
                said(text, "event=selector name=identity-line"),
                1,
                "{context}: {text}"
            );
            assert_eq!(said(text, failed), 1, "{context}: {text}");
            assert_eq!(said(text, r#""event":"identity""#), 0, "{context}: {text}");
        }
        let released = "event=database_close status=released";
        assert_eq!(ran.said(released), 1, "{context}: {error}");
        assert_opens(&fixture, &context);
        fixture.remove();
    }
}
