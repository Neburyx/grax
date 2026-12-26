//! A stop of the built server while its work is held: what is durable is waited for past every
//! limit, a read that never ends is not, and a request that never arrives costs the class only.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use grax_storage::{Database, StorageError};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::WIRE_VERSION;

#[allow(dead_code)] // `http` is for the statements that are not held
#[path = "support/query.rs"]
mod query;

use query::{handle, http, BOUND};

/// The limits the runs are given, in milliseconds. The close has the shortest it may, which only
/// the file can set.
const LIMITS: [&str; 6] = [
    "--set",
    "shutdown.reader_drain_ms=2000",
    "--set",
    "shutdown.transport_join_ms=2000",
    "--set",
    "shutdown.runtime_teardown_ms=1000",
];
const CONFIG: &str = "config_version = 1\n[storage]\nclose_time_limit_ms = 1000\n";
/// Longer than every limit of a shutdown, one after another: those above, the log's join at its
/// default of 5 s and the 5 s added to the teardown limit for a forced end.
const PAST_EVERY_LIMIT: Duration = Duration::from_secs(18);

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-shutdown-holds-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(root.join("holds")).unwrap();
        std::fs::write(root.join("grax.toml"), CONFIG).unwrap();
        Self { root, cleanup }
    }

    /// Configure a backup root, outside the database directory, and give it.
    fn backup_root(&self) -> PathBuf {
        let backups = self.root.join("backups");
        std::fs::create_dir(&backups).unwrap();
        let config = format!("{CONFIG}backup_root = '{}'\n", backups.display());
        std::fs::write(self.root.join("grax.toml"), config).unwrap();
        backups
    }

    fn database(&self) -> PathBuf {
        self.root.join("grax.db")
    }

    fn arrived(&self, hold: &str) {
        let path = self.root.join("holds").join(format!("arrived-{hold}"));
        let until = Instant::now() + BOUND;
        while !path.exists() {
            assert!(Instant::now() < until, "nothing came to the {hold} hold");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn release(&self, hold: &str) {
        let path = self.root.join("holds").join(format!("release-{hold}"));
        std::fs::write(path, "").unwrap();
    }

    /// The server still has the database.
    fn assert_in_use(&self) {
        let refused = Database::open(self.database()).err();
        assert!(
            matches!(refused, Some(StorageError::DatabaseBusy { .. })),
            "{refused:?}"
        );
    }

    /// Open what the ended server left, see its `nodes` and remove everything.
    fn remove_holding(self, nodes: u64) {
        let database = Database::open(self.database()).expect("the database is free");
        assert_eq!(database.node_count().unwrap(), nodes);
        drop(database);
        std::fs::remove_dir_all(&self.root).unwrap();
        self.cleanup.checked_cleanup().unwrap();
    }
}

/// A running server, ended when dropped. Its error stream is read line by line.
struct Server {
    child: Child,
    lines: Receiver<String>,
    text: String,
    address: SocketAddr,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    /// Start the server over `fixture`, with `selector` if one is named, and see it listen.
    fn start(fixture: &Fixture, selector: Option<&str>) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
        for (name, _) in std::env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"GRAX_") {
                command.env_remove(name);
            }
        }
        command
            .args(["--config", "grax.toml"])
            .args(LIMITS)
            .current_dir(&fixture.root)
            .env("GRAX_SERVER_LISTEN", "127.0.0.1:0")
            .env("GRAX_SERVER_GRPC_LISTEN", "127.0.0.1:0")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(selector) = selector {
            command
                .env("GRAX_HOST_SELECTOR", selector)
                .env("GRAX_HOST_HOLD_DIR", fixture.root.join("holds"));
        }
        let mut child = command.spawn().unwrap();
        let stream = BufReader::new(child.stderr.take().unwrap());
        let (said, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in stream.lines() {
                if said.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        let mut server = Server {
            child,
            lines,
            text: String::new(),
            address: SocketAddr::from(([127, 0, 0, 1], 0)),
        };
        let http = server.line("event=listening protocol=http address=");
        let address = http.split_once("address=").expect("an address").1;
        server.address = address.parse().unwrap();
        server.line("event=listening protocol=grpc address=");
        server
    }

    /// The next line that holds `wanted`.
    fn line(&mut self, wanted: &str) -> String {
        let until = Instant::now() + BOUND;
        loop {
            let left = until.saturating_duration_since(Instant::now());
            let line = self.lines.recv_timeout(left);
            let line = line.unwrap_or_else(|_| panic!("never said {wanted}: {}", self.text));
            self.text.push_str(&line);
            self.text.push('\n');
            if line.contains(wanted) {
                return line;
            }
        }
    }

    fn terminate(&self) {
        let id = self.child.id().to_string();
        let sent = Command::new("kill").args(["-s", "TERM", &id]).status();
        assert!(sent.expect("kill runs").success());
    }

    /// Ask it to stop, let every limit pass and see that it is still there and still stopping: it
    /// answers a second signal.
    fn stop_and_outlast_every_limit(&mut self) {
        self.terminate();
        // The time passing is what is tested; nothing is ordered by it.
        thread::sleep(PAST_EVERY_LIMIT);
        assert_eq!(self.child.try_wait().unwrap(), None, "{}", self.text);
        self.terminate();
        self.line("event=waiting detail=still_stopping");
        assert!(!self.text.contains("event=exit "), "{}", self.text);
    }

    /// The exit number and everything written to the error stream.
    fn end(mut self) -> (Option<i32>, String) {
        let until = Instant::now() + BOUND;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < until, "it did not exit: {}", self.text);
            thread::sleep(Duration::from_millis(10));
        };
        for line in self.lines.iter() {
            self.text.push_str(&line);
            self.text.push('\n');
        }
        (status.code(), std::mem::take(&mut self.text))
    }
}

/// Send `body` to `path` on a thread of its own, which gives whatever came back once the server
/// closes the connection.
fn post(address: SocketAddr, path: &'static str, body: String) -> JoinHandle<String> {
    thread::spawn(move || {
        let mut stream = TcpStream::connect_timeout(&address, BOUND).unwrap();
        stream
            .set_read_timeout(Some(PAST_EVERY_LIMIT + BOUND))
            .unwrap();
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut answer = Vec::new();
        // A server that ends may reset the connection instead of closing it.
        let _ = stream.read_to_end(&mut answer);
        String::from_utf8_lossy(&answer).into_owned()
    })
}

/// Send `statement` on a thread of its own, which gives whatever came back once the server closes
/// the connection.
fn send(
    address: SocketAddr,
    call: u8,
    statement: &'static str,
    mode: &'static str,
) -> JoinHandle<String> {
    let body = format!(
        r#"{{"query_handle":"{}","statement":{statement:?},"params":{{}},"mode":"{mode}","framing":"json","format_version":{}}}"#,
        handle(call),
        WIRE_VERSION.0
    );
    post(address, "/query", body)
}

/// The host's lines begin with the engine's name, and `line` is what follows it.
fn says(text: &str, line: &str) {
    let ends = format!(" {line}");
    assert!(
        text.lines().any(|said| said.ends_with(&ends)),
        "{line}: {text}"
    );
}

/// A log line without the colour codes around its fields.
fn plain(line: &str) -> String {
    let mut parts = line.split('\x1b');
    let mut plain = parts.next().unwrap_or_default().to_string();
    for part in parts {
        plain.push_str(part.split_once('m').map_or(part, |(_, rest)| rest));
    }
    plain
}

/// The run's one line for a write the shutdown waited for says it committed and was answered, and
/// the server logged its request as a write answered with 200.
fn assert_write_answered(text: &str) {
    let said = " event=write status=Committed code=none delivered=true request_id=\"";
    let mut writes = text.lines().filter(|line| line.contains(" event=write "));
    let write = writes.next().expect("a write line");
    assert_eq!(writes.next(), None, "{text}");
    let id = write.split_once(said).expect("committed and answered").1;
    let id = id.strip_suffix('"').expect("a quoted id");
    assert!(!id.is_empty(), "{text}");
    let request = format!("request_id=\"{id}\"");
    let access = [
        "grax_server::access:",
        &request,
        "op=\"POST /query\"",
        "status=200",
        "lane=\"write\"",
    ];
    let logged = text
        .lines()
        .map(plain)
        .any(|line| access.iter().all(|part| line.contains(part)));
    assert!(logged, "{id}: {text}");
}

/// The exit line, which is the last.
fn ends_with(text: &str, result: &str) {
    let last = text.lines().last().expect("lines");
    assert!(last.ends_with(&format!(" event=exit {result}")), "{text}");
}

#[test]
fn a_held_commit_is_waited_for_and_a_read_that_never_ends_keeps_the_database_unclosed() {
    let fixture = Fixture::new("commit-and-read");
    let mut server = Server::start(&fixture, Some("hold-read-and-commit"));
    let commit = send(server.address, 1, "CREATE (:A)", "write");
    fixture.arrived("commit");
    let read = send(server.address, 2, "MATCH (n) RETURN n", "read");
    fixture.arrived("read");

    server.stop_and_outlast_every_limit();
    fixture.assert_in_use();
    assert!(!commit.is_finished(), "answered before it committed");
    assert!(!read.is_finished(), "the read was let go");

    let released = Instant::now();
    fixture.release("commit");
    let answer = commit.join().unwrap();
    let (code, text) = server.end();
    // The reader drain, the transport join, the teardown, and room for a loaded machine.
    let taken = released.elapsed();
    assert!(taken < Duration::from_secs(15), "{taken:?}: {text}");
    read.join().unwrap();

    assert_eq!(code, Some(7), "{text}");
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.contains(r#""rows_returned":1"#), "{answer}");
    assert_write_answered(&text);
    says(&text, "event=writes recorded=1 unpublished=0");
    says(
        &text,
        "event=shutdown_step step=FinishCommits outcome=Completed",
    );
    says(
        &text,
        "event=shutdown_step step=DrainReaders outcome=TimedOut",
    );
    says(
        &text,
        "event=database_close status=not_completed close=ReadersOutstanding",
    );
    ends_with(
        &text,
        "exit=shutdown_step_failed result=failed_steps release=not_completed",
    );
    fixture.remove_holding(1);
}

#[test]
fn held_maintenance_is_waited_for_past_every_limit() {
    let fixture = Fixture::new("maintenance");
    let mut server = Server::start(&fixture, Some("hold-maintenance"));
    http(server.address, 1, "CREATE (:P {v: 1})", "write");
    let index = send(server.address, 2, "CREATE INDEX ON :P(v)", "write");
    fixture.arrived("maintenance");

    server.stop_and_outlast_every_limit();
    fixture.assert_in_use();

    fixture.release("maintenance");
    let (code, text) = server.end();
    index.join().unwrap();
    assert_eq!(code, Some(0), "{text}");
    says(
        &text,
        "event=shutdown_step step=StopScheduler outcome=Completed",
    );
    says(&text, "event=database_close status=released");
    fixture.remove_holding(1);
}

#[test]
fn a_request_still_arriving_at_the_join_limit_fails_the_run_and_the_database_is_released() {
    let fixture = Fixture::new("join");
    let server = Server::start(&fixture, None);
    let mut stream = TcpStream::connect_timeout(&server.address, BOUND).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    let head = "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
                Content-Length: 100\r\nExpect: 100-continue\r\n\r\n";
    stream.write_all(head.as_bytes()).unwrap();
    // Sent once the server reads for the body: the request is being served from here on.
    let mut interim = [0; 25];
    stream.read_exact(&mut interim).unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    stream.write_all(b"{").unwrap();

    server.terminate();
    let (code, text) = server.end();
    assert_eq!(code, Some(7), "{text}");
    says(&text, "event=listener protocol=http outcome=TimedOut");
    says(&text, "event=database_close status=released");
    let failed = "event=failed exit=shutdown_step_failed detail=listener protocol=http \
                  outcome=TimedOut health=healthy";
    says(&text, failed);
    ends_with(
        &text,
        "exit=shutdown_step_failed result=failed_steps release=released",
    );
    fixture.remove_holding(0);
}

#[test]
fn the_built_server_backs_up_and_a_held_backup_is_waited_for_past_every_limit() {
    let fixture = Fixture::new("backup");
    let backups = fixture.backup_root();
    let version = WIRE_VERSION.0;
    let compaction = format!(r#"{{"format_version":{version}}}"#);
    let backup = |label: &str| format!(r#"{{"format_version":{version},"label":"{label}"}}"#);

    let server = Server::start(&fixture, None);
    http(server.address, 1, "CREATE (:A)", "write");
    for (path, body) in [
        ("/admin/compaction", compaction),
        ("/admin/backup", backup("nightly")),
    ] {
        let answer = post(server.address, path, body).join().unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{path}: {answer}");
    }
    server.terminate();
    let (code, text) = server.end();
    assert_eq!(code, Some(0), "{text}");
    let mode = std::fs::metadata(backups.join("nightly"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o077, 0, "{mode:o}");
    let copy = Database::open(backups.join("nightly")).expect("the backup opens");
    assert_eq!(copy.node_count().unwrap(), 1);
    drop(copy);

    let mut server = Server::start(&fixture, Some("hold-backup"));
    let held = post(server.address, "/admin/backup", backup("held"));
    fixture.arrived("backup");

    server.stop_and_outlast_every_limit();
    fixture.assert_in_use();
    assert!(!backups.join("held").exists());

    fixture.release("backup");
    let (code, text) = server.end();
    let answer = held.join().unwrap();
    assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");
    assert!(answer.contains(r#""refusal":"cancelled""#), "{answer}");
    assert_eq!(code, Some(0), "{text}");
    says(&text, "event=database_close status=released");
    // The stop cancelled it: nothing was published and nothing is left behind.
    let left: Vec<_> = std::fs::read_dir(&backups)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(left, ["nightly"], "{text}");
    fixture.remove_holding(1);
}
