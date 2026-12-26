//! The `grax-server` binary over a database an earlier run left, as a client of the next run reads
//! it: after a clean stop, whose close flushes what is held in memory, and after the process was
//! killed, when the next open has to replay the log.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_index_list, decode_response, decode_schema_response, from_json, WireCell, WireErrorCode,
    WireQueryHandle, WireResponseBody, WireTerminalBody, WireTerminalEnvelope, WIRE_VERSION,
};

const BOUND: Duration = Duration::from_secs(60);

/// The changes every run here starts from: creations, an update, a deletion with its edges and an
/// index. Each is acknowledged before the next is sent.
const CHANGES: [&str; 7] = [
    r#"CREATE (:Person {name: "Ada", age: 36})"#,
    r#"CREATE (:Person {name: "Grace", age: 45})"#,
    r#"CREATE (:Person {name: "Gone", age: 1})-[:KNOWS {since: 1}]->(:Person {name: "Alan", age: 41})"#,
    r#"MATCH (a:Person {name: "Ada"}), (b:Person {name: "Grace"}) CREATE (a)-[:KNOWS {since: 1843}]->(b)"#,
    r#"MATCH (p:Person {name: "Grace"}) SET p.age = 46"#,
    r#"MATCH (p:Person {name: "Gone"}) DETACH DELETE p"#,
    "CREATE INDEX ON :Person(name)",
];

/// Fails during execution: the delete is refused because the node still has an edge, after a
/// property was set. Nothing of it may be seen later.
const REFUSED: &str = r#"MATCH (p:Person {name: "Ada"}) SET p.unsaved = 1 DELETE p"#;

const PEOPLE: &str = "MATCH (p:Person) RETURN p.name AS name, p.age AS age ORDER BY name";
const KNOWS: &str =
    "MATCH (a:Person)-[k:KNOWS]->(b:Person) RETURN a.name, k.since, b.name ORDER BY a.name";
const BY_NAME: &str = r#"MATCH (p:Person {name: "Grace"}) RETURN p.age AS age"#;

/// A running binary. It is killed if the test leaves it behind.
struct Server {
    child: Child,
    error: Option<JoinHandle<String>>,
    http: SocketAddr,
}

impl Server {
    /// Start the binary in `root` and wait until it listens on both transports.
    fn start(root: &Path) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
        for (name, _) in std::env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"GRAX_") {
                command.env_remove(name);
            }
        }
        let mut child = command
            .env("GRAX_SERVER_LISTEN", "127.0.0.1:0")
            .env("GRAX_SERVER_GRPC_LISTEN", "127.0.0.1:0")
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stream = BufReader::new(child.stderr.take().unwrap());
        let (listening, listens) = mpsc::channel();
        let error = thread::spawn(move || {
            let mut text = String::new();
            for line in stream.lines() {
                let line = line.unwrap();
                text.push_str(&line);
                text.push('\n');
                if line.contains("event=listening protocol=grpc ") {
                    let said = "event=listening protocol=http address=";
                    let http = text.lines().find_map(|line| line.split_once(said));
                    let http: SocketAddr = http.expect("an address line").1.parse().unwrap();
                    listening.send(http).unwrap();
                }
            }
            text
        });
        let http = listens.recv_timeout(BOUND);
        let mut server = Self {
            child,
            error: Some(error),
            http: SocketAddr::from(([127, 0, 0, 1], 0)),
        };
        match http {
            Ok(http) => server.http = http,
            Err(_) => panic!("the server did not listen: {}", server.kill().1),
        }
        server
    }

    fn wait(&mut self) -> (ExitStatus, String) {
        let deadline = Instant::now() + BOUND;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "the server did not exit");
            thread::sleep(Duration::from_millis(10));
        };
        (status, self.error.take().unwrap().join().unwrap())
    }

    /// Ask it to stop and give its standard error, after a clean exit that released the database.
    fn stop(mut self) -> String {
        let id = self.child.id().to_string();
        let sent = Command::new("kill").args(["-s", "TERM", &id]).status();
        assert!(sent.expect("kill runs").success());
        let (status, error) = self.wait();
        assert_eq!(status.code(), Some(0), "{error}");
        let released = error
            .lines()
            .any(|line| line.ends_with(" event=database_close status=released"));
        assert!(released, "{error}");
        error
    }

    fn kill(&mut self) -> (ExitStatus, String) {
        self.child.kill().unwrap();
        self.wait()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One request on a connection of its own. `Err` where no whole answer came back.
fn send(
    address: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
) -> std::io::Result<(u16, String)> {
    let mut stream = TcpStream::connect_timeout(&address, BOUND)?;
    stream.set_read_timeout(Some(BOUND))?;
    let length = body.len();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {length}\r\nConnection: close\r\n\r\n{body}"
    );
    stream.write_all(request.as_bytes())?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer)?;
    let cut = || std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
    let (head, body) = answer.split_once("\r\n\r\n").ok_or_else(cut)?;
    let status = head.split(' ').nth(1).and_then(|word| word.parse().ok());
    Ok((status.ok_or_else(cut)?, body.to_owned()))
}

/// Send `statement`, under a handle no other call here has used.
fn query(address: SocketAddr, statement: &str) -> std::io::Result<(u16, String)> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut handle = [0; 16];
    handle[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    let handle = WireQueryHandle::from_bytes(handle);
    let body = format!(
        r#"{{"query_handle":"{}","statement":{statement:?},"params":{{}},"mode":"auto","framing":"json","format_version":{}}}"#,
        handle.as_str(),
        WIRE_VERSION.0
    );
    send(address, "POST", "/query", &body)
}

/// The answer to a statement that must succeed.
fn run(address: SocketAddr, statement: &str) -> WireResponseBody {
    let (status, body) = query(address, statement).unwrap();
    assert_eq!(status, 200, "{statement}: {body}");
    decode_response(body.as_bytes()).expect("a response").body
}

fn rows(address: SocketAddr, statement: &str) -> Vec<Vec<WireCell>> {
    match run(address, statement) {
        WireResponseBody::Rows { rows, .. } => rows,
        other => panic!("{statement}: expected rows, got {other:?}"),
    }
}

fn admin(address: SocketAddr, path: &str) -> String {
    let (status, body) = send(address, "GET", path, "").unwrap();
    assert_eq!(status, 200, "{path}: {body}");
    body
}

/// Make [`CHANGES`], try [`REFUSED`] and wait for the index.
fn change(address: SocketAddr) {
    for statement in CHANGES {
        run(address, statement);
    }
    let (status, body) = query(address, REFUSED).unwrap();
    assert_ne!(status, 200, "{body}");
    let refused: WireTerminalEnvelope = from_json(&body).expect("an error");
    match refused.body {
        WireTerminalBody::Error { code, .. } => assert_eq!(code, WireErrorCode::NodeHasEdges),
        other => panic!("expected an error, got {other:?}"),
    }
    let deadline = Instant::now() + BOUND;
    loop {
        let listed = decode_index_list(admin(address, "/indexes").as_bytes()).expect("a list");
        let states = format!("{:?}", listed.indexes);
        if states.contains("Online") {
            break;
        }
        assert!(Instant::now() < deadline, "the index stayed {states}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// What a client can read of what [`CHANGES`] made: rows, the plan of the indexed statement,
/// the indexes and the names.
fn surface(address: SocketAddr) -> Vec<String> {
    let (status, plan) = query(address, &format!("EXPLAIN {BY_NAME}")).unwrap();
    assert_eq!(status, 200, "{plan}");
    let indexes = decode_index_list(admin(address, "/indexes").as_bytes()).expect("a list");
    let schema = decode_schema_response(admin(address, "/schema").as_bytes()).expect("a schema");
    vec![
        format!("{:?}", rows(address, PEOPLE)),
        format!("{:?}", rows(address, KNOWS)),
        format!("{:?}", rows(address, BY_NAME)),
        format!("index seek: {}", plan.contains("IndexSeekScan")),
        format!("{:?}", indexes.indexes),
        format!("{:?}", schema.labels),
        format!("{:?}", schema.relationship_types),
        format!("{:?}", schema.property_keys),
    ]
}

/// The surface itself is what [`CHANGES`] say, so that two equal readings are not two empty ones.
fn assert_changed(read: &[String]) {
    let text = |value: &str| WireCell::Str(value.to_owned());
    let person = |name: &str, age| vec![text(name), WireCell::Int(age)];
    let people = vec![person("Ada", 36), person("Alan", 41), person("Grace", 46)];
    assert_eq!(read[0], format!("{people:?}"));
    let knows = vec![vec![text("Ada"), WireCell::Int(1843), text("Grace")]];
    assert_eq!(read[1], format!("{knows:?}"));
    assert_eq!(read[2], format!("{:?}", vec![vec![WireCell::Int(46)]]));
    assert_eq!(read[3], "index seek: true");
    assert!(!read[7].contains("unsaved"), "{read:?}");
}

/// The figure the startup report of a run gives for `name`.
fn startup_figure(error: &str, name: &str) -> u64 {
    let mut lines = error.lines();
    let report = lines.find(|line| line.contains("event=startup_report "));
    let report = report.unwrap_or_else(|| panic!("no startup report: {error}"));
    assert!(report.contains(" database=opened "), "{report}");
    let value = report
        .split_whitespace()
        .find_map(|word| word.strip_prefix(name)?.strip_prefix('='));
    value.and_then(|value| value.parse().ok()).expect(name)
}

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-restart-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        Self { root, cleanup }
    }

    /// The write-ahead logs of the server's database.
    fn logs(&self) -> Vec<PathBuf> {
        std::fs::read_dir(self.root.join("grax.db"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|e| e == "log"))
            .collect()
    }

    fn log_bytes(&self) -> u64 {
        let logs = self.logs().into_iter();
        logs.map(|log| std::fs::metadata(log).unwrap().len()).sum()
    }

    fn empty_logs(&self) {
        let logs = self.logs();
        assert!(!logs.is_empty(), "no log to empty");
        for log in logs {
            std::fs::File::create(log).unwrap();
        }
    }

    fn remove(self) {
        std::fs::remove_dir_all(&self.root).unwrap();
        self.cleanup.checked_cleanup().unwrap();
    }
}

/// A released close has written what was in memory to the table files: with every log emptied
/// after it, the next run still reads the same.
#[test]
fn after_a_clean_stop_the_next_server_reads_the_same_without_the_log() {
    let fixture = Fixture::new("stopped");
    // Create the database in an earlier run, so that only the changes are at stake below.
    Server::start(&fixture.root).stop();
    let first = Server::start(&fixture.root);
    change(first.http);
    let before = surface(first.http);
    assert_changed(&before);
    first.stop();
    fixture.empty_logs();

    let second = Server::start(&fixture.root);
    assert_eq!(surface(second.http), before, "the close flushed");
    second.stop();
    fixture.remove();
}

/// Killed while a client is writing, the server has run no shutdown and no close. The next one
/// replays the log: every acknowledged change is there, at most the one unanswered write besides,
/// and it takes further writes.
#[test]
fn after_a_kill_the_next_server_reads_every_acknowledged_write() {
    const TICKS: &str = "MATCH (t:Tick) RETURN t.n AS n ORDER BY n";
    const ENOUGH: usize = 20;
    let fixture = Fixture::new("killed");
    let mut first = Server::start(&fixture.root);
    change(first.http);
    run(first.http, "CREATE (:Tick {n: 0})");
    let before = surface(first.http);
    assert_changed(&before);

    let acknowledged = Arc::new(AtomicUsize::new(1));
    let counted = Arc::clone(&acknowledged);
    let address = first.http;
    let writer = thread::spawn(move || {
        for n in 1.. {
            let write = format!("CREATE (:Tick {{n: {n}}})");
            let Ok((200, body)) = query(address, &write) else {
                break;
            };
            // An answer cut short by the kill is not an acknowledgement.
            if decode_response(body.as_bytes()).is_err() {
                break;
            }
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let deadline = Instant::now() + BOUND;
    while acknowledged.load(Ordering::SeqCst) < ENOUGH {
        assert!(!writer.is_finished(), "the writer stopped early");
        assert!(Instant::now() < deadline, "the writes did not arrive");
        thread::sleep(Duration::from_millis(1));
    }
    let (status, said) = first.kill();
    writer.join().unwrap();
    assert_eq!(status.signal(), Some(9), "{said}");
    for event in [
        "event=shutdown_step ",
        "event=database_close ",
        "event=exit ",
    ] {
        assert!(!said.contains(event), "{said}");
    }
    let acknowledged = acknowledged.load(Ordering::SeqCst);
    let logged = fixture.log_bytes();
    assert!(logged > 0, "the kill left no log");

    let second = Server::start(&fixture.root);
    assert_eq!(surface(second.http), before);
    let ticks = rows(second.http, TICKS);
    let found = ticks.len();
    assert!(
        (acknowledged..=acknowledged + 1).contains(&found),
        "{acknowledged} acknowledged, {found} found"
    );
    let numbered = |count: usize| -> Vec<Vec<WireCell>> {
        let ticks = 0..i64::try_from(count).unwrap();
        ticks.map(|n| vec![WireCell::Int(n)]).collect()
    };
    assert_eq!(ticks, numbered(found));
    run(second.http, &format!("CREATE (:Tick {{n: {found}}})"));
    assert_eq!(rows(second.http, TICKS), numbered(found + 1));
    let said = second.stop();
    assert_eq!(
        startup_figure(&said, "log_bytes_before_open"),
        logged,
        "{said}"
    );
    fixture.remove();
}
