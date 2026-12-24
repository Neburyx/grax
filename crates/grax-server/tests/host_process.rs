//! The `grax-server` binary: the one identity of a run in everything that reports its start, and a
//! row read back after it is stopped and started again.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::proto::{self, row_batch, value};
use grax_wire::{WireQueryHandle, WIRE_VERSION};
use prost::Message;

#[path = "support/h2.rs"]
mod h2;
#[path = "support/stop.rs"]
mod stop;

const BOUND: Duration = Duration::from_secs(20);
const NAME: &str = "Ada";

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-process-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        Self { root, cleanup }
    }

    fn remove(self) {
        std::fs::remove_dir_all(&self.root).unwrap();
        self.cleanup.checked_cleanup().unwrap();
    }
}

/// Run the binary in `root` with `arguments`, call `serving` once it listens and stop it. Give its
/// standard output and standard error after a clean exit.
fn run(
    root: &Path,
    arguments: &[&str],
    serving: impl FnOnce(&str) + Send + 'static,
) -> (String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    command.args(arguments).current_dir(root);
    let (code, output, error) = stop::run_binary_with(&mut command, serving);
    assert_eq!(code, Some(0), "{error}");
    (String::from_utf8(output).unwrap(), error)
}

/// The value of `key` in a line of either format.
fn field(line: &str, key: &str) -> Option<String> {
    let json = format!(r#""{key}":""#);
    if let Some((_, rest)) = line.split_once(&json) {
        return rest.split('"').next().map(str::to_owned);
    }
    line.split_whitespace()
        .find_map(|word| word.strip_prefix(key)?.strip_prefix('='))
        .map(str::to_owned)
}

/// The one line of `text` for `event`.
fn event<'a>(text: &'a str, event: &str) -> &'a str {
    let mut lines = text
        .lines()
        .filter(|line| field(line, "event").as_deref() == Some(event));
    let line = lines.next().unwrap_or_else(|| panic!("no {event}: {text}"));
    assert_eq!(lines.next(), None, "{event} twice: {text}");
    line
}

/// The address the line of `protocol` gives.
fn address(text: &str, protocol: &str) -> String {
    let lines = text.lines();
    let mut said = lines.filter(|line| field(line, "protocol").as_deref() == Some(protocol));
    let line = said.find(|line| field(line, "event").as_deref() == Some("listening"));
    field(line.expect("an address line"), "address").unwrap()
}

/// The log goes to standard output, apart from standard error, under a filter that lets only
/// errors through.
#[test]
fn the_identity_is_the_same_on_standard_error_in_the_log_and_in_the_report() {
    for format in ["compact", "json"] {
        let fixture = Fixture::new(format);
        let format_setting = format!("logging.format={format}");
        let arguments = [
            "--set",
            "logging.destination=stdout",
            "--set",
            "logging.filter=error",
            "--set",
            &format_setting,
        ];
        let (log, error) = run(&fixture.root, &arguments, |_| {});
        let identity = event(&error, "identity");
        let report = event(&error, "startup_report");
        let lines = [
            identity,
            report,
            event(&log, "identity"),
            event(&log, "startup_report"),
        ];
        for key in ["engine_identity", "run_id"] {
            let first = field(identity, key).expect(key);
            for line in lines {
                assert_eq!(field(line, key).as_ref(), Some(&first), "{line}");
            }
        }
        // One report, whichever stream it is read from.
        assert_eq!(report, lines[3]);
        let digest = field(event(&error, "configuration"), "digest");
        assert_eq!(field(report, "config_digest"), digest, "{report}");
        assert_eq!(field(report, "config_schema").as_deref(), Some("1"));
        for protocol in ["http", "grpc"] {
            let said = address(&error, protocol);
            assert_eq!(field(report, protocol), Some(said), "{report}");
        }
        fixture.remove();
    }
}

/// A handle of its own for each call: the server takes one with every query.
fn handle(call: u8) -> String {
    WireQueryHandle::from_bytes([call; 16]).as_str().to_owned()
}

/// The body answered to `statement` over HTTP.
fn http(address: SocketAddr, statement: &str, mode: &str) -> String {
    let handle = handle(1);
    let body = format!(
        r#"{{"query_handle":"{handle}","statement":{statement:?},"params":{{}},"mode":"{mode}","framing":"json","format_version":{}}}"#,
        WIRE_VERSION.0
    );
    let mut stream = TcpStream::connect_timeout(&address, BOUND).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    let length = body.len();
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\n\
         Content-Length: {length}\r\nConnection: close\r\n\r\n{body}"
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    answer
}

/// The strings in the rows answered to `statement` over gRPC.
fn grpc(address: SocketAddr, statement: &str) -> Vec<String> {
    let request = proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: statement.to_owned(),
        mode: proto::ExecutionMode::Read as i32,
        query_handle: Some(proto::QueryHandle { value: handle(2) }),
        ..Default::default()
    };
    let messages = h2::request(address, "/grax.v1.Grax/Run", &request.encode_to_vec());
    let mut strings = Vec::new();
    for message in messages {
        let batch = proto::RowBatch::decode(message.as_slice()).unwrap();
        let Some(row_batch::Body::Rows(rows)) = batch.body else {
            continue;
        };
        for row in rows.rows {
            for value in row.values {
                match value.kind {
                    Some(value::Kind::StringValue(string)) => strings.push(string),
                    other => panic!("{other:?}"),
                }
            }
        }
    }
    strings
}

/// The address a line of `text` gives for `protocol`, to connect to.
fn socket(text: &str, protocol: &str) -> SocketAddr {
    address(text, protocol).parse().unwrap()
}

#[test]
fn a_run_over_the_database_the_first_one_created_serves_what_was_committed() {
    const READ: &str = "MATCH (p:Person) RETURN p.name";
    let fixture = Fixture::new("restart");

    let (_, first) = run(&fixture.root, &[], |text| {
        let write = format!("CREATE (:Person {{name: \"{NAME}\"}})");
        http(socket(text, "http"), &write, "write");
    });
    let report = event(&first, "startup_report");
    assert_eq!(field(report, "database").as_deref(), Some("created"));
    assert_eq!(field(report, "open_report").as_deref(), Some("unavailable"));
    for figure in ["open_elapsed_ms", "log_bytes_before_open", "replay_volume"] {
        assert_eq!(field(report, figure), None, "{report}");
    }

    let (_, second) = run(&fixture.root, &[], |text| {
        let answer = http(socket(text, "http"), READ, "read");
        assert!(
            answer.contains(&format!(r#""rows":[["{NAME}"]]"#)),
            "{answer}"
        );
        assert_eq!(grpc(socket(text, "grpc"), READ), [NAME]);
    });
    assert!(second
        .lines()
        .any(|line| line.ends_with(" database=opened")));
    let report = event(&second, "startup_report");
    assert_eq!(field(report, "database").as_deref(), Some("opened"));
    assert_eq!(field(report, "open_report").as_deref(), Some("available"));
    for figure in ["open_elapsed_ms", "disk_headroom_bytes"] {
        let value = field(report, figure).expect(figure);
        assert!(value.parse::<u64>().is_ok(), "{report}");
    }
    assert!(field(report, "log_bytes_before_open").is_some(), "{report}");
    assert_eq!(
        field(report, "open_elapsed_check").as_deref(),
        Some("within")
    );
    assert_eq!(field(report, "log_bytes_check").as_deref(), Some("within"));
    assert_eq!(
        field(report, "replay_volume").as_deref(),
        Some("unavailable")
    );
    fixture.remove();
}
