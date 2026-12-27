//! The shipped programs, started: the release `grax-server` and `grax`, with the features they
//! ship with. No test does this, as every test build has the test features on.
//!
//! The server starts in an empty folder on free ports, takes a write and a read over HTTP and over
//! gRPC and from `grax connect`, stops at SIGTERM with exit 0, and gives the values back after a
//! second start. `grax open` then opens the stopped server's database, as it opens none that is not
//! there, reads it and writes to it. Every step has a time bound, and a failure shows what the
//! program said. HTTP and gRPC are spoken by `curl`.

use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use grax_wire::proto::{ExecutionMode, QueryHandle, RunRequest};
use grax_wire::{WireQueryHandle, WIRE_VERSION};
use prost::Message;

use crate::feature_policy::Violation;

/// How long a program may take to do one thing.
const BOUND: Duration = Duration::from_secs(60);

const READ: &str = "MATCH (n:Smoke) RETURN n.v";

fn failed(what: impl std::fmt::Display) -> Violation {
    Violation(what.to_string())
}

fn create(value: &str) -> String {
    format!("CREATE (:Smoke {{v: '{value}'}})")
}

/// A running program whose two output streams go to files, so that it never waits on a reader.
struct Running {
    child: Child,
    name: &'static str,
    out: PathBuf,
    err: PathBuf,
}

impl Running {
    fn start(
        name: &'static str,
        command: &mut Command,
        folder: &Path,
        input: &[u8],
    ) -> Result<Self, Violation> {
        let (out, err) = (folder.join("stdout"), folder.join("stderr"));
        let file = |path: &Path| fs::File::create(path).map_err(failed);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(file(&out)?)
            .stderr(file(&err)?)
            .spawn()
            .map_err(|error| failed(format!("{name} does not start: {error}")))?;
        // A program that has ended already says why through its exit and its output.
        let _ = child.stdin.take().map(|mut stdin| stdin.write_all(input));
        Ok(Self {
            child,
            name,
            out,
            err,
        })
    }

    fn output(&self) -> (Vec<u8>, String) {
        let out = fs::read(&self.out).unwrap_or_default();
        let err = fs::read(&self.err).unwrap_or_default();
        (out, String::from_utf8_lossy(&err).into_owned())
    }

    fn said(&self, what: impl std::fmt::Display) -> Violation {
        let (out, err) = self.output();
        let out = String::from_utf8_lossy(&out);
        failed(format!(
            "{} {what}\nstdout:\n{out}\nstderr:\n{err}",
            self.name
        ))
    }

    /// The exit number, once it ends within `bound`.
    fn end(&mut self, bound: Duration) -> Result<Option<i32>, Violation> {
        let until = Instant::now() + bound;
        loop {
            if let Some(status) = self.child.try_wait().map_err(failed)? {
                return Ok(status.code());
            }
            if Instant::now() >= until {
                return Err(self.said(format_args!("did not end within {bound:?}")));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Run `command` to its end, which must be exit 0, and give what it wrote to standard output.
fn run_to_end(
    name: &'static str,
    command: &mut Command,
    folder: &Path,
    input: &[u8],
    bound: Duration,
) -> Result<Vec<u8>, Violation> {
    let mut running = Running::start(name, command, folder, input)?;
    match running.end(bound)? {
        Some(0) => Ok(running.output().0),
        code => Err(running.said(format_args!("ended with {code:?}, not 0"))),
    }
}

fn holds(answer: &[u8], values: &[&str], from: &str) -> Result<(), Violation> {
    for value in values {
        if !answer
            .windows(value.len())
            .any(|part| part == value.as_bytes())
        {
            return Err(failed(format!(
                "{from} does not give `{value}` back:\n{}",
                String::from_utf8_lossy(answer)
            )));
        }
    }
    Ok(())
}

/// The programs and the empty folder they run in.
struct Smoke<'a> {
    server: &'a Path,
    repl: &'a Path,
    folder: PathBuf,
    bound: Duration,
}

/// A server that has said it serves.
struct Serving {
    running: Running,
    http: SocketAddr,
    grpc: SocketAddr,
}

impl Smoke<'_> {
    fn command(&self, program: &Path) -> Command {
        let mut command = Command::new(program);
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("GRAX_") {
                command.env_remove(name);
            }
        }
        command.current_dir(self.folder.join("run"));
        command
    }

    fn serve(&self) -> Result<Serving, Violation> {
        let mut command = self.command(self.server);
        command
            .env("GRAX_SERVER_LISTEN", "127.0.0.1:0")
            .env("GRAX_SERVER_GRPC_LISTEN", "127.0.0.1:0");
        let folder = self.folder.join("server");
        fs::create_dir_all(&folder).map_err(failed)?;
        let mut running = Running::start("grax-server", &mut command, &folder, b"")?;
        let until = Instant::now() + self.bound;
        loop {
            let ended = running.child.try_wait().map_err(failed)?;
            let (_, said) = running.output();
            // The report is the last line of a start, after both addresses.
            if said.contains("event=startup_report") {
                let address = |protocol: &str| {
                    let start = format!("event=listening protocol={protocol} address=");
                    let line = said.lines().find_map(|line| line.split_once(&start));
                    line.and_then(|(_, rest)| rest.split_whitespace().next())
                        .and_then(|address| address.parse().ok())
                        .ok_or_else(|| running.said(format_args!("gave no {protocol} address")))
                };
                let (http, grpc) = (address("http")?, address("grpc")?);
                return Ok(Serving {
                    running,
                    http,
                    grpc,
                });
            }
            if let Some(status) = ended {
                return Err(running.said(format_args!("ended at the start with {status}")));
            }
            if Instant::now() >= until {
                let bound = self.bound;
                return Err(running.said(format_args!("did not serve within {bound:?}")));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// SIGTERM, then exit 0.
    fn stop(&self, mut serving: Serving) -> Result<(), Violation> {
        let id = serving.running.child.id().to_string();
        let mut kill = Command::new("kill");
        kill.args(["-s", "TERM", &id]);
        run_to_end("kill", &mut kill, &self.folder, b"", self.bound)?;
        match serving.running.end(self.bound)? {
            Some(0) => Ok(()),
            code => Err(serving
                .running
                .said(format_args!("ended with {code:?} at SIGTERM, not 0"))),
        }
    }

    fn curl(&self, args: &[&str], body: &[u8]) -> Result<Vec<u8>, Violation> {
        let seconds = self.bound.as_secs().max(1).to_string();
        let mut command = Command::new("curl");
        command
            // `-q` must be first: no curlrc is read. No proxy stands between it and the server.
            .args(["-q", "--noproxy", "*"])
            .args(["--silent", "--show-error", "--max-time", &seconds])
            .args(args)
            .args(["--data-binary", "@-"]);
        run_to_end("curl", &mut command, &self.folder, body, self.bound * 2)
    }

    fn http(
        &self,
        address: SocketAddr,
        call: u8,
        statement: &str,
        mode: &str,
    ) -> Result<Vec<u8>, Violation> {
        let handle = WireQueryHandle::from_bytes([call; 16]);
        let body = serde_json::json!({
            "query_handle": handle.as_str(),
            "statement": statement,
            "params": {},
            "mode": mode,
            "framing": "json",
            "format_version": WIRE_VERSION.0,
        });
        let url = format!("http://{address}/query");
        let args = [
            "--fail-with-body",
            "-H",
            "content-type: application/json",
            &url,
        ];
        self.curl(&args, body.to_string().as_bytes())
            .map_err(|error| failed(format!("{mode} over HTTP failed: {}", error.0)))
    }

    fn grpc(
        &self,
        address: SocketAddr,
        call: u8,
        statement: &str,
        mode: ExecutionMode,
    ) -> Result<Vec<u8>, Violation> {
        let request = RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            parameters: Vec::new(),
            mode: mode.into(),
            query_handle: Some(QueryHandle {
                value: WireQueryHandle::from_bytes([call; 16]).as_str().to_owned(),
            }),
            requested_deadline: None,
        }
        .encode_to_vec();
        // Uncompressed, then the length.
        let mut framed = vec![0];
        framed.extend((request.len() as u32).to_be_bytes());
        framed.extend(request);
        let headers = self.folder.join("headers");
        let headers_path = headers.to_string_lossy().into_owned();
        let url = format!("http://{address}/grax.v1.Grax/Run");
        let args = [
            "--http2-prior-knowledge",
            "-H",
            "content-type: application/grpc",
            "-H",
            "te: trailers",
            "-D",
            &headers_path,
            &url,
        ];
        let answer = self
            .curl(&args, &framed)
            .map_err(|error| failed(format!("{mode:?} over gRPC failed: {}", error.0)))?;
        let said = fs::read_to_string(&headers).unwrap_or_default();
        if !said.lines().any(|line| line.trim() == "grpc-status: 0") {
            return Err(failed(format!("{mode:?} over gRPC failed:\n{said}")));
        }
        Ok(answer)
    }

    fn repl(&self, target: &[&str], statement: &str) -> Result<Vec<u8>, Violation> {
        let mut command = self.command(self.repl);
        command.args(target).args(["-c", statement]);
        run_to_end("grax", &mut command, &self.folder, b"", self.bound)
            .map_err(|error| failed(format!("`grax {}` failed: {}", target[0], error.0)))
    }

    fn run(&self) -> Result<(), Violation> {
        let serving = self.serve()?;
        self.http(serving.http, 1, &create("over-http"), "write")?;
        let answer = self.http(serving.http, 2, READ, "read")?;
        holds(&answer, &["over-http"], "a read over HTTP")?;
        self.grpc(serving.grpc, 3, &create("over-grpc"), ExecutionMode::Write)?;
        let answer = self.grpc(serving.grpc, 4, READ, ExecutionMode::Read)?;
        holds(&answer, &["over-http", "over-grpc"], "a read over gRPC")?;
        let url = format!("http://{}", serving.http);
        let connect = ["connect", url.as_str()];
        self.repl(&connect, &create("over-connect"))?;
        let answer = self.repl(&connect, READ)?;
        holds(&answer, &["over-connect"], "`grax connect`")?;
        self.stop(serving)?;

        let serving = self.serve()?;
        let answer = self.http(serving.http, 5, READ, "read")?;
        let all = ["over-http", "over-grpc", "over-connect"];
        holds(&answer, &all, "a server started again")?;
        self.stop(serving)?;

        // Where the server keeps its database when it is told nothing.
        let open = ["open", "grax.db"];
        self.repl(&open, &create("over-open"))?;
        let answer = self.repl(&open, READ)?;
        let with_open = ["over-http", "over-grpc", "over-connect", "over-open"];
        holds(&answer, &with_open, "`grax open`")
    }
}

/// Start both programs in a folder of their own, which is removed afterwards.
pub(crate) fn check(server: &Path, repl: &Path) -> Result<(), Violation> {
    within(server, repl, "programs", BOUND)
}

fn within(server: &Path, repl: &Path, label: &str, bound: Duration) -> Result<(), Violation> {
    let name = format!("xtask-shipped-{label}-{}", std::process::id());
    let smoke = Smoke {
        server,
        repl,
        folder: std::env::temp_dir().join(name),
        bound,
    };
    let _ = fs::remove_dir_all(&smoke.folder);
    fs::create_dir_all(smoke.folder.join("run")).map_err(failed)?;
    let result = smoke.run();
    let _ = fs::remove_dir_all(&smoke.folder);
    result
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// A program that is a shell script, in place of a shipped one.
    fn stand_in(label: &str, script: &str) -> PathBuf {
        let name = format!("xtask-stand-in-{label}-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn failure(label: &str, script: &str, bound: Duration) -> String {
        let program = stand_in(label, script);
        let error = within(&program, &program, label, bound).unwrap_err().0;
        fs::remove_file(program).unwrap();
        error
    }

    #[test]
    fn a_server_that_does_not_start_fails_with_its_output_shown() {
        let said = failure("dies", "echo no such luck >&2; exit 3", BOUND);
        assert!(said.contains("ended at the start"), "{said}");
        assert!(said.contains("no such luck"), "{said}");
    }

    #[test]
    fn a_server_that_never_serves_is_ended_at_the_bound() {
        // How long a script takes to start is not known, so the bound grows until it has spoken.
        let mut bound = Duration::from_millis(300);
        loop {
            let started = Instant::now();
            let said = failure("hangs", "echo waiting >&2; exec sleep 30", bound);
            assert!(said.contains("did not serve within"), "{said}");
            assert!(started.elapsed() < Duration::from_secs(20));
            if said.contains("waiting") {
                break;
            }
            bound *= 2;
            assert!(bound < Duration::from_secs(20), "{said}");
        }
    }

    #[test]
    fn an_answer_without_the_value_is_refused() {
        assert_eq!(holds(b"a value", &["value"], "it"), Ok(()));
        let said = holds(b"nothing", &["value"], "a read").unwrap_err().0;
        assert!(said.contains("a read does not give `value` back"), "{said}");
    }
}
