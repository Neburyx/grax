//! Ask a serving host to stop, once it has said where it listens.

use std::io::{self, BufRead, Write};
#[cfg(unix)]
use std::process::{Child, Command, Stdio};
#[cfg(unix)]
use std::time::{Duration, Instant};

use grax_server::HostStop;

/// The arguments that take any free ports, so that tests can serve side by side.
#[allow(dead_code)] // not every file that includes this one passes them
pub const ANY_PORTS: [&str; 4] = [
    "--set",
    "server.listen=127.0.0.1:0",
    "--set",
    "server.grpc_listen=127.0.0.1:0",
];

/// Whether this is the address line of gRPC, bound after HTTP; in either format.
fn said_last(line: &str) -> bool {
    line.contains("listening") && line.contains("grpc")
}

/// An error stream that raises `stop` at the line of the last listener.
#[allow(dead_code)] // not every file that includes this one runs the host itself
pub struct StopAtListening<W> {
    pub stream: W,
    pub stop: HostStop,
}

impl<W: Write> Write for StopAtListening<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Once: a stream may be offered the line again.
        if !self.stop.is_requested() && said_last(&String::from_utf8_lossy(bytes)) {
            self.stop.request();
        }
        self.stream.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

/// Run the binary over any free port and send it SIGTERM once it listens. Return its exit number,
/// standard output and standard error. It is ended if it outlives the bound.
#[cfg(unix)]
#[allow(dead_code)] // not every file that includes this one starts the binary
pub fn run_binary(command: &mut Command) -> (Option<i32>, Vec<u8>, String) {
    run_binary_with(command, |_| {})
}

/// [`run_binary`], doing `serving` with what was written so far before the signal is sent.
#[cfg(unix)]
pub fn run_binary_with(
    command: &mut Command,
    serving: impl FnOnce(&str) + Send + 'static,
) -> (Option<i32>, Vec<u8>, String) {
    let mut child = command
        .env("GRAX_SERVER_LISTEN", "127.0.0.1:0")
        .env("GRAX_SERVER_GRPC_LISTEN", "127.0.0.1:0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let id = child.id().to_string();
    let stream = io::BufReader::new(child.stderr.take().unwrap());
    let reading = std::thread::spawn(move || {
        let mut text = String::new();
        let mut serving = Some(serving);
        for line in stream.lines() {
            let line = line.unwrap();
            text.push_str(&line);
            text.push('\n');
            if let Some(serving) = serving.take_if(|_| said_last(&line)) {
                serving(&text);
                let sent = Command::new("kill").args(["-s", "TERM", &id]).status();
                assert!(sent.expect("kill runs").success());
            }
        }
        text
    });
    let status = wait(&mut child);
    let mut output = Vec::new();
    io::Read::read_to_end(child.stdout.as_mut().unwrap(), &mut output).unwrap();
    (status, output, reading.join().unwrap())
}

#[cfg(unix)]
fn wait(child: &mut Child) -> Option<i32> {
    let bound = Instant::now() + Duration::from_secs(180);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        if Instant::now() >= bound {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the binary did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
