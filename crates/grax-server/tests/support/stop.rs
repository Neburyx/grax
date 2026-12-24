//! Ask a serving host to stop, once it has said where it listens.

use std::io::{self, BufRead, Write};
#[cfg(unix)]
use std::process::{Child, Command, Stdio};
#[cfg(unix)]
use std::time::{Duration, Instant};

use grax_server::HostStop;

/// The setting that takes any free port, so that tests can serve side by side.
#[allow(dead_code)] // not every file that includes this one passes it
pub const LISTEN: &str = "server.listen=127.0.0.1:0";

/// In either format.
const SAID: &str = "listening";

/// An error stream that raises `stop` at that line.
pub struct StopAtListening<W> {
    pub stream: W,
    pub stop: HostStop,
}

impl<W: Write> Write for StopAtListening<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Once: a stream may be offered the line again.
        if !self.stop.is_requested() && String::from_utf8_lossy(bytes).contains(SAID) {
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
    let mut child = command
        .env("GRAX_SERVER_LISTEN", "127.0.0.1:0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let id = child.id().to_string();
    let stream = io::BufReader::new(child.stderr.take().unwrap());
    let reading = std::thread::spawn(move || {
        let mut text = String::new();
        for line in stream.lines() {
            let line = line.unwrap();
            if line.contains(SAID) {
                let sent = Command::new("kill").args(["-s", "TERM", &id]).status();
                assert!(sent.expect("kill runs").success());
            }
            text.push_str(&line);
            text.push('\n');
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
    let bound = Instant::now() + Duration::from_secs(60);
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
