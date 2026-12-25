//! The `grax-server` binary with a standard error that nothing reads any more: it still ends.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/stop.rs"]
mod stop;

const BOUND: Duration = Duration::from_secs(60);

#[test]
fn a_server_whose_standard_error_blocks_is_ended_by_force() {
    let cleanup =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("host-watchdog").unwrap());
    let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
    std::fs::create_dir_all(&root).unwrap();
    let (read, theirs) = UnixStream::pair().unwrap();
    let mut filler = theirs.try_clone().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"GRAX_") {
            command.env_remove(name);
        }
    }
    let mut child = command
        .args(stop::ANY_PORTS)
        // The log goes elsewhere, so that only the host's own lines meet the blocked stream.
        .args(["--set", "logging.destination=stdout"])
        .args(["--set", "shutdown.runtime_teardown_ms=100"])
        .current_dir(&root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(OwnedFd::from(theirs)))
        .spawn()
        .unwrap();
    read.set_read_timeout(Some(BOUND)).unwrap();
    let mut lines = BufReader::new(read);
    let mut line = String::new();
    while !line.contains("event=startup_report") {
        line.clear();
        assert!(lines.read_line(&mut line).unwrap() > 0, "it did not serve");
    }
    // Writes until the buffer is full, and then stays blocked; so does the server's next write.
    let filling = thread::spawn(move || while filler.write_all(&[b'x'; 4096]).is_ok() {});
    thread::sleep(Duration::from_millis(500));
    let id = child.id().to_string();
    let sent = Command::new("kill").args(["-s", "TERM", &id]).status();
    assert!(sent.expect("kill runs").success());

    let bound = Instant::now() + BOUND;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= bound {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the binary did not exit");
        }
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(status.code(), Some(7));
    drop(lines);
    filling.join().unwrap();
    drop(grax_storage::Database::open(root.join("grax.db")).expect("the database is free"));
    std::fs::remove_dir_all(&root).unwrap();
    cleanup.checked_cleanup().unwrap();
}
