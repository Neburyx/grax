//! The `grax-server` binary serving both transports, on a new path and again over it.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::Command;
use std::time::Duration;

use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/h2.rs"]
mod h2;
#[path = "support/stop.rs"]
mod stop;

/// The address a line of `text` gives for `protocol`.
fn address(text: &str, protocol: &str) -> SocketAddr {
    let said = format!("event=listening protocol={protocol} address=");
    let line = text.lines().find_map(|line| line.split_once(&said));
    line.expect("an address line").1.parse().unwrap()
}

/// The body answered to `GET path`.
fn get(text: &str, path: &str) -> String {
    let bound = Duration::from_secs(20);
    let mut stream = TcpStream::connect_timeout(&address(text, "http"), bound).unwrap();
    stream.set_read_timeout(Some(bound)).unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{path}: {answer}");
    let (_, body) = answer.split_once("\r\n\r\n").expect("a body");
    body.to_owned()
}

/// Ask both listeners how they are.
fn ask(text: &str) {
    get(text, "/health");
    let ready = get(text, "/ready");
    assert!(ready.contains(r#""readiness":"ready""#), "{ready}");
    let metrics = get(text, "/metrics");
    for line in [
        r#"store_readiness{state="ready"} 1"#,
        r#"store_service_state{state="running"} 1"#,
    ] {
        assert!(metrics.lines().any(|found| found == line), "{metrics}");
    }
    assert!(
        !h2::health(address(text, "grpc")).is_empty(),
        "no gRPC health"
    );
}

#[test]
fn the_binary_serves_both_transports_on_a_new_path_and_again_over_it() {
    let cleanup =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("host-serving").unwrap());
    let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
    std::fs::create_dir_all(&root).unwrap();
    for state in ["created", "opened"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
        for (name, _) in std::env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"GRAX_") {
                command.env_remove(name);
            }
        }
        let (code, _, text) = stop::run_binary_with(command.current_dir(&root), ask);
        assert_eq!(code, Some(0), "{text}");
        let said = |end: &str| text.lines().filter(|line| line.ends_with(end)).count();
        assert_eq!(said(" event=identity"), 1, "{text}");
        assert_eq!(said(&format!(" database={state}")), 1, "{text}");
        for protocol in ["http", "grpc"] {
            address(&text, protocol);
            let stopped = format!(" event=listener protocol={protocol} outcome=Stopped");
            assert_eq!(said(&stopped), 1, "{text}");
        }
        let steps = text.lines().filter(|line| {
            line.contains(" event=shutdown_step ") && line.ends_with(" outcome=Completed")
        });
        assert_eq!(steps.count(), 9, "{text}");
        assert_eq!(said(" event=database_close status=released"), 1, "{text}");
        let last = " event=exit exit=clean result=clean release=released";
        assert!(text.lines().last().unwrap().ends_with(last), "{text}");
    }
    std::fs::remove_dir_all(&root).unwrap();
    cleanup.checked_cleanup().unwrap();
}
