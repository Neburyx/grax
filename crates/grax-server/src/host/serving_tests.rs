//! The HTTP listener inside the host: where it listens, what ends it and what a panic in it shows.
//! Each run is made in a bounded child, as it takes the process's log.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::{run_host, ExitClass, HostInput, HostRun, HostStop};
use crate::listener::{MARKER, PANIC_IN_CONNECTION, PANIC_IN_LISTENER};
use crate::ListenerOutcome;

const BOUND: Duration = Duration::from_secs(20);

/// Start a run that serves until the handle is raised, and wait for the address it gives.
fn serving(
    fixture: &Fixture,
    arguments: &[&str],
) -> (SocketAddr, HostStop, thread::JoinHandle<HostRun>, Captured) {
    let error = Captured::default();
    let stop = HostStop::new();
    let input: HostInput = input(&fixture.root, arguments, &error).with_stop(stop.clone());
    let run = thread::spawn(move || run_host(input));
    let until = Instant::now() + BOUND;
    let address = loop {
        let lines = error.lines();
        let said = lines
            .iter()
            .find_map(|line| line.strip_prefix("event=listening protocol=http address="));
        if let Some(address) = said {
            break address.parse().unwrap();
        }
        assert!(!run.is_finished() && Instant::now() < until, "{lines:?}");
        thread::sleep(Duration::from_millis(10));
    };
    (address, stop, run, error)
}

fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, BOUND).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    stream
}

/// What `/health` answers on a connection of its own.
fn health(address: SocketAddr) -> String {
    let mut stream = connect(address);
    let request = "GET /health HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    // A connection that is cut answers nothing.
    let _ = stream.read_to_string(&mut answer);
    answer
}

macro_rules! in_a_child {
    ($name:ident, $body:ident) => {
        #[test]
        fn $name() {
            if let Some(shown) = in_module_child("serving_tests", stringify!($name), $body) {
                assert!(!shown.contains(MARKER), "{shown}");
            }
        }
    };
}

in_a_child!(a_run_serves_http_until_it_is_asked_to_stop, serves);

fn serves() {
    let fixture = Fixture::new("serves");
    let (address, stop, run, _) = serving(&fixture, &["--set", "logging.filter=warn"]);
    assert!(health(address).starts_with("HTTP/1.1 200"));
    assert!(!run.is_finished());
    // Asked twice, as by a second signal: the listener is still joined.
    stop.request();
    stop.request();
    let run = run.join().unwrap();
    assert_eq!(run.exit_class(), ExitClass::Clean);
    assert_eq!(run.http_outcome(), Some(ListenerOutcome::Stopped));
    assert!(
        TcpStream::connect_timeout(&address, BOUND).is_err(),
        "still bound"
    );
}

in_a_child!(
    an_address_in_use_ends_the_run_and_closes_the_database,
    taken
);

fn taken() {
    let fixture = Fixture::new("taken");
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let set = format!("server.listen={}", held.local_addr().unwrap());
    let error = Captured::default();
    // The last setting of the key counts.
    let mut input = input(&fixture.root, &[], &error);
    let last = input.arguments.len() - 1;
    input.arguments[last] = set.into();
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(
        run.exit_class(),
        ExitClass::ListenerBindFailure,
        "{lines:?}"
    );
    assert_eq!(run.http_outcome(), None);
    assert!(lines.contains(
        &"event=failed exit=listener_bind_failure detail=listener protocol=http error=AddrInUse"
            .to_owned()
    ));
    assert_eq!(
        lines.last().unwrap(),
        "event=database_close status=released"
    );
}

in_a_child!(a_request_that_outlasts_the_deadline_fails_the_run, outlasts);

fn outlasts() {
    let fixture = Fixture::new("outlasts");
    let quiet = "logging.filter=warn";
    let arguments = ["--set", "shutdown.transport_join_ms=2000", "--set", quiet];
    let (address, stop, run, error) = serving(&fixture, &arguments);
    let mut stream = connect(address);
    let head = "POST /query HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\n\
                Content-Length: 100\r\n\r\n{";
    stream.write_all(head.as_bytes()).unwrap();
    // Answered after it, so the server has read the request above.
    assert!(health(address).starts_with("HTTP/1.1 200"));
    thread::sleep(Duration::from_millis(200));
    stop.request();
    // While the listener is waited for, as a second signal would come.
    thread::sleep(Duration::from_millis(500));
    stop.request();
    stop.request();
    let run = run.join().unwrap();
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
    assert_eq!(run.http_outcome(), Some(ListenerOutcome::TimedOut));
    let lines = error.lines();
    let said = |wanted: &str| lines.iter().filter(|line| *line == wanted).count();
    assert_eq!(said("event=waiting detail=still_stopping"), 1, "{lines:?}");
    assert_eq!(said("event=listener protocol=http outcome=TimedOut"), 1);
    assert_eq!(
        said("event=shutdown_step step=CloseAdmission outcome=Completed"),
        1
    );
    let steps = lines
        .iter()
        .filter(|line| line.starts_with("event=shutdown_step "));
    assert_eq!(steps.count(), 9, "{lines:?}");
    assert_eq!(
        lines.last().unwrap(),
        "event=failed exit=shutdown_step_failed detail=listener protocol=http outcome=TimedOut"
    );
}

in_a_child!(a_panic_in_the_listener_shows_no_message, listener_panic);

fn listener_panic() {
    PANIC_IN_LISTENER.store(true, Ordering::SeqCst);
    let fixture = Fixture::new("listener-panic");
    let (_, stop, run, error) = serving(&fixture, &["--set", "logging.filter=warn"]);
    // With its listener gone it still waits to be asked.
    thread::sleep(Duration::from_millis(200));
    assert!(!run.is_finished());
    stop.request();
    let run = run.join().unwrap();
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
    assert_eq!(run.http_outcome(), Some(ListenerOutcome::Panicked));
    let lines = error.lines().join("\n");
    assert!(!lines.contains(MARKER), "{lines}");
}

in_a_child!(a_panic_in_a_connection_shows_no_message, connection_panic);

fn connection_panic() {
    PANIC_IN_CONNECTION.store(true, Ordering::SeqCst);
    let fixture = Fixture::new("connection-panic");
    let (address, stop, run, error) = serving(&fixture, &["--set", "logging.filter=warn"]);
    assert_eq!(health(address), "", "it did not panic");
    stop.request();
    assert_eq!(run.join().unwrap().exit_class(), ExitClass::Clean);
    let lines = error.lines().join("\n");
    assert!(!lines.contains(MARKER), "{lines}");
}

/// An error stream that refuses the line with the address.
struct NoAddress(Captured);

impl Write for NoAddress {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains("event=listening") {
            return Err(std::io::ErrorKind::BrokenPipe.into());
        }
        self.0.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

in_a_child!(an_address_that_cannot_be_said_refuses_the_service, unsaid);

fn unsaid() {
    let fixture = Fixture::new("unsaid");
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    input.error = Box::new(NoAddress(error.clone()));
    // It is not asked to stop: the refusal ends the run.
    let run = run_host(input.with_stop(HostStop::new()));
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::ServiceRefused, "{lines:?}");
    assert_eq!(run.http_outcome(), Some(ListenerOutcome::Stopped));
    assert_eq!(
        lines.last().unwrap(),
        "event=database_close status=released"
    );
}
