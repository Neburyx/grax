//! The listeners inside the host: where they listen, what ends them and what a panic in them shows.
//! Each run is made in a bounded child, as it takes the process's log.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use grax::StorageHealthState;
use grax_storage::{Database as Storage, FaultSite, FaultStatusKind};

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::{run_host, ExitClass, HostInput, HostRun, HostStop};
use crate::listener::{
    MARKER, PANIC_IN_CONNECTION, PANIC_IN_GRPC_CONNECTION, PANIC_IN_GRPC_LISTENER,
    PANIC_IN_LISTENER,
};
use crate::ListenerOutcome;

#[path = "../../tests/support/h2.rs"]
pub(super) mod h2;

const BOUND: Duration = Duration::from_secs(20);

/// Start a run that serves until the handle is raised, and wait for the address it gives.
fn serving(
    fixture: &Fixture,
    arguments: &[&str],
) -> (
    [SocketAddr; 2],
    HostStop,
    thread::JoinHandle<HostRun>,
    Captured,
) {
    let error = Captured::default();
    let stop = HostStop::new();
    let mut input: HostInput = input(&fixture.root, arguments, &error).with_stop(stop.clone());
    // The test raises the handle itself.
    input.probes.stop_when_served = false;
    let run = thread::spawn(move || run_host(input));
    let until = Instant::now() + BOUND;
    let addresses = loop {
        let lines = error.lines();
        let said = |protocol: &str| {
            let start = format!("event=listening protocol={protocol} address=");
            let mut said = lines.iter().filter_map(|line| line.strip_prefix(&start));
            said.next().map(|address| address.parse().unwrap())
        };
        if let (Some(http), Some(grpc)) = (said("http"), said("grpc")) {
            break [http, grpc];
        }
        assert!(!run.is_finished() && Instant::now() < until, "{lines:?}");
        thread::sleep(Duration::from_millis(10));
    };
    (addresses, stop, run, error)
}

fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, BOUND).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    stream
}

/// What `/health` answers on a connection of its own.
fn health(address: SocketAddr) -> String {
    let mut stream = connect(address);
    let request = "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    // A connection that is cut answers nothing.
    let _ = stream.read_to_string(&mut answer);
    answer
}

fn assert_unbound(addresses: &[SocketAddr]) {
    for address in addresses {
        let connected = TcpStream::connect_timeout(address, BOUND);
        assert!(connected.is_err(), "still bound: {address}");
    }
}

/// A child that shows `panic_in`, if given, must say one panic there, and only by its fixed line.
macro_rules! in_a_child {
    ($name:ident, $body:ident $(, $panic_in:literal)?) => {
        #[test]
        fn $name() {
            if let Some(shown) = in_module_child("serving_tests", stringify!($name), $body) {
                assert!(!shown.contains(MARKER), "{shown}");
                $(
                    let line = concat!("event=thread_panicked thread=host location=", $panic_in, ":");
                    assert_eq!(shown.matches(line).count(), 1, "{shown}");
                )?
            }
        }
    };
}

in_a_child!(a_run_serves_http_until_it_is_asked_to_stop, serves);

fn serves() {
    let fixture = Fixture::new("serves");
    let ([address, grpc], stop, run, _) = serving(&fixture, &["--set", "logging.filter=warn"]);
    assert!(health(address).starts_with("HTTP/1.1 200"));
    assert!(!h2::health(grpc).is_empty());
    assert!(!run.is_finished());
    // Asked twice, as by a second signal: the listener is still joined.
    stop.request();
    stop.request();
    let run = run.join().unwrap();
    assert_eq!(run.exit_class(), ExitClass::Clean);
    for ended in [run.http_outcome(), run.grpc_outcome()] {
        assert_eq!(ended, Some(ListenerOutcome::Stopped));
    }
    assert_unbound(&[address, grpc]);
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
        &"event=failed exit=listener_bind_failure detail=listener protocol=http error=AddrInUse health=healthy"
            .to_owned()
    ));
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released",
            "event=exit exit=listener_bind_failure result=clean release=released",
        ]
    );
}

in_a_child!(a_partial_start_leaves_nothing_bound, partial);

fn partial() {
    let fixture = Fixture::new("partial");
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let set = format!("server.grpc_listen={}", held.local_addr().unwrap());
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    let grpc = input.arguments.len() - 3;
    input.arguments[grpc] = set.into();
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(
        run.exit_class(),
        ExitClass::ListenerBindFailure,
        "{lines:?}"
    );
    assert_eq!(run.http_outcome(), Some(ListenerOutcome::Stopped));
    assert_eq!(run.grpc_outcome(), None);
    let failed = "event=failed exit=listener_bind_failure detail=listener protocol=grpc \
                  error=AddrInUse health=healthy";
    assert!(lines.contains(&failed.to_owned()), "{lines:?}");
    let start = "event=listening protocol=http address=";
    let http = lines.iter().find_map(|line| line.strip_prefix(start));
    assert_unbound(&[http.expect("HTTP was bound").parse().unwrap()]);
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released",
            "event=exit exit=listener_bind_failure result=clean release=released",
        ]
    );
}

in_a_child!(
    a_panic_after_a_failed_bind_keeps_the_first_failure,
    panic_after_refusal
);

fn panic_after_refusal() {
    let fixture = Fixture::new("panic-after-refusal");
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let set = format!("server.listen={}", held.local_addr().unwrap());
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    *input.arguments.last_mut().unwrap() = set.into();
    input.probes.stopping = Some(Box::new(|| panic!("{MARKER}")));
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(
        run.exit_class(),
        ExitClass::ListenerBindFailure,
        "{lines:?}"
    );
    let starting = |start: &str| lines.iter().filter(|line| line.starts_with(start)).count();
    assert_eq!(starting("event=failed "), 1, "{lines:?}");
    assert_eq!(starting("event=waiting "), 1, "it did not panic: {lines:?}");
    assert_eq!(starting("event=shutdown_step "), 9, "{lines:?}");
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released",
            "event=exit exit=listener_bind_failure result=clean release=released",
        ]
    );
}

/// Wait until the server has read what was sent on `stream`: it answers a ping in its turn.
fn read_by_the_server(stream: &mut TcpStream) {
    const PING: u8 = 6;
    const ACK: u8 = 1;
    let mut ping = [0; 17];
    (ping[2], ping[3]) = (8, PING);
    stream.write_all(&ping).unwrap();
    loop {
        let mut head = [0; 9];
        stream.read_exact(&mut head).expect("a frame");
        let mut body = vec![0; u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize];
        stream.read_exact(&mut body).expect("a frame");
        if (head[3], head[4]) == (PING, ACK) {
            return;
        }
    }
}

in_a_child!(
    a_grpc_call_that_outlasts_the_deadline_fails_the_run,
    grpc_outlasts
);

fn grpc_outlasts() {
    let fixture = Fixture::new("grpc-outlasts");
    let quiet = "logging.filter=warn";
    let arguments = ["--set", "shutdown.transport_join_ms=100", "--set", quiet];
    let ([_, grpc], stop, run, error) = serving(&fixture, &arguments);
    let mut held = h2::call(grpc, false);
    read_by_the_server(&mut held);
    stop.request();
    let run = run.join().unwrap();
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
    assert_eq!(run.grpc_outcome(), Some(ListenerOutcome::TimedOut));
    let lines = error.lines();
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=failed exit=shutdown_step_failed detail=listener protocol=grpc outcome=TimedOut health=healthy",
            "event=exit exit=shutdown_step_failed result=failed_steps release=released",
        ]
    );
}

in_a_child!(a_request_that_outlasts_the_deadline_fails_the_run, outlasts);

fn outlasts() {
    let fixture = Fixture::new("outlasts");
    let quiet = "logging.filter=warn";
    let arguments = ["--set", "shutdown.transport_join_ms=2000", "--set", quiet];
    let ([address, _], stop, run, error) = serving(&fixture, &arguments);
    let mut stream = connect(address);
    let head = "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
                Content-Length: 100\r\nExpect: 100-continue\r\n\r\n";
    stream.write_all(head.as_bytes()).unwrap();
    // Sent once the server reads for the body: the request is being served from here on.
    let mut interim = [0; 25];
    stream.read_exact(&mut interim).unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    stream.write_all(b"{").unwrap();
    stop.request();
    // While the listener is waited for, as a second signal would come: it has taken the stop once
    // it refuses a connection.
    let until = Instant::now() + BOUND;
    while TcpStream::connect_timeout(&address, BOUND).is_ok() {
        assert!(Instant::now() < until, "still accepting");
        thread::sleep(Duration::from_millis(5));
    }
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
        lines[lines.len() - 2..],
        [
            "event=failed exit=shutdown_step_failed detail=listener protocol=http outcome=TimedOut health=healthy",
            "event=exit exit=shutdown_step_failed result=failed_steps release=released",
        ]
    );
}

in_a_child!(
    a_panic_in_the_listener_shows_no_message,
    listener_panic,
    "listener.rs"
);

fn listener_panic() {
    PANIC_IN_LISTENER.store(true, Ordering::SeqCst);
    let panicked = ListenerOutcome::Panicked;
    let run = ends_by_itself("listener-panic", |_| {}, "http", panicked, "healthy");
    assert_eq!(run.grpc_outcome(), Some(ListenerOutcome::Stopped));
}

in_a_child!(
    a_grpc_listener_that_panics_while_serving_ends_the_run,
    grpc_listener_panic_while_serving,
    "grpc.rs"
);

fn grpc_listener_panic_while_serving() {
    PANIC_IN_GRPC_LISTENER.store(true, Ordering::SeqCst);
    let run = ends_by_itself(
        "grpc-serving-panic",
        |_| {},
        "grpc",
        ListenerOutcome::Panicked,
        "healthy",
    );
    assert_eq!(run.http_outcome(), Some(ListenerOutcome::Stopped));
}

in_a_child!(listeners_that_return_before_a_stop_end_the_run, returned);

fn returned() {
    let told_to_stop = |input: &mut HostInput| {
        input.probes.serving = Some(Box::new(|service| {
            Box::pin(async move {
                service.listener_control().signal_stop().unwrap();
            })
        }));
    };
    // Both end at once; HTTP is looked at first.
    let stopped = ListenerOutcome::Stopped;
    let run = ends_by_itself("returned", told_to_stop, "http", stopped, "healthy");
    assert_eq!(run.grpc_outcome(), Some(ListenerOutcome::Stopped));
}

in_a_child!(
    a_listener_that_ends_says_the_health_seen_while_serving,
    returned_after_the_store_failed
);

fn returned_after_the_store_failed() {
    let held: Arc<Mutex<Option<Storage>>> = Arc::default();
    let fail_then_end = |input: &mut HostInput| {
        let taken = Arc::clone(&held);
        input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
            *taken.lock().unwrap() = Some(storage.clone());
        }));
        let held = Arc::clone(&held);
        input.probes.serving = Some(Box::new(move |service| {
            Box::pin(async move {
                // Dropped here, so that the database can be released.
                let storage = held.lock().unwrap().take().expect("a clone");
                let _ = storage.report_status_for_test(
                    FaultStatusKind::Io,
                    "injected",
                    FaultSite::Flush,
                );
                drop(storage);
                let bound = Instant::now() + BOUND;
                let health = || service.readiness().evaluation.assessment.health;
                while health() != StorageHealthState::WriteUnavailable {
                    assert!(Instant::now() < bound, "never seen");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                service.listener_control().signal_stop().unwrap();
            })
        }));
    };
    let stopped = ListenerOutcome::Stopped;
    let seen = "write_unavailable";
    ends_by_itself("returned-unwritable", fail_then_end, "http", stopped, seen);
}

/// A run that nothing asks to stop, in which the listener of `protocol` ends.
fn ends_by_itself(
    name: &str,
    prepare: impl FnOnce(&mut HostInput),
    protocol: &str,
    outcome: ListenerOutcome,
    health: &str,
) -> HostRun {
    let fixture = Fixture::new(name);
    let error = Captured::default();
    let mut input = input(&fixture.root, &["--set", "logging.filter=warn"], &error);
    input.probes.stop_when_served = false;
    prepare(&mut input);
    let stop = HostStop::new();
    // Bounded by the parent of this child.
    let run = run_host(input.with_stop(stop.clone()));

    let lines = error.lines();
    assert!(!stop.is_requested());
    let panicked = outcome == ListenerOutcome::Panicked;
    let (class, label) = if panicked {
        (ExitClass::TaskPanicked, "task_panicked")
    } else {
        (ExitClass::ShutdownStepFailed, "shutdown_step_failed")
    };
    assert_eq!(run.exit_class(), class, "{lines:?}");
    let ended = match protocol {
        "http" => run.http_outcome(),
        _ => run.grpc_outcome(),
    };
    assert_eq!(ended, Some(outcome), "{lines:?}");
    let failed = format!(
        "event=failed exit={label} detail=listener protocol={protocol} outcome={outcome:?} \
         health={health}"
    );
    let said = |start: &str| lines.iter().filter(|line| line.starts_with(start)).count();
    assert_eq!(said("event=failed "), 1, "{lines:?}");
    assert!(lines.contains(&failed), "{lines:?}");
    assert_eq!(said("event=shutdown_step "), 9, "{lines:?}");
    let result = if panicked { "failed_steps" } else { "clean" };
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released".to_owned(),
            format!("event=exit exit={label} result={result} release=released"),
        ]
    );
    assert!(!lines.join("\n").contains(MARKER), "{lines:?}");
    drop(grax_storage::Database::open(fixture.database()).unwrap());
    run
}

in_a_child!(
    a_panic_in_a_connection_shows_no_message,
    connection_panic,
    "http.rs"
);

fn connection_panic() {
    PANIC_IN_CONNECTION.store(true, Ordering::SeqCst);
    let fixture = Fixture::new("connection-panic");
    let ([address, _], stop, run, error) = serving(&fixture, &["--set", "logging.filter=warn"]);
    assert_eq!(health(address), "", "it did not panic");
    stop.request();
    assert_task_panicked(run.join().unwrap(), &error);
    let lines = error.lines().join("\n");
    assert!(!lines.contains(MARKER), "{lines}");
}

in_a_child!(
    a_panic_in_the_grpc_listener_shows_no_message,
    grpc_listener_panic,
    "grpc.rs"
);

fn grpc_listener_panic() {
    PANIC_IN_GRPC_LISTENER.store(true, Ordering::SeqCst);
    let fixture = Fixture::new("grpc-listener-panic");
    let error = Captured::default();
    let run = run_host(input(&fixture.root, &[], &error));
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
    assert_eq!(run.grpc_outcome(), Some(ListenerOutcome::Panicked));
    let lines = error.lines().join("\n");
    assert!(!lines.contains(MARKER), "{lines}");
}

in_a_child!(
    a_panic_in_a_grpc_call_shows_no_message,
    grpc_call_panic,
    "grpc.rs"
);

fn grpc_call_panic() {
    PANIC_IN_GRPC_CONNECTION.store(true, Ordering::SeqCst);
    let fixture = Fixture::new("grpc-call-panic");
    let ([_, grpc], stop, run, error) = serving(&fixture, &["--set", "logging.filter=warn"]);
    assert!(h2::health(grpc).is_empty(), "it did not panic");
    stop.request();
    assert_task_panicked(run.join().unwrap(), &error);
    let lines = error.lines().join("\n");
    assert!(!lines.contains(MARKER), "{lines}");
}

/// A run that was stopped cleanly after a task of it had panicked.
fn assert_task_panicked(run: HostRun, error: &Captured) {
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert_eq!(
        lines[lines.len() - 3..],
        [
            "event=database_close status=released",
            "event=failed exit=task_panicked detail=panic source=thread health=healthy",
            "event=exit exit=task_panicked result=clean release=released",
        ]
    );
}

/// An error stream that refuses the address line holding this text.
struct NoAddress(Captured, &'static str);

impl Write for NoAddress {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains(self.1) {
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
    refused_line("unsaid", "event=listening");
}

in_a_child!(
    a_grpc_address_that_cannot_be_said_stops_both_listeners,
    grpc_unsaid
);

fn grpc_unsaid() {
    let (run, lines) = refused_line("grpc-unsaid", "protocol=grpc address=");
    assert_eq!(run.grpc_outcome(), Some(ListenerOutcome::Stopped));
    let start = "event=listening protocol=http address=";
    let http = lines.iter().find_map(|line| line.strip_prefix(start));
    assert_unbound(&[http.expect("HTTP was said").parse().unwrap()]);
}

/// A run whose error stream refuses the line holding `refused`.
fn refused_line(name: &str, refused: &'static str) -> (HostRun, Vec<String>) {
    let fixture = Fixture::new(name);
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    input.error = Box::new(NoAddress(error.clone(), refused));
    // It is not asked to stop: the refusal ends the run.
    let run = run_host(input.with_stop(HostStop::new()));
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::ServiceRefused, "{lines:?}");
    assert_eq!(run.http_outcome(), Some(ListenerOutcome::Stopped));
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released",
            "event=exit exit=service_refused result=clean release=released",
        ]
    );
    (run, lines)
}
