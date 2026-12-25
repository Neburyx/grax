//! A start that fails or is asked to stop, over a new database and over one that is there: what it
//! acquired is released, so that the path has no claim and opens again. Each run is made in a
//! bounded child, as it takes the process's log.

use std::io::{self, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use grax::Database;
use grax_core::MemoryOwner;
use grax_storage::{path_is_claimed_for_test, Database as Storage, FaultPlan};

use super::open_tests::{in_module_children, input, prepared, Captured, Cases};
use super::{run_host, ExitClass, HostInput, HostRun, HostStop};
use crate::hosted::ReleaseStatus;
use crate::readiness::{plant_spawn_failure, Spawned};
use crate::ListenerOutcome;

const NOTICE: &str = "event=stopping phase=startup";

/// One run for each of `cases`, over a new database and then over one that is there.
fn on_both<T: Copy>(taken: &mut Cases, cases: &[T], run: impl Fn(T, bool)) {
    for &case in cases {
        for existing in [false, true] {
            if taken.take() {
                run(case, existing);
            }
        }
    }
}

/// Nothing claims the path, and it opens again, so no handle and no clone of it is left.
fn assert_free(path: &std::path::Path) {
    assert!(!path_is_claimed_for_test(path).unwrap(), "still claimed");
    drop(Storage::open(path).expect("it opens again"));
}

fn listening(lines: &[String], protocol: &str) -> bool {
    let start = format!("event=listening protocol={protocol} ");
    lines.iter().any(|line| line.starts_with(&start))
}

fn said(lines: &[String], start: &str) -> usize {
    lines.iter().filter(|line| line.starts_with(start)).count()
}

/// An error stream that acts at a line holding `at`: it raises the handle, or else refuses the line.
struct AtLine {
    inner: Captured,
    at: &'static str,
    stop: Option<HostStop>,
}

impl Write for AtLine {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains(self.at) {
            match &self.stop {
                Some(stop) => stop.request(),
                None => return Err(io::ErrorKind::BrokenPipe.into()),
            }
        }
        self.inner.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum Failing {
    FacadeRefused,
    PanicBeforeFacade,
    /// The process has a log already, from a run before this one.
    LogInstalled,
    /// Less memory is left than the log reserves.
    LogCapacity,
    /// Enough is left for the host's log, and not for the service's after it.
    ServiceCapacity,
    IdentityLine,
    ServiceClaimed,
    HttpTaken,
    GrpcTaken,
    GrpcAddressLine,
    ReportLine,
    BeforeHandover,
    WhileServing,
}

const FAILING: [Failing; 13] = [
    Failing::FacadeRefused,
    Failing::PanicBeforeFacade,
    Failing::LogInstalled,
    Failing::LogCapacity,
    Failing::ServiceCapacity,
    Failing::IdentityLine,
    Failing::ServiceClaimed,
    Failing::HttpTaken,
    Failing::GrpcTaken,
    Failing::GrpcAddressLine,
    Failing::ReportLine,
    Failing::BeforeHandover,
    Failing::WhileServing,
];

fn failed_start(failing: Failing, existing: bool) {
    let fixture = prepared("failed-start", existing);
    let context = format!("{failing:?} existing={existing}");
    let error = Captured::default();
    let arguments = ["--set", "logging.filter=warn"];
    if let Failing::LogInstalled = failing {
        let other = prepared("failed-start-first", false);
        let first = run_host(input(&other.root, &arguments, &Captured::default()));
        assert_eq!(first.exit_class(), ExitClass::Clean, "{context}");
    }
    let mut input = input(&fixture.root, &arguments, &error);
    // What a probe takes is held until the run has returned.
    let claim = Arc::new(Mutex::new(None));
    let filled = Arc::new(Mutex::new(None));
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap();
    let grpc = input.arguments.len() - 3;
    match failing {
        Failing::FacadeRefused => {
            let fill = Arc::clone(&filled);
            // Less is left than the facade's scheduler reserves.
            input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
                let governor = storage.governor();
                let room = governor.cap() - governor.in_use() - 100;
                *fill.lock().unwrap() =
                    Some(governor.try_reserve(MemoryOwner::Query, room).unwrap());
            }));
            let fill = Arc::clone(&filled);
            input.probes.close = Some(Box::new(move |_| drop(fill.lock().unwrap().take())));
        }
        Failing::PanicBeforeFacade => {
            input.probes.before_construction = Some(Box::new(|_: &Storage| panic!("injected")));
        }
        Failing::LogInstalled => {}
        Failing::LogCapacity | Failing::ServiceCapacity => {
            let fill = Arc::clone(&filled);
            let left = match failing {
                Failing::LogCapacity => 100,
                _ => 100 << 20,
            };
            input.probes.after_construction = Some(Box::new(move |database: &Database| {
                let governor = database.governor();
                let room = governor.cap() - governor.in_use() - left;
                *fill.lock().unwrap() =
                    Some(governor.try_reserve(MemoryOwner::Query, room).unwrap());
            }));
        }
        Failing::IdentityLine => refuse(&mut input, &error, "event=identity"),
        Failing::ServiceClaimed => {
            let claim = Arc::clone(&claim);
            input.probes.after_construction = Some(Box::new(move |database: &Database| {
                *claim.lock().unwrap() = Some(database.try_claim_service(1).unwrap());
            }));
        }
        Failing::HttpTaken => {
            *input.arguments.last_mut().unwrap() = format!("server.listen={address}").into();
        }
        Failing::GrpcTaken => {
            input.arguments[grpc] = format!("server.grpc_listen={address}").into();
        }
        Failing::GrpcAddressLine => refuse(&mut input, &error, "protocol=grpc address="),
        Failing::ReportLine => refuse(&mut input, &error, "event=startup_report"),
        Failing::BeforeHandover => {
            input.probes.before_handover = Some(Box::new(|| panic!("injected")));
        }
        Failing::WhileServing => {
            input.probes.serving = Some(Box::new(|_| Box::pin(async { panic!("injected") })));
        }
    }
    let run = run_host(input);
    let lines = error.lines();
    // What the failure's line says, so that each row fails where it means to, and how the HTTP
    // and gRPC listeners ended where one was bound.
    let stopped = Some(ListenerOutcome::Stopped);
    let cancelled = Some(ListenerOutcome::Cancelled);
    let none = (None, None);
    let refused = ExitClass::ServiceRefused;
    let bind = ExitClass::ListenerBindFailure;
    let panicked = ExitClass::TaskPanicked;
    let (class, detail, ended) = match failing {
        Failing::FacadeRefused => (refused, "service error=Resource", none),
        Failing::PanicBeforeFacade => (panicked, "startup location=", none),
        Failing::LogInstalled => (refused, "logging error=AlreadyInitialized", none),
        Failing::LogCapacity => (refused, "logging error=ResourceLimit", none),
        Failing::ServiceCapacity => (refused, "service error=Resource", none),
        Failing::IdentityLine => (refused, "logging error=BrokenPipe", none),
        Failing::ServiceClaimed => (refused, "service error=Core", none),
        Failing::HttpTaken => (bind, "listener protocol=http error=AddrInUse", none),
        Failing::GrpcTaken => {
            let detail = "listener protocol=grpc error=AddrInUse";
            (bind, detail, (stopped, None))
        }
        Failing::GrpcAddressLine | Failing::ReportLine => {
            (refused, "logging error=BrokenPipe", (stopped, stopped))
        }
        Failing::BeforeHandover => (panicked, "serving location=", none),
        // The runtime ends with the listeners' tasks still on it.
        Failing::WhileServing => (panicked, "serving location=", (cancelled, cancelled)),
    };
    assert_eq!(run.exit_class(), class, "{context}: {lines:?}");
    assert_eq!(said(&lines, "event=failed "), 1, "{context}: {lines:?}");
    let failed = format!("event=failed exit={} detail={detail}", name(class));
    assert_eq!(said(&lines, &failed), 1, "{context}: {lines:?}");
    if let Failing::ServiceCapacity = failing {
        // The host's own log fitted.
        assert_eq!(said(&lines, "event=identity"), 1, "{context}: {lines:?}");
    }
    // A start that failed before the report has none; the run that serves wrote it.
    let served = matches!(failing, Failing::WhileServing);
    assert_eq!(reported(&lines), served, "{context}: {lines:?}");
    let outcomes = (run.http_outcome(), run.grpc_outcome());
    assert_eq!(outcomes, ended, "{context}: {lines:?}");
    assert!(released(&run), "{context}: {lines:?}");
    drop(run);
    drop(claim.lock().unwrap().take());
    drop(filled.lock().unwrap().take());
    assert_free(&fixture.database());
}

fn reported(lines: &[String]) -> bool {
    lines
        .iter()
        .any(|line| line.contains("event=startup_report "))
}

fn name(class: ExitClass) -> &'static str {
    match class {
        ExitClass::ListenerBindFailure => "listener_bind_failure",
        ExitClass::TaskPanicked => "task_panicked",
        _ => "service_refused",
    }
}

fn refuse(input: &mut HostInput, error: &Captured, at: &'static str) {
    input.error = Box::new(AtLine {
        inner: error.clone(),
        at,
        stop: None,
    });
}

fn released(run: &HostRun) -> bool {
    matches!(run.close_status(), Some(ReleaseStatus::Released { .. }))
}

#[test]
fn a_failed_start_leaves_the_path_free() {
    in_module_children(
        "start_tests",
        "a_failed_start_leaves_the_path_free",
        FAILING.len() * 2,
        |taken| on_both(taken, &FAILING, failed_start),
    );
}

/// Where the stop is asked for.
#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
    BeforeTheOpen,
    AfterTheOpen,
    AfterTheLog,
    AfterTheService,
    AfterHttp,
    /// Seen by the wait of a run that serves, so nothing says the start was cut short.
    AfterGrpc,
    /// After the open, with a close that then fails.
    AfterTheOpenAndTheCloseFails,
}

const STOPS: [At; 7] = [
    At::BeforeTheOpen,
    At::AfterTheOpen,
    At::AfterTheLog,
    At::AfterTheService,
    At::AfterHttp,
    At::AfterGrpc,
    At::AfterTheOpenAndTheCloseFails,
];

fn stopped_start(at: At, existing: bool) {
    let fixture = prepared("stopped-start", existing);
    let context = format!("{at:?} existing={existing}");
    let error = Captured::default();
    let stop = HostStop::new();
    let quiet = ["--set", "logging.filter=warn"];
    let mut input = input(&fixture.root, &quiet, &error).with_stop(stop.clone());
    // Only the point under test asks.
    input.probes.stop_when_served = false;
    let asked = stop.clone();
    match at {
        At::BeforeTheOpen => asked.request(),
        At::AfterTheOpen | At::AfterTheOpenAndTheCloseFails => {
            if at == At::AfterTheOpenAndTheCloseFails {
                let plan = FaultPlan::new();
                input.probes.fault_plan = Some(plan.clone());
                plan.arm_close_sync_failure();
            }
            input.probes.after_construction = Some(Box::new(move |_: &Database| asked.request()));
        }
        At::AfterTheLog | At::AfterHttp | At::AfterGrpc => {
            let line = match at {
                At::AfterTheLog => "database=",
                At::AfterHttp => "protocol=http address=",
                _ => "protocol=grpc address=",
            };
            input.error = Box::new(AtLine {
                inner: error.clone(),
                at: line,
                stop: Some(asked),
            });
        }
        At::AfterTheService => {
            input.probes.before_handover = Some(Box::new(move || asked.request()));
        }
    }
    let run = run_host(input);
    let lines = error.lines();
    let context = format!("{context}: {lines:?}");
    let failing = at == At::AfterTheOpenAndTheCloseFails;
    let class = if failing {
        ExitClass::ShutdownStepFailed
    } else {
        ExitClass::Clean
    };
    assert_eq!(run.exit_class(), class, "{context}");
    let notices = usize::from(at != At::AfterGrpc);
    assert_eq!(said(&lines, NOTICE), notices, "{context}");
    let served = matches!(at, At::AfterTheService | At::AfterHttp | At::AfterGrpc);
    let logged = served || at == At::AfterTheLog;
    assert_eq!(said(&lines, "event=identity") == 1, logged, "{context}");
    assert_eq!(run.shutdown_report().is_some(), served, "{context}");
    let http = matches!(at, At::AfterHttp | At::AfterGrpc);
    let grpc = at == At::AfterGrpc;
    assert_eq!(listening(&lines, "http"), http, "{context}");
    assert_eq!(listening(&lines, "grpc"), grpc, "{context}");
    // Only a start that bound both addresses is reported.
    assert_eq!(reported(&lines), grpc, "{context}");
    let stopped = |bound: bool| bound.then_some(ListenerOutcome::Stopped);
    assert_eq!(run.http_outcome(), stopped(http), "{context}");
    assert_eq!(run.grpc_outcome(), stopped(grpc), "{context}");
    if at == At::BeforeTheOpen {
        assert_eq!(lines, ["event=starting", NOTICE], "{context}");
        assert_eq!(run.close_status(), None, "{context}");
        assert_eq!(fixture.database().exists(), existing, "{context}");
    } else if !failing {
        assert!(released(&run), "{context}");
    }
    if failing {
        assert!(!released(&run), "{context}");
        let failed = "event=failed exit=shutdown_step_failed detail=database_close ";
        assert_eq!(said(&lines, failed), 1, "{context}");
    }
    drop(run);
    if fixture.database().exists() {
        assert_free(&fixture.database());
    }
}

#[test]
fn a_stop_during_the_start_releases_what_was_acquired() {
    in_module_children(
        "start_tests",
        "a_stop_during_the_start_releases_what_was_acquired",
        STOPS.len() * 2,
        |taken| on_both(taken, &STOPS, stopped_start),
    );
}

/// The service's readiness poller spawns two threads; each in turn is refused.
fn refused_readiness_thread(thread: Spawned, existing: bool) {
    let fixture = prepared("no-readiness-thread", existing);
    let context = format!("{thread:?} existing={existing}");
    let error = Captured::default();
    let input = input(&fixture.root, &[], &error);
    plant_spawn_failure(thread);

    let run = run_host(input);

    let lines = error.lines();
    assert_eq!(
        run.exit_class(),
        ExitClass::ServiceRefused,
        "{context}: {lines:?}"
    );
    assert_eq!(
        said(&lines, "event=failed exit=service_refused detail=service "),
        1,
        "{context}: {lines:?}"
    );
    assert!(!listening(&lines, "http"), "{context}: {lines:?}");
    assert!(released(&run), "{context}: {lines:?}");
    drop(run);
    assert_free(&fixture.database());
}

#[test]
fn a_readiness_thread_that_cannot_start_refuses_the_service_and_releases_the_database() {
    in_module_children(
        "start_tests",
        "a_readiness_thread_that_cannot_start_refuses_the_service_and_releases_the_database",
        4,
        |taken| {
            let both = [Spawned::Probe, Spawned::Publisher];
            on_both(taken, &both, refused_readiness_thread);
        },
    );
}
