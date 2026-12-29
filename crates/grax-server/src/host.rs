//! The host entry point behind the `grax-server` binary: captured process inputs in, redacted
//! diagnostic lines and an exit class out.

mod args;
#[cfg(test)]
mod failure_matrix_tests;
#[cfg(feature = "host-selectors")]
mod holds;
mod log_target;
#[cfg(all(test, unix))]
mod log_target_tests;
mod logging;
mod open;
#[cfg(test)]
mod open_tests;
#[cfg(test)]
mod panic_class_tests;
#[cfg(test)]
mod panic_tests;
#[cfg(test)]
mod readiness_panic_tests;
mod report;
#[cfg(test)]
mod report_tests;
mod running;
#[cfg(feature = "host-selectors")]
pub(crate) mod seam_texts;
#[cfg(test)]
mod selector_tests;
#[cfg(feature = "host-selectors")]
mod selectors;
mod serve;
#[cfg(test)]
mod serve_tests;
#[cfg(test)]
mod service_tests;
#[cfg(test)]
mod serving_tests;
#[cfg(unix)]
mod signals;
#[cfg(test)]
mod start_tests;
mod startup_readiness;
#[cfg(test)]
mod startup_readiness_tests;
mod startup_report;
mod stop;
mod supervision;
#[cfg(test)]
mod tests;
#[cfg_attr(not(unix), allow(dead_code))] // only Unix can start it
mod watchdog;
#[cfg(all(test, unix))]
mod watchdog_tests;

pub(crate) use args::surface_names;
pub use stop::HostStop;

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::{ErrorKind, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use grax_storage::{DatabaseTargetKind, EngineIdentity, MemoryConfig, RecordedEngine};

use crate::bootstrap::{
    classify_bootstrap, BootstrapConfigKey, BootstrapOverride, BootstrapRefusal,
    BootstrapResolutionContext, BootstrapValidationError, BootstrapValueSource,
    ValidatedBootstrapPlan,
};
use crate::host_log::LogOutcome;
use crate::hosted::{CloseDetail, LateClose, ReleaseStatus, RetainedDatabase};
use crate::panic_hook::{
    install_sanitizing_panic_hook, reported_panics, take_stashed_location, ExecutionUnitPanicGuard,
    GraxThreadScope,
};
use crate::{ExecutionService, ListenerOutcome, ShutdownReport};

/// Everything the host takes from its process, captured by the caller.
pub struct HostInput {
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    invocation_directory: Option<PathBuf>,
    output: Box<dyn Write + Send>,
    error: Box<dyn Write + Send>,
    stop: HostStop,
    /// Whether the run takes SIGINT and SIGTERM.
    #[cfg(unix)]
    signals: bool,
    /// Whether the run may end the process.
    #[cfg(unix)]
    exit_watchdog: bool,
    /// Runs inside the startup path, so a test can make it fail there.
    #[cfg(test)]
    startup_probe: Option<fn()>,
    /// Runs outside every guard, just before the run returns.
    #[cfg(test)]
    unguarded_probe: Option<fn()>,
    probes: Probes,
}

/// A test's one-time look at what the host holds.
#[cfg(any(test, feature = "host-selectors"))]
type Probe<T> = Box<dyn FnOnce(&T) + Send>;

/// A test's one-time hand on the limits of the close.
#[cfg(any(test, feature = "host-selectors"))]
type CloseProbe = Box<dyn FnOnce(&mut grax_storage::CloseLimits) + Send>;

/// A test's part of the host's future, made once there is a service.
#[cfg(any(test, feature = "host-selectors"))]
type Serving = Box<
    dyn FnOnce(Arc<ExecutionService>) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()>>>
        + Send,
>;

/// Where a test can act on the database's acquisition and release. Empty in a normal build.
#[derive(Default)]
struct Probes {
    /// Is attached to the store by the create or the open.
    #[cfg(any(test, feature = "host-selectors"))]
    fault_plan: Option<grax_storage::FaultPlan>,
    /// Runs with the storage handle held, before the facade is built over it.
    #[cfg(any(test, feature = "host-selectors"))]
    before_construction: Option<Probe<grax_storage::Database>>,
    /// Runs with the facade built and held.
    #[cfg(any(test, feature = "host-selectors"))]
    after_construction: Option<Probe<grax::Database>>,
    /// Runs inside each attempt to settle the scheduler.
    #[cfg(test)]
    settlement: Option<Box<dyn FnMut() + Send>>,
    /// Runs inside the boundary around the close, on the limits the close is then given.
    #[cfg(any(test, feature = "host-selectors"))]
    close: Option<CloseProbe>,
    /// Runs in the host's own future, on its runtime, with the service before it is shut down.
    #[cfg(any(test, feature = "host-selectors"))]
    serving: Option<Serving>,
    /// Runs with the service started and the log still in the host's hands.
    #[cfg(any(test, feature = "host-selectors"))]
    before_handover: Option<Box<dyn FnOnce() + Send>>,
    /// Runs in the host's own future once a failed start of the listeners is said.
    #[cfg(test)]
    stopping: Option<Box<dyn FnOnce() + Send>>,
    /// Asks the run to stop once both listeners are bound.
    #[cfg(test)]
    stop_when_served: bool,
    /// Starts the service with these hands on its readers and its writer.
    #[cfg(test)]
    hooks: Option<(crate::read_executor::TestHook, crate::writer::WriterHook)>,
    /// Starts no service, which leaves the run on the route of a start that fails before one.
    #[cfg(test)]
    no_service: bool,
    /// Stands in for the registration of the signals, which then fails with this.
    #[cfg(all(test, unix))]
    refused_signals: Option<ErrorKind>,
    /// Stands in for the start of the watchdog, which then fails with this.
    #[cfg(all(test, unix))]
    refused_watchdog: Option<ErrorKind>,
    /// Runs before each write to the log file, on the log's thread.
    #[cfg(test)]
    log_stall: Option<Box<dyn FnMut() + Send>>,
    /// Runs before each write of a line the host waits for to the log file.
    #[cfg(test)]
    required_watch: Option<Box<dyn FnMut() + Send>>,
}

#[cfg(test)]
impl Probes {
    fn stall(&mut self, writer: &mut Box<dyn Write + Send>) {
        Self::before_writes(self.log_stall.take(), writer);
    }

    fn watch(&mut self, writer: &mut Box<dyn Write + Send>) {
        Self::before_writes(self.required_watch.take(), writer);
    }

    fn before_writes(first: Option<Box<dyn FnMut() + Send>>, writer: &mut Box<dyn Write + Send>) {
        struct Stalled(Box<dyn Write + Send>, Box<dyn FnMut() + Send>);
        impl Write for Stalled {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                (self.1)();
                self.0.write(bytes)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.0.flush()
            }
        }
        if let Some(stall) = first {
            let inner = std::mem::replace(writer, Box::new(std::io::sink()));
            *writer = Box::new(Stalled(inner, stall));
        }
    }
}

impl HostInput {
    /// Gather the captured inputs. `arguments` excludes the program name. Relative paths are
    /// resolved against `invocation_directory`, never against the process's working directory.
    pub fn new(
        arguments: Vec<OsString>,
        environment: Vec<(OsString, OsString)>,
        invocation_directory: Option<PathBuf>,
        output: Box<dyn Write + Send>,
        error: Box<dyn Write + Send>,
    ) -> Self {
        Self {
            arguments,
            environment,
            invocation_directory,
            output,
            error,
            stop: HostStop::new(),
            #[cfg(unix)]
            signals: false,
            #[cfg(unix)]
            exit_watchdog: false,
            #[cfg(test)]
            startup_probe: None,
            #[cfg(test)]
            unguarded_probe: None,
            probes: Probes::default(),
        }
    }

    /// Let `stop` ask this run to stop.
    pub fn with_stop(mut self, stop: HostStop) -> Self {
        self.stop = stop;
        self
    }

    /// Make the run take SIGINT and SIGTERM as requests to stop. A run registers no signal
    /// otherwise. Once it has returned a signal no longer ends the process, though a handler
    /// installed earlier still runs: the handlers cannot be restored.
    #[cfg(unix)]
    pub fn with_signals(mut self) -> Self {
        self.signals = true;
        self
    }

    /// Let the run end the process if something blocks after the run was allowed to end. It is for
    /// the `grax-server` binary. **It ends the process**, also after `run_host` has returned: once
    /// the limit has started nothing stops it. See [`run_host`].
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn with_exit_watchdog(mut self) -> Self {
        self.exit_watchdog = true;
        self
    }
}

impl fmt::Debug for HostInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostInput(<redacted>)")
    }
}

/// Why a host run ended. Each class has a stable process exit number.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExitClass {
    /// Nothing failed.
    Clean,
    /// The arguments, environment, file or resolved configuration were refused.
    ConfigurationInvalid,
    /// The database could not be opened or created, or its store was found failed before anything
    /// was bound.
    StorageRefused,
    /// The service could not be started.
    ServiceRefused,
    /// A listener address could not be bound.
    ListenerBindFailure,
    /// A task of the host panicked.
    TaskPanicked,
    /// Shutdown ran to its end with a failed step.
    ShutdownStepFailed,
}

impl ExitClass {
    /// The process exit number.
    pub const fn code(self) -> u8 {
        match self {
            Self::Clean => 0,
            Self::ConfigurationInvalid => 2,
            Self::StorageRefused => 3,
            Self::ServiceRefused => 4,
            Self::ListenerBindFailure => 5,
            Self::TaskPanicked => 6,
            Self::ShutdownStepFailed => 7,
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::ConfigurationInvalid => "configuration_invalid",
            Self::StorageRefused => "storage_refused",
            Self::ServiceRefused => "service_refused",
            Self::ListenerBindFailure => "listener_bind_failure",
            Self::TaskPanicked => "task_panicked",
            Self::ShutdownStepFailed => "shutdown_step_failed",
        }
    }
}

/// The result of one host run.
#[derive(Debug)]
pub struct HostRun {
    exit_class: ExitClass,
    close_status: Option<ReleaseStatus>,
    close_detail: Option<CloseDetail>,
    retained: Option<RetainedDatabase>,
    /// A refusal of the close of a kind not known here. It owns whatever was not given up.
    #[allow(dead_code)] // never read: kept for the ownership it holds
    unrecognised: Option<Box<grax::DatabaseCloseError>>,
    /// Set for a run that stopped a service. Boxed, so that a run stays small to move.
    stopped: Option<Box<StoppedService>>,
}

/// What a run keeps of its service.
#[derive(Debug)]
struct StoppedService {
    report: ShutdownReport,
    late: Option<LateClose>,
    http: Option<ListenerOutcome>,
    grpc: Option<ListenerOutcome>,
    /// The service of a run whose database was not released and gave back no handle: whatever it
    /// still holds stays held for as long as this run does.
    #[allow(dead_code)] // never read: kept for the ownership it holds
    kept: Option<KeptService>,
}

/// A service that is only held.
struct KeptService(#[allow(dead_code)] Arc<ExecutionService>);

impl fmt::Debug for KeptService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ExecutionService")
    }
}

impl HostRun {
    /// The report of the service's shutdown, or `None` if the run started no service.
    pub fn shutdown_report(&self) -> Option<&ShutdownReport> {
        self.stopped.as_ref().map(|stopped| &stopped.report)
    }

    /// How the HTTP listener ended, or `None` if none was served or the run lost track of it.
    pub fn http_outcome(&self) -> Option<ListenerOutcome> {
        self.stopped.as_ref()?.http
    }

    /// How the gRPC listener ended, or `None` if none was served or the run lost track of it.
    pub fn grpc_outcome(&self) -> Option<ListenerOutcome> {
        self.stopped.as_ref()?.grpc
    }

    /// What closing the database after unfinished work came to, or `None` if there was none left.
    pub fn late_close(&self) -> Option<&LateClose> {
        self.stopped.as_ref()?.late.as_ref()
    }

    /// Why the run ended.
    pub fn exit_class(&self) -> ExitClass {
        self.exit_class
    }

    /// What became of the database, or `None` if the run never acquired one.
    pub fn close_status(&self) -> Option<ReleaseStatus> {
        self.close_status
    }

    /// Why the database was not released, or `None` if it was or none was acquired.
    pub fn close_detail(&self) -> Option<CloseDetail> {
        self.close_detail
    }

    /// The handle a close that did not release the database gave back, once. Dropping this value or
    /// the run that holds it releases that handle's share. Releasing the last one waits, without
    /// limit, for a disk operation of the database that is stuck.
    pub fn take_retained_database(&mut self) -> Option<RetainedDatabase> {
        self.retained.take()
    }
}

/// Read and validate the configuration, open the database or create it where there is none, report
/// that on the error stream, start the service over it, serve it over HTTP on `server.listen` and
/// over gRPC on `server.grpc_listen` until a stop is asked for, and shut it down.
///
/// A stop is asked for through [`HostInput::with_stop`] or by a signal; with neither, once it
/// serves, the run ends only if a listener ends by itself: one that does so before a stop was asked
/// for is said (`event=failed`, `detail=listener`), the service is shut down, and the run is task
/// panicked where the listener panicked and a failed shutdown step otherwise. A stop is not a
/// failure when it comes while the run is still starting: the start goes no further and what was
/// acquired is released. It is looked for before the database is opened, after it is, after the log
/// is installed, after the service has started and after each address is bound; a call under way is
/// not interrupted. Where it is seen before both addresses are bound, `event=stopping
/// phase=startup` says so. Where the service listens is said in a required line for each,
/// `event=listening`, with the real port. Once both are bound, one more required line,
/// `event=startup_report`, says whether the database was created or opened, the configuration's
/// digest, both addresses, the store's health at its first check and, for a database that was
/// opened, what the open measured. A second request changes nothing, and the shutdown of a service
/// says so once. For a run that started a service, after the shutdown and the late close where one
/// ran, the error stream gets each step, each listener's end, the operation the shutdown found
/// running if there was one, the log's end, each write the shutdown waited for with the id of its
/// request, what became of the database, `event=failed` where the shutdown or a panic is what
/// failed the run or the signal thread panicked (a failure of the start or of serving is said
/// before the shutdown; every such line ends with the store's health as last observed, `unknown`
/// before the first check) and, last, `event=exit` with the class, the shutdown's result and the
/// release. A run that started no service gets no `event=exit`. An address that cannot be bound
/// ends the run as a listener bind failure, and nothing stays bound. The shutdown waits for the
/// requests of the listeners at most `shutdown.transport_join_ms`, and one still being served then
/// is cut off with its connection and ends the run as a failed shutdown step.
///
/// Once the database is open the process log is installed over the configured stream. The host then
/// writes a line with the engine's identity and an id of the run, `event=identity`, to that stream
/// and, when it is standard output, to the error stream too, in the configured format and whatever
/// the filter; a failure of the start after it is written the same way. A process takes one log, so
/// a later run that gets this far is refused as service refused, as is one whose log cannot be
/// installed or whose service cannot be started. The service closes the log, within
/// `shutdown.log_join_ms`, once its work is finished and before it closes the database. After a
/// close that timed out, or one whose outcome is not known, a line that would wait for the stream the
/// log may still be inside is dropped,
/// and that stream is not released when this returns.
///
/// A service that was started is always shut down, whatever fails or panics afterwards, and this
/// does not return before it holds the report: an attempt that unwinds is repeated every second.
/// While accepted writes, the scheduler or the writer are unfinished it waits for them without
/// limit, saying so, and closes nothing until they are done. A run that failed keeps its class; any
/// other is clean only if the shutdown stopped with no failed step, released the database and left
/// nothing to close afterwards, and ends as a failed shutdown step if not.
///
/// A run that would be clean or a failed shutdown step is task panicked if a thread or task of the
/// server panicked between the start of the run and the stop being decided, or if the signal thread
/// or the log's writer panicked at any time. A panic inside the execution of a read, a write, a
/// compaction or a backup, which is caught there and answered with an error, does not count. A
/// panic in the shutdown's coordinator or its steps keeps the run a failed shutdown step, and every
/// other class is kept whatever panicked.
///
/// If the shutdown coordinator panics twice, the log and the database can be left unclosed though
/// the work is finished: the run then ends as a failed shutdown step and keeps the service, and
/// log lines still queued can be lost.
///
/// Without a service the database is released the same way: the scheduler is settled, an attempt
/// that panics repeated every second, then the log is closed and then the database.
///
/// A line of the start that cannot be written ends the run as service refused, and a panic during
/// the start, the writing of those lines included, ends it as task panicked. Once a failure has
/// decided the class, an error or panic while it is reported, or a stream that panics when it is
/// released, changes nothing. An interrupted write or flush is tried again, at most 16 times in a row
/// without a byte written; no other returned error is retried.
///
/// The first call installs the process panic hook the server uses. A hook installed later replaces
/// it: later runs then lose its protection and report a contained panic's location as unknown.
///
/// The run builds a runtime of its own, so it is not to be called from inside one. It ends that
/// runtime once the service is shut down, waiting at most `shutdown.runtime_teardown_ms` for work
/// still running on its threads.
///
/// With [`HostInput::with_exit_watchdog`], which the `grax-server` binary uses, something that
/// blocks once the run is allowed to end no longer holds the process: after
/// `shutdown.runtime_teardown_ms` and 5 s more it is ended without exit handlers, with the exit
/// number of the failure already decided, or 7, and nothing more is written. Such an end cannot be
/// told from an ordinary 7. The run is allowed to end once the database close has returned or will
/// not run, or no database is held, no durable work is unfinished and no close after it is due or
/// running. Before that nothing is ended by force: a stream that blocks while a line of the start, a failure that is
/// said ahead of the shutdown or a notice of a wait is written still holds the process, as does a
/// close that never returns. Then only killing the process ends it, which loses no acknowledged
/// commit.
///
/// A close that gave up on a stuck disk operation returns with the database still held. Dropping
/// the returned value, or an ordinary process exit, can then wait without limit; the `grax-server`
/// binary ends without either. While a call into the storage engine has not returned at all,
/// neither the run's class nor a limit on how long it or the process's exit takes is guaranteed.
///
/// Once installed, a panic on a thread whose name starts with `grax-` (a reserved prefix), or on
/// the calling thread during this call, writes only the thread and the source location to standard
/// error and does not reach a hook installed earlier; a panic the server contains writes nothing
/// there. Other threads are unaffected, and a runtime the caller builds is the caller's. A panic
/// that does unwind out of this function still carries its payload.
///
/// With [`HostInput::with_signals`], SIGINT and SIGTERM are registered right after the first line,
/// and the thread that reads them is joined before this returns. A registration that fails ends the
/// run as service refused. If the thread that reads the signals panics, it asks for a stop, as no
/// signal could any longer, and the run is task panicked as said above. The panic's own line is
/// written to standard error before that stop, so a standard error that is blocked delays it, as a
/// blocked stream holds the exit elsewhere.
///
/// Before it binds, the run waits at most 5 s for the service's first check of the store and writes
/// one `event=readiness` line. A store found failed is refused, with nothing bound. A stop asked for
/// by then ends the wait, and nothing is bound.
pub fn run_host(input: HostInput) -> HostRun {
    install_sanitizing_panic_hook();
    // Declared first, so that it covers the drop of everything declared after it.
    let _grax_thread = GraxThreadScope::new();
    let panics_before = reported_panics();
    let HostInput {
        arguments,
        environment,
        invocation_directory,
        output,
        error,
        stop,
        #[cfg(unix)]
        signals,
        #[cfg(unix)]
        exit_watchdog,
        #[cfg(test)]
        startup_probe,
        #[cfg(test)]
        unguarded_probe,
        mut probes,
    } = input;
    let output = logging::SharedStream::new(output);
    let mut diagnostics = Diagnostics {
        stream: logging::SharedStream::new(error),
        abandoned: false,
        required: None,
        engine: EngineIdentity::of_this_build().persisted_name(),
        health: None,
        watchdog: watchdog::Watchdog::default(),
    };
    // Its own failure is said once the run has begun.
    #[cfg(feature = "host-selectors")]
    let selected = selectors::arm(&environment, &output, &diagnostics, &mut probes);

    // Outside every unwind boundary, so whatever the start acquired is still here afterwards.
    let mut holder = open::Holder::default();
    let mut log = None;
    #[cfg(unix)]
    let mut signal_thread = None;
    let started = contained(|| {
        diagnostics.startup_line(format_args!("event=starting"))?;
        #[cfg(unix)]
        if exit_watchdog {
            start_watchdog(&mut diagnostics.watchdog, &probes)?;
        }
        #[cfg(unix)]
        if signals {
            signal_thread = Some(listen_for_signals(stop.clone(), &probes)?);
        }
        #[cfg(test)]
        if let Some(probe) = startup_probe {
            probe();
        }
        #[cfg(feature = "host-selectors")]
        selected?;
        let plan = configure(arguments, environment, invocation_directory.as_deref())?;
        let teardown = plan.shutdown_limits().runtime_teardown();
        diagnostics.watchdog.set_teardown(teardown);
        if stopped_in_start(&stop, &mut diagnostics) {
            return Ok(None);
        }
        // Before the database, so that a log file that cannot be used leaves no new one.
        #[cfg_attr(not(test), allow(unused_mut))]
        let mut log_file = log_target::open(&plan, &diagnostics)?;
        #[cfg(test)]
        if let Some(file) = &mut log_file {
            probes.stall(&mut file.writer);
            probes.watch(&mut file.required);
        }
        let state = open::acquire(&plan, &mut holder, &mut probes)?;
        if stopped_in_start(&stop, &mut diagnostics) {
            return Ok(None);
        }
        let governor = holder
            .governor()
            .expect("an acquired database has its facade");
        let stream = &diagnostics.stream;
        let (writer, required, lost) = match log_file {
            Some(file) => (Some(file.writer), Some(file.required), Some(file.lost)),
            None => (None, None, None),
        };
        let mut installed = logging::install(&plan, &governor, &output, stream, writer)?;
        if let Some(lost) = lost {
            installed.watch_file(lost);
        }
        log = Some(installed);
        diagnostics.required = Some(logging::RequiredLines::new(&plan, &output, required)?);
        diagnostics.startup_required_line("event=identity")?;
        diagnostics.startup_line(format_args!("database={state}"))?;
        report(&mut diagnostics, &plan)?;
        let started = (!stopped_in_start(&stop, &mut diagnostics)).then_some((plan, state));
        Ok(started)
    })
    .unwrap_or_else(|location| Err(Failure::panicked(location)));

    // Outside the guard above, under which a panic in a task of the runtime would not be reported.
    let served = match started {
        Ok(Some((plan, state))) => running::serve(
            running::Begun {
                plan: &plan,
                state,
                panics_before,
            },
            &stop,
            &mut holder,
            &mut log,
            &mut diagnostics,
            &mut probes,
        ),
        // Stopped during the start: what was acquired is released, as after any run.
        Ok(None) => running::Served::NoService(Ok(())),
        Err(failure) => running::Served::NoService(Err(failure)),
    };

    // Each route joins the thread just before it decides the run's class: only then is it known
    // whether the thread panicked.
    #[cfg(unix)]
    let signals_panicked = move || {
        contained(move || {
            signal_thread.is_some_and(|thread| thread.join() == signals::SignalEnd::Panicked)
        })
        .unwrap_or(true)
    };
    #[cfg(not(unix))]
    let signals_panicked = || false;

    // With no database held there is no close to wait for: what is left is saying why and
    // returning.
    if matches!(served, running::Served::NoService(_)) && !holder.holds_database() {
        diagnostics.watchdog.arm();
    }

    let mut run = HostRun {
        exit_class: ExitClass::Clean,
        close_status: None,
        close_detail: None,
        retained: None,
        unrecognised: None,
        stopped: None,
    };
    match served {
        running::Served::NoService(result) => {
            // Read here, where the run is decided to end: what panics in the release is not counted.
            let mut panics = Panics {
                threads: reported_panics() != panics_before,
                ..Panics::default()
            };
            // Told before the lines of a release, which may block.
            if result.is_ok() && panics.threads {
                diagnostics.watchdog.class(ExitClass::TaskPanicked);
            }
            let mut raised = false;
            let (exit_class, release) = match result {
                Ok(()) => {
                    let (closed, release) =
                        wind_down(&mut holder, log, &mut diagnostics, &mut probes);
                    panics.log = closed == Some(LogOutcome::Panicked);
                    let failure = release
                        .as_ref()
                        .and_then(open::Release::failure)
                        .or_else(|| closed.and_then(log_failure));
                    match failure {
                        Some(failure) => {
                            raised = panics.replaces(failure.class);
                            let failure = panics.raise(failure);
                            (report_failure(&mut diagnostics, failure), release)
                        }
                        None => (ExitClass::Clean, release),
                    }
                }
                Err(failure) => {
                    // The cause is said first: the release may have to wait.
                    let class = report_failure(&mut diagnostics, failure);
                    let (closed, release) =
                        wind_down(&mut holder, log, &mut diagnostics, &mut probes);
                    panics.log = closed == Some(LogOutcome::Panicked);
                    (class, release)
                }
            };
            panics.signals = signals_panicked();
            run.exit_class = after_panics(exit_class, raised, panics, &mut diagnostics);
            if let Some(release) = release {
                run.close_status = Some(release.closed.status);
                run.close_detail = release.closed.detail;
                run.retained = release.closed.retained;
                run.unrecognised = release.closed.unrecognised.map(Box::new);
            }
        }
        running::Served::Stopped(stopped) => {
            (*stopped).conclude(signals_panicked(), &mut diagnostics, &mut run);
        }
    }
    // Each stream is the caller's code, released on its own so that neither can unwind past the
    // other. The result of the run is already decided.
    let _ = contained(move || drop(diagnostics));
    let _ = contained(move || drop(output));
    #[cfg(test)]
    if let Some(probe) = unguarded_probe {
        probe();
    }
    run
}

/// Whether a stop was asked for while the run is still starting, saying so where it was. The
/// caller then goes no further with the start.
fn stopped_in_start(stop: &HostStop, diagnostics: &mut Diagnostics) -> bool {
    let requested = stop.is_requested();
    if requested {
        // A notice: the run ends the same way whether it can be said.
        let _ = diagnostics.write(format_args!("event=stopping phase=startup"));
    }
    requested
}

/// Let go of what the run holds, in order: the scheduler is settled, then the log is closed, then
/// the database. A log that did not close in time may still be inside its stream, so a line after
/// it is dropped where it would have to wait for that stream.
fn wind_down(
    holder: &mut open::Holder,
    log: Option<logging::Logging>,
    diagnostics: &mut Diagnostics,
    probes: &mut Probes,
) -> (Option<LogOutcome>, Option<open::Release>) {
    let settlement = open::settle_held(holder, diagnostics, probes);
    // What is said from here on goes to the error stream alone.
    diagnostics.required = None;
    let closed = log.map(|log| contained(move || log.close()).unwrap_or(LogOutcome::Panicked));
    diagnostics.abandoned = closed == Some(LogOutcome::TimedOut);
    let release = open::close_held(holder, settlement, diagnostics, probes);
    (closed, release)
}

/// What makes an otherwise successful run a failed one, if its log did not close cleanly.
fn log_failure(closed: LogOutcome) -> Option<Failure> {
    let outcome = match closed {
        LogOutcome::Completed => return None,
        LogOutcome::Failed => "failed",
        LogOutcome::TimedOut => "timed_out",
        LogOutcome::Panicked => "panicked",
        LogOutcome::Absent => "absent",
    };
    Some(Failure {
        class: ExitClass::ShutdownStepFailed,
        detail: "log_close",
        fields: format!("log={outcome}"),
    })
}

/// What a run saw of panics that did not end it where they happened.
#[derive(Clone, Copy, Debug, Default)]
struct Panics {
    /// The signal thread panicked.
    signals: bool,
    /// The writer of the host's log panicked. Its panic is contained, so nothing else says so.
    log: bool,
    /// A thread of Grax's own panicked before the run was decided to end.
    threads: bool,
}

impl Panics {
    fn any(self) -> bool {
        self.signals || self.log || self.threads
    }

    /// Whether a run of this class is one whose task panicked: only a clean run and a failed
    /// shutdown step give way. Every other class is an earlier failure and is kept.
    fn replaces(self, class: ExitClass) -> bool {
        self.any() && matches!(class, ExitClass::Clean | ExitClass::ShutdownStepFailed)
    }

    /// `failure`, which has not been said yet, with the class it then has.
    fn raise(self, failure: Failure) -> Failure {
        if self.replaces(failure.class) {
            failure.with_class(ExitClass::TaskPanicked)
        } else {
            failure
        }
    }
}

/// The class the run ends with, given what panicked. Where that changes a class that has been
/// decided, a line says why. So does one for the signal thread's panic where `raised`: a failure
/// with another cause has been said with the class the panics gave it.
fn after_panics(
    class: ExitClass,
    raised: bool,
    panics: Panics,
    diagnostics: &mut Diagnostics,
) -> ExitClass {
    let unsaid = if raised {
        panics.signals
    } else {
        panics.replaces(class)
    };
    if !unsaid {
        return class;
    }
    let (detail, fields) = if panics.signals {
        ("signals", "thread=grax-signals")
    } else if panics.log {
        ("log_close", "log=panicked")
    } else {
        ("panic", "source=thread")
    };
    let failure = Failure {
        class: ExitClass::TaskPanicked,
        detail,
        fields: fields.to_owned(),
    };
    report_failure(diagnostics, failure)
}

/// Register the signals. Nothing has been acquired when this fails.
#[cfg(unix)]
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
fn listen_for_signals(stop: HostStop, probes: &Probes) -> Result<signals::SignalThread, Failure> {
    #[cfg(test)]
    if let Some(kind) = probes.refused_signals {
        return Err(refused_signals(kind.into()));
    }
    signals::start(stop).map_err(refused_signals)
}

/// Start the watchdog. Nothing has been acquired when this fails.
#[cfg(unix)]
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
fn start_watchdog(watchdog: &mut watchdog::Watchdog, probes: &Probes) -> Result<(), Failure> {
    let refused = |error: std::io::Error| {
        Failure::new("watchdog", error.kind()).with_class(ExitClass::ServiceRefused)
    };
    #[cfg(test)]
    if let Some(kind) = probes.refused_watchdog {
        return Err(refused(kind.into()));
    }
    watchdog.start().map_err(refused)
}

#[cfg(unix)]
fn refused_signals(error: std::io::Error) -> Failure {
    Failure::new("signals", error.kind()).with_class(ExitClass::ServiceRefused)
}

/// Say why the run failed, and return its class. The class is decided already, so a report that
/// cannot be written changes nothing.
fn report_failure(diagnostics: &mut Diagnostics, failure: Failure) -> ExitClass {
    let fields = format!(
        "event=failed exit={} detail={} {} health={}",
        failure.class.label(),
        failure.detail,
        failure.fields,
        diagnostics.health.unwrap_or("unknown"),
    );
    // Told before the line, which may block.
    diagnostics.watchdog.class(failure.class);
    let _ = if diagnostics.required.is_some() {
        diagnostics.required_line(&fields)
    } else {
        diagnostics.write(format_args!("{fields}"))
    };
    failure.class
}

/// Run `work` and contain a panic in it, returning where it happened and nothing else of it.
fn contained<T>(work: impl FnOnce() -> T) -> Result<T, Option<String>> {
    let _guard = ExecutionUnitPanicGuard::new();
    caught(work)
}

/// As [`contained`], but the panic hook reports the panic unless something inside `work` guards it.
fn caught<T>(work: impl FnOnce() -> T) -> Result<T, Option<String>> {
    // The hook leaves the location in a per-thread place. It is emptied on the way in and on the way
    // out, so that a panic that bypasses the hook is never given an earlier one's location.
    let _ = take_stashed_location();
    let result = catch_unwind(AssertUnwindSafe(work));
    let location = take_stashed_location();
    result.map_err(|payload| {
        // A payload may panic again when dropped; that second one is left where it is.
        if let Err(doomed) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
            std::mem::forget(doomed);
        }
        let _ = take_stashed_location();
        location
    })
}

/// A panic location fit to print: the file's own name and the line. The directories of the build
/// are left out, anything but letters, digits, `.`, `_` and `-` becomes `_`, and the name is cut at
/// 64 characters.
pub(crate) fn printable_location(location: &str) -> String {
    let Some((path, line)) = location.rsplit_once(':') else {
        return "unknown".to_owned();
    };
    let name: String = path
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or_default()
        .chars()
        .take(64)
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '_' | '-' => c,
            _ => '_',
        })
        .collect();
    let line: String = line.chars().filter(char::is_ascii_digit).take(10).collect();
    format!("{name}:{line}")
}

/// Why a line did not reach the stream.
enum WriteFault {
    Error(ErrorKind),
    Panic(Option<String>),
}

/// The most interruptions in a row, with nothing written between them, that one line rides out.
const MAX_INTERRUPTIONS: u32 = 16;

/// Write all of `rest` and flush. A short write is continued and an interrupted call is tried again,
/// a bounded number of times: `write_all` would repeat it for as long as the stream kept reporting
/// one. Any other error ends the line.
fn send(stream: &mut dyn Write, mut rest: &[u8]) -> Result<(), ErrorKind> {
    let mut interruptions = 0;
    while !rest.is_empty() {
        match stream.write(rest) {
            Ok(0) => return Err(ErrorKind::WriteZero),
            Ok(written) => {
                rest = rest.get(written..).ok_or(ErrorKind::InvalidData)?;
                interruptions = 0;
            }
            Err(error) => ride_out(error.kind(), &mut interruptions)?,
        }
    }
    loop {
        match stream.flush() {
            Ok(()) => return Ok(()),
            Err(error) => ride_out(error.kind(), &mut interruptions)?,
        }
    }
}

/// Count one failed call, and return its error unless it is an interruption within the bound.
fn ride_out(kind: ErrorKind, interruptions: &mut u32) -> Result<(), ErrorKind> {
    if kind != ErrorKind::Interrupted || *interruptions == MAX_INTERRUPTIONS {
        return Err(kind);
    }
    *interruptions += 1;
    Ok(())
}

/// The writer of the host's own lines, which go to the error stream whether or not there is a log.
struct Diagnostics {
    stream: logging::SharedStream,
    /// The log was given up inside a stream, which may be this one.
    abandoned: bool,
    /// While the log is open.
    required: Option<logging::RequiredLines>,
    engine: &'static str,
    /// The store's health as last observed, once the start has made its first check.
    health: Option<&'static str>,
    /// Told each failure, and when the run is allowed to end. It does nothing unless started.
    watchdog: watchdog::Watchdog,
}

impl Diagnostics {
    /// Write and flush one line to the error stream.
    fn write(&mut self, fields: fmt::Arguments<'_>) -> Result<(), WriteFault> {
        let text = format!("engine_identity={} {fields}\n", self.engine);
        write_line(&self.stream, self.abandoned, &text)
    }

    /// Take up what the service has observed since the first check. It reads what the service's
    /// polls have stored and calls no engine.
    fn observe_again(&mut self, service: &ExecutionService) {
        if self.health.is_some() {
            if let Some(found) = service.last_observed_health() {
                self.health = Some(crate::readiness::health_name(found));
            }
        }
    }

    /// A writer of notices on the error stream that waits for nothing, for use beside this one.
    fn beside(&self) -> Self {
        Diagnostics {
            stream: self.stream.clone(),
            abandoned: true,
            required: None,
            engine: self.engine,
            health: self.health,
            // A notice decides no class and arms nothing.
            watchdog: watchdog::Watchdog::default(),
        }
    }

    /// Write one required line to the log destination and, where that is another stream, to the
    /// error stream. Both are tried whatever the first does; a panic of either outranks an error.
    fn required_line(&mut self, fields: &str) -> Result<(), WriteFault> {
        let Some(required) = &self.required else {
            return self.write(format_args!("{fields}"));
        };
        let text = required.line(self.engine, fields);
        // The error stream first: a destination that does not return then hides nothing.
        let error = write_line(&self.stream, self.abandoned, &text);
        let first = required
            .destination
            .as_ref()
            .map_or(Ok(()), |stream| write_line(stream, false, &text));
        match (first, error) {
            (Err(panic @ WriteFault::Panic(_)), _) | (_, Err(panic @ WriteFault::Panic(_))) => {
                Err(panic)
            }
            (first, second) => first.and(second),
        }
    }

    fn startup_required_line(&mut self, fields: &str) -> Result<(), Failure> {
        self.required_line(fields).map_err(startup_fault)
    }

    /// A line the start depends on: if it cannot be written, the start fails.
    fn startup_line(&mut self, fields: fmt::Arguments<'_>) -> Result<(), Failure> {
        self.write(fields).map_err(startup_fault)
    }
}

/// One line to one stream, the errors and the panic of the caller's stream contained.
fn write_line(
    stream: &logging::SharedStream,
    abandoned: bool,
    text: &str,
) -> Result<(), WriteFault> {
    // The errors are the caller's values too, so they are dropped in here.
    contained(|| {
        let mut stream = if abandoned {
            // A line that would wait for the log's writer is dropped.
            let Some(stream) = stream.try_lock() else {
                return Ok(());
            };
            stream
        } else {
            stream.lock()
        };
        send(stream.as_mut(), text.as_bytes())
    })
    .map_err(WriteFault::Panic)?
    .map_err(WriteFault::Error)
}

/// What a line the start depends on, and could not be written, ends the start with.
fn startup_fault(fault: WriteFault) -> Failure {
    match fault {
        WriteFault::Error(kind) => {
            Failure::new("logging", kind).with_class(ExitClass::ServiceRefused)
        }
        WriteFault::Panic(location) => Failure::panicked(location),
    }
}

/// Why the run ends, in bounded names only: no value, path, payload or error text.
struct Failure {
    class: ExitClass,
    detail: &'static str,
    fields: String,
}

impl Failure {
    /// A refused configuration, unless the class is changed.
    fn new(detail: &'static str, variant: impl fmt::Debug) -> Self {
        Self {
            class: ExitClass::ConfigurationInvalid,
            detail,
            fields: format!("error={variant:?}"),
        }
    }

    fn panicked(location: Option<String>) -> Self {
        Self {
            class: ExitClass::TaskPanicked,
            detail: "startup",
            fields: format!(
                "location={}",
                printable_location(location.as_deref().unwrap_or_default())
            ),
        }
    }

    fn with_class(mut self, class: ExitClass) -> Self {
        self.class = class;
        self
    }

    fn with_key(self, key: Option<&'static str>) -> Self {
        self.with_field("key", key)
    }

    fn with_field(mut self, name: &str, value: Option<&str>) -> Self {
        if let Some(value) = value {
            self.fields = format!("{} {name}={value}", self.fields);
        }
        self
    }
}

fn configure(
    arguments: Vec<OsString>,
    environment: Vec<(OsString, OsString)>,
    invocation_directory: Option<&Path>,
) -> Result<ValidatedBootstrapPlan, Failure> {
    let invocation =
        args::parse_arguments(arguments).map_err(|error| Failure::new("arguments", error))?;
    let environment = args::read_environment(environment)
        .map_err(|error| Failure::new("environment", error.kind).with_key(error.key))?;

    let selected = match invocation.config {
        Some(path) => {
            let path = invocation_directory.map_or_else(|| path.clone(), |base| base.join(&path));
            if !path.is_absolute() {
                return Err(Failure::new(
                    "invocation_directory",
                    std::io::ErrorKind::NotFound,
                ));
            }
            let contents = fs::read_to_string(&path)
                .map_err(|error| Failure::new("configuration_file", error.kind()))?;
            Some((path, contents))
        }
        None => None,
    };
    let context = match &selected {
        Some((path, contents)) => BootstrapResolutionContext::SelectedFile { contents, path },
        // Without a captured directory an absolute database path still works; a relative one is
        // refused by the path validator.
        None => BootstrapResolutionContext::InvocationDirectory(
            invocation_directory.unwrap_or_else(|| Path::new("")),
        ),
    };

    let environment: Vec<_> = environment
        .iter()
        .map(|(key, value)| BootstrapOverride::new(key, value))
        .collect();
    let command_line: Vec<_> = invocation
        .overrides
        .iter()
        .map(|(key, value)| BootstrapOverride::new(key, value))
        .collect();
    let mut plan =
        classify_bootstrap(context, &environment, &command_line).map_err(refused_bootstrap)?;
    let selected_folder = selected.and_then(|(path, _)| path.parent().map(Path::to_path_buf));
    plan.resolve_log_file(selected_folder.as_deref(), invocation_directory);
    Ok(plan)
}

fn refused_bootstrap(refusal: BootstrapRefusal) -> Failure {
    match refusal.database_target {
        Some(target) => refused_target(refusal.error, &target),
        None => refused(refusal.error),
    }
}

/// What to do about a database this build cannot read.
const REBUILD: &str = "\"rebuild from source data; there is no migration tool\"";

fn target_kind_name(kind: DatabaseTargetKind) -> &'static str {
    match kind {
        DatabaseTargetKind::File => "file",
        DatabaseTargetKind::Directory => "directory",
        DatabaseTargetKind::Other => "other",
    }
}

/// Name what a refused existing target is, from its shape alone. A database of an engine this build
/// cannot open is refused by storage's class, as opening it would be.
fn refused_target(error: BootstrapValidationError, target: &Path) -> Failure {
    let failure = refused(error);
    // A probe that fails adds nothing, and its error text is not shown.
    let Ok(detected) = EngineIdentity::probe_target(target) else {
        return failure;
    };
    let kind = detected.target_kind.map(target_kind_name);
    let engine = match detected.engine {
        RecordedEngine::FromShape(engine) => Some(engine),
        _ => None,
    };
    let mut failure = failure.with_field("detected_kind", kind).with_field(
        "detected_engine",
        engine.map(EngineIdentity::persisted_name),
    );
    if engine == Some(EngineIdentity::Redb) {
        failure.class = ExitClass::StorageRefused;
        failure.detail = "migration_required_rebuild";
        failure = failure
            .with_field("detected_schema", Some("unobserved"))
            .with_field("guidance", Some(REBUILD));
    }
    failure
}

fn refused(error: BootstrapValidationError) -> Failure {
    match error {
        BootstrapValidationError::SelectedFile(error) => {
            let key = error
                .extended_key()
                .map_or(error.key().label(), |key| key.label());
            Failure::new("configuration_file", error.kind()).with_key(Some(key))
        }
        BootstrapValidationError::Override(error) => {
            let key = error
                .extended_key()
                .map(|key| key.label())
                .or_else(|| error.key().map(|key| key.label()));
            let mut failure = Failure::new("override", error.kind()).with_key(key);
            failure.fields = format!("{} source={:?}", failure.fields, error.source_class());
            failure
        }
        BootstrapValidationError::DatabasePath(error) => Failure::new("database_path", error),
        BootstrapValidationError::Memory {
            key,
            value_mib,
            bound_mib,
            at_least,
        } => {
            let bound = if at_least { "least" } else { "most" };
            Failure {
                class: ExitClass::ConfigurationInvalid,
                detail: "memory",
                fields: format!(
                    "error=NotWorkable key={} value_mib={value_mib} {bound}_mib={bound_mib}",
                    key.label()
                ),
            }
        }
        BootstrapValidationError::MemoryBoth {
            limit_mib,
            cache_mib,
            works_limit_mib,
            works_cache_mib,
        } => Failure {
            class: ExitClass::ConfigurationInvalid,
            detail: "memory",
            fields: format!(
                "error=BothMustChange keys={},{} limit_mib={limit_mib} cache_mib={cache_mib} \
                 works_limit_mib={works_limit_mib} works_cache_mib={works_cache_mib}",
                crate::bootstrap::BootstrapExtendedKey::StorageMemoryLimitMib.label(),
                crate::bootstrap::BootstrapExtendedKey::StorageCacheMib.label()
            ),
        },
        BootstrapValidationError::Listener(error) => Failure::new("listener", error),
        BootstrapValidationError::Logging(error) => Failure::new("logging", error),
        error @ BootstrapValidationError::DeadlinePolicy => Failure::new("deadline_policy", error),
        error @ BootstrapValidationError::DefaultDeadlineAboveMaximum => {
            Failure::new("deadline_policy", error)
                .with_key(Some(BootstrapConfigKey::QueryDefaultDeadlineMs.label()))
                .with_field(
                    "maximum_key",
                    Some(BootstrapConfigKey::QueryMaxDeadlineMs.label()),
                )
        }
    }
}

/// One line per effective key with the layer that won, then the digest.
fn report(diagnostics: &mut Diagnostics, plan: &ValidatedBootstrapPlan) -> Result<(), Failure> {
    let effective = plan.effective_config();
    for entry in effective.entries() {
        setting(diagnostics, entry.key().label(), entry.source())?;
    }
    for entry in effective.extended_entries() {
        setting(diagnostics, entry.key().label(), entry.source())?;
    }
    memory(diagnostics, &plan.memory_config())?;
    // Read and checked, then left: the log goes to a stream.
    if !plan.logs_to_file() {
        let settings = plan.log_file();
        for (name, set) in [
            ("logging.file", settings.file.is_some()),
            ("logging.file_max_mib", settings.max_mib.is_some()),
            ("logging.files", settings.files.is_some()),
        ] {
            if set {
                diagnostics.startup_line(format_args!("event=setting_unused key={name}"))?;
            }
        }
    }
    query_threads(
        diagnostics,
        plan.query_threads(),
        plan.query_extra_threads(),
        plan.query_threads_defaulted(),
    )?;
    diagnostics.startup_line(format_args!(
        "event=configuration schema=1 digest={}",
        effective.digest()
    ))
}

/// The memory limit and the store cache in force, and a warning where the limit is above what
/// there is.
fn memory(diagnostics: &mut Diagnostics, memory: &MemoryConfig) -> Result<(), Failure> {
    let limit = memory.total_ceiling >> 20;
    diagnostics.startup_line(format_args!(
        "event=memory limit_mib={limit} cache_mib={}",
        memory.store_cache >> 20
    ))?;
    let there = grax_storage::machine_memory().map(|bytes| bytes >> 20);
    let Some(there) = there.filter(|&there| (there as u128) < limit as u128) else {
        return Ok(());
    };
    diagnostics.startup_line(format_args!(
        "event=memory_warning limit_mib={limit} machine_mib={there} \
         reason=\"the limit is above the memory of this machine or its control group\""
    ))
}

/// What statements may use, if more than one thread, and when none of them will be split.
fn query_threads(
    diagnostics: &mut Diagnostics,
    each: usize,
    extra: usize,
    defaulted: bool,
) -> Result<(), Failure> {
    if each == 1 {
        return Ok(());
    }
    let least = grax_query::LEAST_SPLIT_THREADS;
    let off = if each < least {
        format!(" split=off reason=\"nothing is split below {least} threads\"")
    } else if extra < least - 1 {
        let needed = least - 1;
        format!(" split=off reason=\"a split needs {needed} extra threads or more\"")
    } else {
        String::new()
    };
    let source = if defaulted { " source=default" } else { "" };
    diagnostics.startup_line(format_args!(
        "event=query_threads threads={each} extra={extra}{source}{off}"
    ))
}

fn setting(
    diagnostics: &mut Diagnostics,
    key: &str,
    source: BootstrapValueSource,
) -> Result<(), Failure> {
    let source = match source {
        BootstrapValueSource::CompiledDefault => "default",
        BootstrapValueSource::SelectedFile => "file",
        BootstrapValueSource::Environment => "environment",
        BootstrapValueSource::Cli => "command_line",
    };
    diagnostics.startup_line(format_args!("event=setting key={key} source={source}"))
}
