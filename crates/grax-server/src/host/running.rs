//! Start the service over the database, serve it until a stop is asked for, shut it down, and never
//! leave it before its report.

use grax_query::QueryThreads;
use std::fmt;
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use super::{
    after_panics, logging, open, report, report_failure, reported_panics, serve, startup_readiness,
    startup_report, stopped_in_start, supervision, Diagnostics, ExitClass, Failure, HostRun,
    HostStop, KeptService, Panics, Probes, StoppedService,
};
use crate::bootstrap::ValidatedBootstrapPlan;
use crate::host_log::LogOutcome;
use crate::hosted::{CloseDetail, LateClose, LateCloseStatus, ReleaseStatus};
use crate::{
    shutdown_hosted, ExecutionService, FailureCause, GrpcListenerError, HostedOptions, Listener,
    ListenerError, ListenerOutcome, LogOutcomes, ShutdownReport, ShutdownStatus, ShutdownStep,
    StepOutcome,
};

/// The pause before a shutdown that gave no report is tried again.
const RETRY_PAUSE: Duration = Duration::from_secs(1);

/// How many such tries pass between two lines that say so.
const TRIES_A_NOTICE: u32 = 30;

/// How far a run got with a service.
pub(super) enum Served {
    /// None was started, so what was acquired is still the host's to release.
    NoService(Result<(), Failure>),
    Stopped(Box<Stopped>),
}

/// What the start of a run hands to its service.
pub(super) struct Begun<'a> {
    pub(super) plan: &'a ValidatedBootstrapPlan,
    pub(super) state: &'static str,
    /// The panics reported when the run began.
    pub(super) panics_before: usize,
}

/// A service that has been shut down.
pub(super) struct Stopped {
    service: Arc<ExecutionService>,
    /// The class of a failure that came before the report was read; it has been said.
    failed: Option<ExitClass>,
    /// A thread of Grax's own panicked between the run's start and the stop being decided.
    panicked: bool,
    report: ShutdownReport,
    late: Option<LateClose>,
    listeners: Listeners,
}

/// A listener of a run, kept outside the runtime.
#[derive(Default)]
struct Listening {
    /// Held until a shutdown takes it.
    listener: Option<Listener>,
    bound: bool,
    ended: Option<ListenerOutcome>,
}

#[derive(Default)]
struct Listeners {
    http: Listening,
    grpc: Listening,
}

impl Listeners {
    /// Those that were bound, by protocol, with how they ended.
    fn bound(&self) -> impl Iterator<Item = (&'static str, Option<ListenerOutcome>)> + use<'_> {
        [("http", &self.http), ("grpc", &self.grpc)]
            .into_iter()
            .filter(|(_, served)| served.bound)
            .map(|(protocol, served)| (protocol, served.ended))
    }
}

/// Start the service on the host's runtime, serve it until `stop` is raised and shut it down there.
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
pub(super) fn serve(
    begun: Begun<'_>,
    stop_request: &HostStop,
    holder: &mut open::Holder,
    log: &mut Option<logging::Logging>,
    diagnostics: &mut Diagnostics,
    probes: &mut Probes,
) -> Served {
    let Begun {
        plan,
        state,
        panics_before,
    } = begun;
    let slots = plan.server_config().max_read_concurrency;
    let teardown = plan.shutdown_limits().runtime_teardown();
    // Outside every unwind boundary: a service that was started is shut down whatever happens.
    let mut service = None;
    let mut listeners = Listeners::default();
    let mut failed = None;
    let mut panicked = false;
    let first = serve::run(slots, teardown, async {
        #[cfg(test)]
        if probes.no_service {
            return Ok(None);
        }
        let started = start(plan, holder, probes)?;
        let started = service.insert(started);
        let open = holder.open_report.take();
        if let Some(open) = &open {
            started.record_recovery(open.elapsed, open.log_bytes_before_open);
        }
        holder.let_go();
        #[cfg(any(test, feature = "host-selectors"))]
        if let Some(probe) = probes.before_handover.take() {
            probe();
        }
        hand_over(started, log);
        // The store is looked at before anything is bound.
        let consulted = startup_readiness::consult(started, stop_request, diagnostics).await;
        let listening = match consulted {
            Err(refusal) => Err(refusal),
            Ok(_) if stopped_in_start(stop_request, diagnostics) => Ok(()),
            Ok(health) => {
                let database = startup_report::Database {
                    state,
                    health,
                    open,
                };
                let listeners = &mut listeners;
                listen(
                    plan,
                    &database,
                    started,
                    stop_request,
                    listeners,
                    diagnostics,
                )
                .await
            }
        };
        #[cfg(test)]
        if probes.stop_when_served && listening.is_ok() {
            stop_request.request();
        }
        #[cfg(any(test, feature = "host-selectors"))]
        if let Some(work) = probes.serving.take() {
            work(Arc::clone(started)).await;
        }
        match listening {
            Ok(()) => {
                let (http, grpc) = (&mut listeners.http.listener, &mut listeners.grpc.listener);
                let ended =
                    supervision::stop_or_listener_end(stop_request, http.as_mut(), grpc.as_mut());
                if let Some(failure) = ended.await {
                    diagnostics.observe_again(started);
                    failed = Some(report_failure(diagnostics, failure));
                }
            }
            // The cause is said first: the shutdown may have to wait.
            Err(failure) => {
                diagnostics.observe_again(started);
                failed = Some(report_failure(diagnostics, failure));
            }
        }
        // The stop is decided. What panics from here on is the shutdown's own.
        panicked = reported_panics() != panics_before;
        // Told now: the watchdog can start its limit before the run has its class.
        if panicked && matches!(failed, None | Some(ExitClass::ShutdownStepFailed)) {
            diagnostics.watchdog.class(ExitClass::TaskPanicked);
        }
        #[cfg(test)]
        if let Some(probe) = probes.stopping.take() {
            probe();
        }
        // Once a shutdown has begun the polls end, so this is what its failures are said with.
        diagnostics.observe_again(started);
        let notice = diagnostics.beside();
        let stopping = stop_until_reported(started, log, &mut listeners, diagnostics);
        Ok(Some(noting_repeats(stop_request, notice, stopping).await))
    })
    .and_then(|served| served);

    let Some(service) = service else {
        return Served::NoService(first.map(|_| ()));
    };
    let mut stopped = match first {
        Ok(stopped) => stopped,
        Err(mut failure) => {
            // An earlier failure is the run's cause, and is already said.
            if failed.is_none() {
                diagnostics.observe_again(&service);
                failure.detail = "serving";
                failed = Some(report_failure(diagnostics, failure));
            }
            None
        }
    };
    let mut tries = 0;
    let (report, late) = loop {
        if let Some(stopped) = stopped {
            break stopped;
        }
        say_waiting(&mut tries, diagnostics);
        thread::sleep(RETRY_PAUSE);
        let notice = diagnostics.beside();
        let again = stop_until_reported(&service, log, &mut listeners, diagnostics);
        let again = noting_repeats(stop_request, notice, again);
        match serve::run(slots, teardown, again) {
            Ok(next) => stopped = Some(next),
            Err(mut failure) => {
                // A runtime that cannot be built now is a shutdown that failed.
                if failure.class != ExitClass::TaskPanicked {
                    failure.class = ExitClass::ShutdownStepFailed;
                }
                if failed.is_none() {
                    failure.detail = "serving";
                    failed = Some(report_failure(diagnostics, failure));
                }
                stopped = None;
            }
        }
    };
    Served::Stopped(Box::new(Stopped {
        service,
        failed,
        panicked,
        report,
        late,
        listeners,
    }))
}

/// Bind the listeners, HTTP first, say where each listens and then write the startup report. Each
/// is served whenever the host waits. One that was bound before a failure or a stop is stopped by
/// the shutdown.
async fn listen(
    plan: &ValidatedBootstrapPlan,
    database: &startup_report::Database,
    service: &Arc<ExecutionService>,
    stop: &HostStop,
    listeners: &mut Listeners,
    diagnostics: &mut Diagnostics,
) -> Result<(), Failure> {
    let bound = Listener::bind_http(Arc::clone(service), plan.http_config()).await;
    let listener = bound.map_err(|error| match error {
        ListenerError::Io(error) => refused("http", format_args!("{:?}", error.kind())),
        ListenerError::InvalidConfiguration => refused("http", "InvalidConfiguration"),
    })?;
    let http = listener.bound_addr();
    say_listening("http", &mut listeners.http, listener, diagnostics)?;
    if stopped_in_start(stop, diagnostics) {
        return Ok(());
    }
    let bound = Listener::bind_grpc(Arc::clone(service), plan.grpc_config()).await;
    let listener = bound.map_err(|error| match error {
        GrpcListenerError::Io(error) => refused("grpc", format_args!("{:?}", error.kind())),
        GrpcListenerError::InvalidConfiguration => refused("grpc", "InvalidConfiguration"),
        GrpcListenerError::Transport(_) => refused("grpc", "Transport"),
    })?;
    let grpc = listener.bound_addr();
    say_listening("grpc", &mut listeners.grpc, listener, diagnostics)?;
    diagnostics.startup_required_line(&startup_report::line(database, plan, http, grpc))
}

fn refused(protocol: &str, error: impl fmt::Display) -> Failure {
    Failure {
        class: ExitClass::ListenerBindFailure,
        detail: "listener",
        fields: format!("protocol={protocol} error={error}"),
    }
}

fn say_listening(
    protocol: &str,
    served: &mut Listening,
    listener: Listener,
    diagnostics: &mut Diagnostics,
) -> Result<(), Failure> {
    served.bound = true;
    let address = served.listener.insert(listener).bound_addr();
    diagnostics.startup_required_line(&format!(
        "event=listening protocol={protocol} address={address}"
    ))
}

/// Run `work` to its end and say, once in a run, that a second request to stop changes nothing. The
/// work is only ever borrowed by the wait for that request.
async fn noting_repeats<T>(
    stop: &HostStop,
    mut notice: Diagnostics,
    work: impl Future<Output = T>,
) -> T {
    let mut work = pin!(work);
    let mut repeated = pin!(stop.repeated());
    let mut heard = false;
    poll_fn(|context| {
        if !heard && repeated.as_mut().poll(context).is_ready() {
            heard = true;
            if stop.claim_repeat_notice() {
                let _ = notice.write(format_args!("event=waiting detail=still_stopping"));
            }
        }
        work.as_mut().poll(context)
    })
    .await
}

/// Say, at intervals, that the shutdown is being tried again.
fn say_waiting(tries: &mut u32, diagnostics: &mut Diagnostics) {
    if tries.is_multiple_of(TRIES_A_NOTICE) {
        // The log may be inside the stream, so this does not wait for it.
        diagnostics.abandoned = true;
        // A line that cannot be written changes nothing.
        let _ = diagnostics.write(format_args!("event=waiting detail=shutdown"));
    }
    *tries += 1;
}

/// [`stop`], again on this runtime until it gives a report: the listeners' tasks live on it.
async fn stop_until_reported(
    service: &Arc<ExecutionService>,
    log: &mut Option<logging::Logging>,
    listeners: &mut Listeners,
    diagnostics: &mut Diagnostics,
) -> (ShutdownReport, Option<LateClose>) {
    let mut tries = 0;
    loop {
        if let Some(stopped) = stop(service, log, listeners, diagnostics).await {
            return stopped;
        }
        say_waiting(&mut tries, diagnostics);
        tokio::time::sleep(RETRY_PAUSE).await;
    }
}

/// A hosted service over a share of the facade, with the plan's limits.
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
fn start(
    plan: &ValidatedBootstrapPlan,
    holder: &open::Holder,
    probes: &mut Probes,
) -> Result<Arc<ExecutionService>, Failure> {
    let database = holder
        .facade()
        .expect("an acquired database has its facade");
    let limits = plan.shutdown_limits();
    let mut options = HostedOptions::default();
    options.deadlines.reader_drain = limits.reader_drain();
    options.deadlines.transport_join = limits.transport_join();
    options.deadlines.log_join = limits.log_join();
    options.close_limits.time_limit = plan.close_time_limit();
    #[cfg(test)]
    let started = match probes.hooks.take() {
        Some((read, write)) => ExecutionService::start_hooked(
            database,
            plan.server_config(),
            read,
            write,
            crate::lifecycle::Lifecycle::new(),
            Some(options),
        ),
        None => ExecutionService::start_hosted(database, plan.server_config(), options),
    };
    #[cfg(not(test))]
    let started = ExecutionService::start_hosted(database, plan.server_config(), options);
    let service = started.map_err(|error| Failure {
        class: ExitClass::ServiceRefused,
        detail: "service",
        fields: format!("error={}", open::variant(&error)),
    })?;
    if let Some(root) = plan.backup_root() {
        // A service just started hosted, with no root yet, takes it.
        let _ = service.adopt_backup_root(root.to_path_buf());
    }
    if plan.query_threads() > 1 {
        let threads = QueryThreads::new(plan.query_threads(), plan.query_extra_threads());
        // As the root: a service just started has none yet.
        let _ = service.adopt_query_threads(Arc::new(threads));
    }
    Ok(service)
}

/// Give the service the log, unless it has it already.
fn hand_over(service: &ExecutionService, log: &mut Option<logging::Logging>) {
    if let Some(held) = log.take() {
        *log = held.hand_over(service);
    }
}

/// Shut the service down and, if that left work unfinished, wait for it and close. `None` if the
/// shutdown gave no report this time.
async fn stop(
    service: &Arc<ExecutionService>,
    log: &mut Option<logging::Logging>,
    listeners: &mut Listeners,
    diagnostics: &mut Diagnostics,
) -> Option<(ShutdownReport, Option<LateClose>)> {
    hand_over(service, log);
    // The log is about to close: what is said from here on goes to the error stream alone.
    diagnostics.required = None;
    // The failure of the shutdown's task carries a panic's message, so it is not read.
    // It takes the listeners by value, so it is awaited to its end and never raced.
    let (http, grpc) = (&mut listeners.http, &mut listeners.grpc);
    let report = match shutdown_hosted(service, http.listener.take(), grpc.listener.take()).await {
        Ok(done) => {
            http.ended = done.http.or(http.ended);
            grpc.ended = done.grpc.or(grpc.ended);
            done.report
        }
        Err(error) => {
            (http.listener, grpc.listener) = (error.http, error.grpc);
            return None;
        }
    };
    diagnostics.abandoned = log_unfinished(report.log_outcomes());
    let late = if report.durable_work_settled() == Some(false) {
        match serve::wait_for_late_close(service, diagnostics).await {
            LateCloseStatus::Ran(late) => Some(late),
            LateCloseStatus::NotDue | LateCloseStatus::Unsettled => return None,
        }
    } else {
        None
    };
    // The close has returned or will not run, and no durable work or late close is left.
    diagnostics.watchdog.arm();
    Some((report, late))
}

/// Whether the log may still be inside its stream: it timed out, or nothing says that it closed.
fn log_unfinished(logs: Option<LogOutcomes>) -> bool {
    logs.is_none_or(|logs| logs.host == LogOutcome::TimedOut)
}

impl Stopped {
    /// Say what became of the database, decide the class and leave in `run` what is still held.
    pub(super) fn conclude(
        self,
        signals_panicked: bool,
        diagnostics: &mut Diagnostics,
        run: &mut HostRun,
    ) {
        let Self {
            service,
            failed,
            panicked,
            report,
            late,
            listeners,
        } = self;
        let status = late
            .as_ref()
            .map(LateClose::release_status)
            .or_else(|| report.release_status())
            .unwrap_or(ReleaseStatus::NotCompleted);
        let detail = match &late {
            Some(late) => late.close_detail(),
            None => close_detail(&report),
        };
        let logs = report::log_outcomes(&report, late.as_ref());
        diagnostics.abandoned = log_unfinished(logs);
        let panics = Panics {
            signals: signals_panicked,
            log: logs.is_some_and(|logs| logs.host == LogOutcome::Panicked),
            threads: panicked,
        };
        // Told before the shutdown's lines, which may block.
        if panics.replaces(failed.unwrap_or(ExitClass::Clean)) {
            diagnostics.watchdog.class(ExitClass::TaskPanicked);
        }
        // The shutdown stopped before the step that closes the database.
        let not_run = late.is_none()
            && report
                .step_outcomes()
                .contains(&(ShutdownStep::ReleaseBackend, StepOutcome::NotRun));
        let mut line = open::close_line(status, detail);
        if not_run {
            line.push_str(" close=not_run");
        }
        // Notices: the class is decided by what happened, not by whether it can be said.
        let bound: Vec<_> = listeners.bound().collect();
        for said in report::lines(&report, late.as_ref(), &bound) {
            let _ = diagnostics.write(format_args!("{said}"));
        }
        let _ = diagnostics.write(format_args!("{line}"));

        let released = matches!(status, ReleaseStatus::Released { .. });
        let log = logs.and_then(|logs| super::log_failure(logs.host));
        let unstopped = listeners
            .bound()
            .find(|&(_, ended)| ended != Some(ListenerOutcome::Stopped));
        let failure = if !released {
            let unsaid = if not_run { "not_run" } else { "unknown" };
            let fields = detail.map_or_else(
                || format!("close={unsaid}"),
                |detail| format!("close={}", open::variant(&detail)),
            );
            Some(("database_close", fields))
        } else if let Some(log) = log {
            Some((log.detail, log.fields))
        } else if late.is_some() {
            Some(("unfinished_work", "late_close=ran".to_owned()))
        } else if let Some((protocol, ended)) = unstopped {
            let ended = report::outcome_name(ended);
            let fields = format!("protocol={protocol} outcome={ended}");
            Some(("listener", fields))
        } else if report.status() != ShutdownStatus::Stopped {
            let step = report
                .failed_step()
                .map_or_else(|| "unknown".to_owned(), |step| format!("{step:?}"));
            Some(("shutdown", format!("step={step}")))
        } else {
            None
        };
        let mut raised = false;
        run.exit_class = match (failed, failure) {
            (Some(class), _) => class,
            (None, Some((detail, fields))) => {
                raised = panics.replaces(ExitClass::ShutdownStepFailed);
                let failure = Failure {
                    class: ExitClass::ShutdownStepFailed,
                    detail,
                    fields,
                };
                report_failure(diagnostics, panics.raise(failure))
            }
            (None, None) => ExitClass::Clean,
        };
        run.exit_class = after_panics(run.exit_class, raised, panics, diagnostics);
        let result = report::result(&report, late.as_ref(), &bound);
        let exit = report::exit_line(run.exit_class, result, status);
        let _ = diagnostics.write(format_args!("{exit}"));
        run.close_status = Some(status);
        run.close_detail = detail;
        run.retained = service.take_retained_database();
        // The last share of a released database goes here, outside the runtime: that can block.
        let kept = (run.retained.is_none() && !released).then(|| KeptService(service));
        run.stopped = Some(Box::new(StoppedService {
            report,
            late,
            http: listeners.http.ended,
            grpc: listeners.grpc.ended,
            kept,
        }));
    }
}

/// Why the release step left the database open, if it said.
fn close_detail(report: &ShutdownReport) -> Option<CloseDetail> {
    report
        .step_outcomes()
        .iter()
        .find_map(|&(step, outcome)| match (step, outcome) {
            (ShutdownStep::ReleaseBackend, StepOutcome::Failed(FailureCause::Close(detail))) => {
                Some(detail)
            }
            _ => None,
        })
}
