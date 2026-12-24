//! Start the service over the database, serve it until a stop is asked for, shut it down, and never
//! leave it before its report.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use super::{
    logging, open, report_failure, serve, Diagnostics, ExitClass, Failure, HostRun, HostStop,
    KeptService, Probes, StoppedService,
};
use crate::bootstrap::ValidatedBootstrapPlan;
use crate::host_log::LogOutcome;
use crate::hosted::{CloseDetail, LateClose, LateCloseStatus, ReleaseStatus};
use crate::{
    shutdown_hosted, ExecutionService, FailureCause, HostedOptions, Listener, ListenerError,
    ListenerOutcome, LogOutcomes, ShutdownReport, ShutdownStatus, ShutdownStep, StepOutcome,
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

/// A service that has been shut down.
pub(super) struct Stopped {
    service: Arc<ExecutionService>,
    /// The class of a failure that came before the report was read; it has been said.
    failed: Option<ExitClass>,
    report: ShutdownReport,
    late: Option<LateClose>,
    http: Http,
}

/// The HTTP listener of a run, kept outside the runtime.
#[derive(Default)]
struct Http {
    /// Held until a shutdown takes it.
    listener: Option<Listener>,
    bound: bool,
    ended: Option<ListenerOutcome>,
}

/// Start the service on the host's runtime, serve it until `stop` is raised and shut it down there.
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
pub(super) fn serve(
    plan: &ValidatedBootstrapPlan,
    stop_request: &HostStop,
    holder: &mut open::Holder,
    log: &mut Option<logging::Logging>,
    diagnostics: &mut Diagnostics,
    probes: &mut Probes,
) -> Served {
    let slots = plan.server_config().max_read_concurrency;
    let teardown = plan.shutdown_limits().runtime_teardown();
    // Outside every unwind boundary: a service that was started is shut down whatever happens.
    let mut service = None;
    let mut http = Http::default();
    let mut failed = None;
    let first = serve::run(slots, teardown, async {
        #[cfg(test)]
        if probes.no_service {
            return Ok(None);
        }
        let started = start(plan, holder)?;
        let started = service.insert(started);
        holder.let_go();
        #[cfg(test)]
        if let Some(probe) = probes.before_handover.take() {
            probe();
        }
        hand_over(started, log);
        let listening = listen(plan, started, &mut http, diagnostics).await;
        #[cfg(test)]
        if let Some(work) = probes.serving.take() {
            work(Arc::clone(started)).await;
        }
        match listening {
            Ok(()) => stop_request.requested().await,
            // The cause is said first: the shutdown may have to wait.
            Err(failure) => failed = Some(report_failure(diagnostics, failure)),
        }
        let notice = diagnostics.beside();
        let stopping = stop_until_reported(started, log, &mut http, diagnostics);
        Ok(Some(noting_repeats(stop_request, notice, stopping).await))
    })
    .and_then(|served| served);

    let Some(service) = service else {
        return Served::NoService(first.map(|_| ()));
    };
    let mut stopped = match first {
        Ok(stopped) => stopped,
        Err(mut failure) => {
            failure.detail = "serving";
            failed = Some(report_failure(diagnostics, failure));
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
        let again = stop_until_reported(&service, log, &mut http, diagnostics);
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
        report,
        late,
        http,
    }))
}

/// Bind the HTTP listener and say where it listens. It is served whenever the host waits.
async fn listen(
    plan: &ValidatedBootstrapPlan,
    service: &Arc<ExecutionService>,
    http: &mut Http,
    diagnostics: &mut Diagnostics,
) -> Result<(), Failure> {
    let bound = Listener::bind_http(Arc::clone(service), plan.http_config()).await;
    let listener = bound.map_err(|error| Failure {
        class: ExitClass::ListenerBindFailure,
        detail: "listener",
        fields: match error {
            ListenerError::Io(error) => format!("protocol=http error={:?}", error.kind()),
            ListenerError::InvalidConfiguration => {
                "protocol=http error=InvalidConfiguration".to_owned()
            }
        },
    })?;
    http.bound = true;
    let address = http.listener.insert(listener).bound_addr();
    diagnostics.startup_required_line(&format!("event=listening protocol=http address={address}"))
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

/// [`stop`], again on this runtime until it gives a report: the listener's task lives on it.
async fn stop_until_reported(
    service: &Arc<ExecutionService>,
    log: &mut Option<logging::Logging>,
    http: &mut Http,
    diagnostics: &mut Diagnostics,
) -> (ShutdownReport, Option<LateClose>) {
    let mut tries = 0;
    loop {
        if let Some(stopped) = stop(service, log, http, diagnostics).await {
            return stopped;
        }
        say_waiting(&mut tries, diagnostics);
        tokio::time::sleep(RETRY_PAUSE).await;
    }
}

/// A hosted service over a share of the facade, with the plan's limits.
fn start(
    plan: &ValidatedBootstrapPlan,
    holder: &open::Holder,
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
    ExecutionService::start_hosted(database, plan.server_config(), options).map_err(|error| {
        Failure {
            class: ExitClass::ServiceRefused,
            detail: "service",
            fields: format!("error={}", open::variant(&error)),
        }
    })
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
    http: &mut Http,
    diagnostics: &mut Diagnostics,
) -> Option<(ShutdownReport, Option<LateClose>)> {
    hand_over(service, log);
    // The log is about to close: what is said from here on goes to the error stream alone.
    diagnostics.required = None;
    // The failure of the shutdown's task carries a panic's message, so it is not read.
    // It takes the listener by value, so it is awaited to its end and never raced.
    let report = match shutdown_hosted(service, http.listener.take(), None).await {
        Ok(done) => {
            http.ended = done.http.or(http.ended);
            done.report
        }
        Err(error) => {
            http.listener = error.http;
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
    Some((report, late))
}

/// Whether the log may still be inside its stream: it timed out, or nothing says that it closed.
fn log_unfinished(logs: Option<LogOutcomes>) -> bool {
    logs.is_none_or(|logs| logs.host == LogOutcome::TimedOut)
}

impl Stopped {
    /// Say what became of the database, decide the class and leave in `run` what is still held.
    pub(super) fn conclude(self, diagnostics: &mut Diagnostics, run: &mut HostRun) {
        let Self {
            service,
            failed,
            report,
            late,
            http,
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
        let logs = late
            .as_ref()
            .and_then(LateClose::log_outcomes)
            .or_else(|| report.log_outcomes());
        diagnostics.abandoned = log_unfinished(logs);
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
        for &(step, outcome) in report.step_outcomes() {
            let outcome = open::variant(&outcome);
            let _ = diagnostics.write(format_args!(
                "event=shutdown_step step={step:?} outcome={outcome}"
            ));
        }
        let ended = http
            .ended
            .map_or_else(|| "unknown".to_owned(), |ended| format!("{ended:?}"));
        if http.bound {
            let _ = diagnostics.write(format_args!("event=listener protocol=http outcome={ended}"));
        }
        let _ = diagnostics.write(format_args!("{line}"));

        let released = matches!(status, ReleaseStatus::Released { .. });
        let log = logs.and_then(|logs| {
            [logs.host, logs.service]
                .into_iter()
                .find_map(super::log_failure)
        });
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
        } else if http.bound && http.ended != Some(ListenerOutcome::Stopped) {
            Some(("listener", format!("protocol=http outcome={ended}")))
        } else if report.status() != ShutdownStatus::Stopped {
            let step = report
                .failed_step()
                .map_or_else(|| "unknown".to_owned(), |step| format!("{step:?}"));
            Some(("shutdown", format!("step={step}")))
        } else {
            None
        };
        run.exit_class = match (failed, failure) {
            (Some(class), _) => class,
            (None, Some((detail, fields))) => report_failure(
                diagnostics,
                Failure {
                    class: ExitClass::ShutdownStepFailed,
                    detail,
                    fields,
                },
            ),
            (None, None) => ExitClass::Clean,
        };
        run.close_status = Some(status);
        run.close_detail = detail;
        run.retained = service.take_retained_database();
        // The last share of a released database goes here, outside the runtime: that can block.
        let kept = (run.retained.is_none() && !released).then(|| KeptService(service));
        run.stopped = Some(Box::new(StoppedService {
            report,
            late,
            http: http.ended,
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
