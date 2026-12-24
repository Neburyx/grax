//! Start the service over the database, shut it down, and never leave it before its report.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use super::{
    logging, open, report_failure, serve, Diagnostics, ExitClass, Failure, HostRun, KeptService,
    Probes, StoppedService,
};
use crate::bootstrap::ValidatedBootstrapPlan;
use crate::host_log::LogOutcome;
use crate::hosted::{CloseDetail, LateClose, LateCloseStatus, ReleaseStatus};
use crate::{
    shutdown_hosted, ExecutionService, FailureCause, HostedOptions, LogOutcomes, ShutdownReport,
    ShutdownStatus, ShutdownStep, StepOutcome,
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
}

/// Start the service on the host's runtime and shut it down there.
#[cfg_attr(not(test), allow(unused_variables))] // the probes are a test's
pub(super) fn serve(
    plan: &ValidatedBootstrapPlan,
    holder: &mut open::Holder,
    log: &mut Option<logging::Logging>,
    diagnostics: &mut Diagnostics,
    probes: &mut Probes,
) -> Served {
    let slots = plan.server_config().max_read_concurrency;
    let teardown = plan.shutdown_limits().runtime_teardown();
    // Outside every unwind boundary: a service that was started is shut down whatever happens.
    let mut service = None;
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
        #[cfg(test)]
        if let Some(work) = probes.serving.take() {
            work(Arc::clone(started)).await;
        }
        Ok(stop(started, log, diagnostics).await)
    })
    .and_then(|served| served);

    let Some(service) = service else {
        return Served::NoService(first.map(|_| ()));
    };
    let mut failed = None;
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
        if tries % TRIES_A_NOTICE == 0 {
            // The log may be inside the stream, so this does not wait for it.
            diagnostics.abandoned = true;
            // A line that cannot be written changes nothing.
            let _ = diagnostics.write(format_args!("event=waiting detail=shutdown"));
        }
        tries += 1;
        thread::sleep(RETRY_PAUSE);
        match serve::run(slots, teardown, stop(&service, log, diagnostics)) {
            Ok(next) => stopped = next,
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
    }))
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
    diagnostics: &mut Diagnostics,
) -> Option<(ShutdownReport, Option<LateClose>)> {
    hand_over(service, log);
    // The log is about to close: what is said from here on goes to the error stream alone.
    diagnostics.required = None;
    // The failure of the shutdown's task carries a panic's message, so it is not read.
    let report = shutdown_hosted(service, None, None).await.ok()?.report;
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
        // A notice: the class is decided by what happened, not by whether it can be said.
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
        run.stopped = Some(Box::new(StoppedService { report, late, kept }));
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
