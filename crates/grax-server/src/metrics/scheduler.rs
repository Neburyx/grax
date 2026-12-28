//! The index scheduler's figures, written at the scrape: its state and failures from the readiness
//! answer, so that they agree with the health answers of the same generation, and the rest from the
//! scheduler itself. Failing work is counted by kind and code; the log names it.

use std::collections::BTreeMap;

use grax::{Database, SchedulerFailures, SchedulerObservation, SchedulerState};

use super::registry::{header, sample};
use crate::failing_work::{code_name, kind_name};

/// What the scheduler says of its work.
pub(crate) struct SchedulerReport {
    pub(super) failures: SchedulerFailures,
    pub(super) segments_started: u64,
    pub(super) idle_waits: u64,
}

impl SchedulerReport {
    /// Reads counters and the failure report; no engine call.
    pub(crate) fn read(db: &Database) -> Self {
        SchedulerReport {
            failures: db.scheduler_failures(),
            segments_started: db.scheduler_segments_started(),
            idle_waits: db.scheduler_idle_waits(),
        }
    }
}

fn single(out: &mut String, name: &str, kind: &str, help: &str, value: u64) {
    header(out, name, kind, help);
    sample(out, name, &[], value);
}

/// Appends the scheduler's families. What there is no reading of is left out.
pub(super) fn write(
    out: &mut String,
    reading: Option<(SchedulerState, SchedulerObservation)>,
    report: Option<&SchedulerReport>,
) {
    if let Some((state, ticks)) = reading {
        let name = "store_scheduler_state";
        header(
            out,
            name,
            "gauge",
            "1 for the state the index scheduler was last seen in, 0 for the others.",
        );
        for (label, of) in [
            ("running", SchedulerState::Running),
            ("shutdown_requested", SchedulerState::ShutdownRequested),
            ("stopped", SchedulerState::Stopped),
            ("panicked", SchedulerState::Panicked),
        ] {
            sample(out, name, &[("state", label)], u64::from(state == of));
        }
        single(
            out,
            "store_scheduler_consecutive_failures",
            "gauge",
            "Failed scheduler ticks since the last successful one.",
            ticks.consecutive_failures,
        );
        single(
            out,
            "store_scheduler_backoff_at_ceiling",
            "gauge",
            "1 while a failing scheduler waits its longest between attempts.",
            u64::from(ticks.backoff_at_ceiling),
        );
    }
    let Some(report) = report else {
        return;
    };
    single(
        out,
        "store_scheduler_segments_started_total",
        "counter",
        "Maintenance segments started since open.",
        report.segments_started,
    );
    single(
        out,
        "store_scheduler_idle_waits_total",
        "counter",
        "Times the scheduler found nothing to do and waited, since open.",
        report.idle_waits,
    );

    let mut failing = BTreeMap::new();
    for failure in &report.failures.entries {
        let labels = (code_name(failure.code), kind_name(failure.subject));
        *failing.entry(labels).or_insert(0u64) += 1;
    }
    let name = "store_scheduler_failing_subjects";
    header(
        out,
        name,
        "gauge",
        "Pieces of background work failing or refused, by kind and error code. An entry can \
         outlive its cause until a tick that looks at everything.",
    );
    for ((code, kind), count) in failing {
        sample(out, name, &[("code", &code), ("kind", kind)], count);
    }
    single(
        out,
        "store_scheduler_failures_truncated",
        "gauge",
        "1 while some failing work is not counted, because there was no room for it.",
        u64::from(report.failures.truncated),
    );
    let name = "store_scheduler_tick_ended_by";
    header(
        out,
        name,
        "gauge",
        "1 for the error that ended the last tick, if one did.",
    );
    if let Some(code) = report.failures.ended_by {
        sample(out, name, &[("code", &code_name(code))], 1);
    }
}
