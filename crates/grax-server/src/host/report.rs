//! The lines that say how a shutdown went, written to standard error once it and any late close
//! are done. They say what was recorded: a list of writes is not claimed to be complete.

use std::fmt::Write as _;

use super::{open, ExitClass};
use crate::host_log::LogOutcome;
use crate::hosted::{LateClose, ReleaseStatus};
use crate::{
    AwaitedWrite, ListenerOutcome, LogOutcomes, OperationAtShutdown, ShutdownReport,
    ShutdownStatus, WritesAtShutdown,
};

/// The longest a request id is printed, between its quotes.
const ID_LIMIT: usize = 128;

/// A bound listener's protocol and how it ended, or `None` if the run lost track of it.
pub(super) type Ended = (&'static str, Option<ListenerOutcome>);

/// What became of each log: the late close's word where it ran.
pub(super) fn log_outcomes(
    report: &ShutdownReport,
    late: Option<&LateClose>,
) -> Option<LogOutcomes> {
    match late {
        Some(late) => late.log_outcomes(),
        None => report.log_outcomes(),
    }
}

pub(super) fn outcome_name(ended: Option<ListenerOutcome>) -> String {
    ended.map_or_else(|| "unknown".to_owned(), |ended| format!("{ended:?}"))
}

/// The lines that come before the one about the database.
pub(super) fn lines(
    report: &ShutdownReport,
    late: Option<&LateClose>,
    listeners: &[Ended],
) -> Vec<String> {
    let mut lines = Vec::new();
    for &(step, outcome) in report.step_outcomes() {
        let outcome = open::variant(&outcome);
        lines.push(format!(
            "event=shutdown_step step={step:?} outcome={outcome}"
        ));
    }
    for &(protocol, ended) in listeners {
        let ended = outcome_name(ended);
        lines.push(format!(
            "event=listener protocol={protocol} outcome={ended}"
        ));
    }
    if let Some(operation) = report.operation_at_shutdown() {
        lines.push(operation_line(operation));
    }
    if let Some(late) = late {
        let drain = late.reader_drain();
        let drain = drain.map_or_else(|| "already_run".to_owned(), |drain| open::variant(&drain));
        lines.push(format!("event=late_close reader_drain={drain}"));
    }
    let logs = log_outcomes(report, late);
    for (log, outcome) in [
        ("service", logs.map(|logs| logs.service)),
        ("host", logs.map(|logs| logs.host)),
    ] {
        let outcome =
            outcome.map_or_else(|| "unknown".to_owned(), |outcome| open::variant(&outcome));
        lines.push(format!("event=log_close log={log} outcome={outcome}"));
    }
    let writes = match late {
        Some(late) => late.writes(),
        None => report.writes_at_shutdown(),
    };
    lines.extend(write_lines(writes));
    lines
}

/// The operation that shutdown found running, as it stood when the report was made: a late close
/// does not revise it.
pub(super) fn operation_line(operation: OperationAtShutdown) -> String {
    let kind = open::variant(&operation.kind);
    let outcome = open::variant(&operation.outcome);
    let waited = operation.waited.as_millis();
    format!("event=operation kind={kind} outcome={outcome} waited_ms={waited}")
}

/// One line for each write the record holds and one that counts them, or one that says there is
/// no record.
pub(super) fn write_lines(writes: Option<&WritesAtShutdown>) -> Vec<String> {
    let Some(writes) = writes else {
        return vec!["event=writes record=unavailable".to_owned()];
    };
    let mut lines: Vec<_> = writes.entries().iter().map(write_line).collect();
    lines.push(format!(
        "event=writes recorded={} unpublished={}",
        writes.entries().len(),
        writes.unpublished()
    ));
    lines
}

fn write_line(write: &AwaitedWrite) -> String {
    let status = open::variant(&write.status());
    let code = write.code();
    let code = code.map_or_else(|| "none".to_owned(), |code| open::variant(&code));
    let delivered = write.delivered();
    format!(
        "event=write status={status} code={code} delivered={delivered} {}",
        id_fields(write.request_id().unwrap_or(""))
    )
}

/// The request's id, which a library caller may have chosen: always the last field, quoted as a JSON string
/// of printable ASCII, so that it can end neither the field nor the line. A long one is cut between
/// two characters or escapes, and a field before it says so.
pub(super) fn id_fields(id: &str) -> String {
    let mut quoted = String::new();
    let mut cut = false;
    for character in id.chars() {
        let mut next = String::new();
        match character {
            '"' | '\\' => next.extend(['\\', character]),
            ' '..='~' => next.push(character),
            _ => {
                for unit in character.encode_utf16(&mut [0; 2]) {
                    let _ = write!(next, "\\u{unit:04x}");
                }
            }
        }
        if quoted.len() + next.len() > ID_LIMIT {
            cut = true;
            break;
        }
        quoted.push_str(&next);
    }
    let mark = if cut { "request_id_cut=true " } else { "" };
    format!("{mark}request_id=\"{quoted}\"")
}

/// Whether the shutdown itself went well. What became of the database is said apart.
pub(super) fn result(
    report: &ShutdownReport,
    late: Option<&LateClose>,
    listeners: &[Ended],
) -> &'static str {
    let logs_closed = log_outcomes(report, late).is_some_and(|logs| {
        [logs.service, logs.host]
            .into_iter()
            .all(|log| log == LogOutcome::Completed)
    });
    let listeners_stopped = listeners
        .iter()
        .all(|&(_, ended)| ended == Some(ListenerOutcome::Stopped));
    let stopped = report.status() == ShutdownStatus::Stopped;
    // A shutdown that left work for a late close is not `Stopped`.
    if stopped && logs_closed && listeners_stopped {
        "clean"
    } else {
        "failed_steps"
    }
}

/// The last line of a run that stopped a service.
pub(super) fn exit_line(class: ExitClass, result: &str, status: ReleaseStatus) -> String {
    let release = match status {
        ReleaseStatus::Released { .. } => "released",
        ReleaseStatus::Refused => "refused",
        ReleaseStatus::NotCompleted => "not_completed",
    };
    format!(
        "event=exit exit={} result={result} release={release}",
        class.label()
    )
}
