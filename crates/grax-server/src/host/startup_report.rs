//! The startup report: one required line, written once both listeners are bound.

use std::fmt::{self, Write as _};
use std::net::SocketAddr;

use grax_storage::{BudgetCheck, MeasurementAvailability, OpenReport};

use crate::bootstrap::ValidatedBootstrapPlan;

/// What the start did with the database.
pub(super) struct Database {
    /// `created` or `opened`.
    pub(super) state: &'static str,
    /// The store's health at the first observation, by its name.
    pub(super) health: &'static str,
    /// What the open reported; `None` for a database this run created, of which no figure is made
    /// up.
    pub(super) open: Option<OpenReport>,
}

/// The fields of the report. Its settings are the digest here and the `event=setting` lines.
pub(super) fn line(
    database: &Database,
    plan: &ValidatedBootstrapPlan,
    http: SocketAddr,
    grpc: SocketAddr,
) -> String {
    let (state, health) = (database.state, database.health);
    let digest = plan.effective_config().digest();
    let mut line = format!(
        "event=startup_report database={state} config_schema=1 config_digest={digest} \
         http={http} grpc={grpc} health={health} "
    );
    // Writing to a string does not fail.
    let _ = match &database.open {
        Some(open) => figures(&mut line, open),
        None => line.write_str("open_report=unavailable"),
    };
    line
}

fn figures(line: &mut String, open: &OpenReport) -> fmt::Result {
    let elapsed = open.elapsed.as_millis();
    let log_bytes = figure(open.log_bytes_before_open);
    let headroom = open.disk_headroom.as_ref().ok().copied();
    let headroom = figure(headroom.unwrap_or(MeasurementAvailability::Unavailable));
    write!(
        line,
        "open_report=available open_elapsed_ms={elapsed} open_elapsed_check={} \
         log_bytes_before_open={log_bytes} log_bytes_check={} replay_volume={} \
         disk_headroom_bytes={headroom}",
        check(open.elapsed_check),
        check(open.log_bytes_check),
        figure(open.replay_volume),
    )
}

fn figure(figure: MeasurementAvailability<u64>) -> String {
    match figure {
        MeasurementAvailability::Available(value) => value.to_string(),
        MeasurementAvailability::Unavailable => "unavailable".to_owned(),
    }
}

fn check(check: BudgetCheck) -> &'static str {
    match check {
        BudgetCheck::Within => "within",
        BudgetCheck::Exceeded => "exceeded",
        BudgetCheck::Unavailable => "unavailable",
    }
}
