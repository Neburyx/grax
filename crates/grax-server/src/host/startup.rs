//! What the start makes of the service's first observation of the store, before anything is bound.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use grax::StorageHealthState;
use tokio::time::timeout;

use super::{Diagnostics, ExitClass, Failure, HostStop};
use crate::readiness::Reason;
use crate::readiness::{health_name, Limits};
use crate::ExecutionService;

/// Wait for the first observation and say what it found. Returns whether to bind the listeners:
/// not if a stop was asked for. A store found failed is refused.
pub(super) async fn consult(
    service: &Arc<ExecutionService>,
    stop: &HostStop,
    diagnostics: &mut Diagnostics,
) -> Result<bool, Failure> {
    // A poll older than this no longer counts as current, so it is not waited for either.
    let mut seen = pin!(timeout(
        Limits::default().freshness,
        service.first_observation()
    ));
    let mut stopped = pin!(stop.requested());
    poll_fn(|context| {
        if stopped.as_mut().poll(context).is_ready() {
            return Poll::Ready(());
        }
        seen.as_mut().poll(context).map(|_| ())
    })
    .await;

    let found = service.readiness().evaluation.assessment;
    let reasons = found.reasons.iter().map(|reason| Reason::as_str(*reason));
    let reasons = reasons.collect::<Vec<_>>().join(",");
    let fields = format!(
        "readiness={} health={} reasons={}",
        found.readiness.as_str(),
        health_name(found.health),
        if reasons.is_empty() { "none" } else { &reasons },
    );
    diagnostics.startup_required_line(&format!("event=readiness {fields}"))?;
    if found.health == StorageHealthState::Failed {
        return Err(Failure {
            class: ExitClass::StorageRefused,
            detail: "readiness",
            fields,
        });
    }
    // Asked again: a stop can arrive while the line is written.
    Ok(!stop.is_requested())
}
