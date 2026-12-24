//! What the start makes of the service's first observation of the store, before anything is bound.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use grax::StorageHealthState;
use tokio::time::timeout;

use super::{Diagnostics, ExitClass, Failure, HostStop};
use crate::readiness::{health_name, reason_names, Limits};
use crate::ExecutionService;

/// Wait for the first observation, or for a stop, and say what it found. Returns the store's health
/// by its name; a store found failed is refused.
pub(super) async fn consult(
    service: &Arc<ExecutionService>,
    stop: &HostStop,
    diagnostics: &mut Diagnostics,
) -> Result<&'static str, Failure> {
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
    let reasons = reason_names(&found.reasons);
    let health = health_name(found.health);
    let reasons = if reasons.is_empty() { "none" } else { &reasons };
    let readiness = found.readiness.as_str();
    diagnostics.health = Some(health);
    diagnostics.startup_required_line(&format!(
        "event=readiness readiness={readiness} health={health} reasons={reasons}"
    ))?;
    if found.health == StorageHealthState::Failed {
        return Err(Failure {
            class: ExitClass::StorageRefused,
            detail: "readiness",
            // The health ends the line, as in every failure line.
            fields: format!("readiness={readiness} reasons={reasons}"),
        });
    }
    Ok(health)
}
