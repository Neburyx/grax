//! The readings of the service's readiness answer, the one `GET /health` shows.

use super::catalogue::Signal;
use super::registry::{Reading, Reason};
use crate::readiness::{HeldCondition, ReadinessSnapshot};

pub(super) fn reading(snapshot: &ReadinessSnapshot, signal: Signal) -> Reading {
    let assessment = &snapshot.evaluation.assessment;
    let flag = |holds: bool| Reading::Value(u64::from(holds));
    let held = |reason| {
        let held = &snapshot.evaluation.held;
        held.iter().find(|held| held.reason == reason)
    };
    match signal {
        Signal::ReadinessIs(readiness) => flag(assessment.readiness == readiness),
        Signal::ReasonHolds(reason) => flag(assessment.reasons.contains(&reason)),
        Signal::ReadinessGeneration => Reading::Value(snapshot.generation),
        Signal::ServiceStateIs(state) => flag(snapshot.lifecycle == state),
        Signal::PressureIs(pressure) => flag(snapshot.published_pressure() == pressure),
        Signal::ObservedHealth(health) => snapshot
            .last_reading
            .map_or(Reading::Unavailable(Reason::NotSampled), |last| {
                flag(last.health == health)
            }),
        Signal::HoldObserved(reason, observed) => held(reason)
            .map_or(Reading::DoesNotApply, |held: &HeldCondition| {
                flag(held.observed == observed)
            }),
        Signal::HoldRemaining(reason) => held(reason).map_or(Reading::DoesNotApply, |held| {
            // Up, as health shows it, so that what is still held never reads as no time left.
            let millis = held.remaining.as_nanos().div_ceil(1_000_000);
            Reading::Millis(u64::try_from(millis).unwrap_or(u64::MAX))
        }),
        _ => Reading::Unavailable(Reason::NotSampled),
    }
}
