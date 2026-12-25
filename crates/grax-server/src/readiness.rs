//! Whether the server should be given work, from one set of observations.
//!
//! [`assess`] answers for observations taken as current, and [`assess_over_time`] for observations of
//! a given age, holding the conditions that come and go. Both are pure functions: they read no
//! engine, clock or lock. A running service takes the observations itself and answers with a
//! [`ReadinessSnapshot`].

use grax::{PressureState, SchedulerObservation, SchedulerState, StallSignal, StorageHealthState};

use crate::ServiceState;

mod hold;
mod poller;

pub use hold::{assess_over_time, Evaluation, HeldCondition, Holds, Limits, ObservedCondition};
#[cfg(test)]
pub(crate) use poller::plant_poll_hook;
pub(crate) use poller::Poller;
#[cfg(test)]
pub(crate) use poller::{plant_spawn_failure, Spawned};
pub use poller::{LastReading, ReadinessSnapshot};

/// What the policy is asked about.
#[derive(Clone, Copy, Debug)]
pub struct Observation {
    pub lifecycle: ServiceState,
    /// The latest reading of the store's health, `None` if there is none.
    pub storage: Option<StorageReading>,
    pub write_check: WriteCheckOutcome,
    pub read_check: ReadCheckOutcome,
    /// New reads are refused for maintenance.
    pub maintenance: bool,
    pub scheduler: SchedulerState,
    pub scheduler_ticks: SchedulerObservation,
    /// `None` if it could not be read, which counts as pressure.
    pub memory_pressure: Option<PressureState>,
}

/// What the policy takes from one reading of the store's health.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageReading {
    pub health: StorageHealthState,
    /// The engine's own write stall, which `health` hides under a more severe state.
    pub stall: StallSignal,
}

/// The latest answer to whether the store can accept a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteCheckOutcome {
    /// It can, or there was no reason to ask.
    Passed,
    /// The engine is holding writers back.
    Stalled,
    Failed,
}

/// The latest answer to whether the store can be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadCheckOutcome {
    Passed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Ready,
    /// Ready, with something an operator should look at.
    Degraded,
    NotReady,
}

impl Readiness {
    /// How the lines of the server name it.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Readiness::Ready => "ready",
            Readiness::Degraded => "degraded",
            Readiness::NotReady => "not_ready",
        }
    }
}

/// How the lines of the server name a store's health.
pub(crate) fn health_name(health: StorageHealthState) -> &'static str {
    match health {
        StorageHealthState::Healthy => "healthy",
        StorageHealthState::Stalled => "stalled",
        StorageHealthState::WriteUnavailable => "write_unavailable",
        StorageHealthState::Failed => "failed",
        _ => "unknown",
    }
}

/// How the lines of the server list reasons.
pub(crate) fn reason_names(reasons: &[Reason]) -> String {
    let names: Vec<_> = reasons.iter().map(|reason| reason.as_str()).collect();
    names.join(",")
}

/// One condition that holds. A lesser value is more severe.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Reason {
    LifecycleFailed,
    Stopped,
    Stopping,
    Draining,
    StorageFailed,
    WriteUnavailable,
    WriteCheckFailing,
    ReadCheckFailing,
    StorageUnknown,
    /// New reads are refused while the database is maintained.
    Maintenance,
    /// Reserved for a database whose writer has stopped. Nothing produces it yet.
    WriterStopped,
    /// The index scheduler has stopped, panicked or been asked to stop under a running service.
    SchedulerStopped,
    Stalled,
    MemoryPressure,
    /// The scheduler keeps failing and already waits its longest between attempts.
    SchedulerFailing,
}

impl Reason {
    /// The fixed identifier of the reason.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::LifecycleFailed => "lifecycle_failed",
            Reason::Stopped => "stopped",
            Reason::Stopping => "stopping",
            Reason::Draining => "draining",
            Reason::StorageFailed => "storage_failed",
            Reason::WriteUnavailable => "write_unavailable",
            Reason::WriteCheckFailing => "write_check_failing",
            Reason::ReadCheckFailing => "read_check_failing",
            Reason::StorageUnknown => "storage_unknown",
            Reason::Maintenance => "maintenance",
            Reason::WriterStopped => "writer_stopped",
            Reason::SchedulerStopped => "scheduler_stopped",
            Reason::Stalled => "stalled",
            Reason::MemoryPressure => "memory_pressure",
            Reason::SchedulerFailing => "scheduler_failing",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assessment {
    pub readiness: Readiness,
    /// The store's health with what the two checks found.
    pub health: StorageHealthState,
    /// Every condition that holds, most severe first.
    pub reasons: Vec<Reason>,
}

#[must_use]
pub fn assess(observation: &Observation) -> Assessment {
    let Observation {
        lifecycle,
        storage,
        write_check,
        read_check,
        maintenance,
        scheduler,
        scheduler_ticks,
        memory_pressure,
    } = *observation;

    let read_state = storage.map_or(StorageHealthState::Unknown, |reading| reading.health);
    let write_state = match write_check {
        WriteCheckOutcome::Passed => StorageHealthState::Healthy,
        WriteCheckOutcome::Stalled => StorageHealthState::Stalled,
        WriteCheckOutcome::Failed => StorageHealthState::WriteUnavailable,
    };
    let readable_state = match read_check {
        ReadCheckOutcome::Passed => StorageHealthState::Healthy,
        ReadCheckOutcome::Failed => StorageHealthState::Unknown,
    };
    let health = read_state.max(write_state).max(readable_state);

    let stalled = write_check == WriteCheckOutcome::Stalled
        || storage.is_some_and(|reading| reading.stall == StallSignal::Stalled);
    let scheduler_stopped =
        lifecycle == ServiceState::Running && scheduler != SchedulerState::Running;
    let scheduler_failing =
        scheduler_ticks.consecutive_failures > 0 && scheduler_ticks.backoff_at_ceiling;

    // Exhaustive, so that a new state cannot be read as ready.
    let lifecycle_reason = match lifecycle {
        ServiceState::Running => None,
        ServiceState::Draining => Some(Reason::Draining),
        ServiceState::Stopping => Some(Reason::Stopping),
        ServiceState::Stopped => Some(Reason::Stopped),
        ServiceState::Failed => Some(Reason::LifecycleFailed),
    };
    let storage_reason = match read_state {
        StorageHealthState::Failed => Some(Reason::StorageFailed),
        StorageHealthState::WriteUnavailable => Some(Reason::WriteUnavailable),
        // An unknown state has its own reason below, beside those of a more severe state.
        StorageHealthState::Healthy | StorageHealthState::Stalled | StorageHealthState::Unknown => {
            None
        }
    };
    // A recorded failure hides an unread stall in `health`, so the signal is asked as well.
    let storage_unknown = read_state == StorageHealthState::Unknown
        || storage.is_some_and(|reading| reading.stall == StallSignal::Unknown);

    // In the order of `Reason`, so the list needs no sorting.
    let reasons: Vec<Reason> = [
        lifecycle_reason,
        storage_reason,
        (write_check == WriteCheckOutcome::Failed).then_some(Reason::WriteCheckFailing),
        (read_check == ReadCheckOutcome::Failed).then_some(Reason::ReadCheckFailing),
        storage_unknown.then_some(Reason::StorageUnknown),
        maintenance.then_some(Reason::Maintenance),
        scheduler_stopped.then_some(Reason::SchedulerStopped),
        stalled.then_some(Reason::Stalled),
        (memory_pressure != Some(PressureState::Normal)).then_some(Reason::MemoryPressure),
        scheduler_failing.then_some(Reason::SchedulerFailing),
    ]
    .into_iter()
    .flatten()
    .collect();

    Assessment {
        readiness: readiness_of(&reasons),
        health,
        reasons,
    }
}

/// The answer for `reasons`, which are in order of severity.
fn readiness_of(reasons: &[Reason]) -> Readiness {
    match reasons.first() {
        None => Readiness::Ready,
        // The least severe reason, so it comes first only when it is alone.
        Some(Reason::SchedulerFailing) => Readiness::Degraded,
        Some(_) => Readiness::NotReady,
    }
}

#[cfg(test)]
mod tests;
