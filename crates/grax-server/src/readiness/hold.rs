//! The age of an observation, and the time a stall or memory pressure must stay clear before the
//! node is ready again.

use std::time::Duration;

use grax::{PressureState, StallSignal, StorageHealthState};

use super::{
    assess, readiness_of, Assessment, Observation, ReadCheckOutcome, Reason, StorageReading,
    WriteCheckOutcome,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The greatest age at which what was read from the engine still counts as current. It is also
    /// the greatest time between the taking of two observations that counts towards a hold, so
    /// they must be taken more often than this.
    pub freshness: Duration,
    /// How long a condition must be seen to be clear before it stops counting.
    pub hold: Duration,
}

impl Limits {
    /// Whether what was read at `taken_at` still counts as current at `now`.
    pub(crate) fn is_current(&self, taken_at: Duration, now: Duration) -> bool {
        now.saturating_sub(taken_at) <= self.freshness
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            freshness: Duration::from_secs(5),
            hold: Duration::from_secs(10),
        }
    }
}

/// What earlier observations leave behind. The default holds nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Holds {
    stall: Hold,
    pressure: Hold,
}

/// What the latest observation says about a condition that is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservedCondition {
    /// The observation is current and shows the condition gone.
    Absent,
    /// The condition could not be read, or the observation is too old to show that it has gone.
    Unknown,
}

/// A condition that was last seen to be clear and still counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldCondition {
    pub reason: Reason,
    pub observed: ObservedCondition,
    /// How much longer it must be seen to be clear.
    pub remaining: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Evaluation {
    pub assessment: Assessment,
    /// In order of severity. A reason of the assessment that is not here is active, or what it
    /// depends on could not be read.
    pub held: Vec<HeldCondition>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Hold {
    #[default]
    Released,
    Active,
    Held {
        clear_for: Duration,
        /// The latest clear observation that time is counted from, `None` after an interruption.
        since: Option<Duration>,
    },
}

/// What one observation says about a condition that can be held.
#[derive(Clone, Copy)]
enum Seen {
    Present,
    Clear,
    Unread,
}

impl Seen {
    /// What an observation that may be too old says: it can still show a condition, but not that one
    /// has gone.
    fn at_age(self, fresh: bool) -> Seen {
        match self {
            Seen::Clear if !fresh => Seen::Unread,
            seen => seen,
        }
    }
}

impl Hold {
    /// The hold after an observation taken at `at`.
    fn after(self, seen: Seen, at: Duration, limits: &Limits) -> Hold {
        let (clear_for, since) = match (seen, self) {
            (Seen::Present, _) => return Hold::Active,
            (Seen::Unread, Hold::Held { clear_for, .. }) => {
                return Hold::Held {
                    clear_for,
                    since: None,
                }
            }
            (Seen::Unread, _) | (Seen::Clear, Hold::Released) => return self,
            (Seen::Clear, Hold::Active) => (Duration::ZERO, at),
            (Seen::Clear, Hold::Held { clear_for, since }) => {
                let since = since.unwrap_or(at);
                let gap = at.saturating_sub(since);
                let counted = if gap <= limits.freshness {
                    gap
                } else {
                    Duration::ZERO
                };
                (clear_for.saturating_add(counted), since.max(at))
            }
        };
        if clear_for >= limits.hold {
            Hold::Released
        } else {
            Hold::Held {
                clear_for,
                since: Some(since),
            }
        }
    }
}

/// [`assess`] for an observation whose engine-derived members were read at `taken_at`, asked at
/// `now`. The lifecycle and scheduler members are taken as current.
///
/// Both times are counted from one origin on one monotonic clock. Observations are passed in the
/// order taken, each of them, late ones included, and the holds returned go into the next call.
#[must_use]
pub fn assess_over_time(
    holds: Holds,
    observation: &Observation,
    taken_at: Duration,
    now: Duration,
    limits: &Limits,
) -> (Holds, Evaluation) {
    let fresh = limits.is_current(taken_at, now);
    let pressure = match observation.memory_pressure {
        Some(PressureState::Normal) => Seen::Clear,
        Some(PressureState::Pressure) => Seen::Present,
        None => Seen::Unread,
    };
    let stall = stall_seen(observation).at_age(fresh);
    let pressure = pressure.at_age(fresh);
    let holds = Holds {
        stall: holds.stall.after(stall, taken_at, limits),
        pressure: holds.pressure.after(pressure, taken_at, limits),
    };
    let current = if fresh {
        *observation
    } else {
        outdated(observation)
    };

    let mut assessment = assess(&current);
    let mut held = Vec::new();
    for (reason, hold, seen) in [
        (Reason::Stalled, holds.stall, stall),
        (Reason::MemoryPressure, holds.pressure, pressure),
    ] {
        match hold {
            Hold::Released => continue,
            Hold::Active => {}
            Hold::Held { clear_for, .. } => held.push(HeldCondition {
                reason,
                // A condition that is seen is active and not held.
                observed: match seen {
                    Seen::Clear => ObservedCondition::Absent,
                    Seen::Present | Seen::Unread => ObservedCondition::Unknown,
                },
                remaining: limits.hold.saturating_sub(clear_for),
            }),
        }
        if !assessment.reasons.contains(&reason) {
            assessment.reasons.push(reason);
        }
    }
    assessment.reasons.sort_unstable();
    assessment.readiness = readiness_of(&assessment.reasons);

    (holds, Evaluation { assessment, held })
}

fn stall_seen(observation: &Observation) -> Seen {
    let signal = observation.storage.map(|reading| reading.stall);
    if observation.write_check == WriteCheckOutcome::Stalled || signal == Some(StallSignal::Stalled)
    {
        Seen::Present
    } else if signal == Some(StallSignal::Clear) {
        Seen::Clear
    } else {
        Seen::Unread
    }
}

/// What is left of an observation that is too old: a recorded failure, which lasts until the store
/// is reopened, and nothing else that was read from the engine. A pressure that could not be read
/// stays unread; one that was read is left to its hold to report.
fn outdated(observation: &Observation) -> Observation {
    let recorded = observation.storage.filter(|reading| {
        matches!(
            reading.health,
            StorageHealthState::Failed | StorageHealthState::WriteUnavailable
        )
    });
    Observation {
        storage: recorded.map(|reading| StorageReading {
            stall: StallSignal::Unknown,
            ..reading
        }),
        write_check: WriteCheckOutcome::Passed,
        read_check: ReadCheckOutcome::Passed,
        memory_pressure: observation.memory_pressure.and(Some(PressureState::Normal)),
        ..*observation
    }
}

#[cfg(test)]
mod tests;
