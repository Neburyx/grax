//! The freshness bound and the two holds, driven by times given in seconds.

use std::time::Duration;

use grax::{PressureState, SchedulerObservation, SchedulerState, StallSignal, StorageHealthState};

use super::{assess_over_time, Evaluation, HeldCondition, Holds, Limits, ObservedCondition};
use crate::{
    readiness::{
        Observation, ReadCheckOutcome, Readiness, Reason, StorageReading, WriteCheckOutcome,
    },
    ServiceState,
};

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// A freshness bound of 5 s and a hold of 10 s.
fn limits() -> Limits {
    Limits {
        freshness: secs(5),
        hold: secs(10),
    }
}

fn healthy() -> Observation {
    Observation {
        lifecycle: ServiceState::Running,
        storage: Some(StorageReading {
            health: StorageHealthState::Healthy,
            stall: StallSignal::Clear,
        }),
        write_check: WriteCheckOutcome::Passed,
        read_check: ReadCheckOutcome::Passed,
        maintenance: false,
        scheduler: SchedulerState::Running,
        scheduler_ticks: SchedulerObservation::default(),
        memory_pressure: Some(PressureState::Normal),
    }
}

fn stalled() -> Observation {
    let mut observation = healthy();
    observation.storage = Some(StorageReading {
        health: StorageHealthState::Stalled,
        stall: StallSignal::Stalled,
    });
    observation
}

fn pressured() -> Observation {
    Observation {
        memory_pressure: Some(PressureState::Pressure),
        ..healthy()
    }
}

/// The two conditions that are held, each with an observation that shows it.
fn held_conditions() -> [(Reason, Observation); 2] {
    [
        (Reason::Stalled, stalled()),
        (Reason::MemoryPressure, pressured()),
    ]
}

/// The holds carried from one observation to the next.
#[derive(Default)]
struct Node(Holds);

impl Node {
    fn ask(&mut self, observation: &Observation, taken_at: u64, now: u64) -> Evaluation {
        let (holds, evaluation) =
            assess_over_time(self.0, observation, secs(taken_at), secs(now), &limits());
        self.0 = holds;
        evaluation
    }

    /// Asked as soon as the observation is taken.
    fn see(&mut self, observation: &Observation, at: u64) -> Evaluation {
        self.ask(observation, at, at)
    }

    fn see_each_second(&mut self, observation: &Observation, from: u64, to: u64) -> Evaluation {
        let mut last = self.see(observation, from);
        for at in from + 1..=to {
            last = self.see(observation, at);
        }
        last
    }
}

fn reasons(evaluation: &Evaluation) -> &[Reason] {
    &evaluation.assessment.reasons
}

fn readiness(evaluation: &Evaluation) -> Readiness {
    evaluation.assessment.readiness
}

fn held(reason: Reason, remaining: u64) -> HeldCondition {
    HeldCondition {
        reason,
        observed: ObservedCondition::Absent,
        remaining: secs(remaining),
    }
}

/// [`held`], where the latest observation could not show the condition gone.
fn unseen(reason: Reason, remaining: u64) -> HeldCondition {
    HeldCondition {
        observed: ObservedCondition::Unknown,
        ..held(reason, remaining)
    }
}

#[test]
fn a_condition_counts_at_once_and_until_it_has_been_clear_for_the_hold() {
    for (reason, shown) in held_conditions() {
        let mut node = Node::default();
        let active = node.see(&shown, 0);
        assert_eq!(reasons(&active), [reason]);
        assert_eq!(readiness(&active), Readiness::NotReady);
        assert_eq!(active.held, []);

        let first_clear = node.see(&healthy(), 1);
        assert_eq!(reasons(&first_clear), [reason]);
        assert_eq!(readiness(&first_clear), Readiness::NotReady);
        assert_eq!(first_clear.held, [held(reason, 10)]);
        assert_eq!(
            first_clear.assessment.health,
            StorageHealthState::Healthy,
            "a hold changes readiness and not the health"
        );

        assert_eq!(
            node.see_each_second(&healthy(), 2, 10).held,
            [held(reason, 1)]
        );
        let released = node.see(&healthy(), 11);
        assert_eq!(readiness(&released), Readiness::Ready);
        assert_eq!(reasons(&released), []);
        assert_eq!(released.held, []);
    }
}

#[test]
fn a_recurrence_restarts_the_hold() {
    for (reason, shown) in held_conditions() {
        let mut node = Node::default();
        node.see(&shown, 0);
        node.see_each_second(&healthy(), 1, 8);
        assert_eq!(node.see(&shown, 9).held, []);
        assert_eq!(node.see(&healthy(), 10).held, [held(reason, 10)]);
        assert_eq!(
            node.see_each_second(&healthy(), 11, 19).held,
            [held(reason, 1)]
        );
        assert_eq!(readiness(&node.see(&healthy(), 20)), Readiness::Ready);
    }
}

#[test]
fn a_stale_interval_suspends_the_hold_and_keeps_its_progress() {
    for (reason, shown) in held_conditions() {
        let mut node = Node::default();
        node.see(&shown, 0);
        node.see_each_second(&healthy(), 1, 5);

        // The observation of second 5 is asked about again as it ages past the bound.
        let stale = node.ask(&healthy(), 5, 11);
        assert_eq!(reasons(&stale), [Reason::StorageUnknown, reason]);
        assert_eq!(stale.held, [unseen(reason, 6)]);

        // The stale interval is not counted.
        assert_eq!(node.see(&healthy(), 12).held, [held(reason, 6)]);
        assert_eq!(
            node.see_each_second(&healthy(), 13, 17).held,
            [held(reason, 1)]
        );
        assert_eq!(readiness(&node.see(&healthy(), 18)), Readiness::Ready);
    }
}

#[test]
fn only_time_between_close_clear_observations_counts() {
    let mut node = Node::default();
    node.see(&pressured(), 0);
    node.see(&healthy(), 1);
    // Exactly the bound apart counts, further apart does not.
    assert_eq!(
        node.see(&healthy(), 6).held,
        [held(Reason::MemoryPressure, 5)]
    );
    assert_eq!(
        node.see(&healthy(), 12).held,
        [held(Reason::MemoryPressure, 5)]
    );
    // The same observation asked about again adds nothing.
    assert_eq!(
        node.ask(&healthy(), 12, 14).held,
        [held(Reason::MemoryPressure, 5)]
    );
}

#[test]
fn a_stale_observation_of_the_condition_leaves_it_active() {
    for (reason, shown) in held_conditions() {
        let mut node = Node::default();
        node.see(&shown, 0);
        let stale = node.ask(&shown, 0, 60);
        assert!(reasons(&stale).contains(&reason));
        assert_eq!(stale.held, []);
    }
}

#[test]
fn a_condition_first_met_in_an_old_observation_is_held_like_any_other() {
    for (reason, shown) in held_conditions() {
        let mut node = Node::default();
        let stale = node.ask(&shown, 0, 60);
        assert_eq!(reasons(&stale), [Reason::StorageUnknown, reason]);
        assert_eq!(node.see(&healthy(), 61).held, [held(reason, 10)]);
    }
}

#[test]
fn an_old_recurrence_restarts_the_hold() {
    for (reason, shown) in held_conditions() {
        let mut node = Node::default();
        node.see(&shown, 0);
        assert_eq!(
            node.see_each_second(&healthy(), 1, 5).held,
            [held(reason, 6)]
        );
        assert_eq!(node.ask(&shown, 6, 20).held, []);
        assert_eq!(node.see(&healthy(), 21).held, [held(reason, 10)]);
    }
}

#[test]
fn the_time_around_an_unread_or_old_observation_is_not_counted() {
    let unread = Observation {
        storage: None,
        memory_pressure: None,
        ..healthy()
    };
    for (reason, shown) in held_conditions() {
        let mut node = Node::default();
        node.see(&shown, 0);
        assert_eq!(
            node.see_each_second(&healthy(), 1, 5).held,
            [held(reason, 6)]
        );
        node.see(&unread, 6);
        assert_eq!(node.see(&healthy(), 7).held, [held(reason, 6)]);

        let mut node = Node::default();
        node.see(&shown, 0);
        node.see_each_second(&healthy(), 1, 5);
        node.ask(&healthy(), 5, 11);
        assert_eq!(node.ask(&healthy(), 10, 12).held, [held(reason, 6)]);
    }
}

#[test]
fn an_observation_taken_earlier_than_the_last_counts_no_time_twice() {
    let mut node = Node::default();
    node.see(&pressured(), 0);
    node.see(&healthy(), 1);
    for (taken_at, remaining) in [(5, 6), (3, 6), (6, 5)] {
        assert_eq!(
            node.ask(&healthy(), taken_at, 6).held,
            [held(Reason::MemoryPressure, remaining)],
            "taken at {taken_at}"
        );
    }
}

#[test]
fn an_old_pressure_that_could_not_be_read_is_still_listed() {
    let unread = Observation {
        memory_pressure: None,
        ..healthy()
    };
    let stale = Node::default().ask(&unread, 0, 6);
    assert_eq!(
        reasons(&stale),
        [Reason::StorageUnknown, Reason::MemoryPressure]
    );
}

#[test]
fn the_default_limits_are_fixed() {
    assert_eq!(
        Limits::default(),
        Limits {
            freshness: secs(5),
            hold: secs(10),
        }
    );
}

#[test]
fn an_unread_value_neither_advances_nor_releases_a_hold() {
    let unread_pressure = Observation {
        memory_pressure: None,
        ..healthy()
    };
    let unread_stall = Observation {
        storage: Some(StorageReading {
            health: StorageHealthState::Unknown,
            stall: StallSignal::Unknown,
        }),
        ..healthy()
    };
    for (reason, shown, unread) in [
        (Reason::MemoryPressure, pressured(), unread_pressure),
        (Reason::Stalled, stalled(), unread_stall),
    ] {
        let mut node = Node::default();
        node.see(&shown, 0);
        node.see_each_second(&healthy(), 1, 4);
        let evaluation = node.see_each_second(&unread, 5, 30);
        assert!(reasons(&evaluation).contains(&reason));
        assert_eq!(evaluation.held, [unseen(reason, 7)]);
        assert_eq!(node.see(&healthy(), 31).held, [held(reason, 7)]);
    }
}

#[test]
fn unread_pressure_is_not_ready_and_starts_no_hold() {
    let mut node = Node::default();
    let unread = Observation {
        memory_pressure: None,
        ..healthy()
    };
    let evaluation = node.see(&unread, 0);
    assert_eq!(readiness(&evaluation), Readiness::NotReady);
    assert_eq!(reasons(&evaluation), [Reason::MemoryPressure]);
    assert_eq!(evaluation.held, []);
    assert_eq!(readiness(&node.see(&healthy(), 1)), Readiness::Ready);
}

#[test]
fn a_stalled_write_check_is_held_like_the_stall_signal() {
    let mut node = Node::default();
    let observation = Observation {
        write_check: WriteCheckOutcome::Stalled,
        ..healthy()
    };
    node.see(&observation, 0);
    assert_eq!(node.see(&healthy(), 1).held, [held(Reason::Stalled, 10)]);
}

#[test]
fn each_condition_keeps_its_own_hold() {
    let mut node = Node::default();
    let both = Observation {
        memory_pressure: Some(PressureState::Pressure),
        ..stalled()
    };
    node.see(&both, 0);
    // The stall clears at second 1, the pressure at second 4.
    node.see_each_second(&pressured(), 1, 3);
    assert_eq!(
        node.see(&healthy(), 4).held,
        [held(Reason::Stalled, 7), held(Reason::MemoryPressure, 10)]
    );
    let stall_over = node.see_each_second(&healthy(), 5, 11);
    assert_eq!(reasons(&stall_over), [Reason::MemoryPressure]);
    assert_eq!(stall_over.held, [held(Reason::MemoryPressure, 3)]);
    assert_eq!(
        readiness(&node.see_each_second(&healthy(), 12, 13)),
        Readiness::NotReady
    );
    assert_eq!(readiness(&node.see(&healthy(), 14)), Readiness::Ready);
}

#[test]
fn what_remains_when_a_hold_expires_decides_the_answer() {
    let refused = Observation {
        storage: Some(StorageReading {
            health: StorageHealthState::WriteUnavailable,
            stall: StallSignal::Clear,
        }),
        ..healthy()
    };
    let failing = Observation {
        scheduler_ticks: SchedulerObservation {
            consecutive_failures: 3,
            backoff_at_ceiling: true,
        },
        ..healthy()
    };
    let stopped = Observation {
        scheduler: SchedulerState::Stopped,
        ..healthy()
    };
    for (remaining, reason, answer) in [
        (refused, Reason::WriteUnavailable, Readiness::NotReady),
        (failing, Reason::SchedulerFailing, Readiness::Degraded),
        (stopped, Reason::SchedulerStopped, Readiness::NotReady),
    ] {
        let mut node = Node::default();
        node.see(&pressured(), 0);
        let before = node.see_each_second(&remaining, 1, 10);
        assert_eq!(readiness(&before), Readiness::NotReady);
        let after = node.see(&remaining, 11);
        assert_eq!(reasons(&after), [reason]);
        assert_eq!(readiness(&after), answer);
        assert_eq!(after.held, []);
    }
}

#[test]
fn conditions_that_are_not_held_clear_at_once() {
    let mut node = Node::default();
    let mut broken = healthy();
    broken.lifecycle = ServiceState::Draining;
    broken.write_check = WriteCheckOutcome::Failed;
    broken.read_check = ReadCheckOutcome::Failed;
    broken.scheduler = SchedulerState::Panicked;
    node.see(&broken, 0);
    let cleared = node.see(&healthy(), 1);
    assert_eq!(readiness(&cleared), Readiness::Ready);
}

#[test]
fn an_old_observation_does_not_establish_readiness() {
    let mut node = Node::default();
    assert_eq!(
        readiness(&node.ask(&healthy(), 0, 5)),
        Readiness::Ready,
        "the bound itself is still current"
    );
    let stale = node.ask(&healthy(), 0, 6);
    assert_eq!(readiness(&stale), Readiness::NotReady);
    assert_eq!(reasons(&stale), [Reason::StorageUnknown]);
    assert_eq!(stale.assessment.health, StorageHealthState::Unknown);
}

#[test]
fn an_old_check_result_is_no_longer_claimed() {
    let failed = Observation {
        write_check: WriteCheckOutcome::Failed,
        read_check: ReadCheckOutcome::Failed,
        ..healthy()
    };
    let stale = Node::default().ask(&failed, 0, 6);
    assert_eq!(reasons(&stale), [Reason::StorageUnknown]);
    assert_eq!(stale.assessment.health, StorageHealthState::Unknown);
}

#[test]
fn a_recorded_failure_does_not_age() {
    for (health, reason) in [
        (StorageHealthState::Failed, Reason::StorageFailed),
        (
            StorageHealthState::WriteUnavailable,
            Reason::WriteUnavailable,
        ),
    ] {
        let recorded = Observation {
            storage: Some(StorageReading {
                health,
                stall: StallSignal::Clear,
            }),
            ..healthy()
        };
        let stale = Node::default().ask(&recorded, 0, 600);
        assert_eq!(reasons(&stale), [reason, Reason::StorageUnknown]);
        assert_eq!(stale.assessment.health, health);
    }
}

#[test]
fn the_lifecycle_and_scheduler_are_taken_as_current() {
    let mut observation = healthy();
    observation.lifecycle = ServiceState::Draining;
    let stale = Node::default().ask(&observation, 0, 600);
    assert_eq!(reasons(&stale), [Reason::Draining, Reason::StorageUnknown]);
}

#[test]
fn maintenance_is_taken_as_current_beside_a_stale_poll() {
    let maintained = Observation {
        maintenance: true,
        ..healthy()
    };
    let stale = Node::default().ask(&maintained, 0, 600);
    assert_eq!(
        reasons(&stale),
        [Reason::StorageUnknown, Reason::Maintenance]
    );

    for (reason, condition) in held_conditions() {
        let mut node = Node::default();
        node.ask(&condition, 0, 0);
        let stale = node.ask(&maintained, 1, 600);
        assert_eq!(
            reasons(&stale),
            [Reason::StorageUnknown, Reason::Maintenance, reason]
        );
    }
}

#[test]
fn a_hold_that_runs_out_while_maintenance_holds_reads_closed_leaves_maintenance_alone() {
    for (reason, shown) in held_conditions() {
        let maintained = Observation {
            maintenance: true,
            ..healthy()
        };
        let mut node = Node::default();
        node.see(&shown, 0);

        let during = node.see_each_second(&maintained, 1, 10);
        assert_eq!(reasons(&during), [Reason::Maintenance, reason]);

        let after = node.see(&maintained, 11);
        assert_eq!(reasons(&after), [Reason::Maintenance]);
        assert_eq!(after.held, []);
        assert_eq!(readiness(&after), Readiness::NotReady);
    }
}
