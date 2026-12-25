//! Holds for tests of the built server: a read, a commit or an index segment waits until the test
//! lets it go. Compiled only with `host-selectors`.
//!
//! The control directory is `GRAX_HOST_HOLD_DIR`. When something has come to a hold the server
//! writes `arrived-<hold>` there, and it lets go once it finds `release-<hold>`. A hold that is
//! never released lasts as long as the process. A thread of its own watches, so that a file is
//! seen whatever the host is waiting for.

use std::hint::black_box;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use grax_storage::{FaultPlan, SegmentGateForTest};

use super::seam_texts::HOLDS_THREAD;
use super::Probes;
use crate::OccupierHoldGuard;

pub(super) use super::seam_texts::HOLD_DIRECTORY_VARIABLE as DIRECTORY;

/// What a run holds.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Wanted {
    pub(super) read: bool,
    pub(super) commit: bool,
    pub(super) maintenance: bool,
}

/// One armed hold.
enum Hold {
    /// Dropping the guard lets the reads go.
    Read(OccupierHoldGuard),
    Commit(FaultPlan),
    Maintenance(SegmentGateForTest),
}

impl Hold {
    fn name(&self) -> &'static str {
        match self {
            Hold::Read(_) => "read",
            Hold::Commit(_) => "commit",
            Hold::Maintenance(_) => "maintenance",
        }
    }

    fn reached(&self) -> bool {
        match self {
            Hold::Read(guard) => guard.parked() > 0,
            Hold::Commit(plan) => plan.blocked_commit_arrivals() > 0,
            Hold::Maintenance(gate) => gate.arrivals() > 0,
        }
    }

    fn release(self) {
        match self {
            Hold::Read(guard) => drop(guard),
            Hold::Commit(plan) => plan.release_blocked_commit(),
            Hold::Maintenance(gate) => gate.release(),
        }
    }
}

/// Have the run hold what is `wanted`, with `directory` to say so in. Reads and commits are held
/// from when the service serves, so that the start is not; index segments from the start.
pub(super) fn arm(wanted: Wanted, directory: PathBuf, probes: &mut Probes) {
    let plan = wanted.commit.then(FaultPlan::new);
    probes.fault_plan.clone_from(&plan);
    let gate = Arc::new(Mutex::new(None));
    if wanted.maintenance {
        let armed = Arc::clone(&gate);
        probes.before_construction = Some(Box::new(move |storage| {
            storage.arm_segment_gate_for_test();
            *armed.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(storage.segment_gate_for_test());
        }));
    }
    probes.serving = Some(Box::new(move |service| {
        let mut holds = Vec::new();
        if wanted.read {
            holds.push(Hold::Read(service.hold_reads_until_dropped()));
        }
        if let Some(plan) = plan {
            plan.arm_blocked_commit();
            holds.push(Hold::Commit(plan));
        }
        let gate = gate.lock().unwrap_or_else(PoisonError::into_inner).take();
        holds.extend(gate.map(Hold::Maintenance));
        thread::Builder::new()
            .name("grax-test-holds".to_owned())
            .spawn(move || watch(&directory, holds))
            .expect("a thread for the holds");
        Box::pin(async {})
    }));
}

fn watch(directory: &std::path::Path, holds: Vec<Hold>) {
    // Ties the listed name to the one given above, and keeps its text in an optimised build.
    assert_eq!(thread::current().name(), Some(black_box(HOLDS_THREAD)));
    let mut holds: Vec<_> = holds.into_iter().map(|hold| (hold, false)).collect();
    while !holds.is_empty() {
        let mut held = Vec::new();
        for (hold, mut said) in holds {
            let name = hold.name();
            if !said && hold.reached() {
                // Tried again on the next round if it cannot be written.
                said = std::fs::write(directory.join(format!("arrived-{name}")), "").is_ok();
            }
            if directory.join(format!("release-{name}")).exists() {
                hold.release();
            } else {
                held.push((hold, said));
            }
        }
        holds = held;
        thread::sleep(Duration::from_millis(10));
    }
}
