//! Fixtures for the tests of an explicit close: a raw `Database` the test owns, because the
//! owned-handle wrapper drops the handle itself, and the governor's total and every owner.

#![allow(dead_code)]

use grax_core::{MemoryGovernor, MemoryOwner, PropMap};
use grax_storage::{CloseError, CloseLimits, CloseReport, Database};
use grax_testkit::TemporaryDatabaseTarget;
use std::sync::mpsc;
use std::thread;

pub const OWNERS: [MemoryOwner; 14] = [
    MemoryOwner::StoreCache,
    MemoryOwner::Dictionaries,
    MemoryOwner::Logging,
    MemoryOwner::ServerChannels,
    MemoryOwner::Query,
    MemoryOwner::OutputChannel,
    MemoryOwner::CacheBuild,
    MemoryOwner::WriteOverlay,
    MemoryOwner::EffectSet,
    MemoryOwner::EagerFrontier,
    MemoryOwner::DetachStaging,
    MemoryOwner::JobStaging,
    MemoryOwner::WriteWaiter,
    MemoryOwner::Unwind,
];

/// A created database holding three nodes, with the target that cleans it up.
pub fn fresh(tag: &str) -> (TemporaryDatabaseTarget, Database) {
    let target = TemporaryDatabaseTarget::reserve(tag).unwrap();
    let db = Database::create(target.path()).unwrap();
    for _ in 0..3 {
        db.create_node(vec![], PropMap::new()).unwrap();
    }
    (target, db)
}

/// The governor's total and every owner's bytes.
pub fn vector(governor: &MemoryGovernor) -> (usize, Vec<usize>) {
    (
        governor.in_use(),
        OWNERS
            .iter()
            .map(|owner| governor.in_use_by(*owner))
            .collect(),
    )
}

/// The error of a close that must have been refused.
pub fn refused(result: Result<CloseReport, CloseError>) -> CloseError {
    match result {
        Err(error) => error,
        Ok(report) => panic!("the close happened: {report:?}"),
    }
}

/// Closes `db` under `limits` on its own thread and fails the test if the close has not returned
/// within the bound. The worker is joined once it has answered, so nothing it holds outlives the
/// call.
pub fn close_with_within_bound(
    db: Database,
    limits: CloseLimits,
) -> Result<CloseReport, CloseError> {
    let (sender, receiver) = mpsc::channel();
    let worker = thread::spawn(move || {
        let _ = sender.send(db.close_with(limits));
    });
    let result = receiver
        .recv_timeout(crate::commit_matrix::process::BOUND)
        .expect("the close returned within the bound");
    worker.join().expect("the close thread ended cleanly");
    result
}

pub fn close_within_bound(db: Database) -> Result<CloseReport, CloseError> {
    close_with_within_bound(db, CloseLimits::default())
}
