//! The record of one online backup.

use std::time::Duration;

use grax_core::DatabaseId;

use crate::EngineIdentity;

/// What a completed backup says about the store it holds, taken from the live source at the cut
/// and not read back from the backup.
///
/// The cut is the last commit the backup contains: every later commit of the source is absent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct BackupReport {
    /// The source's lineage; the backup opens with the same one.
    pub database_id: DatabaseId,
    /// The source's `commit_seq` at the cut.
    pub commit_seq: u64,
    /// The schema version of the store, which the backup shares.
    pub schema: u32,
    /// The storage engine that wrote the store.
    pub engine: EngineIdentity,
}

/// How long a backup may wait and run.
///
/// Both bounds are measured from the start of the call. A bound that has already passed refuses
/// the call even when the write lane is free, so a zero `lane_wait` always refuses.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackupLimits {
    /// How long the call may wait for the write lane.
    pub lane_wait: Duration,
    /// How long the whole call may take. It is checked between the steps of the call; the
    /// engine's checkpoint, once started, is not interrupted.
    pub time_limit: Duration,
}

impl Default for BackupLimits {
    fn default() -> Self {
        Self {
            lane_wait: Duration::from_secs(30),
            time_limit: Duration::from_secs(3600),
        }
    }
}
