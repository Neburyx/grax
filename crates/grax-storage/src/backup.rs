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
    /// The bytes the files of the backup hold, hard-linked files counted in full: what a
    /// physical measurement of the destination reads before it is opened.
    pub size_bytes: u64,
    /// What the backup cost.
    pub cost: BackupCost,
}

/// What a backup cost the source and the machine, as measured during the call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct BackupCost {
    /// Files of the backup that are hard links to files of the source: no bytes were written.
    /// A file counts as linked when it has more than one link or the source holds the same file
    /// under the same name when the checkpoint is inspected.
    ///
    /// If background compaction deletes the source's copy of a linked file before that
    /// inspection, the file counts as copied instead, so the two counts can differ from the link
    /// state at the cut; their sum and `size_bytes` stay exact.
    pub files_linked: u64,
    /// Files of the backup that are not linked, the store's lock file included.
    pub files_copied: u64,
    /// Whether a level-0 table that was not there when the checkpoint began appeared in the
    /// source during it. It may come from the checkpoint's flush or from a flush or compaction
    /// that happened to run at the same time, so it is not proof of a forced flush.
    pub new_level0_file_observed: bool,
    /// The whole call, from entry to publication.
    pub elapsed: Duration,
    /// How long the call held the write lane. It is the backup's own hold, from taking the lane
    /// to releasing it; a writer's wait also includes any time it queued before that.
    pub lane_held: Duration,
}

/// How long a backup may wait and run.
///
/// Both bounds are measured from the start of the call. A bound that has already passed refuses
/// the call even when the write lane is free, so a zero `lane_wait` always refuses.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackupLimits {
    /// How long the call may wait for the index scheduler's running tick and then for the write
    /// lane.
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
