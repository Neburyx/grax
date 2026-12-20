//! The record of one online backup.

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
