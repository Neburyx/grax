//! The engine's and the store directory's figures, in engine-neutral terms.

use crate::Figure;

/// What the engine reports about its background work, its backpressure and what it holds.
///
/// Each figure is read on its own, one after another, so figures need not agree while the store is
/// working. A figure the engine gives no value for is an error, never zero.
#[derive(Debug)]
#[non_exhaustive]
pub struct StoreSignals {
    /// The engine's estimate of the bytes compaction has yet to rewrite, over every family. Zero
    /// does not prove a quiet store.
    pub pending_compaction_bytes: Figure<u64>,
    /// The engine's estimate of the keys held, memtables included, over every family: records,
    /// indexes and counters alike, so it is no count of nodes or edges. It is no exact key count
    /// either: overwrites inflate it, and after deletes it can read zero before compaction.
    pub estimated_entries: Figure<u64>,
    /// The engine's estimate of the bytes of live data in table files, over every family. It runs
    /// low before compaction: of files that overlap, not all are counted.
    pub estimated_live_bytes: Figure<u64>,
    /// The bytes of the table files of the current version of every family.
    pub live_table_bytes: Figure<u64>,
    /// The bytes of every table file the engine still holds, over every family: the current ones
    /// and those an older version keeps for a reader or a compaction.
    pub total_table_bytes: Figure<u64>,
    /// Table files and memtables of the twelve record, adjacency, index and counter families: the
    /// backend's stored bytes, as [`crate::Database::lifecycle_measurements`] states them.
    pub stored_bytes: Figure<u64>,
    /// An estimate of the bytes a full compaction could free: the table bytes less the live data
    /// estimate, each over the whole store, and zero if the latter is larger. It understates what
    /// deletes can free until compaction has rewritten them, and it can overstate while files
    /// overlap, as live data in some of them is left out.
    pub reclaimable_estimate_bytes: Figure<u64>,
    /// Compactions running now. Queued jobs are not counted and the figures are read one after
    /// another, so zero compactions, flushes and pending bytes do not prove a quiet store.
    pub running_compactions: Figure<u64>,
    /// Flushes running now, on the same terms as [`Self::running_compactions`].
    pub running_flushes: Figure<u64>,
    /// Flush attempts that ran since this open, failed ones and ones that wrote no file included,
    /// counted once for each column family a flush covers: one flush of five families counts five.
    /// It includes the flush an open makes for its own record and leaves out the recovery flush
    /// that replays the log at open.
    pub keyspace_flushes: Figure<u64>,
    /// Whether the engine has stopped writes for backpressure. It stays false when a background
    /// failure makes the engine refuse writes; see [`crate::Database::storage_health`] and
    /// [`crate::Database::write_refusal`].
    pub write_stopped: Figure<bool>,
    /// The rate, in bytes a second, the engine is delaying writes to. Zero when no family is
    /// delayed; it can be non-zero while another family has stopped writes. Like
    /// [`Self::write_stopped`], it reports backpressure only and says nothing of a background
    /// failure.
    pub delayed_write_rate: Figure<u64>,
    /// How often the engine has set a family to delay writes since this open, summed over the
    /// families. One spell of delay can count more than once.
    pub stall_delays: Figure<u64>,
    /// How often the engine has set a family to stop writes since this open, on the same terms.
    pub stall_stops: Figure<u64>,
    /// Table files at each level, level 0 first, summed over every family.
    pub level_files: [Figure<u64>; 7],
    /// The most level-0 table files any one family holds.
    pub level0_files_largest_keyspace: Figure<u64>,
    /// Engine snapshots held now.
    pub snapshot_count: Figure<u64>,
    /// When the oldest snapshot held now was taken, in seconds since the Unix epoch. Zero when
    /// none is held.
    pub oldest_snapshot_unix_seconds: Figure<u64>,
}

/// The figures that cost a walk of the store directory or of the engine's file list, so a caller
/// can read them less often than [`StoreSignals`].
///
/// Each is read on its own, and one that cannot be read is an error, never zero. A walk is an
/// observation of a directory that may be changing: files created or removed while it runs can
/// make its figure low or high.
#[derive(Debug)]
#[non_exhaustive]
pub struct StoreFileSignals {
    /// The bytes of the write-ahead-log files, sampled by a walk and exact only for a quiet
    /// store. A file created or removed while the walk runs can be missed, so log rotation or
    /// removal can make the figure low.
    pub wal_bytes: Figure<u64>,
    /// The bytes of every regular file under the store directory, as
    /// [`crate::database_physical_bytes`] states them: sampled by a walk and exact only for a quiet
    /// store. A file created or removed while the walk runs can be missed or counted beside the
    /// one it replaced, so the figure can be low or high: a walk can count a compaction's input
    /// and then its output.
    pub physical_bytes: Figure<u64>,
    /// The table files of the current version of every family.
    pub live_table_files: Figure<u64>,
    /// The bytes free to an unprivileged writer on the file system holding the store. Not exposed
    /// on a platform other than Unix.
    pub disk_free_bytes: Figure<u64>,
}
