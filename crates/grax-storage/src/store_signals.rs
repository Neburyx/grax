//! The engine's work and backpressure figures, in engine-neutral terms.

use crate::Figure;

/// What the engine reports about its background work, its backpressure and what it holds.
///
/// Each figure is read on its own, one after another, so figures need not agree while the store is
/// working. A figure the engine gives no value for is an error, never zero.
#[derive(Debug)]
#[non_exhaustive]
pub struct StoreSignals {
    /// The engine's estimate of the bytes compaction has yet to rewrite, over every family.
    pub pending_compaction_bytes: Figure<u64>,
    /// Compactions running now.
    pub running_compactions: Figure<u64>,
    /// Flushes running now.
    pub running_flushes: Figure<u64>,
    /// Flush attempts that ran since this open, failed ones and ones that wrote no file included,
    /// counted once for each column family a flush covers: one flush of five families counts five.
    /// It includes the flush an open makes for its own record and leaves out the recovery flush
    /// that replays the log at open.
    pub keyspace_flushes: Figure<u64>,
    /// Whether the engine has stopped writes.
    pub write_stopped: Figure<bool>,
    /// The rate, in bytes a second, the engine is delaying writes to. Zero when no family is
    /// delayed; it can be non-zero while another family has stopped writes.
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
