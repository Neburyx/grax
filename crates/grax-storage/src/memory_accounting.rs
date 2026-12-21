//! The engine's memory figures and the first memory-accounting observation: the governor's ceiling
//! and use beside the shared block cache and the write-buffer manager. Nothing here is estimated.
//! Each figure says whether the engine reported it or the configuration supplied it. The figures
//! are read one after another, not at one instant, so they can disagree by what changed between
//! two reads.

/// The one block cache every family shares.
///
/// `usage` and `pinned_usage` overlap: pinned entries are part of the cache's usage, and the
/// write-buffer manager's reservations are charged to the same cache, so adding the rows of one
/// observation double-counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SharedCacheFigures {
    /// The capacity the cache was built with: the combined store budget. Configured, not read
    /// back from the engine.
    pub configured_capacity: usize,
    /// Bytes charged to the cache, as the engine reports: cached blocks plus the write-buffer
    /// manager's reservations.
    pub usage: usize,
    /// Bytes of the cache the engine cannot evict, as the engine reports: pinned index and filter
    /// blocks among them.
    pub pinned_usage: usize,
}

/// The write-buffer manager that watches every family's memtables together.
///
/// The limit is soft and the manager does not stall writers. A commit larger than one family
/// buffer lands whole in a single memtable, and the engine keeps flushed memtables for conflict
/// checking, so usage can stay above the limit until a later flush releases them. The tests
/// measured, at 16 MiB and 256 MiB budgets, usage of roughly twice one commit's payload after
/// consecutive commits that each held more than the limit in one family. That is a measurement of
/// those workloads, not a bound for any other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteBufferFigures {
    /// The manager's limit: the share of the store budget given to write buffers. Configured.
    pub configured_limit: usize,
    /// Bytes the manager has reserved for memtables, as the engine reports. They are charged to
    /// the shared cache. This includes flushed memtables kept for conflict checking.
    pub usage: usize,
    /// `usage` above `configured_limit`, or zero: memory held beyond the soft limit. Charged
    /// pressure, not an error.
    pub overshoot: usize,
    /// The configured size of one family's write buffer.
    pub configured_family_buffer: usize,
}

/// What the engine reports about its own memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EngineMemory {
    pub shared_cache: SharedCacheFigures,
    pub write_buffers: WriteBufferFigures,
}

/// The first memory-accounting observation of a database: the governor's ceiling and use, and the
/// engine's own figures. The engine's rows overlap one another and are not part of the governor's
/// use, so no total is given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryAccounting {
    /// The governor's ceiling.
    pub governor_ceiling: usize,
    /// Bytes reserved in the governor, fixed floors included.
    pub governor_in_use: usize,
    pub engine: EngineMemory,
}
