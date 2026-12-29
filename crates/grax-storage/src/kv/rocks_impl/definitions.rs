//! Private RocksDB column-family layout and the native create, open, list and destroy primitives.
//! Each family's name is sourced from the neutral [`CfId`] descriptor, so a persisted column
//! family's name and its `CfId` identity cannot drift apart.

use std::path::Path;

use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamilyDescriptor, DBCompressionType, DBRecoveryMode,
    InfoLogger, LogLevel, MultiThreaded, OptimisticTransactionDB, Options, Transaction,
    WriteBufferManager, DEFAULT_COLUMN_FAMILY_NAME,
};

use crate::kv::{family::CfId, identity::LayoutFinding, owner::StoreOptions};
use crate::StorageError;

#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::owner::TableSettingsForTest;

use super::{
    status::{engine_status, Site},
    target_exists,
};

pub(super) type NativeDb = OptimisticTransactionDB<MultiThreaded>;
pub(super) type NativeTxn<'a> = Transaction<'a, NativeDb>;

pub(super) const fn column_family_name(id: CfId) -> &'static str {
    id.descriptor().name
}

/// `default` (`None`) first, then the 25 families in `CfId::ALL` order.
fn families() -> impl Iterator<Item = Option<CfId>> {
    std::iter::once(None).chain(CfId::ALL.map(Some))
}

const fn family_name(family: Option<CfId>) -> &'static str {
    match family {
        Some(id) => column_family_name(id),
        None => DEFAULT_COLUMN_FAMILY_NAME,
    }
}

/// The names of [`families`], in the same order.
pub(super) fn family_names() -> impl Iterator<Item = &'static str> {
    families().map(family_name)
}

/// The block size of the families read by whole key: larger blocks make a smaller index.
const POINT_BLOCK_BYTES: usize = 16 * 1024;
/// The block size of every other family: a short scan reads few entries.
const SCAN_BLOCK_BYTES: usize = 4 * 1024;

/// The table settings that differ between families.
struct TableProfile {
    /// The codec of the bottom level; the levels above it are always LZ4.
    bottommost: DBCompressionType,
    block_size: usize,
    bloom_filter: bool,
    /// For a family whose reads nearly always hit: no filter is built for a compaction output
    /// whose key range nothing deeper can hold, at any level, so a lookup of an absent key there
    /// can read a data block. A `get` also ignores a filter that does exist at the deepest
    /// non-empty level (if that is level 0, in the last file searched).
    skip_bottom_filters: bool,
}

/// The profile of one family, `None` being `default`. The families that are only scanned and
/// blind-written carry no filter: without a prefix extractor an iterator never consults one.
/// Adding a point read on one of them calls for a filter here.
const fn table_profile(family: Option<CfId>) -> TableProfile {
    match family {
        Some(CfId::Nodes | CfId::Edges) => TableProfile {
            bottommost: DBCompressionType::Zstd,
            block_size: POINT_BLOCK_BYTES,
            bloom_filter: true,
            skip_bottom_filters: true,
        },
        Some(CfId::OutAdj | CfId::InAdj | CfId::OutPair | CfId::LabelIndex) => TableProfile {
            bottommost: DBCompressionType::Zstd,
            block_size: SCAN_BLOCK_BYTES,
            bloom_filter: false,
            skip_bottom_filters: false,
        },
        Some(CfId::PropIndex | CfId::StatIndexValueCount) => TableProfile {
            bottommost: DBCompressionType::Zstd,
            block_size: SCAN_BLOCK_BYTES,
            bloom_filter: true,
            skip_bottom_filters: false,
        },
        Some(
            CfId::Meta
            | CfId::LabelFwd
            | CfId::LabelRev
            | CfId::ReltypeFwd
            | CfId::ReltypeRev
            | CfId::PropkeyFwd
            | CfId::PropkeyRev
            | CfId::Degree
            | CfId::StatLabelCount
            | CfId::StatReltypeCount
            | CfId::SelfLoopDegree
            | CfId::IndexByDefinition
            | CfId::IndexCatalog
            | CfId::IndexNextGeneration
            | CfId::StatIndexEntryCount
            | CfId::StatIndexDistinctCount
            | CfId::IndexJobs,
        ) => TableProfile {
            bottommost: DBCompressionType::Lz4,
            block_size: SCAN_BLOCK_BYTES,
            bloom_filter: true,
            skip_bottom_filters: false,
        },
        None => TableProfile {
            bottommost: DBCompressionType::Lz4,
            block_size: SCAN_BLOCK_BYTES,
            bloom_filter: false,
            skip_bottom_filters: false,
        },
    }
}

/// Whether the table files of `family` carry a filter.
pub(super) const fn has_filter(family: CfId) -> bool {
    table_profile(Some(family)).bloom_filter
}

/// The native memory objects one store is built on: one block cache of the combined store budget,
/// and one write-buffer manager whose reservations are charged to that cache. Every family's
/// options carry the cache; the database options carry the manager. The handles are cloned into
/// the engine and kept here as well, so the engine's own figures can be read from them.
#[derive(Clone)]
pub(super) struct StoreResources {
    pub(super) cache: Cache,
    pub(super) write_buffers: WriteBufferManager,
    /// The configured size of one family's write buffer.
    pub(super) family_buffer: usize,
    /// The configured store budget, the cache capacity every family must report.
    pub(super) store_budget: usize,
    /// The options whose statistics the engine records into, kept so a test can read the manager's
    /// flush-request count. Only a test build records statistics.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) statistics: std::sync::Arc<std::sync::OnceLock<Options>>,
    /// Whether this open records statistics: off unless a test asks for it.
    #[cfg(any(test, feature = "fault-injection"))]
    record_statistics: bool,
    /// Set by a test that opens or creates a store the way a build without log tracking did.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) untracked_logs: bool,
    /// Set by a test that must keep every table file it recorded.
    #[cfg(any(test, feature = "fault-injection"))]
    no_automatic_compaction: bool,
    /// Set by a test that opens a tracked store without the record an open leaves.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(super) no_open_record: bool,
    /// The table settings a test asks for.
    #[cfg(any(test, feature = "fault-injection"))]
    table_settings: TableSettingsForTest,
}

impl StoreResources {
    pub(super) fn new(options: &StoreOptions) -> Self {
        let cache = Cache::new_lru_cache(options.cache_size);
        // The manager does not stall writers. A write that is stalled waits for memory that only
        // a later write can release: the flushed memtable the transaction database keeps for
        // conflict checking stays charged to the manager, so one large commit could leave it over
        // its limit with no write able to run. Past its limit the manager asks for flushes, and
        // its reservations are charged to the shared cache.
        let write_buffers = WriteBufferManager::new_write_buffer_manager_with_cache(
            options.write_buffer_limit,
            false,
            cache.clone(),
        );
        Self {
            cache,
            write_buffers,
            family_buffer: options.family_buffer,
            store_budget: options.cache_size,
            #[cfg(any(test, feature = "fault-injection"))]
            statistics: std::sync::Arc::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            record_statistics: options.record_statistics,
            #[cfg(any(test, feature = "fault-injection"))]
            untracked_logs: options.untracked_logs,
            #[cfg(any(test, feature = "fault-injection"))]
            no_automatic_compaction: options.no_automatic_compaction,
            #[cfg(any(test, feature = "fault-injection"))]
            no_open_record: options.no_open_record,
            #[cfg(any(test, feature = "fault-injection"))]
            table_settings: options.table_settings,
        }
    }

    /// The options of one family: the shared cache, index and filter blocks held in it at high
    /// priority, level-0 index and filter blocks pinned, a write buffer of the configured size,
    /// and the codecs, block size and filter of its [`table_profile`]. The codecs are set rather
    /// than left to the engine's defaults, which depend on its build and version.
    pub(super) fn family_options(&self, family: Option<CfId>) -> Options {
        let profile = table_profile_for(family, self);
        let mut table = BlockBasedOptions::default();
        table.set_block_cache(&self.cache);
        table.set_cache_index_and_filter_blocks(true);
        table.set_cache_index_and_filter_blocks_with_high_priority(true);
        table.set_pin_l0_filter_and_index_blocks_in_cache(true);
        table.set_block_size(profile.block_size);
        if profile.bloom_filter {
            table.set_bloom_filter(10.0, false);
        }
        let mut options = Options::default();
        options.set_block_based_table_factory(&table);
        set_codecs(&mut options, profile.bottommost, self);
        options.set_optimize_filters_for_hits(profile.skip_bottom_filters);
        options.set_level_compaction_dynamic_level_bytes(true);
        options.set_write_buffer_size(self.family_buffer);
        options.set_max_write_buffer_number(2);
        // Explicit and positive: the transaction database otherwise retains
        // `max_write_buffer_number` buffers of history.
        options.set_max_write_buffer_size_to_maintain(
            i64::try_from(self.family_buffer).unwrap_or(i64::MAX),
        );
        limit_compaction(&mut options, self);
        options
    }
}

/// LZ4 above the bottom level, `bottommost` at it.
fn set_designed_codecs(options: &mut Options, bottommost: DBCompressionType) {
    options.set_compression_type(DBCompressionType::Lz4);
    options.set_bottommost_compression_type(bottommost);
}

// The first of each pair is what a product build compiles.
#[cfg(not(any(test, feature = "fault-injection")))]
fn table_profile_for(family: Option<CfId>, _resources: &StoreResources) -> TableProfile {
    table_profile(family)
}

#[cfg(any(test, feature = "fault-injection"))]
fn table_profile_for(family: Option<CfId>, resources: &StoreResources) -> TableProfile {
    let designed = table_profile(family);
    match resources.table_settings {
        TableSettingsForTest::Designed | TableSettingsForTest::Uncompressed => designed,
        TableSettingsForTest::Previous => TableProfile {
            block_size: SCAN_BLOCK_BYTES,
            bloom_filter: false,
            skip_bottom_filters: false,
            ..designed
        },
    }
}

#[cfg(not(any(test, feature = "fault-injection")))]
fn set_codecs(options: &mut Options, bottommost: DBCompressionType, _resources: &StoreResources) {
    set_designed_codecs(options, bottommost);
}

#[cfg(any(test, feature = "fault-injection"))]
fn set_codecs(options: &mut Options, bottommost: DBCompressionType, resources: &StoreResources) {
    match resources.table_settings {
        TableSettingsForTest::Designed => set_designed_codecs(options, bottommost),
        TableSettingsForTest::Uncompressed => {
            options.set_compression_type(DBCompressionType::None);
            options.set_bottommost_compression_type(DBCompressionType::None);
        }
        // The engine's own choice.
        TableSettingsForTest::Previous => {}
    }
}

/// The engine requires `default` to be opened on every open; Grax never writes it.
pub(super) fn column_family_descriptors(resources: &StoreResources) -> Vec<ColumnFamilyDescriptor> {
    families()
        .map(|family| {
            ColumnFamilyDescriptor::new(family_name(family), resources.family_options(family))
        })
        .collect()
}

/// The first expected family absent from `listed`, in inventory order.
pub(super) fn first_missing_family(listed: &[String]) -> Option<&'static str> {
    family_names().find(|name| !listed.iter().any(|found| found == name))
}

/// Whether `listed` is exactly the expected set: nothing missing and nothing extra.
pub(super) fn is_complete_family_set(listed: &[String]) -> bool {
    first_missing_family(listed).is_none() && listed.len() == family_names().count()
}

/// Compare the listed family names to the layout: exactly `default` and the 25 Grax families and
/// nothing else. Any required name that is absent is `Missing`, with the first in inventory order
/// (`default` first), and wins over `Extra`, the count of listed names the layout does not define.
/// Names are compared whole and case-sensitively, and on-disk names are never carried in the
/// finding.
pub(super) fn family_inventory(listed: &[String]) -> Result<(), LayoutFinding> {
    let mut missing = 0u32;
    let mut first = None;
    for name in family_names() {
        if !listed.iter().any(|found| found == name) {
            missing += 1;
            first.get_or_insert(name);
        }
    }
    if let Some(first) = first {
        return Err(LayoutFinding::Missing {
            count: missing,
            first,
        });
    }
    let extra = listed
        .iter()
        .filter(|found| !family_names().any(|name| name == found.as_str()))
        .count();
    if extra > 0 {
        return Err(LayoutFinding::Extra {
            count: u32::try_from(extra).unwrap_or(u32::MAX),
        });
    }
    Ok(())
}

/// The finding for the answer to "is the `default` family empty": the family Grax never writes
/// must hold no row. A failure to ask is classified by the caller and never reaches here.
pub(super) fn default_family_finding(empty: bool) -> Result<(), LayoutFinding> {
    if empty {
        Ok(())
    } else {
        Err(LayoutFinding::ReservedNotEmpty {
            family: DEFAULT_COLUMN_FAMILY_NAME,
        })
    }
}

/// The families recorded in the store's manifest. Reads metadata only and creates nothing.
pub(super) fn listed_families(path: &Path) -> Result<Vec<String>, rocksdb::Error> {
    NativeDb::list_cf(&Options::default(), path)
}

/// The resources the seams and test fixtures open a store with: the default budget and split.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) fn default_resources() -> StoreResources {
    StoreResources::new(&StoreOptions::from(
        crate::MemoryConfig::DEFAULT_STORE_CACHE,
    ))
}

/// The trigger the seams and test fixtures open a store with.
#[cfg(any(test, feature = "fault-injection"))]
pub(super) const DEFAULT_WAL_FLUSH_TRIGGER_BYTES: u64 =
    crate::RecoveryConfig::DEFAULT_WAL_FLUSH_TRIGGER_BYTES;

/// The size at which the engine starts a new information log (`LOG`), and how many it keeps, the
/// one being written included. Left unset, one log grows without limit while a store is open.
///
/// The engine also starts a new log at every open, including an open it then refuses because the
/// store is held elsewhere, so many small files are kept rather than a few large ones.
///
/// Each refused open of another process renames the log and removes the oldest. After enough of
/// them the process that holds the store can be writing to a log that no longer has a name, whose
/// space, about 16 MiB, is freed when it starts a new log or closes: the size is checked before the
/// next line is written.
///
/// Removing the oldest, it can take any file of the store's directory whose name starts with `LOG`
/// for one of these logs, so no other file there may have such a name.
const ENGINE_LOG_MAX_BYTES: usize = 16 * 1024 * 1024;
const ENGINE_LOGS_KEPT: usize = 32;

/// The options every open that replays the write-ahead log starts from. A clean close flushes what
/// is held in memory, but a store whose process ended without one, or whose handle was dropped, may
/// require log replay; under strict consistency a truncated or malformed log record the engine detects fails the open
/// instead of being skipped, so replay never continues past a damaged record.
///
/// Atomic flush makes the flushes the engine starts itself, and the preliminary flush of a manual
/// whole-range compaction, cover the families holding unflushed rows together. A flush requested
/// for one family names that family. The log trigger is soft: past it the engine flushes the
/// families holding the oldest log and, under atomic flush, the other eligible dirty families with
/// them, so old log files can be retired. It does not bound replay.
///
/// Both forms of log tracking are on, so that the engine refuses a store whose manifest or log
/// files no longer match what it recorded of its logs. `track_and_verify_wals` has no setter, and
/// reading it from a string returns a new `Options`, so it comes first and everything else is set
/// on the result.
///
/// The engine's destructor is told never to flush. It would otherwise flush every family, with no
/// bound, once any write that skips the log had been made. A close flushes in a step of its own,
/// inside its limit, and what is not flushed is in the log. That setting has no setter either.
pub(super) fn recovery_options(
    wal_flush_trigger_bytes: u64,
    resources: &StoreResources,
) -> Result<Options, rocksdb::Error> {
    let track = tracks_logs(resources);
    let mut options = Options::default().get_options_from_string(format!(
        "track_and_verify_wals={track};avoid_flush_during_shutdown=true"
    ))?;
    options.set_track_and_verify_wals_in_manifest(track);
    options.set_write_buffer_manager(&resources.write_buffers);
    record_statistics(&mut options, resources);
    options.set_wal_recovery_mode(DBRecoveryMode::AbsoluteConsistency);
    options.set_atomic_flush(true);
    options.set_max_total_wal_size(wal_flush_trigger_bytes);
    options.set_max_log_file_size(ENGINE_LOG_MAX_BYTES);
    options.set_keep_log_file_num(ENGINE_LOGS_KEPT);
    Ok(options)
}

#[cfg(not(any(test, feature = "fault-injection")))]
fn tracks_logs(_resources: &StoreResources) -> bool {
    true
}

#[cfg(any(test, feature = "fault-injection"))]
fn tracks_logs(resources: &StoreResources) -> bool {
    !resources.untracked_logs
}

/// A test build that asks for it records the engine's statistics and keeps the options that own them.
#[cfg(any(test, feature = "fault-injection"))]
fn record_statistics(options: &mut Options, resources: &StoreResources) {
    if resources.record_statistics {
        options.enable_statistics();
        let _ = resources.statistics.set(options.clone());
    }
}

#[cfg(not(any(test, feature = "fault-injection")))]
fn record_statistics(_options: &mut Options, _resources: &StoreResources) {}

#[cfg(not(any(test, feature = "fault-injection")))]
fn limit_compaction(_options: &mut Options, _resources: &StoreResources) {}

/// Keeps flushed tables in place for a test: a released snapshot can otherwise rewrite one.
#[cfg(any(test, feature = "fault-injection"))]
fn limit_compaction(options: &mut Options, resources: &StoreResources) {
    if resources.no_automatic_compaction {
        options.set_disable_auto_compactions(true);
    }
}

/// The extra family a store holds while it is being filled. A normal open takes only the exact
/// family set, so it refuses the store until this family is dropped.
pub(super) const UNFINISHED_FAMILY: &str = "import_unfinished";

/// Opens a store that holds [`UNFINISHED_FAMILY`], or with `create` makes one in an empty
/// directory, the marker before the Grax families. Every other option is that of a normal open.
pub(super) fn open_unfinished(
    path: &Path,
    wal_flush_trigger_bytes: u64,
    resources: &StoreResources,
    create: bool,
    adjust: impl FnOnce(&mut Options),
) -> Result<NativeDb, rocksdb::Error> {
    let mut options = recovery_options(wal_flush_trigger_bytes, resources)?;
    options.create_if_missing(create);
    options.create_missing_column_families(create);
    options.set_error_if_exists(create);
    adjust(&mut options);
    let mut descriptors = column_family_descriptors(resources);
    let marker = resources.family_options(None);
    descriptors.insert(1, ColumnFamilyDescriptor::new(UNFINISHED_FAMILY, marker));
    NativeDb::open_cf_descriptors(&options, path, descriptors)
}

/// Creating open for a path that must not hold a store: the engine itself refuses an existing one.
pub(super) fn create_native(
    path: &Path,
    wal_flush_trigger_bytes: u64,
    resources: &StoreResources,
) -> Result<NativeDb, rocksdb::Error> {
    let mut options = recovery_options(wal_flush_trigger_bytes, resources)?;
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    options.set_error_if_exists(true);
    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(resources))
}

/// Creates a store at a leaf that did not exist: the leaf directory is reserved first with a
/// create that fails if anything is there, so a directory that appeared after the caller's check
/// is refused rather than adopted. The parent must already exist. A failed create removes the
/// reservation, but only while the path still names the directory that was reserved (see
/// [`Reservation`]) and only while it is empty.
///
/// The native create acts on the path by name. Like [`open_native`] and the lifecycle's destroy,
/// this assumes the path keeps naming the same directory for the duration of the call; a process
/// that can swap the path in that window already controls its parent.
pub(super) fn create_reserved(
    path: &Path,
    wal_flush_trigger_bytes: u64,
    resources: &StoreResources,
) -> Result<NativeDb, StorageError> {
    create_reserved_with(path, |path| {
        create_native(path, wal_flush_trigger_bytes, resources)
    })
}

fn create_reserved_with(
    path: &Path,
    native: impl FnOnce(&Path) -> Result<NativeDb, rocksdb::Error>,
) -> Result<NativeDb, StorageError> {
    create_reserved_around(path, || Ok(()), native, || Ok(()))
}

/// The one create sequence. `before_native` runs once the leaf is reserved and `after_native` once the
/// engine has created the store; each is a place where a test can fail the create. A failure before or
/// inside the native create takes the ordinary cleanup of the reservation. A failure after it drops the
/// engine handle first, so the engine's lock is released, and leaves the directory: it is the leftover
/// of a create that got as far as the engine.
pub(super) fn create_reserved_around(
    path: &Path,
    before_native: impl FnOnce() -> Result<(), StorageError>,
    native: impl FnOnce(&Path) -> Result<NativeDb, rocksdb::Error>,
    after_native: impl FnOnce() -> Result<(), StorageError>,
) -> Result<NativeDb, StorageError> {
    match std::fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(target_exists(path));
        }
        Err(error) => return Err(StorageError::Io(error.to_string())),
    }
    let reservation = Reservation::of(path);
    let created = before_native()
        .and_then(|()| native(path).map_err(|error| engine_status(&error, Site::Create(path))));
    let handle = created.inspect_err(|_| reservation.release(path))?;
    after_native()?;
    Ok(handle)
}

/// The identity of the directory a create reserved, so that cleanup removes only that directory.
/// On unix it is the device and inode read without following a link. Elsewhere no identity is
/// read and cleanup removes the path if it is empty, as it did before the identity existed.
struct Reservation(#[cfg(unix)] Option<(u64, u64)>);

impl Reservation {
    fn of(path: &Path) -> Self {
        #[cfg(unix)]
        {
            Self(directory_identity(path))
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Self()
        }
    }

    /// Removes the reserved directory if the path still names it and it is empty. A directory that
    /// replaced it is left alone, and `remove_dir` never removes a non-empty one. The identity is
    /// checked before the removal, not atomically with it: a replacement inside that window is the
    /// stable-path precondition of [`create_reserved`].
    fn release(&self, path: &Path) {
        #[cfg(unix)]
        if self.0.is_none() || directory_identity(path) != self.0 {
            return;
        }
        let _ = std::fs::remove_dir(path);
    }
}

#[cfg(unix)]
fn directory_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::symlink_metadata(path).ok()?;
    metadata.is_dir().then(|| (metadata.dev(), metadata.ino()))
}

/// Strict open: neither the store nor a family may be created. The binding would create a missing
/// directory itself before the engine looks, so the directory is checked again here, immediately
/// before the native open. The remaining window between that check and the binding's own directory
/// creation is not closed: the path must keep naming the same directory for the duration of the
/// open, the same stable-path precondition as create and destroy.
pub(super) fn open_native(
    path: &Path,
    wal_flush_trigger_bytes: u64,
    resources: &StoreResources,
) -> Result<NativeDb, StorageError> {
    if !std::fs::metadata(path).is_ok_and(|metadata| metadata.is_dir()) {
        return Err(StorageError::Io(format!(
            "database directory does not exist: {}",
            path.display()
        )));
    }
    let mut options = recovery_options(wal_flush_trigger_bytes, resources)
        .map_err(|error| engine_status(&error, Site::OpenReplay(path)))?;
    options.create_if_missing(false);
    options.create_missing_column_families(false);
    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(resources))
        .map_err(|error| engine_status(&error, Site::OpenReplay(path)))
}

/// Removes the files the engine itself recognises as its own, `LOG` and `LOG.old.*` included;
/// refuses a store that is open anywhere because it takes the engine's `LOCK`.
///
/// The engine opens the store's own information log before it takes that lock, which renames the
/// log of a live holder when the destroy is then refused. A logger that discards everything keeps
/// the destroy from touching it.
pub(super) fn destroy_native(path: &Path) -> Result<(), rocksdb::Error> {
    let mut options = Options::default();
    options.set_info_logger(InfoLogger::new_callback_logger(LogLevel::Fatal, |_, _| {}));
    NativeDb::destroy(&options, path)
}

/// Creating open that also accepts an existing store. Fabricates stores in tests.
#[cfg(test)]
pub(super) fn open_or_create_native(path: &Path) -> Result<NativeDb, rocksdb::Error> {
    let resources = default_resources();
    let mut options = recovery_options(DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &resources)?;
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(&resources))
}

/// Whether the `default` family holds no row.
pub(super) fn default_family_is_empty(db: &NativeDb) -> Result<bool, rocksdb::Error> {
    match db.iterator(rocksdb::IteratorMode::Start).next() {
        None => Ok(true),
        Some(Ok(_)) => Ok(false),
        Some(Err(error)) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};

    use super::super::scratch::{tree_contents, ScratchDir};
    use super::*;
    use crate::kv::identity::rejection_support::assert_target_exists;
    use crate::kv::identity::{EngineIdentity, RecordedEngine};
    use crate::kv::lifecycle::DatabaseTargetKind;

    const EXPECTED_NAMES: [&str; 25] = [
        "meta",
        "nodes",
        "edges",
        "label_fwd",
        "label_rev",
        "reltype_fwd",
        "reltype_rev",
        "propkey_fwd",
        "propkey_rev",
        "out_adj",
        "in_adj",
        "out_pair",
        "label_index",
        "degree",
        "stat_label_count",
        "stat_reltype_count",
        "self_loop_degree",
        "index_by_definition",
        "index_catalog",
        "prop_index",
        "index_next_generation",
        "stat_index_entry_count",
        "stat_index_distinct_count",
        "index_jobs",
        "stat_index_value_count",
    ];

    fn expected_with_default() -> BTreeSet<String> {
        EXPECTED_NAMES
            .iter()
            .chain(&[DEFAULT_COLUMN_FAMILY_NAME])
            .map(|name| (*name).to_owned())
            .collect()
    }

    fn listed(path: &Path) -> Vec<String> {
        NativeDb::list_cf(&Options::default(), path).unwrap()
    }

    #[test]
    fn cf_names_are_the_25_descriptor_names_in_inventory_order() {
        assert_eq!(CfId::ALL.map(column_family_name), EXPECTED_NAMES);
        for id in CfId::ALL {
            assert_eq!(column_family_name(id), id.descriptor().name);
        }
    }

    #[test]
    fn cf_mapping_is_one_to_one_over_the_inventory() {
        let inverse: HashMap<&str, CfId> = CfId::ALL
            .into_iter()
            .map(|id| (column_family_name(id), id))
            .collect();
        assert_eq!(inverse.len(), 25);
        assert!(!inverse.contains_key(DEFAULT_COLUMN_FAMILY_NAME));
        assert_eq!(EXPECTED_NAMES.map(|name| inverse[name]), CfId::ALL);
    }

    #[test]
    fn descriptor_list_is_default_plus_the_25_families() {
        let descriptors = column_family_descriptors(&default_resources());
        let names: Vec<&str> = descriptors
            .iter()
            .map(ColumnFamilyDescriptor::name)
            .collect();
        assert_eq!(names.len(), 26);
        assert_eq!(names[0], DEFAULT_COLUMN_FAMILY_NAME);
        assert_eq!(names[1..], EXPECTED_NAMES);
    }

    #[test]
    fn created_store_lists_exactly_the_25_families_and_default() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let names = listed(&dir.store());
        assert_eq!(names.len(), 26);
        assert_eq!(
            names.into_iter().collect::<BTreeSet<_>>(),
            expected_with_default()
        );
    }

    #[test]
    fn default_family_is_empty_after_create() {
        let dir = ScratchDir::new();
        let db = open_or_create_native(&dir.store()).unwrap();
        assert!(default_family_is_empty(&db).unwrap());
    }

    #[test]
    fn default_family_is_empty_after_native_writes_to_every_family() {
        let dir = ScratchDir::new();
        let db = open_or_create_native(&dir.store()).unwrap();
        for id in CfId::ALL {
            let name = column_family_name(id);
            let cf = db.cf_handle(name).unwrap();
            db.put_cf(&cf, name.as_bytes(), b"native").unwrap();
        }
        for id in CfId::ALL {
            let name = column_family_name(id);
            let cf = db.cf_handle(name).unwrap();
            assert_eq!(
                db.get_cf(&cf, name.as_bytes()).unwrap().as_deref(),
                Some(&b"native"[..])
            );
            for other in CfId::ALL.into_iter().filter(|other| *other != id) {
                assert_eq!(
                    db.get_cf(&cf, column_family_name(other).as_bytes())
                        .unwrap(),
                    None
                );
            }
        }
        assert!(default_family_is_empty(&db).unwrap());
        drop(db);
        let db = open_or_create_native(&dir.store()).unwrap();
        assert!(default_family_is_empty(&db).unwrap());
    }

    #[test]
    fn the_default_probe_detects_a_row_in_default() {
        let dir = ScratchDir::new();
        let db = open_or_create_native(&dir.store()).unwrap();
        db.put(b"key", b"value").unwrap();
        assert!(!default_family_is_empty(&db).unwrap());
    }

    #[test]
    fn reopening_a_created_store_keeps_the_same_families() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let db = open_or_create_native(&dir.store()).unwrap();
        assert!(default_family_is_empty(&db).unwrap());
        drop(db);
        assert_eq!(
            listed(&dir.store()).into_iter().collect::<BTreeSet<_>>(),
            expected_with_default()
        );
    }

    #[test]
    fn family_set_checks_report_missing_and_extra_families() {
        let mut listed: Vec<String> = family_names().map(str::to_owned).collect();
        assert_eq!(first_missing_family(&listed), None);
        assert!(is_complete_family_set(&listed));
        listed.push("extra".to_owned());
        assert_eq!(first_missing_family(&listed), None);
        assert!(!is_complete_family_set(&listed));
        listed.retain(|name| name != "extra" && name != "edges");
        assert_eq!(first_missing_family(&listed), Some("edges"));
        assert!(!is_complete_family_set(&listed));
        assert_eq!(first_missing_family(&[]), Some(DEFAULT_COLUMN_FAMILY_NAME));
    }

    fn names_without(skip: &[&str]) -> Vec<String> {
        family_names()
            .filter(|name| !skip.contains(name))
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn family_inventory_accepts_exactly_the_expected_set() {
        let listed: Vec<String> = family_names().map(str::to_owned).collect();
        assert_eq!(listed.len(), 26);
        assert_eq!(family_inventory(&listed), Ok(()));
        // The order the engine lists them in does not matter.
        let mut reversed = listed;
        reversed.reverse();
        assert_eq!(family_inventory(&reversed), Ok(()));
    }

    #[test]
    fn family_inventory_reports_missing_families_with_a_count_and_the_first_in_inventory_order() {
        assert_eq!(
            family_inventory(&names_without(&["index_jobs"])),
            Err(LayoutFinding::Missing {
                count: 1,
                first: "index_jobs"
            })
        );
        // `default` comes first in inventory order, whatever else is absent.
        assert_eq!(
            family_inventory(&names_without(&[DEFAULT_COLUMN_FAMILY_NAME])),
            Err(LayoutFinding::Missing {
                count: 1,
                first: DEFAULT_COLUMN_FAMILY_NAME
            })
        );
        assert_eq!(
            family_inventory(&names_without(&[
                DEFAULT_COLUMN_FAMILY_NAME,
                "meta",
                "nodes"
            ])),
            Err(LayoutFinding::Missing {
                count: 3,
                first: DEFAULT_COLUMN_FAMILY_NAME
            })
        );
        // Two absent: the first is the earlier one in inventory order, not the later.
        assert_eq!(
            family_inventory(&names_without(&["edges", "nodes"])),
            Err(LayoutFinding::Missing {
                count: 2,
                first: "nodes"
            })
        );
        assert_eq!(
            family_inventory(&[]),
            Err(LayoutFinding::Missing {
                count: 26,
                first: DEFAULT_COLUMN_FAMILY_NAME
            })
        );

        // A near miss does not stand in for the family it resembles, and a renamed family keeps
        // the total at 26 without making the set right.
        for near_miss in ["node", "nodes_x", "Nodes", "nodes ", " nodes", "Default"] {
            let mut listed = names_without(&["nodes"]);
            listed.push(near_miss.to_owned());
            assert_eq!(
                family_inventory(&listed),
                Err(LayoutFinding::Missing {
                    count: 1,
                    first: "nodes"
                }),
                "{near_miss}"
            );
        }
        let mut renamed = names_without(&["edges"]);
        renamed.push("edges_renamed".to_owned());
        assert_eq!(renamed.len(), 26);
        assert_eq!(
            family_inventory(&renamed),
            Err(LayoutFinding::Missing {
                count: 1,
                first: "edges"
            })
        );
    }

    #[test]
    fn family_inventory_reports_extra_families_by_count_only() {
        let mut one = names_without(&[]);
        one.push("extra".to_owned());
        assert_eq!(
            family_inventory(&one),
            Err(LayoutFinding::Extra { count: 1 })
        );

        let mut three = names_without(&[]);
        three.extend(["extra_a", "Nodes", "default2"].map(str::to_owned));
        assert_eq!(
            family_inventory(&three),
            Err(LayoutFinding::Extra { count: 3 })
        );
    }

    #[test]
    fn family_inventory_prefers_missing_over_extra() {
        let mut listed = names_without(&["label_index"]);
        listed.push("extra".to_owned());
        listed.push("another".to_owned());
        assert_eq!(
            family_inventory(&listed),
            Err(LayoutFinding::Missing {
                count: 1,
                first: "label_index"
            })
        );
    }

    #[test]
    fn default_family_finding_maps_rows_and_failures() {
        assert_eq!(default_family_finding(true), Ok(()));
        assert_eq!(
            default_family_finding(false),
            Err(LayoutFinding::ReservedNotEmpty { family: "default" })
        );
    }

    fn text_of(error: StorageError) -> String {
        match error {
            StorageError::Io(text) => text,
            other => panic!("expected an I/O error, found {other:?}"),
        }
    }

    fn names(directory: &Path) -> BTreeSet<String> {
        std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    fn open_at(path: &Path) -> NativeDb {
        open_native(path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).unwrap()
    }

    /// The engine writes the options it opened with into the store.
    #[test]
    fn a_store_is_opened_with_the_engine_log_limits() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let options = names(&dir.store())
            .into_iter()
            .find(|name| name.starts_with("OPTIONS-"))
            .unwrap();
        let options = std::fs::read_to_string(dir.store().join(options)).unwrap();
        for line in ["max_log_file_size=16777216", "keep_log_file_num=32"] {
            assert!(options.lines().any(|found| found.trim() == line), "{line}");
        }
    }

    /// An open removes the oldest engine logs past the count, and no file whose name does not
    /// start with `LOG`.
    #[test]
    fn an_open_removes_the_oldest_engine_logs_and_nothing_else() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let planted: Vec<String> = (10..50).map(|at| format!("LOG.old.{at}")).collect();
        let others = [
            "log.txt",
            "log.old.1",
            "MYLOG",
            "notes.LOG",
            "catalog",
            "a.old.1",
        ];
        for name in planted.iter().map(String::as_str).chain(others) {
            std::fs::write(dir.store().join(name), name).unwrap();
        }

        drop(open_at(&dir.store()));

        let found = names(&dir.store());
        let logs = found.iter().filter(|name| name.starts_with("LOG")).count();
        assert_eq!(logs, 32, "{found:?}");
        // The newest of the planted ones stay; the store's own, newer still, take the rest.
        assert!(found.contains("LOG.old.49"));
        assert!(!found.contains("LOG.old.10"));
        for name in others {
            let kept = std::fs::read(dir.store().join(name)).unwrap();
            assert_eq!(kept, name.as_bytes());
        }
    }

    #[test]
    fn create_reserved_builds_a_complete_store_at_a_missing_leaf() {
        let dir = ScratchDir::new();
        drop(
            create_reserved(
                &dir.store(),
                DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
                &default_resources(),
            )
            .unwrap(),
        );
        assert_eq!(
            listed(&dir.store()).into_iter().collect::<BTreeSet<_>>(),
            expected_with_default()
        );
    }

    #[test]
    fn create_reserved_refuses_an_empty_directory_that_is_already_there_and_leaves_it() {
        let dir = ScratchDir::new();
        std::fs::create_dir(dir.store()).unwrap();
        let before = tree_contents(dir.root());

        let error = create_reserved(
            &dir.store(),
            DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
            &default_resources(),
        )
        .err()
        .unwrap();
        assert_target_exists(
            &error,
            EngineIdentity::RocksDb,
            DatabaseTargetKind::Directory,
            RecordedEngine::NotRead,
        );
        assert!(dir.store().is_dir());
        assert_eq!(tree_contents(dir.root()), before);
        assert!(std::fs::read_dir(dir.store()).unwrap().next().is_none());
    }

    #[test]
    fn create_reserved_refuses_a_foreign_directory_and_a_file_and_leaves_them() {
        let dir = ScratchDir::new();
        let foreign = dir.root().join("foreign");
        std::fs::create_dir(&foreign).unwrap();
        std::fs::write(foreign.join("keep"), b"foreign bytes").unwrap();
        let file = dir.root().join("file");
        std::fs::write(&file, b"not a store").unwrap();
        let before = tree_contents(dir.root());

        for (path, kind) in [
            (&foreign, DatabaseTargetKind::Directory),
            (&file, DatabaseTargetKind::File),
        ] {
            let error =
                create_reserved(path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources())
                    .err()
                    .unwrap();
            assert_target_exists(
                &error,
                EngineIdentity::RocksDb,
                kind,
                RecordedEngine::NotRead,
            );
        }
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn a_failed_create_removes_its_own_empty_reservation_only() {
        let dir = ScratchDir::new();
        let blocker = dir.root().join("blocker");
        std::fs::write(&blocker, b"a file, not a directory").unwrap();

        let store = dir.root().join("empty-reservation");
        let failing = |_: &Path| {
            create_native(
                &blocker.join("child"),
                DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
                &default_resources(),
            )
        };
        assert!(create_reserved_with(&store, failing).is_err());
        assert!(!store.exists());

        let kept = dir.root().join("reservation-with-a-file");
        let failing = |path: &Path| {
            std::fs::write(path.join("foreign"), b"foreign bytes").unwrap();
            create_native(
                &blocker.join("child"),
                DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
                &default_resources(),
            )
        };
        assert!(create_reserved_with(&kept, failing).is_err());
        assert_eq!(
            std::fs::read(kept.join("foreign")).unwrap(),
            b"foreign bytes"
        );
        assert_eq!(std::fs::read_dir(&kept).unwrap().count(), 1);
        assert_eq!(std::fs::read(&blocker).unwrap(), b"a file, not a directory");
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_create_leaves_a_directory_that_replaced_its_reservation() {
        let dir = ScratchDir::new();
        let blocker = dir.root().join("blocker");
        std::fs::write(&blocker, b"a file, not a directory").unwrap();

        let store = dir.root().join("store");
        let moved = dir.root().join("moved-reservation");
        let replace_then_fail = |path: &Path| {
            std::fs::rename(path, &moved).unwrap();
            std::fs::create_dir(path).unwrap();
            create_native(
                &blocker.join("child"),
                DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
                &default_resources(),
            )
        };
        assert!(create_reserved_with(&store, replace_then_fail).is_err());
        assert!(store.is_dir(), "the replacement was removed");
        assert!(std::fs::read_dir(&store).unwrap().next().is_none());
        assert!(moved.is_dir(), "the original reservation was touched");

        let linked = dir.root().join("linked");
        let target = dir.root().join("link-target");
        std::fs::create_dir(&target).unwrap();
        let link_then_fail = |path: &Path| {
            std::fs::remove_dir(path).unwrap();
            std::os::unix::fs::symlink(&target, path).unwrap();
            create_native(
                &blocker.join("child"),
                DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
                &default_resources(),
            )
        };
        assert!(create_reserved_with(&linked, link_then_fail).is_err());
        assert!(std::fs::symlink_metadata(&linked).unwrap().is_symlink());
        assert!(target.is_dir());
    }

    #[test]
    fn a_failed_create_in_a_missing_parent_creates_no_directory() {
        let dir = ScratchDir::new();
        let store = dir.root().join("missing-parent").join("store");
        assert!(create_reserved(
            &store,
            DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
            &default_resources()
        )
        .is_err());
        assert!(!dir.root().join("missing-parent").exists());
    }

    #[test]
    fn strict_open_of_a_directory_that_is_gone_creates_nothing() {
        let dir = ScratchDir::new();
        let text = text_of(
            open_native(
                &dir.store(),
                DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
                &default_resources(),
            )
            .err()
            .unwrap(),
        );
        assert!(
            text.starts_with("database directory does not exist: "),
            "{text}"
        );
        assert!(!dir.store().exists());

        let file = dir.root().join("file");
        std::fs::write(&file, b"not a directory").unwrap();
        assert!(open_native(&file, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources()).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"not a directory");
    }
}
