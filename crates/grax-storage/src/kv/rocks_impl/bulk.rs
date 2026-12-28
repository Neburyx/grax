//! The engine calls of a bulk load: the marked store, sorted table files, their ingest, the
//! checks on what the engine then holds, and the drop of the marker.

use grax_core::CancellationToken;
use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use rocksdb::{
    DBRawIteratorWithThreadMode, IngestExternalFileOptions, Options, ReadOptions, SstFileWriter,
};

use super::{
    bound_family,
    definitions::{
        default_family_is_empty, has_filter, open_unfinished, NativeDb, StoreResources,
        UNFINISHED_FAMILY,
    },
    status::{engine_status, Site},
    RocksDatabaseOwner,
};
use crate::kv::latch::WriteLatch;
use crate::{
    kv::{
        family::CfId,
        lifecycle::OwnedFolder,
        owner::{DatabaseOwner, StoreOptions, WaitFailure},
    },
    StorageError,
};

/// The size at which a writer starts its next table file.
const TABLE_FILE_BYTES: u64 = 256 << 20;
/// A table file of a family with a filter also ends after this many rows: until the file is
/// finished, the engine holds eight bytes of each in memory for the filter.
#[doc(hidden)]
pub const BULK_FILTER_KEYS: u64 = 1 << 20;
/// The level an ingest into an empty family puts its files at.
const BOTTOM_LEVEL: i32 = 6;
/// The longest the close waits for the engine's background work.
const CLOSE_WAIT_MICROS: u64 = 3_600_000_000;

#[cfg(any(test, feature = "fault-injection"))]
type LogWatch = std::sync::Arc<dyn Fn(&str) + Send + Sync>;

/// What a test changes in how a bulk load drives the engine.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
#[derive(Clone, Default)]
pub struct BulkEngineSettings {
    /// Given every line of the engine's log, in place of the log file.
    pub log_watch: Option<LogWatch>,
    pub max_manifest_bytes: Option<usize>,
    pub table_file_bytes: Option<u64>,
}

/// The finished table files of one stretch of one family, in key order.
#[doc(hidden)]
pub struct FamilyPart {
    pub(crate) load: u128,
    pub(crate) family: CfId,
    files: Vec<PathBuf>,
    rows: u64,
    digest: u64,
    first: Vec<u8>,
    last: Vec<u8>,
}

/// Writes rows, given in strictly ascending key order, into table files of one family.
#[doc(hidden)]
pub struct FamilyWriter<'a> {
    part: FamilyPart,
    digest: DefaultHasher,
    open: Option<SstFileWriter<'a>>,
    options: &'a Options,
    work: &'a OwnedFolder,
    next_file: &'a AtomicU64,
    made: &'a Mutex<HashSet<PathBuf>>,
    file_bytes: u64,
    /// The rows one file takes, and those the open one has.
    file_rows: u64,
    open_rows: u64,
    latch: &'a WriteLatch,
}

impl FamilyWriter<'_> {
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let part = &mut self.part;
        if part.rows > 0 && key <= part.last.as_slice() {
            return Err(StorageError::InvalidArgument {
                reason: "rows are not in strictly ascending key order",
            });
        }
        let mut writer = match self.open.take() {
            Some(writer) => writer,
            None => {
                let number = self.next_file.fetch_add(1, Ordering::Relaxed);
                self.work.verify()?;
                let path = self.work.path().join(format!("{number:08}.sst"));
                // The engine would overwrite what is there.
                match std::fs::symlink_metadata(&path) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    _ => {
                        return Err(StorageError::Io(format!(
                            "table file name is taken: {}",
                            path.display()
                        )))
                    }
                }
                let mut made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
                made.insert(path.clone());
                drop(made);
                let writer = SstFileWriter::create(self.options);
                writer
                    .open(&path)
                    .map_err(|error| self.latch.engine_status(&error, Site::Write))?;
                part.files.push(path);
                writer
            }
        };
        writer
            .put(key, value)
            .map_err(|error| self.latch.engine_status(&error, Site::Write))?;
        if part.rows == 0 {
            part.first = key.to_vec();
        }
        part.last.clear();
        part.last.extend_from_slice(key);
        part.rows += 1;
        hash_row(&mut self.digest, key, value);
        self.open_rows += 1;
        if writer.file_size() >= self.file_bytes || self.open_rows >= self.file_rows {
            self.open_rows = 0;
            writer
                .finish()
                .map_err(|error| self.latch.engine_status(&error, Site::Write))?;
        } else {
            self.open = Some(writer);
        }
        Ok(())
    }

    /// Finishes the last table file, which syncs it.
    pub fn finish(mut self) -> Result<FamilyPart, StorageError> {
        if let Some(mut writer) = self.open.take() {
            writer
                .finish()
                .map_err(|error| self.latch.engine_status(&error, Site::Write))?;
        }
        self.part.digest = self.digest.finish();
        Ok(self.part)
    }
}

fn hash_row(digest: &mut DefaultHasher, key: &[u8], value: &[u8]) {
    for bytes in [key, value] {
        // A slice hashes with its length, so rows cannot run into each other.
        bytes.hash(digest);
    }
}

/// The rows a check reads between two looks at whether it is cancelled.
const CANCEL_EVERY: u64 = 4096;

/// The count and digest of the first `limit` rows, read where the engine holds them.
fn digest_rows<D: rocksdb::DBAccess>(
    rows: &mut DBRawIteratorWithThreadMode<'_, D>,
    limit: u64,
    cancel: Option<&CancellationToken>,
    latch: &WriteLatch,
    each: &mut dyn FnMut(&[u8], &[u8]),
) -> Result<(u64, u64), StorageError> {
    let mut digest = DefaultHasher::new();
    let mut count = 0;
    rows.seek_to_first();
    while count < limit {
        if count % CANCEL_EVERY == 0 && cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(StorageError::Cancelled);
        }
        let Some((key, value)) = rows.item() else {
            break;
        };
        hash_row(&mut digest, key, value);
        each(key, value);
        count += 1;
        rows.next();
    }
    // An iterator that failed looks like one that has ended.
    rows.status()
        .map_err(|error| latch.engine_status(&error, Site::Read))?;
    Ok((count, digest.finish()))
}

/// Whether the pinned engine gives a file of its folder this name.
pub(crate) fn engine_file_name(name: &str) -> bool {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    let after = |prefix: &str| name.strip_prefix(prefix);
    matches!(name, "CURRENT" | "IDENTITY" | "LOCK" | "LOG")
        || ["LOG.old.", "MANIFEST-", "OPTIONS-"]
            .into_iter()
            .any(|prefix| after(prefix).is_some_and(digits))
        || after("OPTIONS-")
            .and_then(|rest| rest.strip_suffix(".dbtmp"))
            .is_some_and(digits)
        || name
            .split_once('.')
            .is_some_and(|(number, kind)| digits(number) && matches!(kind, "sst" | "log" | "dbtmp"))
}

fn mismatch(what: &str) -> StorageError {
    StorageError::Corrupt(format!("{what}: not what the load wrote"))
}

/// A range of one family's keys, and what was written there.
struct Stretch {
    family: CfId,
    /// The rows and digest of the part that should be all the range holds; `meta` has none.
    written: Option<(u64, u64)>,
    /// The first key of the part, unless the range starts with the family.
    from: Option<Vec<u8>>,
    /// The first key of the next part.
    to: Option<Vec<u8>>,
}

/// Every family cut at the first keys of its parts, which are in key order.
fn stretches(parts: &[FamilyPart]) -> Vec<Stretch> {
    let empty = (0, DefaultHasher::new().finish());
    let mut all = Vec::new();
    for family in CfId::ALL {
        let mut own = parts
            .iter()
            .filter(|part| part.family == family && part.rows > 0)
            .peekable();
        let mut from = None;
        loop {
            let part = own.next();
            let to = own.peek().map(|next| next.first.clone());
            let written = match part {
                Some(part) => Some((part.rows, part.digest)),
                None => (family != CfId::Meta).then_some(empty),
            };
            all.push(Stretch {
                family,
                written,
                from,
                to: to.clone(),
            });
            if to.is_none() {
                break;
            }
            from = to;
        }
    }
    all
}

/// Reads one range and compares it with what was written there.
fn verify_stretch(
    owner: &RocksDatabaseOwner,
    stretch: &Stretch,
    cancel: &CancellationToken,
    row: &mut dyn FnMut(&[u8], &[u8]),
) -> Result<(), StorageError> {
    let handle = bound_family(&owner.inner, stretch.family)?;
    let mut options = ReadOptions::default();
    options.fill_cache(false);
    options.set_total_order_seek(true);
    if let Some(from) = &stretch.from {
        options.set_iterate_lower_bound(from.clone());
    }
    if let Some(to) = &stretch.to {
        options.set_iterate_upper_bound(to.clone());
    }
    let mut rows = owner.inner.raw_iterator_cf_opt(&handle, options);
    let seen = digest_rows(&mut rows, u64::MAX, Some(cancel), &owner.latch, row)?;
    if stretch.written.is_some_and(|written| written != seen) {
        return Err(mismatch(stretch.family.descriptor().name));
    }
    Ok(())
}

/// Ends the handing out of jobs when the thread that holds it panics.
struct StopOnPanic<'a>(&'a AtomicBool);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::Relaxed);
        }
    }
}

/// Hands `jobs` out to up to `threads` threads and returns what each thread made of its own. After
/// a failure no new job is begun except by a thread that was just taking one. Every thread has
/// ended on return, and a panic of any of them comes before an error.
fn spread<J: Send + Sync + 'static, T: Default + Send + 'static>(
    jobs: Vec<J>,
    threads: usize,
    work: impl Fn(&J, &mut T) -> Result<(), StorageError> + Send + Sync + 'static,
) -> std::thread::Result<Result<Vec<T>, StorageError>> {
    let threads = threads.min(jobs.len());
    let shared = Arc::new((jobs, AtomicUsize::new(0), AtomicBool::new(false), work));
    let mut started = Vec::with_capacity(threads);
    let mut unstarted = None;
    for _ in 0..threads {
        let held = Arc::clone(&shared);
        let run = move || -> Result<T, StorageError> {
            let (jobs, next, stop, work) = &*held;
            let _stop = StopOnPanic(stop);
            let mut made = T::default();
            while !stop.load(Ordering::Relaxed) {
                let Some(job) = jobs.get(next.fetch_add(1, Ordering::Relaxed)) else {
                    break;
                };
                work(job, &mut made).inspect_err(|_| stop.store(true, Ordering::Relaxed))?;
            }
            Ok(made)
        };
        match std::thread::Builder::new()
            .name("grax-bulk-verify".to_owned())
            .spawn(run)
        {
            Ok(thread) => started.push(thread),
            Err(error) => {
                shared.2.store(true, Ordering::Relaxed);
                unstarted = Some(StorageError::Io(format!("a verifying thread: {error}")));
                break;
            }
        }
    }
    let ended: Vec<_> = started.into_iter().map(|thread| thread.join()).collect();
    let ended: std::thread::Result<Vec<_>> = ended.into_iter().collect();
    ended.map(|ended| match unstarted {
        Some(error) => Err(error),
        None => ended.into_iter().collect(),
    })
}

/// The store being loaded: the engine handle while it is open, and what every open of it shares.
pub(crate) struct RocksBulkStore {
    path: PathBuf,
    resources: StoreResources,
    wal_flush_trigger_bytes: u64,
    /// The options of each family, in the order of the families.
    options: Vec<Options>,
    owner: Option<RocksDatabaseOwner>,
    next_file: AtomicU64,
    /// Every table file a writer of this load has started.
    made: Mutex<HashSet<PathBuf>>,
    #[cfg(any(test, feature = "fault-injection"))]
    settings: BulkEngineSettings,
}

impl RocksBulkStore {
    /// `path` is an empty directory reserved by the caller.
    pub(crate) fn new(path: &Path, options: &StoreOptions) -> Self {
        let resources = StoreResources::new(options);
        Self {
            path: path.to_path_buf(),
            options: CfId::ALL
                .map(|family| resources.family_options(Some(family)))
                .into(),
            resources,
            wal_flush_trigger_bytes: options.wal_flush_trigger_bytes,
            owner: None,
            next_file: AtomicU64::new(0),
            made: Mutex::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            settings: BulkEngineSettings::default(),
        }
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn set_test_settings(&mut self, settings: BulkEngineSettings) {
        self.settings = settings;
    }

    pub(crate) fn create(&mut self) -> Result<(), StorageError> {
        let native = self
            .open_native(true)
            .map_err(|error| engine_status(&error, Site::Create(&self.path)))?;
        self.hold(native);
        Ok(())
    }

    pub(crate) fn reopen(&mut self) -> Result<(), StorageError> {
        let native = self
            .open_native(false)
            .map_err(|error| engine_status(&error, Site::OpenReplay(&self.path)))?;
        self.hold(native);
        Ok(())
    }

    fn open_native(&self, create: bool) -> Result<NativeDb, rocksdb::Error> {
        open_unfinished(
            &self.path,
            self.wal_flush_trigger_bytes,
            &self.resources,
            create,
            |options| self.adjust(options),
        )
    }

    #[cfg(not(any(test, feature = "fault-injection")))]
    fn adjust(&self, _options: &mut Options) {}

    #[cfg(any(test, feature = "fault-injection"))]
    fn adjust(&self, options: &mut Options) {
        if let Some(watch) = self.settings.log_watch.clone() {
            options.set_info_logger(rocksdb::InfoLogger::new_callback_logger(
                rocksdb::LogLevel::Info,
                move |_, line| watch(line),
            ));
        }
        if let Some(bytes) = self.settings.max_manifest_bytes {
            options.set_max_manifest_file_size(bytes);
        }
    }

    fn hold(&mut self, native: NativeDb) {
        self.owner = Some(RocksDatabaseOwner::from_native(
            native,
            self.resources.clone(),
        ));
    }

    pub(crate) fn owner(&self) -> Result<&RocksDatabaseOwner, StorageError> {
        self.owner
            .as_ref()
            .ok_or_else(|| StorageError::Io("the loaded store is not open".to_owned()))
    }

    pub(crate) fn writer<'a>(
        &'a self,
        family: CfId,
        load: u128,
        work: &'a OwnedFolder,
    ) -> Result<FamilyWriter<'a>, StorageError> {
        let latch = &self.owner()?.latch;
        #[cfg(not(any(test, feature = "fault-injection")))]
        let file_bytes = TABLE_FILE_BYTES;
        #[cfg(any(test, feature = "fault-injection"))]
        let file_bytes = self.settings.table_file_bytes.unwrap_or(TABLE_FILE_BYTES);
        Ok(FamilyWriter {
            part: FamilyPart {
                load,
                family,
                files: Vec::new(),
                rows: 0,
                digest: 0,
                first: Vec::new(),
                last: Vec::new(),
            },
            digest: DefaultHasher::new(),
            open: None,
            options: &self.options[family as usize],
            work,
            next_file: &self.next_file,
            made: &self.made,
            file_bytes,
            file_rows: match has_filter(family) {
                true => BULK_FILTER_KEYS,
                false => u64::MAX,
            },
            open_rows: 0,
            latch,
        })
    }

    /// Refuses parts of another load, parts of one family whose keys overlap or go back, and
    /// parts that leave out a table file the load has started.
    pub(crate) fn check_parts(&self, load: u128, parts: &[FamilyPart]) -> Result<(), StorageError> {
        let mut last: [Option<&[u8]>; CfId::ALL.len()] = [None; CfId::ALL.len()];
        for part in parts {
            if part.load != load {
                return Err(StorageError::InvalidArgument {
                    reason: "a part of another load",
                });
            }
            if part.rows == 0 {
                continue;
            }
            let previous = &mut last[part.family as usize];
            if previous.is_some_and(|previous| part.first.as_slice() <= previous) {
                return Err(StorageError::InvalidArgument {
                    reason: "parts of a family overlap or are out of order",
                });
            }
            *previous = Some(&part.last);
        }
        let given: HashSet<&PathBuf> = parts.iter().flat_map(|part| &part.files).collect();
        let made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
        if made.iter().any(|path| !given.contains(path)) {
            return Err(StorageError::InvalidArgument {
                reason: "a table file of this load is in no part",
            });
        }
        Ok(())
    }

    /// The table files the writers have started, to remove what is left of them.
    pub(crate) fn made_files(&self) -> Vec<PathBuf> {
        let made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
        made.iter().cloned().collect()
    }

    /// Moves every table file of `family` into the store, in one ingest.
    pub(crate) fn ingest(
        &self,
        family: CfId,
        parts: &[FamilyPart],
        work: &OwnedFolder,
    ) -> Result<(), StorageError> {
        let files: Vec<&PathBuf> = parts
            .iter()
            .filter(|part| part.family == family)
            .flat_map(|part| &part.files)
            .collect();
        if files.is_empty() {
            return Ok(());
        }
        let owner = self.owner()?;
        let mut options = IngestExternalFileOptions::default();
        options.set_move_files(true);
        options.set_allow_global_seqno(false);
        options.set_allow_blocking_flush(false);
        work.verify()?;
        owner
            .inner
            .ingest_external_file_cf_opts(
                &bound_family(&owner.inner, family)?,
                &options,
                files.clone(),
            )
            .map_err(|error| owner.latch.engine_status(&error, Site::Write))?;
        // The engine took the files: what later has one of these names is not the load's.
        let mut made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
        for file in &files {
            made.remove(*file);
        }
        Ok(())
    }

    /// Reads every row of every family once, on several threads, and hands each to `row` with
    /// the tally of its thread. A family with parts must hold them, byte for byte, and nothing
    /// else; `meta` has none and is left to `row`; any other family must be empty. `default` and
    /// the marker must be empty, and every ingested file must sit in the bottom level.
    pub(crate) fn verify<T: Default + Send + 'static>(
        &mut self,
        parts: &[FamilyPart],
        cancel: &CancellationToken,
        row: impl Fn(CfId, &mut T, &[u8], &[u8]) + Send + Sync + 'static,
    ) -> Result<Vec<T>, StorageError> {
        let tallies = self.read_stretches(stretches(parts), cancel.clone(), row)?;
        let owner = self.owner()?;
        let db = &owner.inner;
        let marker = db
            .cf_handle(UNFINISHED_FAMILY)
            .ok_or_else(|| mismatch(UNFINISHED_FAMILY))?;
        let mut marked = db.raw_iterator_cf(&marker);
        let unused_empty = default_family_is_empty(db)
            .map_err(|error| owner.latch.engine_status(&error, Site::Read))?;
        if !unused_empty || digest_rows(&mut marked, 1, None, &owner.latch, &mut |_, _| {})?.0 != 0
        {
            return Err(mismatch("a family that must be empty"));
        }
        let files = db
            .live_files()
            .map_err(|error| owner.latch.engine_status(&error, Site::Measure))?;
        let meta_name = CfId::Meta.descriptor().name;
        if files
            .iter()
            .any(|file| file.column_family_name != meta_name && file.level != BOTTOM_LEVEL)
        {
            return Err(mismatch("a table file above the bottom level"));
        }
        Ok(tallies)
    }

    /// Reads the ranges on several threads. They share the engine handle, which the store has
    /// again once every one of them has ended.
    fn read_stretches<T: Default + Send + 'static>(
        &mut self,
        stretches: Vec<Stretch>,
        cancel: CancellationToken,
        row: impl Fn(CfId, &mut T, &[u8], &[u8]) + Send + Sync + 'static,
    ) -> Result<Vec<T>, StorageError> {
        let owner = self
            .owner
            .take()
            .ok_or_else(|| StorageError::Io("the loaded store is not open".to_owned()))?;
        let owner = Arc::new(owner);
        let held = Arc::clone(&owner);
        let threads = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        let ended = spread(stretches, threads, move |stretch, tally: &mut T| {
            verify_stretch(&held, stretch, &cancel, &mut |key, value| {
                row(stretch.family, tally, key, value)
            })
        });
        self.owner = Arc::into_inner(owner);
        ended.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    /// Drops the marker, which makes the store one a normal open takes. An error does not mean
    /// that the drop did not happen.
    pub(crate) fn drop_marker(&self) -> Result<(), StorageError> {
        let owner = self.owner()?;
        owner
            .inner
            .drop_cf(UNFINISHED_FAMILY)
            .map_err(|error| owner.latch.engine_status(&error, Site::Write))
    }

    /// Syncs the log, flushes, waits, and releases the engine, which stays held after an error or
    /// a failed background job. A store that is not open stays so.
    pub(crate) fn close(&mut self) -> Result<(), StorageError> {
        let owner = self.owner()?;
        owner.sync_log()?;
        owner.request_flush()?;
        owner
            .wait_background(CLOSE_WAIT_MICROS)
            .map_err(|failure| match failure {
                WaitFailure::TimedOut => {
                    StorageError::Io("the engine's background work did not end".to_owned())
                }
                WaitFailure::Other(error) => error,
            })?;
        // A job that failed and recovered is counted only until the engine is released.
        if owner.storage_health().background_errors != Some(0) {
            return Err(StorageError::Io(
                "a background job of the engine failed, or their count cannot be read".to_owned(),
            ));
        }
        self.owner = None;
        Ok(())
    }

    /// Releases the engine without a flush, for a load that is given up.
    pub(crate) fn release(&mut self) {
        self.owner = None;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    use super::*;

    fn failed() -> StorageError {
        StorageError::Io("a job".to_owned())
    }

    #[test]
    fn no_job_is_handed_out_after_a_failure() {
        let done = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&done);
        let ended = spread((0..1000).collect(), 4, move |&job: &u32, _: &mut ()| {
            count.fetch_add(1, Ordering::Relaxed);
            if job == 0 {
                return Err(failed());
            }
            std::thread::sleep(Duration::from_millis(5));
            Ok(())
        });
        assert!(ended.unwrap().is_err());
        assert!(done.load(Ordering::Relaxed) < 1000);
    }

    #[test]
    fn a_panic_comes_before_an_error() {
        // Both jobs are under way before either ends.
        let both = (Mutex::new(0), Condvar::new());
        let ended = spread(vec![0, 1], 2, move |&job: &u32, _: &mut ()| {
            let (begun, another) = &both;
            let mut begun = begun.lock().unwrap();
            *begun += 1;
            another.notify_all();
            let wait = another.wait_timeout_while(begun, Duration::from_secs(20), |n| *n < 2);
            drop(wait.unwrap().0);
            assert!(job == 0, "a panic");
            Err(failed())
        });
        assert!(ended.is_err());
    }
}
