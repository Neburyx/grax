//! The engine calls of a bulk load: the marked store, sorted table files, their ingest, the
//! checks on what the engine then holds, and the drop of the marker.

use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use rocksdb::{IngestExternalFileOptions, IteratorMode, Options, SstFileWriter};

use super::{
    bound_family,
    definitions::{
        default_family_is_empty, open_unfinished, NativeDb, StoreResources, UNFINISHED_FAMILY,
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
    made: &'a Mutex<Vec<PathBuf>>,
    file_bytes: u64,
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
                made.push(path.clone());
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
        if writer.file_size() >= self.file_bytes {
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

/// The count and digest of the next `limit` rows.
fn digest_rows<K: AsRef<[u8]>, V: AsRef<[u8]>>(
    rows: &mut impl Iterator<Item = Result<(K, V), rocksdb::Error>>,
    limit: u64,
    latch: &WriteLatch,
) -> Result<(u64, u64), StorageError> {
    let mut digest = DefaultHasher::new();
    let mut count = 0;
    while count < limit {
        let Some(row) = rows.next() else { break };
        let (key, value) = row.map_err(|error| latch.engine_status(&error, Site::Read))?;
        hash_row(&mut digest, key.as_ref(), value.as_ref());
        count += 1;
    }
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
    made: Mutex<Vec<PathBuf>>,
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
        made.clone()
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
        made.retain(|path| !files.contains(&path));
        Ok(())
    }

    /// The count and digest of every row of `family` as the engine reads it now.
    pub(crate) fn family_digest(&self, family: CfId) -> Result<(u64, u64), StorageError> {
        let owner = self.owner()?;
        let handle = bound_family(&owner.inner, family)?;
        let mut rows = owner.inner.iterator_cf(&handle, IteratorMode::Start);
        digest_rows(&mut rows, u64::MAX, &owner.latch)
    }

    /// Checks every family against what was written: its parts in order, or for `meta` the digest
    /// taken after its commit. `default` and the marker must be empty, and every ingested file
    /// must sit in the bottom level.
    pub(crate) fn verify(
        &self,
        parts: &[FamilyPart],
        meta: (u64, u64),
    ) -> Result<(), StorageError> {
        let owner = self.owner()?;
        let db = &owner.inner;
        for family in CfId::ALL {
            let name = family.descriptor().name;
            if family == CfId::Meta {
                if self.family_digest(family)? != meta {
                    return Err(mismatch(name));
                }
                continue;
            }
            let handle = bound_family(db, family)?;
            let mut rows = db.iterator_cf(&handle, IteratorMode::Start);
            for part in parts.iter().filter(|part| part.family == family) {
                if digest_rows(&mut rows, part.rows, &owner.latch)? != (part.rows, part.digest) {
                    return Err(mismatch(name));
                }
            }
            if digest_rows(&mut rows, 1, &owner.latch)?.0 != 0 {
                return Err(mismatch(name));
            }
        }
        let marker = db
            .cf_handle(UNFINISHED_FAMILY)
            .ok_or_else(|| mismatch(UNFINISHED_FAMILY))?;
        let mut marked = db.iterator_cf(&marker, IteratorMode::Start);
        let unused_empty = default_family_is_empty(db)
            .map_err(|error| owner.latch.engine_status(&error, Site::Read))?;
        if !unused_empty || digest_rows(&mut marked, 1, &owner.latch)?.0 != 0 {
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
        Ok(())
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
