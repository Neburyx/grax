//! A bulk load into a new database. Rows go into sorted table files which the engine takes over
//! whole; until the last step the store carries a marker that keeps every open from accepting it.

mod check;
mod rows;

pub use rows::{
    largest_edge_record_bytes, AdjacencyGroup, AdjacencyWriter, BulkIndex, BulkRows, DegreeWriter,
    EdgeWriter, IndexWriter, LabelIndexWriter, LoopWriter, NodeWriter, PairWriter, RowsHandle,
    Stretch,
};

use check::{Check, Tally};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use grax_core::{CancellationToken, DatabaseId, LabelId, PropKeyId};

use crate::db::{random_u128, resolve_for_create, store_options, write_fresh_meta};
#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::FamilyWriter;
use crate::kv::{
    engine_file_name,
    family::CfId,
    lifecycle::{
        flush_parent, DatabaseLifecycle, FolderNow, OwnedFolder, SelectedDatabaseLifecycle,
    },
    owner::{InitializationSession, SelectedInitializationSession},
    FamilyPart, SelectedBulkStore,
};
use crate::lock::{DatabaseAdmission, PathLock};
use crate::{MemoryConfig, RecoveryConfig, StorageError};

/// The `meta` counters of the loaded database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BulkCounters {
    pub next_node: u64,
    pub next_edge: u64,
    pub next_label: u64,
    pub next_reltype: u64,
    pub next_propkey: u64,
    pub next_index: u64,
    pub next_index_job: u64,
    pub node_count: u64,
    pub edge_count: u64,
    pub edges_created: u64,
}

#[derive(Debug, Default)]
pub struct BulkReport {
    /// The work folder, if it is still the load's, or cannot be checked, and could not be removed
    /// after the database was complete.
    pub work_folder_left: Option<PathBuf>,
}

/// Why a load was given up, and the folders it could not remove.
#[derive(Debug)]
pub struct BulkFailure {
    pub error: StorageError,
    /// What stays of the load, each with why. Those have to be deleted by hand.
    pub left: Vec<String>,
}

impl std::fmt::Display for BulkFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)?;
        self.left.iter().try_for_each(|left| write!(f, "; {left}"))
    }
}

impl std::error::Error for BulkFailure {}

impl From<BulkFailure> for StorageError {
    fn from(failure: BulkFailure) -> Self {
        match failure.left.is_empty() {
            true => failure.error,
            false => StorageError::Io(failure.to_string()),
        }
    }
}

/// The places of a load where a test may act, or fail the load.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BulkStep {
    BeforeReserve,
    Reserved,
    Created,
    WorkFolderMade,
    BeforeIngest,
    FamilyIngested,
    BeforeMeta,
    AfterMeta,
    BeforeClose,
    AfterClose,
    BeforeVerify,
    AfterVerify,
    BeforeDrop,
    AfterDrop,
    BeforeFinalClose,
    AfterFinalClose,
}

#[cfg(any(test, feature = "fault-injection"))]
impl BulkStep {
    /// Every step, in the order a load reaches them.
    pub const ALL: [Self; 16] = [
        Self::BeforeReserve,
        Self::Reserved,
        Self::Created,
        Self::WorkFolderMade,
        Self::BeforeIngest,
        Self::FamilyIngested,
        Self::BeforeMeta,
        Self::AfterMeta,
        Self::BeforeClose,
        Self::AfterClose,
        Self::BeforeVerify,
        Self::AfterVerify,
        Self::BeforeDrop,
        Self::AfterDrop,
        Self::BeforeFinalClose,
        Self::AfterFinalClose,
    ];
}

/// Called with each step and the database folder.
pub type BulkHook = Box<dyn FnMut(BulkStep, &Path) -> Result<(), StorageError>>;

/// A load into a database that does not exist yet. Dropped before [`BulkLoad::finish`] reaches
/// the removal of the marker, it removes the folders it made, as long as they are still those.
/// While a `RowsHandle` is held it removes nothing: the folders then stay for good.
pub struct BulkLoad {
    /// Each `RowsHandle` shares this, the work folder and the path lock.
    store: Arc<SelectedBulkStore>,
    id: u128,
    folder: Option<OwnedFolder>,
    work: Option<Arc<OwnedFolder>>,
    /// Set by a `RowsHandle` that was dropped before it was finished.
    broken: Arc<AtomicBool>,
    path: PathBuf,
    hook: Option<BulkHook>,
    #[cfg(any(test, feature = "fault-injection"))]
    after_given_up: Option<Box<dyn FnOnce()>>,
    /// Set once the marker may be gone: from then on the database folder is never removed.
    publishing: bool,
    /// Set while the engine is released and may not be opened again: the database folder is then
    /// left where it is.
    unheld: bool,
    /// Held to the end, after the engine is released.
    path_lock: Arc<PathLock>,
    /// Looked at while the load is being published, until the marker goes.
    cancel: CancellationToken,
    /// Set once the marker is gone, for whoever waits on another thread.
    published: Arc<AtomicBool>,
}

/// The folder a load into `database` keeps its work files in.
#[doc(hidden)]
pub fn bulk_work_folder(database: &Path) -> PathBuf {
    let mut work = database.as_os_str().to_owned();
    work.push(".import-tmp");
    PathBuf::from(work)
}

impl BulkLoad {
    /// Claims `path`, which must not exist, and makes the marked store and the work folder
    /// `<path>.import-tmp`.
    pub fn begin(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::begin_hooked(path.as_ref(), None, |_| {})
    }

    /// Has `flag` set when the database is published.
    #[doc(hidden)]
    pub fn publishes_to(&mut self, flag: Arc<AtomicBool>) {
        self.published = flag;
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn begin_for_test(
        path: impl AsRef<Path>,
        hook: BulkHook,
        settings: crate::kv::BulkEngineSettings,
    ) -> Result<Self, StorageError> {
        Self::begin_hooked(path.as_ref(), Some(hook), |store| {
            store.set_test_settings(settings)
        })
    }

    fn begin_hooked(
        path: &Path,
        mut hook: Option<BulkHook>,
        prepare: impl FnOnce(&mut SelectedBulkStore),
    ) -> Result<Self, StorageError> {
        let options = store_options(&MemoryConfig::default(), &RecoveryConfig::default())?;
        let admission = DatabaseAdmission::acquire(resolve_for_create(path)?)?;
        SelectedDatabaseLifecycle::validate_create(admission.target())?;
        let path = admission.target().lock_identity().to_path_buf();
        let id = random_u128()?;
        at(&mut hook, BulkStep::BeforeReserve, &path)?;
        let folder = OwnedFolder::create(&path)?;
        let mut store = SelectedBulkStore::new(folder.path(), &options);
        prepare(&mut store);
        let mut load = Self {
            store: Arc::new(store),
            id,
            folder: Some(folder),
            work: None,
            broken: Arc::default(),
            path,
            hook,
            #[cfg(any(test, feature = "fault-injection"))]
            after_given_up: None,
            publishing: false,
            published: Arc::default(),
            unheld: false,
            path_lock: Arc::new(admission.into_path_lock()),
            cancel: CancellationToken::new(),
        };
        match load.prepare_folders() {
            Ok(()) => Ok(load),
            Err(error) => Err(load.failed(error)),
        }
    }

    fn prepare_folders(&mut self) -> Result<(), StorageError> {
        flush_parent(&self.path)?;
        self.at(BulkStep::Reserved)?;
        self.verify_folder()?;
        self.store_mut()?.create()?;
        self.at(BulkStep::Created)?;
        let work = bulk_work_folder(&self.path);
        self.work = Some(Arc::new(OwnedFolder::create(&work)?));
        self.at(BulkStep::WorkFolderMade)
    }

    /// A writer for one stretch of `family`'s keys. Writers may run on different threads.
    #[cfg(any(test, feature = "fault-injection"))]
    fn writer(&self, family: CfId) -> Result<FamilyWriter<'_>, StorageError> {
        if family == CfId::Meta {
            return Err(StorageError::InvalidArgument {
                reason: "meta is written from the counters",
            });
        }
        self.store.writer(family, self.id, self.work_folder()?)
    }

    fn work_folder(&self) -> Result<&OwnedFolder, StorageError> {
        let work = self.work.as_deref();
        work.ok_or_else(|| StorageError::Io("no work folder".to_owned()))
    }

    /// The engine, to open or close it: only while no `RowsHandle` shares it.
    fn store_mut(&mut self) -> Result<&mut SelectedBulkStore, StorageError> {
        Arc::get_mut(&mut self.store).ok_or_else(|| {
            StorageError::Io("the load cannot go on while a row handle is held".to_owned())
        })
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn writer_for_test(&self, family: &str) -> Result<FamilyWriter<'_>, StorageError> {
        let found = CfId::ALL
            .into_iter()
            .find(|id| id.descriptor().name == family)
            .ok_or(StorageError::InvalidArgument {
                reason: "no such family",
            })?;
        self.writer(found)
    }

    /// Takes the parts into the store, writes `meta`, verifies everything after a reopen and
    /// removes the marker. The parts of one family must be given in key order.
    pub fn finish(
        self,
        parts: Vec<FamilyPart>,
        counters: BulkCounters,
    ) -> Result<BulkReport, StorageError> {
        self.finish_indexed(parts, counters, Vec::new())
    }

    /// As [`BulkLoad::finish`], for a load whose index rows are those of `indexes`.
    #[doc(hidden)]
    pub fn finish_indexed(
        mut self,
        parts: Vec<FamilyPart>,
        counters: BulkCounters,
        indexes: Vec<(LabelId, PropKeyId)>,
    ) -> Result<BulkReport, StorageError> {
        match self.publish(&parts, &counters, indexes) {
            Ok(report) => Ok(report),
            Err(error) => Err(self.failed(error)),
        }
    }

    fn publish(
        &mut self,
        parts: &[FamilyPart],
        counters: &BulkCounters,
        indexes: Vec<(LabelId, PropKeyId)>,
    ) -> Result<BulkReport, StorageError> {
        self.store_mut()?;
        if self.broken.load(Ordering::Relaxed) {
            return Err(StorageError::Io(
                "a row handle was not finished: the load can only be given up".to_owned(),
            ));
        }
        self.store.check_parts(self.id, parts)?;
        self.at(BulkStep::BeforeIngest)?;
        for family in CfId::ALL {
            if parts.iter().any(|part| part.family == family) {
                self.check_cancel()?;
                self.store.ingest(family, parts, self.work_folder()?)?;
                self.at(BulkStep::FamilyIngested)?;
            }
        }
        self.at(BulkStep::BeforeMeta)?;
        self.check_cancel()?;
        let session = SelectedInitializationSession::begin(self.store.owner()?)?;
        let uuid = DatabaseId(random_u128()?);
        write_fresh_meta(&session, uuid, 1, counters)?;
        session.commit()?;
        self.at(BulkStep::AfterMeta)?;
        self.at(BulkStep::BeforeClose)?;
        self.store_mut()?.close()?;
        self.unheld = true;
        self.at(BulkStep::AfterClose)?;
        self.verify_folder()?;
        self.store_mut()?.reopen()?;
        self.unheld = false;
        self.at(BulkStep::BeforeVerify)?;
        let check = Arc::new(Check::new(*counters, uuid, indexes));
        let rows = Arc::clone(&check);
        let cancel = self.cancel.clone();
        let tallies = self.store_mut()?.verify(
            parts,
            &cancel,
            move |family, tally: &mut Tally, key, value| rows.row(family, tally, key, value),
        )?;
        check.finish(tallies)?;
        self.at(BulkStep::AfterVerify)?;
        self.at(BulkStep::BeforeDrop)?;
        self.verify_folder()?;
        // The last look: once the marker may be gone, the load is finished.
        self.check_cancel()?;
        self.publishing = true;
        self.store.drop_marker()?;
        self.published.store(true, Ordering::SeqCst);
        self.at(BulkStep::AfterDrop)?;
        self.at(BulkStep::BeforeFinalClose)?;
        self.store_mut()?.close()?;
        self.at(BulkStep::AfterFinalClose)?;
        self.verify_folder()?;
        let work_folder_left = self
            .work
            .take()
            .filter(|work| work.remove_with(&self.store.made_files()).is_err())
            .filter(|work| work.now() != FolderNow::Replaced)
            .map(|work| work.path().to_path_buf());
        Ok(BulkReport { work_folder_left })
    }

    /// Runs `then` once a failed load has settled what stays, before it is dropped.
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn after_given_up_for_test(&mut self, then: Box<dyn FnOnce()>) {
        self.after_given_up = Some(then);
    }

    fn check_cancel(&self) -> Result<(), StorageError> {
        match self.cancel.is_cancelled() {
            true => Err(StorageError::Cancelled),
            false => Ok(()),
        }
    }

    /// Gives the load up and returns what of it could not be removed. A load that is only
    /// dropped removes the same, and says nothing.
    pub fn give_up(mut self) -> Vec<String> {
        self.abandon()
    }

    fn verify_folder(&self) -> Result<(), StorageError> {
        self.folder.as_ref().map_or(Ok(()), OwnedFolder::verify)
    }

    /// Gives the load up: says what is left, and before publication removes what it owns.
    fn failed(&mut self, error: StorageError) -> StorageError {
        self.settle(error).into()
    }

    fn settle(&mut self, error: StorageError) -> BulkFailure {
        if self.publishing {
            let path = self.path.display();
            let now = self
                .folder
                .as_ref()
                .map_or(FolderNow::Ours, OwnedFolder::now);
            let work = self.work.as_ref();
            let work = work.map_or_else(String::new, |work| format!("; {}", said(work)));
            let error = format!("{error}{work}");
            let complete = self.published.load(Ordering::SeqCst);
            let error = StorageError::Io(match now {
                FolderNow::Ours if complete => {
                    format!("the database {path} is complete, but the load did not end well: {error}")
                }
                FolderNow::Ours => format!(
                    "the load failed while publishing {path}: open it; if it opens, it is complete: \
                     {error}"
                ),
                FolderNow::Replaced => format!(
                    "the load failed while publishing: {path} no longer holds what was loaded: \
                     {error}"
                ),
                FolderNow::Unknown => format!(
                    "the load failed while publishing: {path} could not be checked: {error}"
                ),
            });
            let left = Vec::new();
            return BulkFailure { error, left };
        }
        let left = self.abandon();
        #[cfg(any(test, feature = "fault-injection"))]
        if let Some(then) = self.after_given_up.take() {
            then();
        }
        BulkFailure { error, left }
    }

    /// Releases the engine, removes the work folder's table files, and removes the folders that can
    /// still be verified; returns those left. While a `RowsHandle` is held, all stay.
    fn abandon(&mut self) -> Vec<String> {
        match Arc::get_mut(&mut self.store) {
            Some(store) => store.release(),
            None => {
                // Let go of them: what was said to stay is not removed by a later drop.
                let (work, folder) = (self.work.take(), self.folder.take());
                let folders = [work.as_deref(), folder.as_ref()];
                return folders.into_iter().flatten().map(said).collect();
            }
        }
        let work = self.work.take();
        let work = work.filter(|work| work.remove_with(&self.store.made_files()).is_err());
        let folder = self.folder.take();
        let folder =
            folder.filter(|folder| self.unheld || folder.remove(engine_file_name).is_err());
        let folders = [work.as_deref(), folder.as_ref()];
        folders.into_iter().flatten().map(said).collect()
    }

    fn at(&mut self, step: BulkStep) -> Result<(), StorageError> {
        at(&mut self.hook, step, &self.path)
    }
}

/// A folder that stays, in the words a failure names it with.
fn said(folder: &OwnedFolder) -> String {
    let says = match folder.now() {
        FolderNow::Ours => "left in place",
        FolderNow::Replaced => "no longer ours",
        FolderNow::Unknown => "could not be checked",
    };
    format!("{says}: {}", folder.path().display())
}

fn at(hook: &mut Option<BulkHook>, step: BulkStep, path: &Path) -> Result<(), StorageError> {
    hook.as_mut().map_or(Ok(()), |hook| hook(step, path))
}

impl Drop for BulkLoad {
    fn drop(&mut self) {
        if !self.publishing {
            self.abandon();
        }
    }
}
