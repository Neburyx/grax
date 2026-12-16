//! redb implementation of the backend-neutral storage contracts.

mod definitions;
#[cfg(any(test, feature = "fault-injection"))]
mod fault;
#[cfg(test)]
mod ordering_tests;

use std::{
    cell::RefCell,
    marker::PhantomData,
    ops::Bound,
    path::Path,
    rc::{Rc, Weak},
};

use redb::{
    MultimapTableHandle, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableHandle,
};

use crate::{tables, StorageError};

use super::{
    batch::MutationBatch,
    codec::{Codec, CodecError, DecodedValue, LogicalValue},
    family::CfId,
    identity::{
        refuse_existing_target, reject_foreign_shape, CompatibilityMismatch, DetectedIdentity,
        EngineIdentity, IntendedIdentity, LayoutFinding, RecordedEngine,
    },
    lifecycle::{
        destroy_directory_target, maintain_to_fixed_point, measure_target_physical_bytes,
        path_traverses_symlink, resolve_portable_target, DatabaseCopyAttempt, DatabaseLifecycle,
        DatabaseTarget, DatabaseTargetKind, MaintenanceOutcome, MeasurementAvailability,
    },
    owner::{BackendMeasurements, DatabaseOwner, InitializationSession, SelectedSnapshot},
    point::{PointRead, ValueGuard},
    traversal::{
        BorrowingCursor, BorrowingTraversal, OwnedTraversal, SnapshotDiagnostics,
        SnapshotTraversal, TraversalBound, TraversalBounds, TraversalEntry,
    },
    write::{SelectedWriteSession, WriteSession},
};

pub(crate) struct RedbDatabaseLifecycle;

impl DatabaseLifecycle for RedbDatabaseLifecycle {
    const ENGINE: EngineIdentity = EngineIdentity::Redb;

    fn resolve_target(path: &Path) -> Result<DatabaseTarget, StorageError> {
        resolve_portable_target(path)
    }

    fn validate_create(target: &DatabaseTarget) -> Result<(), StorageError> {
        reject_foreign_shape(target, Self::ENGINE)?;
        reject_hardlink(target)?;
        match target {
            DatabaseTarget::Missing { .. } => Ok(()),
            DatabaseTarget::ExistingFile { .. } => {
                Err(refuse_existing_target(target, Self::ENGINE))
            }
            DatabaseTarget::ExistingDirectory { .. } => validate_redb_file_open(target, true),
            // A FIFO or device cannot hold a database; the engine's own create refuses it and
            // never replaces it.
            DatabaseTarget::ExistingOther { .. } => Ok(()),
        }
    }

    fn validate_open(target: &DatabaseTarget) -> Result<(), StorageError> {
        reject_foreign_shape(target, Self::ENGINE)?;
        reject_hardlink(target)?;
        match target {
            DatabaseTarget::ExistingFile { .. } => Ok(()),
            DatabaseTarget::Missing { .. } | DatabaseTarget::ExistingDirectory { .. } => {
                validate_redb_file_open(target, false)
            }
            DatabaseTarget::ExistingOther { .. } => Ok(()),
        }
    }

    fn accepts_existing_target_kind(kind: DatabaseTargetKind) -> bool {
        kind == DatabaseTargetKind::File
    }

    fn validate_copy_source(source: &DatabaseTarget) -> Result<(), StorageError> {
        if path_traverses_symlink(source.path())? {
            return Err(StorageError::Io(format!(
                "refusing to copy database through symlink {}",
                source.path().display()
            )));
        }
        let DatabaseTarget::ExistingFile { .. } = source else {
            return Err(StorageError::Io(format!(
                "redb copy source is not a file: {}",
                source.path().display()
            )));
        };
        reject_hardlink(source)?;
        Ok(())
    }

    fn create_copy_attempt(
        destination: &DatabaseTarget,
    ) -> Result<DatabaseCopyAttempt, StorageError> {
        DatabaseCopyAttempt::create_file(destination.path())
    }

    fn copy_closed(
        source: &DatabaseTarget,
        attempt: &mut DatabaseCopyAttempt,
    ) -> Result<(), StorageError> {
        let mut source_file = std::fs::File::open(source.path()).map_err(io)?;
        std::io::copy(&mut source_file, attempt.file_mut()?).map_err(io)?;
        Ok(())
    }

    fn destroy(target: &DatabaseTarget) -> Result<(), StorageError> {
        if path_traverses_symlink(target.path())? {
            return Err(StorageError::Io(format!(
                "refusing to destroy database through symlink {}",
                target.path().display()
            )));
        }

        match target {
            DatabaseTarget::Missing { .. } => Ok(()),
            DatabaseTarget::ExistingFile { .. } => {
                reject_hardlink(target)?;
                std::fs::remove_file(target.path()).map_err(io)
            }
            DatabaseTarget::ExistingDirectory { .. } => destroy_directory_target(target, None),
            DatabaseTarget::ExistingOther { .. } => Err(StorageError::Io(format!(
                "unsupported redb database target {}",
                target.path().display()
            ))),
        }
    }

    fn physical_bytes(target: &DatabaseTarget) -> Result<u64, StorageError> {
        measure_target_physical_bytes(target)
    }
}

#[cfg(unix)]
fn reject_hardlink(target: &DatabaseTarget) -> Result<(), StorageError> {
    use std::os::unix::fs::MetadataExt;
    if let Ok(metadata) = std::fs::metadata(target.path()) {
        if metadata.nlink() > 1 {
            return Err(StorageError::UnsupportedFile);
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn reject_hardlink(_target: &DatabaseTarget) -> Result<(), StorageError> {
    Ok(())
}

fn validate_redb_file_open(
    target: &DatabaseTarget,
    create_if_missing: bool,
) -> Result<(), StorageError> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true);
    if create_if_missing {
        options.create(true).truncate(false);
    }
    match options.open(target.path()) {
        Ok(file) => {
            drop(file);
            Ok(())
        }
        Err(error) => Err(StorageError::Io(format!("I/O error: {error}"))),
    }
}

pub(crate) struct RedbWriteSession<'db> {
    txn: redb::WriteTransaction,
    _database: std::marker::PhantomData<&'db redb::Database>,
}

/// Borrowing read access to one live redb write transaction.
///
/// The marker deliberately keeps the selected local product off worker boundaries even though the
/// currently selected native transaction may have stronger auto traits. Phase R promises only
/// transaction-local use, matching the future `!Sync` transaction boundary.
pub(crate) struct RedbLocalRead<'txn> {
    txn: &'txn redb::WriteTransaction,
    traversal_owners: [RefCell<Weak<RedbLocalTraversalOwner<'txn>>>; 8],
    _not_send: PhantomData<Rc<()>>,
}

impl<'txn> RedbLocalRead<'txn> {
    pub(crate) fn new(txn: &'txn redb::WriteTransaction) -> Self {
        Self {
            txn,
            traversal_owners: std::array::from_fn(|_| RefCell::new(Weak::new())),
            _not_send: PhantomData,
        }
    }

    pub(crate) fn borrowing_traversal(
        &self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<RedbLocalTraversal<'_>, StorageError> {
        RedbLocalTraversal::open(self.traversal_owner(family)?, family, bounds)
    }

    fn traversal_owner(
        &self,
        family: CfId,
    ) -> Result<Rc<RedbLocalTraversalOwner<'_>>, StorageError> {
        let slot = &self.traversal_owners[local_traversal_family_index(family)?];
        if let Some(owner) = slot.borrow().upgrade() {
            return Ok(owner);
        }
        let owner = Rc::new(RedbLocalTraversalOwner::open(self.txn, family)?);
        *slot.borrow_mut() = Rc::downgrade(&owner);
        Ok(owner)
    }

    fn live_traversal_owner(&self, family: CfId) -> Option<Rc<RedbLocalTraversalOwner<'_>>> {
        local_traversal_family_index(family)
            .ok()
            .and_then(|index| self.traversal_owners[index].borrow().upgrade())
    }

    pub(crate) fn inspect_nodes<T>(
        &self,
        inspect: impl FnOnce(&redb::Table<'_, u64, &'static [u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        if let Some(owner) = self.live_traversal_owner(CfId::Nodes) {
            inspect(owner.nodes_table()?)
        } else {
            let table = self
                .txn
                .open_table(definitions::NODES)
                .map_err(table_error)?;
            inspect(&table)
        }
    }
}

/// The typed redb tables required by ordinary and bulk graph mutation, each opened once for this
/// borrow (Phase R Slice 5 sub-slice 5b: no longer ingest-only since ordinary
/// create/delete/detach-delete/label/property mutations were activated onto this same seam).
pub(crate) struct RedbMutationBatch<'session> {
    meta: redb::Table<'session, &'static str, &'static [u8]>,
    nodes: redb::Table<'session, u64, &'static [u8]>,
    edges: redb::Table<'session, u64, &'static [u8]>,
    out_adj: redb::Table<'session, &'static [u8; 20], u64>,
    in_adj: redb::Table<'session, &'static [u8; 20], u64>,
    out_pair: redb::Table<'session, &'static [u8; 28], ()>,
    // `label_index`/`stat_label_count` and the six `index_*`/`stat_index_*`/`prop_index` families
    // below are `None` when this batch was opened "core only" (Phase R Slice 5 sub-slice 5b Story
    // 2) -- ordinary edge creation touches neither labels nor indices, so its per-call batch skips
    // opening (and thus allocating a handle for) all eight, cutting its per-edge `open_table` count
    // back down to the same 9 core graph-structure families the pre-neutral-seam raw path used.
    // Node creation and every `Batch`/`ingest` (bulk) caller still open the full 17-family set,
    // since a node create conditionally touches property-index/index-catalog families and a bulk
    // batch may mix both operation kinds.
    label_index: Option<redb::Table<'session, &'static [u8; 12], ()>>,
    degree: redb::Table<'session, &'static [u8; 13], u64>,
    stat_label_count: Option<redb::Table<'session, u32, u64>>,
    stat_reltype_count: redb::Table<'session, u32, u64>,
    self_loop_degree: redb::Table<'session, &'static [u8; 12], u64>,
    index_by_definition: Option<redb::Table<'session, &'static [u8; 8], &'static [u8; 8]>>,
    index_catalog: Option<redb::Table<'session, &'static [u8; 8], &'static [u8]>>,
    prop_index: Option<redb::Table<'session, &'static [u8], ()>>,
    stat_index_entry_count: Option<redb::Table<'session, &'static [u8; 8], u64>>,
    stat_index_distinct_count: Option<redb::Table<'session, &'static [u8; 8], u64>>,
    index_jobs: Option<redb::Table<'session, u32, &'static [u8]>>,
    #[cfg(test)]
    opened: [u8; 24],
}

impl<'db> RedbWriteSession<'db> {
    pub(crate) fn begin(database: &'db redb::Database) -> Result<Self, StorageError> {
        let mut txn = database.begin_write().map_err(io)?;
        txn.set_durability(redb::Durability::Immediate)
            .map_err(io)?;
        Ok(Self {
            txn,
            _database: std::marker::PhantomData,
        })
    }

    /// Open a batch. `core_only` skips opening (and allocating a handle for)
    /// `label_index`/`stat_label_count` and the six index-catalog/prop-index/index-job families
    /// — the eight families ordinary edge creation never touches (Phase R Slice 5 sub-slice 5b
    /// Story 2). Node creation and every bulk `Batch`/`ingest` caller pass `core_only: false` (the
    /// original, unchanged, always-open-everything behavior), since a node create conditionally
    /// touches property-index/index-catalog families and a bulk batch may mix operation kinds.
    /// (Phase R Slice 5 sub-slice 5d Stories 3-4/5-6 briefly needed a standalone
    /// `RedbMutationBatch::new(&redb::WriteTransaction, ...)` constructor here, for
    /// `run_index_job_segment_txn`'s own mid-conversion raw-transaction parameter; Story 7 gave
    /// that function the selected write session directly instead, so this method is inlined again
    /// rather than left delegating to a now-single-caller standalone constructor.)
    fn open_mutation_batch(&self, core_only: bool) -> Result<RedbMutationBatch<'_>, StorageError> {
        #[cfg(test)]
        let mut opened = [0_u8; 24];
        macro_rules! open {
            ($family:expr, $definition:expr) => {{
                let table = self.txn.open_table($definition).map_err(table_error)?;
                #[cfg(test)]
                {
                    let index = CfId::ALL
                        .iter()
                        .position(|candidate| *candidate == $family)
                        .expect("required batch family is in the closed inventory");
                    opened[index] += 1;
                }
                table
            }};
        }
        macro_rules! open_extended {
            ($family:expr, $definition:expr) => {{
                if core_only {
                    None
                } else {
                    Some(open!($family, $definition))
                }
            }};
        }

        Ok(RedbMutationBatch {
            meta: open!(CfId::Meta, definitions::META),
            nodes: open!(CfId::Nodes, definitions::NODES),
            edges: open!(CfId::Edges, definitions::EDGES),
            out_adj: open!(CfId::OutAdj, definitions::OUT_ADJ),
            in_adj: open!(CfId::InAdj, definitions::IN_ADJ),
            out_pair: open!(CfId::OutPair, definitions::OUT_PAIR),
            label_index: open_extended!(CfId::LabelIndex, definitions::LABEL_INDEX),
            degree: open!(CfId::Degree, definitions::DEGREE),
            stat_label_count: open_extended!(CfId::StatLabelCount, definitions::STAT_LABEL_COUNT),
            stat_reltype_count: open!(CfId::StatReltypeCount, definitions::STAT_RELTYPE_COUNT),
            self_loop_degree: open!(CfId::SelfLoopDegree, definitions::SELF_LOOP_DEGREE),
            index_by_definition: open_extended!(
                CfId::IndexByDefinition,
                definitions::INDEX_BY_DEFINITION
            ),
            index_catalog: open_extended!(CfId::IndexCatalog, definitions::INDEX_CATALOG),
            prop_index: open_extended!(CfId::PropIndex, definitions::PROP_INDEX),
            stat_index_entry_count: open_extended!(
                CfId::StatIndexEntryCount,
                definitions::STAT_INDEX_ENTRY_COUNT
            ),
            stat_index_distinct_count: open_extended!(
                CfId::StatIndexDistinctCount,
                definitions::STAT_INDEX_DISTINCT_COUNT
            ),
            index_jobs: open_extended!(CfId::IndexJobs, definitions::INDEX_JOBS),
            #[cfg(test)]
            opened,
        })
    }
}

impl WriteSession for RedbWriteSession<'_> {
    type Batch<'session>
        = RedbMutationBatch<'session>
    where
        Self: 'session;

    type LocalRead<'session>
        = RedbLocalRead<'session>
    where
        Self: 'session;

    fn mutation_batch(&self) -> Result<Self::Batch<'_>, StorageError> {
        self.open_mutation_batch(false)
    }

    fn mutation_batch_core_only(&self) -> Result<Self::Batch<'_>, StorageError> {
        self.open_mutation_batch(true)
    }

    fn local_read(&self) -> Self::LocalRead<'_> {
        RedbLocalRead::new(&self.txn)
    }

    fn blind_put(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError> {
        let key_encoded = family.descriptor().key.encode(key).map_err(codec_error)?;
        let value_encoded = family
            .descriptor()
            .value
            .encode(value)
            .map_err(codec_error)?;
        let key_bytes = key_encoded.as_bytes();
        let value_bytes = value_encoded.as_bytes();

        macro_rules! insert {
            ($table:expr, $key:expr, $value:expr) => {{
                self.txn
                    .open_table($table)
                    .map_err(table_error)?
                    .insert($key, $value)
                    .map_err(io)?;
            }};
        }

        match family {
            CfId::Nodes => insert!(definitions::NODES, key_u64(key_bytes)?, value_bytes),
            CfId::Meta => insert!(definitions::META, key_utf8(key_bytes)?, value_bytes),
            CfId::LabelFwd => {
                insert!(
                    definitions::LABEL_FWD,
                    key_utf8(key_bytes)?,
                    key_u32(value_bytes)?
                )
            }
            CfId::LabelRev => {
                insert!(
                    definitions::LABEL_REV,
                    key_u32(key_bytes)?,
                    key_utf8(value_bytes)?
                )
            }
            CfId::ReltypeFwd => {
                insert!(
                    definitions::RELTYPE_FWD,
                    key_utf8(key_bytes)?,
                    key_u32(value_bytes)?
                )
            }
            CfId::ReltypeRev => {
                insert!(
                    definitions::RELTYPE_REV,
                    key_u32(key_bytes)?,
                    key_utf8(value_bytes)?
                )
            }
            CfId::PropkeyFwd => {
                insert!(
                    definitions::PROPKEY_FWD,
                    key_utf8(key_bytes)?,
                    key_u32(value_bytes)?
                )
            }
            CfId::PropkeyRev => {
                insert!(
                    definitions::PROPKEY_REV,
                    key_u32(key_bytes)?,
                    key_utf8(value_bytes)?
                )
            }
            CfId::IndexByDefinition => {
                insert!(
                    definitions::INDEX_BY_DEFINITION,
                    key_array::<8>(key_bytes)?,
                    key_array::<8>(value_bytes)?
                )
            }
            CfId::IndexCatalog => {
                insert!(
                    definitions::INDEX_CATALOG,
                    key_array::<8>(key_bytes)?,
                    value_bytes
                )
            }
            CfId::IndexJobs => insert!(definitions::INDEX_JOBS, key_u32(key_bytes)?, value_bytes),
            CfId::IndexNextGeneration => {
                insert!(
                    definitions::INDEX_NEXT_GENERATION,
                    key_u32(key_bytes)?,
                    key_u32(value_bytes)?
                )
            }
            _ => {
                return Err(StorageError::Codec(format!(
                    "write session family {family:?} is outside the blind-put boundary"
                )));
            }
        }
        Ok(())
    }

    /// Single-key point deletion, scoped to `IndexByDefinition` (Phase R Slice 5 sub-slice 5c
    /// Story 6 — `DROP INDEX`'s definition withdrawal; sub-slice 5e Story 1 added
    /// `apply_reclaim_failed_generation`'s own still-mapped-only withdrawal as a second caller) and
    /// `IndexJobs` (sub-slice 5e Story 2 — terminal-history pruning's own whole-row removal). Fails
    /// closed for every other family, matching `blind_put`'s own discipline: no DDL/retention
    /// policy here, purely mechanical family dispatch.
    fn blind_delete(&self, family: CfId, key: LogicalValue<'_>) -> Result<(), StorageError> {
        let key_encoded = family.descriptor().key.encode(key).map_err(codec_error)?;
        let key_bytes = key_encoded.as_bytes();
        match family {
            CfId::IndexByDefinition => {
                self.txn
                    .open_table(definitions::INDEX_BY_DEFINITION)
                    .map_err(table_error)?
                    .remove(key_array::<8>(key_bytes)?)
                    .map_err(io)?;
            }
            CfId::IndexJobs => {
                self.txn
                    .open_table(definitions::INDEX_JOBS)
                    .map_err(table_error)?
                    .remove(key_u32(key_bytes)?)
                    .map_err(io)?;
            }
            _ => {
                return Err(StorageError::Codec(format!(
                    "write session family {family:?} is outside the blind-delete boundary"
                )));
            }
        }
        Ok(())
    }

    fn commit(self) -> Result<u64, StorageError> {
        let seq = {
            let mut meta = self.txn.open_table(definitions::META).map_err(io)?;
            let current = meta
                .get(tables::M_COMMIT_SEQ)
                .map_err(io)?
                .map(|guard| decode_meta_u64(guard.value(), tables::M_COMMIT_SEQ))
                .transpose()?
                .unwrap_or(0);
            let next = current
                .checked_add(1)
                .ok_or(StorageError::CounterOverflow(tables::M_COMMIT_SEQ))?;
            meta.insert(tables::M_COMMIT_SEQ, next.to_be_bytes().as_slice())
                .map_err(io)?;
            next
        };
        self.txn.commit().map_err(io)?;
        Ok(seq)
    }

    fn rollback(self) {
        let _ = self.txn.abort();
    }
}

impl PointRead for RedbWriteSession<'_> {
    type Guard = RedbWriteValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.txn.point_get(family, key)
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        RedbLocalRead::new(&self.txn).inspect_point(family, key, inspect)
    }
}

impl PointRead for RedbLocalRead<'_> {
    type Guard = RedbWriteValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.inspect_point(family, key, |value| {
            Ok(value.map(|bytes| RedbWriteValueGuard(bytes.to_vec())))
        })
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let encoded = family.descriptor().key.encode(key).map_err(codec_error)?;
        let key = encoded.as_bytes();

        macro_rules! borrowed {
            ($table:expr, $key:expr) => {{
                let table = self.txn.open_table($table).map_err(table_error)?;
                let value = table.get($key).map_err(io)?;
                inspect(value.as_ref().map(|guard| guard.value()))
            }};
        }
        macro_rules! scalar {
            ($table:expr, $key:expr) => {{
                let table = self.txn.open_table($table).map_err(table_error)?;
                let value = table.get($key).map_err(io)?;
                match value {
                    Some(guard) => {
                        let bytes = guard.value().to_be_bytes();
                        inspect(Some(&bytes))
                    }
                    None => inspect(None),
                }
            }};
        }
        macro_rules! utf8 {
            ($table:expr, $key:expr) => {{
                let table = self.txn.open_table($table).map_err(table_error)?;
                let value = table.get($key).map_err(io)?;
                inspect(value.as_ref().map(|guard| guard.value().as_bytes()))
            }};
        }
        macro_rules! fixed8 {
            ($table:expr, $key:expr) => {{
                let table = self.txn.open_table($table).map_err(table_error)?;
                let value = table.get($key).map_err(io)?;
                inspect(value.as_ref().map(|guard| guard.value().as_slice()))
            }};
        }

        match family {
            CfId::Meta => borrowed!(definitions::META, key_utf8(key)?),
            CfId::Nodes => self.inspect_nodes(|table| {
                let value = table.get(key_u64(key)?).map_err(io)?;
                inspect(value.as_ref().map(|guard| guard.value()))
            }),
            CfId::Edges => borrowed!(definitions::EDGES, key_u64(key)?),
            CfId::LabelFwd => scalar!(definitions::LABEL_FWD, key_utf8(key)?),
            CfId::LabelRev => utf8!(definitions::LABEL_REV, key_u32(key)?),
            CfId::ReltypeFwd => scalar!(definitions::RELTYPE_FWD, key_utf8(key)?),
            CfId::ReltypeRev => utf8!(definitions::RELTYPE_REV, key_u32(key)?),
            CfId::PropkeyFwd => scalar!(definitions::PROPKEY_FWD, key_utf8(key)?),
            CfId::PropkeyRev => utf8!(definitions::PROPKEY_REV, key_u32(key)?),
            CfId::StatLabelCount => scalar!(definitions::STAT_LABEL_COUNT, key_u32(key)?),
            CfId::StatReltypeCount => scalar!(definitions::STAT_RELTYPE_COUNT, key_u32(key)?),
            CfId::Degree => scalar!(definitions::DEGREE, key_array::<13>(key)?),
            CfId::SelfLoopDegree => scalar!(definitions::SELF_LOOP_DEGREE, key_array::<12>(key)?),
            CfId::IndexByDefinition => {
                fixed8!(definitions::INDEX_BY_DEFINITION, key_array::<8>(key)?)
            }
            CfId::IndexCatalog => borrowed!(definitions::INDEX_CATALOG, key_array::<8>(key)?),
            CfId::StatIndexEntryCount => {
                scalar!(definitions::STAT_INDEX_ENTRY_COUNT, key_array::<8>(key)?)
            }
            CfId::StatIndexDistinctCount => {
                scalar!(definitions::STAT_INDEX_DISTINCT_COUNT, key_array::<8>(key)?)
            }
            CfId::IndexJobs => borrowed!(definitions::INDEX_JOBS, key_u32(key)?),
            CfId::IndexNextGeneration => scalar!(definitions::INDEX_NEXT_GENERATION, key_u32(key)?),
            _ => Err(StorageError::Codec(format!(
                "local read family {family:?} is outside the explicit point-read boundary"
            ))),
        }
    }
}

impl PointRead for redb::WriteTransaction {
    type Guard = RedbWriteValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        if family != CfId::Nodes {
            return Err(StorageError::Codec(format!(
                "write session family {family:?} is outside the Nodes-only boundary"
            )));
        }
        let encoded = family.descriptor().key.encode(key).map_err(codec_error)?;
        let table = self.open_table(definitions::NODES).map_err(table_error)?;
        let value = table.get(key_u64(encoded.as_bytes())?).map_err(io)?;
        Ok(value.map(|guard| RedbWriteValueGuard(guard.value().to_vec())))
    }
}

pub(crate) struct RedbWriteValueGuard(Vec<u8>);

impl ValueGuard for RedbWriteValueGuard {
    fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl RedbMutationBatch<'_> {
    fn unsupported(family: CfId) -> StorageError {
        StorageError::Codec(format!(
            "mutation batch family {family:?} is outside the neutral mutation-batch boundary"
        ))
    }

    /// Access one of the eight extended-only fields, failing closed with the same "unsupported
    /// family" classification a genuinely unsupported family already uses when this batch was
    /// opened `core_only` and so never opened `field` at all (Phase R Slice 5 sub-slice 5b
    /// Story 2).
    fn extended_mut<T>(field: &mut Option<T>, family: CfId) -> Result<&mut T, StorageError> {
        field.as_mut().ok_or_else(|| Self::unsupported(family))
    }

    /// Shared-reference counterpart of [`Self::extended_mut`].
    fn extended_ref<T>(field: &Option<T>, family: CfId) -> Result<&T, StorageError> {
        field.as_ref().ok_or_else(|| Self::unsupported(family))
    }

    #[cfg(test)]
    fn open_count(&self, family: CfId) -> u8 {
        let index = CfId::ALL
            .iter()
            .position(|candidate| *candidate == family)
            .expect("family is in the closed inventory");
        self.opened[index]
    }

    fn put(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
        capture_prior: bool,
    ) -> Result<Option<RedbWriteValueGuard>, StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let value = family
            .descriptor()
            .value
            .encode(value)
            .map_err(codec_error)?;
        let key = key.as_bytes();
        let value = value.as_bytes();

        macro_rules! prior {
            ($result:expr, $bytes:expr) => {{
                let old = $result.map_err(io)?;
                if capture_prior {
                    Ok(old.map(|guard| RedbWriteValueGuard(($bytes)(guard))))
                } else {
                    drop(old);
                    Ok(None)
                }
            }};
        }

        match family {
            CfId::Meta => prior!(
                self.meta.insert(key_utf8(key)?, value),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::Nodes => prior!(
                self.nodes.insert(key_u64(key)?, value),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::Edges => prior!(
                self.edges.insert(key_u64(key)?, value),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::OutAdj => prior!(
                self.out_adj
                    .insert(key_array::<20>(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::InAdj => prior!(
                self.in_adj.insert(key_array::<20>(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::OutPair => {
                value_unit(value)?;
                prior!(
                    self.out_pair.insert(key_array::<28>(key)?, ()),
                    |_guard: redb::AccessGuard<'_, ()>| Vec::new()
                )
            }
            CfId::LabelIndex => {
                value_unit(value)?;
                prior!(
                    Self::extended_mut(&mut self.label_index, CfId::LabelIndex)?
                        .insert(key_array::<12>(key)?, ()),
                    |_guard: redb::AccessGuard<'_, ()>| Vec::new()
                )
            }
            CfId::Degree => prior!(
                self.degree.insert(key_array::<13>(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::StatLabelCount => prior!(
                Self::extended_mut(&mut self.stat_label_count, CfId::StatLabelCount)?
                    .insert(key_u32(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::StatReltypeCount => prior!(
                self.stat_reltype_count
                    .insert(key_u32(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::SelfLoopDegree => prior!(
                self.self_loop_degree
                    .insert(key_array::<12>(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::IndexByDefinition => prior!(
                Self::extended_mut(&mut self.index_by_definition, CfId::IndexByDefinition)?
                    .insert(key_array::<8>(key)?, key_array::<8>(value)?),
                |guard: redb::AccessGuard<'_, &'static [u8; 8]>| guard.value().to_vec()
            ),
            CfId::IndexCatalog => prior!(
                Self::extended_mut(&mut self.index_catalog, CfId::IndexCatalog)?
                    .insert(key_array::<8>(key)?, value),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::PropIndex => {
                value_unit(value)?;
                prior!(
                    Self::extended_mut(&mut self.prop_index, CfId::PropIndex)?.insert(key, ()),
                    |_guard: redb::AccessGuard<'_, ()>| Vec::new()
                )
            }
            CfId::StatIndexEntryCount => prior!(
                Self::extended_mut(&mut self.stat_index_entry_count, CfId::StatIndexEntryCount)?
                    .insert(key_array::<8>(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::StatIndexDistinctCount => prior!(
                Self::extended_mut(
                    &mut self.stat_index_distinct_count,
                    CfId::StatIndexDistinctCount
                )?
                .insert(key_array::<8>(key)?, value_u64(value)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::IndexJobs => prior!(
                Self::extended_mut(&mut self.index_jobs, CfId::IndexJobs)?
                    .insert(key_u32(key)?, value),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::LabelFwd
            | CfId::LabelRev
            | CfId::ReltypeFwd
            | CfId::ReltypeRev
            | CfId::PropkeyFwd
            | CfId::PropkeyRev
            | CfId::IndexNextGeneration => Err(Self::unsupported(family)),
        }
    }

    fn delete(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        capture_prior: bool,
    ) -> Result<Option<RedbWriteValueGuard>, StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let key = key.as_bytes();

        macro_rules! prior {
            ($result:expr, $bytes:expr) => {{
                let old = $result.map_err(io)?;
                if capture_prior {
                    Ok(old.map(|guard| RedbWriteValueGuard(($bytes)(guard))))
                } else {
                    drop(old);
                    Ok(None)
                }
            }};
        }

        match family {
            CfId::Meta => prior!(
                self.meta.remove(key_utf8(key)?),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::Nodes => prior!(
                self.nodes.remove(key_u64(key)?),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::Edges => prior!(
                self.edges.remove(key_u64(key)?),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::OutAdj => prior!(
                self.out_adj.remove(key_array::<20>(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::InAdj => prior!(
                self.in_adj.remove(key_array::<20>(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::OutPair => prior!(
                self.out_pair.remove(key_array::<28>(key)?),
                |_guard: redb::AccessGuard<'_, ()>| Vec::new()
            ),
            CfId::LabelIndex => prior!(
                Self::extended_mut(&mut self.label_index, CfId::LabelIndex)?
                    .remove(key_array::<12>(key)?),
                |_guard: redb::AccessGuard<'_, ()>| Vec::new()
            ),
            CfId::Degree => prior!(
                self.degree.remove(key_array::<13>(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::StatLabelCount => prior!(
                Self::extended_mut(&mut self.stat_label_count, CfId::StatLabelCount)?
                    .remove(key_u32(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::StatReltypeCount => prior!(
                self.stat_reltype_count.remove(key_u32(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::SelfLoopDegree => prior!(
                self.self_loop_degree.remove(key_array::<12>(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::IndexByDefinition => prior!(
                Self::extended_mut(&mut self.index_by_definition, CfId::IndexByDefinition)?
                    .remove(key_array::<8>(key)?),
                |guard: redb::AccessGuard<'_, &'static [u8; 8]>| guard.value().to_vec()
            ),
            CfId::IndexCatalog => prior!(
                Self::extended_mut(&mut self.index_catalog, CfId::IndexCatalog)?
                    .remove(key_array::<8>(key)?),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::PropIndex => prior!(
                Self::extended_mut(&mut self.prop_index, CfId::PropIndex)?.remove(key),
                |_guard: redb::AccessGuard<'_, ()>| Vec::new()
            ),
            CfId::StatIndexEntryCount => prior!(
                Self::extended_mut(&mut self.stat_index_entry_count, CfId::StatIndexEntryCount)?
                    .remove(key_array::<8>(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::StatIndexDistinctCount => prior!(
                Self::extended_mut(
                    &mut self.stat_index_distinct_count,
                    CfId::StatIndexDistinctCount
                )?
                .remove(key_array::<8>(key)?),
                |guard: redb::AccessGuard<'_, u64>| guard.value().to_be_bytes().to_vec()
            ),
            CfId::IndexJobs => prior!(
                Self::extended_mut(&mut self.index_jobs, CfId::IndexJobs)?.remove(key_u32(key)?),
                |guard: redb::AccessGuard<'_, &'static [u8]>| guard.value().to_vec()
            ),
            CfId::LabelFwd
            | CfId::LabelRev
            | CfId::ReltypeFwd
            | CfId::ReltypeRev
            | CfId::PropkeyFwd
            | CfId::PropkeyRev
            | CfId::IndexNextGeneration => Err(Self::unsupported(family)),
        }
    }
}

impl PointRead for RedbMutationBatch<'_> {
    type Guard = RedbWriteValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let key = key.as_bytes();
        let bytes = match family {
            CfId::Meta => self
                .meta
                .get(key_utf8(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_vec()),
            CfId::Nodes => self
                .nodes
                .get(key_u64(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_vec()),
            CfId::Edges => self
                .edges
                .get(key_u64(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_vec()),
            CfId::OutAdj => self
                .out_adj
                .get(key_array::<20>(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_be_bytes().to_vec()),
            CfId::InAdj => self
                .in_adj
                .get(key_array::<20>(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_be_bytes().to_vec()),
            CfId::OutPair => self
                .out_pair
                .get(key_array::<28>(key)?)
                .map_err(io)?
                .map(|_| Vec::new()),
            CfId::LabelIndex => Self::extended_ref(&self.label_index, CfId::LabelIndex)?
                .get(key_array::<12>(key)?)
                .map_err(io)?
                .map(|_| Vec::new()),
            CfId::Degree => self
                .degree
                .get(key_array::<13>(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_be_bytes().to_vec()),
            CfId::StatLabelCount => {
                Self::extended_ref(&self.stat_label_count, CfId::StatLabelCount)?
                    .get(key_u32(key)?)
                    .map_err(io)?
                    .map(|guard| guard.value().to_be_bytes().to_vec())
            }
            CfId::StatReltypeCount => self
                .stat_reltype_count
                .get(key_u32(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_be_bytes().to_vec()),
            CfId::SelfLoopDegree => self
                .self_loop_degree
                .get(key_array::<12>(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_be_bytes().to_vec()),
            CfId::IndexByDefinition => {
                Self::extended_ref(&self.index_by_definition, CfId::IndexByDefinition)?
                    .get(key_array::<8>(key)?)
                    .map_err(io)?
                    .map(|guard| guard.value().to_vec())
            }
            CfId::IndexCatalog => Self::extended_ref(&self.index_catalog, CfId::IndexCatalog)?
                .get(key_array::<8>(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_vec()),
            CfId::PropIndex => Self::extended_ref(&self.prop_index, CfId::PropIndex)?
                .get(key)
                .map_err(io)?
                .map(|_| Vec::new()),
            CfId::StatIndexEntryCount => {
                Self::extended_ref(&self.stat_index_entry_count, CfId::StatIndexEntryCount)?
                    .get(key_array::<8>(key)?)
                    .map_err(io)?
                    .map(|guard| guard.value().to_be_bytes().to_vec())
            }
            CfId::StatIndexDistinctCount => Self::extended_ref(
                &self.stat_index_distinct_count,
                CfId::StatIndexDistinctCount,
            )?
            .get(key_array::<8>(key)?)
            .map_err(io)?
            .map(|guard| guard.value().to_be_bytes().to_vec()),
            CfId::IndexJobs => Self::extended_ref(&self.index_jobs, CfId::IndexJobs)?
                .get(key_u32(key)?)
                .map_err(io)?
                .map(|guard| guard.value().to_vec()),
            CfId::LabelFwd
            | CfId::LabelRev
            | CfId::ReltypeFwd
            | CfId::ReltypeRev
            | CfId::PropkeyFwd
            | CfId::PropkeyRev
            | CfId::IndexNextGeneration => return Err(Self::unsupported(family)),
        };
        Ok(bytes.map(RedbWriteValueGuard))
    }
}

impl MutationBatch for RedbMutationBatch<'_> {
    fn blind_put(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError> {
        self.put(family, key, value, false).map(drop)
    }

    fn blind_delete(&mut self, family: CfId, key: LogicalValue<'_>) -> Result<(), StorageError> {
        self.delete(family, key, false).map(drop)
    }

    fn put_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.put(family, key, value, true)
    }

    fn delete_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.delete(family, key, true)
    }
}

/// A transaction-local cursor borrowing one already-open traversal table.
pub(crate) struct RedbBorrowingTraversal<'batch> {
    entry: Option<RedbBorrowingEntry<'batch>>,
    range: RedbBorrowingRange<'batch>,
    _not_send: PhantomData<Rc<()>>,
}

enum RedbBorrowingRange<'batch> {
    OutAdj(redb::Range<'batch, &'static [u8; 20], u64>),
    InAdj(redb::Range<'batch, &'static [u8; 20], u64>),
    LabelIndex(redb::Range<'batch, &'static [u8; 12], ()>),
    Nodes(redb::Range<'batch, u64, &'static [u8]>),
    PropIndex(redb::Range<'batch, &'static [u8], ()>),
    OutPair(redb::Range<'batch, &'static [u8; 28], ()>),
    Degree(redb::Range<'batch, &'static [u8; 13], u64>),
    SelfLoopDegree(redb::Range<'batch, &'static [u8; 12], u64>),
    IndexCatalog(redb::Range<'batch, &'static [u8; 8], &'static [u8]>),
    IndexJobs(redb::Range<'batch, u32, &'static [u8]>),
}

enum RedbBorrowingEntry<'batch> {
    Adj {
        key: redb::AccessGuard<'batch, &'static [u8; 20]>,
        value: [u8; 8],
    },
    LabelIndex(redb::AccessGuard<'batch, &'static [u8; 12]>),
    Nodes {
        key: [u8; 8],
        value: redb::AccessGuard<'batch, &'static [u8]>,
    },
    PropIndex(redb::AccessGuard<'batch, &'static [u8]>),
    OutPair(redb::AccessGuard<'batch, &'static [u8; 28]>),
    Degree {
        key: redb::AccessGuard<'batch, &'static [u8; 13]>,
        value: [u8; 8],
    },
    SelfLoopDegree {
        key: redb::AccessGuard<'batch, &'static [u8; 12]>,
        value: [u8; 8],
    },
    IndexCatalog {
        key: redb::AccessGuard<'batch, &'static [u8; 8]>,
        value: redb::AccessGuard<'batch, &'static [u8]>,
    },
    IndexJobs {
        key: [u8; 4],
        value: redb::AccessGuard<'batch, &'static [u8]>,
    },
}

impl RedbBorrowingEntry<'_> {
    fn as_lending(&self) -> TraversalEntry<'_> {
        match self {
            Self::Adj { key, value } => TraversalEntry::new(key.value(), value),
            Self::LabelIndex(key) => TraversalEntry::new(key.value(), &[]),
            Self::Nodes { key, value } => TraversalEntry::new(key, value.value()),
            Self::PropIndex(key) => TraversalEntry::new(key.value(), &[]),
            Self::OutPair(key) => TraversalEntry::new(key.value(), &[]),
            Self::Degree { key, value } => TraversalEntry::new(key.value(), value),
            Self::SelfLoopDegree { key, value } => TraversalEntry::new(key.value(), value),
            Self::IndexCatalog { key, value } => TraversalEntry::new(key.value(), value.value()),
            Self::IndexJobs { key, value } => TraversalEntry::new(key, value.value()),
        }
    }
}

impl BorrowingCursor for RedbBorrowingTraversal<'_> {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError> {
        drop(self.entry.take());
        self.entry = match &mut self.range {
            RedbBorrowingRange::OutAdj(range) | RedbBorrowingRange::InAdj(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, value)| RedbBorrowingEntry::Adj {
                    key,
                    value: value.value().to_be_bytes(),
                }),
            RedbBorrowingRange::LabelIndex(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, _)| RedbBorrowingEntry::LabelIndex(key)),
            RedbBorrowingRange::Nodes(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbBorrowingEntry::Nodes {
                        key: key.value().to_be_bytes(),
                        value,
                    }
                })
            }
            RedbBorrowingRange::PropIndex(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, _)| RedbBorrowingEntry::PropIndex(key)),
            RedbBorrowingRange::OutPair(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, _)| RedbBorrowingEntry::OutPair(key)),
            RedbBorrowingRange::Degree(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbBorrowingEntry::Degree {
                        key,
                        value: value.value().to_be_bytes(),
                    }
                })
            }
            RedbBorrowingRange::SelfLoopDegree(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbBorrowingEntry::SelfLoopDegree {
                        key,
                        value: value.value().to_be_bytes(),
                    }
                })
            }
            RedbBorrowingRange::IndexCatalog(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, value)| RedbBorrowingEntry::IndexCatalog { key, value }),
            RedbBorrowingRange::IndexJobs(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbBorrowingEntry::IndexJobs {
                        key: key.value().to_be_bytes(),
                        value,
                    }
                })
            }
        };
        Ok(self.entry.as_ref().map(RedbBorrowingEntry::as_lending))
    }
}

enum RedbLocalTraversalTable<'txn> {
    OutAdj(redb::Table<'txn, &'static [u8; 20], u64>),
    InAdj(redb::Table<'txn, &'static [u8; 20], u64>),
    LabelIndex(redb::Table<'txn, &'static [u8; 12], ()>),
    Nodes(redb::Table<'txn, u64, &'static [u8]>),
    PropIndex(redb::Table<'txn, &'static [u8], ()>),
    OutPair(redb::Table<'txn, &'static [u8; 28], ()>),
    Degree(redb::Table<'txn, &'static [u8; 13], u64>),
    SelfLoopDegree(redb::Table<'txn, &'static [u8; 12], u64>),
}

pub(crate) struct RedbLocalTraversalOwner<'txn> {
    table: RedbLocalTraversalTable<'txn>,
    _not_send: PhantomData<Rc<()>>,
}

impl<'txn> RedbLocalTraversalOwner<'txn> {
    fn open(txn: &'txn redb::WriteTransaction, family: CfId) -> Result<Self, StorageError> {
        let table = match family {
            CfId::OutAdj => RedbLocalTraversalTable::OutAdj(
                txn.open_table(definitions::OUT_ADJ).map_err(table_error)?,
            ),
            CfId::InAdj => RedbLocalTraversalTable::InAdj(
                txn.open_table(definitions::IN_ADJ).map_err(table_error)?,
            ),
            CfId::LabelIndex => RedbLocalTraversalTable::LabelIndex(
                txn.open_table(definitions::LABEL_INDEX)
                    .map_err(table_error)?,
            ),
            CfId::Nodes => RedbLocalTraversalTable::Nodes(
                txn.open_table(definitions::NODES).map_err(table_error)?,
            ),
            CfId::PropIndex => RedbLocalTraversalTable::PropIndex(
                txn.open_table(definitions::PROP_INDEX)
                    .map_err(table_error)?,
            ),
            CfId::OutPair => RedbLocalTraversalTable::OutPair(
                txn.open_table(definitions::OUT_PAIR).map_err(table_error)?,
            ),
            CfId::Degree => RedbLocalTraversalTable::Degree(
                txn.open_table(definitions::DEGREE).map_err(table_error)?,
            ),
            CfId::SelfLoopDegree => RedbLocalTraversalTable::SelfLoopDegree(
                txn.open_table(definitions::SELF_LOOP_DEGREE)
                    .map_err(table_error)?,
            ),
            _ => return Err(unsupported_borrowing_family(family)),
        };
        Ok(Self {
            table,
            _not_send: PhantomData,
        })
    }

    fn nodes_table(&self) -> Result<&redb::Table<'txn, u64, &'static [u8]>, StorageError> {
        let RedbLocalTraversalTable::Nodes(table) = &self.table else {
            return Err(StorageError::Codec(
                "live local traversal owner does not match Nodes".to_string(),
            ));
        };
        Ok(table)
    }
}

impl BorrowingTraversal for RedbLocalTraversalOwner<'_> {
    type Cursor<'owner>
        = RedbBorrowingTraversal<'owner>
    where
        Self: 'owner;

    fn traverse<'owner>(
        &'owner self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor<'owner>, StorageError> {
        let range = match (&self.table, family) {
            (RedbLocalTraversalTable::OutAdj(table), CfId::OutAdj) => {
                RedbBorrowingRange::OutAdj(borrowing_fixed_range(table, family, bounds)?)
            }
            (RedbLocalTraversalTable::InAdj(table), CfId::InAdj) => {
                RedbBorrowingRange::InAdj(borrowing_fixed_range(table, family, bounds)?)
            }
            (RedbLocalTraversalTable::LabelIndex(table), CfId::LabelIndex) => {
                RedbBorrowingRange::LabelIndex(borrowing_fixed_range(table, family, bounds)?)
            }
            (RedbLocalTraversalTable::Nodes(table), CfId::Nodes) => {
                RedbBorrowingRange::Nodes(borrowing_nodes_range(table, bounds)?)
            }
            (RedbLocalTraversalTable::PropIndex(table), CfId::PropIndex) => {
                RedbBorrowingRange::PropIndex(borrowing_prop_index_range(table, bounds)?)
            }
            (RedbLocalTraversalTable::OutPair(table), CfId::OutPair) => {
                RedbBorrowingRange::OutPair(borrowing_fixed_range(table, family, bounds)?)
            }
            (RedbLocalTraversalTable::Degree(table), CfId::Degree) => {
                RedbBorrowingRange::Degree(borrowing_fixed_range(table, family, bounds)?)
            }
            (RedbLocalTraversalTable::SelfLoopDegree(table), CfId::SelfLoopDegree) => {
                RedbBorrowingRange::SelfLoopDegree(borrowing_fixed_range(table, family, bounds)?)
            }
            _ => return Err(unsupported_borrowing_family(family)),
        };
        Ok(borrowing_cursor(range))
    }
}

#[ouroboros::self_referencing]
pub(crate) struct RedbLocalTraversal<'txn> {
    owner: Rc<RedbLocalTraversalOwner<'txn>>,
    #[borrows(owner)]
    #[not_covariant]
    cursor: RedbBorrowingTraversal<'this>,
}

impl<'txn> RedbLocalTraversal<'txn> {
    fn open(
        owner: Rc<RedbLocalTraversalOwner<'txn>>,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self, StorageError> {
        RedbLocalTraversalTryBuilder {
            owner,
            cursor_builder: move |owner| owner.as_ref().traverse(family, bounds),
        }
        .try_build()
    }

    pub(crate) fn next_decoded<T>(
        &mut self,
        decode: impl FnOnce(TraversalEntry<'_>) -> Result<T, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        self.with_cursor_mut(|cursor| cursor.next_entry()?.map(decode).transpose())
    }
}

fn local_traversal_family_index(family: CfId) -> Result<usize, StorageError> {
    match family {
        CfId::OutAdj => Ok(0),
        CfId::InAdj => Ok(1),
        CfId::LabelIndex => Ok(2),
        CfId::Nodes => Ok(3),
        CfId::PropIndex => Ok(4),
        CfId::OutPair => Ok(5),
        CfId::Degree => Ok(6),
        CfId::SelfLoopDegree => Ok(7),
        _ => Err(unsupported_borrowing_family(family)),
    }
}

fn borrowing_fixed_range<'batch, const N: usize, V: redb::Value + 'static>(
    table: &'batch redb::Table<'_, &'static [u8; N], V>,
    family: CfId,
    bounds: TraversalBounds<'_>,
) -> Result<redb::Range<'batch, &'static [u8; N], V>, StorageError> {
    let start = encode_fixed_bound::<N>(family, bounds.start)?;
    let end = encode_fixed_bound::<N>(family, bounds.end)?;
    table
        .range::<&[u8; N]>((start.as_ref(), end.as_ref()))
        .map_err(io)
}

fn borrowing_nodes_range<'batch>(
    table: &'batch redb::Table<'_, u64, &'static [u8]>,
    bounds: TraversalBounds<'_>,
) -> Result<redb::Range<'batch, u64, &'static [u8]>, StorageError> {
    let start = encode_u64_bound(CfId::Nodes, bounds.start)?;
    let end = encode_u64_bound(CfId::Nodes, bounds.end)?;
    table.range((start, end)).map_err(io)
}

fn borrowing_prop_index_range<'batch>(
    table: &'batch redb::Table<'_, &'static [u8], ()>,
    bounds: TraversalBounds<'_>,
) -> Result<redb::Range<'batch, &'static [u8], ()>, StorageError> {
    let start = encode_bytes_bound(CfId::PropIndex, bounds.start)?;
    let end = encode_bytes_bound(CfId::PropIndex, bounds.end)?;
    table
        .range::<&[u8]>((bound_as_slice(&start), bound_as_slice(&end)))
        .map_err(io)
}

fn borrowing_index_jobs_range<'batch>(
    table: &'batch redb::Table<'_, u32, &'static [u8]>,
    bounds: TraversalBounds<'_>,
) -> Result<redb::Range<'batch, u32, &'static [u8]>, StorageError> {
    let start = encode_u32_bound(CfId::IndexJobs, bounds.start)?;
    let end = encode_u32_bound(CfId::IndexJobs, bounds.end)?;
    table.range((start, end)).map_err(io)
}

fn borrowing_cursor(range: RedbBorrowingRange<'_>) -> RedbBorrowingTraversal<'_> {
    RedbBorrowingTraversal {
        entry: None,
        range,
        _not_send: PhantomData,
    }
}

impl BorrowingTraversal for RedbMutationBatch<'_> {
    type Cursor<'batch>
        = RedbBorrowingTraversal<'batch>
    where
        Self: 'batch;

    fn traverse<'batch>(
        &'batch self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor<'batch>, StorageError> {
        let range = match family {
            CfId::OutAdj => {
                RedbBorrowingRange::OutAdj(borrowing_fixed_range(&self.out_adj, family, bounds)?)
            }
            CfId::InAdj => {
                RedbBorrowingRange::InAdj(borrowing_fixed_range(&self.in_adj, family, bounds)?)
            }
            CfId::LabelIndex => RedbBorrowingRange::LabelIndex(borrowing_fixed_range(
                Self::extended_ref(&self.label_index, CfId::LabelIndex)?,
                family,
                bounds,
            )?),
            CfId::Nodes => RedbBorrowingRange::Nodes(borrowing_nodes_range(&self.nodes, bounds)?),
            CfId::PropIndex => RedbBorrowingRange::PropIndex(borrowing_prop_index_range(
                Self::extended_ref(&self.prop_index, CfId::PropIndex)?,
                bounds,
            )?),
            CfId::IndexCatalog => RedbBorrowingRange::IndexCatalog(borrowing_fixed_range(
                Self::extended_ref(&self.index_catalog, CfId::IndexCatalog)?,
                family,
                bounds,
            )?),
            CfId::IndexJobs => RedbBorrowingRange::IndexJobs(borrowing_index_jobs_range(
                Self::extended_ref(&self.index_jobs, CfId::IndexJobs)?,
                bounds,
            )?),
            _ => return Err(unsupported_borrowing_family(family)),
        };
        Ok(borrowing_cursor(range))
    }
}

fn unsupported_borrowing_family(family: CfId) -> StorageError {
    StorageError::Codec(format!(
        "borrowing traversal is unsupported for family {}",
        family.descriptor().name
    ))
}

fn bound_as_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match bound {
        Bound::Included(value) => Bound::Included(value.as_slice()),
        Bound::Excluded(value) => Bound::Excluded(value.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn value_u64(bytes: &[u8]) -> Result<u64, StorageError> {
    key_u64(bytes)
}

fn value_unit(bytes: &[u8]) -> Result<(), StorageError> {
    match Codec::Unit.decode(bytes).map_err(codec_error)? {
        DecodedValue::Unit => Ok(()),
        _ => unreachable!("unit codec returned another logical kind"),
    }
}

fn decode_meta_u64(bytes: &[u8], key: &'static str) -> Result<u64, StorageError> {
    match Codec::U64.decode(bytes).map_err(|error| match error {
        CodecError::InvalidWidth { .. } => {
            StorageError::Corrupt(format!("meta[{key}] not 8 bytes"))
        }
        other => codec_error(other),
    })? {
        DecodedValue::U64(value) => Ok(value),
        _ => Err(StorageError::Corrupt(format!(
            "meta[{key}] has the wrong logical type"
        ))),
    }
}

pub(crate) struct RedbTraversal<R> {
    entry: Option<RedbTraversalEntry>,
    range: Option<RedbTraversalRange>,
    retention: Option<R>,
}

enum RedbTraversalRange {
    OutAdj(redb::Range<'static, &'static [u8; 20], u64>),
    InAdj(redb::Range<'static, &'static [u8; 20], u64>),
    LabelIndex(redb::Range<'static, &'static [u8; 12], ()>),
    Nodes(redb::Range<'static, u64, &'static [u8]>),
    PropIndex(redb::Range<'static, &'static [u8], ()>),
    OutPair(redb::Range<'static, &'static [u8; 28], ()>),
    Degree(redb::Range<'static, &'static [u8; 13], u64>),
    SelfLoopDegree(redb::Range<'static, &'static [u8; 12], u64>),
    NameRev(redb::Range<'static, u32, &'static str>),
    IndexByDefinition(redb::Range<'static, &'static [u8; 8], &'static [u8; 8]>),
    Meta(redb::Range<'static, &'static str, &'static [u8]>),
    StatReltypeCount(redb::Range<'static, u32, u64>),
    IndexCatalog(redb::Range<'static, &'static [u8; 8], &'static [u8]>),
    IndexJobs(redb::Range<'static, u32, &'static [u8]>),
}

enum RedbTraversalEntry {
    Adj {
        key: redb::AccessGuard<'static, &'static [u8; 20]>,
        value: [u8; 8],
    },
    LabelIndex(redb::AccessGuard<'static, &'static [u8; 12]>),
    Nodes {
        key: [u8; 8],
        value: redb::AccessGuard<'static, &'static [u8]>,
    },
    PropIndex(redb::AccessGuard<'static, &'static [u8]>),
    OutPair(redb::AccessGuard<'static, &'static [u8; 28]>),
    Degree {
        key: redb::AccessGuard<'static, &'static [u8; 13]>,
        value: [u8; 8],
    },
    SelfLoopDegree {
        key: redb::AccessGuard<'static, &'static [u8; 12]>,
        value: [u8; 8],
    },
    NameRev {
        key: [u8; 4],
        value: redb::AccessGuard<'static, &'static str>,
    },
    IndexByDefinition {
        key: redb::AccessGuard<'static, &'static [u8; 8]>,
        value: redb::AccessGuard<'static, &'static [u8; 8]>,
    },
    Meta {
        key: redb::AccessGuard<'static, &'static str>,
        value: redb::AccessGuard<'static, &'static [u8]>,
    },
    StatReltypeCount {
        key: [u8; 4],
        value: [u8; 8],
    },
    IndexCatalog {
        key: redb::AccessGuard<'static, &'static [u8; 8]>,
        value: redb::AccessGuard<'static, &'static [u8]>,
    },
    IndexJobs {
        key: [u8; 4],
        value: redb::AccessGuard<'static, &'static [u8]>,
    },
}

impl RedbTraversalEntry {
    fn as_lending(&self) -> TraversalEntry<'_> {
        match self {
            Self::Adj { key, value } => TraversalEntry::new(key.value(), value),
            Self::LabelIndex(key) => TraversalEntry::new(key.value(), &[]),
            Self::Nodes { key, value } => TraversalEntry::new(key, value.value()),
            Self::PropIndex(key) => TraversalEntry::new(key.value(), &[]),
            Self::OutPair(key) => TraversalEntry::new(key.value(), &[]),
            Self::Degree { key, value } => TraversalEntry::new(key.value(), value),
            Self::SelfLoopDegree { key, value } => TraversalEntry::new(key.value(), value),
            Self::NameRev { key, value } => TraversalEntry::new(key, value.value().as_bytes()),
            Self::IndexByDefinition { key, value } => {
                TraversalEntry::new(key.value(), value.value())
            }
            Self::Meta { key, value } => TraversalEntry::new(key.value().as_bytes(), value.value()),
            Self::StatReltypeCount { key, value } => TraversalEntry::new(key, value),
            Self::IndexCatalog { key, value } => TraversalEntry::new(key.value(), value.value()),
            Self::IndexJobs { key, value } => TraversalEntry::new(key, value.value()),
        }
    }
}

impl<R> OwnedTraversal for RedbTraversal<R> {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError> {
        drop(self.entry.take());

        let next = match self
            .range
            .as_mut()
            .expect("live traversal retains its range")
        {
            RedbTraversalRange::OutAdj(range) | RedbTraversalRange::InAdj(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, value)| RedbTraversalEntry::Adj {
                    key,
                    value: value.value().to_be_bytes(),
                }),
            RedbTraversalRange::LabelIndex(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, _value)| RedbTraversalEntry::LabelIndex(key)),
            RedbTraversalRange::Nodes(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbTraversalEntry::Nodes {
                        key: key.value().to_be_bytes(),
                        value,
                    }
                })
            }
            RedbTraversalRange::PropIndex(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, _value)| RedbTraversalEntry::PropIndex(key)),
            RedbTraversalRange::OutPair(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, _value)| RedbTraversalEntry::OutPair(key)),
            RedbTraversalRange::Degree(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbTraversalEntry::Degree {
                        key,
                        value: value.value().to_be_bytes(),
                    }
                })
            }
            RedbTraversalRange::SelfLoopDegree(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbTraversalEntry::SelfLoopDegree {
                        key,
                        value: value.value().to_be_bytes(),
                    }
                })
            }
            RedbTraversalRange::NameRev(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbTraversalEntry::NameRev {
                        key: key.value().to_be_bytes(),
                        value,
                    }
                })
            }
            RedbTraversalRange::IndexByDefinition(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, value)| RedbTraversalEntry::IndexByDefinition { key, value }),
            RedbTraversalRange::Meta(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, value)| RedbTraversalEntry::Meta { key, value }),
            RedbTraversalRange::StatReltypeCount(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbTraversalEntry::StatReltypeCount {
                        key: key.value().to_be_bytes(),
                        value: value.value().to_be_bytes(),
                    }
                })
            }
            RedbTraversalRange::IndexCatalog(range) => range
                .next()
                .transpose()
                .map_err(io)?
                .map(|(key, value)| RedbTraversalEntry::IndexCatalog { key, value }),
            RedbTraversalRange::IndexJobs(range) => {
                range.next().transpose().map_err(io)?.map(|(key, value)| {
                    RedbTraversalEntry::IndexJobs {
                        key: key.value().to_be_bytes(),
                        value,
                    }
                })
            }
        };
        self.entry = next;
        Ok(self.entry.as_ref().map(RedbTraversalEntry::as_lending))
    }
}

impl<R> Drop for RedbTraversal<R> {
    fn drop(&mut self) {
        drop(self.entry.take());
        drop(self.range.take());
        drop(self.retention.take());
    }
}

/// A selected owned snapshot (Phase R Slice 5 sub-slice 5f Story 3): a redb read transaction plus an
/// opaque, `Clone`-able retention token `R`, generic so the same shape backs both ordinary storage
/// (`R = Arc<SnapshotPin>`) and open-time family validation (`R = ()`, Story 5). `Drop` releases the
/// raw transaction **before** the retention token, mirroring [`RedbTraversal`]'s own ordering.
pub(crate) struct RedbSnapshot<R> {
    txn: Option<redb::ReadTransaction>,
    retention: Option<R>,
}

impl<R> RedbSnapshot<R> {
    pub(crate) fn new(txn: redb::ReadTransaction, retention: R) -> Self {
        Self {
            txn: Some(txn),
            retention: Some(retention),
        }
    }

    fn txn(&self) -> &redb::ReadTransaction {
        self.txn
            .as_ref()
            .expect("redb snapshot transaction accessed after release")
    }

    /// Consuming reclaim of the raw transaction, discarding the retention token. Narrowly scoped to
    /// the one momentary `R = ()` probe `Database::lease_snapshot` opens to read `commit_seq` through
    /// the neutral boundary before the real pin exists -- not a general escape hatch.
    pub(crate) fn into_txn(mut self) -> redb::ReadTransaction {
        self.txn
            .take()
            .expect("redb snapshot transaction accessed after release")
    }

    /// Confirm `family`'s persisted table exists with the expected shape, against the private
    /// [`definitions`] this adapter alone knows about. Structurally identical to
    /// [`RedbInitializationSession::initialize_family`], but a read-only open (never creates a
    /// table) rather than a write-mode open (which auto-creates one if absent). A missing table or
    /// one of the wrong shape is a typed migration-required rejection; any other table error stays
    /// an I/O error.
    pub(crate) fn validate_family(&self, family: CfId) -> Result<(), StorageError> {
        open_family(self.txn(), family).map_err(|error| family_validation_error(family, error))
    }
}

impl<R: Clone> RedbSnapshot<R> {
    fn retention(&self) -> R {
        self.retention
            .as_ref()
            .expect("redb snapshot retention accessed after release")
            .clone()
    }
}

impl<R> Drop for RedbSnapshot<R> {
    fn drop(&mut self) {
        drop(self.txn.take());
        drop(self.retention.take());
    }
}

impl<R: Clone + Send + 'static> SnapshotTraversal for RedbSnapshot<R> {
    type Cursor = RedbTraversal<R>;

    fn traverse(
        &self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor, StorageError> {
        let range = match family {
            CfId::OutAdj | CfId::InAdj => {
                let definition = if family == CfId::OutAdj {
                    definitions::OUT_ADJ
                } else {
                    definitions::IN_ADJ
                };
                let table = self.txn().open_table(definition).map_err(table_error)?;
                let start = encode_fixed_bound::<20>(family, bounds.start)?;
                let end = encode_fixed_bound::<20>(family, bounds.end)?;
                let range = table
                    .range::<&[u8; 20]>((start.as_ref(), end.as_ref()))
                    .map_err(io)?;
                if family == CfId::OutAdj {
                    RedbTraversalRange::OutAdj(range)
                } else {
                    RedbTraversalRange::InAdj(range)
                }
            }
            CfId::LabelIndex => {
                let table = self
                    .txn()
                    .open_table(definitions::LABEL_INDEX)
                    .map_err(table_error)?;
                let start = encode_fixed_bound::<12>(family, bounds.start)?;
                let end = encode_fixed_bound::<12>(family, bounds.end)?;
                RedbTraversalRange::LabelIndex(
                    table
                        .range::<&[u8; 12]>((start.as_ref(), end.as_ref()))
                        .map_err(io)?,
                )
            }
            CfId::Nodes | CfId::Edges => {
                let definition = if family == CfId::Nodes {
                    definitions::NODES
                } else {
                    definitions::EDGES
                };
                let table = self.txn().open_table(definition).map_err(table_error)?;
                let start = encode_u64_bound(family, bounds.start)?;
                let end = encode_u64_bound(family, bounds.end)?;
                RedbTraversalRange::Nodes(table.range::<u64>((start, end)).map_err(io)?)
            }
            CfId::PropIndex => {
                let table = self
                    .txn()
                    .open_table(definitions::PROP_INDEX)
                    .map_err(table_error)?;
                let start = encode_bytes_bound(family, bounds.start)?;
                let end = encode_bytes_bound(family, bounds.end)?;
                RedbTraversalRange::PropIndex(
                    table
                        .range::<&[u8]>((bound_as_slice(&start), bound_as_slice(&end)))
                        .map_err(io)?,
                )
            }
            CfId::OutPair => {
                let table = self
                    .txn()
                    .open_table(definitions::OUT_PAIR)
                    .map_err(table_error)?;
                let start = encode_fixed_bound::<28>(family, bounds.start)?;
                let end = encode_fixed_bound::<28>(family, bounds.end)?;
                RedbTraversalRange::OutPair(
                    table
                        .range::<&[u8; 28]>((start.as_ref(), end.as_ref()))
                        .map_err(io)?,
                )
            }
            CfId::Degree => {
                let table = self
                    .txn()
                    .open_table(definitions::DEGREE)
                    .map_err(table_error)?;
                let start = encode_fixed_bound::<13>(family, bounds.start)?;
                let end = encode_fixed_bound::<13>(family, bounds.end)?;
                RedbTraversalRange::Degree(
                    table
                        .range::<&[u8; 13]>((start.as_ref(), end.as_ref()))
                        .map_err(io)?,
                )
            }
            CfId::SelfLoopDegree => {
                let table = self
                    .txn()
                    .open_table(definitions::SELF_LOOP_DEGREE)
                    .map_err(table_error)?;
                let start = encode_fixed_bound::<12>(family, bounds.start)?;
                let end = encode_fixed_bound::<12>(family, bounds.end)?;
                RedbTraversalRange::SelfLoopDegree(
                    table
                        .range::<&[u8; 12]>((start.as_ref(), end.as_ref()))
                        .map_err(io)?,
                )
            }
            CfId::LabelRev | CfId::ReltypeRev | CfId::PropkeyRev => {
                let definition = match family {
                    CfId::LabelRev => definitions::LABEL_REV,
                    CfId::ReltypeRev => definitions::RELTYPE_REV,
                    _ => definitions::PROPKEY_REV,
                };
                let table = self.txn().open_table(definition).map_err(table_error)?;
                let start = encode_u32_bound(family, bounds.start)?;
                let end = encode_u32_bound(family, bounds.end)?;
                RedbTraversalRange::NameRev(table.range::<u32>((start, end)).map_err(io)?)
            }
            CfId::IndexByDefinition => {
                let table = self
                    .txn()
                    .open_table(definitions::INDEX_BY_DEFINITION)
                    .map_err(table_error)?;
                let start = encode_fixed_bound::<8>(family, bounds.start)?;
                let end = encode_fixed_bound::<8>(family, bounds.end)?;
                RedbTraversalRange::IndexByDefinition(
                    table
                        .range::<&[u8; 8]>((start.as_ref(), end.as_ref()))
                        .map_err(io)?,
                )
            }
            CfId::Meta => {
                let table = self
                    .txn()
                    .open_table(definitions::META)
                    .map_err(table_error)?;
                let start = encode_utf8_bound(family, bounds.start)?;
                let end = encode_utf8_bound(family, bounds.end)?;
                RedbTraversalRange::Meta(
                    table
                        .range::<&str>((bound_as_str(&start), bound_as_str(&end)))
                        .map_err(io)?,
                )
            }
            CfId::StatReltypeCount => {
                let table = self
                    .txn()
                    .open_table(definitions::STAT_RELTYPE_COUNT)
                    .map_err(table_error)?;
                let start = encode_u32_bound(family, bounds.start)?;
                let end = encode_u32_bound(family, bounds.end)?;
                RedbTraversalRange::StatReltypeCount(table.range::<u32>((start, end)).map_err(io)?)
            }
            CfId::IndexCatalog => {
                let table = self
                    .txn()
                    .open_table(definitions::INDEX_CATALOG)
                    .map_err(table_error)?;
                let start = encode_fixed_bound::<8>(family, bounds.start)?;
                let end = encode_fixed_bound::<8>(family, bounds.end)?;
                RedbTraversalRange::IndexCatalog(
                    table
                        .range::<&[u8; 8]>((start.as_ref(), end.as_ref()))
                        .map_err(io)?,
                )
            }
            CfId::IndexJobs => {
                let table = self
                    .txn()
                    .open_table(definitions::INDEX_JOBS)
                    .map_err(table_error)?;
                let start = encode_u32_bound(family, bounds.start)?;
                let end = encode_u32_bound(family, bounds.end)?;
                RedbTraversalRange::IndexJobs(table.range::<u32>((start, end)).map_err(io)?)
            }
            _ => {
                return Err(StorageError::Codec(format!(
                    "snapshot traversal is unsupported for family {}",
                    family.descriptor().name
                )));
            }
        };
        Ok(RedbTraversal {
            entry: None,
            range: Some(range),
            retention: Some(self.retention()),
        })
    }

    fn entry_count(&self, family: CfId) -> Result<u64, StorageError> {
        let count = match family {
            CfId::LabelRev => self
                .txn()
                .open_table(definitions::LABEL_REV)
                .map_err(table_error)?
                .len(),
            CfId::ReltypeRev => self
                .txn()
                .open_table(definitions::RELTYPE_REV)
                .map_err(table_error)?
                .len(),
            CfId::PropkeyRev => self
                .txn()
                .open_table(definitions::PROPKEY_REV)
                .map_err(table_error)?
                .len(),
            CfId::IndexByDefinition => self
                .txn()
                .open_table(definitions::INDEX_BY_DEFINITION)
                .map_err(table_error)?
                .len(),
            CfId::Edges => self
                .txn()
                .open_table(definitions::EDGES)
                .map_err(table_error)?
                .len(),
            CfId::Nodes => self
                .txn()
                .open_table(definitions::NODES)
                .map_err(table_error)?
                .len(),
            CfId::OutAdj => self
                .txn()
                .open_table(definitions::OUT_ADJ)
                .map_err(table_error)?
                .len(),
            CfId::InAdj => self
                .txn()
                .open_table(definitions::IN_ADJ)
                .map_err(table_error)?
                .len(),
            CfId::OutPair => self
                .txn()
                .open_table(definitions::OUT_PAIR)
                .map_err(table_error)?
                .len(),
            CfId::Degree => self
                .txn()
                .open_table(definitions::DEGREE)
                .map_err(table_error)?
                .len(),
            CfId::SelfLoopDegree => self
                .txn()
                .open_table(definitions::SELF_LOOP_DEGREE)
                .map_err(table_error)?
                .len(),
            CfId::LabelIndex => self
                .txn()
                .open_table(definitions::LABEL_INDEX)
                .map_err(table_error)?
                .len(),
            CfId::StatLabelCount => self
                .txn()
                .open_table(definitions::STAT_LABEL_COUNT)
                .map_err(table_error)?
                .len(),
            CfId::StatReltypeCount => self
                .txn()
                .open_table(definitions::STAT_RELTYPE_COUNT)
                .map_err(table_error)?
                .len(),
            _ => {
                return Err(StorageError::Codec(format!(
                    "snapshot entry count is unsupported for family {}",
                    family.descriptor().name
                )));
            }
        };
        count.map_err(io)
    }
}

impl<R> SnapshotDiagnostics for RedbSnapshot<R> {
    fn family_stored_bytes(&self, family: CfId) -> Result<u64, StorageError> {
        macro_rules! stored_bytes {
            ($definition:expr) => {{
                let stats = self
                    .txn()
                    .open_table($definition)
                    .map_err(table_error)?
                    .stats()
                    .map_err(io)?;
                stats.stored_bytes() + stats.metadata_bytes()
            }};
        }
        let bytes = match family {
            CfId::Nodes => stored_bytes!(definitions::NODES),
            CfId::Edges => stored_bytes!(definitions::EDGES),
            CfId::OutAdj => stored_bytes!(definitions::OUT_ADJ),
            CfId::InAdj => stored_bytes!(definitions::IN_ADJ),
            CfId::OutPair => stored_bytes!(definitions::OUT_PAIR),
            CfId::LabelIndex => stored_bytes!(definitions::LABEL_INDEX),
            CfId::Degree => stored_bytes!(definitions::DEGREE),
            CfId::SelfLoopDegree => stored_bytes!(definitions::SELF_LOOP_DEGREE),
            CfId::StatLabelCount => stored_bytes!(definitions::STAT_LABEL_COUNT),
            CfId::StatReltypeCount => stored_bytes!(definitions::STAT_RELTYPE_COUNT),
            CfId::PropIndex => stored_bytes!(definitions::PROP_INDEX),
            _ => {
                return Err(StorageError::Codec(format!(
                    "snapshot stored-bytes diagnostic is unsupported for family {}",
                    family.descriptor().name
                )));
            }
        };
        Ok(bytes)
    }
}

fn encode_fixed_bound<const N: usize>(
    family: CfId,
    bound: TraversalBound<'_>,
) -> Result<Bound<[u8; N]>, StorageError> {
    let encode = |value| {
        let encoded = family.descriptor().key.encode(value).map_err(codec_error)?;
        encoded.as_bytes().try_into().map_err(|_| {
            codec_error(CodecError::InvalidWidth {
                codec: family.descriptor().key,
                expected: N,
                actual: encoded.as_bytes().len(),
            })
        })
    };

    match bound {
        TraversalBound::Included(value) => encode(value).map(Bound::Included),
        TraversalBound::Excluded(value) => encode(value).map(Bound::Excluded),
        TraversalBound::Unbounded => Ok(Bound::Unbounded),
    }
}

fn encode_u64_bound(family: CfId, bound: TraversalBound<'_>) -> Result<Bound<u64>, StorageError> {
    let encode = |value| {
        family
            .descriptor()
            .key
            .encode(value)
            .map_err(codec_error)
            .and_then(|encoded| key_u64(encoded.as_bytes()))
    };

    match bound {
        TraversalBound::Included(value) => encode(value).map(Bound::Included),
        TraversalBound::Excluded(value) => encode(value).map(Bound::Excluded),
        TraversalBound::Unbounded => Ok(Bound::Unbounded),
    }
}

fn encode_u32_bound(family: CfId, bound: TraversalBound<'_>) -> Result<Bound<u32>, StorageError> {
    let encode = |value| {
        family
            .descriptor()
            .key
            .encode(value)
            .map_err(codec_error)
            .and_then(|encoded| key_u32(encoded.as_bytes()))
    };

    match bound {
        TraversalBound::Included(value) => encode(value).map(Bound::Included),
        TraversalBound::Excluded(value) => encode(value).map(Bound::Excluded),
        TraversalBound::Unbounded => Ok(Bound::Unbounded),
    }
}

fn encode_bytes_bound(
    family: CfId,
    bound: TraversalBound<'_>,
) -> Result<Bound<Vec<u8>>, StorageError> {
    let encode = |value| {
        family
            .descriptor()
            .key
            .encode(value)
            .map(|encoded| encoded.as_bytes().to_vec())
            .map_err(codec_error)
    };

    match bound {
        TraversalBound::Included(value) => encode(value).map(Bound::Included),
        TraversalBound::Excluded(value) => encode(value).map(Bound::Excluded),
        TraversalBound::Unbounded => Ok(Bound::Unbounded),
    }
}

fn encode_utf8_bound(
    family: CfId,
    bound: TraversalBound<'_>,
) -> Result<Bound<String>, StorageError> {
    let encode = |value| {
        family
            .descriptor()
            .key
            .encode(value)
            .map_err(codec_error)
            .and_then(|encoded| {
                std::str::from_utf8(encoded.as_bytes())
                    .map(str::to_owned)
                    .map_err(|error| StorageError::Codec(error.to_string()))
            })
    };

    match bound {
        TraversalBound::Included(value) => encode(value).map(Bound::Included),
        TraversalBound::Excluded(value) => encode(value).map(Bound::Excluded),
        TraversalBound::Unbounded => Ok(Bound::Unbounded),
    }
}

fn bound_as_str(bound: &Bound<String>) -> Bound<&str> {
    match bound {
        Bound::Included(value) => Bound::Included(value.as_str()),
        Bound::Excluded(value) => Bound::Excluded(value.as_str()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

pub(crate) enum RedbValueGuard {
    U32([u8; 4]),
    U64([u8; 8]),
    Utf8(redb::AccessGuard<'static, &'static str>),
    Unit,
    Fixed8(redb::AccessGuard<'static, &'static [u8; 8]>),
    Bytes(redb::AccessGuard<'static, &'static [u8]>),
}

impl ValueGuard for RedbValueGuard {
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::U32(value) => value,
            Self::U64(value) => value,
            Self::Utf8(value) => value.value().as_bytes(),
            Self::Unit => &[],
            Self::Fixed8(value) => value.value(),
            Self::Bytes(value) => value.value(),
        }
    }
}

impl<R> PointRead for RedbSnapshot<R> {
    type Guard = RedbValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        point_get(self.txn(), family, key)
    }
}

/// The selected initialization session (Phase R Slice 5 sub-slice 5f Story 4): one Immediate raw
/// write transaction over the private [`definitions`] table set, opened once by
/// `Database::initialize_fresh_database` and committed exactly once. Deliberately separate from
/// [`RedbWriteSession`]: `WriteSession::commit`'s read-then-increment `commit_seq` semantics would
/// turn a freshly written `0` into `1`, whereas fresh initialization's one raw commit must leave
/// `commit_seq == 0` untouched.
pub(crate) struct RedbInitializationSession {
    txn: redb::WriteTransaction,
}

impl RedbInitializationSession {
    /// Takes the selected owner rather than a raw `redb::Database` (Phase R Slice 5 sub-slice 5f
    /// Story 6b): `RedbInitializationSession` and `RedbDatabaseOwner` are sibling types in this same
    /// module, so this reads `owner`'s private `inner` field directly -- no accessor is exposed for
    /// it, narrower than any `pub`/`pub(crate)` accessor could be.
    pub(crate) fn begin(owner: &RedbDatabaseOwner) -> Result<Self, StorageError> {
        let mut txn = owner.inner.begin_write().map_err(io)?;
        txn.set_durability(redb::Durability::Immediate)
            .map_err(io)?;
        Ok(Self { txn })
    }
}

impl InitializationSession for RedbInitializationSession {
    /// Open `family`'s table once, auto-creating it -- structurally identical to
    /// [`validate_family`], but against a write transaction and the private [`definitions`] module
    /// rather than a read transaction and the still-public `tables` definitions ordinary open
    /// validation uses until Story 5.
    fn initialize_family(&self, family: CfId) -> Result<(), StorageError> {
        match family {
            CfId::Meta => drop(
                self.txn
                    .open_table(definitions::META)
                    .map_err(table_error)?,
            ),
            CfId::Nodes => drop(
                self.txn
                    .open_table(definitions::NODES)
                    .map_err(table_error)?,
            ),
            CfId::Edges => drop(
                self.txn
                    .open_table(definitions::EDGES)
                    .map_err(table_error)?,
            ),
            CfId::LabelFwd => drop(
                self.txn
                    .open_table(definitions::LABEL_FWD)
                    .map_err(table_error)?,
            ),
            CfId::LabelRev => drop(
                self.txn
                    .open_table(definitions::LABEL_REV)
                    .map_err(table_error)?,
            ),
            CfId::ReltypeFwd => drop(
                self.txn
                    .open_table(definitions::RELTYPE_FWD)
                    .map_err(table_error)?,
            ),
            CfId::ReltypeRev => drop(
                self.txn
                    .open_table(definitions::RELTYPE_REV)
                    .map_err(table_error)?,
            ),
            CfId::PropkeyFwd => drop(
                self.txn
                    .open_table(definitions::PROPKEY_FWD)
                    .map_err(table_error)?,
            ),
            CfId::PropkeyRev => drop(
                self.txn
                    .open_table(definitions::PROPKEY_REV)
                    .map_err(table_error)?,
            ),
            CfId::OutAdj => drop(
                self.txn
                    .open_table(definitions::OUT_ADJ)
                    .map_err(table_error)?,
            ),
            CfId::InAdj => drop(
                self.txn
                    .open_table(definitions::IN_ADJ)
                    .map_err(table_error)?,
            ),
            CfId::OutPair => drop(
                self.txn
                    .open_table(definitions::OUT_PAIR)
                    .map_err(table_error)?,
            ),
            CfId::LabelIndex => drop(
                self.txn
                    .open_table(definitions::LABEL_INDEX)
                    .map_err(table_error)?,
            ),
            CfId::Degree => drop(
                self.txn
                    .open_table(definitions::DEGREE)
                    .map_err(table_error)?,
            ),
            CfId::StatLabelCount => drop(
                self.txn
                    .open_table(definitions::STAT_LABEL_COUNT)
                    .map_err(table_error)?,
            ),
            CfId::StatReltypeCount => drop(
                self.txn
                    .open_table(definitions::STAT_RELTYPE_COUNT)
                    .map_err(table_error)?,
            ),
            CfId::SelfLoopDegree => drop(
                self.txn
                    .open_table(definitions::SELF_LOOP_DEGREE)
                    .map_err(table_error)?,
            ),
            CfId::IndexByDefinition => drop(
                self.txn
                    .open_table(definitions::INDEX_BY_DEFINITION)
                    .map_err(table_error)?,
            ),
            CfId::IndexCatalog => drop(
                self.txn
                    .open_table(definitions::INDEX_CATALOG)
                    .map_err(table_error)?,
            ),
            CfId::PropIndex => drop(
                self.txn
                    .open_table(definitions::PROP_INDEX)
                    .map_err(table_error)?,
            ),
            CfId::IndexNextGeneration => drop(
                self.txn
                    .open_table(definitions::INDEX_NEXT_GENERATION)
                    .map_err(table_error)?,
            ),
            CfId::StatIndexEntryCount => drop(
                self.txn
                    .open_table(definitions::STAT_INDEX_ENTRY_COUNT)
                    .map_err(table_error)?,
            ),
            CfId::StatIndexDistinctCount => drop(
                self.txn
                    .open_table(definitions::STAT_INDEX_DISTINCT_COUNT)
                    .map_err(table_error)?,
            ),
            CfId::IndexJobs => drop(
                self.txn
                    .open_table(definitions::INDEX_JOBS)
                    .map_err(table_error)?,
            ),
        }
        Ok(())
    }

    /// Scoped to `CfId::Meta` -- its only real caller (`Database::write_fresh_meta`) never writes
    /// any other family during initialization.
    fn logical_put(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError> {
        match family {
            CfId::Meta => {
                let key_encoded = family.descriptor().key.encode(key).map_err(codec_error)?;
                let value_encoded = family
                    .descriptor()
                    .value
                    .encode(value)
                    .map_err(codec_error)?;
                self.txn
                    .open_table(definitions::META)
                    .map_err(table_error)?
                    .insert(key_utf8(key_encoded.as_bytes())?, value_encoded.as_bytes())
                    .map_err(io)?;
                Ok(())
            }
            _ => Err(StorageError::Codec(format!(
                "initialization logical put is unsupported for family {}",
                family.descriptor().name
            ))),
        }
    }

    fn commit(self) -> Result<(), StorageError> {
        self.txn.commit().map_err(io)
    }
}

/// The selected database owner (Phase R Slice 5 sub-slice 5f Stories 6a-6b): the only production
/// type containing `redb::Database`. `DatabaseInner.owner` stores this directly.
pub(crate) struct RedbDatabaseOwner {
    inner: redb::Database,
}

impl DatabaseOwner for RedbDatabaseOwner {
    fn create(target: &DatabaseTarget, cache_size: usize) -> Result<Self, StorageError> {
        let path = target.path();
        let inner = redb::Builder::new()
            .set_cache_size(cache_size)
            .create(path)
            .map_err(|e| busy_or_io(path, e))?;
        Ok(Self { inner })
    }

    fn open(target: &DatabaseTarget, cache_size: usize) -> Result<Self, StorageError> {
        let path = target.path();
        let inner = redb::Builder::new()
            .set_cache_size(cache_size)
            .open(path)
            .map_err(|e| busy_or_io(path, e))?;
        let txn = inner.begin_read().map_err(io)?;
        table_inventory(
            || {
                txn.list_tables()
                    .map(|tables| tables.map(|handle| handle.name().to_owned()).collect())
            },
            || {
                txn.list_multimap_tables()
                    .map(|tables| tables.map(|handle| handle.name().to_owned()).collect())
            },
        )
        .map_err(layout_rejection)?;
        // The metadata table is read before any other family is validated, so a wrongly typed one
        // is a typed layout finding here and not an engine error from the metadata read.
        open_family(&txn, CfId::Meta)
            .map_err(|error| family_validation_error(CfId::Meta, error))?;
        drop(txn);
        Ok(Self { inner })
    }

    fn begin_read(&self) -> Result<SelectedSnapshot<()>, StorageError> {
        let txn = self.inner.begin_read().map_err(io)?;
        Ok(RedbSnapshot::new(txn, ()))
    }

    fn begin_write(&self) -> Result<SelectedWriteSession<'_>, StorageError> {
        RedbWriteSession::begin(&self.inner)
    }

    fn maintain(&mut self) -> Result<MaintenanceOutcome, StorageError> {
        maintain_to_fixed_point(|| self.inner.compact().map_err(io))
    }

    fn backend_measurements(
        &self,
        snapshot: &impl SnapshotDiagnostics,
    ) -> Result<BackendMeasurements, StorageError> {
        redb_backend_measurements(snapshot)
    }
}

fn redb_backend_measurements(
    snapshot: &impl SnapshotDiagnostics,
) -> Result<BackendMeasurements, StorageError> {
    let families = [
        CfId::Nodes,
        CfId::Edges,
        CfId::OutAdj,
        CfId::InAdj,
        CfId::OutPair,
        CfId::LabelIndex,
        CfId::Degree,
        CfId::SelfLoopDegree,
        CfId::StatLabelCount,
        CfId::StatReltypeCount,
        CfId::PropIndex,
    ];
    let mut stored_bytes = 0u64;
    for family in families {
        stored_bytes = stored_bytes
            .checked_add(snapshot.family_stored_bytes(family)?)
            .ok_or_else(|| StorageError::Io("backend stored-byte total overflowed".to_owned()))?;
    }
    Ok(BackendMeasurements {
        stored_bytes: MeasurementAvailability::Available(stored_bytes),
        live_bytes: MeasurementAvailability::Unavailable,
        wal_bytes: MeasurementAvailability::Unavailable,
        store_file_count: MeasurementAvailability::Unavailable,
    })
}

impl RedbDatabaseOwner {
    /// The Phase R Slice 6 neutral fault-injection entry point: opens `path` itself and wraps it in
    /// the one canonical, portable `RedbFaultBackend`, so no caller outside `kv::redb` ever names a
    /// `redb::StorageBackend` implementation. Gated by the non-default `fault-injection` feature (or
    /// `cfg(test)`): this is test-only surface, not part of the ordinary product build.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn create_with_fault_plan_for_test(
        path: &Path,
        cache_size: usize,
        plan: crate::kv::fault::FaultPlan,
    ) -> Result<Self, StorageError> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .map_err(io)?;
        let backend = fault::RedbFaultBackend::new(file, plan);
        let inner = redb::Builder::new()
            .set_cache_size(cache_size)
            .create_with_backend(backend)
            .map_err(io)?;
        Ok(Self { inner })
    }
}

/// Map a redb open/create error, surfacing its cross-process file-lock conflict as
/// [`StorageError::DatabaseBusy`] (the same error a same-process second open gets from the advisory
/// `PathLock`) so the busy contract is uniform regardless of which process holds the database.
/// Moved from `db.rs` (Phase R Slice 5 sub-slice 5f Story 6a) -- `RedbDatabaseOwner` is now the only
/// production caller of `Builder::create`/`Builder::open`, so this mapping belongs with it.
fn busy_or_io(path: &Path, e: redb::DatabaseError) -> StorageError {
    match e {
        redb::DatabaseError::DatabaseAlreadyOpen => StorageError::DatabaseBusy {
            path: path.to_path_buf(),
        },
        other => StorageError::Io(other.to_string()),
    }
}

fn point_get(
    txn: &redb::ReadTransaction,
    family: CfId,
    key: LogicalValue<'_>,
) -> Result<Option<RedbValueGuard>, StorageError> {
    let encoded = family.descriptor().key.encode(key).map_err(codec_error)?;
    let bytes = encoded.as_bytes();

    match family {
        CfId::Meta => txn
            .open_table(definitions::META)
            .map_err(table_error)?
            .get(key_utf8(bytes)?)
            .map_err(io)
            .map(|value| value.map(RedbValueGuard::Bytes)),
        CfId::Nodes => get_u64_bytes(txn, definitions::NODES, bytes),
        CfId::Edges => get_u64_bytes(txn, definitions::EDGES, bytes),
        CfId::LabelFwd => get_utf8_u32(txn, definitions::LABEL_FWD, bytes),
        CfId::LabelRev => get_u32_utf8(txn, definitions::LABEL_REV, bytes),
        CfId::ReltypeFwd => get_utf8_u32(txn, definitions::RELTYPE_FWD, bytes),
        CfId::ReltypeRev => get_u32_utf8(txn, definitions::RELTYPE_REV, bytes),
        CfId::PropkeyFwd => get_utf8_u32(txn, definitions::PROPKEY_FWD, bytes),
        CfId::PropkeyRev => get_u32_utf8(txn, definitions::PROPKEY_REV, bytes),
        CfId::OutAdj => txn
            .open_table(definitions::OUT_ADJ)
            .map_err(table_error)?
            .get(key_array::<20>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|guard| RedbValueGuard::U64(guard.value().to_be_bytes()))),
        CfId::InAdj => txn
            .open_table(definitions::IN_ADJ)
            .map_err(table_error)?
            .get(key_array::<20>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|guard| RedbValueGuard::U64(guard.value().to_be_bytes()))),
        CfId::OutPair => txn
            .open_table(definitions::OUT_PAIR)
            .map_err(table_error)?
            .get(key_array::<28>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|_| RedbValueGuard::Unit)),
        CfId::LabelIndex => txn
            .open_table(definitions::LABEL_INDEX)
            .map_err(table_error)?
            .get(key_array::<12>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|_| RedbValueGuard::Unit)),
        CfId::Degree => txn
            .open_table(definitions::DEGREE)
            .map_err(table_error)?
            .get(key_array::<13>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|guard| RedbValueGuard::U64(guard.value().to_be_bytes()))),
        CfId::StatLabelCount => get_u32_u64(txn, definitions::STAT_LABEL_COUNT, bytes),
        CfId::StatReltypeCount => get_u32_u64(txn, definitions::STAT_RELTYPE_COUNT, bytes),
        CfId::SelfLoopDegree => txn
            .open_table(definitions::SELF_LOOP_DEGREE)
            .map_err(table_error)?
            .get(key_array::<12>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|guard| RedbValueGuard::U64(guard.value().to_be_bytes()))),
        CfId::IndexByDefinition => txn
            .open_table(definitions::INDEX_BY_DEFINITION)
            .map_err(table_error)?
            .get(key_array::<8>(bytes)?)
            .map_err(io)
            .map(|value| value.map(RedbValueGuard::Fixed8)),
        CfId::IndexCatalog => txn
            .open_table(definitions::INDEX_CATALOG)
            .map_err(table_error)?
            .get(key_array::<8>(bytes)?)
            .map_err(io)
            .map(|value| value.map(RedbValueGuard::Bytes)),
        CfId::PropIndex => txn
            .open_table(definitions::PROP_INDEX)
            .map_err(table_error)?
            .get(bytes)
            .map_err(io)
            .map(|value| value.map(|_| RedbValueGuard::Unit)),
        CfId::IndexNextGeneration => txn
            .open_table(definitions::INDEX_NEXT_GENERATION)
            .map_err(table_error)?
            .get(key_u32(bytes)?)
            .map_err(io)
            .map(|value| value.map(|guard| RedbValueGuard::U32(guard.value().to_be_bytes()))),
        CfId::StatIndexEntryCount => txn
            .open_table(definitions::STAT_INDEX_ENTRY_COUNT)
            .map_err(table_error)?
            .get(key_array::<8>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|guard| RedbValueGuard::U64(guard.value().to_be_bytes()))),
        CfId::StatIndexDistinctCount => txn
            .open_table(definitions::STAT_INDEX_DISTINCT_COUNT)
            .map_err(table_error)?
            .get(key_array::<8>(bytes)?)
            .map_err(io)
            .map(|value| value.map(|guard| RedbValueGuard::U64(guard.value().to_be_bytes()))),
        CfId::IndexJobs => txn
            .open_table(definitions::INDEX_JOBS)
            .map_err(table_error)?
            .get(key_u32(bytes)?)
            .map_err(io)
            .map(|value| value.map(RedbValueGuard::Bytes)),
    }
}

fn get_u64_bytes(
    txn: &redb::ReadTransaction,
    definition: redb::TableDefinition<u64, &'static [u8]>,
    key: &[u8],
) -> Result<Option<RedbValueGuard>, StorageError> {
    txn.open_table(definition)
        .map_err(table_error)?
        .get(key_u64(key)?)
        .map_err(io)
        .map(|value| value.map(RedbValueGuard::Bytes))
}

fn get_utf8_u32(
    txn: &redb::ReadTransaction,
    definition: redb::TableDefinition<&'static str, u32>,
    key: &[u8],
) -> Result<Option<RedbValueGuard>, StorageError> {
    txn.open_table(definition)
        .map_err(table_error)?
        .get(key_utf8(key)?)
        .map_err(io)
        .map(|value| value.map(|guard| RedbValueGuard::U32(guard.value().to_be_bytes())))
}

fn get_u32_utf8(
    txn: &redb::ReadTransaction,
    definition: redb::TableDefinition<u32, &'static str>,
    key: &[u8],
) -> Result<Option<RedbValueGuard>, StorageError> {
    txn.open_table(definition)
        .map_err(table_error)?
        .get(key_u32(key)?)
        .map_err(io)
        .map(|value| value.map(RedbValueGuard::Utf8))
}

fn get_u32_u64(
    txn: &redb::ReadTransaction,
    definition: redb::TableDefinition<u32, u64>,
    key: &[u8],
) -> Result<Option<RedbValueGuard>, StorageError> {
    txn.open_table(definition)
        .map_err(table_error)?
        .get(key_u32(key)?)
        .map_err(io)
        .map(|value| value.map(|guard| RedbValueGuard::U64(guard.value().to_be_bytes())))
}

fn key_u32(bytes: &[u8]) -> Result<u32, StorageError> {
    match Codec::U32.decode(bytes).map_err(codec_error)? {
        DecodedValue::U32(value) => Ok(value),
        _ => unreachable!("u32 codec returned another logical kind"),
    }
}

fn key_u64(bytes: &[u8]) -> Result<u64, StorageError> {
    match Codec::U64.decode(bytes).map_err(codec_error)? {
        DecodedValue::U64(value) => Ok(value),
        _ => unreachable!("u64 codec returned another logical kind"),
    }
}

fn key_utf8(bytes: &[u8]) -> Result<&str, StorageError> {
    match Codec::Utf8.decode(bytes).map_err(codec_error)? {
        DecodedValue::Utf8(value) => Ok(value),
        _ => unreachable!("UTF-8 codec returned another logical kind"),
    }
}

fn key_array<const N: usize>(bytes: &[u8]) -> Result<&[u8; N], StorageError> {
    bytes.try_into().map_err(|_| {
        codec_error(CodecError::InvalidWidth {
            codec: match N {
                8 => Codec::Fixed8,
                12 => Codec::Fixed12,
                13 => Codec::Fixed13,
                20 => Codec::Fixed20,
                28 => Codec::Fixed28,
                _ => unreachable!("unsupported persisted fixed width"),
            },
            expected: N,
            actual: bytes.len(),
        })
    })
}

fn codec_error(error: CodecError) -> StorageError {
    StorageError::Codec(format!("{error:?}"))
}

/// Open `family`'s persisted table read-only with the shape this adapter expects, never creating it.
fn open_family(txn: &redb::ReadTransaction, family: CfId) -> Result<(), redb::TableError> {
    match family {
        CfId::Meta => drop(txn.open_table(definitions::META)?),
        CfId::Nodes => drop(txn.open_table(definitions::NODES)?),
        CfId::Edges => drop(txn.open_table(definitions::EDGES)?),
        CfId::LabelFwd => drop(txn.open_table(definitions::LABEL_FWD)?),
        CfId::LabelRev => drop(txn.open_table(definitions::LABEL_REV)?),
        CfId::ReltypeFwd => drop(txn.open_table(definitions::RELTYPE_FWD)?),
        CfId::ReltypeRev => drop(txn.open_table(definitions::RELTYPE_REV)?),
        CfId::PropkeyFwd => drop(txn.open_table(definitions::PROPKEY_FWD)?),
        CfId::PropkeyRev => drop(txn.open_table(definitions::PROPKEY_REV)?),
        CfId::OutAdj => drop(txn.open_table(definitions::OUT_ADJ)?),
        CfId::InAdj => drop(txn.open_table(definitions::IN_ADJ)?),
        CfId::OutPair => drop(txn.open_table(definitions::OUT_PAIR)?),
        CfId::LabelIndex => drop(txn.open_table(definitions::LABEL_INDEX)?),
        CfId::Degree => drop(txn.open_table(definitions::DEGREE)?),
        CfId::StatLabelCount => drop(txn.open_table(definitions::STAT_LABEL_COUNT)?),
        CfId::StatReltypeCount => drop(txn.open_table(definitions::STAT_RELTYPE_COUNT)?),
        CfId::SelfLoopDegree => drop(txn.open_table(definitions::SELF_LOOP_DEGREE)?),
        CfId::IndexByDefinition => drop(txn.open_table(definitions::INDEX_BY_DEFINITION)?),
        CfId::IndexCatalog => drop(txn.open_table(definitions::INDEX_CATALOG)?),
        CfId::PropIndex => drop(txn.open_table(definitions::PROP_INDEX)?),
        CfId::IndexNextGeneration => drop(txn.open_table(definitions::INDEX_NEXT_GENERATION)?),
        CfId::StatIndexEntryCount => drop(txn.open_table(definitions::STAT_INDEX_ENTRY_COUNT)?),
        CfId::StatIndexDistinctCount => {
            drop(txn.open_table(definitions::STAT_INDEX_DISTINCT_COUNT)?)
        }
        CfId::IndexJobs => drop(txn.open_table(definitions::INDEX_JOBS)?),
    }
    Ok(())
}

/// Compare a file's table names to the layout: exactly the required ordinary tables and nothing
/// else. A listing failure is `Unreadable`; otherwise any required table that is absent (including
/// one present only as a multimap table) is `Missing`, which wins over `Extra`, the count of listed
/// names the layout does not define. Names are compared exactly, and on-disk names are never
/// carried in the finding.
fn table_inventory(
    list_tables: impl FnOnce() -> Result<Vec<String>, redb::StorageError>,
    list_multimap_tables: impl FnOnce() -> Result<Vec<String>, redb::StorageError>,
) -> Result<(), LayoutFinding> {
    let tables = list_tables().map_err(|_| LayoutFinding::Unreadable)?;
    let multimaps = list_multimap_tables().map_err(|_| LayoutFinding::Unreadable)?;

    let mut missing = 0u32;
    let mut first = None;
    for family in CfId::ALL {
        let name = family.descriptor().name;
        if !tables.iter().any(|listed| listed == name) {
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

    let unknown_tables = tables
        .iter()
        .filter(|listed| {
            !CfId::ALL
                .iter()
                .any(|family| family.descriptor().name == listed.as_str())
        })
        .count();
    let extra = unknown_tables.saturating_add(multimaps.len());
    if extra > 0 {
        return Err(LayoutFinding::Extra {
            count: u32::try_from(extra).unwrap_or(u32::MAX),
        });
    }
    Ok(())
}

/// The one error a layout finding becomes: a migration-required rejection of a redb file that
/// names this build's identity and the finding, with no schema or engine observation because the
/// metadata was not read.
fn layout_rejection(finding: LayoutFinding) -> StorageError {
    StorageError::migration_required(CompatibilityMismatch {
        intended: IntendedIdentity {
            engine: RedbDatabaseLifecycle::ENGINE,
            schema: u64::from(tables::SCHEMA_VERSION),
        },
        detected: DetectedIdentity {
            target_kind: Some(DatabaseTargetKind::File),
            engine: RecordedEngine::NotRead,
            schema: None,
            layout: finding,
        },
    })
}

/// Map a failure to open `family`'s table read-only: a table of the wrong shape is a layout
/// finding, a nonexistent one is a missing table, and anything else is an engine failure.
fn family_validation_error(family: CfId, error: redb::TableError) -> StorageError {
    let name = family.descriptor().name;
    match error {
        redb::TableError::TableTypeMismatch { .. }
        | redb::TableError::TableIsMultimap(_)
        | redb::TableError::TableIsNotMultimap(_)
        | redb::TableError::TypeDefinitionChanged { .. } => {
            layout_rejection(LayoutFinding::Mistyped { family: name })
        }
        redb::TableError::TableDoesNotExist(_) => layout_rejection(LayoutFinding::Missing {
            count: 1,
            first: name,
        }),
        other => table_error(other),
    }
}

fn table_error(error: redb::TableError) -> StorageError {
    StorageError::Io(error.to_string())
}

fn io(error: impl std::fmt::Display) -> StorageError {
    StorageError::Io(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, path::Path, sync::Arc};

    use grax_core::{DatabaseId, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
        TemporaryDatabaseTarget,
    };
    use redb::{MultimapTableHandle, ReadableDatabase, TableHandle};

    use crate::{
        kv::identity::{
            rejection_support::{
                assert_rejected_create_is_inert, assert_rejected_open_is_inert,
                assert_reopens_with_id, assert_shape_migration_required, assert_target_exists,
                marker_directory, tree_bytes, ScratchRoot, REDB_HEADER,
            },
            shaped_engine,
        },
        kv::lifecycle::SelectedDatabaseLifecycle,
        record::NodeRecord,
        CompatibilityMismatch, Database, DetectedIdentity, IntendedIdentity, LayoutFinding,
        RecordedEngine, SnapshotRead,
    };

    use super::*;

    #[test]
    fn maintenance_truth_table_is_bounded_and_preserves_errors() {
        let mut first_false_calls = 0;
        assert_eq!(
            maintain_to_fixed_point(|| {
                first_false_calls += 1;
                Ok(false)
            })
            .unwrap(),
            MaintenanceOutcome::AlreadyAtFixedPoint
        );
        assert_eq!(first_false_calls, 1);

        let mut changed_then_fixed = [true, false].into_iter();
        assert_eq!(
            maintain_to_fixed_point(|| Ok(changed_then_fixed.next().unwrap())).unwrap(),
            MaintenanceOutcome::WorkPerformed
        );
        assert!(changed_then_fixed.next().is_none());

        let mut bounded_calls = 0;
        assert_eq!(
            maintain_to_fixed_point(|| {
                bounded_calls += 1;
                Ok(true)
            })
            .unwrap(),
            MaintenanceOutcome::WorkPerformed
        );
        assert_eq!(bounded_calls, 8);

        let first_error =
            maintain_to_fixed_point(|| Err(StorageError::Io("first maintenance error".to_owned())))
                .unwrap_err();
        assert!(matches!(
            first_error,
            StorageError::Io(message) if message == "first maintenance error"
        ));

        let mut partial_calls = 0;
        let partial_error = maintain_to_fixed_point(|| {
            partial_calls += 1;
            if partial_calls == 1 {
                Ok(true)
            } else {
                Err(StorageError::Io("partial maintenance error".to_owned()))
            }
        })
        .unwrap_err();
        assert_eq!(partial_calls, 2);
        assert!(matches!(
            partial_error,
            StorageError::Io(message) if message == "partial maintenance error"
        ));
    }

    struct FakeSnapshotDiagnostics {
        bytes: u64,
        fail: bool,
        requested: std::sync::Mutex<Vec<CfId>>,
    }

    impl SnapshotDiagnostics for FakeSnapshotDiagnostics {
        fn family_stored_bytes(&self, family: CfId) -> Result<u64, StorageError> {
            self.requested.lock().unwrap().push(family);
            if self.fail {
                Err(StorageError::Io("injected stored-byte failure".to_owned()))
            } else {
                Ok(self.bytes)
            }
        }
    }

    #[test]
    fn backend_measurement_distinguishes_available_zero_unavailable_and_error() {
        let zero = FakeSnapshotDiagnostics {
            bytes: 0,
            fail: false,
            requested: std::sync::Mutex::new(Vec::new()),
        };
        let measurements = redb_backend_measurements(&zero).unwrap();
        assert_eq!(
            measurements.stored_bytes,
            MeasurementAvailability::Available(0)
        );
        assert_eq!(
            measurements.live_bytes,
            MeasurementAvailability::Unavailable
        );
        assert_eq!(measurements.wal_bytes, MeasurementAvailability::Unavailable);
        assert_eq!(
            measurements.store_file_count,
            MeasurementAvailability::Unavailable
        );
        let expected = vec![
            CfId::Nodes,
            CfId::Edges,
            CfId::OutAdj,
            CfId::InAdj,
            CfId::OutPair,
            CfId::LabelIndex,
            CfId::Degree,
            CfId::SelfLoopDegree,
            CfId::StatLabelCount,
            CfId::StatReltypeCount,
            CfId::PropIndex,
        ];
        assert_eq!(*zero.requested.lock().unwrap(), expected);

        let nonzero = FakeSnapshotDiagnostics {
            bytes: 7,
            fail: false,
            requested: std::sync::Mutex::new(Vec::new()),
        };
        assert_eq!(
            redb_backend_measurements(&nonzero).unwrap().stored_bytes,
            MeasurementAvailability::Available(77)
        );
        assert_eq!(*nonzero.requested.lock().unwrap(), expected);

        let failed = FakeSnapshotDiagnostics {
            bytes: 0,
            fail: true,
            requested: std::sync::Mutex::new(Vec::new()),
        };
        let error = redb_backend_measurements(&failed).unwrap_err();
        assert!(error.to_string().contains("injected stored-byte failure"));
        assert_eq!(*failed.requested.lock().unwrap(), vec![CfId::Nodes]);

        let overflow = FakeSnapshotDiagnostics {
            bytes: u64::MAX,
            fail: false,
            requested: std::sync::Mutex::new(Vec::new()),
        };
        let error = redb_backend_measurements(&overflow).unwrap_err();
        assert!(error.to_string().contains("stored-byte total overflowed"));
        assert_eq!(
            *overflow.requested.lock().unwrap(),
            vec![CfId::Nodes, CfId::Edges]
        );
    }

    #[derive(Clone, Copy)]
    enum FixtureDrift {
        None,
        MissingIndexJobs,
        WrongNodesValue,
        /// The schema version is 2, with the engine recorded.
        SchemaTwo,
        /// The engine key is absent.
        MissingEngine,
        /// The engine key names the other engine.
        WrongEngine,
        /// The `meta` table does not exist.
        MissingMeta,
        /// The `meta` table exists with a value type other than the one the layout defines.
        WrongMetaValue,
        /// One ordinary table the layout does not define.
        ExtraTable,
        /// One multimap table the layout does not define.
        ExtraMultimapTable,
    }

    const EXTRA_TABLE: redb::TableDefinition<&str, &[u8]> =
        redb::TableDefinition::new("extra_table");
    const EXTRA_MULTIMAP: redb::MultimapTableDefinition<&str, &str> =
        redb::MultimapTableDefinition::new("extra_multimap");

    fn node_record() -> NodeRecord {
        NodeRecord {
            labels: vec![LabelId(2)],
            props: BTreeMap::from([(PropKeyId(3), Value::Str("value".into()))]),
        }
    }

    fn create_exact_fixture(path: &Path, drift: FixtureDrift) {
        let db = redb::Database::create(path).unwrap();
        let w = db.begin_write().unwrap();

        if matches!(drift, FixtureDrift::WrongMetaValue) {
            let wrong = redb::TableDefinition::<&str, u64>::new("meta");
            let mut table = w.open_table(wrong).unwrap();
            table.insert(tables::M_SCHEMA_VERSION, 3).unwrap();
        } else if !matches!(drift, FixtureDrift::MissingMeta) {
            let mut table = w.open_table(definitions::META).unwrap();
            let schema = match drift {
                FixtureDrift::SchemaTwo => 2,
                _ => tables::SCHEMA_VERSION as u64,
            };
            table
                .insert(tables::M_SCHEMA_VERSION, &schema.to_be_bytes()[..])
                .unwrap();
            table
                .insert(tables::M_UUID, &0x0102_u128.to_be_bytes()[..])
                .unwrap();
            match drift {
                FixtureDrift::MissingEngine => {}
                FixtureDrift::WrongEngine => {
                    table
                        .insert(tables::M_STORAGE_ENGINE, &b"rocksdb"[..])
                        .unwrap();
                }
                _ => {
                    table
                        .insert(tables::M_STORAGE_ENGINE, &b"redb"[..])
                        .unwrap();
                }
            }
            table.insert("blob", &b"meta"[..]).unwrap();
        }
        match drift {
            FixtureDrift::WrongNodesValue => {
                let wrong = redb::TableDefinition::<u64, u64>::new("nodes");
                w.open_table(wrong).unwrap();
            }
            FixtureDrift::None
            | FixtureDrift::MissingIndexJobs
            | FixtureDrift::SchemaTwo
            | FixtureDrift::MissingEngine
            | FixtureDrift::WrongEngine
            | FixtureDrift::MissingMeta
            | FixtureDrift::WrongMetaValue
            | FixtureDrift::ExtraTable
            | FixtureDrift::ExtraMultimapTable => {
                let mut table = w.open_table(definitions::NODES).unwrap();
                let record = crate::record::encode(&node_record()).unwrap();
                table.insert(7, &record[..]).unwrap();
            }
        }
        {
            let mut table = w.open_table(definitions::EDGES).unwrap();
            table.insert(8, &b"edge"[..]).unwrap();
        }
        {
            let mut table = w.open_table(definitions::LABEL_FWD).unwrap();
            table.insert("Label", 1).unwrap();
        }
        {
            let mut table = w.open_table(definitions::LABEL_REV).unwrap();
            table.insert(1, "Label").unwrap();
        }
        {
            let mut table = w.open_table(definitions::RELTYPE_FWD).unwrap();
            table.insert("TYPE", 2).unwrap();
        }
        {
            let mut table = w.open_table(definitions::RELTYPE_REV).unwrap();
            table.insert(2, "TYPE").unwrap();
        }
        {
            let mut table = w.open_table(definitions::PROPKEY_FWD).unwrap();
            table.insert("prop", 3).unwrap();
        }
        {
            let mut table = w.open_table(definitions::PROPKEY_REV).unwrap();
            table.insert(3, "prop").unwrap();
        }
        {
            let mut table = w.open_table(definitions::OUT_ADJ).unwrap();
            table.insert(&[1; 20], 10).unwrap();
        }
        {
            let mut table = w.open_table(definitions::IN_ADJ).unwrap();
            table.insert(&[2; 20], 11).unwrap();
        }
        {
            let mut table = w.open_table(definitions::OUT_PAIR).unwrap();
            table.insert(&[3; 28], ()).unwrap();
        }
        {
            let mut table = w.open_table(definitions::LABEL_INDEX).unwrap();
            table.insert(&[4; 12], ()).unwrap();
        }
        {
            let mut table = w.open_table(definitions::DEGREE).unwrap();
            table.insert(&[5; 13], 12).unwrap();
        }
        {
            let mut table = w.open_table(definitions::STAT_LABEL_COUNT).unwrap();
            table.insert(2, 13).unwrap();
        }
        {
            let mut table = w.open_table(definitions::STAT_RELTYPE_COUNT).unwrap();
            table.insert(3, 14).unwrap();
        }
        {
            let mut table = w.open_table(definitions::SELF_LOOP_DEGREE).unwrap();
            table.insert(&[6; 12], 15).unwrap();
        }
        {
            let mut table = w.open_table(definitions::INDEX_BY_DEFINITION).unwrap();
            table.insert(&[7; 8], &[8; 8]).unwrap();
        }
        {
            let mut table = w.open_table(definitions::INDEX_CATALOG).unwrap();
            table.insert(&[9; 8], &b"catalog"[..]).unwrap();
        }
        {
            let mut table = w.open_table(definitions::PROP_INDEX).unwrap();
            table.insert(&b"prop"[..], ()).unwrap();
        }
        {
            let mut table = w.open_table(definitions::INDEX_NEXT_GENERATION).unwrap();
            table.insert(4, 5).unwrap();
        }
        {
            let mut table = w.open_table(definitions::STAT_INDEX_ENTRY_COUNT).unwrap();
            table.insert(&[10; 8], 16).unwrap();
        }
        {
            let mut table = w
                .open_table(definitions::STAT_INDEX_DISTINCT_COUNT)
                .unwrap();
            table.insert(&[11; 8], 17).unwrap();
        }
        if !matches!(drift, FixtureDrift::MissingIndexJobs) {
            let mut table = w.open_table(definitions::INDEX_JOBS).unwrap();
            table.insert(5, &b"job"[..]).unwrap();
        }
        match drift {
            FixtureDrift::ExtraTable => {
                let mut table = w.open_table(EXTRA_TABLE).unwrap();
                table.insert("key", &b"value"[..]).unwrap();
            }
            FixtureDrift::ExtraMultimapTable => {
                let mut table = w.open_multimap_table(EXTRA_MULTIMAP).unwrap();
                table.insert("key", "value").unwrap();
            }
            _ => {}
        }

        w.commit().unwrap();
        drop(db);
    }

    #[test]
    fn mutation_batch_operations_are_local_and_open_required_families_once() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mutation-batch-operations").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);

        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let session = RedbWriteSession::begin(raw).unwrap();
        {
            let mut batch = WriteSession::mutation_batch(&session).unwrap();
            let required = [
                CfId::Meta,
                CfId::Nodes,
                CfId::Edges,
                CfId::OutAdj,
                CfId::InAdj,
                CfId::OutPair,
                CfId::LabelIndex,
                CfId::Degree,
                CfId::StatLabelCount,
                CfId::StatReltypeCount,
                CfId::SelfLoopDegree,
                CfId::IndexByDefinition,
                CfId::IndexCatalog,
                CfId::PropIndex,
                CfId::StatIndexEntryCount,
                CfId::StatIndexDistinctCount,
                CfId::IndexJobs,
            ];
            for family in required {
                assert_eq!(batch.open_count(family), 1, "{family:?}");
            }
            for family in [
                CfId::LabelFwd,
                CfId::LabelRev,
                CfId::ReltypeFwd,
                CfId::ReltypeRev,
                CfId::PropkeyFwd,
                CfId::PropkeyRev,
                CfId::IndexNextGeneration,
            ] {
                assert_eq!(batch.open_count(family), 0, "{family:?}");
            }

            let key = LogicalValue::U64(99);
            assert!(batch.point_get(CfId::Nodes, key).unwrap().is_none());
            batch
                .blind_put(CfId::Nodes, key, LogicalValue::Bytes(b"one"))
                .unwrap();
            assert_eq!(
                batch
                    .point_get(CfId::Nodes, key)
                    .unwrap()
                    .unwrap()
                    .as_bytes(),
                b"one"
            );

            let prior = batch
                .put_with_prior(CfId::Nodes, key, LogicalValue::Bytes(b"two"))
                .unwrap()
                .unwrap();
            assert_eq!(prior.as_bytes(), b"one");
            assert_eq!(
                batch
                    .point_get(CfId::Nodes, key)
                    .unwrap()
                    .unwrap()
                    .as_bytes(),
                b"two"
            );

            batch.blind_delete(CfId::Nodes, key).unwrap();
            assert!(batch.point_get(CfId::Nodes, key).unwrap().is_none());
            assert!(batch
                .put_with_prior(CfId::Nodes, key, LogicalValue::Bytes(b"three"))
                .unwrap()
                .is_none());
            let prior = batch.delete_with_prior(CfId::Nodes, key).unwrap().unwrap();
            assert_eq!(prior.as_bytes(), b"three");
            assert!(batch.delete_with_prior(CfId::Nodes, key).unwrap().is_none());

            assert!(matches!(
                batch.point_get(CfId::Nodes, LogicalValue::Bytes(&[0; 7])),
                Err(StorageError::Codec(_))
            ));
            assert!(matches!(
                batch.blind_delete(CfId::OutAdj, LogicalValue::Bytes(&[0; 19])),
                Err(StorageError::Codec(_))
            ));
            assert!(matches!(
                batch.blind_put(
                    CfId::IndexNextGeneration,
                    LogicalValue::U32(1),
                    LogicalValue::U32(2),
                ),
                Err(StorageError::Codec(_))
            ));

            for family in required {
                assert_eq!(batch.open_count(family), 1, "{family:?}");
            }
        }
        WriteSession::rollback(session);

        let read = raw.begin_read().unwrap();
        assert!(read
            .open_table(definitions::NODES)
            .unwrap()
            .get(99)
            .unwrap()
            .is_none());
        drop(read);
        raw_owned.close().unwrap();
    }

    #[test]
    fn mutation_batch_core_only_skips_label_and_index_families() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mutation-batch-core-only").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);

        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let session = RedbWriteSession::begin(raw).unwrap();
        {
            let mut batch = WriteSession::mutation_batch_core_only(&session).unwrap();
            let core = [
                CfId::Meta,
                CfId::Nodes,
                CfId::Edges,
                CfId::OutAdj,
                CfId::InAdj,
                CfId::OutPair,
                CfId::Degree,
                CfId::StatReltypeCount,
                CfId::SelfLoopDegree,
            ];
            for family in core {
                assert_eq!(batch.open_count(family), 1, "{family:?}");
            }
            let skipped = [
                CfId::LabelIndex,
                CfId::StatLabelCount,
                CfId::IndexByDefinition,
                CfId::IndexCatalog,
                CfId::PropIndex,
                CfId::StatIndexEntryCount,
                CfId::StatIndexDistinctCount,
                CfId::IndexJobs,
            ];
            for family in skipped {
                assert_eq!(batch.open_count(family), 0, "{family:?}");
            }

            // A core family still works exactly as under the full batch.
            let key = LogicalValue::U64(99);
            assert!(batch.point_get(CfId::Nodes, key).unwrap().is_none());
            batch
                .blind_put(CfId::Nodes, key, LogicalValue::Bytes(b"one"))
                .unwrap();
            assert_eq!(
                batch
                    .point_get(CfId::Nodes, key)
                    .unwrap()
                    .unwrap()
                    .as_bytes(),
                b"one"
            );

            // Every skipped family fails closed with the same "unsupported" classification a
            // genuinely-never-opened family already uses -- not a panic, not a silent `None`/no-op.
            // Each (key, value) pair below matches that family's own real codec shape (`family.rs`)
            // exactly, so the assertion proves the *family-not-opened* fallback specifically, not
            // an unrelated key/value type-mismatch `Codec` error arriving for the wrong reason.
            let fixture: [(CfId, LogicalValue<'_>, LogicalValue<'_>); 8] = [
                (
                    CfId::LabelIndex,
                    LogicalValue::Bytes(&[0; 12]),
                    LogicalValue::Unit,
                ),
                (
                    CfId::StatLabelCount,
                    LogicalValue::U32(0),
                    LogicalValue::U64(0),
                ),
                (
                    CfId::IndexByDefinition,
                    LogicalValue::Bytes(&[0; 8]),
                    LogicalValue::Bytes(&[0; 8]),
                ),
                (
                    CfId::IndexCatalog,
                    LogicalValue::Bytes(&[0; 8]),
                    LogicalValue::Bytes(&[0; 4]),
                ),
                (
                    CfId::PropIndex,
                    LogicalValue::Bytes(&[0; 3]),
                    LogicalValue::Unit,
                ),
                (
                    CfId::StatIndexEntryCount,
                    LogicalValue::Bytes(&[0; 8]),
                    LogicalValue::U64(0),
                ),
                (
                    CfId::StatIndexDistinctCount,
                    LogicalValue::Bytes(&[0; 8]),
                    LogicalValue::U64(0),
                ),
                (
                    CfId::IndexJobs,
                    LogicalValue::U32(0),
                    LogicalValue::Bytes(&[0; 4]),
                ),
            ];
            for (family, key, value) in fixture {
                let expected = format!(
                    "mutation batch family {family:?} is outside the neutral mutation-batch boundary"
                );
                match batch.point_get(family, key) {
                    Err(StorageError::Codec(msg)) => {
                        assert_eq!(msg, expected, "{family:?} point_get: unexpected message")
                    }
                    other => panic!(
                        "{family:?} point_get: expected unsupported Codec error, got {}",
                        if other.is_ok() {
                            "Ok"
                        } else {
                            "a different error"
                        }
                    ),
                }
                match batch.blind_put(family, key, value) {
                    Err(StorageError::Codec(msg)) => {
                        assert_eq!(msg, expected, "{family:?} blind_put: unexpected message")
                    }
                    other => panic!(
                        "{family:?} blind_put: expected unsupported Codec error, got {}",
                        if other.is_ok() {
                            "Ok"
                        } else {
                            "a different error"
                        }
                    ),
                }
            }
        }
        WriteSession::rollback(session);
        raw_owned.close().unwrap();
    }

    #[test]
    fn mutation_batch_contract_is_borrowing_static_and_uses_neutral_traversal() {
        let batch_contract = include_str!("../batch.rs");
        let traversal_contract = include_str!("../traversal.rs");
        let write_contract = include_str!("../write.rs");
        let adapter = include_str!("mod.rs");

        assert!(
            batch_contract.contains("trait MutationBatch: PointRead + BorrowingTraversal + Sized")
        );
        assert!(batch_contract.contains("blind_put"));
        assert!(batch_contract.contains("blind_delete"));
        assert!(batch_contract.contains("put_with_prior"));
        assert!(batch_contract.contains("delete_with_prior"));
        assert!(!batch_contract.contains("prop_index_value_exists"));
        assert!(traversal_contract.contains("trait BorrowingCursor"));
        assert!(traversal_contract.contains("trait BorrowingTraversal"));
        assert!(traversal_contract.contains("type Cursor<'batch>: BorrowingCursor"));
        assert!(write_contract.contains("type Batch<'session>: MutationBatch"));
        assert!(write_contract.contains("fn mutation_batch(&self) -> Result<Self::Batch<'_>"));
        let neutral_trait = batch_contract
            .split("pub(crate) trait MutationBatch")
            .nth(1)
            .unwrap();
        for forbidden in ["redb::", "WriteTransaction", "TableDefinition", "dyn "] {
            assert!(!neutral_trait.contains(forbidden), "found {forbidden}");
        }

        let mutation_impl = adapter
            .split("impl MutationBatch for RedbMutationBatch")
            .nth(1)
            .unwrap();
        let blind_put = mutation_impl
            .split("fn blind_put(")
            .nth(1)
            .unwrap()
            .split("fn blind_delete(")
            .next()
            .unwrap();
        let blind_delete = mutation_impl
            .split("fn blind_delete(")
            .nth(1)
            .unwrap()
            .split("fn put_with_prior(")
            .next()
            .unwrap();
        for blind in [blind_put, blind_delete] {
            assert!(!blind.contains("point_get"));
            assert!(!blind.contains(".get("));
        }

        let database = include_str!("../../db.rs");
        let presence_helper = database
            .split("fn batch_prop_index_any(")
            .nth(1)
            .unwrap()
            .split("fn batch_stat_dec_gen(")
            .next()
            .unwrap();
        assert!(presence_helper.contains("tables.traverse("));
        for forbidden in ["redb::", "open_table", ".range(", "AccessGuard"] {
            assert!(!presence_helper.contains(forbidden), "found {forbidden}");
        }
        assert!(!batch_contract.contains("prop_index_value_exists"));
        let production_adapter = adapter.split("#[cfg(test)]\nmod tests {").next().unwrap();
        assert!(!production_adapter.contains("fn prop_index_value_exists"));

        let database = include_str!("../../db.rs");
        let ingest = database
            .split("pub fn ingest<F, T>")
            .nth(1)
            .unwrap()
            .split("pub fn catalog(")
            .next()
            .unwrap();
        let flush = ingest
            .find("let flush_result = batch.counters.flush(&mut batch.tables);")
            .unwrap();
        let drop_batch = ingest.find("drop(batch);").unwrap();
        let select_result = ingest.find("match flush_result {").unwrap();
        assert!(flush < drop_batch && drop_batch < select_result);
    }

    #[test]
    fn selected_slice1_capability_set_is_compiled_and_static() {
        type SelectedSession = crate::kv::write::SelectedWriteSession<'static>;
        type SelectedBatch = crate::kv::batch::SelectedMutationBatch<'static>;

        fn assert_point<T: PointRead>() {}
        fn assert_value_guard<T: ValueGuard>() {}
        fn assert_write<T: WriteSession>() {}
        fn assert_batch<T: MutationBatch>() {}
        fn assert_borrowing<T: BorrowingTraversal>() {}
        fn assert_snapshot<T: PointRead + SnapshotTraversal>() {}
        fn assert_owned_cursor<T: OwnedTraversal + Send + 'static>() {}
        fn assert_borrowing_cursor<'batch, T>()
        where
            T: BorrowingTraversal + 'batch,
            T::Cursor<'batch>: BorrowingCursor,
        {
        }
        fn selected_session_batch<'session>(
            session: &'session crate::kv::write::SelectedWriteSession<'_>,
        ) -> Result<crate::kv::batch::SelectedMutationBatch<'session>, StorageError> {
            session.mutation_batch()
        }

        assert_write::<SelectedSession>();
        assert_point::<SelectedSession>();
        assert_batch::<SelectedBatch>();
        assert_point::<SelectedBatch>();
        assert_borrowing::<SelectedBatch>();
        assert_value_guard::<<SelectedBatch as PointRead>::Guard>();
        let _ = assert_borrowing_cursor::<SelectedBatch>;
        let _ = selected_session_batch;

        assert_snapshot::<crate::SnapshotLease>();
        assert_value_guard::<<crate::SnapshotLease as PointRead>::Guard>();
        assert_owned_cursor::<<crate::SnapshotLease as SnapshotTraversal>::Cursor>();

        let batch_contract = include_str!("../batch.rs");
        let write_contract = include_str!("../write.rs");
        let traversal_contract = include_str!("../traversal.rs");
        assert!(batch_contract.contains(
            "type SelectedMutationBatch<'session> = super::redb::RedbMutationBatch<'session>"
        ));
        assert!(write_contract
            .contains("type SelectedWriteSession<'db> = super::redb::RedbWriteSession<'db>"));
        assert!(traversal_contract.contains("trait OwnedTraversal"));
        assert!(traversal_contract.contains("trait BorrowingCursor"));
        assert!(!batch_contract.contains("prop_index_value_exists"));
        for contract in [batch_contract, write_contract, traversal_contract] {
            assert!(!contract.contains("dyn "));
            assert!(!contract.contains("rocksdb::"));
        }
    }

    fn collect_borrowing_keys(
        cursor: &mut impl BorrowingCursor,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        let mut keys = Vec::new();
        while let Some(entry) = cursor.next_entry()? {
            keys.push(entry.key().to_vec());
            assert!(entry.value().is_empty());
        }
        Ok(keys)
    }

    fn collect_borrowing_entries(
        batch: &RedbMutationBatch<'_>,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut cursor = batch.traverse(family, bounds).unwrap();
        let mut entries = Vec::new();
        while let Some(entry) = cursor.next_entry().unwrap() {
            entries.push((entry.key().to_vec(), entry.value().to_vec()));
        }
        entries
    }

    #[test]
    fn borrowing_traversal_lifetimes_and_worker_boundary_are_compiled() {
        fn cursor_from_batch<'batch>(
            batch: &'batch RedbMutationBatch<'_>,
        ) -> RedbBorrowingTraversal<'batch> {
            batch
                .traverse(CfId::PropIndex, TraversalBounds::UNBOUNDED)
                .unwrap()
        }

        fn entry_from_advance<'cursor>(
            cursor: &'cursor mut RedbBorrowingTraversal<'_>,
        ) -> Result<Option<TraversalEntry<'cursor>>, StorageError> {
            cursor.next_entry()
        }

        macro_rules! assert_not_impl {
            ($ty:ty: $bound:path) => {{
                trait AmbiguousIfImpl<A> {
                    fn witness() {}
                }
                impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
                impl<T: ?Sized + $bound> AmbiguousIfImpl<u8> for T {}
                let _ = <$ty as AmbiguousIfImpl<_>>::witness;
            }};
        }

        assert_not_impl!(RedbBorrowingTraversal<'static>: Send);
        assert_not_impl!(RedbBorrowingTraversal<'static>: Sync);
        assert_not_impl!(RedbLocalTraversal<'static>: Send);
        assert_not_impl!(RedbLocalTraversal<'static>: Sync);
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<crate::kv::SelectedOwnedTraversal>();
        assert_send_static::<crate::kv::owner::SelectedSnapshot<Arc<crate::db::SnapshotPin>>>();

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("borrowing-traversal-lifetimes").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);
        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let session = RedbWriteSession::begin(raw).unwrap();
        let batch = session.mutation_batch().unwrap();
        let mut cursor = cursor_from_batch(&batch);
        let _ = entry_from_advance(&mut cursor).unwrap();
        drop(cursor);
        drop(batch);
        session.rollback();
        raw_owned.close().unwrap();
    }

    #[test]
    fn borrowing_traversal_endpoint_matrix_matches_redb_oracle() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("borrowing-traversal-bounds").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);
        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let seed = raw.begin_write().unwrap();
        {
            let mut table = seed.open_table(definitions::PROP_INDEX).unwrap();
            for key in [b"a".as_slice(), b"b".as_slice(), b"c".as_slice()] {
                table.insert(key, ()).unwrap();
            }
        }
        seed.commit().unwrap();

        let cases = [
            (
                Bound::Included(b"a".as_slice()),
                Bound::Included(b"c".as_slice()),
            ),
            (
                Bound::Excluded(b"a".as_slice()),
                Bound::Included(b"c".as_slice()),
            ),
            (
                Bound::Included(b"a".as_slice()),
                Bound::Excluded(b"c".as_slice()),
            ),
            (
                Bound::Excluded(b"a".as_slice()),
                Bound::Excluded(b"c".as_slice()),
            ),
            (Bound::Unbounded, Bound::Included(b"b".as_slice())),
            (Bound::Excluded(b"b".as_slice()), Bound::Unbounded),
            (Bound::Unbounded, Bound::Unbounded),
            (
                Bound::Included(b"b".as_slice()),
                Bound::Included(b"b".as_slice()),
            ),
            (
                Bound::Excluded(b"b".as_slice()),
                Bound::Included(b"b".as_slice()),
            ),
            (
                Bound::Included(b"bb".as_slice()),
                Bound::Excluded(b"c".as_slice()),
            ),
            (
                Bound::Included(b"c".as_slice()),
                Bound::Included(b"a".as_slice()),
            ),
        ];

        let oracle = raw.begin_write().unwrap();
        let table = oracle.open_table(definitions::PROP_INDEX).unwrap();
        let expected: Vec<Vec<Vec<u8>>> = cases
            .iter()
            .map(|(start, end)| {
                table
                    .range::<&[u8]>((*start, *end))
                    .unwrap()
                    .map(|entry| entry.unwrap().0.value().to_vec())
                    .collect()
            })
            .collect();
        drop(table);
        oracle.abort().unwrap();

        let session = RedbWriteSession::begin(raw).unwrap();
        let batch = session.mutation_batch().unwrap();
        for ((start, end), expected) in cases.into_iter().zip(expected) {
            let convert = |bound| match bound {
                Bound::Included(value) => TraversalBound::Included(LogicalValue::Bytes(value)),
                Bound::Excluded(value) => TraversalBound::Excluded(LogicalValue::Bytes(value)),
                Bound::Unbounded => TraversalBound::Unbounded,
            };
            let mut cursor = batch
                .traverse(
                    CfId::PropIndex,
                    TraversalBounds {
                        start: convert(start),
                        end: convert(end),
                    },
                )
                .unwrap();
            assert_eq!(collect_borrowing_keys(&mut cursor).unwrap(), expected);
        }

        let error = batch
            .traverse(CfId::Meta, TraversalBounds::UNBOUNDED)
            .err()
            .expect("unsupported family must fail");
        assert!(matches!(
            error,
            StorageError::Codec(reason)
                if reason == "borrowing traversal is unsupported for family meta"
        ));
        assert!(matches!(
            batch.traverse(
                CfId::PropIndex,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U64(1)),
                    end: TraversalBound::Unbounded,
                },
            ),
            Err(StorageError::Codec(_))
        ));
        drop(batch);
        session.rollback();
        raw_owned.close().unwrap();
    }

    #[test]
    fn borrowing_traversal_observes_pending_insert_and_delete_like_redb() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("borrowing-traversal-ryow").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);
        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let seed = raw.begin_write().unwrap();
        {
            let mut table = seed.open_table(definitions::PROP_INDEX).unwrap();
            table.insert(b"a".as_slice(), ()).unwrap();
            table.insert(b"b".as_slice(), ()).unwrap();
        }
        seed.commit().unwrap();

        let oracle = raw.begin_write().unwrap();
        let expected = {
            let mut table = oracle.open_table(definitions::PROP_INDEX).unwrap();
            table.remove(b"a".as_slice()).unwrap();
            table.insert(b"c".as_slice(), ()).unwrap();
            table
                .range::<&[u8]>(b"a".as_slice()..=b"c".as_slice())
                .unwrap()
                .map(|entry| entry.unwrap().0.value().to_vec())
                .collect::<Vec<_>>()
        };
        oracle.abort().unwrap();

        let session = RedbWriteSession::begin(raw).unwrap();
        let mut batch = session.mutation_batch().unwrap();
        batch
            .blind_delete(CfId::PropIndex, LogicalValue::Bytes(b"a"))
            .unwrap();
        batch
            .blind_put(
                CfId::PropIndex,
                LogicalValue::Bytes(b"c"),
                LogicalValue::Unit,
            )
            .unwrap();
        let mut cursor = batch
            .traverse(
                CfId::PropIndex,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(b"a")),
                    end: TraversalBound::Included(LogicalValue::Bytes(b"c")),
                },
            )
            .unwrap();
        assert_eq!(collect_borrowing_keys(&mut cursor).unwrap(), expected);
        drop(cursor);
        drop(batch);
        session.rollback();
        raw_owned.close().unwrap();
    }

    #[test]
    fn borrowing_traversal_all_families_preserve_pending_shapes() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("borrowing-traversal-family").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);
        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let session = RedbWriteSession::begin(raw).unwrap();
        let mut batch = session.mutation_batch().unwrap();

        let out_old = tables::k_out(91, 2, 10);
        let out_keep = tables::k_out(91, 2, 11);
        let out_new = tables::k_out(91, 3, 12);
        let in_old = tables::k_out(92, 4, 20);
        let in_new = tables::k_out(92, 5, 21);
        let label_old = tables::k_label(77, 30);
        let label_new = tables::k_label(77, 31);
        let prop_old = b"r3j-a".as_slice();
        let prop_new = b"r3j-b".as_slice();

        for (family, key, value) in [
            (CfId::OutAdj, out_old.as_slice(), LogicalValue::U64(100)),
            (CfId::OutAdj, out_keep.as_slice(), LogicalValue::U64(101)),
            (CfId::InAdj, in_old.as_slice(), LogicalValue::U64(200)),
        ] {
            batch
                .blind_put(family, LogicalValue::Bytes(key), value)
                .unwrap();
        }
        batch
            .blind_delete(CfId::OutAdj, LogicalValue::Bytes(&out_old))
            .unwrap();
        batch
            .blind_put(
                CfId::OutAdj,
                LogicalValue::Bytes(&out_new),
                LogicalValue::U64(102),
            )
            .unwrap();
        batch
            .blind_delete(CfId::InAdj, LogicalValue::Bytes(&in_old))
            .unwrap();
        batch
            .blind_put(
                CfId::InAdj,
                LogicalValue::Bytes(&in_new),
                LogicalValue::U64(201),
            )
            .unwrap();
        batch
            .blind_put(
                CfId::LabelIndex,
                LogicalValue::Bytes(&label_old),
                LogicalValue::Unit,
            )
            .unwrap();
        batch
            .blind_delete(CfId::LabelIndex, LogicalValue::Bytes(&label_old))
            .unwrap();
        batch
            .blind_put(
                CfId::LabelIndex,
                LogicalValue::Bytes(&label_new),
                LogicalValue::Unit,
            )
            .unwrap();
        batch
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(90),
                LogicalValue::Bytes(b"old"),
            )
            .unwrap();
        batch
            .blind_delete(CfId::Nodes, LogicalValue::U64(90))
            .unwrap();
        batch
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(91),
                LogicalValue::Bytes(b"new"),
            )
            .unwrap();
        batch
            .blind_put(
                CfId::PropIndex,
                LogicalValue::Bytes(prop_old),
                LogicalValue::Unit,
            )
            .unwrap();
        batch
            .blind_delete(CfId::PropIndex, LogicalValue::Bytes(prop_old))
            .unwrap();
        batch
            .blind_put(
                CfId::PropIndex,
                LogicalValue::Bytes(prop_new),
                LogicalValue::Unit,
            )
            .unwrap();

        fn prefix<'a>(lo: &'a [u8], hi: &'a [u8]) -> TraversalBounds<'a> {
            TraversalBounds {
                start: TraversalBound::Included(LogicalValue::Bytes(lo)),
                end: TraversalBound::Included(LogicalValue::Bytes(hi)),
            }
        }

        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::OutAdj,
                prefix(
                    &tables::k_out(91, 0, 0),
                    &tables::k_out(91, u32::MAX, u64::MAX)
                ),
            ),
            vec![
                (out_keep.to_vec(), 101_u64.to_be_bytes().to_vec()),
                (out_new.to_vec(), 102_u64.to_be_bytes().to_vec()),
            ]
        );
        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::InAdj,
                prefix(
                    &tables::k_out(92, 0, 0),
                    &tables::k_out(92, u32::MAX, u64::MAX)
                ),
            ),
            vec![(in_new.to_vec(), 201_u64.to_be_bytes().to_vec())]
        );
        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::LabelIndex,
                prefix(&tables::k_label(77, 0), &tables::k_label(77, u64::MAX)),
            ),
            vec![(label_new.to_vec(), Vec::new())]
        );
        assert_eq!(
            collect_borrowing_entries(&batch, CfId::Nodes, TraversalBounds::UNBOUNDED)
                .into_iter()
                .map(|(key, _)| key)
                .collect::<Vec<_>>(),
            vec![7_u64.to_be_bytes().to_vec(), 91_u64.to_be_bytes().to_vec()]
        );
        assert_eq!(
            collect_borrowing_entries(&batch, CfId::PropIndex, prefix(b"r3j-a", b"r3j-z"),),
            vec![(prop_new.to_vec(), Vec::new())]
        );

        drop(batch);
        session.rollback();
        raw_owned.close().unwrap();
    }

    fn snapshot(db: &Database) -> SnapshotRead {
        db.snapshot_read().unwrap()
    }

    fn snapshot_traversal_after_creator_scope(db: &Database) -> crate::kv::SelectedOwnedTraversal {
        let snapshot = snapshot(db);
        snapshot
            .lease()
            .traverse(CfId::OutAdj, TraversalBounds::UNBOUNDED)
            .unwrap()
    }

    #[test]
    fn selected_write_session_is_static_and_owns_no_neutral_redb_vocabulary() {
        let contract = include_str!("../write.rs");
        for forbidden in [
            "WriteTransaction",
            "dyn ",
            "Box<",
            "Durability",
            "TableDefinition",
        ] {
            assert!(!contract.contains(forbidden), "found {forbidden}");
        }
        assert!(contract
            .contains("type SelectedWriteSession<'db> = super::redb::RedbWriteSession<'db>"));

        let database = include_str!("../../db.rs");
        assert!(database.contains("session: Option<SelectedWriteSession<'db>>"));
        assert!(database.contains("self.core.owner.begin_write()"));
        assert!(!database.contains("inner: Option<redb::WriteTransaction>"));
        assert!(!database.contains("inner: redb::Database"));
    }

    /// Sibling of [`mutation_batch_contract_is_borrowing_static_and_uses_neutral_traversal`] and
    /// [`selected_write_session_is_static_and_owns_no_neutral_redb_vocabulary`] for `owner.rs`
    /// (Phase R Slice 5 sub-slice 5f holistic review): `owner.rs`'s own doc comments legitimately
    /// mention `redb::` in prose (explaining design rationale in terms of the real redb boundary), so
    /// this scopes its scan to each trait's own body text -- from its declaration to the next item,
    /// starting at the literal `trait` keyword and excluding any preceding doc comment -- rather than
    /// the whole file, exactly mirroring how the batch contract test above scopes its own scan past
    /// `MutationBatch`'s doc comment.
    #[test]
    fn owner_contracts_are_backend_neutral_and_use_only_selected_aliases() {
        let source = include_str!("../owner.rs");
        let forbidden = [
            "redb::",
            "WriteTransaction",
            "ReadTransaction",
            "TableDefinition",
            "Durability",
            "dyn ",
            "Box<",
        ];

        let database_owner = source
            .split("pub(crate) trait DatabaseOwner")
            .nth(1)
            .unwrap()
            .split("pub(crate) type SelectedDatabaseOwner")
            .next()
            .unwrap();
        for marker in forbidden {
            assert!(
                !database_owner.contains(marker),
                "found `{marker}` in `DatabaseOwner`'s own trait body"
            );
        }

        let initialization_session = source
            .split("pub(crate) trait InitializationSession")
            .nth(1)
            .unwrap()
            .split("pub(crate) type SelectedInitializationSession")
            .next()
            .unwrap();
        for marker in forbidden {
            assert!(
                !initialization_session.contains(marker),
                "found `{marker}` in `InitializationSession`'s own trait body"
            );
        }

        assert!(source.contains("type SelectedSnapshot<R> = super::redb::RedbSnapshot<R>;"));
        assert!(source.contains(
            "type SelectedInitializationSession = super::redb::RedbInitializationSession;"
        ));
        assert!(source.contains("type SelectedDatabaseOwner = super::redb::RedbDatabaseOwner;"));
    }

    #[test]
    fn selected_write_session_commit_rollback_and_drop_preserve_redb_terminals() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("selected-write-session-terminals").unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path))
                    .unwrap();
            let database = owned.handle();
            let initialize = database.begin_write().unwrap();
            {
                let mut meta = initialize.open_table(definitions::META).unwrap();
                meta.insert(tables::M_COMMIT_SEQ, 0_u64.to_be_bytes().as_slice())
                    .unwrap();
            }
            drop(initialize.open_table(definitions::NODES).unwrap());
            initialize.commit().unwrap();

            let committed = RedbWriteSession::begin(database).unwrap();
            committed
                .blind_put(
                    CfId::Nodes,
                    LogicalValue::U64(1),
                    LogicalValue::Bytes(b"committed"),
                )
                .unwrap();
            assert_eq!(WriteSession::commit(committed).unwrap(), 1);

            let rolled_back = RedbWriteSession::begin(database).unwrap();
            rolled_back
                .blind_put(
                    CfId::Nodes,
                    LogicalValue::U64(2),
                    LogicalValue::Bytes(b"rolled-back"),
                )
                .unwrap();
            WriteSession::rollback(rolled_back);

            let dropped = RedbWriteSession::begin(database).unwrap();
            dropped
                .blind_put(
                    CfId::Nodes,
                    LogicalValue::U64(3),
                    LogicalValue::Bytes(b"dropped"),
                )
                .unwrap();
            drop(dropped);
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        let read = reopened.begin_read().unwrap();
        let meta = read.open_table(definitions::META).unwrap();
        assert_eq!(
            meta.get(tables::M_COMMIT_SEQ)
                .unwrap()
                .map(|guard| u64::from_be_bytes(guard.value().try_into().unwrap())),
            Some(1)
        );
        let nodes = read.open_table(definitions::NODES).unwrap();
        assert_eq!(nodes.get(1).unwrap().unwrap().value(), b"committed");
        assert!(nodes.get(2).unwrap().is_none());
        assert!(nodes.get(3).unwrap().is_none());

        drop(nodes);
        drop(meta);
        drop(read);
        reopened_owned.close().unwrap();
    }

    #[test]
    fn initialization_session_dropped_without_commit_leaves_no_durable_family_or_meta_state() {
        // Simulates exactly what `Database::initialize_fresh_database` would leave behind if any
        // step failed before its own single `session.commit()` call. Verified against redb's own
        // source (`impl Drop for WriteTransaction`, redb-4.2.0/src/transactions.rs:2556-2571): an
        // uncommitted transaction is automatically aborted on drop, not panicked, so dropping the
        // session here without committing is safe and deterministic.
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("init-session-uncommitted-drop").unwrap(),
        );
        {
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                let target = RedbDatabaseLifecycle::resolve_target(path)?;
                RedbDatabaseLifecycle::validate_create(&target)?;
                RedbDatabaseOwner::create(&target, 1024 * 1024)
            })
            .unwrap();
            let owner = owned.handle();
            let session = RedbInitializationSession::begin(owner).unwrap();
            for family in CfId::ALL {
                session.initialize_family(family).unwrap();
            }
            session
                .logical_put(
                    CfId::Meta,
                    LogicalValue::Utf8(tables::M_SCHEMA_VERSION),
                    LogicalValue::Bytes(&(tables::SCHEMA_VERSION as u64).to_be_bytes()),
                )
                .unwrap();
            drop(session);
        }

        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        let read = reopened.begin_read().unwrap();
        assert!(
            read.open_table(definitions::META).is_err(),
            "an uncommitted initialization session must leave no durable meta table"
        );
        assert!(
            read.open_table(definitions::NODES).is_err(),
            "an uncommitted initialization session must leave no durable family state at all"
        );
        drop(read);
        reopened_owned.close().unwrap();
    }

    #[test]
    fn redb_database_owner_open_on_missing_or_corrupt_path_matches_the_raw_builder_path() {
        fn owner_open_err(path: &std::path::Path) -> StorageError {
            let target = RedbDatabaseLifecycle::resolve_target(path).unwrap();
            match RedbDatabaseOwner::open(&target, 1024 * 1024) {
                Ok(_) => panic!("expected {path:?} to fail to open"),
                Err(error) => error,
            }
        }
        fn raw_open_err(path: &std::path::Path) -> StorageError {
            let result = redb::Builder::new().set_cache_size(1024 * 1024).open(path);
            match result {
                Ok(_) => panic!("expected {path:?} to fail to open"),
                Err(error) => busy_or_io(path, error),
            }
        }

        let missing_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("owner-open-missing").unwrap(),
        );
        let missing = missing_authority.path().unwrap();
        assert_eq!(
            format!("{:?}", owner_open_err(&missing)),
            format!("{:?}", raw_open_err(&missing)),
            "RedbDatabaseOwner::open must match the raw Builder path for a missing file"
        );
        missing_authority.checked_cleanup().unwrap();

        let corrupt_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("owner-open-corrupt").unwrap(),
        );
        let corrupt = corrupt_authority.path().unwrap();
        std::fs::write(&corrupt, b"not a redb file").unwrap();
        assert_eq!(
            format!("{:?}", owner_open_err(&corrupt)),
            format!("{:?}", raw_open_err(&corrupt)),
            "RedbDatabaseOwner::open must match the raw Builder path for a corrupt file"
        );
        let _ = std::fs::remove_file(&corrupt);

        let busy_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("owner-open-busy").unwrap(),
        );
        let busy_path = busy_authority.path().unwrap();
        let held =
            OwnedTemporaryDatabase::create(&busy_authority, |path| redb::Database::create(path))
                .unwrap();
        assert!(
            matches!(
                owner_open_err(&busy_path),
                StorageError::DatabaseBusy { .. }
            ),
            "RedbDatabaseOwner::open must surface a concurrently-open file as DatabaseBusy"
        );
        held.close().unwrap();
    }

    #[test]
    fn nodes_write_session_points_are_blind_and_read_their_own_writes() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("nodes-write-session-points").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path))
            .unwrap();
        let database = owned.handle();
        let initialize = database.begin_write().unwrap();
        {
            let mut meta = initialize.open_table(definitions::META).unwrap();
            meta.insert(tables::M_COMMIT_SEQ, 0_u64.to_be_bytes().as_slice())
                .unwrap();
        }
        initialize
            .open_table(definitions::NODES)
            .unwrap()
            .insert(7, &b"old"[..])
            .unwrap();
        initialize.commit().unwrap();

        let old_snapshot = database.begin_read().unwrap();
        let session = RedbWriteSession::begin(database).unwrap();
        assert_eq!(
            session
                .point_get(CfId::Nodes, LogicalValue::U64(7))
                .unwrap()
                .unwrap()
                .as_bytes(),
            b"old"
        );
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(7),
                LogicalValue::Bytes(b"pending"),
            )
            .unwrap();
        assert_eq!(
            session
                .point_get(CfId::Nodes, LogicalValue::U64(7))
                .unwrap()
                .unwrap()
                .as_bytes(),
            b"pending"
        );
        assert_eq!(
            old_snapshot
                .open_table(definitions::NODES)
                .unwrap()
                .get(7)
                .unwrap()
                .unwrap()
                .value(),
            b"old"
        );
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(7),
                LogicalValue::Bytes(b"final"),
            )
            .unwrap();
        WriteSession::commit(session).unwrap();
        drop(old_snapshot);

        let read = database.begin_read().unwrap();
        assert_eq!(
            read.open_table(definitions::NODES)
                .unwrap()
                .get(7)
                .unwrap()
                .unwrap()
                .value(),
            b"final"
        );
        drop(read);

        // Explicit rollback aborts: a pending write is discarded, never reaching the durable
        // table.
        let rolled_back = RedbWriteSession::begin(database).unwrap();
        rolled_back
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(7),
                LogicalValue::Bytes(b"rolled-back"),
            )
            .unwrap();
        WriteSession::rollback(rolled_back);
        let after_rollback = database.begin_read().unwrap();
        assert_eq!(
            after_rollback
                .open_table(definitions::NODES)
                .unwrap()
                .get(7)
                .unwrap()
                .unwrap()
                .value(),
            b"final"
        );
        drop(after_rollback);

        // Drop-without-commit aborts too, via the same all-or-nothing terminal contract, but on
        // the implicit `Drop` path rather than an explicit `rollback()` call.
        let dropped = RedbWriteSession::begin(database).unwrap();
        dropped
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(7),
                LogicalValue::Bytes(b"dropped-without-commit"),
            )
            .unwrap();
        drop(dropped);
        let preserved = database.begin_read().unwrap();
        assert_eq!(
            preserved
                .open_table(definitions::NODES)
                .unwrap()
                .get(7)
                .unwrap()
                .unwrap()
                .value(),
            b"final"
        );
        drop(preserved);

        let invalid = RedbWriteSession::begin(database).unwrap();
        assert!(matches!(
            invalid.point_get(CfId::Nodes, LogicalValue::U32(7)),
            Err(StorageError::Codec(_))
        ));
        assert!(matches!(
            invalid.blind_put(CfId::Edges, LogicalValue::U64(7), LogicalValue::Bytes(b"x")),
            Err(StorageError::Codec(_))
        ));
        assert!(matches!(
            invalid.blind_put(CfId::Nodes, LogicalValue::U64(7), LogicalValue::U64(9),),
            Err(StorageError::Codec(_))
        ));
        WriteSession::rollback(invalid);

        let source = include_str!("mod.rs");
        let blind_put = source
            .split("fn blind_put(")
            .nth(1)
            .unwrap()
            .split("fn commit(self)")
            .next()
            .unwrap();
        assert!(!blind_put.contains(".get("));

        let database_source = include_str!("../../db.rs");
        let node_prop = database_source
            .split("fn batch_apply_node_prop(")
            .nth(1)
            .unwrap()
            .split("fn batch_apply_edge_prop(")
            .next()
            .unwrap();
        for required in ["read_node_rec_neutral", "tables.blind_put"] {
            assert!(node_prop.contains(required), "missing {required}");
        }
        assert!(!node_prop.contains("open_table(NODES)"));

        let read_source = include_str!("../../read.rs");
        let node_hydration = read_source
            .split("impl<'txn> LocalRead<'txn>")
            .nth(1)
            .unwrap()
            .split("const _: fn()")
            .next()
            .unwrap();
        for required in [
            "read_node(&self.inner, id, db)",
            "read_edge(&self.inner, id, db)",
        ] {
            assert!(node_hydration.contains(required), "missing {required}");
        }
        assert!(!node_hydration.contains("open_table(definitions::NODES)"));

        owned.close().unwrap();
    }

    #[test]
    fn write_session_blind_put_spans_meta_dictionary_and_ddl_row_families_only() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("write-session-blind-put-dict").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path))
            .unwrap();
        let database = owned.handle();
        let initialize = database.begin_write().unwrap();
        {
            let mut meta = initialize.open_table(definitions::META).unwrap();
            meta.insert(tables::M_COMMIT_SEQ, 0_u64.to_be_bytes().as_slice())
                .unwrap();
        }
        initialize.commit().unwrap();

        let session = RedbWriteSession::begin(database).unwrap();
        session
            .blind_put(
                CfId::Meta,
                LogicalValue::Utf8(tables::M_NEXT_LABEL),
                LogicalValue::Bytes(&7_u64.to_be_bytes()),
            )
            .unwrap();
        for (fwd, rev, name, id) in [
            (CfId::LabelFwd, CfId::LabelRev, "Person", 1_u32),
            (CfId::ReltypeFwd, CfId::ReltypeRev, "KNOWS", 2_u32),
            (CfId::PropkeyFwd, CfId::PropkeyRev, "age", 3_u32),
        ] {
            session
                .blind_put(fwd, LogicalValue::Utf8(name), LogicalValue::U32(id))
                .unwrap();
            session
                .blind_put(rev, LogicalValue::U32(id), LogicalValue::Utf8(name))
                .unwrap();
        }
        // Phase R Slice 5 sub-slice 5c Story 3/Story 2: the four DDL row families are now
        // writable through the same selected write session, over the same neutral seam.
        let def_key = tables::k_index_def(9, 10);
        let def_val = tables::k_gen(11, 0);
        session
            .blind_put(
                CfId::IndexByDefinition,
                LogicalValue::Bytes(&def_key),
                LogicalValue::Bytes(&def_val),
            )
            .unwrap();
        let catalog_key = tables::k_gen(11, 0);
        let catalog_row = crate::CatalogRow {
            state: crate::IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        };
        let catalog_encoded = crate::record::encode(&catalog_row).unwrap();
        session
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&catalog_key),
                LogicalValue::Bytes(&catalog_encoded),
            )
            .unwrap();
        let job_record = crate::JobRecord {
            kind: crate::JobKind::Create,
            status: crate::JobStatus::Building,
            index_id: crate::IndexId(11),
            generation: crate::Generation(0),
            label: LabelId(9),
            prop: PropKeyId(10),
            progress: None,
            error: None,
        };
        let job_encoded = crate::record::encode(&job_record).unwrap();
        session
            .blind_put(
                CfId::IndexJobs,
                LogicalValue::U32(42),
                LogicalValue::Bytes(&job_encoded),
            )
            .unwrap();
        session
            .blind_put(
                CfId::IndexNextGeneration,
                LogicalValue::U32(11),
                LogicalValue::U32(1),
            )
            .unwrap();
        // still fail-closed for every family outside Meta/Nodes/the six dictionary families and
        // the four DDL row families
        assert!(matches!(
            session.blind_put(CfId::Edges, LogicalValue::U64(1), LogicalValue::Bytes(b"x")),
            Err(StorageError::Codec(message)) if message.contains("blind-put boundary")
        ));
        WriteSession::commit(session).unwrap();

        let read = database.begin_read().unwrap();
        assert_eq!(
            read.open_table(definitions::META)
                .unwrap()
                .get(tables::M_NEXT_LABEL)
                .unwrap()
                .unwrap()
                .value(),
            7_u64.to_be_bytes()
        );
        assert_eq!(
            read.open_table(definitions::LABEL_FWD)
                .unwrap()
                .get("Person")
                .unwrap()
                .unwrap()
                .value(),
            1
        );
        assert_eq!(
            read.open_table(definitions::LABEL_REV)
                .unwrap()
                .get(1)
                .unwrap()
                .unwrap()
                .value(),
            "Person"
        );
        assert_eq!(
            read.open_table(definitions::RELTYPE_FWD)
                .unwrap()
                .get("KNOWS")
                .unwrap()
                .unwrap()
                .value(),
            2
        );
        assert_eq!(
            read.open_table(definitions::RELTYPE_REV)
                .unwrap()
                .get(2)
                .unwrap()
                .unwrap()
                .value(),
            "KNOWS"
        );
        assert_eq!(
            read.open_table(definitions::PROPKEY_FWD)
                .unwrap()
                .get("age")
                .unwrap()
                .unwrap()
                .value(),
            3
        );
        assert_eq!(
            read.open_table(definitions::PROPKEY_REV)
                .unwrap()
                .get(3)
                .unwrap()
                .unwrap()
                .value(),
            "age"
        );
        assert_eq!(
            read.open_table(definitions::INDEX_BY_DEFINITION)
                .unwrap()
                .get(&def_key)
                .unwrap()
                .unwrap()
                .value(),
            &def_val
        );
        assert_eq!(
            read.open_table(definitions::INDEX_CATALOG)
                .unwrap()
                .get(&catalog_key)
                .unwrap()
                .unwrap()
                .value(),
            catalog_encoded.as_slice()
        );
        assert_eq!(
            read.open_table(definitions::INDEX_JOBS)
                .unwrap()
                .get(42)
                .unwrap()
                .unwrap()
                .value(),
            job_encoded.as_slice()
        );
        assert_eq!(
            read.open_table(definitions::INDEX_NEXT_GENERATION)
                .unwrap()
                .get(11)
                .unwrap()
                .unwrap()
                .value(),
            1
        );
        drop(read);
        owned.close().unwrap();
    }

    #[test]
    fn write_session_ddl_row_families_are_pending_visible_malformed_rejected_and_roll_back() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("write-session-ddl-row-pending-rollback").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path))
            .unwrap();
        let database = owned.handle();
        let initialize = database.begin_write().unwrap();
        {
            let mut meta = initialize.open_table(definitions::META).unwrap();
            meta.insert(tables::M_COMMIT_SEQ, 0_u64.to_be_bytes().as_slice())
                .unwrap();
        }
        initialize.commit().unwrap();

        let session = RedbWriteSession::begin(database).unwrap();
        // absent read: no definition/catalog/job/generation row exists yet -- via inspect_point,
        // the dispatch path RedbWriteSession's own point_get does NOT use for non-Nodes families
        // (point_get remains Nodes-only by the pre-existing adapter design; every other family
        // reads through inspect_point, which is what production code -- e.g. read_u32_optional --
        // actually calls).
        assert!(session
            .inspect_point(CfId::IndexNextGeneration, LogicalValue::U32(99), |bytes| {
                Ok(bytes.is_none())
            })
            .unwrap());
        let def_key = tables::k_index_def(20, 21);
        let def_val = tables::k_gen(22, 0);
        session
            .blind_put(
                CfId::IndexByDefinition,
                LogicalValue::Bytes(&def_key),
                LogicalValue::Bytes(&def_val),
            )
            .unwrap();
        session
            .blind_put(
                CfId::IndexNextGeneration,
                LogicalValue::U32(99),
                LogicalValue::U32(5),
            )
            .unwrap();
        // pending: visible through this same session's own inspect_point before commit
        assert_eq!(
            session
                .inspect_point(
                    CfId::IndexByDefinition,
                    LogicalValue::Bytes(&def_key),
                    |bytes| Ok(bytes.map(|b| b.to_vec()))
                )
                .unwrap()
                .unwrap(),
            def_val
        );
        assert_eq!(
            session
                .inspect_point(
                    CfId::IndexNextGeneration,
                    LogicalValue::U32(99),
                    |bytes| Ok(bytes.map(|b| b.to_vec()))
                )
                .unwrap()
                .unwrap(),
            5_u32.to_be_bytes()
        );
        // a malformed logical value (wrong width for the fixed-8 definition key) is rejected by
        // the family's own codec, not silently truncated or padded
        assert!(session
            .blind_put(
                CfId::IndexByDefinition,
                LogicalValue::Bytes(b"too-short"),
                LogicalValue::Bytes(&def_val),
            )
            .is_err());
        WriteSession::rollback(session);

        // after an explicit rollback, neither pending write reached the durable table -- the
        // table itself may not even have been durably created (redb rolls back table creation
        // too), so accept either "table doesn't exist" or "table exists but the key is absent"
        let read = database.begin_read().unwrap();
        let row_present =
            |table: redb::TableDefinition<'_, &[u8; 8], &[u8; 8]>, key: &[u8; 8]| -> bool {
                match read.open_table(table) {
                    Ok(t) => t.get(key).unwrap().is_some(),
                    Err(redb::TableError::TableDoesNotExist(_)) => false,
                    Err(e) => panic!("unexpected table error: {e:?}"),
                }
            };
        assert!(!row_present(definitions::INDEX_BY_DEFINITION, &def_key));
        let generation_row_present = |key: u32| -> bool {
            match read.open_table(definitions::INDEX_NEXT_GENERATION) {
                Ok(t) => t.get(key).unwrap().is_some(),
                Err(redb::TableError::TableDoesNotExist(_)) => false,
                Err(e) => panic!("unexpected table error: {e:?}"),
            }
        };
        assert!(!generation_row_present(99));
        drop(read);
        owned.close().unwrap();
    }

    #[test]
    fn selected_write_session_preserves_commit_sequence_corruption_and_overflow() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("selected-write-session-sequence-errors").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path))
            .unwrap();
        let database = owned.handle();
        let initialize = database.begin_write().unwrap();
        initialize
            .open_table(definitions::META)
            .unwrap()
            .insert(tables::M_COMMIT_SEQ, &b"bad"[..])
            .unwrap();
        drop(initialize.open_table(definitions::NODES).unwrap());
        initialize.commit().unwrap();

        let corrupt = RedbWriteSession::begin(database).unwrap();
        corrupt
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(1),
                LogicalValue::Bytes(b"must-abort"),
            )
            .unwrap();
        assert!(matches!(
            WriteSession::commit(corrupt).unwrap_err(),
            StorageError::Corrupt(reason) if reason == "meta[commit_seq] not 8 bytes"
        ));

        let repair = database.begin_write().unwrap();
        repair
            .open_table(definitions::META)
            .unwrap()
            .insert(tables::M_COMMIT_SEQ, u64::MAX.to_be_bytes().as_slice())
            .unwrap();
        repair.commit().unwrap();

        let overflow = RedbWriteSession::begin(database).unwrap();
        overflow
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(2),
                LogicalValue::Bytes(b"must-also-abort"),
            )
            .unwrap();
        assert!(matches!(
            WriteSession::commit(overflow).unwrap_err(),
            StorageError::CounterOverflow(tables::M_COMMIT_SEQ)
        ));

        let read = database.begin_read().unwrap();
        let nodes = read.open_table(definitions::NODES).unwrap();
        assert!(nodes.get(1).unwrap().is_none());
        assert!(nodes.get(2).unwrap().is_none());

        drop(nodes);
        drop(read);
        owned.close().unwrap();
    }

    #[test]
    fn snapshot_traversal_contract_is_backend_neutral_and_rejects_unsupported_families() {
        let source = include_str!("../traversal.rs");
        for forbidden in [
            "redb::",
            "TableDefinition",
            "SnapshotLease",
            "SnapshotPin",
            "unsafe",
            "rocksdb::",
            "dyn ",
        ] {
            assert!(!source.contains(forbidden), "found {forbidden}");
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-unsupported").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let lease = snapshot(db);
        assert_eq!(db.open_read_txn_count(), 1);
        let error = lease
            .lease()
            .traverse(CfId::StatIndexEntryCount, TraversalBounds::UNBOUNDED)
            .err()
            .expect("a family outside the cursor inventory must be rejected");
        assert!(matches!(
            error,
            StorageError::Codec(reason)
                if reason == "snapshot traversal is unsupported for family stat_index_entry_count"
        ));
        drop(lease);
        assert_eq!(db.open_read_txn_count(), 0);

        owned.close().unwrap();
    }

    #[test]
    fn snapshot_traversal_supports_the_complete_owned_cursor_family_inventory() {
        fn drain_keys(
            lease: &crate::SnapshotLease,
            family: CfId,
            bounds: TraversalBounds<'_>,
        ) -> Vec<Vec<u8>> {
            let mut cursor = lease.traverse(family, bounds).unwrap();
            let mut keys = Vec::new();
            while let Some(entry) = cursor.next_entry().unwrap() {
                family
                    .descriptor()
                    .key
                    .decode(entry.key())
                    .expect("selected traversal must lend descriptor-compatible keys");
                family
                    .descriptor()
                    .value
                    .decode(entry.value())
                    .expect("selected traversal must lend descriptor-compatible values");
                keys.push(entry.key().to_vec());
            }
            keys
        }

        fn included(value: &[u8]) -> TraversalBound<'_> {
            TraversalBound::Included(LogicalValue::Bytes(value))
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-complete-inventory").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let label = write.intern_label("Selected").unwrap();
        let rel = write.intern_reltype("LINKS").unwrap();
        let prop = write.intern_propkey("rank").unwrap();
        let a = write
            .create_node(vec![label], BTreeMap::from([(prop, Value::Int(1))]))
            .unwrap();
        let b = write
            .create_node(vec![label], BTreeMap::from([(prop, Value::Int(2))]))
            .unwrap();
        let c = write
            .create_node(Vec::new(), BTreeMap::from([(prop, Value::Int(3))]))
            .unwrap();
        let outgoing = write.create_edge(a, b, rel, PropMap::new()).unwrap();
        let incoming = write.create_edge(c, a, rel, PropMap::new()).unwrap();
        let index_id = write.next_index_id().unwrap();
        let generation = write.next_generation(index_id).unwrap();
        write
            .set_index_definition(label, prop, index_id, generation)
            .unwrap();
        write
            .set_index_catalog(
                index_id,
                generation,
                &crate::CatalogRow {
                    state: crate::IndexState::Online,
                    error: None,
                    watermark: None,
                    job_id: None,
                },
            )
            .unwrap();
        let mut prop_keys = Vec::new();
        for (value, node) in [(1, a), (2, b), (3, c)] {
            let encoded = crate::order_key::encode(&Value::Int(value)).unwrap();
            write
                .prop_index_insert(index_id, generation, &encoded, node)
                .unwrap();
            prop_keys.push(tables::k_prop_index(
                index_id.get(),
                generation.get(),
                &encoded,
                node.get(),
            ));
        }
        write.commit().unwrap();

        let snapshot = snapshot(db);
        let out_key = tables::k_out(a.get(), rel.get(), outgoing.get());
        assert_eq!(
            drain_keys(
                snapshot.lease(),
                CfId::OutAdj,
                TraversalBounds {
                    start: included(&tables::k_out(a.get(), 0, 0)),
                    end: included(&tables::k_out(a.get(), u32::MAX, u64::MAX)),
                },
            ),
            vec![out_key.to_vec()]
        );
        let in_key = tables::k_out(a.get(), rel.get(), incoming.get());
        assert_eq!(
            drain_keys(
                snapshot.lease(),
                CfId::InAdj,
                TraversalBounds {
                    start: included(&tables::k_out(a.get(), 0, 0)),
                    end: included(&tables::k_out(a.get(), u32::MAX, u64::MAX)),
                },
            ),
            vec![in_key.to_vec()]
        );
        assert_eq!(
            drain_keys(
                snapshot.lease(),
                CfId::LabelIndex,
                TraversalBounds {
                    start: included(&tables::k_label(label.get(), 0)),
                    end: included(&tables::k_label(label.get(), u64::MAX)),
                },
            ),
            vec![
                tables::k_label(label.get(), a.get()).to_vec(),
                tables::k_label(label.get(), b.get()).to_vec(),
            ]
        );
        assert_eq!(
            drain_keys(snapshot.lease(), CfId::Nodes, TraversalBounds::UNBOUNDED),
            vec![
                a.get().to_be_bytes().to_vec(),
                b.get().to_be_bytes().to_vec(),
                c.get().to_be_bytes().to_vec(),
            ]
        );
        assert_eq!(
            drain_keys(
                snapshot.lease(),
                CfId::PropIndex,
                TraversalBounds {
                    start: TraversalBound::Excluded(LogicalValue::Bytes(&prop_keys[0])),
                    end: included(&prop_keys[2]),
                },
            ),
            prop_keys[1..].to_vec()
        );
        assert!(drain_keys(
            snapshot.lease(),
            CfId::PropIndex,
            TraversalBounds {
                start: included(&prop_keys[2]),
                end: included(&prop_keys[0]),
            },
        )
        .is_empty());

        drop(snapshot);
        assert_eq!(db.open_read_txn_count(), 0);
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5a Story 2: focused adapter-dispatch round-trip proof for the
    /// three family arms this story adds (`OutPair`, `Degree`, `SelfLoopDegree`), on both the
    /// owned snapshot side (`SnapshotTraversal for SnapshotLease`) and the transaction-local side
    /// (`BorrowingTraversal for RedbLocalTraversalOwner`, reached via `RedbLocalRead`). Each family
    /// is exercised for an empty range, a single-entry range, an inclusive-bound boundary, and a
    /// multi-entry ascending-order range. Read-your-own-writes for these families is already
    /// proven at the product level by
    /// `grax-topology`'s `phase_r_slice3c_products`; this test's job is the lower-level adapter
    /// dispatch (key/value width, byte order, and empty-vs-populated correctness) those higher
    /// tests do not isolate.
    #[test]
    fn out_pair_degree_and_self_loop_degree_traversal_match_the_new_family_dispatch() {
        fn included(v: &[u8]) -> TraversalBound<'_> {
            TraversalBound::Included(LogicalValue::Bytes(v))
        }

        fn drain_owned(cursor: &mut impl OwnedTraversal) -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            while let Some(entry) = cursor.next_entry().unwrap() {
                out.push((entry.key().to_vec(), entry.value().to_vec()));
            }
            out
        }

        fn drain_local(cursor: &mut RedbLocalTraversal<'_>) -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            while let Some(entry) = cursor
                .next_decoded(|entry| Ok((entry.key().to_vec(), entry.value().to_vec())))
                .unwrap()
            {
                out.push(entry);
            }
            out
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-new-families").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let a = write.create_node(Vec::new(), PropMap::new()).unwrap();
        let b = write.create_node(Vec::new(), PropMap::new()).unwrap();
        let c = write.create_node(Vec::new(), PropMap::new()).unwrap();
        let rel_x = RelTypeId(10);
        let rel_y = RelTypeId(20);
        // Two edges a->b at different types: `OutPair`/`Degree` each get two ascending entries.
        let e_ab_x = write.create_edge(a, b, rel_x, PropMap::new()).unwrap();
        let e_ab_y = write.create_edge(a, b, rel_y, PropMap::new()).unwrap();
        // A distinct pair, used to prove bounds exclude it (the "empty range" case below).
        write.create_edge(c, a, rel_x, PropMap::new()).unwrap();
        // Two self-loops on `b` at different types populate two ascending `SelfLoopDegree` buckets
        // (each self-loop edge contributes exactly 1 to its own type's count -- `self_loop_inc` is
        // called once per edge create, not once per adjacency direction).
        write.create_edge(b, b, rel_x, PropMap::new()).unwrap();
        write.create_edge(b, b, rel_y, PropMap::new()).unwrap();
        write.commit().unwrap();

        let mut expected_pair = [
            (
                tables::k_pair(a.get(), b.get(), rel_x.get(), e_ab_x.get()).to_vec(),
                Vec::new(),
            ),
            (
                tables::k_pair(a.get(), b.get(), rel_y.get(), e_ab_y.get()).to_vec(),
                Vec::new(),
            ),
        ];
        expected_pair.sort();
        let expected_pair: Vec<(Vec<u8>, Vec<u8>)> = expected_pair.to_vec();

        let pair_lo = tables::k_pair(a.get(), b.get(), 0, 0);
        let pair_hi = tables::k_pair(a.get(), b.get(), u32::MAX, u64::MAX);
        let pair_single_lo = tables::k_pair(a.get(), b.get(), rel_x.get(), 0);
        let pair_single_hi = tables::k_pair(a.get(), b.get(), rel_x.get(), u64::MAX);
        let pair_empty_lo = tables::k_pair(b.get(), c.get(), 0, 0);
        let pair_empty_hi = tables::k_pair(b.get(), c.get(), u32::MAX, u64::MAX);
        // Bounds set to the exact real keys (not `0`/`MAX`), proving inclusion is honored exactly
        // at the boundary rather than merely "somewhere inside a wide range."
        let pair_boundary_lo = tables::k_pair(a.get(), b.get(), rel_x.get(), e_ab_x.get());
        let pair_boundary_hi = tables::k_pair(a.get(), b.get(), rel_y.get(), e_ab_y.get());

        // `a`'s out-degree has two typed buckets (rel_x, rel_y), each count 1.
        let mut expected_degree = [
            (
                tables::k_degree(a.get(), 0, rel_x.get()).to_vec(),
                1_u64.to_be_bytes().to_vec(),
            ),
            (
                tables::k_degree(a.get(), 0, rel_y.get()).to_vec(),
                1_u64.to_be_bytes().to_vec(),
            ),
        ];
        expected_degree.sort();
        let deg_lo = tables::k_degree(a.get(), 0, 0);
        let deg_hi = tables::k_degree(a.get(), 0, u32::MAX);
        let deg_single_lo = tables::k_degree(a.get(), 0, rel_x.get());
        let deg_single_hi = tables::k_degree(a.get(), 0, rel_x.get());
        let deg_empty_lo = tables::k_degree(c.get(), 1, 0); // `c` has no in-degree
        let deg_empty_hi = tables::k_degree(c.get(), 1, u32::MAX);
        // Exact-key inclusive boundary, mirroring `pair_boundary_lo`/`pair_boundary_hi` above.
        let deg_boundary_lo = tables::k_degree(a.get(), 0, rel_x.get());
        let deg_boundary_hi = tables::k_degree(a.get(), 0, rel_y.get());

        // `b` has two typed self-loop buckets (rel_x, rel_y), each count 1.
        let mut expected_self_loop = [
            (
                tables::k_node_ty(b.get(), rel_x.get()).to_vec(),
                1_u64.to_be_bytes().to_vec(),
            ),
            (
                tables::k_node_ty(b.get(), rel_y.get()).to_vec(),
                1_u64.to_be_bytes().to_vec(),
            ),
        ];
        expected_self_loop.sort();
        let sl_lo = tables::k_node_ty(b.get(), 0);
        let sl_hi = tables::k_node_ty(b.get(), u32::MAX);
        let sl_single_lo = tables::k_node_ty(b.get(), rel_x.get());
        let sl_single_hi = tables::k_node_ty(b.get(), rel_x.get());
        let sl_empty_lo = tables::k_node_ty(a.get(), 0); // `a` has no self-loop
        let sl_empty_hi = tables::k_node_ty(a.get(), u32::MAX);
        let sl_boundary_lo = tables::k_node_ty(b.get(), rel_x.get());
        let sl_boundary_hi = tables::k_node_ty(b.get(), rel_y.get());

        // ---- Snapshot side (`SnapshotTraversal for SnapshotLease`) ----
        let snap = snapshot(db);
        let lease = snap.lease();

        let mut cursor = lease
            .traverse(
                CfId::OutPair,
                TraversalBounds {
                    start: included(&pair_lo),
                    end: included(&pair_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_pair,
            "OutPair multi-entry traversal must be ascending, Unit-valued, and match both created \
             edges"
        );
        let mut cursor = lease
            .traverse(
                CfId::OutPair,
                TraversalBounds {
                    start: included(&pair_single_lo),
                    end: included(&pair_single_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(
                tables::k_pair(a.get(), b.get(), rel_x.get(), e_ab_x.get()).to_vec(),
                Vec::new()
            )]
        );
        let mut cursor = lease
            .traverse(
                CfId::OutPair,
                TraversalBounds {
                    start: included(&pair_boundary_lo),
                    end: included(&pair_boundary_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_pair,
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let mut cursor = lease
            .traverse(
                CfId::OutPair,
                TraversalBounds {
                    start: included(&pair_empty_lo),
                    end: included(&pair_empty_hi),
                },
            )
            .unwrap();
        assert!(
            drain_owned(&mut cursor).is_empty(),
            "an unrelated pair must be empty"
        );

        let mut cursor = lease
            .traverse(
                CfId::Degree,
                TraversalBounds {
                    start: included(&deg_lo),
                    end: included(&deg_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_degree.to_vec(),
            "Degree multi-entry traversal must be ascending and match both typed out-degree buckets"
        );
        let mut cursor = lease
            .traverse(
                CfId::Degree,
                TraversalBounds {
                    start: included(&deg_single_lo),
                    end: included(&deg_single_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(
                tables::k_degree(a.get(), 0, rel_x.get()).to_vec(),
                1_u64.to_be_bytes().to_vec()
            )]
        );
        let mut cursor = lease
            .traverse(
                CfId::Degree,
                TraversalBounds {
                    start: included(&deg_boundary_lo),
                    end: included(&deg_boundary_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_degree.to_vec(),
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let mut cursor = lease
            .traverse(
                CfId::Degree,
                TraversalBounds {
                    start: included(&deg_empty_lo),
                    end: included(&deg_empty_hi),
                },
            )
            .unwrap();
        assert!(drain_owned(&mut cursor).is_empty());

        let mut cursor = lease
            .traverse(
                CfId::SelfLoopDegree,
                TraversalBounds {
                    start: included(&sl_lo),
                    end: included(&sl_hi),
                },
            )
            .unwrap();
        let got = drain_owned(&mut cursor);
        assert_eq!(
            got,
            expected_self_loop.to_vec(),
            "SelfLoopDegree must yield both typed self-loop buckets for `b`, ascending, each \
             counting the one self-loop edge of its type"
        );
        let mut cursor = lease
            .traverse(
                CfId::SelfLoopDegree,
                TraversalBounds {
                    start: included(&sl_single_lo),
                    end: included(&sl_single_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(
                tables::k_node_ty(b.get(), rel_x.get()).to_vec(),
                1_u64.to_be_bytes().to_vec()
            )]
        );
        let mut cursor = lease
            .traverse(
                CfId::SelfLoopDegree,
                TraversalBounds {
                    start: included(&sl_boundary_lo),
                    end: included(&sl_boundary_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_self_loop.to_vec(),
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let mut cursor = lease
            .traverse(
                CfId::SelfLoopDegree,
                TraversalBounds {
                    start: included(&sl_empty_lo),
                    end: included(&sl_empty_hi),
                },
            )
            .unwrap();
        assert!(
            drain_owned(&mut cursor).is_empty(),
            "a node with no self-loop must be empty"
        );
        drop(snap);

        // ---- Local side (`BorrowingTraversal for RedbLocalTraversalOwner`, via `RedbLocalRead`,
        // reached the same way production code does: `WriteTxn::local_read()`) ----
        let w = db.begin_write().unwrap();
        let view = w.local_read();
        let local = view.selected();

        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::OutPair,
                    TraversalBounds {
                        start: included(&pair_lo),
                        end: included(&pair_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                expected_pair,
                "local OutPair traversal must match the snapshot-side result"
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::OutPair,
                    TraversalBounds {
                        start: included(&pair_single_lo),
                        end: included(&pair_single_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                vec![(
                    tables::k_pair(a.get(), b.get(), rel_x.get(), e_ab_x.get()).to_vec(),
                    Vec::new()
                )],
                "local OutPair single-entry traversal must preserve the Unit-valued empty slice"
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::OutPair,
                    TraversalBounds {
                        start: included(&pair_boundary_lo),
                        end: included(&pair_boundary_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                expected_pair,
                "local inclusive bounds set to the exact real keys must include both boundary \
                 entries"
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::OutPair,
                    TraversalBounds {
                        start: included(&pair_empty_lo),
                        end: included(&pair_empty_hi),
                    },
                )
                .unwrap();
            assert!(drain_local(&mut cursor).is_empty());
        }

        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::Degree,
                    TraversalBounds {
                        start: included(&deg_lo),
                        end: included(&deg_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                expected_degree.to_vec(),
                "local Degree traversal must match the snapshot-side ascending result"
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::Degree,
                    TraversalBounds {
                        start: included(&deg_single_lo),
                        end: included(&deg_single_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                vec![(
                    tables::k_degree(a.get(), 0, rel_x.get()).to_vec(),
                    1_u64.to_be_bytes().to_vec()
                )]
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::Degree,
                    TraversalBounds {
                        start: included(&deg_boundary_lo),
                        end: included(&deg_boundary_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                expected_degree.to_vec(),
                "local inclusive bounds set to the exact real keys must include both boundary \
                 entries"
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::Degree,
                    TraversalBounds {
                        start: included(&deg_empty_lo),
                        end: included(&deg_empty_hi),
                    },
                )
                .unwrap();
            assert!(drain_local(&mut cursor).is_empty());
        }

        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::SelfLoopDegree,
                    TraversalBounds {
                        start: included(&sl_lo),
                        end: included(&sl_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                expected_self_loop.to_vec(),
                "local SelfLoopDegree traversal must match the snapshot-side ascending result"
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::SelfLoopDegree,
                    TraversalBounds {
                        start: included(&sl_single_lo),
                        end: included(&sl_single_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                vec![(
                    tables::k_node_ty(b.get(), rel_x.get()).to_vec(),
                    1_u64.to_be_bytes().to_vec()
                )]
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::SelfLoopDegree,
                    TraversalBounds {
                        start: included(&sl_boundary_lo),
                        end: included(&sl_boundary_hi),
                    },
                )
                .unwrap();
            assert_eq!(
                drain_local(&mut cursor),
                expected_self_loop.to_vec(),
                "local inclusive bounds set to the exact real keys must include both boundary \
                 entries"
            );
        }
        {
            let mut cursor = local
                .borrowing_traversal(
                    CfId::SelfLoopDegree,
                    TraversalBounds {
                        start: included(&sl_empty_lo),
                        end: included(&sl_empty_hi),
                    },
                )
                .unwrap();
            assert!(drain_local(&mut cursor).is_empty());
        }

        drop(view);
        w.rollback();
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5a Story 4: focused adapter-dispatch round-trip proof for the
    /// four family arms this story adds (`LabelRev`, `ReltypeRev`, `PropkeyRev`,
    /// `IndexByDefinition`) and the new [`SnapshotTraversal::entry_count`] capability, exercising
    /// an empty range, a single-entry range, an inclusive-bound boundary at real existing keys, and
    /// a multi-entry ascending-order range with exact tuples -- mirroring
    /// `out_pair_degree_and_self_loop_degree_traversal_match_the_new_family_dispatch`'s Story 2
    /// rigor. Snapshot-only, per this story's scope (no `LocalRead` administration API exists).
    #[test]
    fn name_rev_and_index_by_definition_traversal_match_the_new_family_dispatch() {
        fn included(v: &[u8]) -> TraversalBound<'_> {
            TraversalBound::Included(LogicalValue::Bytes(v))
        }

        fn u32_included(v: u32) -> TraversalBound<'static> {
            TraversalBound::Included(LogicalValue::U32(v))
        }

        fn drain_owned(cursor: &mut impl OwnedTraversal) -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            while let Some(entry) = cursor.next_entry().unwrap() {
                out.push((entry.key().to_vec(), entry.value().to_vec()));
            }
            out
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-name-rev-and-index-by-definition").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        // Two names per dictionary -- interning order is ascending-id order, so this both
        // populates a real multi-entry ascending case and lets a narrowed bound isolate one.
        let label_a = write.intern_label("Alpha").unwrap();
        let label_b = write.intern_label("Beta").unwrap();
        let rel_a = write.intern_reltype("LINKS").unwrap();
        let rel_b = write.intern_reltype("KNOWS").unwrap();
        let prop_a = write.intern_propkey("rank").unwrap();
        let prop_b = write.intern_propkey("weight").unwrap();
        // Two index definitions, on two distinct (label, prop) pairs, so `IndexByDefinition` also
        // gets a real two-entry ascending set.
        let index_1 = write.next_index_id().unwrap();
        let gen_1 = write.next_generation(index_1).unwrap();
        write
            .set_index_definition(label_a, prop_a, index_1, gen_1)
            .unwrap();
        let index_2 = write.next_index_id().unwrap();
        let gen_2 = write.next_generation(index_2).unwrap();
        write
            .set_index_definition(label_b, prop_b, index_2, gen_2)
            .unwrap();
        write.commit().unwrap();

        let snap = snapshot(db);
        let lease = snap.lease();

        // ---- entry_count ----
        assert_eq!(lease.entry_count(CfId::LabelRev).unwrap(), 2);
        assert_eq!(lease.entry_count(CfId::ReltypeRev).unwrap(), 2);
        assert_eq!(lease.entry_count(CfId::PropkeyRev).unwrap(), 2);
        assert_eq!(lease.entry_count(CfId::IndexByDefinition).unwrap(), 2);

        // ---- LabelRev: multi-entry ascending, single-entry, exact-key boundary, empty range ----
        let expected_label_rev: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut v = vec![
                (label_a.get().to_be_bytes().to_vec(), b"Alpha".to_vec()),
                (label_b.get().to_be_bytes().to_vec(), b"Beta".to_vec()),
            ];
            v.sort();
            v
        };
        let mut cursor = lease
            .traverse(CfId::LabelRev, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_label_rev,
            "LabelRev multi-entry traversal must be ascending and match both interned labels"
        );
        let mut cursor = lease
            .traverse(
                CfId::LabelRev,
                TraversalBounds {
                    start: u32_included(label_a.get()),
                    end: u32_included(label_a.get()),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(label_a.get().to_be_bytes().to_vec(), b"Alpha".to_vec())]
        );
        let lo_id = label_a.get().min(label_b.get());
        let hi_id = label_a.get().max(label_b.get());
        let mut cursor = lease
            .traverse(
                CfId::LabelRev,
                TraversalBounds {
                    start: u32_included(lo_id),
                    end: u32_included(hi_id),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_label_rev,
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let mut cursor = lease
            .traverse(
                CfId::LabelRev,
                TraversalBounds {
                    start: u32_included(label_b.get() + 1000),
                    end: u32_included(label_b.get() + 1000),
                },
            )
            .unwrap();
        assert!(
            drain_owned(&mut cursor).is_empty(),
            "an unused id must be empty"
        );

        // ---- ReltypeRev: multi-entry ascending, single-entry, exact-key boundary, empty range,
        // all with exact tuples ----
        let expected_reltype_rev: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut v = vec![
                (rel_a.get().to_be_bytes().to_vec(), b"LINKS".to_vec()),
                (rel_b.get().to_be_bytes().to_vec(), b"KNOWS".to_vec()),
            ];
            v.sort();
            v
        };
        let mut cursor = lease
            .traverse(CfId::ReltypeRev, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(drain_owned(&mut cursor), expected_reltype_rev);
        let mut cursor = lease
            .traverse(
                CfId::ReltypeRev,
                TraversalBounds {
                    start: u32_included(rel_a.get()),
                    end: u32_included(rel_a.get()),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(rel_a.get().to_be_bytes().to_vec(), b"LINKS".to_vec())]
        );
        let lo_id = rel_a.get().min(rel_b.get());
        let hi_id = rel_a.get().max(rel_b.get());
        let mut cursor = lease
            .traverse(
                CfId::ReltypeRev,
                TraversalBounds {
                    start: u32_included(lo_id),
                    end: u32_included(hi_id),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_reltype_rev,
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let mut cursor = lease
            .traverse(
                CfId::ReltypeRev,
                TraversalBounds {
                    start: u32_included(rel_b.get() + 1000),
                    end: u32_included(rel_b.get() + 1000),
                },
            )
            .unwrap();
        assert!(
            drain_owned(&mut cursor).is_empty(),
            "an unused id must be empty"
        );

        // ---- PropkeyRev: multi-entry ascending, single-entry, exact-key boundary, empty range,
        // all with exact tuples ----
        let expected_propkey_rev: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut v = vec![
                (prop_a.get().to_be_bytes().to_vec(), b"rank".to_vec()),
                (prop_b.get().to_be_bytes().to_vec(), b"weight".to_vec()),
            ];
            v.sort();
            v
        };
        let mut cursor = lease
            .traverse(CfId::PropkeyRev, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(drain_owned(&mut cursor), expected_propkey_rev);
        let mut cursor = lease
            .traverse(
                CfId::PropkeyRev,
                TraversalBounds {
                    start: u32_included(prop_a.get()),
                    end: u32_included(prop_a.get()),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(prop_a.get().to_be_bytes().to_vec(), b"rank".to_vec())]
        );
        let lo_id = prop_a.get().min(prop_b.get());
        let hi_id = prop_a.get().max(prop_b.get());
        let mut cursor = lease
            .traverse(
                CfId::PropkeyRev,
                TraversalBounds {
                    start: u32_included(lo_id),
                    end: u32_included(hi_id),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_propkey_rev,
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let mut cursor = lease
            .traverse(
                CfId::PropkeyRev,
                TraversalBounds {
                    start: u32_included(prop_b.get() + 1000),
                    end: u32_included(prop_b.get() + 1000),
                },
            )
            .unwrap();
        assert!(
            drain_owned(&mut cursor).is_empty(),
            "an unused id must be empty"
        );

        // ---- IndexByDefinition: multi-entry ascending, single-entry, exact-key boundary, empty
        // range ----
        let key_1 = {
            let mut k = [0u8; 8];
            k[0..4].copy_from_slice(&label_a.get().to_be_bytes());
            k[4..8].copy_from_slice(&prop_a.get().to_be_bytes());
            k
        };
        let key_2 = {
            let mut k = [0u8; 8];
            k[0..4].copy_from_slice(&label_b.get().to_be_bytes());
            k[4..8].copy_from_slice(&prop_b.get().to_be_bytes());
            k
        };
        let value_1 = tables::k_gen(index_1.get(), gen_1.get());
        let value_2 = tables::k_gen(index_2.get(), gen_2.get());
        let expected_index_by_def: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut v = vec![
                (key_1.to_vec(), value_1.to_vec()),
                (key_2.to_vec(), value_2.to_vec()),
            ];
            v.sort();
            v
        };
        let mut cursor = lease
            .traverse(CfId::IndexByDefinition, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_index_by_def,
            "IndexByDefinition multi-entry traversal must be ascending and match both definitions"
        );
        let mut cursor = lease
            .traverse(
                CfId::IndexByDefinition,
                TraversalBounds {
                    start: included(&key_1),
                    end: included(&key_1),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(key_1.to_vec(), value_1.to_vec())]
        );
        let (boundary_lo, boundary_hi) = if key_1 < key_2 {
            (key_1, key_2)
        } else {
            (key_2, key_1)
        };
        let mut cursor = lease
            .traverse(
                CfId::IndexByDefinition,
                TraversalBounds {
                    start: included(&boundary_lo),
                    end: included(&boundary_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_index_by_def,
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let empty_key = {
            let mut k = [0u8; 8];
            k[0..4].copy_from_slice(&(label_b.get() + 1000).to_be_bytes());
            k[4..8].copy_from_slice(&prop_b.get().to_be_bytes());
            k
        };
        let mut cursor = lease
            .traverse(
                CfId::IndexByDefinition,
                TraversalBounds {
                    start: included(&empty_key),
                    end: included(&empty_key),
                },
            )
            .unwrap();
        assert!(drain_owned(&mut cursor).is_empty());

        drop(snap);
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5d Story 1: focused adapter-dispatch round-trip proof for the new
    /// `CfId::IndexCatalog` traversal arm `Database::due_index_jobs` now uses, mirroring the
    /// empty/single-entry/inclusive-boundary/multi-entry rigor of the sibling Story 4/2 adapter
    /// tests above (`name_rev_and_index_by_definition_traversal_match_the_new_family_dispatch`).
    #[test]
    fn index_catalog_traversal_matches_the_new_family_dispatch() {
        fn included(v: &[u8]) -> TraversalBound<'_> {
            TraversalBound::Included(LogicalValue::Bytes(v))
        }

        fn drain_owned(cursor: &mut impl OwnedTraversal) -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            while let Some(entry) = cursor.next_entry().unwrap() {
                out.push((entry.key().to_vec(), entry.value().to_vec()));
            }
            out
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-index-catalog").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let index_1 = write.next_index_id().unwrap();
        let gen_1 = write.next_generation(index_1).unwrap();
        let index_2 = write.next_index_id().unwrap();
        let gen_2 = write.next_generation(index_2).unwrap();
        let row_1 = crate::CatalogRow {
            state: crate::IndexState::Building,
            error: None,
            watermark: Some(5),
            job_id: Some(crate::IndexJobId(1)),
        };
        let row_2 = crate::CatalogRow {
            state: crate::IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        };
        write.set_index_catalog(index_1, gen_1, &row_1).unwrap();
        write.set_index_catalog(index_2, gen_2, &row_2).unwrap();
        write.commit().unwrap();

        let snap = snapshot(db);
        let lease = snap.lease();

        // No `entry_count` assertion here: this story deliberately leaves `CfId::IndexCatalog` out of
        // `SnapshotTraversal::entry_count`'s family match -- `due_index_jobs` has no charged
        // preflight to satisfy (it is an uncharged internal scheduler-discovery read), unlike the
        // 5a Story 4 additions that served a charged enumeration.
        let key_1 = tables::k_gen(index_1.get(), gen_1.get());
        let key_2 = tables::k_gen(index_2.get(), gen_2.get());
        let value_1 = crate::record::encode(&row_1).unwrap();
        let value_2 = crate::record::encode(&row_2).unwrap();
        let expected: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut v = vec![
                (key_1.to_vec(), value_1.clone()),
                (key_2.to_vec(), value_2.clone()),
            ];
            v.sort();
            v
        };

        // ---- multi-entry ascending, exact byte match ----
        let mut cursor = lease
            .traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected,
            "IndexCatalog multi-entry traversal must be ascending and match both rows exactly"
        );

        // ---- single-entry narrowing at a real key ----
        let mut cursor = lease
            .traverse(
                CfId::IndexCatalog,
                TraversalBounds {
                    start: included(&key_1),
                    end: included(&key_1),
                },
            )
            .unwrap();
        assert_eq!(drain_owned(&mut cursor), vec![(key_1.to_vec(), value_1)]);

        // ---- inclusive bounds at the exact real boundary keys ----
        let (boundary_lo, boundary_hi) = if key_1 < key_2 {
            (key_1, key_2)
        } else {
            (key_2, key_1)
        };
        let mut cursor = lease
            .traverse(
                CfId::IndexCatalog,
                TraversalBounds {
                    start: included(&boundary_lo),
                    end: included(&boundary_hi),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected,
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );

        // ---- empty range outside both keys ----
        let empty_key = tables::k_gen(index_2.get() + 1000, gen_2.get());
        let mut cursor = lease
            .traverse(
                CfId::IndexCatalog,
                TraversalBounds {
                    start: included(&empty_key),
                    end: included(&empty_key),
                },
            )
            .unwrap();
        assert!(drain_owned(&mut cursor).is_empty());

        drop(snap);
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5e Story 1: focused adapter-dispatch round-trip proof for the new
    /// `BorrowingTraversal for RedbMutationBatch` `CfId::IndexCatalog` arm the admitted-phase
    /// reclamation rescan now uses, mirroring `index_catalog_traversal_matches_the_new_family_dispatch`'s
    /// empty/single-entry/inclusive-boundary/multi-entry rigor on the borrowing (uncommitted,
    /// transaction-local) side, plus pending-insert/pending-delete visibility.
    #[test]
    fn index_catalog_borrowing_traversal_matches_the_new_family_dispatch() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("borrowing-traversal-index-catalog").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);
        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let session = RedbWriteSession::begin(raw).unwrap();
        let mut batch = session.mutation_batch().unwrap();

        let key_1 = tables::k_gen(201, 1);
        let key_2 = tables::k_gen(202, 1);
        let key_old = tables::k_gen(203, 1);
        let row_1 = crate::CatalogRow {
            state: crate::IndexState::Building,
            error: None,
            watermark: Some(7),
            job_id: Some(crate::IndexJobId(11)),
        };
        let row_2 = crate::CatalogRow {
            state: crate::IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        };
        let row_old = crate::CatalogRow {
            state: crate::IndexState::Failed,
            error: None,
            watermark: None,
            job_id: Some(crate::IndexJobId(9)),
        };
        let value_1 = crate::record::encode(&row_1).unwrap();
        let value_2 = crate::record::encode(&row_2).unwrap();
        let value_old = crate::record::encode(&row_old).unwrap();

        batch
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&key_old),
                LogicalValue::Bytes(&value_old),
            )
            .unwrap();
        batch
            .blind_delete(CfId::IndexCatalog, LogicalValue::Bytes(&key_old))
            .unwrap();
        batch
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&key_1),
                LogicalValue::Bytes(&value_1),
            )
            .unwrap();
        batch
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&key_2),
                LogicalValue::Bytes(&value_2),
            )
            .unwrap();

        let expected: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut v = vec![
                (key_1.to_vec(), value_1.clone()),
                (key_2.to_vec(), value_2.clone()),
            ];
            v.sort();
            v
        };

        // ---- multi-entry ascending, pending-only state (nothing committed) ----
        // Bounded to this test's own index-id range (200-210) rather than `UNBOUNDED`, so the
        // fixture's own pre-seeded `index_catalog` row (key `[9;8]`, outside this range) is not
        // picked up alongside this test's own pending puts/deletes.
        let scan_lo = tables::k_gen(200, 0);
        let scan_hi = tables::k_gen(210, 0);
        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::IndexCatalog,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(&scan_lo)),
                    end: TraversalBound::Included(LogicalValue::Bytes(&scan_hi)),
                },
            ),
            expected,
            "borrowing IndexCatalog traversal must reflect pending puts/deletes, not committed state"
        );

        // ---- single-entry narrowing at a real key ----
        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::IndexCatalog,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(&key_1)),
                    end: TraversalBound::Included(LogicalValue::Bytes(&key_1)),
                },
            ),
            vec![(key_1.to_vec(), value_1.clone())]
        );

        // ---- inclusive bounds at the exact real boundary keys ----
        let (boundary_lo, boundary_hi) = if key_1 < key_2 {
            (&key_1, &key_2)
        } else {
            (&key_2, &key_1)
        };
        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::IndexCatalog,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(boundary_lo)),
                    end: TraversalBound::Included(LogicalValue::Bytes(boundary_hi)),
                },
            ),
            expected
        );

        // ---- empty range outside both keys ----
        let empty_key = tables::k_gen(9999, 1);
        assert!(collect_borrowing_entries(
            &batch,
            CfId::IndexCatalog,
            TraversalBounds {
                start: TraversalBound::Included(LogicalValue::Bytes(&empty_key)),
                end: TraversalBound::Included(LogicalValue::Bytes(&empty_key)),
            },
        )
        .is_empty());

        drop(batch);
        session.rollback();
        raw_owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5e Story 2: focused adapter-dispatch round-trip proof for the new
    /// `CfId::IndexJobs` owned `SnapshotTraversal` arm terminal-history pruning's precheck now uses,
    /// mirroring `index_catalog_traversal_matches_the_new_family_dispatch`'s
    /// empty/single-entry/inclusive-boundary/multi-entry rigor for this u32-keyed family.
    #[test]
    fn index_jobs_traversal_matches_the_new_family_dispatch() {
        fn drain_owned(cursor: &mut impl OwnedTraversal) -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            while let Some(entry) = cursor.next_entry().unwrap() {
                out.push((entry.key().to_vec(), entry.value().to_vec()));
            }
            out
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-index-jobs").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let job_1 = write.next_index_job_id().unwrap();
        let job_2 = write.next_index_job_id().unwrap();
        let record_1 = crate::JobRecord {
            kind: crate::JobKind::Create,
            index_id: crate::IndexId(1),
            generation: crate::Generation(0),
            label: LabelId(1),
            prop: PropKeyId(2),
            status: crate::JobStatus::Building,
            error: None,
            progress: Some(5),
        };
        let record_2 = crate::JobRecord {
            kind: crate::JobKind::Drop,
            index_id: crate::IndexId(2),
            generation: crate::Generation(0),
            label: LabelId(3),
            prop: PropKeyId(4),
            status: crate::JobStatus::Dropping,
            error: None,
            progress: None,
        };
        write.set_index_job(job_1, &record_1).unwrap();
        write.set_index_job(job_2, &record_2).unwrap();
        write.commit().unwrap();

        let snap = snapshot(db);
        let lease = snap.lease();

        let key_1 = job_1.get().to_be_bytes().to_vec();
        let key_2 = job_2.get().to_be_bytes().to_vec();
        let value_1 = crate::record::encode(&record_1).unwrap();
        let value_2 = crate::record::encode(&record_2).unwrap();
        let expected: Vec<(Vec<u8>, Vec<u8>)> = {
            let mut v = vec![
                (key_1.clone(), value_1.clone()),
                (key_2.clone(), value_2.clone()),
            ];
            v.sort();
            v
        };

        // ---- multi-entry ascending, exact byte match ----
        let mut cursor = lease
            .traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected,
            "IndexJobs multi-entry traversal must be ascending and match both rows exactly"
        );

        // ---- single-entry narrowing at a real key ----
        let mut cursor = lease
            .traverse(
                CfId::IndexJobs,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U32(job_1.get())),
                    end: TraversalBound::Included(LogicalValue::U32(job_1.get())),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(key_1.clone(), value_1.clone())]
        );

        // ---- inclusive bounds at the exact real boundary keys ----
        let (lo, hi) = if job_1.get() < job_2.get() {
            (job_1.get(), job_2.get())
        } else {
            (job_2.get(), job_1.get())
        };
        let mut cursor = lease
            .traverse(
                CfId::IndexJobs,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U32(lo)),
                    end: TraversalBound::Included(LogicalValue::U32(hi)),
                },
            )
            .unwrap();
        assert_eq!(drain_owned(&mut cursor), expected);

        // ---- empty range outside both keys ----
        let empty_id = job_2.get() + 1000;
        let mut cursor = lease
            .traverse(
                CfId::IndexJobs,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U32(empty_id)),
                    end: TraversalBound::Included(LogicalValue::U32(empty_id)),
                },
            )
            .unwrap();
        assert!(drain_owned(&mut cursor).is_empty());

        drop(snap);
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5e Story 2: focused adapter-dispatch round-trip proof for the new
    /// `BorrowingTraversal for RedbMutationBatch` `CfId::IndexJobs` arm the admitted-phase pruning
    /// rescan now uses, mirroring the owned-side rigor above plus pending-insert/pending-delete
    /// visibility.
    #[test]
    fn index_jobs_borrowing_traversal_matches_the_new_family_dispatch() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("borrowing-traversal-index-jobs").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);
        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let session = RedbWriteSession::begin(raw).unwrap();
        let mut batch = session.mutation_batch().unwrap();

        let record_1 = crate::JobRecord {
            kind: crate::JobKind::Create,
            index_id: crate::IndexId(11),
            generation: crate::Generation(0),
            label: LabelId(1),
            prop: PropKeyId(2),
            status: crate::JobStatus::Building,
            error: None,
            progress: None,
        };
        let record_2 = crate::JobRecord {
            kind: crate::JobKind::Drop,
            index_id: crate::IndexId(12),
            generation: crate::Generation(0),
            label: LabelId(3),
            prop: PropKeyId(4),
            status: crate::JobStatus::Dropping,
            error: None,
            progress: None,
        };
        let record_old = crate::JobRecord {
            kind: crate::JobKind::Create,
            index_id: crate::IndexId(13),
            generation: crate::Generation(0),
            label: LabelId(5),
            prop: PropKeyId(6),
            status: crate::JobStatus::Online,
            error: None,
            progress: None,
        };
        let value_1 = crate::record::encode(&record_1).unwrap();
        let value_2 = crate::record::encode(&record_2).unwrap();
        let value_old = crate::record::encode(&record_old).unwrap();

        batch
            .blind_put(
                CfId::IndexJobs,
                LogicalValue::U32(301),
                LogicalValue::Bytes(&value_old),
            )
            .unwrap();
        batch
            .blind_delete(CfId::IndexJobs, LogicalValue::U32(301))
            .unwrap();
        batch
            .blind_put(
                CfId::IndexJobs,
                LogicalValue::U32(101),
                LogicalValue::Bytes(&value_1),
            )
            .unwrap();
        batch
            .blind_put(
                CfId::IndexJobs,
                LogicalValue::U32(102),
                LogicalValue::Bytes(&value_2),
            )
            .unwrap();

        let key_1 = 101_u32.to_be_bytes().to_vec();
        let key_2 = 102_u32.to_be_bytes().to_vec();
        let expected = vec![
            (key_1.clone(), value_1.clone()),
            (key_2.clone(), value_2.clone()),
        ];

        // Bounded to this test's own job-id range (100-310) rather than `UNBOUNDED`, so the
        // fixture's own pre-seeded `index_jobs` row (key `5`, outside this range) is not picked up
        // alongside this test's own pending puts/deletes.
        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::IndexJobs,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U32(100)),
                    end: TraversalBound::Included(LogicalValue::U32(310)),
                },
            ),
            expected,
            "borrowing IndexJobs traversal must reflect pending puts/deletes, not committed state"
        );

        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::IndexJobs,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U32(101)),
                    end: TraversalBound::Included(LogicalValue::U32(101)),
                },
            ),
            vec![(key_1.clone(), value_1.clone())]
        );

        assert_eq!(
            collect_borrowing_entries(
                &batch,
                CfId::IndexJobs,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::U32(101)),
                    end: TraversalBound::Included(LogicalValue::U32(102)),
                },
            ),
            expected
        );

        assert!(collect_borrowing_entries(
            &batch,
            CfId::IndexJobs,
            TraversalBounds {
                start: TraversalBound::Included(LogicalValue::U32(9999)),
                end: TraversalBound::Included(LogicalValue::U32(9999)),
            },
        )
        .is_empty());

        drop(batch);
        session.rollback();
        raw_owned.close().unwrap();
    }

    /// A key value satisfying `family`'s own key codec, used only to prove
    /// `WriteSession::blind_delete`'s family-dispatch rejection is genuine (not an incidental
    /// key-shape mismatch masking the real "outside the blind-delete boundary" error every
    /// unsupported family must return).
    fn valid_key_for(family: CfId) -> LogicalValue<'static> {
        match family.descriptor().key {
            Codec::U32 => LogicalValue::U32(1),
            Codec::U64 => LogicalValue::U64(1),
            Codec::Utf8 => LogicalValue::Utf8("k"),
            Codec::Unit => LogicalValue::Unit,
            Codec::Bytes => LogicalValue::Bytes(b"k"),
            Codec::Fixed8 => LogicalValue::Bytes(&[0u8; 8]),
            Codec::Fixed12 => LogicalValue::Bytes(&[0u8; 12]),
            Codec::Fixed13 => LogicalValue::Bytes(&[0u8; 13]),
            Codec::Fixed20 => LogicalValue::Bytes(&[0u8; 20]),
            Codec::Fixed28 => LogicalValue::Bytes(&[0u8; 28]),
        }
    }

    /// Phase R Slice 5 sub-slice 5e Story 2: focused proof that `WriteSession::blind_delete`'s new
    /// `CfId::IndexJobs` dispatch actually removes an already-persisted row committed by an earlier,
    /// separate transaction (round-tripped through a fresh read after commit) -- not merely a
    /// pending write within the same session -- and that every family besides
    /// `IndexByDefinition`/`IndexJobs` remains outside the blind-delete boundary, each rejected with
    /// a genuinely valid, family-shaped key, exactly as `blind_put`'s own discipline requires.
    #[test]
    fn write_session_blind_delete_supports_index_jobs_and_still_rejects_other_families() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("write-session-blind-delete-index-jobs").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path))
            .unwrap();
        let database = owned.handle();
        let initialize = database.begin_write().unwrap();
        {
            let mut meta = initialize.open_table(definitions::META).unwrap();
            meta.insert(tables::M_COMMIT_SEQ, 0_u64.to_be_bytes().as_slice())
                .unwrap();
        }
        initialize.commit().unwrap();

        let record = crate::JobRecord {
            kind: crate::JobKind::Create,
            index_id: crate::IndexId(1),
            generation: crate::Generation(0),
            label: LabelId(1),
            prop: PropKeyId(2),
            status: crate::JobStatus::Building,
            error: None,
            progress: None,
        };
        let encoded = crate::record::encode(&record).unwrap();

        // Seed and commit the job in its own transaction first, so the deletion below removes an
        // already-persisted, cross-transaction row rather than a pending write in the same session.
        let seed = RedbWriteSession::begin(database).unwrap();
        seed.blind_put(
            CfId::IndexJobs,
            LogicalValue::U32(7),
            LogicalValue::Bytes(&encoded),
        )
        .unwrap();
        WriteSession::commit(seed).unwrap();

        let session = RedbWriteSession::begin(database).unwrap();
        session
            .blind_delete(CfId::IndexJobs, LogicalValue::U32(7))
            .unwrap();

        // Every family except IndexByDefinition/IndexJobs remains outside the blind-delete
        // boundary.
        for family in CfId::ALL {
            if matches!(family, CfId::IndexByDefinition | CfId::IndexJobs) {
                continue;
            }
            assert!(
                matches!(
                    session.blind_delete(family, valid_key_for(family)),
                    Err(StorageError::Codec(message)) if message.contains("blind-delete boundary")
                ),
                "expected {family:?} to remain outside the blind-delete boundary"
            );
        }
        WriteSession::commit(session).unwrap();

        let read = database.begin_read().unwrap();
        assert!(read
            .open_table(definitions::INDEX_JOBS)
            .unwrap()
            .get(7)
            .unwrap()
            .is_none());

        drop(read);
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5a Stories 5-6: focused adapter-dispatch round-trip proof for the
    /// `Meta` and `StatReltypeCount` traversal arms and the new
    /// [`SnapshotDiagnostics::family_stored_bytes`] capability these stories add. `Meta` is tested
    /// against two specific, stable, always-present keys (`stat_edge_count`/`stat_node_count`)
    /// rather than the whole table, so this test does not couple to every current or future meta
    /// key. Mirrors the empty/single-entry/inclusive-boundary/multi-entry rigor of the Story 2/4
    /// adapter tests.
    #[test]
    fn meta_and_stat_reltype_count_traversal_and_family_stored_bytes_match_the_new_dispatch() {
        fn u32_included(v: u32) -> TraversalBound<'static> {
            TraversalBound::Included(LogicalValue::U32(v))
        }

        fn utf8_included(v: &str) -> TraversalBound<'_> {
            TraversalBound::Included(LogicalValue::Utf8(v))
        }

        fn drain_owned(cursor: &mut impl OwnedTraversal) -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            while let Some(entry) = cursor.next_entry().unwrap() {
                out.push((entry.key().to_vec(), entry.value().to_vec()));
            }
            out
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-meta-and-stat-reltype").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let a = write.create_node(Vec::new(), PropMap::new()).unwrap();
        let b = write.create_node(Vec::new(), PropMap::new()).unwrap();
        let rel_a = RelTypeId(10);
        let rel_b = RelTypeId(20);
        write.create_edge(a, b, rel_a, PropMap::new()).unwrap();
        write.create_edge(a, b, rel_b, PropMap::new()).unwrap();
        write.commit().unwrap();

        let snap = snapshot(db);
        let lease = snap.lease();

        // ---- Meta: single-entry (a stable known key), empty range, multi-entry ascending, and an
        // exact-key boundary derived from that same multi-entry set's own first/last key (so this
        // does not assume, enumerate, or couple to exactly which other meta keys currently exist
        // between two named constants) ----
        let node_count_key = tables::M_NODE_COUNT;
        let mut cursor = lease
            .traverse(
                CfId::Meta,
                TraversalBounds {
                    start: utf8_included(node_count_key),
                    end: utf8_included(node_count_key),
                },
            )
            .unwrap();
        let got = drain_owned(&mut cursor);
        assert_eq!(got.len(), 1, "exactly the requested meta key");
        assert_eq!(got[0].0, node_count_key.as_bytes());

        let mut cursor = lease
            .traverse(CfId::Meta, TraversalBounds::UNBOUNDED)
            .unwrap();
        let all_meta = drain_owned(&mut cursor);
        assert!(
            all_meta.len() >= 2,
            "a freshly created database has more than one meta key"
        );
        assert!(
            all_meta.iter().any(|(k, _)| k == node_count_key.as_bytes()),
            "the known node-count key must be present"
        );
        assert!(
            all_meta
                .iter()
                .any(|(k, _)| k == tables::M_EDGE_COUNT.as_bytes()),
            "the known edge-count key must be present"
        );
        assert!(
            all_meta.windows(2).all(|w| w[0].0 < w[1].0),
            "Meta traversal must be strictly ascending by key"
        );
        let first_key = std::str::from_utf8(&all_meta.first().unwrap().0).unwrap();
        let last_key = std::str::from_utf8(&all_meta.last().unwrap().0).unwrap();
        let mut cursor = lease
            .traverse(
                CfId::Meta,
                TraversalBounds {
                    start: utf8_included(first_key),
                    end: utf8_included(last_key),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            all_meta,
            "inclusive bounds set to the real first/last existing keys must include the complete \
             set, ascending"
        );

        let mut cursor = lease
            .traverse(
                CfId::Meta,
                TraversalBounds {
                    start: utf8_included("zzz_unused_meta_key"),
                    end: utf8_included("zzz_unused_meta_key"),
                },
            )
            .unwrap();
        assert!(
            drain_owned(&mut cursor).is_empty(),
            "an unused key must be empty"
        );

        // ---- StatReltypeCount: multi-entry ascending, single-entry, exact-key boundary, empty
        // range, all with exact tuples ----
        let mut expected_reltype_count = [
            (
                rel_a.get().to_be_bytes().to_vec(),
                1_u64.to_be_bytes().to_vec(),
            ),
            (
                rel_b.get().to_be_bytes().to_vec(),
                1_u64.to_be_bytes().to_vec(),
            ),
        ];
        expected_reltype_count.sort();
        let mut cursor = lease
            .traverse(CfId::StatReltypeCount, TraversalBounds::UNBOUNDED)
            .unwrap();
        assert_eq!(drain_owned(&mut cursor), expected_reltype_count);
        let mut cursor = lease
            .traverse(
                CfId::StatReltypeCount,
                TraversalBounds {
                    start: u32_included(rel_a.get()),
                    end: u32_included(rel_a.get()),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            vec![(
                rel_a.get().to_be_bytes().to_vec(),
                1_u64.to_be_bytes().to_vec()
            )]
        );
        let lo_id = rel_a.get().min(rel_b.get());
        let hi_id = rel_a.get().max(rel_b.get());
        let mut cursor = lease
            .traverse(
                CfId::StatReltypeCount,
                TraversalBounds {
                    start: u32_included(lo_id),
                    end: u32_included(hi_id),
                },
            )
            .unwrap();
        assert_eq!(
            drain_owned(&mut cursor),
            expected_reltype_count,
            "inclusive bounds set to the exact real keys must include both boundary entries"
        );
        let mut cursor = lease
            .traverse(
                CfId::StatReltypeCount,
                TraversalBounds {
                    start: u32_included(rel_b.get() + 1000),
                    end: u32_included(rel_b.get() + 1000),
                },
            )
            .unwrap();
        assert!(
            drain_owned(&mut cursor).is_empty(),
            "an unused reltype must be empty"
        );

        // ---- family_stored_bytes: a populated family reports nonzero real stored bytes; an
        // unsupported family fails closed rather than silently returning 0 ----
        assert!(
            lease.family_stored_bytes(CfId::Nodes).unwrap() > 0,
            "a populated table must report nonzero stored bytes"
        );
        assert!(lease.family_stored_bytes(CfId::PropIndex).is_ok());
        assert!(matches!(
            lease.family_stored_bytes(CfId::Meta),
            Err(StorageError::Codec(_))
        ));

        drop(snap);
        owned.close().unwrap();
    }

    #[test]
    fn snapshot_traversal_moves_after_creator_scope_and_releases_registration_on_worker() {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<crate::kv::SelectedOwnedTraversal>();

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-worker").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let src = db.create_node(vec![], PropMap::new()).unwrap();
        let dst0 = db.create_node(vec![], PropMap::new()).unwrap();
        let dst1 = db.create_node(vec![], PropMap::new()).unwrap();
        let dst2 = db.create_node(vec![], PropMap::new()).unwrap();
        let edge0 = db
            .create_edge(src, dst0, RelTypeId(9), PropMap::new())
            .unwrap();
        let edge1 = db
            .create_edge(src, dst1, RelTypeId(3), PropMap::new())
            .unwrap();
        let edge2 = db
            .create_edge(src, dst2, RelTypeId(3), PropMap::new())
            .unwrap();

        let cursor = snapshot_traversal_after_creator_scope(db);
        assert_eq!(
            db.open_read_txn_count(),
            1,
            "cursor must retain the source registration after its creator scope"
        );

        let worker = std::thread::spawn(move || {
            let mut cursor = cursor;
            let mut decoded = Vec::new();
            while let Some(entry) = cursor.next_entry().unwrap() {
                let key = match CfId::OutAdj.descriptor().key.decode(entry.key()).unwrap() {
                    DecodedValue::Bytes(bytes) => <&[u8; 20]>::try_from(bytes).unwrap(),
                    _ => unreachable!("OutAdj key codec returned another logical kind"),
                };
                let neighbor = match CfId::OutAdj
                    .descriptor()
                    .value
                    .decode(entry.value())
                    .unwrap()
                {
                    DecodedValue::U64(value) => value,
                    _ => unreachable!("OutAdj value codec returned another logical kind"),
                };
                let (ty, edge) = tables::split_out(key);
                decoded.push((edge, neighbor, ty));
            }
            drop(cursor);
            decoded
        });

        assert_eq!(
            worker.join().unwrap(),
            vec![
                (edge1.get(), dst1.get(), 3),
                (edge2.get(), dst2.get(), 3),
                (edge0.get(), dst0.get(), 9),
            ]
        );
        assert_eq!(
            db.open_read_txn_count(),
            0,
            "worker-side cursor drop must release the registration exactly once"
        );

        owned.close().unwrap();
    }

    #[test]
    fn snapshot_cursor_retains_the_database_path_owner_after_every_database_clone_and_the_view_drop(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("cursor-outlives-every-database-clone").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let src = db.create_node(vec![], PropMap::new()).unwrap();
        let dst = db.create_node(vec![], PropMap::new()).unwrap();
        let edge = db
            .create_edge(src, dst, RelTypeId(1), PropMap::new())
            .unwrap();

        let clone = db.clone();
        let cursor = {
            let view = db.snapshot_read().unwrap();
            view.lease()
                .traverse(CfId::OutAdj, TraversalBounds::UNBOUNDED)
                .unwrap()
            // `view` drops here -- the cursor already holds its own pin share.
        };

        // Every `Database` handle is gone; only the cursor's own retained pin share can still be
        // keeping `DatabaseInner` (and the path lock/registry it owns) alive.
        drop(clone);
        drop(owned);

        let mut cursor = cursor;
        let mut decoded = Vec::new();
        while let Some(entry) = cursor.next_entry().unwrap() {
            let key = match CfId::OutAdj.descriptor().key.decode(entry.key()).unwrap() {
                DecodedValue::Bytes(bytes) => <&[u8; 20]>::try_from(bytes).unwrap(),
                _ => unreachable!("OutAdj key codec returned another logical kind"),
            };
            let neighbor = match CfId::OutAdj
                .descriptor()
                .value
                .decode(entry.value())
                .unwrap()
            {
                DecodedValue::U64(value) => value,
                _ => unreachable!("OutAdj value codec returned another logical kind"),
            };
            let (ty, decoded_edge) = tables::split_out(key);
            decoded.push((decoded_edge, neighbor, ty));
        }
        assert_eq!(decoded, vec![(edge.get(), dst.get(), 1)]);

        drop(cursor);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn snapshot_traversal_preserves_every_bound_disposition_and_typed_error() {
        fn drain(
            lease: &crate::SnapshotLease,
            bounds: TraversalBounds<'_>,
        ) -> Result<Vec<u64>, StorageError> {
            let mut cursor = lease.traverse(CfId::OutAdj, bounds)?;
            let mut edges = Vec::new();
            while let Some(entry) = cursor.next_entry()? {
                let key = match CfId::OutAdj
                    .descriptor()
                    .key
                    .decode(entry.key())
                    .map_err(codec_error)?
                {
                    DecodedValue::Bytes(bytes) => <&[u8; 20]>::try_from(bytes).unwrap(),
                    _ => unreachable!("OutAdj key codec returned another logical kind"),
                };
                let _neighbor = CfId::OutAdj
                    .descriptor()
                    .value
                    .decode(entry.value())
                    .map_err(codec_error)?;
                edges.push(tables::split_out(key).1);
            }
            Ok(edges)
        }

        fn bounds<'a>(start: TraversalBound<'a>, end: TraversalBound<'a>) -> TraversalBounds<'a> {
            TraversalBounds { start, end }
        }

        fn logical(key: &[u8; 20]) -> LogicalValue<'_> {
            LogicalValue::Bytes(key)
        }

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("traversal-bounds").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let before = db.create_node(vec![], PropMap::new()).unwrap();
        let src = db.create_node(vec![], PropMap::new()).unwrap();
        let destinations = (0..4)
            .map(|_| db.create_node(vec![], PropMap::new()).unwrap())
            .collect::<Vec<_>>();
        let before_edge = db
            .create_edge(before, src, RelTypeId(7), PropMap::new())
            .unwrap();
        let edge0 = db
            .create_edge(src, destinations[0], RelTypeId(1), PropMap::new())
            .unwrap();
        let edge1 = db
            .create_edge(src, destinations[1], RelTypeId(1), PropMap::new())
            .unwrap();
        let edge2 = db
            .create_edge(src, destinations[2], RelTypeId(2), PropMap::new())
            .unwrap();
        let edge3 = db
            .create_edge(src, destinations[3], RelTypeId(3), PropMap::new())
            .unwrap();
        let after_edge = db
            .create_edge(destinations[3], before, RelTypeId(1), PropMap::new())
            .unwrap();
        let keys = [
            tables::k_out(src.get(), 1, edge0.get()),
            tables::k_out(src.get(), 1, edge1.get()),
            tables::k_out(src.get(), 2, edge2.get()),
            tables::k_out(src.get(), 3, edge3.get()),
        ];
        let lease = snapshot(db);
        let all = vec![
            before_edge.get(),
            edge0.get(),
            edge1.get(),
            edge2.get(),
            edge3.get(),
            after_edge.get(),
        ];

        assert_eq!(
            drain(lease.lease(), TraversalBounds::UNBOUNDED).unwrap(),
            all
        );
        let cases = [
            (
                bounds(
                    TraversalBound::Included(logical(&keys[1])),
                    TraversalBound::Included(logical(&keys[2])),
                ),
                vec![edge1.get(), edge2.get()],
            ),
            (
                bounds(
                    TraversalBound::Included(logical(&keys[1])),
                    TraversalBound::Excluded(logical(&keys[2])),
                ),
                vec![edge1.get()],
            ),
            (
                bounds(
                    TraversalBound::Excluded(logical(&keys[1])),
                    TraversalBound::Included(logical(&keys[2])),
                ),
                vec![edge2.get()],
            ),
            (
                bounds(
                    TraversalBound::Excluded(logical(&keys[1])),
                    TraversalBound::Excluded(logical(&keys[2])),
                ),
                vec![],
            ),
            (
                bounds(
                    TraversalBound::Included(logical(&keys[2])),
                    TraversalBound::Unbounded,
                ),
                vec![edge2.get(), edge3.get(), after_edge.get()],
            ),
            (
                bounds(
                    TraversalBound::Excluded(logical(&keys[2])),
                    TraversalBound::Unbounded,
                ),
                vec![edge3.get(), after_edge.get()],
            ),
            (
                bounds(
                    TraversalBound::Unbounded,
                    TraversalBound::Included(logical(&keys[1])),
                ),
                vec![before_edge.get(), edge0.get(), edge1.get()],
            ),
            (
                bounds(
                    TraversalBound::Unbounded,
                    TraversalBound::Excluded(logical(&keys[1])),
                ),
                vec![before_edge.get(), edge0.get()],
            ),
            (
                bounds(
                    TraversalBound::Included(logical(&keys[1])),
                    TraversalBound::Included(logical(&keys[1])),
                ),
                vec![edge1.get()],
            ),
            (
                bounds(
                    TraversalBound::Included(logical(&keys[1])),
                    TraversalBound::Excluded(logical(&keys[1])),
                ),
                vec![],
            ),
            (
                bounds(
                    TraversalBound::Excluded(logical(&keys[1])),
                    TraversalBound::Included(logical(&keys[1])),
                ),
                vec![],
            ),
            (
                bounds(
                    TraversalBound::Excluded(logical(&keys[1])),
                    TraversalBound::Excluded(logical(&keys[1])),
                ),
                vec![],
            ),
        ];
        for (case, expected) in cases {
            assert_eq!(drain(lease.lease(), case).unwrap(), expected);
        }

        let gap_lo = tables::k_out(src.get(), 1, u64::MAX);
        let gap_hi = tables::k_out(src.get(), 2, 0);
        assert!(drain(
            lease.lease(),
            bounds(
                TraversalBound::Included(logical(&gap_lo)),
                TraversalBound::Included(logical(&gap_hi)),
            ),
        )
        .unwrap()
        .is_empty());

        let wrong_kind = lease
            .lease()
            .traverse(
                CfId::OutAdj,
                bounds(
                    TraversalBound::Included(LogicalValue::U64(1)),
                    TraversalBound::Unbounded,
                ),
            )
            .err()
            .unwrap();
        assert!(matches!(wrong_kind, StorageError::Codec(_)));
        let wrong_width = lease
            .lease()
            .traverse(
                CfId::OutAdj,
                bounds(
                    TraversalBound::Included(LogicalValue::Bytes(&[0; 19])),
                    TraversalBound::Unbounded,
                ),
            )
            .err()
            .unwrap();
        assert!(matches!(wrong_width, StorageError::Codec(_)));
        assert!(drain(
            lease.lease(),
            bounds(
                TraversalBound::Included(logical(&keys[2])),
                TraversalBound::Included(logical(&keys[1])),
            ),
        )
        .unwrap()
        .is_empty());

        drop(lease);
        owned.close().unwrap();
    }

    #[test]
    fn snapshot_out_raw_uses_bounded_neutral_traversal_and_preserves_results() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("snapshot-out-raw").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let src = db.create_node(vec![], PropMap::new()).unwrap();
        let empty = db.create_node(vec![], PropMap::new()).unwrap();
        let dst0 = db.create_node(vec![], PropMap::new()).unwrap();
        let dst1 = db.create_node(vec![], PropMap::new()).unwrap();
        let dst2 = db.create_node(vec![], PropMap::new()).unwrap();
        let edge0 = db
            .create_edge(src, dst0, RelTypeId(9), PropMap::new())
            .unwrap();
        let edge1 = db
            .create_edge(src, dst1, RelTypeId(3), PropMap::new())
            .unwrap();
        let edge2 = db
            .create_edge(src, dst2, RelTypeId(3), PropMap::new())
            .unwrap();

        let snapshot = db.snapshot_read().unwrap();
        assert_eq!(
            crate::snapshot_out_raw(snapshot.lease(), src.get(), None).unwrap(),
            vec![
                (edge1.get(), dst1.get(), 3),
                (edge2.get(), dst2.get(), 3),
                (edge0.get(), dst0.get(), 9),
            ]
        );
        assert_eq!(
            crate::snapshot_out_raw(snapshot.lease(), src.get(), Some(3)).unwrap(),
            vec![(edge1.get(), dst1.get(), 3), (edge2.get(), dst2.get(), 3)]
        );
        assert!(crate::snapshot_out_raw(snapshot.lease(), empty.get(), None)
            .unwrap()
            .is_empty());
        drop(snapshot);
        assert_eq!(
            db.out_neighbors(src).unwrap(),
            vec![
                (edge1, dst1, RelTypeId(3)),
                (edge2, dst2, RelTypeId(3)),
                (edge0, dst0, RelTypeId(9)),
            ]
        );

        let source = include_str!("../../lib.rs");
        let helper_start = source.find("fn snapshot_out_raw(").unwrap();
        let helper_rest = &source[helper_start..];
        let helper_end = helper_rest.find("/// Fixed per-open-cursor").unwrap();
        let helper = &helper_rest[..helper_end];
        for required in [
            "CfId::OutAdj",
            "TraversalBound::Included",
            "LogicalValue::Bytes",
            "cursor.next_entry()",
        ] {
            assert!(helper.contains(required), "missing {required}");
        }
        for forbidden in ["redb::", "open_table", ".range(", "AccessGuard"] {
            assert!(!helper.contains(forbidden), "found {forbidden}");
        }
        owned.close().unwrap();
    }

    #[test]
    fn exact_fixture_opens_and_all_24_point_dispatch_arms_preserve_values() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("all-families").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);

        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        let lease = snapshot(db);
        let node_bytes = crate::record::encode(&node_record()).unwrap();
        let cases: [(CfId, LogicalValue<'_>, &[u8]); 24] = [
            (CfId::Meta, LogicalValue::Utf8("blob"), b"meta"),
            (CfId::Nodes, LogicalValue::U64(7), &node_bytes),
            (CfId::Edges, LogicalValue::U64(8), b"edge"),
            (
                CfId::LabelFwd,
                LogicalValue::Utf8("Label"),
                &1_u32.to_be_bytes(),
            ),
            (CfId::LabelRev, LogicalValue::U32(1), b"Label"),
            (
                CfId::ReltypeFwd,
                LogicalValue::Utf8("TYPE"),
                &2_u32.to_be_bytes(),
            ),
            (CfId::ReltypeRev, LogicalValue::U32(2), b"TYPE"),
            (
                CfId::PropkeyFwd,
                LogicalValue::Utf8("prop"),
                &3_u32.to_be_bytes(),
            ),
            (CfId::PropkeyRev, LogicalValue::U32(3), b"prop"),
            (
                CfId::OutAdj,
                LogicalValue::Bytes(&[1; 20]),
                &10_u64.to_be_bytes(),
            ),
            (
                CfId::InAdj,
                LogicalValue::Bytes(&[2; 20]),
                &11_u64.to_be_bytes(),
            ),
            (CfId::OutPair, LogicalValue::Bytes(&[3; 28]), b""),
            (CfId::LabelIndex, LogicalValue::Bytes(&[4; 12]), b""),
            (
                CfId::Degree,
                LogicalValue::Bytes(&[5; 13]),
                &12_u64.to_be_bytes(),
            ),
            (
                CfId::StatLabelCount,
                LogicalValue::U32(2),
                &13_u64.to_be_bytes(),
            ),
            (
                CfId::StatReltypeCount,
                LogicalValue::U32(3),
                &14_u64.to_be_bytes(),
            ),
            (
                CfId::SelfLoopDegree,
                LogicalValue::Bytes(&[6; 12]),
                &15_u64.to_be_bytes(),
            ),
            (
                CfId::IndexByDefinition,
                LogicalValue::Bytes(&[7; 8]),
                &[8; 8],
            ),
            (CfId::IndexCatalog, LogicalValue::Bytes(&[9; 8]), b"catalog"),
            (CfId::PropIndex, LogicalValue::Bytes(b"prop"), b""),
            (
                CfId::IndexNextGeneration,
                LogicalValue::U32(4),
                &5_u32.to_be_bytes(),
            ),
            (
                CfId::StatIndexEntryCount,
                LogicalValue::Bytes(&[10; 8]),
                &16_u64.to_be_bytes(),
            ),
            (
                CfId::StatIndexDistinctCount,
                LogicalValue::Bytes(&[11; 8]),
                &17_u64.to_be_bytes(),
            ),
            (CfId::IndexJobs, LogicalValue::U32(5), b"job"),
        ];

        for (family, key, expected) in cases {
            let value = lease.lease().point_get(family, key).unwrap().unwrap();
            assert_eq!(value.as_bytes(), expected, "{family:?}");
        }
        assert!(lease
            .lease()
            .point_get(CfId::Nodes, LogicalValue::U64(999))
            .unwrap()
            .is_none());
        assert!(matches!(
            lease
                .lease()
                .point_get(CfId::Nodes, LogicalValue::Utf8("7")),
            Err(StorageError::Codec(_))
        ));

        drop(lease);
        owned.close().unwrap();
    }

    #[test]
    fn normal_open_and_snapshot_node_hydration_use_the_exact_fixture() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("node-consumer").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::None);

        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        let view = db.snapshot_read().unwrap();
        let node = view.node(NodeId(7), db.database_id()).unwrap().unwrap();
        assert_eq!(node.labels, vec![LabelId(2)]);
        assert!(matches!(
            node.props.get(&PropKeyId(3)),
            Some(Value::Str(value)) if value == "value"
        ));
        assert!(view.node(NodeId(999), db.database_id()).unwrap().is_none());

        drop(view);
        owned.close().unwrap();
    }

    #[test]
    fn focused_node_consumer_contains_no_redb_table_or_guard_mechanics() {
        let source = include_str!("../../read.rs");
        let start = source.find("pub(crate) fn read_node(").unwrap();
        let rest = &source[start..];
        let end = rest.find("pub(crate) fn read_edge(").unwrap();
        let consumer = &rest[..end];

        assert!(consumer.contains("PointRead"));
        assert!(consumer.contains("CfId::Nodes"));
        assert!(consumer.contains("LogicalValue::U64"));
        for forbidden in ["redb::", "tables::", "open_table", "AccessGuard"] {
            assert!(!consumer.contains(forbidden), "found {forbidden}");
        }
    }

    #[test]
    fn missing_family_fails_open_without_creating_or_bumping_it() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("missing-family").unwrap(),
        );
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::MissingIndexJobs);

        let error =
            OwnedTemporaryDatabase::<Database>::create(&authority, |path| Database::open(path))
                .err()
                .expect("missing family must fail");
        assert_layout_rejection(
            &constructor_failure(error),
            LayoutFinding::Missing {
                count: 1,
                first: "index_jobs",
            },
        );

        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let read = raw.begin_read().unwrap();
        assert!(matches!(
            read.open_table(definitions::INDEX_JOBS),
            Err(redb::TableError::TableDoesNotExist(_))
        ));
        let meta = read.open_table(definitions::META).unwrap();
        let schema = meta.get(tables::M_SCHEMA_VERSION).unwrap().unwrap();
        assert_eq!(
            schema.value(),
            &(tables::SCHEMA_VERSION as u64).to_be_bytes()
        );
        assert_eq!(read.list_tables().unwrap().count(), 23);

        drop(meta);
        drop(read);
        raw_owned.close().unwrap();
    }

    #[test]
    fn wrong_family_type_fails_open_without_replacing_or_bumping_it() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wrong-type").unwrap());
        let path = authority.path().unwrap();
        create_exact_fixture(&path, FixtureDrift::WrongNodesValue);

        let error =
            OwnedTemporaryDatabase::<Database>::create(&authority, |path| Database::open(path))
                .err()
                .expect("wrong type must fail");
        assert_layout_rejection(
            &constructor_failure(error),
            LayoutFinding::Mistyped { family: "nodes" },
        );

        let raw_owned =
            OwnedTemporaryDatabase::create(&authority, |path| redb::Database::open(path)).unwrap();
        let raw = raw_owned.handle();
        let read = raw.begin_read().unwrap();
        assert!(matches!(
            read.open_table(definitions::NODES),
            Err(redb::TableError::TableTypeMismatch { .. })
        ));
        let wrong = redb::TableDefinition::<u64, u64>::new("nodes");
        assert_eq!(read.open_table(wrong).unwrap().name(), "nodes");
        let meta = read.open_table(definitions::META).unwrap();
        let schema = meta.get(tables::M_SCHEMA_VERSION).unwrap().unwrap();
        assert_eq!(
            schema.value(),
            &(tables::SCHEMA_VERSION as u64).to_be_bytes()
        );
        assert_eq!(read.list_tables().unwrap().count(), 24);

        drop(meta);
        drop(read);
        raw_owned.close().unwrap();
    }

    #[test]
    fn redb_lifecycle_names_the_redb_engine() {
        assert_eq!(RedbDatabaseLifecycle::ENGINE, EngineIdentity::Redb);
    }

    /// Set (`Some`) or remove (`None`) one raw `meta` value in a closed database file.
    fn set_raw_meta(path: &Path, key: &'static str, value: Option<&[u8]>) {
        let raw = redb::Database::open(path).unwrap();
        let write = raw.begin_write().unwrap();
        {
            let mut meta = write.open_table(definitions::META).unwrap();
            match value {
                Some(value) => {
                    meta.insert(key, value).unwrap();
                }
                None => {
                    meta.remove(key).unwrap();
                }
            }
        }
        write.commit().unwrap();
    }

    /// Create a database at `path`, tamper its schema to `schema` and close it.
    fn create_with_schema(path: &Path, schema: u64) {
        let db = Database::create(path).unwrap();
        db.tamper_schema_version_for_test(schema).unwrap();
    }

    fn open_error(path: &Path) -> StorageError {
        match Database::open(path) {
            Ok(_) => panic!("open must fail"),
            Err(error) => error,
        }
    }

    fn assert_schema_mismatch(
        error: StorageError,
        found: u64,
        engine: RecordedEngine,
        target_kind: Option<DatabaseTargetKind>,
    ) {
        assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found: reported_found,
                expected,
                compatibility,
            } => {
                assert_eq!((reported_found, expected), (found, 3));
                assert_eq!(
                    *compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: EngineIdentity::Redb,
                            schema: 3,
                        },
                        detected: DetectedIdentity {
                            target_kind,
                            engine,
                            schema: Some(found),
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn tampered_schema_reports_intended_and_detected_identity() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mismatch-identity").unwrap(),
        );
        let path = authority.path().unwrap();
        create_with_schema(&path, 1);

        assert_schema_mismatch(
            open_error(&path),
            1,
            RecordedEngine::Recorded(EngineIdentity::Redb),
            Some(DatabaseTargetKind::File),
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn schema_two_store_without_engine_key_reports_not_recorded() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mismatch-no-engine").unwrap(),
        );
        let path = authority.path().unwrap();
        create_with_schema(&path, 2);
        set_raw_meta(&path, tables::M_STORAGE_ENGINE, None);

        assert_schema_mismatch(
            open_error(&path),
            2,
            RecordedEngine::NotRecorded,
            Some(DatabaseTargetKind::File),
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn schema_mismatch_reports_a_foreign_recorded_engine() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mismatch-foreign").unwrap(),
        );
        let path = authority.path().unwrap();
        create_with_schema(&path, 1);
        set_raw_meta(&path, tables::M_STORAGE_ENGINE, Some(b"rocksdb"));

        assert_schema_mismatch(
            open_error(&path),
            1,
            RecordedEngine::Recorded(EngineIdentity::RocksDb),
            Some(DatabaseTargetKind::File),
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn schema_mismatch_reports_an_unrecognised_engine_value() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mismatch-unrecognised").unwrap(),
        );
        let path = authority.path().unwrap();
        create_with_schema(&path, 1);

        for value in [&b"RocksDB"[..], &[0xff, 0x00][..]] {
            set_raw_meta(&path, tables::M_STORAGE_ENGINE, Some(value));
            assert_schema_mismatch(
                open_error(&path),
                1,
                RecordedEngine::Unrecognised,
                Some(DatabaseTargetKind::File),
            );
        }
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn fresh_database_records_schema_three_and_the_redb_engine() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("fresh-identity").unwrap(),
        );
        let path = authority.path().unwrap();
        drop(Database::create(&path).unwrap());

        let raw = redb::Database::open(&path).unwrap();
        let read = raw.begin_read().unwrap();
        let meta = read.open_table(definitions::META).unwrap();
        let get = |key: &str| meta.get(key).unwrap().map(|value| value.value().to_vec());

        assert_eq!(tables::M_STORAGE_ENGINE, "storage_engine");
        assert_eq!(
            get(tables::M_SCHEMA_VERSION),
            Some(3u64.to_be_bytes().to_vec())
        );
        assert_eq!(get(tables::M_STORAGE_ENGINE), Some(b"redb".to_vec()));
        assert_eq!(get(tables::M_COMMIT_SEQ), Some(0u64.to_be_bytes().to_vec()));
        let uuid = get(tables::M_UUID).unwrap();
        assert_eq!(uuid.len(), 16);
        assert!(uuid.iter().any(|byte| *byte != 0));

        let mut keys: Vec<String> = meta
            .iter()
            .unwrap()
            .map(|entry| entry.unwrap().0.value().to_owned())
            .collect();
        keys.sort();
        let mut expected: Vec<String> = [
            tables::M_SCHEMA_VERSION,
            tables::M_UUID,
            tables::M_STORAGE_ENGINE,
            tables::M_COMMIT_SEQ,
            tables::M_NEXT_NODE,
            tables::M_NEXT_EDGE,
            tables::M_NEXT_LABEL,
            tables::M_NEXT_RELTYPE,
            tables::M_NEXT_PROPKEY,
            tables::M_NEXT_INDEX,
            tables::M_NEXT_INDEX_JOB,
            tables::M_NODE_COUNT,
            tables::M_EDGE_COUNT,
            tables::M_MAX_DEGREE_UPPER_BOUND,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        expected.sort();
        assert_eq!(expected.len(), 14);
        assert_eq!(keys, expected);
        assert_eq!(read.list_tables().unwrap().count(), 24);

        drop(meta);
        drop(read);
        drop(raw);
        authority.checked_cleanup().unwrap();
    }

    /// Every row of one table as raw key and value bytes.
    type TableRows = Vec<(Vec<u8>, Vec<u8>)>;

    /// The logical state of a closed redb file: its table names (ordinary and multimap) and every
    /// row of each of the 24 layout tables. A table that is absent or has another shape reads as
    /// `None`. Never the file's bytes, which redb rewrites on every close.
    #[derive(Debug, PartialEq)]
    struct RedbFingerprint {
        tables: Vec<String>,
        multimaps: Vec<String>,
        rows: Vec<(String, Option<TableRows>)>,
    }

    fn table_rows<K: redb::Key + 'static, V: redb::Value + 'static>(
        read: &redb::ReadTransaction,
        definition: redb::TableDefinition<K, V>,
    ) -> (String, Option<TableRows>) {
        let name = definition.name().to_owned();
        let rows = match read.open_table(definition) {
            Ok(table) => Some(
                table
                    .iter()
                    .unwrap()
                    .map(|entry| {
                        let (key, value) = entry.unwrap();
                        let key_bytes = K::as_bytes(&key.value()).as_ref().to_vec();
                        let value_bytes = V::as_bytes(&value.value()).as_ref().to_vec();
                        (key_bytes, value_bytes)
                    })
                    .collect(),
            ),
            Err(
                redb::TableError::TableDoesNotExist(_) | redb::TableError::TableTypeMismatch { .. },
            ) => None,
            Err(other) => panic!("unexpected table error {other:?}"),
        };
        (name, rows)
    }

    fn redb_fingerprint(path: &Path) -> RedbFingerprint {
        let raw = redb::Database::open(path).unwrap();
        let read = raw.begin_read().unwrap();
        let mut tables: Vec<String> = read
            .list_tables()
            .unwrap()
            .map(|handle| handle.name().to_owned())
            .collect();
        tables.sort();
        let mut multimaps: Vec<String> = read
            .list_multimap_tables()
            .unwrap()
            .map(|handle| handle.name().to_owned())
            .collect();
        multimaps.sort();
        let rows = vec![
            table_rows(&read, definitions::META),
            table_rows(&read, definitions::NODES),
            table_rows(&read, definitions::EDGES),
            table_rows(&read, definitions::LABEL_FWD),
            table_rows(&read, definitions::LABEL_REV),
            table_rows(&read, definitions::RELTYPE_FWD),
            table_rows(&read, definitions::RELTYPE_REV),
            table_rows(&read, definitions::PROPKEY_FWD),
            table_rows(&read, definitions::PROPKEY_REV),
            table_rows(&read, definitions::OUT_ADJ),
            table_rows(&read, definitions::IN_ADJ),
            table_rows(&read, definitions::OUT_PAIR),
            table_rows(&read, definitions::LABEL_INDEX),
            table_rows(&read, definitions::DEGREE),
            table_rows(&read, definitions::STAT_LABEL_COUNT),
            table_rows(&read, definitions::STAT_RELTYPE_COUNT),
            table_rows(&read, definitions::SELF_LOOP_DEGREE),
            table_rows(&read, definitions::INDEX_BY_DEFINITION),
            table_rows(&read, definitions::INDEX_CATALOG),
            table_rows(&read, definitions::PROP_INDEX),
            table_rows(&read, definitions::INDEX_NEXT_GENERATION),
            table_rows(&read, definitions::STAT_INDEX_ENTRY_COUNT),
            table_rows(&read, definitions::STAT_INDEX_DISTINCT_COUNT),
            table_rows(&read, definitions::INDEX_JOBS),
        ];
        RedbFingerprint {
            tables,
            multimaps,
            rows,
        }
    }

    /// Assert a rejection that names this build's intended identity and the given observations.
    fn assert_identity_rejection(
        error: &StorageError,
        found: u64,
        engine: RecordedEngine,
        schema: Option<u64>,
    ) {
        assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found: reported_found,
                expected,
                compatibility,
            } => {
                assert_eq!((*reported_found, *expected), (found, 3));
                assert_eq!(
                    **compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: EngineIdentity::Redb,
                            schema: 3,
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(DatabaseTargetKind::File),
                            engine,
                            schema,
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    /// The engine error a temporary-database constructor failed with.
    fn constructor_failure(error: TemporaryConstructionError<StorageError>) -> StorageError {
        match error {
            TemporaryConstructionError::ConstructorFailed { source, .. } => source,
            other => panic!("unexpected construction error {other:?}"),
        }
    }

    /// Assert a layout rejection: this build's intended identity, the finding, and no observation
    /// of the metadata (no schema, engine not read).
    fn assert_layout_rejection(error: &StorageError, finding: LayoutFinding) {
        assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!((*found, *expected), (0, 3));
                assert_eq!(
                    **compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: EngineIdentity::Redb,
                            schema: 3,
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(DatabaseTargetKind::File),
                            engine: RecordedEngine::NotRead,
                            schema: None,
                            layout: finding,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    fn fixture_path(
        tag: &str,
        drift: FixtureDrift,
    ) -> (TemporaryCleanupAuthority, std::path::PathBuf) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let path = authority.path().unwrap();
        create_exact_fixture(&path, drift);
        (authority, path)
    }

    #[test]
    fn engine_key_absent_is_rejected_with_not_recorded() {
        let (authority, path) = fixture_path("identity-no-engine", FixtureDrift::MissingEngine);
        assert_identity_rejection(&open_error(&path), 3, RecordedEngine::NotRecorded, Some(3));
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn other_engine_recorded_is_rejected() {
        let (authority, path) = fixture_path("identity-other-engine", FixtureDrift::WrongEngine);
        assert_identity_rejection(
            &open_error(&path),
            3,
            RecordedEngine::Recorded(EngineIdentity::RocksDb),
            Some(3),
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn unrecognised_engine_values_are_rejected_at_the_current_schema() {
        let (authority, path) = fixture_path("identity-unrecognised", FixtureDrift::None);
        for value in [
            &b"RocksDB"[..],
            &b"redb "[..],
            &b"redbx"[..],
            &b""[..],
            &[0xff, 0x00][..],
        ] {
            set_raw_meta(&path, tables::M_STORAGE_ENGINE, Some(value));
            assert_identity_rejection(&open_error(&path), 3, RecordedEngine::Unrecognised, Some(3));
        }
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn absent_schema_value_is_rejected_with_found_zero_and_no_detected_schema() {
        let (authority, path) = fixture_path("identity-no-schema", FixtureDrift::None);
        set_raw_meta(&path, tables::M_SCHEMA_VERSION, None);
        assert_identity_rejection(
            &open_error(&path),
            0,
            RecordedEngine::Recorded(EngineIdentity::Redb),
            None,
        );

        // A stored zero is a schema, not an absent one.
        set_raw_meta(&path, tables::M_SCHEMA_VERSION, Some(&0u64.to_be_bytes()));
        assert_identity_rejection(
            &open_error(&path),
            0,
            RecordedEngine::Recorded(EngineIdentity::Redb),
            Some(0),
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn schema_two_with_the_selected_engine_is_rejected_with_the_typed_diagnostic() {
        let (authority, path) = fixture_path("identity-schema-two", FixtureDrift::SchemaTwo);
        assert_identity_rejection(
            &open_error(&path),
            2,
            RecordedEngine::Recorded(EngineIdentity::Redb),
            Some(2),
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn schema_and_engine_both_wrong_report_both() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("both-wrong").unwrap());
        let path = authority.path().unwrap();
        drop(Database::create(&path).unwrap());

        set_raw_meta(&path, tables::M_SCHEMA_VERSION, None);
        set_raw_meta(&path, tables::M_STORAGE_ENGINE, Some(b"rocksdb"));
        assert_identity_rejection(
            &open_error(&path),
            0,
            RecordedEngine::Recorded(EngineIdentity::RocksDb),
            None,
        );

        set_raw_meta(&path, tables::M_SCHEMA_VERSION, Some(&4u64.to_be_bytes()));
        set_raw_meta(&path, tables::M_STORAGE_ENGINE, None);
        assert_identity_rejection(&open_error(&path), 4, RecordedEngine::NotRecorded, Some(4));
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn malformed_schema_width_stays_corrupt() {
        let (authority, path) = fixture_path("identity-bad-width", FixtureDrift::WrongEngine);
        set_raw_meta(&path, tables::M_SCHEMA_VERSION, Some(&[0; 7]));
        let error = open_error(&path);
        assert!(
            matches!(&error, StorageError::Corrupt(text) if text == "meta[schema_version] not 8 bytes"),
            "{error:?}"
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn missing_uuid_is_corrupt_only_after_identity_passes() {
        let (authority, path) = fixture_path("identity-no-uuid", FixtureDrift::None);
        set_raw_meta(&path, tables::M_UUID, None);
        let error = open_error(&path);
        assert!(
            matches!(&error, StorageError::Corrupt(text) if text == "missing uuid"),
            "{error:?}"
        );

        // With the identity wrong as well, the identity rejection wins.
        set_raw_meta(&path, tables::M_STORAGE_ENGINE, Some(b"rocksdb"));
        assert_identity_rejection(
            &open_error(&path),
            3,
            RecordedEngine::Recorded(EngineIdentity::RocksDb),
            Some(3),
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn rejected_identity_opens_are_inert_and_retryable() {
        struct Case {
            tag: &'static str,
            drift: FixtureDrift,
            found: u64,
            engine: RecordedEngine,
            schema: Option<u64>,
            restore: fn(&Path),
        }

        let cases = [
            Case {
                tag: "inert-no-engine",
                drift: FixtureDrift::MissingEngine,
                found: 3,
                engine: RecordedEngine::NotRecorded,
                schema: Some(3),
                restore: |path| set_raw_meta(path, tables::M_STORAGE_ENGINE, Some(b"redb")),
            },
            Case {
                tag: "inert-other-engine",
                drift: FixtureDrift::WrongEngine,
                found: 3,
                engine: RecordedEngine::Recorded(EngineIdentity::RocksDb),
                schema: Some(3),
                restore: |path| set_raw_meta(path, tables::M_STORAGE_ENGINE, Some(b"redb")),
            },
            Case {
                tag: "inert-schema-two",
                drift: FixtureDrift::SchemaTwo,
                found: 2,
                engine: RecordedEngine::Recorded(EngineIdentity::Redb),
                schema: Some(2),
                restore: |path| {
                    set_raw_meta(
                        path,
                        tables::M_SCHEMA_VERSION,
                        Some(&(tables::SCHEMA_VERSION as u64).to_be_bytes()),
                    )
                },
            },
        ];
        for case in cases {
            let (authority, path) = fixture_path(case.tag, case.drift);
            assert_rejected_open_is_inert(&path, redb_fingerprint, |error| {
                assert_identity_rejection(error, case.found, case.engine, case.schema)
            });
            (case.restore)(&path);
            assert_reopens_with_id(&path, DatabaseId(0x0102));
            authority.checked_cleanup().unwrap();
        }
    }

    #[test]
    #[should_panic(expected = "a rejected open changed the target")]
    fn rejection_helper_fails_when_the_fingerprint_changes() {
        let (_authority, path) = fixture_path("helper-changes", FixtureDrift::MissingEngine);
        let calls = std::cell::Cell::new(0u32);
        assert_rejected_open_is_inert(
            &path,
            |_| {
                calls.set(calls.get() + 1);
                calls.get()
            },
            |_| {},
        );
    }

    #[test]
    #[should_panic(expected = "a rejected open changed the target")]
    fn rejection_helper_fails_when_the_second_attempt_changes_the_target() {
        let (_authority, path) = fixture_path("helper-second", FixtureDrift::MissingEngine);
        let calls = std::cell::Cell::new(0u32);
        // The state is the same before and after the first attempt and differs after the second.
        assert_rejected_open_is_inert(
            &path,
            |_| {
                calls.set(calls.get() + 1);
                u32::from(calls.get() > 2)
            },
            |_| {},
        );
    }

    #[test]
    #[should_panic(expected = "open must be rejected")]
    fn rejection_helper_fails_when_the_open_succeeds() {
        let (_authority, path) = fixture_path("helper-succeeds", FixtureDrift::None);
        assert_rejected_open_is_inert(&path, |_| (), |_| {});
    }

    fn descriptor_names() -> Vec<String> {
        CfId::ALL
            .iter()
            .map(|family| family.descriptor().name.to_owned())
            .collect()
    }

    fn inventory(tables: &[String], multimaps: &[&str]) -> Result<(), LayoutFinding> {
        table_inventory(
            || Ok(tables.to_vec()),
            || Ok(multimaps.iter().map(|name| (*name).to_owned()).collect()),
        )
    }

    fn without(names: &[&str]) -> Vec<String> {
        descriptor_names()
            .into_iter()
            .filter(|name| !names.contains(&name.as_str()))
            .collect()
    }

    #[test]
    fn table_inventory_accepts_exactly_the_descriptor_names() {
        let mut names = descriptor_names();
        assert_eq!(names.len(), 24);
        assert_eq!(inventory(&names, &[]), Ok(()));
        names.reverse();
        assert_eq!(inventory(&names, &[]), Ok(()));
    }

    #[test]
    fn table_inventory_reports_missing_tables_with_a_count_and_the_first_by_layout_order() {
        // Several absent: the first is the first in layout order, whatever the listing order.
        let mut names = without(&["index_jobs", "nodes", "degree"]);
        names.reverse();
        assert_eq!(
            inventory(&names, &[]),
            Err(LayoutFinding::Missing {
                count: 3,
                first: "nodes"
            })
        );
        assert_eq!(
            inventory(&[], &[]),
            Err(LayoutFinding::Missing {
                count: 24,
                first: "meta"
            })
        );

        // One table renamed: 24 names are still listed, but the required one is gone.
        let mut renamed = without(&["edges"]);
        renamed.push("edges_renamed".to_owned());
        assert_eq!(renamed.len(), 24);
        assert_eq!(
            inventory(&renamed, &[]),
            Err(LayoutFinding::Missing {
                count: 1,
                first: "edges"
            })
        );

        // Near misses of a required name never match it.
        for near in ["node", "nodes_x", "Nodes", "nodes ", "xnodes"] {
            let mut names = without(&["nodes"]);
            names.push(near.to_owned());
            assert_eq!(
                inventory(&names, &[]),
                Err(LayoutFinding::Missing {
                    count: 1,
                    first: "nodes"
                }),
                "{near}"
            );
        }
    }

    #[test]
    fn table_inventory_reports_extra_tables_by_count_only() {
        let mut names = descriptor_names();
        names.push("extra_one".to_owned());
        assert_eq!(
            inventory(&names, &[]),
            Err(LayoutFinding::Extra { count: 1 })
        );
        names.push("nodes_x".to_owned());
        names.push("Nodes".to_owned());
        assert_eq!(
            inventory(&names, &[]),
            Err(LayoutFinding::Extra { count: 3 })
        );

        // Multimap tables are never part of the layout.
        assert_eq!(
            inventory(&descriptor_names(), &["extra_multimap"]),
            Err(LayoutFinding::Extra { count: 1 })
        );
        assert_eq!(
            inventory(&names, &["m_one", "m_two"]),
            Err(LayoutFinding::Extra { count: 5 })
        );

        // A required name that exists only as a multimap table is a missing table.
        assert_eq!(
            inventory(&without(&["edges"]), &["edges"]),
            Err(LayoutFinding::Missing {
                count: 1,
                first: "edges"
            })
        );
    }

    #[test]
    fn table_inventory_prefers_missing_over_extra() {
        let mut names = without(&["edges"]);
        names.push("extra_one".to_owned());
        names.push("extra_two".to_owned());
        assert_eq!(
            inventory(&names, &["extra_multimap"]),
            Err(LayoutFinding::Missing {
                count: 1,
                first: "edges"
            })
        );
    }

    #[test]
    fn table_inventory_maps_a_listing_failure_to_unreadable_layout() {
        let broken = || Err(redb::StorageError::Corrupted("listing failed".to_owned()));
        assert_eq!(
            table_inventory(broken, || Ok(Vec::new())),
            Err(LayoutFinding::Unreadable)
        );
        assert_eq!(
            table_inventory(|| Ok(descriptor_names()), broken),
            Err(LayoutFinding::Unreadable)
        );
        assert_eq!(
            table_inventory(broken, broken),
            Err(LayoutFinding::Unreadable)
        );

        let error = layout_rejection(LayoutFinding::Unreadable);
        assert_layout_rejection(&error, LayoutFinding::Unreadable);
    }

    #[test]
    fn family_validation_errors_map_to_typed_layout_findings() {
        // A real wrong-shape table.
        let (authority, path) = fixture_path("family-errors", FixtureDrift::WrongNodesValue);
        let raw = redb::Database::open(&path).unwrap();
        let read = raw.begin_read().unwrap();
        let real = read.open_table(definitions::NODES).unwrap_err();
        assert!(matches!(real, redb::TableError::TableTypeMismatch { .. }));
        assert_layout_rejection(
            &family_validation_error(CfId::Nodes, real),
            LayoutFinding::Mistyped { family: "nodes" },
        );
        drop(read);
        drop(raw);
        authority.checked_cleanup().unwrap();

        let name = || "table".to_owned();
        assert_layout_rejection(
            &family_validation_error(CfId::Edges, redb::TableError::TableIsMultimap(name())),
            LayoutFinding::Mistyped { family: "edges" },
        );
        assert_layout_rejection(
            &family_validation_error(CfId::Degree, redb::TableError::TableIsNotMultimap(name())),
            LayoutFinding::Mistyped { family: "degree" },
        );
        assert_layout_rejection(
            &family_validation_error(
                CfId::OutAdj,
                redb::TableError::TypeDefinitionChanged {
                    name: redb::TypeName::new("changed"),
                    alignment: 1,
                    width: None,
                },
            ),
            LayoutFinding::Mistyped { family: "out_adj" },
        );
        assert_layout_rejection(
            &family_validation_error(CfId::IndexJobs, redb::TableError::TableDoesNotExist(name())),
            LayoutFinding::Missing {
                count: 1,
                first: "index_jobs",
            },
        );

        // An engine failure is not a layout finding.
        let storage = redb::TableError::Storage(redb::StorageError::Corrupted("damaged".into()));
        let text = storage.to_string();
        match family_validation_error(CfId::Meta, storage) {
            StorageError::Io(reported) => assert_eq!(reported, text),
            other => panic!("unexpected error {other:?}"),
        }
        let exists = redb::TableError::TableExists(name());
        let text = exists.to_string();
        match family_validation_error(CfId::Meta, exists) {
            StorageError::Io(reported) => assert_eq!(reported, text),
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn wrongly_typed_meta_table_fails_open_with_a_mistyped_finding() {
        let (authority, path) = fixture_path("wrong-meta", FixtureDrift::WrongMetaValue);
        assert_eq!(redb_fingerprint(&path).tables.len(), 24);
        assert_rejected_open_is_inert(&path, redb_fingerprint, |error| {
            assert_layout_rejection(error, LayoutFinding::Mistyped { family: "meta" })
        });
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn extra_table_fails_open_without_changing_the_file() {
        let (authority, path) = fixture_path("extra-table", FixtureDrift::ExtraTable);
        assert_rejected_open_is_inert(&path, redb_fingerprint, |error| {
            assert_layout_rejection(error, LayoutFinding::Extra { count: 1 })
        });

        // The test, never Grax, removes the table; then the file opens with its identity.
        let raw = redb::Database::open(&path).unwrap();
        let write = raw.begin_write().unwrap();
        assert!(write.delete_table(EXTRA_TABLE).unwrap());
        write.commit().unwrap();
        drop(raw);
        assert_reopens_with_id(&path, DatabaseId(0x0102));
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn extra_multimap_table_fails_open_without_changing_the_file() {
        let (authority, path) = fixture_path("extra-multimap", FixtureDrift::ExtraMultimapTable);
        assert_rejected_open_is_inert(&path, redb_fingerprint, |error| {
            assert_layout_rejection(error, LayoutFinding::Extra { count: 1 })
        });

        let raw = redb::Database::open(&path).unwrap();
        let write = raw.begin_write().unwrap();
        assert!(write.delete_multimap_table(EXTRA_MULTIMAP).unwrap());
        write.commit().unwrap();
        drop(raw);
        assert_reopens_with_id(&path, DatabaseId(0x0102));
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn file_without_a_meta_table_fails_open_with_a_missing_finding() {
        // A file whose other 23 tables exist.
        let (authority, path) = fixture_path("no-meta", FixtureDrift::MissingMeta);
        assert_eq!(redb_fingerprint(&path).tables.len(), 23);
        assert_rejected_open_is_inert(&path, redb_fingerprint, |error| {
            assert_layout_rejection(
                error,
                LayoutFinding::Missing {
                    count: 1,
                    first: "meta",
                },
            )
        });
        authority.checked_cleanup().unwrap();

        // A file with no tables at all.
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("no-tables").unwrap());
        let path = authority.path().unwrap();
        drop(redb::Database::create(&path).unwrap());
        assert_rejected_open_is_inert(&path, redb_fingerprint, |error| {
            assert_layout_rejection(
                error,
                LayoutFinding::Missing {
                    count: 24,
                    first: "meta",
                },
            )
        });
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn inventory_runs_before_the_metadata_identity_check() {
        let missing_index_jobs = LayoutFinding::Missing {
            count: 1,
            first: "index_jobs",
        };

        // A missing table on a store with a wrong schema reports the layout, not the schema.
        let (authority, path) = fixture_path("order-schema", FixtureDrift::MissingIndexJobs);
        set_raw_meta(&path, tables::M_SCHEMA_VERSION, Some(&2u64.to_be_bytes()));
        assert_layout_rejection(&open_error(&path), missing_index_jobs);

        // The same with the engine key absent and with another engine recorded.
        set_raw_meta(&path, tables::M_STORAGE_ENGINE, None);
        assert_layout_rejection(&open_error(&path), missing_index_jobs);
        set_raw_meta(&path, tables::M_STORAGE_ENGINE, Some(b"rocksdb"));
        assert_layout_rejection(&open_error(&path), missing_index_jobs);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn complete_store_passes_the_inventory_and_reopens_with_the_same_database_id() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("inventory-complete").unwrap(),
        );
        let path = authority.path().unwrap();
        let id = {
            let database = Database::create(&path).unwrap();
            database.database_id()
        };

        let fingerprint = redb_fingerprint(&path);
        let mut expected = descriptor_names();
        expected.sort();
        assert_eq!(fingerprint.tables, expected);
        assert!(fingerprint.multimaps.is_empty());

        assert_reopens_with_id(&path, id);
        assert_reopens_with_id(&path, id);
        authority.checked_cleanup().unwrap();
    }

    fn assert_foreign_shape_rejection(error: &StorageError) {
        assert_shape_migration_required(
            error,
            EngineIdentity::Redb,
            DatabaseTargetKind::Directory,
            EngineIdentity::RocksDb,
        );
    }

    #[test]
    fn redb_header_magic_matches_a_real_database_file() {
        let root = ScratchRoot::new();
        let path = root.child("real.redb");
        drop(Database::create(&path).unwrap());

        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes[..REDB_HEADER.len()], REDB_HEADER);
        let target = SelectedDatabaseLifecycle::resolve_target(&path).unwrap();
        assert_eq!(shaped_engine(&target), Some(EngineIdentity::Redb));
    }

    #[test]
    fn rocksdb_shaped_directory_is_rejected_at_open_with_the_typed_identity_and_left_unchanged() {
        let root = ScratchRoot::new();
        let path = root.child("store");
        marker_directory(&path);

        // Typed, on every platform: the shape check precedes the hard-link check, which would
        // otherwise report a directory as an unsupported file on unix.
        assert_rejected_open_is_inert(&path, tree_bytes, assert_foreign_shape_rejection);

        // The test, never Grax, removes the directory; a real store then takes its place.
        std::fs::remove_dir_all(&path).unwrap();
        let id = Database::create(&path).unwrap().database_id();
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn directory_without_the_marker_keeps_the_existing_open_outcome() {
        let root = ScratchRoot::new();
        let path = root.child("store");
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("LOCK"), b"").unwrap();
        std::fs::write(path.join("MANIFEST-000001"), b"manifest").unwrap();
        let before = tree_bytes(&path);

        let error = open_error(&path);
        #[cfg(unix)]
        assert!(matches!(error, StorageError::UnsupportedFile), "{error:?}");
        #[cfg(not(unix))]
        assert!(matches!(error, StorageError::Io(_)), "{error:?}");
        assert_eq!(tree_bytes(&path), before);
    }

    #[test]
    fn redb_lifecycle_admits_its_own_shape_and_refuses_the_other_engines_at_validate_open() {
        let root = ScratchRoot::new();
        let file = root.child("real.redb");
        drop(Database::create(&file).unwrap());
        let target = RedbDatabaseLifecycle::resolve_target(&file).unwrap();
        RedbDatabaseLifecycle::validate_open(&target).unwrap();

        let directory = root.child("rocksdb-shaped");
        marker_directory(&directory);
        let target = RedbDatabaseLifecycle::resolve_target(&directory).unwrap();
        let error = RedbDatabaseLifecycle::validate_open(&target).unwrap_err();
        assert_foreign_shape_rejection(&error);
    }

    fn assert_own_file_exists(error: &StorageError) {
        assert_target_exists(
            error,
            EngineIdentity::Redb,
            DatabaseTargetKind::File,
            RecordedEngine::FromShape(EngineIdentity::Redb),
        );
    }

    fn assert_unrecognised_file_exists(error: &StorageError) {
        assert_target_exists(
            error,
            EngineIdentity::Redb,
            DatabaseTargetKind::File,
            RecordedEngine::NotRead,
        );
    }

    #[test]
    fn create_refuses_a_complete_redb_file_whatever_its_schema_and_leaves_it_unchanged() {
        let root = ScratchRoot::new();
        let path = root.child("store");
        let id = Database::create(&path).unwrap().database_id();
        let bytes = std::fs::read(&path).unwrap();

        assert_rejected_create_is_inert(&path, tree_bytes, assert_own_file_exists);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);

        // A store this process holds open is busy, and is still the same store afterwards.
        let held = Database::open(&path).unwrap();
        assert!(matches!(
            Database::create(&path),
            Err(StorageError::DatabaseBusy { .. })
        ));
        drop(held);
        assert_reopens_with_id(&path, id);

        // A store whose schema is not this build's is refused the same way, never re-keyed.
        Database::open(&path)
            .unwrap()
            .tamper_schema_version_for_test(1)
            .unwrap();
        assert_rejected_create_is_inert(&path, tree_bytes, assert_own_file_exists);
        assert_schema_mismatch(
            open_error(&path),
            1,
            RecordedEngine::Recorded(EngineIdentity::Redb),
            Some(DatabaseTargetKind::File),
        );

        // The test, never Grax, restores the schema; the original store opens with its id.
        set_raw_meta(
            &path,
            tables::M_SCHEMA_VERSION,
            Some(&(tables::SCHEMA_VERSION as u64).to_be_bytes()),
        );
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn create_refuses_an_empty_file_and_unrecognised_files_and_never_initialises_them() {
        let root = ScratchRoot::new();
        let path = root.child("candidate");
        let candidates: [&[u8]; 4] = [b"", b"not a database", &REDB_HEADER[..8], &[0xFF; 4096]];
        for contents in candidates {
            std::fs::write(&path, contents).unwrap();
            assert_rejected_create_is_inert(&path, tree_bytes, assert_unrecognised_file_exists);
            assert_eq!(std::fs::read(&path).unwrap(), contents);
        }

        // The test, never Grax, removes the file; a real store then takes its place.
        std::fs::remove_file(&path).unwrap();
        let id = Database::create(&path).unwrap().database_id();
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn create_refuses_a_rocksdb_shaped_directory_with_the_typed_identity_before_the_hard_link_check(
    ) {
        let root = ScratchRoot::new();
        let path = root.child("store");
        marker_directory(&path);

        // Typed on every platform: the shape check precedes the hard-link check, which would
        // otherwise report a directory as an unsupported file on unix.
        assert_rejected_create_is_inert(&path, tree_bytes, assert_foreign_shape_rejection);

        // The test, never Grax, removes the directory; a real store then takes its place.
        std::fs::remove_dir_all(&path).unwrap();
        let id = Database::create(&path).unwrap().database_id();
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn create_keeps_the_existing_outcome_for_an_unrecognised_directory_and_a_fifo() {
        let root = ScratchRoot::new();

        let unclaimed = root.child("unclaimed");
        std::fs::create_dir(&unclaimed).unwrap();
        std::fs::write(unclaimed.join("LOCK"), b"").unwrap();
        std::fs::write(unclaimed.join("MANIFEST-000001"), b"manifest").unwrap();
        let before = tree_bytes(&unclaimed);
        let error = RedbDatabaseLifecycle::validate_create(
            &RedbDatabaseLifecycle::resolve_target(&unclaimed).unwrap(),
        )
        .unwrap_err();
        #[cfg(unix)]
        assert!(matches!(error, StorageError::UnsupportedFile), "{error:?}");
        #[cfg(not(unix))]
        assert!(matches!(error, StorageError::Io(_)), "{error:?}");
        assert_eq!(tree_bytes(&unclaimed), before);

        #[cfg(unix)]
        {
            use std::os::unix::fs::FileTypeExt;

            // A FIFO is left to the engine, which refuses it and never replaces it.
            let fifo = root.child("fifo");
            assert!(std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success());
            RedbDatabaseLifecycle::validate_create(
                &RedbDatabaseLifecycle::resolve_target(&fifo).unwrap(),
            )
            .unwrap();
            assert!(std::fs::symlink_metadata(&fifo)
                .unwrap()
                .file_type()
                .is_fifo());

            // A hard-linked store keeps its unsupported-file refusal: it precedes the new one.
            let store = root.child("store");
            drop(Database::create(&store).unwrap());
            let alias = root.child("alias");
            std::fs::hard_link(&store, &alias).unwrap();
            for path in [&store, &alias] {
                let error = RedbDatabaseLifecycle::validate_create(
                    &RedbDatabaseLifecycle::resolve_target(path).unwrap(),
                )
                .unwrap_err();
                assert!(matches!(error, StorageError::UnsupportedFile), "{error:?}");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn create_through_a_symlink_refuses_the_target_it_names() {
        let root = ScratchRoot::new();

        let real = root.child("real");
        let id = Database::create(&real).unwrap().database_id();
        let bytes = std::fs::read(&real).unwrap();
        let link = root.child("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert_rejected_create_is_inert(&link, tree_bytes, assert_own_file_exists);
        assert_eq!(std::fs::read(&real).unwrap(), bytes);
        assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
        assert_reopens_with_id(&real, id);

        let shaped = root.child("shaped");
        marker_directory(&shaped);
        let directory_link = root.child("directory-link");
        std::os::unix::fs::symlink(&shaped, &directory_link).unwrap();
        assert_rejected_create_is_inert(
            &directory_link,
            tree_bytes,
            assert_foreign_shape_rejection,
        );
        assert_eq!(tree_bytes(&shaped).len(), 1);
    }

    #[test]
    fn create_over_a_file_left_by_a_failed_initialization_is_refused_and_open_rejects_it() {
        let root = ScratchRoot::new();
        let path = root.child("store");
        // The shape a create interrupted before its initialisation commit leaves: the engine's
        // header and no Grax tables.
        drop(redb::Database::create(&path).unwrap());

        assert_rejected_create_is_inert(&path, tree_bytes, assert_own_file_exists);
        assert_rejected_open_is_inert(&path, redb_fingerprint, |error| {
            assert_layout_rejection(
                error,
                LayoutFinding::Missing {
                    count: 24,
                    first: "meta",
                },
            )
        });
    }

    #[test]
    fn a_create_that_fails_while_initializing_never_leaves_a_store_that_opens() {
        let root = ScratchRoot::new();
        let path = root.child("store");
        let plan = crate::FaultPlan::new();
        plan.arm_next_commit_failure();
        assert!(Database::create_with_fault_plan_for_test(&path, plan).is_err());

        // Whatever the failed create left, it does not open and create refuses to adopt it.
        assert!(Database::open(&path).is_err());
        let error = match Database::create(&path) {
            Ok(_) => panic!("create must be refused"),
            Err(error) => error,
        };
        assert!(
            matches!(error, StorageError::TargetExists { .. }),
            "{error:?}"
        );
        assert!(Database::open(&path).is_err());

        // The way back is to destroy the leftover and create again.
        crate::destroy_database(&path).unwrap();
        let id = Database::create(&path).unwrap().database_id();
        assert_reopens_with_id(&path, id);
    }
}
