//! The write session: one optimistic transaction with blind puts and deletes over the families the
//! neutral contract allows, a `commit_seq` increment inside that same transaction, and the views
//! (mutation batch, local read) that borrow it.

use crate::{
    kv::{
        codec::{Codec, CodecError, DecodedValue, LogicalValue},
        family::CfId,
        point::PointRead,
        write::{CommitError, WriteSession},
    },
    tables, CommitOutcome, StorageError,
};

use super::{
    batch::{RocksMutationBatch, StagedRows},
    codec_error,
    definitions::NativeTxn,
    read::{read_guard, RocksLocalRead, RocksValueGuard},
    status::{refused_in_validation, Site},
    traversal::LiveReads,
    RocksDatabaseOwner,
};

impl<'db> RocksWriteSession<'db> {
    /// Begins one write session over `owner`'s database.
    pub(super) fn begin(owner: &'db RocksDatabaseOwner) -> Self {
        Self {
            owner,
            txn: owner.native_txn(),
            live: owner.live_reads(),
            staged: StagedRows::default(),
        }
    }

    pub(crate) fn staged_rows(&self) -> &StagedRows {
        &self.staged
    }
}

pub(crate) struct RocksWriteSession<'db> {
    owner: &'db RocksDatabaseOwner,
    txn: NativeTxn<'db>,
    pub(super) live: LiveReads,
    staged: StagedRows,
}

fn blind_put_supported(family: CfId) -> bool {
    matches!(
        family,
        CfId::Nodes
            | CfId::Meta
            | CfId::LabelFwd
            | CfId::LabelRev
            | CfId::ReltypeFwd
            | CfId::ReltypeRev
            | CfId::PropkeyFwd
            | CfId::PropkeyRev
            | CfId::IndexByDefinition
            | CfId::IndexCatalog
            | CfId::IndexJobs
            | CfId::IndexNextGeneration
    )
}

fn blind_delete_supported(family: CfId) -> bool {
    matches!(family, CfId::IndexByDefinition | CfId::IndexJobs)
}

impl WriteSession for RocksWriteSession<'_> {
    type Batch<'session>
        = RocksMutationBatch<'session>
    where
        Self: 'session;

    type LocalRead<'session>
        = RocksLocalRead<'session>
    where
        Self: 'session;

    fn mutation_batch(&self) -> Result<Self::Batch<'_>, StorageError> {
        RocksMutationBatch::open(self.owner, &self.txn, &self.live, &self.staged, false)
    }

    fn mutation_batch_core_only(&self) -> Result<Self::Batch<'_>, StorageError> {
        RocksMutationBatch::open(self.owner, &self.txn, &self.live, &self.staged, true)
    }

    fn local_read(&self) -> Self::LocalRead<'_> {
        RocksLocalRead::new(self.owner, &self.txn, &self.live)
    }

    fn blind_put(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let value = family
            .descriptor()
            .value
            .encode(value)
            .map_err(codec_error)?;
        if !blind_put_supported(family) {
            return Err(StorageError::Codec(format!(
                "write session family {family:?} is outside the blind-put boundary"
            )));
        }
        let handle = self.owner.family_handle(family)?;
        self.live.refuse_write()?;
        #[cfg(test)]
        self.staged.check_fault()?;
        self.txn
            .put_cf(&handle, key.as_bytes(), value.as_bytes())
            .map_err(|error| self.owner.latch.engine_status(&error, Site::Write))?;
        self.staged.record();
        Ok(())
    }

    fn blind_delete(&self, family: CfId, key: LogicalValue<'_>) -> Result<(), StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        if !blind_delete_supported(family) {
            return Err(StorageError::Codec(format!(
                "write session family {family:?} is outside the blind-delete boundary"
            )));
        }
        let handle = self.owner.family_handle(family)?;
        self.live.refuse_write()?;
        #[cfg(test)]
        self.staged.check_fault()?;
        self.txn
            .delete_cf(&handle, key.as_bytes())
            .map_err(|error| self.owner.latch.engine_status(&error, Site::Write))?;
        self.staged.record();
        Ok(())
    }

    /// Reads `commit_seq` through this transaction, writes it back one higher and commits once.
    /// Nothing is applied when the stored counter is malformed or at its maximum.
    fn commit(self) -> Result<u64, CommitError> {
        let meta = self.owner.family_handle(CfId::Meta)?;
        let latch = &self.owner.latch;
        let current = self
            .txn
            .get_for_update_cf(&meta, tables::M_COMMIT_SEQ, true)
            .map_err(|error| latch.engine_status(&error, Site::Write))?
            .map(|bytes| decode_commit_seq(&bytes))
            .transpose()?
            .unwrap_or(0);
        let next = current.checked_add(1).ok_or_else(|| {
            let exhausted = StorageError::CommitSequenceExhausted;
            latch.record(&exhausted);
            exhausted
        })?;
        self.txn
            .put_cf(&meta, tables::M_COMMIT_SEQ, next.to_be_bytes())
            .map_err(|error| latch.engine_status(&error, Site::Write))?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.owner.before_commit(&self.txn)?;
        crate::commit_mark::raise();
        // An error of the engine's own commit leaves the outcome unknown, save one it is known to
        // report from validation, which writes nothing.
        self.txn.commit().map_err(|error| CommitError {
            outcome: if refused_in_validation(&error.kind(), error.as_ref()) {
                CommitOutcome::Definite
            } else {
                CommitOutcome::Unknown
            },
            error: latch.engine_status(&error, Site::Commit),
        })?;
        latch.commit_succeeded();
        #[cfg(any(test, feature = "fault-injection"))]
        self.owner.after_commit().map_err(|error| CommitError {
            error,
            outcome: CommitOutcome::Unknown,
        })?;
        Ok(next)
    }

    fn rollback(self) {
        let _ = self.txn.rollback();
    }
}

impl PointRead for RocksWriteSession<'_> {
    type Guard = RocksValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(family)?;
        if family != CfId::Nodes {
            return Err(StorageError::Codec(format!(
                "write session family {family:?} is outside the Nodes-only boundary"
            )));
        }
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let handle = self.owner.family_handle(family)?;
        read_guard(&self.owner.latch, &self.txn, &handle, key.as_bytes())
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(family)?;
        self.local_read().inspect_point(family, key, inspect)
    }
}

fn decode_commit_seq(bytes: &[u8]) -> Result<u64, StorageError> {
    match Codec::U64.decode(bytes) {
        Ok(DecodedValue::U64(value)) => Ok(value),
        Ok(_) => Err(StorageError::Corrupt(format!(
            "meta[{}] has the wrong logical type",
            tables::M_COMMIT_SEQ
        ))),
        Err(CodecError::InvalidWidth { .. }) => Err(StorageError::Corrupt(format!(
            "meta[{}] not 8 bytes",
            tables::M_COMMIT_SEQ
        ))),
        Err(other) => Err(codec_error(other)),
    }
}

#[cfg(test)]
mod tests {
    use crate::kv::owner::DatabaseOwner;
    use crate::{
        kv::{codec::LogicalKind, point::ValueGuard},
        prop_index::{CatalogRow, JobRecord},
        record::{self, EdgeRecord, NodeRecord},
    };

    use rocksdb::{ErrorKind, OptimisticTransactionDB, Options};

    use super::super::{
        definitions::default_family_is_empty,
        fixtures::{
            assert_codec, catalog_row, edge_record, expect_err, fresh_owner, job_record,
            node_record, raw_get, raw_put, raw_rows, reopen, samples, stored_commit_seq,
            write_all_samples, BATCH_FAMILIES, EDGE_ID, LOCAL_POINT_UNSUPPORTED, NODE_ID,
            SESSION_BLIND_DELETE, SESSION_BLIND_PUT,
        },
        scratch::ScratchDir,
    };
    use super::*;

    fn bytes_of(session: &RocksWriteSession<'_>, family: CfId, key: LogicalValue<'_>) -> Vec<u8> {
        session
            .inspect_point(family, key, |value| Ok(value.map(<[u8]>::to_vec)))
            .unwrap()
            .unwrap()
    }

    #[test]
    fn all_25_families_round_trip_through_the_write_path_after_reopen() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        assert_eq!(write_all_samples(&owner), 1);
        assert!(default_family_is_empty(&owner.inner).unwrap());
        drop(owner);

        let owner = reopen(&dir);
        for sample in samples() {
            let mut expected = vec![(sample.raw_key.clone(), sample.raw_value.clone())];
            if sample.family == CfId::Meta {
                expected.push((b"commit_seq".to_vec(), 1u64.to_be_bytes().to_vec()));
            }
            assert_eq!(
                raw_rows(&owner.inner, sample.family),
                expected,
                "{:?}",
                sample.family
            );
        }
        assert!(default_family_is_empty(&owner.inner).unwrap());

        let session = owner.begin_write().unwrap();
        {
            let batch = session.mutation_batch().unwrap();
            for sample in samples() {
                let mut reads = Vec::new();
                if BATCH_FAMILIES.contains(&sample.family) {
                    let guard = batch
                        .point_get(sample.family, sample.key.logical())
                        .unwrap()
                        .unwrap();
                    reads.push(guard.as_bytes().to_vec());
                }
                if !LOCAL_POINT_UNSUPPORTED.contains(&sample.family) {
                    reads.push(bytes_of(&session, sample.family, sample.key.logical()));
                }
                assert!(!reads.is_empty(), "{:?} has no neutral read", sample.family);
                for read in reads {
                    assert_eq!(read, sample.raw_value, "{:?}", sample.family);
                }
            }
        }

        let node = session
            .point_get(CfId::Nodes, LogicalValue::U64(NODE_ID))
            .unwrap()
            .unwrap();
        let node: NodeRecord = record::decode(node.as_bytes()).unwrap();
        assert_eq!(format!("{node:?}"), format!("{:?}", node_record()));
        let edge = bytes_of(&session, CfId::Edges, LogicalValue::U64(EDGE_ID));
        let edge: EdgeRecord = record::decode(&edge).unwrap();
        assert_eq!(format!("{edge:?}"), format!("{:?}", edge_record()));
        let catalog = samples()
            .into_iter()
            .find(|sample| sample.family == CfId::IndexCatalog)
            .unwrap();
        let catalog: CatalogRow = record::decode(&bytes_of(
            &session,
            CfId::IndexCatalog,
            catalog.key.logical(),
        ))
        .unwrap();
        assert_eq!(catalog, catalog_row());
        let job = samples()
            .into_iter()
            .find(|sample| sample.family == CfId::IndexJobs)
            .unwrap();
        let job: JobRecord =
            record::decode(&bytes_of(&session, CfId::IndexJobs, job.key.logical())).unwrap();
        assert_eq!(job, job_record());
        session.rollback();
    }

    #[test]
    fn integer_key_families_are_stored_big_endian_on_disk() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        drop(owner);
        let owner = reopen(&dir);

        type Expected = (CfId, &'static [u8], Option<&'static [u8]>);
        let nine: [Expected; 9] = [
            (CfId::Nodes, &[1, 2, 3, 4, 5, 6, 7, 8], None),
            (
                CfId::Edges,
                &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18],
                None,
            ),
            (CfId::LabelRev, &[0x0A, 0x0B, 0x0C, 0x0D], None),
            (CfId::ReltypeRev, &[0x1A, 0x1B, 0x1C, 0x1D], None),
            (CfId::PropkeyRev, &[0x2A, 0x2B, 0x2C, 0x2D], None),
            (
                CfId::StatLabelCount,
                &[0x41, 0x42, 0x43, 0x44],
                Some(&[0x45, 0x46, 0x47, 0x48, 0x49, 0x4A, 0x4B, 0x4C]),
            ),
            (
                CfId::StatReltypeCount,
                &[0x51, 0x52, 0x53, 0x54],
                Some(&[0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0x5B, 0x5C]),
            ),
            (
                CfId::IndexNextGeneration,
                &[0x61, 0x62, 0x63, 0x64],
                Some(&[0x65, 0x66, 0x67, 0x68]),
            ),
            (CfId::IndexJobs, &[0x71, 0x72, 0x73, 0x74], None),
        ];
        for (family, key, value) in nine {
            let rows = raw_rows(&owner.inner, family);
            assert_eq!(rows.len(), 1, "{family:?}");
            assert_eq!(rows[0].0, key, "{family:?} key");
            if let Some(value) = value {
                assert_eq!(rows[0].1, value, "{family:?} value");
            }
        }
    }

    #[test]
    fn default_family_is_empty_after_writes_deletes_and_commits_to_every_family() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let session = owner.begin_write().unwrap();
        for sample in samples()
            .iter()
            .filter(|sample| SESSION_BLIND_DELETE.contains(&sample.family))
        {
            session
                .blind_delete(sample.family, sample.key.logical())
                .unwrap();
        }
        assert_eq!(session.commit().unwrap(), 2);
        assert!(default_family_is_empty(&owner.inner).unwrap());
        drop(owner);
        assert!(default_family_is_empty(&reopen(&dir).inner).unwrap());
    }

    #[test]
    fn blind_put_supports_exactly_twelve_families() {
        assert_eq!(SESSION_BLIND_PUT.len(), 12);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        for sample in samples() {
            let result =
                session.blind_put(sample.family, sample.key.logical(), sample.value.logical());
            if SESSION_BLIND_PUT.contains(&sample.family) {
                result.unwrap();
            } else {
                assert_codec(
                    result,
                    &format!(
                        "write session family {:?} is outside the blind-put boundary",
                        sample.family
                    ),
                );
            }
        }
        assert_codec(
            session.blind_put(CfId::OutAdj, LogicalValue::U64(1), LogicalValue::U64(1)),
            &format!(
                "{:?}",
                crate::kv::codec::CodecError::WrongKind {
                    codec: Codec::Fixed20,
                    actual: LogicalKind::U64
                }
            ),
        );
    }

    #[test]
    fn blind_delete_supports_exactly_two_families() {
        assert_eq!(SESSION_BLIND_DELETE.len(), 2);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let session = owner.begin_write().unwrap();
        for sample in samples() {
            let result = session.blind_delete(sample.family, sample.key.logical());
            if SESSION_BLIND_DELETE.contains(&sample.family) {
                result.unwrap();
                assert!(session
                    .inspect_point(sample.family, sample.key.logical(), |value| Ok(
                        value.is_none()
                    ))
                    .unwrap());
            } else {
                assert_codec(
                    result,
                    &format!(
                        "write session family {:?} is outside the blind-delete boundary",
                        sample.family
                    ),
                );
            }
        }
        assert!(matches!(
            session.blind_delete(CfId::IndexJobs, LogicalValue::U64(1)),
            Err(StorageError::Codec(_))
        ));
    }

    #[test]
    fn session_point_get_is_nodes_only_and_checks_the_family_first() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        assert!(session
            .point_get(CfId::Nodes, LogicalValue::U64(7))
            .unwrap()
            .is_none());
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(7),
                LogicalValue::Bytes(b"seven"),
            )
            .unwrap();
        let guard = session
            .point_get(CfId::Nodes, LogicalValue::U64(7))
            .unwrap()
            .unwrap();
        assert_eq!(guard.as_bytes(), b"seven");
        for family in CfId::ALL
            .into_iter()
            .filter(|family| *family != CfId::Nodes)
        {
            assert_codec(
                session.point_get(family, LogicalValue::U64(1)),
                &format!("write session family {family:?} is outside the Nodes-only boundary"),
            );
        }
        assert!(matches!(
            session.point_get(CfId::Nodes, LogicalValue::Bytes(&[0; 7])),
            Err(StorageError::Codec(_))
        ));
    }

    #[test]
    fn session_inspect_point_delegates_to_the_local_read() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        session
            .blind_put(
                CfId::LabelFwd,
                LogicalValue::Utf8("Label"),
                LogicalValue::U32(5),
            )
            .unwrap();
        assert_eq!(
            bytes_of(&session, CfId::LabelFwd, LogicalValue::Utf8("Label")),
            5u32.to_be_bytes()
        );
        assert_codec(
            session.point_get(CfId::LabelFwd, LogicalValue::Utf8("Label")),
            "write session family LabelFwd is outside the Nodes-only boundary",
        );
        assert_codec(
            session.inspect_point(CfId::OutAdj, LogicalValue::Bytes(&[0; 20]), |_| Ok(())),
            "local read family OutAdj is outside the explicit point-read boundary",
        );
    }

    #[test]
    fn commit_increments_commit_seq_exactly_once_per_commit() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        assert_eq!(stored_commit_seq(&owner.inner), Some(0));
        for expected in 1..=2u64 {
            let session = owner.begin_write().unwrap();
            session
                .blind_put(
                    CfId::Nodes,
                    LogicalValue::U64(expected),
                    LogicalValue::Bytes(b"row"),
                )
                .unwrap();
            assert_eq!(session.commit().unwrap(), expected);
            assert_eq!(stored_commit_seq(&owner.inner), Some(expected));
        }
        assert_eq!(owner.begin_write().unwrap().commit().unwrap(), 3);
        drop(owner);
        let owner = reopen(&dir);
        assert_eq!(stored_commit_seq(&owner.inner), Some(3));
        assert_eq!(raw_rows(&owner.inner, CfId::Nodes).len(), 2);
    }

    #[test]
    fn commit_without_a_commit_seq_row_starts_at_one() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let meta = owner.family_handle(CfId::Meta).unwrap();
        owner
            .inner
            .delete_cf(&meta, tables::M_COMMIT_SEQ.as_bytes())
            .unwrap();
        assert_eq!(stored_commit_seq(&owner.inner), None);
        assert_eq!(owner.begin_write().unwrap().commit().unwrap(), 1);
        assert_eq!(stored_commit_seq(&owner.inner), Some(1));
    }

    #[test]
    fn commit_with_a_malformed_commit_seq_is_corrupt_and_writes_nothing() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        raw_put(
            &owner.inner,
            CfId::Meta,
            tables::M_COMMIT_SEQ.as_bytes(),
            b"bad",
        );
        let session = owner.begin_write().unwrap();
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(1),
                LogicalValue::Bytes(b"row"),
            )
            .unwrap();
        let error = expect_err(session.commit().map_err(|failure| failure.error));
        assert!(!crate::db::is_job_error(&error));
        assert!(matches!(
            error,
            StorageError::Corrupt(reason) if reason == "meta[commit_seq] not 8 bytes"
        ));
        // Grax's own check on one row says nothing about the store.
        assert!(owner.admit_write().is_ok());
        assert_eq!(
            raw_get(&owner.inner, CfId::Nodes, &1u64.to_be_bytes()),
            None
        );
        assert_eq!(
            raw_get(&owner.inner, CfId::Meta, tables::M_COMMIT_SEQ.as_bytes()),
            Some(b"bad".to_vec())
        );
    }

    #[test]
    fn commit_at_the_counter_maximum_is_commit_sequence_exhausted_and_writes_nothing() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        raw_put(
            &owner.inner,
            CfId::Meta,
            tables::M_COMMIT_SEQ.as_bytes(),
            &u64::MAX.to_be_bytes(),
        );
        let session = owner.begin_write().unwrap();
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(1),
                LogicalValue::Bytes(b"row"),
            )
            .unwrap();
        let error = expect_err(session.commit().map_err(|failure| failure.error));
        assert!(matches!(error, StorageError::CommitSequenceExhausted));
        assert_eq!(error.code(), grax_core::ErrorCode::CapacityError);
        assert!(matches!(
            owner.admit_write(),
            Err(StorageError::WriteRefused { cause })
                if matches!(*cause, StorageError::CommitSequenceExhausted)
        ));
        assert_eq!(
            raw_get(&owner.inner, CfId::Nodes, &1u64.to_be_bytes()),
            None
        );
        assert_eq!(stored_commit_seq(&owner.inner), Some(u64::MAX));
    }

    #[test]
    fn commit_conflict_is_classified_as_busy() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(1),
                LogicalValue::Bytes(b"mine"),
            )
            .unwrap();
        raw_put(&owner.inner, CfId::Nodes, &1u64.to_be_bytes(), b"theirs");
        let failure = session.commit().unwrap_err();
        assert_eq!(failure.outcome, CommitOutcome::Definite);
        assert_eq!(
            raw_get(&owner.inner, CfId::Nodes, &1u64.to_be_bytes()).as_deref(),
            Some(&b"theirs"[..])
        );
        let error = failure.error;
        assert!(
            matches!(&error, StorageError::Busy { reason }
                if reason == "write conflict at commit"),
            "{error:?}"
        );
        assert_eq!(error.code(), grax_core::ErrorCode::Busy);
        assert!(!error.to_string().contains("Resource busy"), "{error}");
    }

    /// The engine's other refusal from validation: memtable history too short to check the write.
    #[test]
    fn a_commit_without_enough_history_to_validate_writes_nothing() {
        let dir = ScratchDir::new();
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_max_write_buffer_size_to_maintain(1);
        let db: OptimisticTransactionDB =
            OptimisticTransactionDB::open(&options, dir.store()).unwrap();
        let txn = db.transaction();
        txn.put(b"mine", b"1").unwrap();
        for round in [b"a", b"b"] {
            db.put(round, b"2").unwrap();
            db.flush().unwrap();
        }
        let error = txn.commit().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::TryAgain, "{error}");
        assert!(
            refused_in_validation(&error.kind(), error.as_ref()),
            "{error}"
        );
        assert!(matches!(
            crate::kv::rocks_impl::status::engine_status(&error, Site::Commit),
            StorageError::Busy { reason }
                if reason == "write conflict at commit: not enough history to validate"
        ));
        assert_eq!(db.get(b"mine").unwrap(), None);
    }

    #[test]
    fn a_short_definition_key_is_rejected_and_rolled_back_rows_are_absent() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        let key = tables::k_index_def(20, 21);
        let value = tables::k_gen(22, 0);
        session
            .blind_put(
                CfId::IndexByDefinition,
                LogicalValue::Bytes(&key),
                LogicalValue::Bytes(&value),
            )
            .unwrap();
        session
            .blind_put(
                CfId::IndexNextGeneration,
                LogicalValue::U32(99),
                LogicalValue::U32(5),
            )
            .unwrap();
        assert_eq!(
            bytes_of(&session, CfId::IndexByDefinition, LogicalValue::Bytes(&key)),
            value
        );
        assert!(matches!(
            session.blind_put(
                CfId::IndexByDefinition,
                LogicalValue::Bytes(b"too-short"),
                LogicalValue::Bytes(&value),
            ),
            Err(StorageError::Codec(_))
        ));
        session.rollback();

        assert!(raw_rows(&owner.inner, CfId::IndexByDefinition).is_empty());
        assert!(raw_rows(&owner.inner, CfId::IndexNextGeneration).is_empty());
    }

    #[test]
    fn rollback_discards_the_sessions_own_writes() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(1),
                LogicalValue::Bytes(b"row"),
            )
            .unwrap();
        session.rollback();
        assert_eq!(
            raw_get(&owner.inner, CfId::Nodes, &1u64.to_be_bytes()),
            None
        );
        assert_eq!(stored_commit_seq(&owner.inner), Some(0));
    }
}
