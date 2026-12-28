//! The mutation batch: point reads, puts and deletes over the column families one write session
//! can touch together, and the borrowing traversal of the seven it may scan.

#[cfg(test)]
use std::cell::RefCell;
use std::{cell::Cell, sync::Arc};

use rocksdb::BoundColumnFamily;

use crate::{
    kv::{
        batch::MutationBatch,
        codec::LogicalValue,
        family::CfId,
        latch::{Apart, WriteLatch},
        point::PointRead,
        traversal::{BorrowingTraversal, TraversalBounds},
    },
    StorageError,
};

use super::{
    codec_error,
    definitions::NativeTxn,
    read::{read_guard, RocksValueGuard},
    status::Site,
    traversal::{
        batch_traversal_supported, unsupported_borrowing_family, LiveReads,
        RocksBorrowingTraversal, Scan,
    },
    RocksDatabaseOwner,
};

/// How a family relates to a batch: always supported, supported unless the batch is core-only
/// (ordinary edge creation never touches these), or never supported.
enum BatchFamily {
    Core,
    Extended,
    Unsupported,
}

fn batch_family(family: CfId) -> BatchFamily {
    match family {
        CfId::Meta
        | CfId::Nodes
        | CfId::Edges
        | CfId::OutAdj
        | CfId::InAdj
        | CfId::OutPair
        | CfId::Degree
        | CfId::StatReltypeCount
        | CfId::SelfLoopDegree => BatchFamily::Core,
        CfId::LabelIndex
        | CfId::StatLabelCount
        | CfId::IndexByDefinition
        | CfId::IndexCatalog
        | CfId::PropIndex
        | CfId::StatIndexEntryCount
        | CfId::StatIndexDistinctCount
        | CfId::IndexJobs
        | CfId::StatIndexValueCount => BatchFamily::Extended,
        CfId::LabelFwd
        | CfId::LabelRev
        | CfId::ReltypeFwd
        | CfId::ReltypeRev
        | CfId::PropkeyFwd
        | CfId::PropkeyRev
        | CfId::IndexNextGeneration => BatchFamily::Unsupported,
    }
}

fn unsupported(family: CfId) -> StorageError {
    StorageError::Codec(format!(
        "mutation batch family {family:?} is outside the neutral mutation-batch boundary"
    ))
}

/// The puts and deletes one write transaction has accepted, through its batches or directly.
#[derive(Default)]
pub(crate) struct StagedRows {
    count: Cell<u64>,
    #[cfg(test)]
    fault: RefCell<Option<(u64, Option<StorageError>)>>,
}

impl StagedRows {
    pub(crate) fn count(&self) -> u64 {
        self.count.get()
    }

    pub(super) fn record(&self) {
        self.count.set(self.count.get() + 1);
    }

    /// Arms one fault: the write made once `rows` more are staged returns `error`, or panics
    /// without one.
    #[cfg(test)]
    pub(crate) fn fail_after(&self, rows: u64, error: Option<StorageError>) {
        *self.fault.borrow_mut() = Some((self.count() + rows, error));
    }

    /// Whether the armed fault has not happened yet; disarms it.
    #[cfg(test)]
    pub(crate) fn disarm(&self) -> bool {
        self.fault.borrow_mut().take().is_some()
    }

    #[cfg(test)]
    pub(super) fn check_fault(&self) -> Result<(), StorageError> {
        let mut fault = self.fault.borrow_mut();
        match fault.take_if(|(at, _)| *at == self.count()) {
            None => Ok(()),
            Some((_, Some(error))) => Err(error),
            Some((_, None)) => {
                drop(fault);
                panic!("injected panic at a staged write")
            }
        }
    }
}

/// Column-family handles resolved once for one borrow of a write session. A family without a
/// handle (never supported, or skipped by a core-only batch) fails closed on every operation.
pub(crate) struct RocksMutationBatch<'session> {
    staged: &'session StagedRows,
    txn: &'session NativeTxn<'session>,
    live: &'session LiveReads,
    latch: &'session Arc<WriteLatch>,
    handles: [Option<Arc<BoundColumnFamily<'session>>>; 25],
}

impl<'session> RocksMutationBatch<'session> {
    pub(super) fn open(
        owner: &'session RocksDatabaseOwner,
        txn: &'session NativeTxn<'session>,
        live: &'session LiveReads,
        staged: &'session StagedRows,
        core_only: bool,
    ) -> Result<Self, StorageError> {
        live.refuse_write()?;
        let mut handles: [Option<Arc<BoundColumnFamily<'session>>>; 25] =
            std::array::from_fn(|_| None);
        for family in CfId::ALL {
            let open = match batch_family(family) {
                BatchFamily::Core => true,
                BatchFamily::Extended => !core_only,
                BatchFamily::Unsupported => false,
            };
            if open {
                handles[family as usize] = Some(owner.family_handle(family)?);
            }
        }
        Ok(Self {
            staged,
            txn,
            live,
            latch: &owner.latch,
            handles,
        })
    }

    fn handle(&self, family: CfId) -> Result<&Arc<BoundColumnFamily<'session>>, StorageError> {
        self.handles[family as usize]
            .as_ref()
            .ok_or_else(|| unsupported(family))
    }

    fn put(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
        capture_prior: bool,
    ) -> Result<Option<RocksValueGuard>, StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let value = family
            .descriptor()
            .value
            .encode(value)
            .map_err(codec_error)?;
        let handle = self.handle(family)?;
        self.live.refuse_write()?;
        let prior = if capture_prior {
            read_guard(self.latch, self.txn, handle, key.as_bytes())?
        } else {
            None
        };
        #[cfg(test)]
        self.staged.check_fault()?;
        self.txn
            .put_cf(handle, key.as_bytes(), value.as_bytes())
            .map_err(|error| self.latch.engine_status(&error, Site::Write))?;
        self.staged.record();
        Ok(prior)
    }

    fn delete(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        capture_prior: bool,
    ) -> Result<Option<RocksValueGuard>, StorageError> {
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        let handle = self.handle(family)?;
        self.live.refuse_write()?;
        let prior = if capture_prior {
            read_guard(self.latch, self.txn, handle, key.as_bytes())?
        } else {
            None
        };
        #[cfg(test)]
        self.staged.check_fault()?;
        self.txn
            .delete_cf(handle, key.as_bytes())
            .map_err(|error| self.latch.engine_status(&error, Site::Write))?;
        self.staged.record();
        Ok(prior)
    }
}

impl PointRead for RocksMutationBatch<'_> {
    type Guard = RocksValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(family)?;
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        read_guard(self.latch, self.txn, self.handle(family)?, key.as_bytes())
    }
}

impl MutationBatch for RocksMutationBatch<'_> {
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

impl BorrowingTraversal for RocksMutationBatch<'_> {
    type Cursor<'batch>
        = RocksBorrowingTraversal<'batch>
    where
        Self: 'batch;

    fn traverse<'batch>(
        &'batch self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor<'batch>, StorageError> {
        if !batch_traversal_supported(family) {
            return Err(unsupported_borrowing_family(family));
        }
        let scan = Scan::new(family, bounds, Arc::new(Apart(Arc::clone(self.latch))))?;
        Ok(RocksBorrowingTraversal::open(
            self.txn,
            self.live,
            self.handle(family)?,
            scan,
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::kv::owner::DatabaseOwner;
    use crate::kv::{
        codec::{Codec, CodecError, LogicalKind},
        point::ValueGuard,
        write::WriteSession,
    };

    use super::super::{
        fixtures::{
            assert_codec, commit_puts, fresh_owner, raw_get, samples, write_all_samples, Owned,
            Sample, BATCH_EXTENDED, BATCH_FAMILIES,
        },
        scratch::ScratchDir,
    };
    use super::*;

    fn unsupported_text(family: CfId) -> String {
        format!("mutation batch family {family:?} is outside the neutral mutation-batch boundary")
    }

    /// Every operation on a family the batch supports, on an empty store.
    fn exercise_supported(batch: &mut RocksMutationBatch<'_>, sample: &Sample) {
        let (family, key, value) = (sample.family, sample.key.logical(), sample.value.logical());
        let raw = &sample.raw_value;
        assert!(
            batch.point_get(family, key).unwrap().is_none(),
            "{family:?}"
        );
        assert!(batch.put_with_prior(family, key, value).unwrap().is_none());
        assert_eq!(
            batch.point_get(family, key).unwrap().unwrap().as_bytes(),
            raw
        );
        assert_eq!(
            batch
                .put_with_prior(family, key, value)
                .unwrap()
                .unwrap()
                .as_bytes(),
            raw
        );
        assert_eq!(
            batch
                .delete_with_prior(family, key)
                .unwrap()
                .unwrap()
                .as_bytes(),
            raw
        );
        assert!(batch.delete_with_prior(family, key).unwrap().is_none());
        batch.blind_put(family, key, value).unwrap();
        assert!(batch.point_get(family, key).unwrap().is_some());
        batch.blind_delete(family, key).unwrap();
        assert!(batch.point_get(family, key).unwrap().is_none());
    }

    /// Every operation on a family the batch refuses.
    fn assert_unsupported(batch: &mut RocksMutationBatch<'_>, sample: &Sample) {
        let (family, key, value) = (sample.family, sample.key.logical(), sample.value.logical());
        let text = unsupported_text(family);
        assert_codec(batch.point_get(family, key), &text);
        assert_codec(batch.blind_put(family, key, value), &text);
        assert_codec(batch.blind_delete(family, key), &text);
        assert_codec(batch.put_with_prior(family, key, value), &text);
        assert_codec(batch.delete_with_prior(family, key), &text);
    }

    #[test]
    fn family_slots_follow_the_inventory_order() {
        for (position, family) in CfId::ALL.into_iter().enumerate() {
            assert_eq!(family as usize, position, "{family:?}");
        }
    }

    #[test]
    fn mutation_batch_supports_exactly_eighteen_families() {
        assert_eq!(BATCH_FAMILIES.len(), 18);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        let mut batch = session.mutation_batch().unwrap();
        for sample in samples() {
            if BATCH_FAMILIES.contains(&sample.family) {
                exercise_supported(&mut batch, &sample);
            } else {
                assert_unsupported(&mut batch, &sample);
            }
        }
    }

    #[test]
    fn core_only_batch_skips_exactly_nine_families() {
        assert_eq!(BATCH_EXTENDED.len(), 9);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        let mut batch = session.mutation_batch_core_only().unwrap();
        for sample in samples() {
            if BATCH_FAMILIES.contains(&sample.family) && !BATCH_EXTENDED.contains(&sample.family) {
                exercise_supported(&mut batch, &sample);
            } else {
                assert_unsupported(&mut batch, &sample);
            }
        }
    }

    #[test]
    fn batch_codec_errors_precede_the_family_gate() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        let mut batch = session.mutation_batch().unwrap();
        assert_codec(
            batch.point_get(CfId::Nodes, LogicalValue::Bytes(&[0; 7])),
            &format!(
                "{:?}",
                CodecError::WrongKind {
                    codec: Codec::U64,
                    actual: LogicalKind::Bytes
                }
            ),
        );
        assert_codec(
            batch.blind_delete(CfId::OutAdj, LogicalValue::Bytes(&[0; 19])),
            &format!(
                "{:?}",
                CodecError::InvalidWidth {
                    codec: Codec::Fixed20,
                    expected: 20,
                    actual: 19
                }
            ),
        );
        assert_codec(
            batch.blind_put(CfId::LabelFwd, LogicalValue::U64(1), LogicalValue::U32(1)),
            &format!(
                "{:?}",
                CodecError::WrongKind {
                    codec: Codec::Utf8,
                    actual: LogicalKind::U64
                }
            ),
        );
        assert_codec(
            batch.blind_put(
                CfId::IndexNextGeneration,
                LogicalValue::U32(1),
                LogicalValue::U32(2),
            ),
            &unsupported_text(CfId::IndexNextGeneration),
        );
    }

    #[test]
    fn batch_priors_see_committed_and_pending_rows() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        commit_puts(
            &owner,
            &[(
                CfId::Nodes,
                Owned::U64(1),
                Owned::Bytes(b"committed".to_vec()),
            )],
        );
        let session = owner.begin_write().unwrap();
        let mut batch = session.mutation_batch().unwrap();
        let key = LogicalValue::U64(1);
        let put = |batch: &mut RocksMutationBatch<'_>, value: &'static [u8]| {
            batch
                .put_with_prior(CfId::Nodes, key, LogicalValue::Bytes(value))
                .unwrap()
                .map(|guard| guard.as_bytes().to_vec())
        };
        assert_eq!(put(&mut batch, b"pending"), Some(b"committed".to_vec()));
        assert_eq!(put(&mut batch, b"again"), Some(b"pending".to_vec()));
        assert_eq!(
            batch
                .delete_with_prior(CfId::Nodes, key)
                .unwrap()
                .map(|guard| guard.as_bytes().to_vec()),
            Some(b"again".to_vec())
        );
        assert_eq!(put(&mut batch, b"last"), None);
        drop(batch);
        drop(session);
        assert_eq!(
            raw_get(&owner.inner, CfId::Nodes, &1u64.to_be_bytes()),
            Some(b"committed".to_vec())
        );
    }

    #[test]
    fn batch_and_session_share_one_pending_view() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        session
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(1),
                LogicalValue::Bytes(b"session"),
            )
            .unwrap();
        {
            let mut batch = session.mutation_batch().unwrap();
            assert_eq!(
                batch
                    .point_get(CfId::Nodes, LogicalValue::U64(1))
                    .unwrap()
                    .unwrap()
                    .as_bytes(),
                b"session"
            );
            batch
                .blind_put(
                    CfId::Nodes,
                    LogicalValue::U64(2),
                    LogicalValue::Bytes(b"batch"),
                )
                .unwrap();
        }
        assert_eq!(
            session
                .point_get(CfId::Nodes, LogicalValue::U64(2))
                .unwrap()
                .unwrap()
                .as_bytes(),
            b"batch"
        );
        assert_eq!(session.commit().unwrap(), 1);
        assert_eq!(
            raw_get(&owner.inner, CfId::Nodes, &2u64.to_be_bytes()),
            Some(b"batch".to_vec())
        );
    }

    #[test]
    fn a_batch_writes_all_eighteen_families_that_a_reader_then_sees() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let session = owner.begin_write().unwrap();
        let batch = session.mutation_batch().unwrap();
        for sample in samples()
            .iter()
            .filter(|sample| BATCH_FAMILIES.contains(&sample.family))
        {
            let guard = batch
                .point_get(sample.family, sample.key.logical())
                .unwrap()
                .unwrap();
            assert_eq!(guard.as_bytes(), sample.raw_value, "{:?}", sample.family);
        }
    }
}
