//! Transaction-local reads: the point-read boundary of the local reader and its borrowing
//! traversal.

use std::{marker::PhantomData, rc::Rc, sync::Arc};

use rocksdb::AsColumnFamilyRef;

use crate::{
    kv::{
        codec::LogicalValue,
        family::CfId,
        latch::{Apart, WriteLatch},
        point::{PointRead, ValueGuard},
        traversal::TraversalBounds,
    },
    StorageError,
};

use super::{
    codec_error,
    definitions::NativeTxn,
    status::Site,
    traversal::{
        local_traversal_supported, unsupported_borrowing_family, LiveReads,
        RocksBorrowingTraversal, Scan,
    },
    RocksDatabaseOwner,
};

/// An owned copy of one stored value.
pub(crate) struct RocksValueGuard(pub(super) Vec<u8>);

impl ValueGuard for RocksValueGuard {
    fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// One stored value as seen by `txn`, its own pending writes included.
pub(super) fn read_guard(
    latch: &WriteLatch,
    txn: &NativeTxn<'_>,
    handle: &impl AsColumnFamilyRef,
    key: &[u8],
) -> Result<Option<RocksValueGuard>, StorageError> {
    latch.forced_read()?;
    Ok(txn
        .get_cf(handle, key)
        .map_err(|error| latch.engine_status(&error, Site::Read))?
        .map(RocksValueGuard))
}

/// The families a local read can point-read: every family except the four adjacency and index
/// families a batch reads and the pair index.
fn local_point_supported(family: CfId) -> bool {
    !matches!(
        family,
        CfId::OutAdj | CfId::InAdj | CfId::OutPair | CfId::LabelIndex | CfId::PropIndex
    )
}

/// Borrowing read access to one live write transaction. Kept off other threads even though the
/// native transaction is `Send`: the contract is transaction-local use.
pub(crate) struct RocksLocalRead<'txn> {
    owner: &'txn RocksDatabaseOwner,
    txn: &'txn NativeTxn<'txn>,
    live: &'txn LiveReads,
    _not_send: PhantomData<Rc<()>>,
}

impl<'txn> RocksLocalRead<'txn> {
    pub(super) fn new(
        owner: &'txn RocksDatabaseOwner,
        txn: &'txn NativeTxn<'txn>,
        live: &'txn LiveReads,
    ) -> Self {
        Self {
            owner,
            txn,
            live,
            _not_send: PhantomData,
        }
    }

    pub(crate) fn borrowing_traversal(
        &self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<RocksBorrowingTraversal<'_>, StorageError> {
        if !local_traversal_supported(family) {
            return Err(unsupported_borrowing_family(family));
        }
        let handle = self.owner.family_handle(family)?;
        let scan = Scan::new(
            family,
            bounds,
            Arc::new(Apart(Arc::clone(&self.owner.latch))),
        )?;
        Ok(RocksBorrowingTraversal::open(
            self.txn, self.live, &handle, scan,
        ))
    }
}

impl PointRead for RocksLocalRead<'_> {
    type Guard = RocksValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(family)?;
        self.inspect_point(family, key, |value| {
            Ok(value.map(|bytes| RocksValueGuard(bytes.to_vec())))
        })
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        #[cfg(test)]
        crate::kv::read_fault::check(family)?;
        let key = family.descriptor().key.encode(key).map_err(codec_error)?;
        if !local_point_supported(family) {
            return Err(StorageError::Codec(format!(
                "local read family {family:?} is outside the explicit point-read boundary"
            )));
        }
        self.owner.latch.forced_read()?;
        let handle = self.owner.family_handle(family)?;
        let _live = self.live.enter();
        let value = self
            .txn
            .get_pinned_cf(&handle, key.as_bytes())
            .map_err(|error| self.owner.latch.engine_status(&error, Site::Read))?;
        inspect(value.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        fixtures::{
            assert_codec, expect_err, fresh_owner, samples, write_all_samples,
            LOCAL_POINT_UNSUPPORTED,
        },
        scratch::ScratchDir,
    };
    use super::*;
    use crate::kv::owner::DatabaseOwner;
    use crate::kv::write::WriteSession;

    #[test]
    fn local_read_point_reads_cover_exactly_twenty_families() {
        assert_eq!(CfId::ALL.len() - LOCAL_POINT_UNSUPPORTED.len(), 20);
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);

        let session = owner.begin_write().unwrap();
        let read = session.local_read();
        for sample in samples() {
            let miss = read.inspect_point(sample.family, sample.key.logical(), |value| {
                Ok(value.is_none())
            });
            if LOCAL_POINT_UNSUPPORTED.contains(&sample.family) {
                assert_codec(
                    miss,
                    &format!(
                        "local read family {:?} is outside the explicit point-read boundary",
                        sample.family
                    ),
                );
            } else {
                assert!(miss.unwrap(), "{:?}", sample.family);
            }
        }
        session.rollback();

        write_all_samples(&owner);
        let session = owner.begin_write().unwrap();
        let read = session.local_read();
        for sample in samples() {
            let hit = read.point_get(sample.family, sample.key.logical());
            if LOCAL_POINT_UNSUPPORTED.contains(&sample.family) {
                assert!(matches!(hit, Err(StorageError::Codec(_))));
            } else {
                assert_eq!(
                    hit.unwrap().unwrap().as_bytes(),
                    sample.raw_value,
                    "{:?}",
                    sample.family
                );
            }
        }
    }

    #[test]
    fn inspect_point_passes_through_the_callers_error_and_the_codec_error_first() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let session = owner.begin_write().unwrap();
        let read = session.local_read();
        let error = expect_err(read.inspect_point(
            CfId::Nodes,
            LogicalValue::U64(1),
            |_| -> Result<(), StorageError> { Err(StorageError::Io("from the caller".into())) },
        ));
        assert!(matches!(error, StorageError::Io(text) if text == "from the caller"));
        assert!(matches!(
            read.point_get(CfId::OutAdj, LogicalValue::U64(1)),
            Err(StorageError::Codec(text)) if text.starts_with("WrongKind")
        ));
    }
}
