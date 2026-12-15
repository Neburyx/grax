//! Backend-neutral borrowing mutation-batch contract.

use crate::StorageError;

use super::{codec::LogicalValue, family::CfId, point::PointRead, traversal::BorrowingTraversal};

/// Compile-time-selected borrowing mutation batch.
#[cfg(feature = "backend-redb")]
pub(crate) type SelectedMutationBatch<'session> = super::redb::RedbMutationBatch<'session>;
#[cfg(all(feature = "backend-rocksdb", not(feature = "backend-redb")))]
pub(crate) type SelectedMutationBatch<'session> = super::rocks_impl::RocksMutationBatch<'session>;

/// Point reads and mutations over table handles borrowed from one live write session.
pub(crate) trait MutationBatch: PointRead + BorrowingTraversal + Sized {
    fn blind_put(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError>;

    fn blind_delete(&mut self, family: CfId, key: LogicalValue<'_>) -> Result<(), StorageError>;

    fn put_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError>;

    fn delete_with_prior(
        &mut self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError>;
}
