//! Backend-neutral write-session terminal contract.

use crate::{CommitOutcome, StorageError};

use super::{batch::MutationBatch, codec::LogicalValue, family::CfId, point::PointRead};

pub(crate) type SelectedWriteSession<'db> = super::rocks_impl::RocksWriteSession<'db>;

/// A failed commit, and whether the step that failed can have changed the store. Anything converted
/// from a [`StorageError`] failed ahead of the engine's commit.
#[derive(Debug)]
pub(crate) struct CommitError {
    pub(crate) error: StorageError,
    pub(crate) outcome: CommitOutcome,
}

impl From<StorageError> for CommitError {
    fn from(error: StorageError) -> Self {
        Self {
            error,
            outcome: CommitOutcome::Definite,
        }
    }
}

impl CommitError {
    /// What the public commit methods return: a failure that may have left the writes durable says
    /// so and carries its cause, and any other is the cause as it is.
    pub(crate) fn into_public(self) -> StorageError {
        match self.outcome {
            CommitOutcome::Definite => self.error,
            CommitOutcome::Unknown => StorageError::CommitUnknown {
                cause: Box::new(self.error),
            },
        }
    }
}

/// Consuming terminals for one exclusively owned write session.
pub(crate) trait WriteSession: PointRead + Sized {
    type Batch<'session>: MutationBatch
    where
        Self: 'session;

    /// A neutral, transaction-local `PointRead`-only view (Phase R Slice 5 sub-slice 5d Story 7),
    /// constructed directly from this session without exposing the underlying transaction --
    /// lets a caller holding only the selected write session build a type-limited reader (e.g.
    /// `IndexJobRead`) over it, the same way `WriteTxn::local_read`'s own general-purpose
    /// `LocalRead` is already built, just reached through the session instead of a raw
    /// transaction accessor.
    type LocalRead<'session>: PointRead
    where
        Self: 'session;

    fn mutation_batch(&self) -> Result<Self::Batch<'_>, StorageError>;

    /// A narrower batch that skips opening `LabelIndex`/`StatLabelCount` and the six
    /// index-catalog/prop-index/index-job families (Phase R Slice 5 sub-slice 5b Story 2) — for
    /// callers, like ordinary edge creation, that structurally never touch any of them. Every
    /// other operation behaves identically to [`WriteSession::mutation_batch`]'s batch; attempting
    /// to touch one of the eight skipped families through this narrower batch fails closed with
    /// the same "unsupported family" classification a genuinely unsupported family already uses.
    fn mutation_batch_core_only(&self) -> Result<Self::Batch<'_>, StorageError>;

    fn local_read(&self) -> Self::LocalRead<'_>;

    fn blind_put(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError>;

    /// A single-key point deletion. Introduced in Phase R Slice 5 sub-slice 5c Story 6 for DROP
    /// INDEX's definition withdrawal (`CfId::IndexByDefinition`); sub-slice 5e Story 2 adds
    /// `CfId::IndexJobs` for terminal-history pruning's own whole-row removal. Mirrors `blind_put`'s
    /// own shape; every other family remains outside this boundary.
    fn blind_delete(&self, family: CfId, key: LogicalValue<'_>) -> Result<(), StorageError>;

    fn commit(self) -> Result<u64, CommitError>;

    fn rollback(self);
}
