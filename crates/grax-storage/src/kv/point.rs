//! Backend-neutral snapshot point-read contract.

use crate::StorageError;

use super::{codec::LogicalValue, family::CfId};

/// A producer-bounded value whose bytes are consumed before the guard is released.
pub(crate) trait ValueGuard {
    fn as_bytes(&self) -> &[u8];
}

/// Typed family point reads over one snapshot producer.
pub(crate) trait PointRead {
    type Guard: ValueGuard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError>;

    /// What a point read asks before it goes to the engine, for a caller that answers one from
    /// bytes it kept. Fails only while a test forces reads to fail.
    fn check_readable(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Inspect one producer-bounded value without letting its bytes escape the producer.
    ///
    /// Backends whose ordinary guard cannot outlive a locally opened typed table may override this
    /// method and invoke `inspect` while that table and guard are still alive. The generic default
    /// retains the existing owned-guard path. `inspect` must not read a node record itself: a
    /// producer may hold a borrow of its own while it runs.
    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let value = self.point_get(family, key)?;
        inspect(value.as_ref().map(ValueGuard::as_bytes))
    }
}
