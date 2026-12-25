//! The product code of a refused write, apart from the code of the failure that led to it.

use grax_core::ErrorCode;
use grax_storage::{CommitOutcome, MaintenanceProgress, StorageError};

fn causes() -> [(StorageError, ErrorCode); 5] {
    [
        (StorageError::NoSpace, ErrorCode::IoError),
        (StorageError::BackgroundFailure("flush"), ErrorCode::IoError),
        (StorageError::WriteStopped, ErrorCode::IoError),
        (
            StorageError::Corrupt("planted".to_owned()),
            ErrorCode::Corruption,
        ),
        (
            StorageError::CommitSequenceExhausted,
            ErrorCode::CapacityError,
        ),
    ]
}

fn refused(cause: StorageError) -> StorageError {
    StorageError::WriteRefused {
        cause: Box::new(cause),
    }
}

fn partial(cause: StorageError) -> StorageError {
    StorageError::PartialCompletion {
        done: MaintenanceProgress::Pruned(1),
        outcome: CommitOutcome::Definite,
        cause: Box::new(cause),
    }
}

#[test]
fn only_a_bare_refusal_is_reported_as_unavailable() {
    for (cause, own) in causes() {
        assert_eq!(cause.code(), own, "the failure itself: {cause:?}");
        assert_eq!(
            refused(cause.clone()).code(),
            ErrorCode::StorageUnavailable,
            "refused after {cause:?}"
        );
        // Some of the call's work may be stored, so it cannot say that nothing was applied.
        assert_eq!(partial(cause.clone()).code(), own, "partial: {cause:?}");
        assert_eq!(
            partial(refused(cause.clone())).code(),
            own,
            "partial, then refused: {cause:?}"
        );
    }
}
