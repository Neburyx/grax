//! An engine corruption report on any reader must be recorded on the owner it was opened from.

use std::sync::Arc;

use super::{fixtures::damaged_nodes_store, scratch::ScratchDir, RocksDatabaseOwner};
use crate::{
    kv::{
        batch::MutationBatch,
        codec::LogicalValue,
        family::CfId,
        latch::WriteLatch,
        owner::DatabaseOwner,
        point::PointRead,
        traversal::{
            BorrowingCursor, BorrowingTraversal, OwnedTraversal, SnapshotTraversal, TraversalBounds,
        },
        write::WriteSession,
    },
    StorageError,
};

fn key() -> LogicalValue<'static> {
    LogicalValue::U64(1)
}

fn assert_admits(latch: &WriteLatch) {
    assert!(latch.admit_write().is_ok());
}

fn assert_failed(latch: &WriteLatch) {
    let refusal = latch.admit_write();
    assert!(
        matches!(&refusal, Err(StorageError::WriteRefused { cause })
            if matches!(**cause, StorageError::Corrupt(_))),
        "{refusal:?}"
    );
}

/// Runs `read` on a freshly damaged store: it must report the corruption and leave the store
/// refusing writes.
fn assert_latches(read: impl FnOnce(&RocksDatabaseOwner) -> Result<(), StorageError>) {
    let dir = ScratchDir::new();
    let owner = damaged_nodes_store(&dir);
    assert_admits(&owner.latch);
    let result = read(&owner);
    assert!(
        matches!(result, Err(StorageError::Corrupt(_))),
        "{result:?}"
    );
    assert_failed(&owner.latch);
}

#[test]
fn a_corrupt_block_met_by_a_snapshot_read_is_recorded() {
    assert_latches(|owner| owner.begin_read()?.point_get(CfId::Nodes, key()).map(drop));
    assert_latches(|owner| {
        owner
            .begin_read()?
            .inspect_point(CfId::Nodes, key(), |_| Ok(()))
    });
    assert_latches(|owner| owner.begin_read()?.entry_count(CfId::Nodes).map(drop));
    assert_latches(|owner| {
        let snapshot = owner.begin_read()?;
        let mut cursor = snapshot.traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)?;
        cursor.next_entry().map(drop)
    });
}

#[test]
fn a_corrupt_block_met_by_a_write_session_read_is_recorded() {
    assert_latches(|owner| owner.begin_write()?.point_get(CfId::Nodes, key()).map(drop));
    assert_latches(|owner| {
        owner
            .begin_write()?
            .local_read()
            .point_get(CfId::Nodes, key())
            .map(drop)
    });
    assert_latches(|owner| {
        owner
            .begin_write()?
            .local_read()
            .inspect_point(CfId::Nodes, key(), |_| Ok(()))
    });
    assert_latches(|owner| {
        let session = owner.begin_write()?;
        let read = session.local_read();
        let mut cursor = read.borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)?;
        cursor.next_entry().map(drop)
    });
    assert_latches(|owner| {
        let session = owner.begin_write()?;
        let batch = session.mutation_batch()?;
        batch.point_get(CfId::Nodes, key()).map(drop)
    });
    assert_latches(|owner| {
        let session = owner.begin_write()?;
        let mut batch = session.mutation_batch()?;
        let value = LogicalValue::Bytes(b"next");
        batch.put_with_prior(CfId::Nodes, key(), value).map(drop)
    });
    assert_latches(|owner| {
        let session = owner.begin_write()?;
        let mut batch = session.mutation_batch()?;
        batch.delete_with_prior(CfId::Nodes, key()).map(drop)
    });
    assert_latches(|owner| {
        let session = owner.begin_write()?;
        let batch = session.mutation_batch()?;
        let mut cursor = batch.traverse(CfId::Nodes, TraversalBounds::UNBOUNDED)?;
        cursor.next_entry().map(drop)
    });
}

#[test]
fn a_reader_that_outlives_its_owner_still_records_on_the_owners_latch() {
    let dir = ScratchDir::new();
    let owner = damaged_nodes_store(&dir);
    let latch = Arc::clone(&owner.latch);
    let snapshot = owner.begin_read().unwrap();
    drop(owner);
    assert_admits(&latch);
    assert!(matches!(
        snapshot.point_get(CfId::Nodes, key()),
        Err(StorageError::Corrupt(_))
    ));
    assert_failed(&latch);
}
