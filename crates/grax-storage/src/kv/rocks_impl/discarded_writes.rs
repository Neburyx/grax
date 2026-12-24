//! A write session that is dropped without a terminal call, or rolled back, leaves every stored
//! row as it was: all 25 families match the rows taken before the session began. The next session
//! reads every key of the family back through one point seam (a batch where the family has one,
//! else the local read) and, where the family has a cursor, one unbounded scan (the batch scan,
//! else the local cursor). The other seams per family belong to the overlay matrix. Pending writes
//! come from the same per-family key sets and writers as the overlay matrix, and are checked
//! against its model before they are discarded.

use super::{
    fixtures::{
        commit_changes, fresh_owner, raw_rows, Owned, BATCH_FAMILIES, BATCH_TRAVERSAL,
        LOCAL_TRAVERSAL,
    },
    pending_view::{
        apply, collect, keys, model, ops, present, sets, value, writers, Entries, STORED,
    },
    scratch::ScratchDir,
    write::RocksWriteSession,
    RocksDatabaseOwner,
};
use crate::kv::{
    family::CfId,
    owner::DatabaseOwner,
    point::PointRead,
    traversal::{BorrowingTraversal, TraversalBounds},
    write::WriteSession,
};

fn all_rows(owner: &RocksDatabaseOwner) -> Vec<Entries> {
    CfId::ALL
        .iter()
        .map(|&family| raw_rows(&owner.inner, family))
        .collect()
}

/// The point read each family supports: a batch where there is one, else the local read.
fn point(session: &RocksWriteSession<'_>, family: CfId, key: &Owned) -> Option<Vec<u8>> {
    if BATCH_FAMILIES.contains(&family) {
        let batch = session.mutation_batch().unwrap();
        return present(batch.point_get(family, key.logical()).unwrap());
    }
    session
        .local_read()
        .inspect_point(family, key.logical(), |value| Ok(value.map(<[u8]>::to_vec)))
        .unwrap()
}

/// Every row of the family through its unbounded scan, or `None` when it has no cursor.
fn scan(session: &RocksWriteSession<'_>, family: CfId) -> Option<Entries> {
    if BATCH_TRAVERSAL.contains(&family) {
        let batch = session.mutation_batch().unwrap();
        let mut cursor = batch.traverse(family, TraversalBounds::UNBOUNDED).unwrap();
        return Some(collect(&mut cursor));
    }
    LOCAL_TRAVERSAL.contains(&family).then(|| {
        let read = session.local_read();
        let mut cursor = read
            .borrowing_traversal(family, TraversalBounds::UNBOUNDED)
            .unwrap();
        collect(&mut cursor)
    })
}

fn discards(rolled_back: bool) {
    for family in CfId::ALL {
        for writer in writers(family) {
            for set in 0..sets(family) {
                let dir = ScratchDir::new();
                let owner = fresh_owner(&dir);
                let keys = keys(family, set);
                let stored: Vec<_> = STORED
                    .iter()
                    .map(|&at| (family, keys[at].clone(), value(family, 0)))
                    .collect();
                commit_changes(&owner, &stored, &[]);
                let baseline = all_rows(&owner);
                let persisted = model(family, &keys, &[]);

                let session = owner.begin_write().unwrap();
                let ops = ops(family, writer);
                apply(&session, writer, family, &keys, &ops);
                let pending = model(family, &keys, &ops);
                for (at, key) in keys.iter().enumerate() {
                    assert_eq!(
                        point(&session, family, key),
                        pending.get(&key.expected_bytes()).cloned(),
                        "{family:?} {writer:?}: pending state at {at}"
                    );
                }
                if rolled_back {
                    session.rollback();
                } else {
                    drop(session);
                }
                assert_eq!(
                    all_rows(&owner),
                    baseline,
                    "{family:?} {writer:?}: stored rows"
                );

                let next = owner.begin_write().unwrap();
                for (at, key) in keys.iter().enumerate() {
                    assert_eq!(
                        point(&next, family, key),
                        persisted.get(&key.expected_bytes()).cloned(),
                        "{family:?} {writer:?}: point read at {at}"
                    );
                }
                if let Some(rows) = scan(&next, family) {
                    let expected: Entries = persisted.into_iter().collect();
                    assert_eq!(rows, expected, "{family:?} {writer:?}: scan");
                }
                next.rollback();
            }
        }
    }
}

#[test]
fn dropping_a_write_session_discards_its_pending_rows() {
    discards(false);
}

#[test]
fn rolling_back_a_write_session_discards_its_pending_rows() {
    discards(true);
}
