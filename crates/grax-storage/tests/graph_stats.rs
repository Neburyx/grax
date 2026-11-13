//! P4 slice 8 gate: the explicit-product graph-stats accessor (`plan/4/phase-4-slices.md` slice 8).
//! The property this slice exists for is snapshot isolation across *multiple* stat reads within
//! one held view — `Database::label_cardinality`/etc.'s own pre-existing "parity" is already
//! re-proven every run by `oracle_stats.rs`/`db.rs`'s own stats tests continuing to pass unchanged
//! (they now exercise the refactored, product-delegating bodies without a single assertion
//! having to change) — no need to duplicate that coverage here.

use grax_core::{LabelId, PropMap, RelTypeId};
use grax_storage::{Database, GraphStats, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn two_stat_reads_on_one_view_never_straddle_a_concurrent_commit() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("straddle").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    // One view, held across both reads -- this is the whole point: unlike calling
    // `db.label_cardinality` twice (each call mints its own fresh snapshot), a `StoreGraphStats`
    // scoped to one already-open snapshot product must not see a commit that lands after it was
    // opened.
    let view = owned.retain(|db| db.snapshot_read().unwrap());
    {
        let stats = StoreGraphStats::new(view.get());
        let before = stats.label_cardinality(LabelId(1)).unwrap();
        assert_eq!(before, 1);

        // A concurrent writer commits a second matching node.
        db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

        // Same held view, read again: must be frozen at the pre-commit value.
        let after = stats.label_cardinality(LabelId(1)).unwrap();
        assert_eq!(
            after, before,
            "a stat read through a held snapshot must not observe a commit that happened after \
             the view was opened"
        );

        // Sanity: a *fresh* Database-level call (a new view under the hood) does see the update --
        // confirms the isolation above is really about which snapshot is read, not that writes are
        // somehow invisible altogether.
        let fresh = db.label_cardinality(LabelId(1)).unwrap();
        assert_eq!(fresh, before + 1);
    }

    drop(view);
    owned.close().unwrap();
}

#[test]
fn avg_degree_no_longer_straddles_its_own_two_internal_reads() {
    // The bug this slice fixes: `Database::avg_degree` used to call `node_count()` and
    // `edge_count()`/`reltype_count()` as two *independent* fresh-snapshot reads -- a commit
    // landing between them could divide numbers that never coexisted in any single snapshot. Now
    // both go through one snapshot product. This test can't directly observe the intermediate state (the
    // race window is gone), but it locks in that a `StoreGraphStats` reading through one held view
    // produces the exact same value `Database::avg_degree` does for the same committed state --
    // continued parity with the pre-refactor semantics, from the *new* access path.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("avg-degree-parity").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    let b = db.create_node(vec![], PropMap::new()).unwrap();
    let c = db.create_node(vec![], PropMap::new()).unwrap();
    db.create_edge(a, b, RelTypeId(7), PropMap::new()).unwrap();
    db.create_edge(b, c, RelTypeId(7), PropMap::new()).unwrap();
    db.create_edge(a, c, RelTypeId(9), PropMap::new()).unwrap();

    let view = owned.retain(|db| db.snapshot_read().unwrap());
    {
        let stats = StoreGraphStats::new(view.get());

        assert_eq!(
            stats.avg_degree(None).unwrap(),
            db.avg_degree(None).unwrap()
        );
        assert_eq!(
            stats.avg_degree(Some(RelTypeId(7))).unwrap(),
            db.avg_degree(Some(RelTypeId(7))).unwrap()
        );
        assert!((stats.avg_degree(None).unwrap() - 1.0).abs() < 1e-9); // 3 edges / 3 nodes
        assert_eq!(stats.reltype_count(RelTypeId(7)).unwrap(), 2);
        assert_eq!(stats.reltype_count(RelTypeId(9)).unwrap(), 1);
        assert_eq!(stats.label_cardinality(LabelId(1)).unwrap(), 0); // no node has this label
        assert_eq!(stats.node_count().unwrap(), 3);
        assert_eq!(stats.node_count().unwrap(), db.node_count().unwrap());
    }

    drop(view);
    owned.close().unwrap();
}

#[test]
fn avg_degree_zero_nodes_is_zero_through_the_new_path_too() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("avg-degree-empty").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let view = owned.retain(|db| db.snapshot_read().unwrap());
    {
        let stats = StoreGraphStats::new(view.get());
        assert_eq!(stats.avg_degree(None).unwrap(), 0.0);
    }
    drop(view);
    owned.close().unwrap();
}

#[test]
fn max_degree_upper_bound_through_the_new_path_matches_database_level() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("maxdeg-parity").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let hub = db.create_node(vec![], PropMap::new()).unwrap();
    for _ in 0..5 {
        let leaf = db.create_node(vec![], PropMap::new()).unwrap();
        db.create_edge(hub, leaf, RelTypeId(0), PropMap::new())
            .unwrap();
    }

    let view = owned.retain(|db| db.snapshot_read().unwrap());
    {
        let stats = StoreGraphStats::new(view.get());
        assert_eq!(
            stats.max_degree_upper_bound().unwrap(),
            db.max_degree_upper_bound().unwrap()
        );
        assert!(stats.max_degree_upper_bound().unwrap() >= 5);
    }

    drop(view);
    owned.close().unwrap();
}

#[test]
fn stats_read_through_the_write_view_see_this_txns_own_uncommitted_writes() {
    // `LocalRead` is the transaction-local product (ADR-065, read-your-own-writes); a test that
    // only ever calls `db.snapshot_read()` never exercises it.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("write-view").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let w = db.begin_write().unwrap();
    // Not yet committed -- only visible through this same txn's own write-view.
    w.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    let a = w.create_node(vec![], PropMap::new()).unwrap();
    let b = w.create_node(vec![], PropMap::new()).unwrap();
    w.create_edge(a, b, RelTypeId(3), PropMap::new()).unwrap();

    {
        let view = w.local_read();
        let stats = StoreGraphStats::new(&view);
        assert_eq!(
            stats.label_cardinality(LabelId(1)).unwrap(),
            2,
            "the write-view stat read must see this txn's own uncommitted second node"
        );
        assert_eq!(stats.reltype_count(RelTypeId(3)).unwrap(), 1);
        // 4 live nodes visible through this write-view (1 pre-existing committed + 3 created in this
        // txn: the second labeled node, `a`, `b`) and 1 edge.
        assert!((stats.avg_degree(None).unwrap() - 0.25).abs() < 1e-9);
        // `max_degree_upper_bound` is a BOUND, never an exact value (see the product contract and
        // `prop_oracle.rs`'s `>=` assertion), so this asserts the two properties that actually matter
        // here rather than an exact number: the write-view's bound is (a) still sound for the true max
        // degree this txn has created (node `a` has total degree 1), and (b) strictly greater than the
        // committed view's, which cannot see the uncommitted edge at all -- which is the
        // read-your-own-writes behavior this test exists to prove.
        let write_view_bound = stats.max_degree_upper_bound().unwrap();
        let committed_bound = db.max_degree_upper_bound().unwrap();
        assert!(
            write_view_bound >= 1,
            "write-view bound {write_view_bound} must cover the uncommitted edge's degree of 1"
        );
        assert!(
            write_view_bound > committed_bound,
            "the write-view bound ({write_view_bound}) must reflect this txn's own uncommitted edge, \
             which the committed view ({committed_bound}) cannot see"
        );
    }

    // A separate, already-open auto-commit read (opened before this write committed) must NOT
    // see the uncommitted rows -- the write-view's visibility is specific to this one txn.
    let outside = db.label_cardinality(LabelId(1)).unwrap();
    assert_eq!(outside, 1);

    w.commit().unwrap();
    assert_eq!(db.label_cardinality(LabelId(1)).unwrap(), 2);

    drop(borrowed);
    owned.close().unwrap();
}
