//! The engine's iterate bound: what a bounded cursor's own iterator yields, and what it walks.

use std::ops::Bound;

use rocksdb::{
    perf::{set_perf_stats, PerfStatsLevel},
    PerfContext, PerfMetric,
};

use crate::kv::{
    batch::MutationBatch,
    codec::LogicalValue,
    family::CfId,
    owner::DatabaseOwner,
    traversal::{
        BorrowingCursor, BorrowingTraversal, SnapshotTraversal, TraversalBound, TraversalBounds,
    },
    write::WriteSession,
};

use super::super::{
    batch::RocksMutationBatch,
    column_family_name, deleted_entries_skipped,
    fixtures::{collect_owned, commit_puts, fresh_owner, Owned},
    scratch::ScratchDir,
    RocksDatabaseOwner,
};
use super::{RocksBorrowingTraversal, Scan};

const FAMILY: CfId = CfId::PropIndex;

fn bounds<'a>(end: Bound<&'a [u8]>) -> TraversalBounds<'a> {
    TraversalBounds {
        start: TraversalBound::Unbounded,
        end: match end {
            Bound::Included(key) => TraversalBound::Included(LogicalValue::Bytes(key)),
            Bound::Excluded(key) => TraversalBound::Excluded(LogicalValue::Bytes(key)),
            Bound::Unbounded => TraversalBound::Unbounded,
        },
    }
}

fn rows_of(keys: &[Vec<u8>]) -> Vec<(Vec<u8>, Vec<u8>)> {
    keys.iter().map(|key| (key.clone(), Vec::new())).collect()
}

fn put_committed(owner: &RocksDatabaseOwner, keys: &[Vec<u8>]) {
    let rows: Vec<_> = keys
        .iter()
        .map(|key| (FAMILY, Owned::Bytes(key.clone()), Owned::Unit))
        .collect();
    commit_puts(owner, &rows);
}

/// Everything the cursor's engine iterator yields, without `Scan`.
fn engine_keys(cursor: &mut RocksBorrowingTraversal<'_>) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    cursor.iter.seek_to_first();
    while let Some(key) = cursor.iter.key() {
        keys.push(key.to_vec());
        cursor.iter.next();
    }
    cursor.iter.status().unwrap();
    keys
}

fn cursor_keys(cursor: &mut impl BorrowingCursor) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    while let Some(entry) = cursor.next_entry().unwrap() {
        keys.push(entry.key().to_vec());
    }
    keys
}

fn assert_engine_honours_every_end(batch: &RocksMutationBatch<'_>, live: &[Vec<u8>]) {
    let ff = [0xff_u8; 4];
    let ends: [&[u8]; 12] = [
        b"", b"a", b"b", b"c", b"c\0", b"d", b"e", b"f", b"g", b"h", &ff, &[0xff; 6],
    ];
    let mut cases = vec![Bound::Unbounded];
    for end in ends {
        cases.extend([Bound::Included(end), Bound::Excluded(end)]);
    }
    for end in cases {
        let expected: Vec<Vec<u8>> = live
            .iter()
            .filter(|key| match end {
                Bound::Included(high) => key.as_slice() <= high,
                Bound::Excluded(high) => key.as_slice() < high,
                Bound::Unbounded => true,
            })
            .cloned()
            .collect();
        // The cursor has no end check of its own, so this fails if the bound is not set.
        let mut cursor = batch.traverse(FAMILY, bounds(end)).unwrap();
        assert_eq!(cursor_keys(&mut cursor), expected, "{end:?}");
        let mut cursor = batch.traverse(FAMILY, bounds(end)).unwrap();
        assert_eq!(engine_keys(&mut cursor), expected, "{end:?}");
    }
}

#[test]
fn the_engine_bound_holds_over_pending_and_committed_writes() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let key = |bytes: &[u8]| bytes.to_vec();
    // "a", "c", "e" stay committed; "b" and "f" are removed by the open transaction.
    put_committed(
        &owner,
        &[key(b"a"), key(b"b"), key(b"c"), key(b"e"), key(b"f")],
    );

    let session = owner.begin_write().unwrap();
    let mut batch = session.mutation_batch().unwrap();
    for removed in [b"b", b"f"] {
        batch
            .blind_delete(FAMILY, LogicalValue::Bytes(removed))
            .unwrap();
    }
    // New pending rows, one overwrite of a committed row, and one put then removed.
    let added: [&[u8]; 7] = [
        b"c",
        b"c\0",
        b"d",
        b"g",
        &[0xff; 4],
        &[0xff, 0xff, 0xff, 0xff, 0],
        &[0xff; 5],
    ];
    for put in added.iter().chain([&&b"h"[..]]) {
        batch
            .blind_put(FAMILY, LogicalValue::Bytes(put), LogicalValue::Unit)
            .unwrap();
    }
    batch
        .blind_delete(FAMILY, LogicalValue::Bytes(b"h"))
        .unwrap();

    let mut live = vec![key(b"a"), key(b"e")];
    live.extend(added.iter().map(|bytes| bytes.to_vec()));
    live.sort();
    assert_engine_honours_every_end(&batch, &live);

    drop(batch);
    session.commit().unwrap();
    let session = owner.begin_write().unwrap();
    let batch = session.mutation_batch().unwrap();
    assert_engine_honours_every_end(&batch, &live);
    drop(batch);
    drop(session);

    // The snapshot cursor, whose iterator is built elsewhere and has no end check either.
    let snapshot = owner.begin_read().unwrap();
    for end in [&b"c"[..], &[0xff; 4]] {
        for (bound, included) in [(Bound::Included(end), true), (Bound::Excluded(end), false)] {
            let expected: Vec<_> = live
                .iter()
                .filter(|key| key.as_slice() < end || (included && key.as_slice() == end))
                .cloned()
                .collect();
            let mut cursor = snapshot.traverse(FAMILY, bounds(bound)).unwrap();
            assert_eq!(collect_owned(&mut cursor), rows_of(&expected), "{bound:?}");
        }
    }
}

#[test]
fn inverted_and_empty_ranges_yield_nothing_over_pending_writes() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    put_committed(&owner, &[b"a".to_vec(), b"c".to_vec(), b"e".to_vec()]);
    let session = owner.begin_write().unwrap();
    let mut batch = session.mutation_batch().unwrap();
    for added in [b"b", b"d"] {
        batch
            .blind_put(FAMILY, LogicalValue::Bytes(added), LogicalValue::Unit)
            .unwrap();
    }
    batch
        .blind_delete(FAMILY, LogicalValue::Bytes(b"c"))
        .unwrap();

    let ranges: [(&[u8], Bound<&[u8]>); 4] = [
        (b"d", Bound::Included(b"b")),
        (b"e", Bound::Excluded(b"a")),
        (b"b", Bound::Excluded(b"b")),
        (b"c", Bound::Included(b"c")),
    ];
    for (start, end) in ranges {
        let mut range = bounds(end);
        range.start = TraversalBound::Included(LogicalValue::Bytes(start));
        let mut cursor = batch.traverse(FAMILY, range).unwrap();
        // The engine's own iterator first, then the cursor over it.
        cursor.iter.seek(start);
        assert_eq!(cursor.iter.key(), None, "{start:?} {end:?}");
        cursor.iter.status().unwrap();
        assert_eq!(count(&mut cursor), 0, "{start:?} {end:?}");
    }
}

#[test]
fn an_end_inside_a_later_table_block_holds_through_both_cursors() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let key = |id: u64| {
        let mut key = entry("row/", id);
        key.resize(512, b'x');
        key
    };
    let stored: Vec<_> = (0..400).map(key).collect();
    put_committed(&owner, &stored);
    let handle = owner.inner.cf_handle(column_family_name(FAMILY)).unwrap();
    owner.inner.flush_cf(&handle).unwrap();
    let tables = owner
        .inner
        .property_value_cf(&handle, "rocksdb.aggregated-table-properties")
        .unwrap()
        .unwrap();
    let blocks: u64 = tables
        .split(';')
        .find_map(|field| field.trim().strip_prefix("# data blocks="))
        .unwrap()
        .parse()
        .unwrap();
    // The end below lies past the middle of the rows, so in none of the first of these.
    assert!(blocks >= 3, "{tables}");

    let end = key(250);
    // The end lies inside a block: once its block is read, the next stored key needs no other.
    let block_reads = |key: &[u8]| {
        set_perf_stats(PerfStatsLevel::EnableCount);
        let mut context = PerfContext::default();
        context.reset();
        assert!(owner.inner.get_cf(&handle, key).unwrap().is_some());
        let reads = context.metric(PerfMetric::BlockReadCount);
        set_perf_stats(PerfStatsLevel::Disable);
        reads
    };
    assert!(block_reads(&end) > 0);
    assert_eq!(block_reads(&key(251)), 0, "the end closes its block");

    let session = owner.begin_write().unwrap();
    let mut batch = session.mutation_batch().unwrap();
    let pending = [end.as_slice(), &[0]].concat();
    batch
        .blind_put(FAMILY, LogicalValue::Bytes(&pending), LogicalValue::Unit)
        .unwrap();

    let snapshot = owner.begin_read().unwrap();
    for (bound, rows) in [
        (Bound::Included(end.as_slice()), 251),
        (Bound::Excluded(end.as_slice()), 250),
    ] {
        let mut through_batch = batch.traverse(FAMILY, bounds(bound)).unwrap();
        assert_eq!(cursor_keys(&mut through_batch), stored[..rows]);
        let mut through_snapshot = snapshot.traverse(FAMILY, bounds(bound)).unwrap();
        assert_eq!(
            collect_owned(&mut through_snapshot),
            rows_of(&stored[..rows])
        );
    }
}

const REMOVED: u64 = 64;

fn entry(prefix: &str, id: u64) -> Vec<u8> {
    [prefix.as_bytes(), &id.to_be_bytes()].concat()
}

fn count(cursor: &mut impl BorrowingCursor) -> usize {
    let mut rows = 0;
    while cursor.next_entry().unwrap().is_some() {
        rows += 1;
    }
    rows
}

/// Commits `live`, then commits the removal of `REMOVED` rows under `removed`.
fn store_with_removed(dir: &ScratchDir, live: &[Vec<u8>], removed: &str) -> RocksDatabaseOwner {
    let owner = fresh_owner(dir);
    let dead: Vec<_> = (0..REMOVED).map(|id| entry(removed, id)).collect();
    put_committed(&owner, live);
    put_committed(&owner, &dead);
    let session = owner.begin_write().unwrap();
    let mut batch = session.mutation_batch().unwrap();
    for key in &dead {
        batch
            .blind_delete(FAMILY, LogicalValue::Bytes(key))
            .unwrap();
    }
    drop(batch);
    session.commit().unwrap();
    owner
}

/// Rows and removed entries walked by a scan of value `i1/v1/`, through the batch and through the
/// local read.
fn scan_first_value(owner: &RocksDatabaseOwner) -> [(usize, u64); 2] {
    let low = entry("i1/v1/", 0);
    let high = entry("i1/v1/", u64::MAX);
    let range = || TraversalBounds {
        start: TraversalBound::Included(LogicalValue::Bytes(&low)),
        end: TraversalBound::Included(LogicalValue::Bytes(&high)),
    };
    let session = owner.begin_write().unwrap();
    let batch = session.mutation_batch().unwrap();
    let through_batch =
        deleted_entries_skipped(|| count(&mut batch.traverse(FAMILY, range()).unwrap()));
    let read = session.local_read();
    let through_read =
        deleted_entries_skipped(|| count(&mut read.borrowing_traversal(FAMILY, range()).unwrap()));
    [through_batch, through_read]
}

#[test]
fn removed_entries_past_the_end_are_not_walked() {
    for past in ["i1/v2/", "i2/v1/"] {
        for rows in [0, 1] {
            let dir = ScratchDir::new();
            let mut live: Vec<_> = (0..rows).map(|id| entry("i1/v1/", id)).collect();
            // The next live key, beyond all the removed ones.
            live.push(entry("i3/v1/", 0));
            let owner = store_with_removed(&dir, &live, past);

            // The same scan over an engine iterator without a bound walks every one of them, so
            // the count below is not zero for want of anything to count.
            let low = entry("i1/v1/", 0);
            let high = entry("i1/v1/", u64::MAX);
            let handle = owner.inner.cf_handle(column_family_name(FAMILY)).unwrap();
            let unbounded = deleted_entries_skipped(|| {
                let mut iter = owner.inner.raw_iterator_cf(&handle);
                let mut scan = Scan::new(
                    FAMILY,
                    TraversalBounds {
                        start: TraversalBound::Included(LogicalValue::Bytes(&low)),
                        end: TraversalBound::Included(LogicalValue::Bytes(&high)),
                    },
                    std::sync::Arc::default(),
                )
                .unwrap();
                while scan.step(&mut iter).unwrap().is_some() {}
            })
            .1;
            assert_eq!(unbounded, REMOVED, "{past} {rows}");

            assert_eq!(
                scan_first_value(&owner),
                [(rows as usize, 0); 2],
                "{past} {rows}"
            );
        }
    }
}

/// A known gap: the bound cannot spare a scan the removed entries inside its own range. The count
/// is printed, not asserted.
#[test]
fn removed_entries_inside_one_value_are_reported() {
    let dir = ScratchDir::new();
    let live = [entry("i1/v1/", REMOVED)];
    let owner = store_with_removed(&dir, &live, "i1/v1/");
    for (rows, skipped) in scan_first_value(&owner) {
        assert_eq!(rows, 1);
        println!("removed entries walked inside one value: {skipped} of {REMOVED}");
    }
}
