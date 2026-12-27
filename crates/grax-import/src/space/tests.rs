//! The needs of the steps, against figures worked out by hand.

use std::cell::RefCell;
use std::io;
use std::path::Path;

use super::*;
use crate::sort::BLOCK_BYTES;

/// What the step `ask` asks about is expected to write, on the one volume there is.
fn need(ask: impl Fn(&Room<'_>) -> Result<(), LoadError>) -> u64 {
    let told = RefCell::new(Vec::new());
    let folder = std::env::temp_dir();
    let free = |_: &Path| Ok(u64::MAX);
    let tell = |room: &StepRoom| told.borrow_mut().push(room.clone());
    let room = Room {
        tables: &folder,
        sorts: &folder,
        free: &free,
        tell: &tell,
        required: true,
    };
    ask(&room).unwrap();
    told.into_inner()[0].volumes[0].need
}

fn plan(writers: usize, record: usize) -> SortPlan {
    SortPlan {
        name: "sort",
        writers,
        writer_bytes: 1 << 20,
        max_record: record,
        block_bytes: BLOCK_BYTES,
    }
}

// A writer of 1 MiB has 851,968 bytes for records beside its block and its index, which are
// 19,362 records of 28 bytes and their 16-byte entries, and one merge reads 6 runs.

#[test]
fn a_small_graph_needs_what_its_records_come_to() {
    let [out, pairs] = [plan(1, 28), plan(1, 28)];
    // Ten nodes, 100 relationships of two types, three of them loops.
    let counts = Counts {
        nodes: 10,
        types: 2,
        edges: 100,
        loops: 3,
    };
    // 2 ends of 12 bytes and a byte beside them, a relationship.
    let joins = need(|room| room.joins(100, 1200, &plan(1, 1205)));
    assert_eq!(joins, 2500);
    // 60 of 100 bytes of the label rows and of twice the index rows.
    let indexes = need(|room| room.indexes(60, 500, 250));
    assert_eq!(indexes, 600);
    // Two sorts of 32 bytes a record, and tables of 60% of the segments.
    let edges = need(|room| room.edges(60, 100, 4000, &[out, out]));
    assert_eq!(edges, 2 * 3200 + 2400);
    // The pair sort, and tables of the adjacencies with 40 degree rows and 3 loop rows.
    let adjacencies = need(|room| room.adjacencies(60, 6400, counts, &pairs));
    assert_eq!(adjacencies, 3200 + (6400 + 43 * 21) * 60 / 100);
    // A row for each relationship.
    assert_eq!(need(|room| room.pairs(60, 3200)), 1920);
    assert_eq!(need(|room| room.publish()), 64 << 20);
}

#[test]
fn a_sort_that_is_merged_is_counted_twice_and_each_of_two_is() {
    // 130,000 records are 7 runs of one writer, one more than a merge reads; 116,172 are 6.
    let one = plan(1, 28);
    assert!(one.merges(116_173, 28) && !one.merges(116_172, 28));
    let edges = need(|room| room.edges(60, 130_000, 0, &[one, one]));
    assert_eq!(edges, 4 * 130_000 * 32);
    let counts = Counts {
        nodes: 0,
        types: 0,
        edges: 130_000,
        loops: 0,
    };
    let adjacencies = need(|room| room.adjacencies(60, 0, counts, &one));
    assert_eq!(adjacencies, 2 * 130_000 * 32);
    // Two writers, fed unevenly, can make a run more than their records fill: 3 runs' worth
    // and a little for one, the rest for the other.
    let two = plan(2, 28);
    assert!(two.merges(6 * 19_362, 28) && !two.merges(5 * 19_362 + 1, 28));
    // 8 writers have at least a run each, which is more than a merge of theirs reads.
    assert!(plan(8, 28).merges(8, 28));
    // 2,600,000 bytes of ends in records of 1,200 are 2,167: 685 to a run, so 4 runs; with
    // records of 100 bytes, 26,000 of them at 7,342 to a run, again 4; ten times as many, 30.
    let ends = plan(1, 1205);
    assert_eq!(need(|room| room.joins(108_334, 1200, &ends)), 25 * 108_334);
    assert_eq!(
        need(|room| room.joins(1_083_340, 1200, &ends)),
        2 * 25 * 1_083_340
    );
}

#[test]
fn a_step_on_a_full_volume_is_refused_with_its_figures() {
    let folder = std::env::temp_dir();
    let free = |_: &Path| -> io::Result<u64> { Ok(1919) };
    let room = Room {
        tables: &folder,
        sorts: &folder,
        free: &free,
        tell: &|_| {},
        required: true,
    };
    let error = room.pairs(60, 3200).unwrap_err();
    let LoadError::NoRoom { need, free, .. } = error else {
        panic!("{error}");
    };
    assert_eq!((need, free), (1920, 1919));
}
