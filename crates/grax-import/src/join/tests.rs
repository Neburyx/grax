use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use super::*;
use crate::{GroupKind, Options, Piece, Source};

/// Sorted records from a list, or made one by one.
struct Sorted<I> {
    records: I,
    current: (Vec<u8>, [u8; 8]),
}

impl<I: Iterator<Item = (Vec<u8>, [u8; 8])>> Records for Sorted<I> {
    fn next(&mut self) -> Result<Option<Record<'_>>, SinkError> {
        let Some(record) = self.records.next() else {
            return Ok(None);
        };
        self.current = record;
        Ok(Some((&self.current.0, &self.current.1)))
    }
}

fn record(space: u32, id: &str, payload: u64) -> (Vec<u8>, [u8; 8]) {
    let mut key = Vec::new();
    id_key(SpaceId(space), id, &mut key);
    (key, id_payload(payload))
}

fn sorted(records: &[(u32, &str, u64)]) -> Sorted<std::vec::IntoIter<(Vec<u8>, [u8; 8])>> {
    let mut records: Vec<_> = records.iter().map(|&(s, id, p)| record(s, id, p)).collect();
    records.sort_unstable();
    Sorted {
        records: records.into_iter(),
        current: Default::default(),
    }
}

#[derive(Default)]
struct Files(Kept);

type Kept = BTreeMap<(Side, u64), Vec<Vec<u8>>>;

impl EndsOut for Files {
    fn append(&mut self, side: Side, range: u64, chunk: &[u8]) -> Result<(), SinkError> {
        self.0
            .entry((side, range))
            .or_default()
            .push(chunk.to_vec());
        Ok(())
    }

    fn missing(&mut self, _: u64, _: Side, _: &[u8]) -> Result<(), SinkError> {
        unreachable!("no end is left out here")
    }
}

impl EndsIn for Files {
    fn read(
        &self,
        side: Side,
        range: u64,
        chunk: &mut dyn FnMut(&[u8]) -> Result<(), SinkError>,
    ) -> Result<(), SinkError> {
        let chunks = self.0.get(&(side, range)).into_iter().flatten();
        chunks.into_iter().try_for_each(|c| chunk(c))
    }
}

/// Ranges of three edges, two entries to a chunk.
const CUT: Cut = Cut {
    edges: 20,
    edge_range: 3,
    buffer_bytes: 2 * ENTRY_BYTES,
};

type Given<'a> = &'a [(u32, &'a str, u64)];

/// Joins each range of keys on its own, as threads would, in the order given.
fn joined(ranges: &[(Given, Given, Given)]) -> (Files, Findings) {
    let mut files = Files::default();
    let mut all = Findings::new(1);
    for (nodes, starts, ends) in ranges {
        let mut found = Findings::new(1);
        for (side, given) in [(Side::Start, starts), (Side::End, ends)] {
            let mut nodes = sorted(nodes);
            let mut given = sorted(given);
            join(&mut nodes, &mut given, side, CUT, &mut files, &mut found).unwrap();
        }
        all.merge(found);
    }
    (files, all)
}

/// The places of `rows` rows of one file named `name`, under `header`.
fn places(name: &str, header: &str, rows: u64, spaces: &mut Spaces) -> Places {
    let row = if header.contains(":START_ID") {
        "a,a,R\n"
    } else {
        "a\n"
    };
    let text = format!("{header}\n{}", row.repeat(rows as usize));
    let file = (Path::new(name).into(), io::Cursor::new(text.into_bytes()));
    let kind = if header.contains(":START_ID") {
        GroupKind::Relationships { rel_type: None }
    } else {
        GroupKind::Nodes { labels: Vec::new() }
    };
    let mut source = Source::new(vec![file], kind, Options::default(), spaces).unwrap();
    let mut places = Places::default();
    let mut piece = Piece::default();
    while source.next_piece(&mut piece).unwrap() {
        places.take(0, &Arc::clone(source.header()), &piece);
    }
    places
}

fn report(findings: Findings) -> Option<(u64, Vec<String>)> {
    let mut spaces = Spaces::default();
    let nodes = places("n.csv", ":ID(P)", 20, &mut spaces);
    let edges = places("r.csv", ":START_ID(P),:END_ID(P),:TYPE", 20, &mut spaces);
    let refusals = findings.refusals(&nodes, &edges, &spaces)?;
    let first = refusals.first.iter().map(ToString::to_string).collect();
    Some((refusals.total, first))
}

#[test]
fn ends_resolve_to_their_nodes_by_range_of_edges() {
    // The same text in two spaces is two ids.
    let nodes: Given = &[(0, "a", 0), (0, "b", 1), (0, "unused", 2), (1, "a", 3)];
    let starts: Given = &[
        (0, "b", 0),
        (0, "a", 1),
        (0, "a", 2),
        (0, "a", 6),
        (1, "a", 3),
        (1, "a", 4),
        (1, "a", 5),
    ];
    let ends: Given = &[
        (0, "a", 0),
        (0, "a", 1),
        (0, "b", 2),
        (0, "b", 6),
        (1, "a", 3),
        (1, "a", 4),
        (1, "a", 5),
    ];
    let (files, findings) = joined(&[(nodes, starts, ends)]);
    assert!(report(findings).is_none());
    let cut = Cut { edges: 7, ..CUT };
    let side = |side| {
        let ranges = (0..3).map(|range| resolved(&files, side, range, cut, 4).unwrap());
        ranges.collect::<Vec<_>>().concat()
    };
    assert_eq!(side(Side::Start), [1, 0, 0, 3, 3, 3, 0]);
    assert_eq!(side(Side::End), [0, 0, 1, 3, 3, 3, 1]);
    assert!(files
        .0
        .values()
        .flatten()
        .all(|c| c.len() <= CUT.buffer_bytes));
}

#[test]
fn the_first_missing_end_in_the_files_is_reported_with_the_number_of_all() {
    let nodes: Given = &[(0, "a", 0)];
    let (_, findings) = joined(&[
        (nodes, &[(0, "y", 7), (0, "a", 0)], &[(0, "z", 4)]),
        (&[], &[(0, "x", 4), (0, "x", 9)], &[]),
    ]);
    let (total, first) = report(findings).unwrap();
    assert_eq!(total, 4);
    assert_eq!(
        first,
        ["r.csv:6: column `:START_ID(P)`: no node has the id `x` in ID space `P`"]
    );
}

#[test]
fn a_duplicate_id_is_reported_alone_also_when_no_end_reads_that_far() {
    for ends in [&[][..], &[(0, "a", 1)]] {
        let (_, findings) = joined(&[(
            &[
                (0, "q", 5),
                (0, "a", 0),
                (0, "q", 9),
                (0, "q", 2),
                (0, "z", 3),
                (0, "z", 8),
            ],
            // A missing end beside them.
            &[(0, "nobody", 0)],
            ends,
        )]);
        let (total, first) = report(findings).unwrap();
        assert_eq!(total, 3, "each later row once, whatever the sides");
        assert_eq!(
            first,
            ["n.csv:7: column `:ID(P)`: duplicate id `q` in ID space `P`; first at n.csv:4"]
        );
    }
}

#[test]
fn a_node_with_a_great_many_ends_takes_no_more_memory() {
    struct Counted(u64, usize);
    struct Shared<'a>(&'a Mutex<Counted>);
    impl EndsOut for Shared<'_> {
        fn append(&mut self, _: Side, _: u64, chunk: &[u8]) -> Result<(), SinkError> {
            let mut counted = self.0.lock().unwrap();
            counted.0 += (chunk.len() / ENTRY_BYTES) as u64;
            counted.1 = counted.1.max(chunk.len());
            Ok(())
        }
        fn missing(&mut self, _: u64, _: Side, _: &[u8]) -> Result<(), SinkError> {
            unreachable!("no end is left out here")
        }
    }
    const ENDS: u64 = 500_000;
    let counted = Mutex::new(Counted(0, 0));
    let cut = Cut {
        edges: ENDS,
        edge_range: EDGE_RANGE,
        buffer_bytes: 1 << 10,
    };
    let chunk = (cut.buffer_bytes / ENTRY_BYTES) as u64;
    let mut ends = Sorted {
        records: (0..ENDS).map(|edge| {
            // A full chunk has gone on before more is read.
            assert!(edge - counted.lock().unwrap().0 < chunk, "{edge}");
            record(0, "hub", edge)
        }),
        current: Default::default(),
    };
    let mut findings = Findings::new(1);
    let mut nodes = sorted(&[(0, "hub", 0)]);
    join(
        &mut nodes,
        &mut ends,
        Side::Start,
        cut,
        &mut Shared(&counted),
        &mut findings,
    )
    .unwrap();
    drop(ends);
    let counted = counted.into_inner().unwrap();
    assert_eq!(counted.0, ENDS);
    assert!(counted.1 <= cut.buffer_bytes);
}

#[test]
fn the_buffers_are_cut_from_the_memory_there_is() {
    // 239 ranges, as a billion edges have.
    let plan = |joins, bytes| Cut::plan(1_000_000_000, EDGE_RANGE, joins, bytes);
    for (joins, bytes) in [(1, 1 << 30), (8, 64 << 20), (16, 256 << 20)] {
        let cut = plan(joins, bytes).unwrap();
        let held = cut.buffer_bytes + size_of::<Vec<u8>>();
        assert!(239 * joins * held <= bytes, "{cut:?}");
        assert_eq!(cut.buffer_bytes % ENTRY_BYTES, 0);
        assert!((MIN_CHUNK..=MAX_CHUNK).contains(&cut.buffer_bytes));
    }
    assert_eq!(plan(1, 1 << 30).unwrap().buffer_bytes, MAX_CHUNK);
    let error = plan(8, 1 << 20).unwrap_err().to_string();
    assert!(error.contains("have 1048576"), "{error}");
    assert!(Cut::plan(0, EDGE_RANGE, 8, 1 << 20).is_ok());
    // What says where the buffers are counts too.
    assert!(plan(1, 239 * MIN_CHUNK).is_err());
    for width in [0, (1 << 32) + 1] {
        assert!(Cut::plan(1, width, 1, 1 << 30).is_err(), "{width}");
    }
    assert!(Cut::plan(1, 1 << 32, 1, 1 << 30).is_ok());
}

#[test]
fn ends_that_are_not_complete_are_refused() {
    let entry = |at: u32, node: u64| [&at.to_le_bytes()[..], &node.to_le_bytes()].concat();
    let whole = [entry(0, 0), entry(1, 1), entry(2, 0)];
    assert!(check(&whole).is_ok());
    let twice = [&whole[..], &[entry(1, 1)]].concat();
    let cases: [(&[Vec<u8>], &str); 6] = [
        (&whole[..2], "has no resolved end"),
        (&twice, "twice"),
        (&[entry(3, 0)], "of no edge"),
        (&[entry(0, 2)], "at no node"),
        (&[entry(0, 0)[..11].to_vec()], "cut short"),
        (&[], "has no resolved end"),
    ];
    for (chunks, what) in cases {
        let error = check(chunks).unwrap_err().to_string();
        assert!(error.contains(what), "{error}");
    }
}

#[test]
fn an_edge_id_the_import_does_not_have_is_refused() {
    let cut = Cut { edges: 1, ..CUT };
    for edge in [1, u64::MAX] {
        let mut files = Files::default();
        let mut findings = Findings::new(1);
        let mut nodes = sorted(&[(0, "a", 0)]);
        let mut ends = sorted(&[(0, "a", edge)]);
        let joined = join(
            &mut nodes,
            &mut ends,
            Side::End,
            cut,
            &mut files,
            &mut findings,
        );
        let error = joined.unwrap_err().to_string();
        assert!(error.contains("out of range"), "{error}");
        assert!(files.0.is_empty());
    }
}

/// The range of three edges and two nodes that `chunks` were kept for.
fn check(chunks: &[Vec<u8>]) -> Result<Vec<u64>, LoadError> {
    let mut files = Files::default();
    for chunk in chunks {
        files.append(Side::End, 0, chunk).unwrap();
    }
    resolved(&files, Side::End, 0, Cut { edges: 3, ..CUT }, 2)
}
