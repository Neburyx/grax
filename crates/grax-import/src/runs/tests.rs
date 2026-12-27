use std::fs;
use std::io::{self, Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use grax_core::{PropKeyId, Value};
use grax_storage::tables::k_prop_index;
use grax_storage::{order_key, BulkLoad};

use super::*;
use crate::join::{join, resolved, Cut, Findings, ENTRY_BYTES};
use crate::load::{load_nodes, load_relationships, IndexName, Work};
use crate::sort::Budget;
use crate::{GroupKind, Options, Source, Spaces};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("grax-runs-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn runs(&self) -> PathBuf {
        self.0.join("runs")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const THREADS: usize = 3;
/// Little more than the least a sort takes with blocks of the usual size.
const WRITER_BYTES: usize = 420 << 10;

fn making<'a>(folder: &'a Arc<SortFolder>, cancel: &'a CancellationToken) -> Making<'a> {
    Making {
        folder,
        writers: THREADS,
        bytes: Writers {
            ids: 0,
            labels: 0,
            index: 0,
            starts: 0,
            ends: 0,
            segments: 0,
            resolved: 0,
        }
        .map(|_| WRITER_BYTES),
        cancel,
    }
}

fn grant(sorts: usize) -> Grant {
    let bytes = sorts * THREADS * WRITER_BYTES;
    Budget::new(bytes)
        .reserve(bytes, &CancellationToken::new())
        .unwrap()
}

fn source(kind: GroupKind, text: &str) -> Source<Cursor<Vec<u8>>> {
    let file = (
        Path::new("f").into(),
        Cursor::new(text.to_owned().into_bytes()),
    );
    let options = Options {
        piece_bytes: 1 << 10,
        ..Options::default()
    };
    Source::new(vec![file], kind, options, &mut Spaces::default()).unwrap()
}

const NODES: u64 = 2_000;
const EDGES: u64 = 3_000;

fn node_text() -> String {
    let rows = (0..NODES).map(|n| format!("n{n},L{},{n}\n", n % 3));
    format!("name:ID,:LABEL,age:int\n{}", rows.collect::<String>())
}

/// The text of the properties of edge `n`: most are short, a few take several records.
fn property(n: u64) -> String {
    let length = match n % 1000 {
        7 => SEGMENT_BYTES - 6,
        8 => 3 * SEGMENT_BYTES + 100,
        _ => n as usize % 20,
    };
    "p".repeat(length)
}

fn edge_text() -> String {
    let rows = (0..EDGES).map(|n| {
        let (from, to) = (n % NODES, (n * 7 + 1) % NODES);
        format!("n{from},n{to},T{},{}\n", n % 2, property(n))
    });
    format!(":START_ID,:END_ID,:TYPE,s\n{}", rows.collect::<String>())
}

/// Every record of a sort, range by range.
fn records(sorted: &Sorted) -> Vec<(Vec<u8>, Vec<u8>)> {
    let cuts = sorted.boundaries(THREADS);
    let mut found = Vec::new();
    for at in 0..=cuts.len() {
        let from = at.checked_sub(1).map(|at| cuts[at].as_slice());
        let mut merge = sorted.range(from, cuts.get(at).map(Vec::as_slice)).unwrap();
        while let Some((key, payload)) = merge.next().unwrap() {
            found.push((key.to_vec(), payload.to_vec()));
        }
    }
    found
}

#[test]
fn the_stages_fill_the_sorts_and_the_ends_resolve() {
    let scratch = Scratch::new();
    let cancel = CancellationToken::new();
    let folder = SortFolder::create(&scratch.runs()).unwrap();
    let making = making(&folder, &cancel);
    let mut grant = grant(7);
    let node_sorts = NodeSorts::new(&making, &mut grant).unwrap();
    let edge_sorts = EdgeSorts::new(&making, &mut grant).unwrap();
    let end_sorts = EndSorts::new(&making, &mut grant).unwrap();
    assert_eq!(grant.bytes(), 0);

    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    let kind = GroupKind::Nodes { labels: Vec::new() };
    let work = Work {
        pieces: 4,
        sinks: node_sorts.sinks(&making).unwrap(),
        cancel: Default::default(),
        rows: Default::default(),
    };
    let index = [IndexName {
        label: "L1".into(),
        property: "age".into(),
    }];
    let nodes = load_nodes(&load, vec![source(kind, &node_text())], &index, work).unwrap();
    let kind = GroupKind::Relationships { rel_type: None };
    let work = Work {
        pieces: 4,
        sinks: edge_sorts.sinks(&making).unwrap(),
        cancel: Default::default(),
        rows: Default::default(),
    };
    let relationships = load_relationships(&nodes, vec![source(kind, &edge_text())], work).unwrap();
    let node_runs = node_sorts.finish(nodes.sinks).unwrap();
    let edge_runs = edge_sorts.finish(relationships.sinks).unwrap();

    assert_eq!(node_runs.ids.records(), NODES);
    // Label `Ln` is the n-th named, and the label of every third node.
    let label_key =
        |label: u32, node: u64| [&label.to_be_bytes()[..], &node.to_be_bytes()].concat();
    let mut labels: Vec<_> = (0..NODES)
        .map(|n| (label_key((n % 3) as u32, n), Vec::new()))
        .collect();
    labels.sort_unstable();
    assert_eq!(records(&node_runs.labels), labels);
    let index: Vec<_> = (1..NODES)
        .step_by(3)
        .map(|n| {
            let value = order_key::encode(&Value::Int(n as i64)).unwrap();
            (k_prop_index(0, 0, &value, n), Vec::new())
        })
        .collect();
    assert_eq!(records(&node_runs.index), index);
    assert_eq!(edge_runs.starts.records(), EDGES);
    assert_eq!(edge_runs.ends.records(), EDGES);

    let cut = Cut {
        edges: EDGES,
        edge_range: 512,
        buffer_bytes: 100 * ENTRY_BYTES,
    };
    let mut sinks = end_sorts.sinks(&making).unwrap();
    let mut findings = Findings::new(1);
    for (side, ends) in [
        (Side::Start, &edge_runs.starts),
        (Side::End, &edge_runs.ends),
    ] {
        let mut nodes = node_runs.ids.range(None, None).unwrap();
        let mut ends = ends.range(None, None).unwrap();
        join(
            &mut nodes,
            &mut ends,
            side,
            cut,
            &mut sinks[0],
            &mut findings,
        )
        .unwrap();
    }
    let ends = end_sorts.finish(sinks).unwrap();
    for range in 0..EDGES.div_ceil(512) {
        let starts = resolved(&ends, Side::Start, range, cut, NODES).unwrap();
        let targets = resolved(&ends, Side::End, range, cut, NODES).unwrap();
        let length = (EDGES - range * 512).min(512) as usize;
        assert_eq!((starts.len(), targets.len()), (length, length));
        for (edge, (from, to)) in (range * 512..).zip(starts.iter().zip(&targets)) {
            assert_eq!((*from, *to), (edge % NODES, (edge * 7 + 1) % NODES));
        }
    }

    let mut found = 0;
    for range in [0..1000, 1000..1008, 1008..1008, 1008..EDGES] {
        assert_eq!(found, range.start);
        let end = range.end;
        let mut segments = Segments::new(&edge_runs.segments, range).unwrap();
        while let Some((edge, ty, props)) = segments.next().unwrap() {
            assert_eq!(edge.get(), found);
            assert_eq!(ty.get(), (found % 2) as u32);
            let text = Value::Str(property(found));
            let expected = (!property(found).is_empty()).then_some(text);
            let got = format!("{:?}", props.values().next());
            assert_eq!(got, format!("{:?}", expected.as_ref()), "{found}");
            found += 1;
        }
        assert_eq!(found, end);
    }

    drop((node_runs, edge_runs, ends, folder));
    assert!(!scratch.runs().exists());
}

#[test]
fn a_segment_with_a_part_or_an_edge_missing_is_refused() {
    let props: PropMap = [(PropKeyId(0), Value::Str("x".repeat(3 * SEGMENT_BYTES)))]
        .into_iter()
        .collect();
    let bytes = encode_record(&props, Vec::new()).unwrap();
    let header = [1_u32.to_be_bytes(), (bytes.len() as u32).to_be_bytes()].concat();
    let parts: Vec<Vec<u8>> = bytes.chunks(SEGMENT_BYTES).map(<[u8]>::to_vec).collect();
    let whole: Vec<([u8; SEGMENT_KEY], Vec<u8>)> = (0..)
        .zip(&parts)
        .map(|(part, chunk)| {
            let start = if part == 0 { &header[..] } else { &[] };
            (segment_key(0, part), [start, chunk].concat())
        })
        .collect();
    let without = |at: usize| {
        let mut records = whole.clone();
        records.remove(at);
        records
    };
    let cases = [
        (whole.clone(), 1, None),
        (without(0), 1, Some("missing")),
        (without(1), 1, Some("missing")),
        (without(whole.len() - 1), 1, Some("missing")),
        (whole.clone(), 2, Some("missing")),
        ([&whole[..], &whole[..1]].concat(), 1, Some("missing")),
        (
            [&whole[..], &whole[whole.len() - 1..]].concat(),
            1,
            Some("more than"),
        ),
    ];
    for (records, edges, refused) in cases {
        let scratch = Scratch::new();
        let cancel = CancellationToken::new();
        let folder = SortFolder::create(&scratch.runs()).unwrap();
        let making = making(&folder, &cancel);
        let sorter = making
            .sorter(
                sort_plan("t", THREADS, SEGMENT_RECORD, WRITER_BYTES),
                &mut grant(1),
            )
            .unwrap();
        let mut writer = sorter.writer().unwrap();
        for (key, payload) in &records {
            writer.push(key, payload).unwrap();
        }
        let [sorted] = finish([sorter], vec![[writer]]).unwrap().sorted;
        let mut segments = Segments::new(&sorted, 0..edges).unwrap();
        let mut read = || -> Result<(), LoadError> {
            while let Some((_, _, found)) = segments.next()? {
                assert_eq!(format!("{found:?}"), format!("{props:?}"));
            }
            Ok(())
        };
        match (read(), refused) {
            (Ok(()), None) => {}
            (Err(error), Some(what)) => assert!(error.to_string().contains(what), "{error}"),
            (result, _) => panic!("{refused:?}: {result:?}"),
        }
    }
}

/// What reading the segments of `edges` edges from these records is refused with.
fn refused(records: &[([u8; SEGMENT_KEY], Vec<u8>)], edges: u64) -> Option<String> {
    let scratch = Scratch::new();
    let cancel = CancellationToken::new();
    let folder = SortFolder::create(&scratch.runs()).unwrap();
    let making = making(&folder, &cancel);
    let sorter = making
        .sorter(
            sort_plan("t", THREADS, SEGMENT_RECORD, WRITER_BYTES),
            &mut grant(1),
        )
        .unwrap();
    let mut writer = sorter.writer().unwrap();
    for (key, payload) in records {
        writer.push(key, payload).unwrap();
    }
    let [sorted] = finish([sorter], vec![[writer]]).unwrap().sorted;
    let mut segments = Segments::new(&sorted, 0..edges).unwrap();
    loop {
        match segments.next() {
            Ok(Some(_)) => {}
            Ok(None) => return None,
            Err(error) => return Some(error.to_string()),
        }
    }
}

#[test]
fn a_segment_uses_its_bytes_up_and_has_its_parts_full() {
    let record = |part, length: u32, bytes: &[u8]| {
        let header = [1_u32.to_be_bytes(), length.to_be_bytes()].concat();
        let start = if part == 0 { &header[..] } else { &[] };
        (segment_key(0, part), [start, bytes].concat())
    };
    // An empty map, and one byte that is none of it.
    let error = refused(&[record(0, 2, &[0, 1])], 1).unwrap();
    assert!(error.contains("after a record"), "{error}");
    let length = SEGMENT_BYTES as u32 + 1;
    let short = [record(0, length, &[0]), record(1, length, &[0])];
    let long = [record(0, 1, &[0, 0])];
    for records in [&short[..], &long] {
        let error = refused(records, 1).unwrap();
        assert!(error.contains("wrong length"), "{error}");
    }
    let error = refused(&[record(0, 1, &[0]), record(1, 1, &[0])], 1).unwrap();
    assert!(error.contains("more than the edges"), "{error}");
}

#[test]
fn a_range_with_a_full_chunk_is_read_back() {
    let scratch = Scratch::new();
    let cancel = CancellationToken::new();
    let folder = SortFolder::create(&scratch.runs()).unwrap();
    let making = making(&folder, &cancel);
    let sorts = EndSorts::new(&making, &mut grant(1)).unwrap();
    let mut sinks = sorts.sinks(&making).unwrap();
    let edges = (MAX_CHUNK / ENTRY_BYTES) as u64;
    let chunk: Vec<u8> = (0..edges as u32)
        .flat_map(|at| [&at.to_le_bytes()[..], &u64::from(at).to_le_bytes()].concat())
        .collect();
    assert_eq!(chunk.len(), MAX_CHUNK);
    sinks[0].append(Side::End, 0, &chunk).unwrap();
    let ends = sorts.finish(sinks).unwrap();
    let cut = Cut {
        edges,
        edge_range: edges,
        buffer_bytes: MAX_CHUNK,
    };
    let found = resolved(&ends, Side::End, 0, cut, edges).unwrap();
    assert_eq!(found, (0..edges).collect::<Vec<_>>());
}

/// An output that takes nothing once `full` is set.
struct Full(Arc<AtomicBool>);

impl Write for Full {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.0.load(Ordering::Relaxed) {
            return Err(io::Error::other("no space left"));
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn the_folder_goes_with_the_sorts_also_when_they_fail_or_are_cancelled() {
    for how in ["dropped", "full", "cancelled"] {
        let scratch = Scratch::new();
        let cancel = CancellationToken::new();
        let full = Arc::new(AtomicBool::new(false));
        let folder = if how == "full" {
            let full = Arc::clone(&full);
            SortFolder::with_output(
                &scratch.runs(),
                Box::new(move |path| {
                    fs::write(path, [])?;
                    Ok(Box::new(Full(Arc::clone(&full))) as Box<dyn Write + Send>)
                }),
            )
        } else {
            SortFolder::create(&scratch.runs())
        }
        .unwrap();
        let making = making(&folder, &cancel);
        let sorts = EdgeSorts::new(&making, &mut grant(3)).unwrap();
        let mut sinks = sorts.sinks(&making).unwrap();
        let props = PropMap::new();
        // Enough that runs are written before the end.
        for edge in 0..20_000 {
            let runs = &mut sinks[0];
            runs.relationship(EdgeId(edge), RelTypeId(0), &props)
                .unwrap();
            runs.start(SpaceId(0), "a", EdgeId(edge)).unwrap();
            runs.end(SpaceId(0), "b", EdgeId(edge)).unwrap();
        }
        assert!(fs::read_dir(scratch.runs()).unwrap().next().is_some());
        match how {
            "full" => full.store(true, Ordering::Relaxed),
            "cancelled" => cancel.cancel(),
            _ => {}
        }
        if how == "dropped" {
            drop((sorts, sinks));
        } else {
            let Err(error) = sorts.finish(sinks) else {
                panic!("{how}: finished");
            };
            let what = if how == "full" {
                "no space left"
            } else {
                "cancelled"
            };
            assert!(error.to_string().contains(what), "{error}");
        }
        drop(folder);
        assert!(!scratch.runs().exists(), "{how}");
    }
}
