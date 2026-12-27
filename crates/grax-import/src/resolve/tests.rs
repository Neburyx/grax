use std::fs;
use std::io::{self, Cursor, Read};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use grax_storage::BulkLoad;

use super::*;
use crate::join::resolved;
use crate::runs::Segments;
use crate::{FileReader, GroupKind, Options};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("grax-resolve-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Enough of both for several blocks in every sort by id.
const NODES: u64 = 30_000;
const EDGES: u64 = 40_000;
/// Room for several threads with little for each.
const MEMORY: usize = 1600 << 20;

fn node_text(range: std::ops::Range<u64>) -> String {
    let rows = range.map(|n| format!("n{n}\n"));
    format!("name:ID(N)\n{}", rows.collect::<String>())
}

fn ends_of(edge: u64) -> (u64, u64) {
    ((edge * 13) % NODES, (edge * 7919 + 5) % NODES)
}

fn edge_text() -> String {
    let rows = (0..EDGES).map(|edge| {
        let (from, to) = ends_of(edge);
        format!("n{from},n{to},T\n")
    });
    format!(
        ":START_ID(N),:END_ID(N),:TYPE\n{}",
        rows.collect::<String>()
    )
}

struct Files {
    nodes: Vec<PathBuf>,
    edges: Vec<PathBuf>,
}

fn sources(files: &Files, spaces: &mut Spaces) -> [Vec<Source<FileReader>>; 2] {
    let options = Options {
        piece_bytes: 64 << 10,
        ..Options::default()
    };
    let kinds = [
        (&files.nodes, GroupKind::Nodes { labels: Vec::new() }),
        (&files.edges, GroupKind::Relationships { rel_type: None }),
    ];
    kinds.map(|(paths, kind)| {
        let source = Source::open(paths.clone(), kind, options, spaces);
        vec![source.unwrap()]
    })
}

fn run(
    scratch: &Scratch,
    files: &Files,
    name: &str,
    threads: usize,
    memory: usize,
) -> Result<Resolved, LoadError> {
    let load = BulkLoad::begin(scratch.0.join(format!("db-{name}"))).unwrap();
    let mut spaces = Spaces::default();
    let [nodes, relationships] = sources(files, &mut spaces);
    let settings = Settings {
        memory,
        threads,
        folder: &scratch.0.join(format!("runs-{name}")),
        cancel: &CancellationToken::new(),
        skip: None,
        edge_range: EDGE_RANGE,
        begins: &|_| {},
        folder_left: &Default::default(),
        counts: &Default::default(),
        before_joins: &|_, _, _| Ok(()),
        at_join: None,
    };
    resolve(&load, nodes, relationships, &spaces, &[], &settings)
}

/// Every end of every edge.
fn all_ends(found: &Resolved) -> Vec<(u64, u64)> {
    let side = |side| {
        let ranges = EDGES.div_ceil(found.cut.edge_range);
        let ends =
            (0..ranges).map(|range| resolved(&found.ends, side, range, found.cut, NODES).unwrap());
        ends.collect::<Vec<_>>().concat()
    };
    side(Side::Start).into_iter().zip(side(Side::End)).collect()
}

#[test]
fn ends_resolve_from_the_files_whatever_the_threads_and_memory() {
    let scratch = Scratch::new();
    let files = Files {
        nodes: vec![
            scratch.file("n1.csv", &node_text(0..NODES / 3)),
            scratch.file("n2.csv", &node_text(NODES / 3..NODES)[11..]),
        ],
        edges: vec![scratch.file("r.csv", &edge_text())],
    };
    let expected: Vec<_> = (0..EDGES).map(ends_of).collect();
    for (name, threads, memory) in [
        ("one", 1, MEMORY),
        ("five", 5, MEMORY),
        ("small", 8, 128 << 20),
    ] {
        let found = run(&scratch, &files, name, threads, memory).unwrap();
        assert_eq!(found.nodes.places.count(), NODES, "{name}");
        assert_eq!(all_ends(&found), expected, "{name}");
        assert!(found.ranges > 1, "{name}");
        let mut segments = Segments::new(&found.segments, 0..EDGES).unwrap();
        while segments.next().unwrap().is_some() {}
        assert!(found.passes.is_empty(), "{:?}", found.passes);
        assert_eq!(found.relationships.places.count(), EDGES, "{name}");
        // Nodes without a label, and no index.
        assert_eq!((found.labels.records(), found.index.records()), (0, 0));
        assert!(found.memory.bytes() > 0);
        let folder = scratch.0.join(format!("runs-{name}"));
        assert!(folder.exists());
        drop(segments);
        drop(found);
        assert!(!folder.exists(), "{name}");
    }
}

#[test]
fn refused_ids_are_the_same_whatever_the_threads() {
    let scratch = Scratch::new();
    // The later file repeats ids spread over the whole key space.
    let repeats =
        node_text(0..NODES)
            .lines()
            .skip(1)
            .step_by(1000)
            .fold(String::new(), |mut text, row| {
                text.push_str(row);
                text.push('\n');
                text
            });
    let duplicated = Files {
        nodes: vec![
            scratch.file("n.csv", &node_text(0..NODES)),
            scratch.file("again.csv", &repeats),
        ],
        edges: vec![scratch.file("r.csv", &edge_text())],
    };
    let missing = Files {
        nodes: vec![scratch.file("half.csv", &node_text(0..NODES / 2))],
        edges: duplicated.edges.clone(),
    };
    let unresolved = |ends: &[u64]| ends.iter().filter(|&&n| n >= NODES / 2).count();
    let gone = (0..EDGES)
        .map(|e| unresolved(&[ends_of(e).0, ends_of(e).1]))
        .sum::<usize>() as u64;
    for (files, total, file) in [
        (&duplicated, 30, "again.csv:1:"),
        (&missing, gone, "r.csv:"),
    ] {
        let mut reported = Vec::new();
        for (name, threads) in [("a", 1), ("b", 5)] {
            let name = format!("{total}{name}");
            let error = run(&scratch, files, &name, threads, MEMORY).err().unwrap();
            let LoadError::Ids { total: found, .. } = error else {
                panic!("{error}");
            };
            assert_eq!(found, total);
            reported.push(error.to_string());
            assert!(!scratch.0.join(format!("runs-{name}")).exists());
        }
        assert_eq!(reported[0], reported[1]);
        assert!(reported[0].contains(file), "{}", reported[0]);
        assert_eq!(reported[0].lines().count(), 21, "{}", reported[0]);
        assert!(reported[0].ends_with(&format!("(and {} more)", total - 20)));
    }
}

/// Cancels the import when the text has been read.
/// Cancels once more than half of its text is read, and notes whether the folder was there.
struct Cancels {
    text: Cursor<Vec<u8>>,
    token: Option<CancellationToken>,
    folder: PathBuf,
    seen: Arc<AtomicU64>,
}

impl Read for Cancels {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.text.read(buf)?;
        if self.text.position() > self.text.get_ref().len() as u64 / 2 {
            if let Some(token) = self.token.take() {
                assert!(self.folder.exists());
                assert!(self.text.position() < self.text.get_ref().len() as u64);
                self.seen.fetch_add(1, Ordering::Relaxed);
                token.cancel();
            }
        }
        Ok(read)
    }
}

#[test]
fn an_import_cancelled_at_work_says_so_and_leaves_no_folder() {
    for at in ["nodes", "relationships", "joins"] {
        let scratch = Scratch::new();
        let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
        let cancel = CancellationToken::new();
        let folder = scratch.0.join("runs");
        let seen = Arc::new(AtomicU64::new(0));
        let mut spaces = Spaces::default();
        let mut source = |name: &str, text: String, kind| {
            let text = Cancels {
                text: Cursor::new(text.into_bytes()),
                token: (name == at).then(|| cancel.clone()),
                folder: folder.clone(),
                seen: Arc::clone(&seen),
            };
            let files = vec![(std::path::Path::new(name).into(), text)];
            let options = Options {
                piece_bytes: 4 << 10,
                ..Options::default()
            };
            Source::new(files, kind, options, &mut spaces).unwrap()
        };
        let nodes = source(
            "nodes",
            node_text(0..NODES),
            GroupKind::Nodes { labels: Vec::new() },
        );
        let kind = GroupKind::Relationships { rel_type: None };
        let relationships = source("relationships", edge_text(), kind);
        let (token, there, joined) = (cancel.clone(), folder.clone(), Arc::clone(&seen));
        let at_join: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            assert!(there.exists());
            joined.fetch_add(1, Ordering::Relaxed);
            token.cancel();
        });
        let settings = Settings {
            memory: MEMORY,
            threads: 3,
            folder: &folder,
            cancel: &cancel,
            skip: None,
            edge_range: EDGE_RANGE,
            begins: &|_| {},
            folder_left: &Default::default(),
            counts: &Default::default(),
            before_joins: &|_, _, _| Ok(()),
            at_join: (at == "joins").then_some(at_join),
        };
        let error = resolve(
            &load,
            vec![nodes],
            vec![relationships],
            &spaces,
            &[],
            &settings,
        );
        assert!(matches!(error, Err(LoadError::Cancelled)), "{at}");
        assert!(seen.load(Ordering::Relaxed) > 0, "{at}");
        assert!(!folder.exists(), "{at}");
    }
}

#[test]
fn the_memory_is_planned_within_what_there_is() {
    let piece = 4 << 20;
    for (memory, threads) in [
        (128 << 20, 12),
        (1 << 30, 12),
        (6 << 30, 12),
        (512_usize << 30, 64),
    ] {
        let plan = Plan::new(memory, threads, piece, 3, 0).unwrap();
        assert!(plan.bytes() <= memory, "{plan:?}");
        assert!(
            plan.stage_bytes >= edge_thread_bytes(EDGE_RANGE),
            "{plan:?}"
        );
        assert!((1..=threads).contains(&plan.threads));
        assert!(plan.writers.all().iter().all(|w| WRITER.contains(w)));
        // Threads are given up before writers are made small.
        let sorts: usize = plan.writers.all().iter().sum();
        assert!(plan.threads == 1 || sorts >= 7 * WANTED_WRITER, "{plan:?}");
    }
    assert_eq!(Plan::new(6 << 30, 12, piece, 3, 0).unwrap().threads, 12);
    let error = Plan::new(64 << 20, 1, piece, 3, 0).unwrap_err().to_string();
    assert!(error.contains("has 67108864"), "{error}");
}

/// The first long number of a refusal.
fn named(error: LoadError) -> usize {
    let error = error.to_string();
    let number = error.split(' ').find_map(|word| {
        let number: usize = word.parse().ok()?;
        (number > 10_000_000).then_some(number)
    });
    number.unwrap_or_else(|| panic!("{error}"))
}

#[test]
fn the_memory_a_refusal_names_is_enough() {
    for (piece, sources) in [(4 << 20, 0), (4 << 20, 40), (16 << 20, 3), (200 << 20, 1)] {
        for had in [0, 64 << 20] {
            let least = named(Plan::new(had, 8, piece, sources, 0).unwrap_err());
            let plan = Plan::new(least, 8, piece, sources, 0).unwrap();
            assert!(plan.bytes() <= least, "{plan:?}");
            assert!(Plan::new(least - (1 << 20), 8, piece, sources, 0).is_err());
        }
    }
    let plan = Plan::new(usize::MAX, usize::MAX, 4 << 20, 1, 0).unwrap();
    assert_eq!(plan.threads, MAX_THREADS);
    assert!(Plan::new(usize::MAX, 1, usize::MAX, 1, 0).is_err());
    assert_eq!(
        Plan::new(1 << 30, usize::MAX, 4 << 20, 1, 0)
            .unwrap()
            .threads,
        3
    );
}

#[test]
fn the_most_rows_that_can_be_left_out_have_room_beside_the_sorts() {
    let skip = Skip {
        duplicate_nodes: true,
        bad_relationships: true,
        tolerance: Skip::MOST,
        report: "unused".into(),
    };
    let held = held_bytes(Some(&skip));
    assert_eq!(held, 8 * Skip::MOST as usize + *WRITER.start());
    let plan = Plan::new(1 << 30, 4, 4 << 20, 2, held).unwrap();
    assert!(
        plan.bytes() <= 1 << 30 && plan.held_bytes == held,
        "{plan:?}"
    );
    let without = named(Plan::new(0, 1, 4 << 20, 2, 0).unwrap_err());
    let with = named(Plan::new(0, 1, 4 << 20, 2, held).unwrap_err());
    assert!(with >= without + held, "{with} {without}");
}

#[test]
fn too_many_relationships_for_the_joins_say_what_memory_would_do() {
    let cancel = CancellationToken::new();
    let settings = Settings {
        memory: 128 << 20,
        threads: 8,
        folder: std::path::Path::new("unused"),
        cancel: &cancel,
        skip: None,
        edge_range: EDGE_RANGE,
        begins: &|_| {},
        folder_left: &Default::default(),
        counts: &Default::default(),
        before_joins: &|_, _, _| Ok(()),
        at_join: None,
    };
    let plan = Plan::new(settings.memory, settings.threads, 4 << 20, 1, 0).unwrap();
    let edges = 10_000_000_000;
    assert!(join_room(&plan, 4_000_000_000, &settings).is_ok());
    let memory = named(join_room(&plan, edges, &settings).unwrap_err());
    let more = Plan::new(memory, settings.threads, 4 << 20, 1, 0).unwrap();
    let settings = Settings { memory, ..settings };
    join_room(&more, edges, &settings).unwrap();
    let error = join_room(&more, 100_000_000_000, &settings).unwrap_err();
    assert!(error.to_string().contains("more than the"), "{error}");
}
