//! Stores here are made by the product's own create and commit paths, and damaged by the storage
//! crate's planting seam.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU32, Ordering},
};

use grax_core::{PropMap, Value};
use grax_storage::{mutate_closed_store, Database, SegmentOutcome, StoreEdit};
use rocks_readback::{read_store, write_rows, ReadbackError, Rows};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "readback-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// A closed store with rows in every family, and what the product itself read before it closed.
fn populated_store(scratch: &Scratch) -> (PathBuf, Rows) {
    let path = scratch.path("store");
    let db = Database::create(&path).unwrap();
    let write = db.begin_write().unwrap();
    // The first label, type and node are there so that the ids the rows below name are not zero.
    let city = write.intern_label("City").unwrap();
    let person = write.intern_label("Person").unwrap();
    let likes = write.intern_reltype("LIKES").unwrap();
    let knows = write.intern_reltype("KNOWS").unwrap();
    let name = write.intern_propkey("name").unwrap();
    let named: PropMap = [(name, Value::Str("ada".into()))].into_iter().collect();
    let town = write.create_node(vec![city], PropMap::new()).unwrap();
    let ada = write.create_node(vec![person], named.clone()).unwrap();
    let bea = write.create_node(vec![person], named).unwrap();
    write.create_edge(town, ada, likes, PropMap::new()).unwrap();
    write.create_edge(ada, bea, knows, PropMap::new()).unwrap();
    write.create_edge(ada, ada, knows, PropMap::new()).unwrap();
    write.commit().unwrap();
    let job = db.create_index(person, name).unwrap();
    assert_eq!(
        db.run_index_job_segment(job, 100).unwrap(),
        SegmentOutcome::Completed
    );
    let rows = db.store_rows_for_test().unwrap();
    drop(db);
    (path, rows)
}

fn text(rows: &Rows) -> String {
    let mut out = Vec::new();
    write_rows(rows, &mut out).unwrap();
    String::from_utf8(out).unwrap()
}

fn family<'a>(rows: &'a Rows, name: &str) -> &'a [(Vec<u8>, Vec<u8>)] {
    &rows.iter().find(|(found, _)| *found == name).unwrap().1
}

#[test]
fn a_dump_holds_every_row_and_leaves_the_rows_as_they_were() {
    let scratch = Scratch::new();
    let (path, written) = populated_store(&scratch);

    let dumped = read_store(&path).unwrap();
    assert_eq!(dumped, written);
    assert_eq!(dumped.len(), 25);
    for (name, rows) in &dumped {
        assert!(!rows.is_empty(), "no row of {name} is observed");
    }
    // Counts and rows known from what was written: three nodes, three edges, one of them a loop,
    // and an index over one value that two nodes share.
    let counts: Vec<_> = dumped
        .iter()
        .map(|(name, rows)| (*name, rows.len()))
        .collect();
    assert_eq!(
        counts,
        [
            ("meta", 14),
            ("nodes", 3),
            ("edges", 3),
            ("label_fwd", 2),
            ("label_rev", 2),
            ("reltype_fwd", 2),
            ("reltype_rev", 2),
            ("propkey_fwd", 1),
            ("propkey_rev", 1),
            ("out_adj", 3),
            ("in_adj", 3),
            ("out_pair", 3),
            ("label_index", 3),
            ("degree", 5),
            ("stat_label_count", 2),
            ("stat_reltype_count", 2),
            ("self_loop_degree", 1),
            ("index_by_definition", 1),
            ("index_catalog", 1),
            ("prop_index", 2),
            ("index_next_generation", 1),
            ("stat_index_entry_count", 1),
            ("stat_index_distinct_count", 1),
            ("index_jobs", 1),
            ("stat_index_value_count", 1),
        ]
    );
    let big = |id: u64| id.to_be_bytes().to_vec();
    let small = |id: u32| id.to_be_bytes().to_vec();
    let keys: Vec<_> = family(&dumped, "edges").iter().map(|row| &row.0).collect();
    assert_eq!(keys, [&big(0), &big(1), &big(2)]);
    assert_eq!(
        family(&dumped, "label_fwd"),
        [(b"City".to_vec(), small(0)), (b"Person".to_vec(), small(1))]
    );
    // Source node, type, edge; the value is the other node.
    let adjacent = |src: u64, ty: u32, edge: u64| [big(src), small(ty), big(edge)].concat();
    assert_eq!(
        family(&dumped, "out_adj"),
        [
            (adjacent(0, 0, 0), big(1)),
            (adjacent(1, 1, 1), big(2)),
            (adjacent(1, 1, 2), big(1)),
        ]
    );
    assert_eq!(
        family(&dumped, "stat_reltype_count"),
        [(small(0), big(1)), (small(1), big(2))]
    );
    let meta: BTreeMap<_, _> = family(&dumped, "meta").iter().cloned().collect();
    assert_eq!(meta[b"storage_engine".as_slice()], b"rocksdb");
    assert_eq!(meta[b"stat_edge_count".as_slice()], big(3));

    // A second dump, and then the product's own open, find what was there.
    assert_eq!(text(&read_store(&path).unwrap()), text(&written));
    let db = Database::open(&path).unwrap();
    assert_eq!(db.store_rows_for_test().unwrap(), written);
}

#[test]
fn a_store_of_another_or_no_engine_is_not_written() {
    for (stored, what) in [
        (Some(b"redb".as_slice()), "records storage engine \"redb\""),
        (Some(b"rocksdb ".as_slice()), "records storage engine"),
        (None, "records no storage engine"),
    ] {
        let scratch = Scratch::new();
        let (path, _) = populated_store(&scratch);
        mutate_closed_store(&path, StoreEdit::StoredEngine(stored)).unwrap();

        let rows = read_store(&path).unwrap();
        let mut out = Vec::new();
        let refused = write_rows(&rows, &mut out).unwrap_err();
        assert!(refused.to_string().contains(what), "{refused}");
        assert!(out.is_empty());

        let output = scratch.path("rows");
        let run = program(&path, &output);
        assert!(!run.status.success());
        assert!(String::from_utf8_lossy(&run.stderr).contains(what));
        assert!(!output.exists() && !scratch.path("rows.partial").exists());
    }
}

#[test]
fn what_is_no_rocksdb_store_is_refused_and_left_alone() {
    let scratch = Scratch::new();
    let absent = scratch.path("absent");
    assert!(matches!(read_store(&absent), Err(ReadbackError::Store(_))));
    assert!(!absent.exists());

    // The first bytes of a redb file.
    let file = scratch.path("redb-file");
    let header = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];
    fs::write(&file, header).unwrap();
    assert!(matches!(read_store(&file), Err(ReadbackError::Store(_))));
    assert_eq!(fs::read(&file).unwrap(), header);

    let empty = scratch.path("empty-folder");
    fs::create_dir(&empty).unwrap();
    assert!(matches!(read_store(&empty), Err(ReadbackError::Store(_))));
    assert_eq!(fs::read_dir(&empty).unwrap().count(), 0);
}

#[test]
fn the_program_writes_the_rows_once() {
    let scratch = Scratch::new();
    let (path, written) = populated_store(&scratch);
    let output = scratch.path("rows");
    assert!(program(&path, &output).status.success());
    assert_eq!(fs::read_to_string(&output).unwrap(), text(&written));
    assert!(!program(&path, &output).status.success());
    assert_eq!(fs::read_to_string(&output).unwrap(), text(&written));
}

fn program(store: &Path, output: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_rocks-readback"))
        .args([store, output])
        .output()
        .unwrap()
}

/// The format, spelled out: the digests are SHA-256 of the length-prefixed rows, computed apart
/// from this program.
#[test]
fn the_format_is_as_documented() {
    let rows: Rows = vec![
        (
            "meta",
            vec![(b"storage_engine".to_vec(), b"rocksdb".to_vec())],
        ),
        (
            "nodes",
            vec![
                (1u64.to_be_bytes().to_vec(), vec![]),
                (2u64.to_be_bytes().to_vec(), vec![0xab]),
            ],
        ),
        ("edges", vec![]),
    ];
    assert_eq!(
        text(&rows),
        "grax-store-rows 1\n\
         storage_engine rocksdb\n\
         family meta\n\
         73746f726167655f656e67696e65 726f636b736462\n\
         end meta 1 fbe897255ec46ed8fa89865fd7d9f58c64d2027740b0e7e72062f3aee3612a9d\n\
         family nodes\n\
         0000000000000001 -\n\
         0000000000000002 ab\n\
         end nodes 2 1fe49e40911029be40be8f64efe26837891633403d2998060a6c42add66a546c\n\
         family edges\n\
         end edges 0 e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n\
         complete 3\n"
    );
    // Keys that descend, and a key that is there twice.
    let mut descending = rows.clone();
    descending[1].1.reverse();
    let mut twice = rows;
    let first = twice[1].1[0].clone();
    twice[1].1.insert(0, first);
    for wrong in [descending, twice] {
        assert!(matches!(
            write_rows(&wrong, &mut Vec::new()),
            Err(ReadbackError::Order("nodes"))
        ));
    }
}
