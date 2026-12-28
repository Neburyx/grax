//! A bulk load ends in a complete database or in one no open accepts: after the process is ended
//! at each place, after a failure there, and when something else takes its path. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use grax_core::{LabelId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::tables::{self as t};
use grax_storage::{
    copy_database, BulkCounters, BulkEngineSettings, BulkHook, BulkLoad, BulkStep, Database,
    SegmentOutcome, StorageError,
};

type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

const ENTRY: &str = "bulk_load_child_entrypoint";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("grax-bulk-{}-{number}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn work_folder(database: &Path) -> PathBuf {
    let mut name = database.as_os_str().to_owned();
    name.push(".import-tmp");
    name.into()
}

/// The rows of a small database written the ordinary way, and its counters.
fn source(scratch: &Scratch) -> (Rows, BulkCounters) {
    source_with_indexes(scratch, &[])
}

fn source_with_indexes(
    scratch: &Scratch,
    indexes: &[(LabelId, PropKeyId)],
) -> (Rows, BulkCounters) {
    let path = scratch.path("source");
    let database = Database::create(&path).unwrap();
    let txn = database.begin_write().unwrap();
    for name in ["a", "b"] {
        txn.intern_label(name).unwrap();
    }
    txn.intern_reltype("r").unwrap();
    txn.intern_propkey("p").unwrap();
    txn.commit().unwrap();
    let props = |n: i64| PropMap::from([(PropKeyId(0), Value::Int(n))]);
    let nodes: Vec<_> = (0..6)
        .map(|n| {
            let labels = vec![LabelId(n % 2)];
            database.create_node(labels, props(n.into())).unwrap()
        })
        .collect();
    for pair in nodes.windows(2) {
        database
            .create_edge(pair[0], pair[1], RelTypeId(0), props(1))
            .unwrap();
    }
    for _ in 0..2 {
        database
            .create_edge(nodes[0], nodes[0], RelTypeId(0), props(1))
            .unwrap();
    }
    for &(label, prop) in indexes {
        let job = database.create_index(label, prop).unwrap();
        while database.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
    }
    drop(database);
    let rows = Database::closed_store_rows_for_test(&path).unwrap();
    let counter = |name: &str| {
        let (_, meta) = rows.iter().find(|(family, _)| *family == "meta").unwrap();
        let (_, value) = meta.iter().find(|(k, _)| k == name.as_bytes()).unwrap();
        u64::from_be_bytes(value.as_slice().try_into().unwrap())
    };
    let counters = BulkCounters {
        next_node: counter(t::M_NEXT_NODE),
        next_edge: counter(t::M_NEXT_EDGE),
        next_label: counter(t::M_NEXT_LABEL),
        next_reltype: counter(t::M_NEXT_RELTYPE),
        next_propkey: counter(t::M_NEXT_PROPKEY),
        next_index: counter(t::M_NEXT_INDEX),
        next_index_job: counter(t::M_NEXT_INDEX_JOB),
        node_count: counter(t::M_NODE_COUNT),
        edge_count: counter(t::M_EDGE_COUNT),
        edges_created: counter(t::M_EDGES_CREATED),
    };
    (rows, counters)
}

/// Writes every family but `meta`, each in two parts.
fn parts(load: &BulkLoad, rows: &Rows) -> Vec<grax_storage::FamilyPart> {
    let mut parts = Vec::new();
    for (family, rows) in rows.iter().filter(|(family, _)| *family != "meta") {
        for half in rows.chunks(rows.len().div_ceil(2).max(1)) {
            let mut writer = load.writer_for_test(family).unwrap();
            for (key, value) in half {
                writer.put(key, value).unwrap();
            }
            parts.push(writer.finish().unwrap());
        }
    }
    parts
}

/// Small table files, so that a part has several.
fn small_files() -> BulkEngineSettings {
    BulkEngineSettings {
        table_file_bytes: Some(1),
        ..BulkEngineSettings::default()
    }
}

fn run(
    database: &Path,
    (rows, counters): &(Rows, BulkCounters),
    hook: BulkHook,
    settings: BulkEngineSettings,
) -> Result<(), StorageError> {
    let load = BulkLoad::begin_for_test(database, hook, settings)?;
    let parts = parts(&load, rows);
    let report = load.finish(parts, *counters)?;
    assert_eq!(report.work_folder_left, None);
    Ok(())
}

fn no_hook() -> BulkHook {
    Box::new(|_, _| Ok(()))
}

fn hook_at(step: BulkStep, mut act: impl FnMut(&Path) + 'static) -> BulkHook {
    Box::new(move |reached, path| {
        if reached == step {
            act(path);
        }
        Ok(())
    })
}

fn failing_at(step: BulkStep) -> BulkHook {
    Box::new(move |reached, _| {
        if reached == step {
            Err(StorageError::Io("injected".to_owned()))
        } else {
            Ok(())
        }
    })
}

/// Every row equals the source's, but the identity and `commit_seq`, which is 1.
fn assert_loaded(database: &Path, source: &Rows) {
    let loaded = Database::closed_store_rows_for_test(database).unwrap();
    for ((family, rows), (_, expected)) in loaded.iter().zip(source) {
        if *family != "meta" {
            assert_eq!(rows, expected, "{family}");
            continue;
        }
        assert_eq!(rows.len(), expected.len());
        for ((key, value), (_, other)) in rows.iter().zip(expected) {
            match key.as_slice() {
                k if k == t::M_UUID.as_bytes() => assert_ne!(value, other),
                k if k == t::M_COMMIT_SEQ.as_bytes() => assert_eq!(value, &1u64.to_be_bytes()),
                _ => assert_eq!(value, other, "{}", String::from_utf8_lossy(key)),
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Absent,
    Refused,
    Complete,
}

/// What a closed copy, a shell open and a server open (which creates a missing database) make of
/// the path, in that order.
fn assert_openers(scratch: &Scratch, database: &Path, state: State, source: &Rows) {
    let copy = scratch.path("copy");
    let copied = copy_database(database, &copy);
    assert_eq!(copied.is_ok(), state == State::Complete, "copy: {copied:?}");
    for _ in 0..2 {
        match (Database::open(database), state) {
            (Ok(_), State::Complete) => {}
            // A store the engine made is refused by its families; less than that is no store.
            (Err(error @ StorageError::MigrationRequired { .. }), State::Refused)
                if database.join("CURRENT").exists() =>
            {
                // The words the import's guide tells an unfinished database by.
                let said = error.to_string();
                assert!(said.contains("no on-disk schema found"), "{said}");
            }
            (Err(StorageError::Io(said)), State::Absent | State::Refused)
                if !database.join("CURRENT").exists() =>
            {
                // And these a folder the engine made no store in.
                let store = "not a Grax column-family store";
                assert!(!database.exists() || said.starts_with(store), "{said}");
            }
            (opened, _) => panic!("{state:?}: {:?}", opened.err()),
        }
    }
    match state {
        State::Absent if !database.exists() => drop(Database::create(database).unwrap()),
        State::Absent | State::Refused => {
            assert!(Database::open(database).is_err());
            assert!(Database::create(database).is_err());
        }
        State::Complete => {
            assert_loaded(&copy, source);
            assert_loaded(database, source);
        }
    }
}

/// Uses a published database: write, reopen, backup, closed copy.
fn assert_usable(scratch: &Scratch, database: &Path) {
    let (backup, copy) = (scratch.path("backup"), scratch.path("copy-after"));
    let open = Database::open(database).unwrap();
    open.create_node(vec![LabelId(0)], PropMap::new()).unwrap();
    drop(open);
    let reopened = Database::open(database).unwrap();
    reopened.backup(&backup).unwrap();
    drop(reopened);
    copy_database(database, &copy).unwrap();
    let expected = Database::closed_store_rows_for_test(database).unwrap();
    for other in [backup, copy] {
        assert_eq!(
            Database::closed_store_rows_for_test(&other).unwrap(),
            expected
        );
    }
}

#[test]
fn a_loaded_database_holds_the_rows_and_serves_like_any_other() {
    let scratch = Scratch::new();
    let source = source(&scratch);
    let database = scratch.path("loaded");
    run(&database, &source, no_hook(), small_files()).unwrap();
    assert!(!work_folder(&database).exists());
    assert_loaded(&database, &source.0);
    assert_usable(&scratch, &database);
}

#[test]
fn an_empty_load_is_an_empty_database() {
    let scratch = Scratch::new();
    let database = scratch.path("empty");
    let load = BulkLoad::begin(&database).unwrap();
    load.finish(Vec::new(), BulkCounters::default()).unwrap();
    assert_usable(&scratch, &database);
}

#[test]
fn a_table_file_with_a_filter_ends_after_its_keys() {
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let load = BulkLoad::begin(&database).unwrap();
    let tables = || {
        let names = std::fs::read_dir(work_folder(&database)).unwrap();
        let names = names.map(|entry| entry.unwrap().path());
        names
            .filter(|path| path.extension().is_some_and(|kind| kind == "sst"))
            .count()
    };
    // A file of a family with a filter holds 1,048,576 rows and no more.
    for (family, rows, files) in [
        ("degree", 1_048_576_u64, 1),
        ("nodes", 1_048_577, 2),
        ("out_adj", 1_048_577, 1),
    ] {
        let before = tables();
        let mut writer = load.writer_for_test(family).unwrap();
        for key in 0..rows {
            writer.put(&key.to_be_bytes(), b"v").unwrap();
        }
        writer.finish().unwrap();
        assert_eq!(tables() - before, files, "{family}");
    }
}

#[test]
fn publication_survives_a_manifest_rotation() {
    let scratch = Scratch::new();
    let source = source(&scratch);
    let database = scratch.path("loaded");
    let rotations = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&rotations);
    let settings = BulkEngineSettings {
        max_manifest_bytes: Some(1),
        log_watch: Some(Arc::new(move |line: &str| {
            if line.contains("Switched to new manifest") || line.contains("Created manifest") {
                seen.fetch_add(1, Ordering::Relaxed);
            }
        })),
        ..small_files()
    };
    run(&database, &source, no_hook(), settings).unwrap();
    assert!(rotations.load(Ordering::Relaxed) > 2);
    assert_loaded(&database, &source.0);
    assert_usable(&scratch, &database);
}

/// The child: loads, and ends its process at the step or the engine log line it is given.
#[test]
fn bulk_load_child_entrypoint() {
    let (Ok(at), Ok(dir)) = (
        std::env::var("GRAX_BULK_AT"),
        std::env::var("GRAX_BULK_DIR"),
    ) else {
        return;
    };
    let database = PathBuf::from(dir).join("loaded");
    let scratch = Scratch::new();
    let source = source(&scratch);
    // Best effort: the process ends without running destructors.
    let _ = std::fs::remove_dir_all(&scratch.0);
    let step_at = at.clone();
    let hook: BulkHook = Box::new(move |step, _| {
        if format!("{step:?}") == step_at {
            std::process::abort();
        }
        Ok(())
    });
    let settings = BulkEngineSettings {
        log_watch: Some(Arc::new(move |line: &str| {
            if line.contains(&at) {
                std::process::abort();
            }
        })),
        ..small_files()
    };
    let _ = run(&database, &source, hook, settings);
}

fn abort_child(scratch: &Scratch, at: &str) {
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", ENTRY, "--test-threads=1"])
        .env("GRAX_BULK_AT", at)
        .env("GRAX_BULK_DIR", &scratch.0)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(6), "{at}: {status:?}");
}

#[test]
fn a_process_ended_anywhere_leaves_no_partial_database_that_opens() {
    use BulkStep::*;
    let steps = BulkStep::ALL.map(|step| {
        let state = match step {
            BeforeReserve => State::Absent,
            Reserved => State::Refused,
            Created | WorkFolderMade | BeforeIngest | FamilyIngested | BeforeMeta | AfterMeta
            | BeforeClose | AfterClose | BeforeVerify | AfterVerify | BeforeDrop => State::Refused,
            AfterDrop | BeforeFinalClose | AfterFinalClose => State::Complete,
        };
        (format!("{step:?}"), state)
    });
    // Inside engine calls: partway through the create, after an ingest is recorded, and after the
    // drop is recorded but before the engine writes its options file.
    let inside = [
        // The first line of this kind is the marker's: it is created before the others.
        ("Created column family [", State::Refused),
        ("Created column family [nodes]", State::Refused),
        ("[AddFile]", State::Refused),
        ("Dropped column family with id", State::Complete),
    ]
    .map(|(line, state)| (line.to_owned(), state));
    let reference = Scratch::new();
    let (rows, _) = source(&reference);
    for (at, state) in steps.into_iter().chain(inside) {
        let scratch = Scratch::new();
        let database = scratch.path("loaded");
        abort_child(&scratch, &at);
        println!("ended at {at}: expecting {state:?}");
        // The child's source has another identity, as this one has.
        assert_openers(&scratch, &database, state, &rows);
        if state == State::Complete {
            assert_usable(&scratch, &database);
        }
    }
}

#[test]
fn a_failure_before_publication_removes_both_folders_and_one_after_it_removes_neither() {
    use BulkStep::*;
    let reference = Scratch::new();
    let source = source(&reference);
    for step in BulkStep::ALL {
        let scratch = Scratch::new();
        let database = scratch.path("loaded");
        let error = run(&database, &source, failing_at(step), small_files()).unwrap_err();
        let published = matches!(step, AfterDrop | BeforeFinalClose | AfterFinalClose);
        // Between the close and the reopen the folder is not held open, so it stays.
        let left = step == AfterClose;
        assert_eq!(database.exists(), published || left, "{step:?}");
        assert_eq!(
            error.to_string().contains("left in place"),
            left || published,
            "{step:?}"
        );
        if left {
            assert!(Database::open(&database).is_err());
        }
        assert_eq!(work_folder(&database).exists(), published, "{step:?}");
        assert_eq!(
            error.to_string().contains("is complete, but"),
            published,
            "{step:?}: {error}"
        );
        if published {
            assert_loaded(&database, &source.0);
        }
    }
}

/// Opens the closed, marked store with the engine alone and changes one row of `nodes`.
fn change_nodes(path: &Path, value: Option<&[u8]>, to_bottom: bool) {
    let options = rocksdb::Options::default();
    let families = rocksdb::DB::list_cf(&options, path).unwrap();
    let db = rocksdb::DB::open_cf(&options, path, families).unwrap();
    let nodes = db.cf_handle("nodes").unwrap();
    let (key, _) = db
        .iterator_cf(&nodes, rocksdb::IteratorMode::Start)
        .next()
        .unwrap()
        .unwrap();
    match value {
        Some(value) => db.put_cf(&nodes, &key, value).unwrap(),
        None => db.delete_cf(&nodes, &key).unwrap(),
    }
    db.flush_cf(&nodes).unwrap();
    if to_bottom {
        let mut compaction = rocksdb::CompactOptions::default();
        compaction.set_bottommost_level_compaction(rocksdb::BottommostLevelCompaction::Force);
        db.compact_range_cf_opt(&nodes, None::<&[u8]>, None::<&[u8]>, &compaction);
    }
}

#[test]
fn what_differs_from_what_was_written_stops_the_load() {
    let reference = Scratch::new();
    let source = source(&reference);
    let changes: [fn(&Path); 4] = [
        |path| change_nodes(path, Some(b"other"), false),
        |path| change_nodes(path, None, false),
        // As many rows as written, all in the bottom level.
        |path| change_nodes(path, Some(b"other"), true),
        |path| {
            for entry in std::fs::read_dir(path).unwrap() {
                let file = entry.unwrap().path();
                if file.extension().is_some_and(|e| e == "sst") {
                    let mut bytes = std::fs::read(&file).unwrap();
                    bytes[8] ^= 0xFF;
                    std::fs::write(&file, bytes).unwrap();
                }
            }
        },
    ];
    for (number, change) in changes.into_iter().enumerate() {
        let scratch = Scratch::new();
        let database = scratch.path("loaded");
        let hook = hook_at(BulkStep::AfterClose, change);
        let error = run(&database, &source, hook, BulkEngineSettings::default()).unwrap_err();
        println!("change {number}: {error}");
        assert!(matches!(error, StorageError::Corrupt(_)), "{error:?}");
        // The changed rows are told by their family's digest; a wrong byte by the engine.
        let expected = ["nodes: not what", "engine-reported"][usize::from(number == 3)];
        assert!(error.to_string().contains(expected), "{error}");
        assert!(!database.exists() && !work_folder(&database).exists());
    }
}

#[test]
fn whoever_holds_the_path_first_keeps_it() {
    let reference = Scratch::new();
    let source = source(&reference);
    let scratch = Scratch::new();
    let database = scratch.path("loaded");

    // Another creator takes the name just before the load does.
    let hook = hook_at(BulkStep::BeforeReserve, |path| {
        std::fs::create_dir(path).unwrap();
        std::fs::write(path.join("theirs"), b"theirs").unwrap();
    });
    run(&database, &source, hook, small_files()).unwrap_err();
    assert_eq!(std::fs::read(database.join("theirs")).unwrap(), b"theirs");
    assert!(!work_folder(&database).exists());

    // A path that exists is refused and left as it is.
    let refused = BulkLoad::begin(&database);
    assert!(matches!(refused, Err(StorageError::TargetExists { .. })));
    std::fs::remove_dir_all(&database).unwrap();

    // So is a work folder: the load removes only the database folder it made.
    std::fs::create_dir(work_folder(&database)).unwrap();
    assert!(BulkLoad::begin(&database).is_err());
    assert!(work_folder(&database).exists() && !database.exists());
    std::fs::remove_dir(work_folder(&database)).unwrap();

    // While a load runs, a second load and an open are busy and leave it alone.
    let load = BulkLoad::begin(&database).unwrap();
    for error in [
        BulkLoad::begin(&database).err(),
        Database::open(&database).err(),
    ] {
        assert!(matches!(error, Some(StorageError::DatabaseBusy { .. })));
    }
    let written = parts(&load, &source.0);
    load.finish(written, source.1).unwrap();
    assert_loaded(&database, &source.0);
}

#[test]
fn a_folder_that_replaced_the_loads_own_is_left_alone() {
    let reference = Scratch::new();
    let source = source(&reference);
    use BulkStep::*;
    for step in [
        Reserved,
        AfterClose,
        BeforeDrop,
        BeforeFinalClose,
        AfterFinalClose,
    ] {
        let scratch = Scratch::new();
        let database = scratch.path("loaded");
        let moved = scratch.path("moved");
        let aside = moved.clone();
        let hook = hook_at(step, move |path| {
            std::fs::rename(path, &aside).unwrap();
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join("theirs"), b"theirs").unwrap();
        });
        let error = run(&database, &source, hook, small_files()).unwrap_err();
        let published = matches!(step, BeforeFinalClose | AfterFinalClose);
        let expected = ["no longer ours", "no longer holds"][usize::from(published)];
        assert!(error.to_string().contains(expected), "{error}");
        assert!(!error.to_string().contains("open it"), "{error}");
        assert_eq!(std::fs::read(database.join("theirs")).unwrap(), b"theirs");
        let names: Vec<_> = std::fs::read_dir(&database)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        println!("{step:?}: {names:?}");
        assert_eq!(moved.join("CURRENT").exists(), step != Reserved);
        // From publication on nothing is removed; before it the empty work folder is.
        assert_eq!(work_folder(&database).exists(), published, "{step:?}");
    }
}

#[test]
fn a_dropped_load_removes_what_it_made() {
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    drop(BulkLoad::begin(&database).unwrap());
    assert!(!database.exists() && !work_folder(&database).exists());
}

#[test]
fn rows_out_of_order_and_parts_that_do_not_fit_are_refused() {
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let part = |load: &BulkLoad, keys: &[u8]| {
        let mut writer = load.writer_for_test("nodes").unwrap();
        for key in keys {
            writer.put(&[*key], b"v").unwrap();
        }
        writer.finish().unwrap()
    };

    let load = BulkLoad::begin(&database).unwrap();
    assert!(load.writer_for_test("meta").is_err());
    let mut writer = load.writer_for_test("nodes").unwrap();
    writer.put(b"b", b"v").unwrap();
    for key in [b"b", b"a"] {
        assert!(writer.put(key, b"v").is_err());
    }
    drop(writer);
    drop(load);

    let other = BulkLoad::begin(scratch.path("other")).unwrap();
    let foreign = part(&other, &[1]);
    let mut foreign = Some(foreign);
    for stretches in [
        vec![&[1, 3][..], &[2, 4]],
        vec![&[3, 4], &[1, 2]],
        vec![&[1, 2], &[2, 3]],
        vec![],
    ] {
        let load = BulkLoad::begin(&database).unwrap();
        let mut given: Vec<_> = stretches.iter().map(|keys| part(&load, keys)).collect();
        if given.is_empty() {
            given.extend(foreign.take());
        }
        let error = load.finish(given, BulkCounters::default()).unwrap_err();
        assert!(
            matches!(error, StorageError::InvalidArgument { .. }),
            "{error:?}"
        );
        assert!(!database.exists() && !work_folder(&database).exists());
    }
}

#[test]
fn only_the_loads_own_table_files_leave_the_work_folder() {
    let reference = Scratch::new();
    let source = source(&reference);
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let theirs = work_folder(&database).join("theirs");

    // What someone else puts there stays, and so does the folder, which the report names.
    let planted = theirs.clone();
    let hook = hook_at(BulkStep::BeforeMeta, move |_| {
        std::fs::create_dir(&planted).unwrap();
        std::fs::write(planted.join("kept"), b"kept").unwrap();
    });
    let load = BulkLoad::begin_for_test(&database, hook, small_files()).unwrap();
    let written = parts(&load, &source.0);
    let report = load.finish(written, source.1).unwrap();
    assert_eq!(report.work_folder_left, Some(work_folder(&database)));
    assert_eq!(std::fs::read(theirs.join("kept")).unwrap(), b"kept");
    assert_loaded(&database, &source.0);

    // A file with the next table file's name is refused, and left as it was.
    let database = scratch.path("taken");
    let load = BulkLoad::begin(&database).unwrap();
    let name = work_folder(&database).join("00000000.sst");
    std::fs::write(&name, b"theirs").unwrap();
    let mut writer = load.writer_for_test("nodes").unwrap();
    let error = writer.put(b"a", b"v").unwrap_err();
    assert!(error.to_string().contains("name is taken"), "{error}");
    drop(writer);
    drop(load);
    assert_eq!(std::fs::read(&name).unwrap(), b"theirs");
    assert!(!database.exists());
}

#[test]
fn a_replaced_work_folder_is_neither_written_nor_taken_from() {
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let (work, moved) = (work_folder(&database), scratch.path("moved"));
    let replace = || {
        std::fs::rename(&work, &moved).unwrap();
        std::fs::create_dir(&work).unwrap();
    };

    // Before a new table file.
    let load = BulkLoad::begin(&database).unwrap();
    let mut writer = load.writer_for_test("nodes").unwrap();
    replace();
    assert!(writer.put(b"a", b"v").is_err());
    assert_eq!(std::fs::read_dir(&work).unwrap().count(), 0);
    drop(writer);
    drop(load);
    assert!(work.exists() && !database.exists());

    // Before an ingest.
    std::fs::remove_dir(&work).unwrap();
    std::fs::remove_dir(&moved).unwrap();
    let load = BulkLoad::begin(&database).unwrap();
    let mut writer = load.writer_for_test("nodes").unwrap();
    writer.put(b"a", b"v").unwrap();
    let part = writer.finish().unwrap();
    replace();
    std::fs::write(work.join("00000000.sst"), b"theirs").unwrap();
    load.finish(vec![part], BulkCounters::default())
        .unwrap_err();
    assert_eq!(std::fs::read(work.join("00000000.sst")).unwrap(), b"theirs");
    assert!(moved.join("00000000.sst").exists() && !database.exists());
}

#[test]
fn a_failed_load_removes_no_folder_inside_the_database_and_no_reused_file_name() {
    let reference = Scratch::new();
    let source = source(&reference);
    let scratch = Scratch::new();

    // Another database made inside the target while the load runs.
    let database = scratch.path("loaded");
    let hook: BulkHook = Box::new(|step, path| {
        if step != BulkStep::BeforeMeta {
            return Ok(());
        }
        let child = Database::create(path.join("child")).unwrap();
        child.create_node(Vec::new(), PropMap::new()).unwrap();
        Err(StorageError::Io("injected".to_owned()))
    });
    let error = run(&database, &source, hook, small_files()).unwrap_err();
    assert!(error.to_string().contains("left in place"), "{error}");
    assert!(database.join("CURRENT").exists());
    drop(Database::open(database.join("child")).unwrap());

    // A file at the name of a table file the engine has taken.
    let database = scratch.path("reused");
    let name = work_folder(&database).join("00000000.sst");
    let planted = name.clone();
    let hook: BulkHook = Box::new(move |step, _| {
        if step != BulkStep::FamilyIngested {
            return Ok(());
        }
        std::fs::write(&planted, b"theirs").unwrap();
        Err(StorageError::Io("injected".to_owned()))
    });
    run(&database, &source, hook, small_files()).unwrap_err();
    assert_eq!(std::fs::read(&name).unwrap(), b"theirs");
    assert!(!database.exists());
}

#[test]
fn a_folder_that_cannot_be_checked_is_named_as_such() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let mode = |mode| std::fs::Permissions::from_mode(mode);
    let load = BulkLoad::begin(&database).unwrap();
    std::fs::set_permissions(&database, mode(0o000)).unwrap();
    // The superuser reads it all the same.
    if std::fs::read_dir(&database).is_err() {
        let error = load.finish(Vec::new(), BulkCounters::default());
        let error = error.unwrap_err().to_string();
        assert!(error.contains("could not be checked"), "{error}");
    }
    std::fs::set_permissions(&database, mode(0o700)).unwrap();
}

#[test]
fn a_file_saved_in_the_database_folder_survives_a_failed_load() {
    let reference = Scratch::new();
    let source = source(&reference);
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let hook: BulkHook = Box::new(|step, path| {
        if step != BulkStep::BeforeMeta {
            return Ok(());
        }
        std::fs::write(path.join("people.csv"), b"name").unwrap();
        Err(StorageError::Io("injected".to_owned()))
    });
    let error = run(&database, &source, hook, small_files()).unwrap_err();
    assert!(error.to_string().contains("left in place"), "{error}");
    assert_eq!(std::fs::read(database.join("people.csv")).unwrap(), b"name");
    assert!(database.join("CURRENT").exists());
}

#[test]
fn a_replaced_work_folder_is_not_reported_as_left_over() {
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let work = work_folder(&database);
    let hook: BulkHook = Box::new(move |step, _| {
        if step == BulkStep::AfterDrop {
            std::fs::rename(&work, work.with_extension("moved")).unwrap();
            std::fs::create_dir(&work).unwrap();
        }
        Ok(())
    });
    let load = BulkLoad::begin_for_test(&database, hook, small_files()).unwrap();
    let report = load.finish(Vec::new(), BulkCounters::default()).unwrap();
    assert_eq!(report.work_folder_left, None);
    assert!(work_folder(&database).exists());
}

fn family<'a>(rows: &'a mut Rows, name: &str) -> &'a mut Vec<(Vec<u8>, Vec<u8>)> {
    &mut rows
        .iter_mut()
        .find(|(family, _)| *family == name)
        .unwrap()
        .1
}

/// Each family is what was written, but the families no longer say the same of one graph.
#[test]
fn families_that_disagree_stop_the_load() {
    let reference = Scratch::new();
    let source = source(&reference);
    let number = |n: u64| n.to_be_bytes().to_vec();
    type Change = Box<dyn Fn(&mut Rows)>;
    let value = |name: &'static str, value: Vec<u8>| -> Change {
        Box::new(move |rows| family(rows, name)[0].1 = value.clone())
    };
    let row = |name: &'static str, key: Vec<u8>, value: Vec<u8>| -> Change {
        Box::new(move |rows| family(rows, name).push((key.clone(), value.clone())))
    };
    // Node records as stored: labels, then a count of properties and each key, kind and value.
    let node = |record: &[u8]| value("nodes", record.to_vec());
    let repeated = "a record with a repeated key or a null property";
    let changes: Vec<(Change, &str)> = vec![
        (node(&[1, 0, 2, 0, 2, 0, 0, 2, 0]), repeated),
        (node(&[1, 0, 1, 0, 0]), repeated),
        (node(&[1, 0, 1, 9, 2, 0]), "a node outside the totals"),
        (node(&[2, 0, 0, 0]), "a node record"),
        // One name that is not text, the same in both directions.
        (
            Box::new(|rows| {
                family(rows, "label_fwd")[1].0 = vec![0xff];
                family(rows, "label_rev")[1].1 = vec![0xff];
            }),
            "a name",
        ),
        // One self-loop of two is not counted.
        (value("self_loop_degree", number(1)), "self-loop counts"),
        // Both self-loops counted at another node.
        (
            Box::new(|rows| {
                family(rows, "self_loop_degree")[0].0 = t::k_node_ty(1, 0).to_vec();
            }),
            "self-loop counts",
        ),
        // A relationship counted at another node, with as many in all.
        (
            Box::new(move |rows| {
                let degrees = family(rows, "degree");
                degrees[0].1 = number(2);
                degrees.last_mut().unwrap().1 = number(2);
            }),
            "degrees",
        ),
        (value("out_adj", number(5)), "outgoing adjacency"),
        (value("in_adj", number(5)), "incoming adjacency"),
        // Another type, another node: the keys keep their order.
        (
            Box::new(|rows| family(rows, "out_pair").last_mut().unwrap().0[19] = 1),
            "pairs",
        ),
        (
            Box::new(|rows| family(rows, "label_index")[2].0[11] = 5),
            "label index",
        ),
        (value("stat_label_count", number(4)), "label counts"),
        (
            value("stat_reltype_count", number(4)),
            "relationship type counts",
        ),
        (value("degree", number(2)), "degrees"),
        (value("degree", number(0)), "a count of zero"),
        (
            row("self_loop_degree", t::k_node_ty(1, 0).to_vec(), number(1)),
            "self-loop counts",
        ),
        (value("label_rev", b"z".to_vec()), "label names"),
        (value("propkey_rev", b"z".to_vec()), "property key names"),
        (
            value("reltype_rev", b"z".to_vec()),
            "relationship type names",
        ),
        (row("prop_index", b"x".to_vec(), Vec::new()), "an index key"),
        // An index the load was not told of.
        (
            row("index_jobs", number(0)[4..].to_vec(), number(1)),
            "more index rows than indexes",
        ),
        (
            Box::new(|rows| drop(family(rows, "edges").pop())),
            "the totals",
        ),
    ];
    let refused = |source: &(Rows, BulkCounters), expected: &str| {
        let scratch = Scratch::new();
        let database = scratch.path("loaded");
        let error = run(&database, source, no_hook(), small_files()).unwrap_err();
        assert!(error.to_string().contains(expected), "{expected}: {error}");
        assert!(!database.exists(), "{expected}");
    };
    for (change, expected) in changes {
        let mut changed = source.clone();
        change(&mut changed.0);
        refused(&changed, expected);
    }
    let mut changed = source.clone();
    changed.1.edges_created += 1;
    refused(&changed, "the totals");
    let mut changed = source.clone();
    changed.1.node_count -= 1;
    refused(&changed, "outside the totals");
}

#[test]
fn a_meta_row_other_than_expected_stops_the_load() {
    let reference = Scratch::new();
    let source = source(&reference);
    let changes: [(&str, Option<&[u8]>); 4] = [
        (t::M_NEXT_NODE, Some(&[0, 0, 0, 0, 0, 0, 0, 9])),
        (t::M_UUID, Some(&[1; 16])),
        (t::M_COMMIT_SEQ, None),
        (t::M_MAX_DEGREE_BASELINE, Some(&[0; 8])),
    ];
    for (key, value) in changes {
        let scratch = Scratch::new();
        let database = scratch.path("loaded");
        let hook = hook_at(BulkStep::AfterClose, move |path| {
            let options = rocksdb::Options::default();
            let families = rocksdb::DB::list_cf(&options, path).unwrap();
            let db = rocksdb::DB::open_cf(&options, path, families).unwrap();
            let meta = db.cf_handle("meta").unwrap();
            match value {
                Some(value) => db.put_cf(&meta, key, value).unwrap(),
                None => db.delete_cf(&meta, key).unwrap(),
            }
        });
        let error = run(&database, &source, hook, small_files()).unwrap_err();
        let expected = "does not agree: meta";
        assert!(error.to_string().contains(expected), "{key}: {error}");
    }
}

#[test]
fn each_count_of_an_index_is_checked_by_itself() {
    let scratch = Scratch::new();
    let indexes = [(LabelId(0), PropKeyId(0))];
    let source = source_with_indexes(&scratch, &indexes);
    for (damaged, expected) in [
        (None, ""),
        (Some("stat_index_entry_count"), "index entry counts"),
        (Some("stat_index_distinct_count"), "distinct value counts"),
        (Some("stat_index_value_count"), "value counts"),
    ] {
        let mut rows = source.0.clone();
        if let Some(damaged) = damaged {
            let (_, rows) = rows.iter_mut().find(|(name, _)| *name == damaged).unwrap();
            rows[0].1 = 99u64.to_be_bytes().to_vec();
        }
        let database = scratch.path(&format!("loaded{}", damaged.unwrap_or_default()));
        let load = BulkLoad::begin(&database).unwrap();
        let parts = parts(&load, &rows);
        let ended = load.finish_indexed(parts, source.1, indexes.to_vec());
        match damaged {
            None => drop(ended.unwrap()),
            Some(_) => {
                let error = ended.unwrap_err().to_string();
                assert!(error.ends_with(expected), "{expected}: {error}");
            }
        }
    }
}

#[test]
fn an_index_of_a_name_that_is_not_there_is_refused() {
    let scratch = Scratch::new();
    let source = source(&scratch);
    for index in [(LabelId(2), PropKeyId(0)), (LabelId(0), PropKeyId(1))] {
        let database = scratch.path("loaded");
        let load = BulkLoad::begin(&database).unwrap();
        let parts = parts(&load, &source.0);
        let mut counters = source.1;
        (counters.next_index, counters.next_index_job) = (1, 1);
        let refused = load.finish_indexed(parts, counters, vec![index]);
        let error = refused.unwrap_err().to_string();
        assert!(error.ends_with("the names of the indexes"), "{error}");
        assert!(!database.exists());
    }
}
