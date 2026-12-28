//! An import that is stopped from outside, and one that meets another of the same database.
#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use grax_core::CancellationToken;
use grax_import::{
    import, GroupKind, ImportCounts, ImportReport, ImportSettings, ImportStep, IndexName,
    LoadError, Options, Source, Spaces,
};
use grax_storage::Database;

const STEPS: [ImportStep; 8] = [
    ImportStep::Nodes,
    ImportStep::Relationships,
    ImportStep::Joins,
    ImportStep::Indexes,
    ImportStep::Edges,
    ImportStep::Adjacencies,
    ImportStep::Pairs,
    ImportStep::Publish,
];
const DIR: &str = "GRAX_STOPPED_DIR";
/// The step the child ends its process at; without it the child imports and says how that went.
const AT: &str = "GRAX_STOPPED_AT";
/// What the child ends with when its import is refused.
const REFUSED: i32 = 3;

struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let name = format!("grax-stopped-{}-{tag}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        fs::create_dir(&folder).unwrap();
        fs::create_dir(folder.join("temp")).unwrap();
        let mut nodes = "id:ID,:LABEL,name\n".to_owned();
        let mut relationships = ":START_ID,:END_ID,:TYPE,w:int\n".to_owned();
        for node in 0..200 {
            nodes += &format!("{node},A,n{node}\n");
            relationships += &format!("{node},{},T,{node}\n", (node * 7) % 200);
        }
        fs::write(folder.join("nodes.csv"), nodes).unwrap();
        fs::write(folder.join("relationships.csv"), relationships).unwrap();
        Self(folder)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Imports the files of `folder` into its `db`, with the sorts below its `temp`.
fn run(folder: &Path, progress: &dyn Fn(ImportStep)) -> Result<ImportReport, LoadError> {
    let mut spaces = Spaces::default();
    let mut open = |name: &str, kind| {
        let options = Options::default();
        vec![Source::open(vec![folder.join(name)], kind, options, &mut spaces).unwrap()]
    };
    let nodes = open("nodes.csv", GroupKind::Nodes { labels: Vec::new() });
    let rel_type = None;
    let relationships = open("relationships.csv", GroupKind::Relationships { rel_type });
    let index = IndexName {
        label: "A".to_owned(),
        property: "name".to_owned(),
    };
    let settings = ImportSettings {
        memory: 1 << 30,
        threads: 2,
        cancel: &CancellationToken::new(),
        progress,
        counts: &ImportCounts::default(),
        temp: Some(&folder.join("temp")),
        free: &|_| Ok(u64::MAX),
        room: &|_| {},
        require_room: true,
        skip: None,
    };
    let database = folder.join("db");
    import(
        &database,
        nodes,
        relationships,
        &spaces,
        &[index],
        &settings,
    )
}

/// Not a test of its own: the body of the child process.
#[test]
fn child_entrypoint() {
    let Some(folder) = std::env::var_os(DIR) else {
        return;
    };
    let at = std::env::var(AT).ok();
    let outcome = run(Path::new(&folder), &|step| {
        if Some(step.to_string()) == at {
            std::process::abort();
        }
    });
    std::process::exit(match outcome {
        Ok(_) => 0,
        Err(_) => REFUSED,
    });
}

/// Runs the child on `folder` and returns how it ended.
fn child(folder: &Path, at: Option<ImportStep>) -> ExitStatus {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["--exact", "child_entrypoint", "--test-threads=1"]);
    command.env(DIR, folder);
    if let Some(step) = at {
        command.env(AT, step.to_string());
    }
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = command.spawn().unwrap();
    let until = Instant::now() + Duration::from_secs(120);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= until {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child did not end");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn assert_aborted(status: ExitStatus, step: ImportStep) {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        const SIGABRT: i32 = 6;
        assert_eq!(status.signal(), Some(SIGABRT), "{step}: {status}");
    }
    #[cfg(not(unix))]
    assert!(!status.success(), "{step}: {status}");
}

fn assert_complete(database: &Path) {
    drop(Database::open(database).expect("the database opens"));
}

#[test]
fn a_process_ended_at_any_step_leaves_no_database_that_opens() {
    for step in STEPS {
        let scratch = Scratch::new(&format!("ended-{step}"));
        let folder = &scratch.0;
        assert_aborted(child(folder, Some(step)), step);

        let database = folder.join("db");
        let sorts = folder.join("temp/db.import-sorts");
        let mut left = vec![database.clone(), folder.join("db.import-tmp")];
        // The sorts are done with, and their folder gone, before the database is published.
        match step {
            ImportStep::Publish => assert!(!sorts.exists()),
            _ => left.push(sorts),
        }
        for path in &left {
            assert!(path.is_dir(), "{step}: {path:?}");
        }
        assert!(Database::open(&database).is_err(), "{step}");
        // What is left is not taken over, and is as it was afterwards.
        assert!(run(folder, &|_| {}).is_err(), "{step}");
        assert!(left.iter().all(|path| path.is_dir()), "{step}");
        // With it removed, the same import goes through.
        for path in &left {
            fs::remove_dir_all(path).unwrap();
        }
        run(folder, &|_| {}).unwrap_or_else(|error| panic!("{step}: {error}"));
        assert_complete(&database);
    }
}

#[test]
fn a_second_import_of_the_same_database_leaves_the_first_alone() {
    let scratch = Scratch::new("second");
    let folder = &scratch.0;
    let refused = std::cell::Cell::new(0);
    // While the first is under way, one in this process and one in another.
    let report = run(folder, &|step| {
        if !matches!(step, ImportStep::Nodes | ImportStep::Publish) {
            return;
        }
        assert!(run(folder, &|_| {}).is_err(), "{step}");
        assert_eq!(child(folder, None).code(), Some(REFUSED), "{step}");
        refused.set(refused.get() + 1);
    });
    let report = report.unwrap();
    assert_eq!(refused.get(), 2);
    assert_eq!((report.nodes, report.relationships), (200, 200));
    assert_eq!(report.work_folder_left, None);
    assert_eq!(report.sort_folder_left, None);
    assert_complete(&folder.join("db"));
}
