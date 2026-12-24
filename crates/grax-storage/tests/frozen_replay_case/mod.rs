//! One case of the replay at a chosen node count, with the log that tells its outcomes apart.
//!
//! A case's log ends its work with one `RESULT` line. `PASS`: the store held what the workload
//! expects. `DIFFERENCE`: it did not. `ERROR` or `PANIC`: an operation failed and nothing is said
//! about the store. No `RESULT` line: the process stopped before it could give one. A store that
//! did not pass stays where it was built and is copied beside the log.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use grax_core::PropMap;
use grax_storage::Database;
use rocksdb_spike_workload::{bootstrap_summary, Manifest, PayloadKind, Regime};

use crate::mapping::{self, Fault};
use crate::observe::{self, Observer};
use crate::projection::{self, Bootstrap, EDGES};

/// A payload shape written by one of the two paths.
pub struct Case {
    pub name: &'static str,
    pub payload: PayloadKind,
    pub regime: Regime,
    pub setting: u64,
}

pub const IMDB_EDGE_BY_EDGE: Case = Case {
    name: "imdb_edge_by_edge",
    payload: PayloadKind::ImdbThreeProperty,
    regime: Regime::Server,
    setting: 32,
};
pub const IMDB_BULK: Case = Case {
    name: "imdb_bulk_ingest",
    payload: PayloadKind::ImdbThreeProperty,
    regime: Regime::Ingest,
    setting: 1_000,
};
pub const GRAXBENCH_EDGE_BY_EDGE: Case = Case {
    name: "graxbench_edge_by_edge",
    payload: PayloadKind::GraxbenchOneProperty,
    regime: Regime::Server,
    setting: 32,
};
pub const GRAXBENCH_BULK: Case = Case {
    name: "graxbench_bulk_ingest",
    payload: PayloadKind::GraxbenchOneProperty,
    regime: Regime::Ingest,
    setting: 1_000,
};

/// A fault put into a case by the tests of this module.
#[derive(Clone, Copy, PartialEq)]
pub enum Plant {
    Nothing,
    /// A node already in the store, so that every bootstrap id is off.
    StrayNode,
    /// One byte of one edge record, as read back.
    ChangedRecord,
    /// The process ends after the write.
    Abort,
}

/// Where stores are built, and where logs and the copies of kept stores go. The logs belong on a
/// disk that survives the machine stopping.
pub struct Folders {
    pub stores: PathBuf,
    pub logs: PathBuf,
}

/// Held while a case has a store, so that the process never holds two.
static ONE_STORE: Mutex<()> = Mutex::new(());

/// Run `case` on `node_count` nodes and return its `RESULT` line. It panics, having built nothing,
/// if the case already has a log.
pub fn run_case(node_count: u64, case: &Case, folders: &Folders, plant: Plant) -> String {
    let _one_store = ONE_STORE.lock().unwrap_or_else(PoisonError::into_inner);
    fs::create_dir_all(&folders.logs).expect("the log folder");
    let mut log = Log(OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(folders.logs.join(format!("{}.log", case.name)))
        .expect("a new log: a case is not run again over its log"));
    log.line(&format!(
        "case {} nodes {node_count} edges {EDGES}",
        case.name
    ));

    let store = folders.stores.join(case.name);
    // A store already there is not this run's: it is neither removed nor copied.
    let taken = store.exists();
    let ran = catch_unwind(AssertUnwindSafe(|| {
        replay_into(node_count, case, &store, &mut log, plant)
    }));
    let result = match ran {
        Ok(Ok(())) => "RESULT PASS".to_string(),
        Ok(Err(Fault::Differs(found))) => format!("RESULT DIFFERENCE: {found}"),
        Ok(Err(Fault::Failed(error))) => format!("RESULT ERROR: {error}"),
        Err(panic) => {
            let text = panic.downcast_ref::<&str>().copied();
            let text = text.or_else(|| panic.downcast_ref::<String>().map(String::as_str));
            format!("RESULT PANIC: {}", text.unwrap_or("no message"))
        }
    };
    log.line(&result);

    if taken || !store.exists() {
        return result;
    }
    if result == "RESULT PASS" {
        match fs::remove_dir_all(&store) {
            Ok(()) => log.line("store removed"),
            Err(error) => log.line(&format!("REMOVE FAILED: {}: {error}", store.display())),
        }
    } else {
        let copy = folders.logs.join(format!("{}-store", case.name));
        match copy_folder(&store, &copy) {
            Ok(()) => log.line(&format!("kept store copied to {}", copy.display())),
            Err(error) => log.line(&format!(
                "COPY FAILED: {error}; the store is still at {}",
                store.display()
            )),
        }
    }
    result
}

/// Build the store, write the case's edges, reopen it and compare everything.
fn replay_into(
    node_count: u64,
    case: &Case,
    store: &Path,
    log: &mut Log,
    plant: Plant,
) -> Result<(), Fault> {
    fs::create_dir_all(store.parent().expect("a store folder has a parent")).map_err(failed)?;
    let db = Database::create(store)?;
    if plant == Plant::StrayNode {
        db.create_node(Vec::new(), PropMap::new())?;
    }
    let edges = projection::prefix_edges(node_count).map_err(Fault::Failed)?;
    let initial = mapping::bootstrap_nodes(&db, node_count)?;
    log.line("bootstrapped");
    let replay = projection::replay(
        node_count,
        &edges,
        case.payload,
        case.regime,
        case.setting,
        initial,
        None,
    )
    .map_err(Fault::Failed)?;
    let commits = mapping::write_transactions(&db, &replay.transactions, case.payload)?;
    log.line("written");
    if plant == Plant::Abort {
        std::process::abort();
    }
    db.close().map_err(failed)?;
    let db = Database::open(store)?;
    log.line("reopened");

    observe::grouping(&replay, node_count, None, &commits, db.commit_seq()?)
        .map_err(Fault::Differs)?;
    let mut rows = db.store_rows_for_test()?;
    if plant == Plant::ChangedRecord {
        for (family, rows) in &mut rows {
            if *family == "edges" {
                rows[3].1[0] ^= 1;
            }
        }
    }
    let sequence = replay.report.physical_commits.final_commit_sequence;
    let mut observer =
        Observer::new(case.payload, node_count, &edges, sequence).map_err(Fault::Failed)?;
    for (family, rows) in rows {
        observer.family(family, rows).map_err(Fault::Differs)?;
    }
    let seen = observer
        .finish(&replay.report.expected_graph_state)
        .map_err(Fault::Differs)?;
    let expected = expected_bootstrap(node_count).map_err(Fault::Failed)?;
    if seen != expected {
        return Err(Fault::Differs(format!(
            "bootstrap: expected {expected:?}, observed {seen:?}"
        )));
    }
    log.line("compared");
    db.close().map_err(failed)?;
    Ok(())
}

/// The bootstrap figures: the workload crate's own on the frozen domain, which is the only one it
/// gives them for, and its formula elsewhere.
fn expected_bootstrap(node_count: u64) -> Result<Bootstrap, String> {
    let manifest = Manifest::frozen();
    if node_count != manifest.node_count()? {
        return projection::bootstrap(node_count);
    }
    let summary = bootstrap_summary(&manifest)?;
    Ok(Bootstrap {
        node_count: summary.node_count,
        next_node_id: summary.next_node_id,
        node_table_bytes: summary.node_table_bytes,
        metadata_bytes: summary.metadata_mutation_bytes,
    })
}

fn failed(error: impl std::fmt::Display) -> Fault {
    Fault::Failed(error.to_string())
}

/// The case log. Every line reaches the disk before the work goes on.
struct Log(File);

impl Log {
    fn line(&mut self, line: &str) {
        writeln!(self.0, "{line}")
            .and_then(|()| self.0.sync_data())
            .expect("the log must be writable");
    }
}

/// Copy a store's folder to a new folder.
fn copy_folder(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_folder(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), &target)?;
            File::open(&target)?.sync_all()?;
        }
    }
    Ok(())
}
