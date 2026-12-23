//! Scratch directories, bounded child processes and the small workload of the open-record tests.

// Each test binary that includes this module uses part of it.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use grax_core::{LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{Database, SegmentOutcome};

const CHILD_BOUND: Duration = Duration::from_secs(60);
pub const SCENARIO: &str = "GRAX_RECORD_SCENARIO";
pub const DIR: &str = "GRAX_RECORD_DIR";

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A directory of this test's own, removed on drop.
pub struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new() -> Self {
        let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "grax-record-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs the test `entry` of this binary as a child with `scenario` and `dir`, for at most a minute.
pub fn run_child(entry: &str, scenario: &str, dir: &Path) -> ExitStatus {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", entry, "--nocapture", "--test-threads=1"])
        .env(SCENARIO, scenario)
        .env(DIR, dir)
        .stdout(Stdio::null())
        .spawn()
        .expect("spawn the child");
    let deadline = Instant::now() + CHILD_BOUND;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child {scenario} did not end within {CHILD_BOUND:?}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The child ended by its own abort, the test's stand-in for a kill: nothing was closed.
pub fn assert_aborted(status: ExitStatus) {
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(6), "ended by SIGABRT: {status:?}");
}

/// The first batch of commits: two nodes, an edge and an index, so most families hold rows.
pub fn first_batch(db: &Database) {
    let props = |n| PropMap::from([(PropKeyId(1), Value::Int(n))]);
    let a = db.create_node(vec![LabelId(1)], props(1)).unwrap();
    let b = db.create_node(vec![LabelId(2)], props(2)).unwrap();
    db.create_edge(a, b, RelTypeId(1), PropMap::new()).unwrap();
    let job = db.create_index(LabelId(1), PropKeyId(1)).unwrap();
    while matches!(
        db.run_index_job_segment(job, 16).unwrap(),
        SegmentOutcome::Progressed
    ) {}
}

/// A later batch that changes rows of the first.
pub fn second_batch(db: &Database) {
    let c = db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    db.create_edge(NodeId(0), c, RelTypeId(2), PropMap::new())
        .unwrap();
    db.set_node_prop(NodeId(0), PropKeyId(1), Value::Int(3))
        .unwrap();
}

/// Every row of every family but the store's own identity, as comparable text.
pub fn rows(db: &Database) -> String {
    let mut rows = db.store_rows_for_test().unwrap();
    for (family, entries) in &mut rows {
        if *family == "meta" {
            entries.retain(|(key, _)| key != b"uuid");
        }
    }
    format!("{rows:?}")
}
