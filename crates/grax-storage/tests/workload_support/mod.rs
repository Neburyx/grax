//! A workload harness parameterised by a configuration, so the gate tests and a later evidence
//! runner share one body. It is test code: it samples from a thread of its own, holds no
//! production hook, keeps no timing and starts no process of the measured kind.
//!
//! Limits, stated where they matter: the gate configuration is a minimum budget only; resident
//! readings are injected, or read from `/proc/self/status` on Linux only; the sampler's cadence
//! misses peaks shorter than itself (the step samples cover the peaks a workload creates); samples
//! are not snapshots; the write-buffer overshoot is an observation of a workload, not a bound.
#![allow(dead_code)]

use crate::commit_matrix::process::Published;
use grax_core::{MemoryOwner, PropKeyId, Value};
use grax_storage::{
    assess, resident_size, AssessOptions, Availability, CommitEffects, ConformanceReport,
    ConformanceSample, Database, EffectsSink, FindingKind, MemoryConfig, PressureKind,
    ResidentSize, Row, RowOutcome, StorageError, TraversalScanProduct, Verdict, WriteLimits,
};
use grax_testkit::{RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The label of every sample the sampler thread takes.
pub const SAMPLER: &str = "sampler";
pub const MIB: usize = 1 << 20;
/// Exit code of a child that ran its whole scenario.
pub const DONE: i32 = 42;
/// The longest a workload may run before it is killed.
pub const WORKLOAD_BOUND: Duration = Duration::from_secs(30);

struct Discard;
impl EffectsSink for Discard {
    fn consume(&self, _effects: CommitEffects) {}
}

/// What a workload runs against; the body of a workload names no size of its own.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub total_ceiling: usize,
    pub store_cache: usize,
    pub max_write_bytes: u64,
    pub sample_every: Duration,
    /// The resident reading used where the platform has no source.
    pub injected_resident: u64,
}

impl Config {
    /// The minimum budget: a 16 MiB store (a 4 MiB write-buffer limit) in a 64 MiB ceiling, with
    /// an 8 MiB write bound.
    pub fn gate() -> Self {
        Config {
            total_ceiling: 64 * MIB,
            store_cache: 16 * MIB,
            max_write_bytes: (8 * MIB) as u64,
            sample_every: Duration::from_millis(25),
            injected_resident: (48 * MIB) as u64,
        }
    }

    pub fn memory(&self) -> MemoryConfig {
        MemoryConfig {
            total_ceiling: self.total_ceiling,
            store_cache: self.store_cache,
            ..MemoryConfig::default()
        }
    }

    pub fn limits(&self) -> WriteLimits {
        WriteLimits {
            max_write_bytes: self.max_write_bytes,
            ..WriteLimits::default()
        }
    }

    /// A fresh database with the engine recording statistics, so flush requests can be counted.
    pub fn create(&self, path: &std::path::Path) -> Database {
        Database::create_recording_statistics_for_test(
            path,
            self.limits(),
            self.memory(),
            Box::new(Discard),
        )
        .expect("create")
    }

    /// The write-buffer limit this configuration implies (a quarter of the store budget).
    pub fn write_buffer_limit(&self) -> usize {
        self.store_cache / 4
    }

    /// The process's own resident size: read on Linux, the injected figure elsewhere. A failed
    /// Linux read is returned as it is.
    pub fn resident(&self) -> ResidentSize {
        match resident_size() {
            Ok(Availability::NotExposed(_)) => Ok(Availability::Available(self.injected_resident)),
            other => other,
        }
    }
}

/// The samples a workload collects, from its own steps and from the sampler thread.
#[derive(Clone)]
pub struct Recorder {
    config: Config,
    samples: Arc<Mutex<Vec<ConformanceSample>>>,
    pub baseline: Arc<ResidentSize>,
}

impl Recorder {
    /// Reads the resident baseline; call it before the first open.
    pub fn new(config: Config) -> Self {
        Recorder {
            config,
            samples: Arc::default(),
            baseline: Arc::new(config.resident()),
        }
    }

    pub fn sample(&self, db: &Database, label: &str) {
        let sample = db.conformance_sample(label, self.config.resident());
        self.samples.lock().unwrap().push(sample);
    }

    /// Assesses everything recorded; a resident reading is required.
    pub fn report(&self) -> ConformanceReport {
        let baseline = match &*self.baseline {
            Ok(figure) => Ok(*figure),
            Err(error) => Err(StorageError::Io(error.to_string())),
        };
        let options = AssessOptions {
            baseline_resident: baseline,
            require_resident: true,
        };
        assess(&options, &self.samples.lock().unwrap())
    }

    /// Every recorded sample's signals, for a scan of what was raised.
    pub fn raised(&self, kind: PressureKind) -> usize {
        self.samples
            .lock()
            .unwrap()
            .iter()
            .filter(|s| match s.engine() {
                grax_storage::EngineObservation::Live { pressure, .. } => {
                    pressure.signals.iter().any(|signal| signal.kind == kind)
                }
                _ => false,
            })
            .count()
    }
}

/// A thread that samples a database at a fixed cadence until it is finished.
pub struct Sampler {
    stop: Arc<AtomicBool>,
    handle: std::thread::JoinHandle<()>,
}

impl Sampler {
    /// Returns once the thread has recorded its first sample, so the series always holds at
    /// least one taken by the sampler thread, with no reliance on timing.
    pub fn spawn(db: &Database, recorder: &Recorder, every: Duration) -> Self {
        let (db, recorder) = (db.clone(), recorder.clone());
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let (first, started) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            recorder.sample(&db, SAMPLER);
            first.send(()).expect("the starter waits");
            while !flag.load(Ordering::Acquire) {
                std::thread::sleep(every);
                recorder.sample(&db, SAMPLER);
            }
        });
        started.recv().expect("the sampler's first sample");
        Sampler { stop, handle }
    }

    /// Stops and joins the thread, which drops its database handle.
    pub fn finish(self) {
        self.stop.store(true, Ordering::Release);
        self.handle.join().expect("the sampler thread");
    }
}

/// Fails on a `Defect` or an `Incomplete` and prints every drift row and what is not covered.
pub fn assert_conforms(name: &str, report: &ConformanceReport) {
    println!(
        "{name}: {} samples, verdict {:?}",
        report.labels.len(),
        report.verdict
    );
    for row in &report.rows {
        if let RowOutcome::Drift { .. } | RowOutcome::Defect { .. } = row.outcome {
            println!(
                "  drift/defect: sample {} {:?} {:?}",
                row.sample, row.row, row.outcome
            );
        }
    }
    for row in &report.rows {
        if let RowOutcome::Unread(reason) = &row.outcome {
            println!("  unread: sample {} {:?}: {reason}", row.sample, row.row);
        }
    }
    for finding in &report.findings {
        println!("  finding: {finding:?}");
    }
    for line in report.not_covered {
        println!("  not covered: {line}");
    }
    assert!(
        matches!(report.verdict, Verdict::Conforms | Verdict::Drift),
        "{name}: {:?} (rows and findings are printed above)",
        report.verdict
    );
    assert!(
        !report.findings.iter().any(|f| matches!(
            f.kind,
            FindingKind::Unsignalled(_) | FindingKind::ClassificationMismatch(_)
        )),
        "{name}: {:?}",
        report.findings
    );
}

/// The figure a row compared or read, when it has one.
fn figure(outcome: &RowOutcome) -> Option<u64> {
    match outcome {
        RowOutcome::WithinBound { observed, .. }
        | RowOutcome::Drift { observed, .. }
        | RowOutcome::Defect { observed, .. } => Some(*observed),
        RowOutcome::Reading(value) => Some(*value),
        _ => None,
    }
}

/// The figures of one row over the samples whose label ends in `suffix` (all when empty), read
/// from the assessed report and nowhere else.
pub fn row_figures(report: &ConformanceReport, row: Row, suffix: &str) -> Vec<u64> {
    report
        .rows
        .iter()
        .filter(|r| r.row == row && report.labels[r.sample].ends_with(suffix))
        .filter_map(|r| figure(&r.outcome))
        .collect()
}

/// The series holds a sample taken by the sampler thread.
pub fn assert_sampler_ran(report: &ConformanceReport) {
    assert!(
        report.labels.iter().any(|label| label == SAMPLER),
        "no sample came from the sampler thread: {:?}",
        report.labels
    );
}

/// Prints the manager figures after a commit and after settling, and the highest pinned usage,
/// all from the assessed series (recorded, not asserted).
pub fn print_memory_figures(report: &ConformanceReport) {
    let after_commit = row_figures(report, Row::WriteBufferUsage, "-commit");
    let settled = row_figures(report, Row::WriteBufferUsage, "-settled");
    println!(
        "manager usage: peak after a commit {:?}, lowest after settling {:?}; highest pinned usage {:?}",
        after_commit.iter().max(),
        settled.iter().min(),
        row_figures(report, Row::PinnedUsage, "").iter().max()
    );
}

/// The manager was over its limit in a sample taken straight after a commit: a drift row in the
/// assessed series.
pub fn assert_overshoot_recorded(report: &ConformanceReport) {
    let drifted = report.rows.iter().any(|r| {
        r.row == Row::WriteBufferUsage
            && matches!(r.outcome, RowOutcome::Drift { .. })
            && report.labels[r.sample].ends_with("-commit")
    });
    assert!(
        drifted,
        "no post-commit sample shows the manager over its limit"
    );
}

/// The varint length of a byte-string length in a node record.
fn varint_len(mut value: usize) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

/// The logical write cost of a node with no label and one byte-string property of `len` bytes:
/// 29 bytes for an empty value, then the value and its length prefix.
pub fn node_cost(len: usize) -> u64 {
    (len + 28 + varint_len(len)) as u64
}

/// Stages one such node.
pub fn stage_node(txn: &grax_storage::WriteTxn<'_>, len: usize) {
    let props = BTreeMap::from([(PropKeyId(1), Value::Bytes(vec![7u8; len]))]);
    txn.create_node(vec![], props).expect("create node");
}

/// The bytes the write lane has charged so far.
pub fn overlay(db: &Database) -> u64 {
    db.governor().in_use_by(MemoryOwner::WriteOverlay) as u64
}

/// A plan of `count` nodes of `len` bytes, then optionally one last node of `last` bytes.
pub struct Plan {
    pub count: usize,
    pub len: usize,
    pub last: Option<usize>,
}

impl Plan {
    pub fn cost(&self) -> u64 {
        self.count as u64 * node_cost(self.len) + self.last.map_or(0, node_cost)
    }
}

/// The value size of the last node that brings `count` nodes of `len` bytes to exactly `bound`
/// bytes of logical cost.
pub fn last_value_for(bound: u64, count: usize, len: usize) -> usize {
    let remaining = bound - count as u64 * node_cost(len);
    let mut value = remaining as usize - 31;
    while node_cost(value) > remaining {
        value -= 1;
    }
    while node_cost(value + 1) <= remaining {
        value += 1;
    }
    assert_eq!(
        node_cost(value),
        remaining,
        "no value size makes the total exact"
    );
    value
}

/// What one designated write transaction showed.
#[derive(Debug)]
pub struct TxnWitness {
    pub name: &'static str,
    pub staged_cost: u64,
    pub peak_overlay: u64,
    pub floor_after: usize,
}

/// Stages one planned transaction in groups of eight nodes, sampling after each group, reads the
/// peak overlay after the last, commits, and samples straight after the commit. Returns the peak.
pub fn stage_and_commit(db: &Database, recorder: &Recorder, name: &str, plan: &Plan) -> u64 {
    let txn = db.begin_write().expect("begin");
    let stage = format!("{name}-stage");
    for step in 0..plan.count {
        stage_node(&txn, plan.len);
        if step % 8 == 7 {
            recorder.sample(db, &stage);
        }
    }
    if let Some(last) = plan.last {
        stage_node(&txn, last);
    }
    let peak_overlay = overlay(db);
    recorder.sample(db, &stage);
    txn.commit().expect("every commit succeeds");
    recorder.sample(db, &format!("{name}-commit"));
    peak_overlay
}

/// One designated write transaction, with its reservation checked at the end.
pub fn run_txn(
    db: &Database,
    recorder: &Recorder,
    name: &'static str,
    plan: &Plan,
    floor: usize,
) -> TxnWitness {
    let peak_overlay = stage_and_commit(db, recorder, name, plan);
    let floor_after = db.governor().in_use();
    assert_eq!(
        floor_after, floor,
        "{name}: the reservation was released at the commit"
    );
    TxnWitness {
        name,
        staged_cost: plan.cost(),
        peak_overlay,
        floor_after,
    }
}

/// The writes at the bound named by the configuration: four transactions of at least 90% of it,
/// one exactly at it, one concentrating more than the write-buffer limit in the nodes family.
pub fn run_writes(config: &Config, db: &Database, recorder: &Recorder) -> Vec<TxnWitness> {
    let bound = config.max_write_bytes;
    let len = 256 * 1024;
    let each = node_cost(len);
    let floor = db.governor().in_use();
    let limit = config.write_buffer_limit();
    let mut witnesses = Vec::new();

    // (a) four transactions each at least 90% of the bound.
    let count_a = (bound * 9 / 10).div_ceil(each) as usize;
    for _ in 0..4 {
        witnesses.push(run_txn(
            db,
            recorder,
            "near-bound",
            &Plan {
                count: count_a,
                len,
                last: None,
            },
            floor,
        ));
    }
    // (b) one exactly at the bound.
    let count_b = (bound / each) as usize;
    let last = last_value_for(bound, count_b, len);
    witnesses.push(run_txn(
        db,
        recorder,
        "at-bound",
        &Plan {
            count: count_b,
            len,
            last: Some(last),
        },
        floor,
    ));
    // (c) one holding more than the write-buffer limit (and two MiB more) in nodes.
    let count_c = (limit + 2 * MIB).div_ceil(len);
    witnesses.push(run_txn(
        db,
        recorder,
        "over-buffer",
        &Plan {
            count: count_c,
            len,
            last: None,
        },
        floor,
    ));

    for w in &witnesses {
        match w.name {
            "near-bound" => assert!(w.peak_overlay * 10 >= bound * 9, "{w:?}"),
            "at-bound" => assert_eq!((w.staged_cost, w.peak_overlay), (bound, bound), "{w:?}"),
            _ => assert_eq!(w.peak_overlay, w.staged_cost, "{w:?}"),
        }
    }
    db.settle_background_work_for_test()
        .expect("flushes settle");
    recorder.sample(db, "after-writes-settled");
    witnesses
}

/// What the readers workload showed.
#[derive(Debug)]
pub struct ReadersWitness {
    pub cycles: usize,
    pub requests: Vec<u64>,
}

const SEED_NODES: u64 = 128;
const CONSUMED: usize = 3;
const MAX_CYCLES: usize = 40;
const SUCCESSIVE: usize = 3;

/// Four readers hold cursors while writes carry on until the manager has asked for flushes on
/// three successive settled cycles, at most 40.
pub fn run_readers(config: &Config, db: &Database, recorder: &Recorder) -> ReadersWitness {
    let seed = Plan {
        count: SEED_NODES as usize,
        len: 1024,
        last: None,
    };
    stage_and_commit(db, recorder, "seed", &seed);
    let views: Vec<_> = (0..4)
        .map(|_| db.snapshot_read().expect("snapshot"))
        .collect();
    let mut cursors: Vec<_> = views
        .iter()
        .map(|view| view.all_nodes_cursor(None).expect("cursor"))
        .collect();
    for cursor in &mut cursors {
        let first: Vec<u64> = (0..CONSUMED)
            .map(|_| cursor.next().unwrap().unwrap())
            .collect();
        assert_eq!(first, (0..CONSUMED as u64).collect::<Vec<_>>());
    }
    recorder.sample(db, "readers-held");

    let len = 256 * 1024;
    let count = (config.write_buffer_limit() + 2 * MIB).div_ceil(len);
    let mut requests = vec![db.manager_flush_requests_for_test()];
    let mut streak = 0;
    while streak < SUCCESSIVE && requests.len() <= MAX_CYCLES {
        let cycle = Plan {
            count,
            len,
            last: None,
        };
        stage_and_commit(db, recorder, "cycle", &cycle);
        db.settle_background_work_for_test()
            .expect("flushes settle");
        recorder.sample(db, "cycle-settled");
        let now = db.manager_flush_requests_for_test();
        streak = if now > *requests.last().unwrap() {
            streak + 1
        } else {
            0
        };
        requests.push(now);
    }
    assert!(
        streak >= SUCCESSIVE,
        "no three successive cycles with a flush request in {} cycles: {requests:?}",
        requests.len() - 1
    );

    // The cursors were unfinished throughout and still see exactly their snapshot.
    for (view, cursor) in views.iter().zip(cursors) {
        let rest: Vec<u64> = cursor.map(|id| id.unwrap()).collect();
        assert_eq!(rest, (CONSUMED as u64..SEED_NODES).collect::<Vec<_>>());
        assert_eq!(view.node_count().unwrap(), SEED_NODES);
    }
    println!("flush requests per cycle: {requests:?}");
    ReadersWitness {
        cycles: requests.len() - 1,
        requests,
    }
}

/// Runs the test binary's `entry` as a child with `scenario`, bounded and killed if it runs over,
/// and returns what it printed. The log is removed with the sandbox guard however this ends.
pub fn run_bounded_child(
    entry: &str,
    scenario: &str,
    name: &str,
) -> (std::process::ExitStatus, String) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let path = authority.path().unwrap();
    let log_name = format!("{name}-child.log");
    let _published = Published::new(&path, &[&log_name]);
    let log = path.parent().unwrap().join(&log_name);
    let file = std::fs::File::create(&log).unwrap();
    let errors = file.try_clone().unwrap();
    let exe = std::env::current_exe().unwrap();
    let running = RunningTemporaryProcess::spawn(&authority, |path| {
        Command::new(&exe)
            .args(["--exact", entry, "--nocapture", "--test-threads=1"])
            .env("GRAX_CRASH_SCENARIO", scenario)
            .env("GRAX_CRASH_DB", path)
            .stdout(Stdio::from(file))
            .stderr(Stdio::from(errors))
            .spawn()
    })
    .expect("spawn child");
    let output = || std::fs::read_to_string(&log).unwrap_or_default();
    match terminate_within_reporting(running, WORKLOAD_BOUND) {
        Ok(status) => {
            let text = output();
            println!("child output:\n{text}");
            (status, text)
        }
        Err(()) => panic!(
            "the workload did not end within {WORKLOAD_BOUND:?}\nchild output:\n{}",
            output()
        ),
    }
}

/// One bounded wait; a child still running at the bound is killed and reaped.
fn terminate_within_reporting(
    running: RunningTemporaryProcess,
    bound: Duration,
) -> Result<std::process::ExitStatus, ()> {
    use grax_testkit::TemporaryProcessWaitTimeoutError;
    match running.wait_timeout(bound) {
        Ok(terminated) => Ok(terminated.status()),
        Err(TemporaryProcessWaitTimeoutError::TimedOut(still_running)) => {
            let _terminated = still_running
                .kill_and_wait()
                .expect("the child must be terminated");
            Err(())
        }
        Err(other) => panic!("waiting for the child failed: {other:?}"),
    }
}
