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
pub mod evidence;
use grax_core::{CancellationToken, Deadline, MemoryGovernor, MemoryOwner, PropKeyId, Value};
use grax_storage::{
    assess, resident_size, AssessOptions, Availability, BackupLimits, BackupProbe, BackupStep,
    CloseCause, CommitEffects, ConformanceReport, ConformanceSample, Database, EffectsSink,
    EngineAbsence, EngineObservation, FaultPlan, FindingKind, LifecycleOperation, MaintenanceEnd,
    MaintenanceLimits, MaintenanceOutcome, MaintenancePoint, MemoryConfig, PressureKind,
    PressureState, ResidentSize, Row, RowOutcome, StepHook, StorageError, TraversalScanProduct,
    Verdict, WriteLimits,
};
use grax_testkit::{RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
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
    /// The budget a store is reopened under for the changed-budget leg: ceiling, store cache and
    /// write bound.
    pub changed: (usize, usize, u64),
    /// Where the resident reading comes from.
    pub resident_source: ResidentSource,
    /// A resident reading fixed before any store is opened, used as every baseline when set.
    pub baseline: Option<u64>,
    /// Whether the governed signal is asserted absent (true at the gate configuration; at the
    /// evidence configurations a signalled pressure is a finding).
    pub quiet_governed: bool,
}

/// Where the resident size is read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResidentSource {
    /// The library's source, or the injected figure where the platform has none.
    Injected,
    /// The library's source, or `ps` where the platform has none.
    Ps,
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
            changed: (128 * MIB, 32 * MIB, (8 * MIB) as u64),
            resident_source: ResidentSource::Injected,
            baseline: None,
            quiet_governed: true,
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

    /// The configuration of the changed-budget leg.
    pub fn changed_memory(&self) -> MemoryConfig {
        MemoryConfig {
            total_ceiling: self.changed.0,
            store_cache: self.changed.1,
            ..MemoryConfig::default()
        }
    }

    pub fn changed_limits(&self) -> WriteLimits {
        WriteLimits {
            max_write_bytes: self.changed.2,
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

    /// The process's own resident size: read on Linux, elsewhere the injected figure or `ps`. A
    /// failed read is returned as it is.
    pub fn resident(&self) -> ResidentSize {
        match (resident_size(), self.resident_source) {
            (Ok(Availability::NotExposed(_)), ResidentSource::Injected) => {
                Ok(Availability::Available(self.injected_resident))
            }
            (Ok(Availability::NotExposed(_)), ResidentSource::Ps) => evidence::ps_resident(),
            (other, _) => other,
        }
    }
}

/// The samples a workload collects, from its own steps and from the sampler thread.
#[derive(Clone)]
pub struct Recorder {
    config: Config,
    samples: Arc<Mutex<Vec<ConformanceSample>>>,
    pub baseline: Arc<ResidentSize>,
    failed: Arc<Mutex<Vec<String>>>,
}

impl Recorder {
    /// Reads the resident baseline; call it before the first open.
    pub fn new(config: Config) -> Self {
        Recorder {
            config,
            samples: Arc::default(),
            baseline: Arc::new(match config.baseline {
                Some(bytes) => Ok(Availability::Available(bytes)),
                None => config.resident(),
            }),
            failed: Arc::default(),
        }
    }

    pub fn sample(&self, db: &Database, label: &str) {
        let sample = db.conformance_sample(label, self.config.resident());
        self.push(sample);
    }

    /// Takes a sample and says whether the engine part is a live accounting. A failed one is
    /// still recorded, where the assessment makes the series incomplete.
    pub fn sample_live(&self, db: &Database, label: &str) -> bool {
        let sample = db.conformance_sample(label, self.config.resident());
        let live = matches!(sample.engine(), EngineObservation::Live { .. });
        if !live {
            self.failed.lock().unwrap().push(label.to_owned());
        }
        self.push(sample);
        live
    }

    /// The labels of the samples taken with `sample_live` whose engine part was not live.
    pub fn failed(&self) -> Vec<String> {
        self.failed.lock().unwrap().clone()
    }

    pub fn record(&self, sample: ConformanceSample) {
        self.push(sample);
    }

    fn push(&self, sample: ConformanceSample) {
        // Numbered and printed under the lock that orders the assessed series.
        let mut samples = self.samples.lock().unwrap();
        evidence::raw_sample(samples.len(), &sample);
        samples.push(sample);
    }

    /// How many live samples were in the pressure state, and how many carried each signal.
    pub fn pressure_outcomes(&self) -> (usize, BTreeMap<String, usize>) {
        let (mut pressured, mut signals) = (0, BTreeMap::new());
        for sample in self.samples.lock().unwrap().iter() {
            if let EngineObservation::Live { pressure, .. } = sample.engine() {
                pressured += usize::from(pressure.state == PressureState::Pressure);
                for signal in &pressure.signals {
                    *signals.entry(format!("{:?}", signal.kind)).or_default() += 1;
                }
            }
        }
        (pressured, signals)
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
    handle: Option<std::thread::JoinHandle<()>>,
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
        Sampler {
            stop,
            handle: Some(handle),
        }
    }

    /// Stops and joins the thread, which drops its database handle; a panic in the thread is
    /// propagated.
    pub fn finish(mut self) {
        self.stop.store(true, Ordering::Release);
        self.handle
            .take()
            .unwrap()
            .join()
            .expect("the sampler thread");
    }
}

/// Also stops and joins on unwind, so no handle outlives a failed workload.
impl Drop for Sampler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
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
    let ended = terminate_within_reporting(running, WORKLOAD_BOUND);
    // The child has ended or has been killed and reaped; only now are its stores removed.
    remove_siblings(&path);
    match ended {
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

/// A path beside `base`, for a store of its own.
pub fn sibling(base: &Path, name: &str) -> PathBuf {
    base.with_file_name(name)
}

/// Removes the stores and directories a workload made beside its first store, but not that store
/// (its own guard removes it) and not the log. Called only once the child is known to have ended.
fn remove_siblings(first: &Path) {
    let Some(dir) = first.parent() else { return };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path == first || entry.file_name().to_string_lossy().ends_with("-child.log") {
            continue;
        }
        let _ = std::fs::remove_dir_all(&path);
    }
}

/// The limit of the close and reopen witness, as the evidence text quotes it.
pub const LIFECYCLE_LIMIT: &str =
    "The lifecycle sampler runs every 1 ms between marks that bracket each call (set immediately before, cleared when it returns), not at the call's own boundaries; a sample may fall just outside the call; a window that passes between two samples fails the witness. Engine rows in these windows are lifecycle-inapplicable, so a boundary slip cannot change a verdict; the claim is limited to governor and resident figures around close and reopen.";

/// The witness for one operation: at least one sample fell between its marks.
pub fn require_window_sample(leg: usize, operation: &str, samples: u64) {
    assert!(
        samples >= 1,
        "leg {leg}: no sample while the {operation} ran. {LIFECYCLE_LIMIT}"
    );
}

const WAIT: Duration = Duration::from_secs(10);

fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    let give_up = std::time::Instant::now() + WAIT;
    while !condition() {
        assert!(std::time::Instant::now() < give_up, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

type PressureOutcomes = (usize, BTreeMap<String, usize>);

/// Each finished workload's pressure outcomes by name, kept whether or not the probe retains
/// samples, for the union check.
static PRESSURE: Mutex<BTreeMap<String, PressureOutcomes>> = Mutex::new(BTreeMap::new());

/// The checks every workload ends with: no governed signal at this configuration, the series
/// assessed, conformance asserted, and a sample from the sampler thread in it.
fn finish(name: &str, recorder: &Recorder) -> ConformanceReport {
    // Assessed and printed first, so a failed required sample is reported as what it is.
    let report = recorder.report();
    PRESSURE
        .lock()
        .unwrap()
        .insert(name.to_owned(), recorder.pressure_outcomes());
    evidence::capture(name, recorder, &report);
    assert_conforms(name, &report);
    assert_sampler_ran(&report);
    assert!(
        recorder.failed().is_empty(),
        "{name}: required samples failed: {:?}",
        recorder.failed()
    );
    if recorder.config.quiet_governed {
        assert_eq!(
            recorder.raised(PressureKind::GovernedUsage),
            0,
            "{name}: the governed signal is not expected at this configuration"
        );
    }
    print_memory_figures(&report);
    report
}

/// A store with its sampler running; `end` stops the sampler, takes the closing sample and
/// finishes the checks.
fn run_live(
    config: &Config,
    db: &Database,
    name: &str,
    body: impl FnOnce(&Recorder, &Database),
    recorder: Recorder,
) -> ConformanceReport {
    let sampler = Sampler::spawn(db, &recorder, config.sample_every);
    body(&recorder, db);
    sampler.finish();
    recorder.sample(db, "end");
    finish(name, &recorder)
}

pub fn workload_writes(config: &Config, base: &Path) -> ConformanceReport {
    let recorder = Recorder::new(*config);
    let db = config.create(base);
    let report = run_live(
        config,
        &db,
        "writes",
        |recorder, db| {
            run_writes(config, db, recorder);
        },
        recorder,
    );
    assert_overshoot_recorded(&report);
    report
}

pub fn workload_readers(config: &Config, base: &Path) -> ConformanceReport {
    let recorder = Recorder::new(*config);
    let db = config.create(base);
    run_live(
        config,
        &db,
        "readers",
        |recorder, db| {
            run_readers(config, db, recorder);
        },
        recorder,
    )
}

/// A foreground write admitted through the queue, with a deadline, that commits one node, sampled
/// after staging and after the commit.
fn queued_write(db: &Database, recorder: &Recorder, label: &str) -> u64 {
    let txn = db
        .begin_write_controlled(&CancellationToken::new(), Some(Deadline::after(WAIT)))
        .expect("the queued writer is admitted");
    stage_node(&txn, 1024);
    recorder.sample(db, &format!("{label}-staged"));
    let seq = txn.commit().expect("the queued commit succeeds");
    recorder.sample(db, &format!("{label}-commit"));
    seq
}

fn seed(db: &Database, recorder: &Recorder) -> u64 {
    let plan = Plan {
        count: 24,
        len: 256 * 1024,
        last: None,
    };
    stage_and_commit(db, recorder, "seed", &plan);
    db.commit_seq().expect("commit sequence")
}

/// A maintenance run held in its work while a writer queues behind it.
pub fn workload_maintenance(config: &Config, base: &Path) -> ConformanceReport {
    let recorder = Recorder::new(*config);
    let plan = FaultPlan::default();
    let db = Database::create_with_fault_plan_and_config_for_test(
        base,
        plan.clone(),
        config.limits(),
        config.memory(),
    )
    .expect("create");
    let sampler = Sampler::spawn(&db, &recorder, config.sample_every);
    let seeded = seed(&db, &recorder);
    recorder.sample_live(&db, "maintenance-before");
    let (report, written) = std::thread::scope(|scope| {
        // Owned by this closure, so unwinding releases the hold before the scope joins the run.
        let pause = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let run = scope.spawn(|| db.maintain_with(MaintenanceLimits::default()));
        assert!(pause.wait_until_paused(WAIT), "the run never parked");
        let writer = scope.spawn(|| queued_write(&db, &recorder, "maintenance-writer"));
        wait_for("the writer never queued", || {
            db.write_gate_waiters().foreground >= 1
        });
        recorder.sample_live(&db, "maintenance-in-run");
        recorder.sample_live(&db, "maintenance-writer-queued");
        pause.release();
        (
            run.join().unwrap().expect("the run"),
            writer.join().unwrap(),
        )
    });
    recorder.sample_live(&db, "maintenance-after");
    sampler.finish();
    recorder.sample(&db, "end");
    let conformance = finish("maintenance", &recorder);
    assert_eq!(
        report.end,
        MaintenanceEnd::Completed(MaintenanceOutcome::WorkPerformed)
    );
    assert!(written > seeded, "the writer's commit follows the run");
    for label in ["maintenance-in-run", "maintenance-writer-queued"] {
        assert!(conformance.labels.iter().any(|l| l == label), "no {label}");
    }
    conformance
}

/// A backup parked at the step where the lane is held, with a writer offered then.
pub fn workload_backup(config: &Config, base: &Path) -> ConformanceReport {
    let recorder = Recorder::new(*config);
    let db = config.create(base);
    let sampler = Sampler::spawn(&db, &recorder, config.sample_every);
    let seeded = seed(&db, &recorder);
    let destination = sibling(base, "backup");
    let (held_tx, held) = std::sync::mpsc::channel();
    let (go, resume) = std::sync::mpsc::channel::<()>();
    let (hook_db, hook_recorder) = (db.clone(), recorder.clone());
    let mut probe = BackupProbe {
        at_step: Some(StepHook::new(move |step| match step {
            BackupStep::LaneHeld => {
                held_tx.send(()).unwrap();
                resume.recv_timeout(WAIT).expect("the writer never queued");
            }
            BackupStep::BeforeEngine | BackupStep::EngineReturned => {
                hook_recorder.sample_live(&hook_db, &format!("backup-{step:?}"));
            }
            _ => {}
        })),
        ..Default::default()
    };
    let (report, written) = std::thread::scope(|scope| {
        // Owned by this closure: unwinding drops it, which ends the hook's wait.
        let go = go;
        let backing =
            scope.spawn(|| db.backup_probed(&destination, BackupLimits::default(), &mut probe));
        held.recv_timeout(WAIT).expect("the lane was never held");
        let writer = scope.spawn(|| queued_write(&db, &recorder, "backup-writer"));
        wait_for("the writer never queued", || {
            db.write_gate_waiters().foreground >= 1
        });
        go.send(()).unwrap();
        (
            backing.join().unwrap().expect("the backup"),
            writer.join().unwrap(),
        )
    });
    let engine_calls = probe.engine_calls;
    drop(probe);
    sampler.finish();
    recorder.sample(&db, "end");
    let conformance = finish("backup", &recorder);
    println!(
        "backup: commit_seq {}, size_bytes {}, engine_calls {engine_calls}",
        report.commit_seq, report.size_bytes
    );
    assert_eq!(
        report.commit_seq, seeded,
        "the backup is the store at the cut"
    );
    assert!(report.size_bytes > 0);
    assert_eq!(engine_calls, 1);
    assert!(
        written > report.commit_seq,
        "the writer committed after the cut"
    );
    for label in ["backup-BeforeEngine", "backup-EngineReturned"] {
        assert!(conformance.labels.iter().any(|l| l == label), "no {label}");
    }
    conformance
}

#[derive(Clone, Copy, Debug)]
enum Phase {
    Closing,
    Closed,
    Reopening,
}

struct Window {
    phase: Option<(Phase, MemoryGovernor)>,
    taken: u64,
}

/// Samples with no database handle: only a governor clone and the resident reader. A sample is
/// taken only while a phase is set, and under the lock that sets and clears it, so every sample is
/// in the phase it names and the count between two marks is exact.
struct Lifecycle {
    window: Arc<Mutex<Window>>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Lifecycle {
    fn start(recorder: &Recorder, config: Config) -> Self {
        let window = Arc::new(Mutex::new(Window {
            phase: None,
            taken: 0,
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let (shared, flag, recorder) = (window.clone(), stop.clone(), recorder.clone());
        let handle = std::thread::spawn(move || {
            while !flag.load(Ordering::Acquire) {
                {
                    let mut window = shared.lock().unwrap();
                    if let Some((phase, governor)) = &window.phase {
                        let (label, absence) = match phase {
                            Phase::Closing => (
                                "lifecycle-close",
                                EngineAbsence::Exclusive(LifecycleOperation::Close),
                            ),
                            Phase::Closed => ("lifecycle-closed", EngineAbsence::Closed),
                            Phase::Reopening => (
                                "lifecycle-reopen",
                                EngineAbsence::Exclusive(LifecycleOperation::Reopen),
                            ),
                        };
                        recorder.record(ConformanceSample::without_engine(
                            label,
                            absence,
                            governor,
                            config.resident(),
                        ));
                        window.taken += 1;
                    }
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        Lifecycle {
            window,
            stop,
            handle: Some(handle),
        }
    }

    /// Runs `operation` with `phase` set from just before it is called until it has returned, and
    /// returns its result and how many samples were taken in between.
    ///
    /// The lifecycle sampler runs every 1 ms between marks that bracket each call (set immediately before, cleared when it returns), not at the call's own boundaries; a sample may fall just outside the call; a window that passes between two samples fails the witness. Engine rows in these windows are lifecycle-inapplicable, so a boundary slip cannot change a verdict; the claim is limited to governor and resident figures around close and reopen.
    ///
    /// The library gives no callback at the start or end of a close or an open, and the governed
    /// figure changes in one step, so the marks are the best bracket available.
    fn operate<R>(
        &self,
        phase: Phase,
        governor: &MemoryGovernor,
        operation: impl FnOnce() -> R,
    ) -> (R, u64) {
        let before = {
            let mut window = self.window.lock().unwrap();
            window.phase = Some((phase, governor.clone()));
            window.taken
        };
        let result = operation();
        let mut window = self.window.lock().unwrap();
        let during = window.taken - before;
        window.phase = None;
        (result, during)
    }

    /// Sets the closed phase, which begins when the close has returned, and returns once a sample
    /// has been taken in it.
    fn closed(&self, governor: &MemoryGovernor) {
        let target = {
            let mut window = self.window.lock().unwrap();
            window.phase = Some((Phase::Closed, governor.clone()));
            window.taken
        };
        wait_for("no sample in the closed phase", || {
            self.window.lock().unwrap().taken > target
        });
    }

    fn finish(mut self) {
        self.stop.store(true, Ordering::Release);
        self.handle
            .take()
            .unwrap()
            .join()
            .expect("the lifecycle sampler");
    }
}

/// Also stops and joins on unwind.
impl Drop for Lifecycle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// A refused close, then a close and a reopen at the same budget and at the changed one, with the
/// lifecycle sampler recording between marks that bracket each operation.
///
/// The lifecycle sampler runs every 1 ms between marks that bracket each call (set immediately before, cleared when it returns), not at the call's own boundaries; a sample may fall just outside the call; a window that passes between two samples fails the witness. Engine rows in these windows are lifecycle-inapplicable, so a boundary slip cannot change a verdict; the claim is limited to governor and resident figures around close and reopen.
pub fn workload_close_reopen(config: &Config, base: &Path) -> ConformanceReport {
    let recorder = Recorder::new(*config);
    let db = config.create(base);
    let sampler = Sampler::spawn(&db, &recorder, config.sample_every);
    seed(&db, &recorder);
    // The sampler's clone is a holder, so this close is an expected refusal.
    let (cause, mut db) = match db.close() {
        Err(error) => error.into_parts(),
        Ok(report) => panic!("a close with a held clone happened: {report:?}"),
    };
    assert!(matches!(cause, CloseCause::Refused(_)), "{cause:?}");
    recorder.sample_live(&db, "close-refused");
    sampler.finish();
    let legs = [
        (config.limits(), config.memory()),
        (config.changed_limits(), config.changed_memory()),
    ];
    for (leg, (limits, memory)) in legs.into_iter().enumerate() {
        recorder.sample_live(&db, &format!("before-close-{leg}"));
        let governor = db.governor().clone();
        let lifecycle = Lifecycle::start(&recorder, *config);
        let (closed, closing) = lifecycle.operate(Phase::Closing, &governor, move || db.close());
        closed.expect("the close");
        require_window_sample(leg, "close", closing);
        lifecycle.closed(&governor);
        assert_eq!(governor.in_use(), 0, "nothing stays reserved after a close");
        let reopened = MemoryGovernor::new(memory.total_ceiling);
        let (opened, reopening) = lifecycle.operate(Phase::Reopening, &reopened.clone(), || {
            Database::open_with_governor_for_test(base, limits, memory, reopened)
        });
        db = opened.expect("the reopen");
        require_window_sample(leg, "reopen", reopening);
        lifecycle.finish();
        // The reopened store holds the budget it was reopened under.
        assert_eq!(db.governor().cap(), memory.total_ceiling, "leg {leg}");
        assert_eq!(db.block_cache_bytes(), memory.store_cache, "leg {leg}");
        let buffers = memory.store_cache as u128 * memory.write_buffer_percent as u128 / 100;
        let figures = db.engine_memory().expect("figures").write_buffers;
        assert_eq!(figures.configured_limit as u128, buffers, "leg {leg}");
        assert_eq!(
            db.write_lane_bytes() as u64,
            limits.max_write_bytes,
            "leg {leg}"
        );
        recorder.sample_live(&db, &format!("after-reopen-{leg}"));
    }
    recorder.sample(&db, "end");
    println!("close-reopen limit: {LIFECYCLE_LIMIT}");
    let report = finish("close-reopen", &recorder);
    for label in ["lifecycle-close", "lifecycle-closed", "lifecycle-reopen"] {
        assert!(
            report.labels.iter().any(|l| l == label),
            "no {label} sample"
        );
    }
    report
}

/// Every workload's report, with its name: none has a `Defect` or an `Incomplete`, and every
/// drift row and the pressure outcomes are listed.
pub fn union_check(reports: &[(&str, &ConformanceReport)]) {
    for (name, report) in reports {
        let mut drift: BTreeMap<String, usize> = BTreeMap::new();
        for row in &report.rows {
            if matches!(row.outcome, RowOutcome::Drift { .. }) {
                *drift.entry(format!("{:?}", row.row)).or_default() += 1;
            }
        }
        let (pressured, signals) = PRESSURE
            .lock()
            .unwrap()
            .get(*name)
            .cloned()
            .unwrap_or_else(|| panic!("union: {name}: no pressure outcomes were recorded"));
        println!(
            "union: {name}: {:?}, drift rows by figure {drift:?}; {pressured} samples in the pressure state, signals {signals:?}",
            report.verdict
        );
        assert!(
            matches!(report.verdict, Verdict::Conforms | Verdict::Drift),
            "union: {name}: {:?} {:?}",
            report.verdict,
            report.findings
        );
    }
}
