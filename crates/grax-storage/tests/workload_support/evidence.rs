//! The pure parts of the evidence probe: opt-in parsing, the two configurations, the readers
//! and their parsers, sample retention, the validity rule and the record text. Nothing here
//! keeps a timing: figures are memory values, and duration values are removed from failure text.

use super::{row_figures, Config, Recorder, ResidentSource, LIFECYCLE_LIMIT, MIB};
use grax_storage::{
    Availability, ConformanceReport, ConformanceSample, EngineObservation, MemoryConfig,
    PressureState, ResidentSize, Row, RowOutcome, StorageError, Verdict, WriteLimits,
};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The value `GRAX_EVIDENCE_RUN` must hold for the probe to start.
pub const TOKEN: &str = "i-have-the-owners-go-ahead-for-one-evidence-run";
pub const BEGIN: &str = "grax-evidence-record begin";
pub const END: &str = "grax-evidence-record end";
pub const WORKLOADS: [&str; 5] = ["writes", "readers", "maintenance", "backup", "close-reopen"];
/// How long a `ps` or `git` read may take before it counts as failed.
const READ_BOUND: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Which {
    Default,
    Minimum,
}

impl Which {
    pub fn name(self) -> &'static str {
        match self {
            Which::Default => "default",
            Which::Minimum => "minimum",
        }
    }
}

/// An evidence configuration: 100 ms cadence, `ps` where the library has no source, and a
/// governed signal that is a finding and not a failure.
pub fn evidence_config(which: Which) -> Config {
    let mut config = match which {
        Which::Minimum => Config::gate(),
        Which::Default => Config {
            total_ceiling: 1024 * MIB,
            store_cache: 256 * MIB,
            max_write_bytes: 268_435_456,
            changed: (512 * MIB, 128 * MIB, (64 * MIB) as u64),
            ..Config::gate()
        },
    };
    config.sample_every = Duration::from_millis(100);
    config.resident_source = ResidentSource::Ps;
    config.quiet_governed = false;
    config
}

/// The write-buffer limit a `MemoryConfig` implies: the percentage applied to quotient and
/// remainder of the store budget separately, rounded down (the library's own rule).
fn write_buffer_limit(memory: &MemoryConfig) -> usize {
    let percent = usize::from(memory.write_buffer_percent);
    (memory.store_cache / 100) * percent + (memory.store_cache % 100) * percent / 100
}

/// The effective configuration with every field: the memory configuration (thresholds included)
/// and the write limits, for the first open and for the changed-budget reopen leg.
pub fn describe_config(c: &Config) -> String {
    let leg = |memory: MemoryConfig, limits: WriteLimits| {
        format!(
            "{memory:?} (derived write buffer limit {}) {limits:?}",
            write_buffer_limit(&memory)
        )
    };
    format!(
        "{}; reopen leg: {}; sampler cadence {} ms",
        leg(c.memory(), c.limits()),
        leg(c.changed_memory(), c.changed_limits()),
        c.sample_every.as_millis()
    )
}

// ---- opt-in ----

#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    pub which: Which,
    pub checkout: PathBuf,
    pub dir: PathBuf,
}

/// Decides whether the probe may start, from an injected environment and an injected "existing
/// empty directory" check. Anything missing or wrong is a refusal naming it; nothing is created.
pub fn parse_optin(
    env: &dyn Fn(&str) -> Option<String>,
    empty_dir: &dyn Fn(&Path) -> bool,
) -> Result<Plan, String> {
    if env("GRAX_EVIDENCE_RUN").as_deref() != Some(TOKEN) {
        return Err("GRAX_EVIDENCE_RUN is not set to the documented opt-in token".to_owned());
    }
    let which = match env("GRAX_EVIDENCE_CONFIG").as_deref() {
        Some("default") => Which::Default,
        Some("minimum") => Which::Minimum,
        _ => return Err("GRAX_EVIDENCE_CONFIG must be `default` or `minimum`".to_owned()),
    };
    let absolute = |name: &str| match env(name).map(PathBuf::from) {
        Some(path) if path.is_absolute() => Ok(path),
        _ => Err(format!("{name} must be an absolute path")),
    };
    let checkout = absolute("GRAX_EVIDENCE_CHECKOUT")?;
    let dir = absolute("GRAX_EVIDENCE_DIR")?;
    if !empty_dir(&dir) {
        return Err("GRAX_EVIDENCE_DIR must be an existing empty directory".to_owned());
    }
    Ok(Plan {
        which,
        checkout,
        dir,
    })
}

// ---- readers and parsers ----

static STUCK: Mutex<Option<String>> = Mutex::new(None);

/// Set when a command's end could not be confirmed: no further command is started and the probe
/// stops its sequence.
pub fn stuck() -> Option<String> {
    STUCK.lock().unwrap().clone()
}

/// The child's exit status if it ends before `until`.
fn reaped(child: &mut std::process::Child, until: Instant) -> Option<std::process::ExitStatus> {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if Instant::now() < until => std::thread::sleep(Duration::from_millis(5)),
            _ => return None,
        }
    }
}

/// Runs a program and returns its trimmed output, all within the bound: the output is drained on
/// a helper thread, and a program still running at the bound is killed. If its end cannot be
/// confirmed shortly after, the read fails and says so; nothing waits without a limit.
pub fn run_within(program: &str, args: &[&str]) -> Result<String, String> {
    // Held from the check through the command's end and the publication of a stuck state, so
    // no command starts after another recorded an unconfirmed end.
    let mut stuck_state = STUCK.lock().unwrap();
    if let Some(stuck) = &*stuck_state {
        return Err(format!("{program} not started: {stuck}"));
    }
    let mut child = std::process::Command::new(program)
        .args(args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|e| format!("{program}: {e}"))?;
    let mut pipe = child.stdout.take().ok_or("no output pipe")?;
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut text = String::new();
        let _ = sender.send(pipe.read_to_string(&mut text).map(|_| text));
    });
    let give_up = Instant::now() + READ_BOUND;
    let text = receiver.recv_timeout(READ_BOUND);
    match (text, reaped(&mut child, give_up)) {
        (Ok(Ok(text)), Some(status)) if status.success() => Ok(text.trim().to_owned()),
        (_, Some(_)) => Err(format!("{program} failed")),
        (_, None) => {
            let _ = child.kill();
            match reaped(&mut child, Instant::now() + Duration::from_secs(1)) {
                Some(_) => Err(format!("{program} did not finish in time")),
                None => {
                    let message = format!("{program} did not finish and was not confirmed ended");
                    stuck_state.get_or_insert(message.clone());
                    Err(message)
                }
            }
        }
    }
}

/// `ps -o rss=` prints the resident size in kibibytes.
pub fn parse_ps_rss(text: &str) -> Result<u64, String> {
    let kib: u64 = text
        .trim()
        .parse()
        .map_err(|_| format!("unexpected ps output {text:?}"))?;
    kib.checked_mul(1024)
        .ok_or_else(|| "resident size overflows".to_owned())
}

/// The process's own resident size from `ps`, in bytes.
pub fn ps_resident() -> ResidentSize {
    let pid = std::process::id().to_string();
    run_within("ps", &["-o", "rss=", "-p", &pid])
        .and_then(|text| parse_ps_rss(&text))
        .map(Availability::Available)
        .map_err(StorageError::Io)
}

/// The revision and the clean or dirty mark from `git status --porcelain=v2 --branch`; untracked
/// files count as dirty. Anything unparsable is `None`.
pub fn parse_git_status(text: &str) -> Option<String> {
    let oid = text
        .lines()
        .find_map(|l| l.strip_prefix("# branch.oid "))
        .filter(|oid| oid.len() >= 7 && oid.chars().all(|c| c.is_ascii_hexdigit()))?;
    let dirty = text.lines().any(|l| !l.is_empty() && !l.starts_with('#'));
    Some(format!("{oid} ({})", if dirty { "dirty" } else { "clean" }))
}

/// A command read: program and arguments to trimmed output.
pub type Reader = dyn Fn(&str, &[&str]) -> Result<String, String>;

/// One read of the checkout through `run`; a failed one is `unavailable`, never clean.
pub fn git_revision(checkout: &Path, run: &Reader) -> String {
    let root = checkout.to_string_lossy();
    run(
        "git",
        &["-C", &root, "status", "--porcelain=v2", "--branch"],
    )
    .ok()
    .and_then(|text| parse_git_status(&text))
    .unwrap_or_else(|| "unavailable".to_owned())
}

// ---- retention (off unless the probe switches it on) ----

static ENABLED: AtomicBool = AtomicBool::new(false);
static WORKLOAD: Mutex<String> = Mutex::new(String::new());
/// Each workload's record, made by `finish` before its assertions so a failed one has one.
pub static CAPTURED: Mutex<Vec<WorkloadRecord>> = Mutex::new(Vec::new());

/// Switches retention on for this process; the gate tests never call it.
pub fn enable() {
    ENABLED.store(true, Ordering::SeqCst);
}

/// Names the workload whose samples follow.
pub fn set_workload(name: &str) {
    *WORKLOAD.lock().unwrap() = name.to_owned();
    *PARTIAL.lock().unwrap() = None;
}

static OUTPUT_FAILURE: Mutex<Option<String>> = Mutex::new(None);

/// Prints text and flushes, so a killed process leaves what it had. A failure to write is kept:
/// the record may have lost observations, so its status must not be valid.
pub fn emit(text: &str) {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    if let Err(error) = out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
        OUTPUT_FAILURE
            .lock()
            .unwrap()
            .get_or_insert(error.to_string());
    }
}

pub fn output_failure() -> Option<String> {
    OUTPUT_FAILURE.lock().unwrap().clone()
}

/// One self-describing line for a sample: numeric `key=value` tokens first, then the detail.
pub fn raw_line(workload: &str, index: usize, sample: &ConformanceSample) -> String {
    let g = sample.governor();
    let (resident, mut detail) = match sample.resident() {
        Ok(Availability::Available(bytes)) => (bytes.to_string(), String::new()),
        other => ("unread".to_owned(), format!(" resident={other:?}")),
    };
    let engine = match sample.engine() {
        EngineObservation::Live {
            accounting: a,
            pressure: p,
        } => {
            detail += &format!(
                " state={:?} signals={:?} unverified={:?} thresholds={:?} engine_figures={:?} classes={:?} native_overhead={:?}",
                p.state,
                p.signals,
                p.unverified,
                sample.thresholds(),
                a.engine,
                a.classes,
                a.native_overhead
            );
            let (w, c) = (&a.engine.write_buffers, &a.engine.shared_cache);
            format!(
                "wb={} wb_limit={} cache={} cache_cap={} pinned={}",
                w.usage, w.configured_limit, c.usage, c.configured_capacity, c.pinned_usage
            )
        }
        other => {
            detail += &format!(" engine={other:?}");
            "wb=none".to_owned()
        }
    };
    format!(
        "workload={workload} index={index} label={} resident={resident} ceiling={} in_use={} {engine}{detail}\n",
        sample.label(),
        g.ceiling,
        g.in_use
    )
}

/// What the printed samples of the workload in progress show, so a workload that ends before its
/// report still has its observed count, maxima and pressure outcomes.
static PARTIAL: Mutex<Option<WorkloadRecord>> = Mutex::new(None);

/// Raises the observed maximum of one figure.
pub fn see(record: &mut WorkloadRecord, key: &'static str, value: u64) {
    match record.maxima.iter_mut().find(|(k, _)| *k == key) {
        Some((_, top)) => *top = (*top).max(value),
        None => record.maxima.push((key, value)),
    }
}

/// Counts a sample in the pressure state and each signal kind it carried.
pub fn press(record: &mut WorkloadRecord, pressured: bool, kinds: Vec<String>) {
    record.pressured_samples += usize::from(pressured);
    for kind in kinds {
        *record.signals.entry(kind).or_default() += 1;
    }
}

pub fn raw_sample(index: usize, sample: &ConformanceSample) {
    if !ENABLED.load(Ordering::SeqCst) {
        return;
    }
    let mut guard = PARTIAL.lock().unwrap();
    let partial = guard.get_or_insert_with(Default::default);
    partial.samples += 1;
    if let Ok(Availability::Available(bytes)) = sample.resident() {
        see(partial, "resident", *bytes);
    }
    see(partial, "governed in-use", sample.governor().in_use as u64);
    if let EngineObservation::Live {
        accounting: a,
        pressure: p,
    } = sample.engine()
    {
        see(partial, "cache", a.engine.shared_cache.usage as u64);
        see(partial, "pinned", a.engine.shared_cache.pinned_usage as u64);
        see(
            partial,
            "write buffers",
            a.engine.write_buffers.usage as u64,
        );
        let kinds = p.signals.iter().map(|s| format!("{:?}", s.kind)).collect();
        press(partial, p.state == PressureState::Pressure, kinds);
    }
    emit(&raw_line(&WORKLOAD.lock().unwrap(), index, sample));
}

/// The record of a workload that ended before its report: what its printed samples showed and no
/// assessment.
pub fn unassessed(name: &str) -> WorkloadRecord {
    let partial = PARTIAL.lock().unwrap().clone().unwrap_or_default();
    WorkloadRecord {
        name: name.to_owned(),
        ..partial
    }
}

// ---- records and validity ----

#[derive(Clone, Debug, Default)]
pub struct WorkloadRecord {
    pub name: String,
    pub verdict: Option<Verdict>,
    pub samples: usize,
    pub failure: Option<String>,
    /// Observed maxima: from the assessed series, or from the printed samples when unassessed.
    pub maxima: Vec<(&'static str, u64)>,
    pub defects: Vec<String>,
    pub drift: Vec<String>,
    pub pressured_samples: usize,
    pub signals: BTreeMap<String, usize>,
    pub unread: Vec<String>,
    pub findings: Vec<String>,
}

pub fn capture(name: &str, recorder: &Recorder, report: &ConformanceReport) {
    if ENABLED.load(Ordering::SeqCst) {
        let record = summarise(name, report, recorder.pressure_outcomes());
        CAPTURED.lock().unwrap().push(record);
    }
}

pub fn summarise(
    name: &str,
    report: &ConformanceReport,
    pressure: (usize, BTreeMap<String, usize>),
) -> WorkloadRecord {
    let maxima = [
        ("resident", Row::ResidentSize),
        ("governed in-use", Row::GovernedUsage),
        ("cache", Row::CacheUsage),
        ("pinned", Row::PinnedUsage),
        ("write buffers", Row::WriteBufferUsage),
    ]
    .into_iter()
    .filter_map(|(label, row)| Some((label, *row_figures(report, row, "").iter().max()?)))
    .collect();
    let mut record = WorkloadRecord {
        name: name.to_owned(),
        verdict: Some(report.verdict),
        samples: report.labels.len(),
        maxima,
        pressured_samples: pressure.0,
        signals: pressure.1,
        findings: report.findings.iter().map(|f| format!("{f:?}")).collect(),
        ..Default::default()
    };
    for r in &report.rows {
        let at = format!("{}: {:?}", report.labels[r.sample], r.row);
        match &r.outcome {
            RowOutcome::Drift {
                observed,
                bound,
                excess,
            } => record.drift.push(format!(
                "{at} observed {observed} bound {bound} excess {excess}"
            )),
            RowOutcome::Defect {
                observed,
                bound,
                excess,
            } => record.defects.push(format!(
                "{at} observed {observed} bound {bound} excess {excess}"
            )),
            RowOutcome::Unread(reason) => record.unread.push(format!("{at}: {reason}")),
            _ => {}
        }
    }
    record
}

/// A failure text with its duration values removed and nothing else: a number with a time unit
/// (`ns`, `µs`, `us`, `ms`, `s`), and the number after `elapsed:`, `secs:` or `nanos:`; closing
/// punctuation after such a value is kept.
pub fn scrub(message: &str) -> String {
    let tail_at = |token: &str| token.trim_end_matches([',', ';', ')', '}', ']']).len();
    let is_unit = |core: &str| {
        let digits = core.trim_end_matches(|c: char| c.is_alphabetic() || c == 'µ');
        !digits.is_empty()
            && digits.chars().all(|c| c.is_ascii_digit() || c == '.')
            && ["ns", "µs", "us", "ms", "s"].contains(&&core[digits.len()..])
    };
    let mut kept: Vec<String> = Vec::new();
    for token in message.split_whitespace() {
        let (core, tail) = token.split_at(tail_at(token));
        let after_label = kept
            .last()
            .is_some_and(|p| ["elapsed:", "secs:", "nanos:"].contains(&p.as_str()));
        if is_unit(core) || after_label && core.parse::<f64>().is_ok() {
            if !tail.is_empty() {
                kept.push(tail.to_owned());
            }
        } else {
            kept.push(token.to_owned());
        }
    }
    kept.join(" ")
}

#[derive(Debug, Default)]
pub struct RunRecord {
    pub resident_source: String,
    pub baseline: String,
    pub baseline_ok: bool,
    /// A failure to write the record to stdout.
    pub output_failure: Option<String>,
    /// A command whose end could not be confirmed.
    pub stuck: Option<String>,
    pub workloads: Vec<WorkloadRecord>,
}

/// A run counts only with a readable baseline, the five workloads exactly in order with their
/// witnesses met, and no `Defect` or `Incomplete`. Drift and signalled pressure do not invalidate.
pub fn validity(run: &RunRecord) -> Result<(), String> {
    if let Some(stuck) = &run.stuck {
        return Err(format!("a command was left running: {stuck}"));
    }
    if let Some(failure) = &run.output_failure {
        return Err(format!("the record could not be written: {failure}"));
    }
    if !run.baseline_ok {
        return Err(format!("baseline unread: {}", run.baseline));
    }
    let names: Vec<&str> = run.workloads.iter().map(|w| w.name.as_str()).collect();
    if names != WORKLOADS {
        return Err(format!("workloads run {names:?}, expected {WORKLOADS:?}"));
    }
    for w in &run.workloads {
        if let Some(failure) = &w.failure {
            return Err(format!("{}: a witness or check failed: {failure}", w.name));
        }
        if w.verdict.is_none() {
            return Err(format!(
                "{}: no assessment (the workload ended early)",
                w.name
            ));
        }
        if !matches!(w.verdict, Some(Verdict::Conforms | Verdict::Drift)) {
            return Err(format!("{}: verdict {:?}", w.name, w.verdict));
        }
    }
    Ok(())
}

// ---- rendering ----

pub struct Identity {
    pub pid: u32,
    pub command_line: String,
    pub arch: String,
    pub os: String,
    /// The revision with its clean or dirty mark, or `unavailable`.
    pub revision: String,
}

/// The start of the record: identity, the configuration as used, the witness limit wording.
pub fn render_head(id: &Identity, which: Which, config: &Config) -> String {
    format!(
        "\n{BEGIN}\nmeasured process: pid {} command line {}\nmachine: {}\nos: {}\ngrax revision: {}\nconfiguration {}: {}\nclose and reopen witness limit: {LIFECYCLE_LIMIT}\n",
        id.pid,
        id.command_line,
        id.arch,
        id.os,
        id.revision,
        which.name(),
        describe_config(config)
    )
}

pub fn render_baseline(run: &RunRecord) -> String {
    format!(
        "resident source {}; baseline {}\n",
        run.resident_source, run.baseline
    )
}

pub fn render_workload(w: &WorkloadRecord) -> String {
    let met = w
        .failure
        .as_ref()
        .map_or("met".to_owned(), |f| format!("not met ({f})"));
    let verdict = w.verdict.map_or(
        "assessment unavailable (the workload ended before its report; counts and maxima are from the printed samples)".to_owned(),
        |v| format!("{v:?}"),
    );
    let mut text = format!(
        "workload {}: witnesses {met}; verdict {verdict}; {} samples\n",
        w.name, w.samples
    );
    for (label, value) in &w.maxima {
        text += &format!("  max {label}: {value}\n");
    }
    for (kind, lines) in [
        ("defect", &w.defects),
        ("drift", &w.drift),
        ("unread", &w.unread),
        ("finding", &w.findings),
    ] {
        for line in lines {
            text += &format!("  {kind}: {line}\n");
        }
    }
    text + &format!(
        "  pressure: {} samples in the pressure state, signals {:?}\n",
        w.pressured_samples, w.signals
    )
}

/// The end of the record: maxima over the workloads, the workloads not run, the explicit status.
pub fn render_end(run: &RunRecord) -> String {
    let mut maxima: BTreeMap<&str, u64> = BTreeMap::new();
    for (label, value) in run.workloads.iter().flat_map(|w| &w.maxima) {
        let slot = maxima.entry(label).or_default();
        *slot = (*slot).max(*value);
    }
    let not_run: Vec<&str> = WORKLOADS
        .into_iter()
        .filter(|n| !run.workloads.iter().any(|w| w.name == *n))
        .collect();
    let status =
        validity(run).map_or_else(|reason| format!("invalid: {reason}"), |()| "valid".into());
    format!("run maxima: {maxima:?}\nnot run: {not_run:?}\nstatus: {status}\n{END}\n")
}
