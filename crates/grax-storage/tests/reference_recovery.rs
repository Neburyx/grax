//! What a database holds after each injected commit fault, compared with the recorded references,
//! one test per row.
//!
//! redb refuses further writes on a handle whose commit failed or panicked, so those rows take the
//! next transaction on a reopened database. No line holds message text, a path or a database id.
#![cfg(feature = "backend-redb")]

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::mpsc::{self, TryRecvError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use grax_core::{
    CancellationToken, Deadline, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value,
};
use grax_storage::{Database, FaultPlan, SegmentOutcome, StorageError};
use grax_testkit::reference::{self, state, Fixture, Outcomes, Refusal, REFERENCE_DIR};
use grax_testkit::TemporaryDatabaseTarget;

const TARGET: &str = env!("CARGO_CRATE_NAME");
const PAYLOAD: &str = "injected by the recovery reference";
const PANIC_THREAD: &str = "recovery-panicking-committer";
/// The deadline of a write that the lane should admit at once.
const LANE_BOUND: Duration = Duration::from_secs(10);
/// The deadline of a write made while a blocked commit holds the lane.
const HELD_BOUND: Duration = Duration::from_millis(50);
/// Bounds every wait on another thread, so a row that goes wrong fails instead of hanging.
const BOUND: Duration = Duration::from_secs(60);
const BATCH: u64 = 2;

fn check(row: &str, produced: Vec<String>) {
    reference::check_row("recovery", row, TARGET, None, &produced);
}

macro_rules! rows {
    ($($row:ident: $test:ident;)*) => {$(
        #[test]
        fn $test() {
            check(stringify!($row), $row());
        }
    )*};
}

rows! {
    one_shot_single_commit: one_shot_single_commit_matches_reference;
    one_shot_index_registration: one_shot_index_registration_matches_reference;
    one_shot_ingest_batch: one_shot_ingest_batch_matches_reference;
    intermittent_foreground_write: intermittent_foreground_write_matches_reference;
    intermittent_index_backfill: intermittent_index_backfill_matches_reference;
    no_space_write_rejected: no_space_write_rejected_matches_reference;
    blocked_commit_released: blocked_commit_released_matches_reference;
    blocked_commit_cancelled: blocked_commit_cancelled_matches_reference;
    named_thread_commit_panic: named_thread_commit_panic_matches_reference;
}

#[test]
fn durability_stage_panic_matches_reference() {
    let outcomes = durability_stage_panic();
    reference::check_outcomes("recovery", "durability_stage_panic", TARGET, &outcomes);
}

// ---- the database a fault is raised on ----

struct Subject {
    target: TemporaryDatabaseTarget,
    db: Database,
    plan: FaultPlan,
    nodes: [NodeId; 2],
}

impl Subject {
    fn new() -> Self {
        let target = reserve();
        let plan = FaultPlan::new();
        let db =
            Database::create_with_fault_plan_for_test(target.path(), plan.clone()).expect("create");
        let nodes = baseline(&db);
        Self {
            target,
            db,
            plan,
            nodes,
        }
    }

    /// Close the faulted handle and open the database without a fault plan.
    fn reopen(self) -> (TemporaryDatabaseTarget, Database) {
        // redb can panic again while closing a handle whose commit panicked.
        if catch_unwind(AssertUnwindSafe(|| drop(self.db))).is_err() {
            println!("closing the faulted handle panicked");
        }
        let db = Database::open(self.target.path()).expect("reopen");
        (self.target, db)
    }
}

fn reserve() -> TemporaryDatabaseTarget {
    TemporaryDatabaseTarget::reserve("reference-recovery").expect("reserve target")
}

fn finish(mut target: TemporaryDatabaseTarget, db: Database) {
    drop(db);
    target.cleanup().expect("cleanup");
}

fn props(n: i64) -> PropMap {
    PropMap::from([(PropKeyId(1), Value::Int(n))])
}

/// Two labelled nodes and an edge, so that "nothing changed" is a claim about real content.
fn baseline(db: &Database) -> [NodeId; 2] {
    let w = db.begin_write().expect("begin");
    let nodes = [0, 1].map(|n| w.create_node(vec![LabelId(1)], props(n)).expect("node"));
    w.create_edge(nodes[0], nodes[1], RelTypeId(1), PropMap::new())
        .expect("edge");
    w.commit().expect("commit the baseline");
    nodes
}

// ---- what a line says ----

fn commit_seq(db: &Database) -> u64 {
    db.commit_seq().expect("commit_seq")
}

fn change(before: u64, after: u64) -> String {
    format!("{:+}", i128::from(after) - i128::from(before))
}

fn code(error: &StorageError) -> String {
    format!("code={:?}", error.code())
}

fn dump(db: &Database) -> Vec<String> {
    state::dump_state(db, &state::Probes::default()).expect("dump")
}

fn consistency(db: &Database) -> String {
    match db.verify_consistency_for_test() {
        Ok(()) => "consistency ok".to_owned(),
        Err(error) => format!("consistency error {}", code(&error)),
    }
}

fn after_reopen(db: &Database, before: u64) -> Vec<String> {
    let mut lines = vec![
        format!("commit_seq_change {}", change(before, commit_seq(db))),
        consistency(db),
        "after reopen".to_owned(),
    ];
    lines.extend(dump(db));
    lines
}

fn next_transaction(db: &Database) -> String {
    let before = commit_seq(db);
    let commit = || {
        let deadline = Deadline::after(LANE_BOUND);
        let w = db.begin_write_controlled(&CancellationToken::new(), Some(deadline))?;
        w.create_node(vec![], PropMap::new())?;
        w.commit()
    };
    match commit() {
        Ok(_) => format!(
            "next transaction ok commit_seq_change={}",
            change(before, commit_seq(db))
        ),
        Err(error) => format!("next transaction error {}", code(&error)),
    }
}

/// Run `call` on a thread named `name` and return its value or its panic.
fn on_thread<T: Send + 'static>(
    db: &Database,
    name: &str,
    call: impl FnOnce(&Database) -> T + Send + 'static,
) -> thread::Result<T> {
    let (sender, receiver) = mpsc::channel();
    let db = db.clone();
    let thread = thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || {
            let outcome = catch_unwind(AssertUnwindSafe(|| call(&db)));
            drop(db);
            sender.send(outcome).expect("report");
        })
        .expect("spawn");
    let outcome = receiver.recv_timeout(BOUND).expect("the call did not end");
    thread.join().expect("join");
    outcome
}

fn panic_text<T>(outcome: thread::Result<T>) -> String {
    let Err(payload) = outcome else {
        panic!("the armed panic did not fire");
    };
    *payload
        .downcast::<String>()
        .expect("a string panic payload")
}

/// Whether the write lane admits a writer within `deadline`. What the write then does is not
/// recorded, and a panic in it still counts as admitted.
fn lane(db: &Database, deadline: Duration) -> &'static str {
    let refused = on_thread(db, "recovery-lane-probe", move |db| {
        let write =
            db.begin_write_controlled(&CancellationToken::new(), Some(Deadline::after(deadline)));
        matches!(write, Err(StorageError::DeadlineExceeded))
    });
    if matches!(refused, Ok(true)) {
        "lane held"
    } else {
        "lane released"
    }
}

/// The lines of a row whose call fails. `call` arms the plan just before what is to fail. `marker`
/// is error text the caller handed the plan, which the error must then hold. For the other faults the
/// plan promises an I/O error and no wording, and the recorded code holds that.
fn failed_call<T>(
    subject: Subject,
    fault: &str,
    operation: &str,
    marker: Option<&str>,
    call: impl FnOnce(&Database, &FaultPlan) -> Result<T, StorageError>,
) -> Vec<String> {
    let before = commit_seq(&subject.db);
    let Err(error) = call(&subject.db, &subject.plan) else {
        panic!("{operation}: the armed fault did not fire");
    };
    if let Some(marker) = marker {
        assert!(
            error.to_string().contains(marker),
            "{operation}: not the injected fault: {error}"
        );
    }
    let mut lines = vec![
        format!("fault {fault}"),
        format!("{operation} error {}", code(&error)),
        lane(&subject.db, LANE_BOUND).to_owned(),
    ];
    let (target, db) = subject.reopen();
    lines.extend(after_reopen(&db, before));
    lines.push(next_transaction(&db));
    finish(target, db);
    lines
}

// ---- failure rows ----

fn one_shot_single_commit() -> Vec<String> {
    let subject = Subject::new();
    let [a, b] = subject.nodes;
    failed_call(
        subject,
        "one-shot commit failure",
        "create_edge",
        Some(PAYLOAD),
        |db, plan| {
            plan.arm_next_commit_failure_with_payload(PAYLOAD);
            db.create_edge(b, a, RelTypeId(2), props(2))
        },
    )
}

fn one_shot_index_registration() -> Vec<String> {
    failed_call(
        Subject::new(),
        "one-shot commit failure",
        "create_index_named",
        Some(PAYLOAD),
        |db, plan| {
            plan.arm_next_commit_failure_with_payload(PAYLOAD);
            db.create_index_named("Person", "email")
        },
    )
}

fn one_shot_ingest_batch() -> Vec<String> {
    let subject = Subject::new();
    let [a, b] = subject.nodes;
    failed_call(
        subject,
        "one-shot commit failure",
        "ingest commit",
        Some(PAYLOAD),
        |db, plan| {
            let w = db.begin_write()?;
            w.ingest(|batch| {
                let c = batch.create_node(vec![LabelId(2)], props(2))?;
                batch.create_edge(a, c, RelTypeId(1), PropMap::new())?;
                batch.create_edge(c, b, RelTypeId(2), props(3))?;
                Ok(())
            })
            .expect("the ingest itself succeeds");
            plan.arm_next_commit_failure_with_payload(PAYLOAD);
            w.commit()
        },
    )
}

fn intermittent_foreground_write() -> Vec<String> {
    failed_call(
        Subject::new(),
        "intermittent commit failure",
        "create_node",
        None,
        |db, plan| {
            plan.arm_intermittent_commit_failure();
            db.create_node(vec![LabelId(1)], props(2))
        },
    )
}

fn no_space_write_rejected() -> Vec<String> {
    failed_call(
        Subject::new(),
        "no-space budget_bytes=0",
        "create_node",
        None,
        |db, plan| {
            plan.arm_no_space_after_bytes(0);
            db.create_node(vec![LabelId(1)], props(2))
        },
    )
}

fn intermittent_index_backfill() -> Vec<String> {
    let subject = Subject::new();
    for n in 2..6 {
        subject
            .db
            .create_node(vec![LabelId(1)], props(n))
            .expect("node to index");
    }
    let job = subject
        .db
        .create_index(LabelId(1), PropKeyId(1))
        .expect("register the index");
    // One segment lands first, so the fault interrupts a build with progress.
    let first = subject
        .db
        .run_index_job_segment(job, BATCH)
        .expect("first segment");

    let before = commit_seq(&subject.db);
    subject.plan.arm_intermittent_commit_failure();
    let Err(error) = subject.db.run_index_job_segment(job, BATCH) else {
        panic!("the armed fault did not fire");
    };
    let mut lines = vec![
        "fault intermittent commit failure".to_owned(),
        format!("segment before the fault {first:?}"),
        format!("run_index_job_segment error {}", code(&error)),
        lane(&subject.db, LANE_BOUND).to_owned(),
    ];
    let (target, db) = subject.reopen();
    lines.extend(after_reopen(&db, before));

    let mut segments = Vec::new();
    while segments.last().is_none_or(|s| s == "Progressed") {
        assert!(segments.len() < 8, "the build does not end: {segments:?}");
        let outcome: SegmentOutcome = db.run_index_job_segment(job, BATCH).expect("segment");
        segments.push(format!("{outcome:?}"));
    }
    lines.push(format!("completion {}", segments.join(",")));
    lines.push("after completion".to_owned());
    lines.extend(dump(&db));
    lines.push(next_transaction(&db));
    finish(target, db);
    lines
}

// ---- in-flight rows ----

/// Releases the barrier even if the row fails, so the writer is never left blocked.
struct ReleaseOnDrop(FaultPlan);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release_blocked_commit();
    }
}

/// Wait until a commit is at the barrier. The sleep only paces the poll.
fn await_arrival(plan: &FaultPlan, writer: &JoinHandle<()>) {
    let start = Instant::now();
    while plan.blocked_commit_arrivals() == 0 {
        assert!(
            !writer.is_finished() && start.elapsed() < BOUND,
            "the commit never reached the barrier"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

fn blocked_commit(fault: &str, cancel: bool) -> Vec<String> {
    let subject = Subject::new();
    let before = commit_seq(&subject.db);
    let token = CancellationToken::new();
    let (staged_sender, staged) = mpsc::channel();
    let (go, go_receiver) = mpsc::channel();
    let (done_sender, done) = mpsc::channel();
    let writer = {
        let db = subject.db.clone();
        let token = token.clone();
        thread::spawn(move || {
            let w = db.begin_write_controlled(&token, None).expect("begin");
            w.create_node(vec![LabelId(1)], props(2)).expect("stage");
            staged_sender.send(()).expect("report staged");
            go_receiver.recv_timeout(BOUND).expect("go");
            let result = w.commit();
            drop(db);
            done_sender.send(result).expect("report");
        })
    };
    let release = ReleaseOnDrop(subject.plan.clone());

    // Armed only once the write is staged, so that the commit is what blocks.
    staged
        .recv_timeout(BOUND)
        .expect("the write was not staged");
    subject.plan.arm_blocked_commit();
    go.send(()).expect("let the writer commit");
    await_arrival(&subject.plan, &writer);
    assert_eq!(subject.plan.blocked_commit_arrivals(), 1);
    assert_eq!(lane(&subject.db, HELD_BOUND), "lane held");
    if cancel {
        token.cancel();
        assert!(token.is_cancelled());
    }
    assert!(
        matches!(done.try_recv(), Err(TryRecvError::Empty)),
        "the commit returned while it was held"
    );
    drop(release);
    let result = done
        .recv_timeout(BOUND)
        .expect("the commit did not end after the release");
    writer.join().expect("writer");

    let (commit, after) = match result {
        Ok(seq) => ("commit ok".to_owned(), seq),
        Err(error) => (
            format!("commit error {}", code(&error)),
            commit_seq(&subject.db),
        ),
    };
    let mut lines = vec![
        format!("fault {fault}"),
        commit,
        format!("commit_seq_change {}", change(before, after)),
        lane(&subject.db, LANE_BOUND).to_owned(),
        next_transaction(&subject.db),
    ];
    let (target, db) = subject.reopen();
    lines.push(consistency(&db));
    lines.push("after reopen".to_owned());
    lines.extend(dump(&db));
    finish(target, db);
    lines
}

fn blocked_commit_released() -> Vec<String> {
    blocked_commit("blocked commit, released", false)
}

fn blocked_commit_cancelled() -> Vec<String> {
    blocked_commit("blocked commit, cancelled while held", true)
}

fn named_thread_commit_panic() -> Vec<String> {
    let subject = Subject::new();
    let (notify, notified) = mpsc::channel();
    subject
        .plan
        .configure_panic_on_commit_for_named_thread(PANIC_THREAD, PAYLOAD, notify);
    subject.plan.arm_commit_panic();

    let start = commit_seq(&subject.db);
    on_thread(&subject.db, "recovery-other-committer", |db| {
        db.create_node(vec![LabelId(1)], props(2))
    })
    .expect("another thread must not panic")
    .expect("another thread must commit");
    assert!(notified.try_recv().is_err(), "the panic fired early");
    let before = commit_seq(&subject.db);

    let outcome = on_thread(&subject.db, PANIC_THREAD, |db| {
        db.create_node(vec![LabelId(1)], props(3))
    });
    assert_eq!(panic_text(outcome), PAYLOAD);
    notified.try_recv().expect("the plan reports the panic");

    let mut lines = vec![
        "fault named-thread commit panic".to_owned(),
        format!(
            "other thread commit ok commit_seq_change={}",
            change(start, before)
        ),
        "create_node panicked".to_owned(),
        lane(&subject.db, LANE_BOUND).to_owned(),
    ];
    let (target, db) = subject.reopen();
    lines.extend(after_reopen(&db, before));
    lines.push(next_transaction(&db));
    finish(target, db);
    lines
}

/// The call the durability-stage panic interrupts.
fn create_third_node(db: &Database) -> Result<NodeId, StorageError> {
    db.create_node(vec![LabelId(1)], props(2))
}

/// The same call without a fault, on its own database, then reopened.
fn committed_state() -> Vec<String> {
    let target = reserve();
    let db = Database::create(target.path()).expect("create");
    baseline(&db);
    let before = commit_seq(&db);
    create_third_node(&db).expect("commit without a fault");
    drop(db);
    let db = Database::open(target.path()).expect("reopen");
    let lines = outcome_section(&change(before, commit_seq(&db)), dump(&db));
    finish(target, db);
    lines
}

/// What differs between the two legal outcomes. Neither call returns an error.
fn outcome_section(commit_seq_change: &str, state: Vec<String>) -> Vec<String> {
    let mut lines = vec![
        "error code none".to_owned(),
        format!("commit_seq_change {commit_seq_change}"),
    ];
    lines.extend(state);
    lines
}

/// The panic comes after the commit's writes and before the sync. Whether the commit survives is
/// up to the engine, so both all-or-nothing states are legal.
fn durability_stage_panic() -> Outcomes {
    let subject = Subject::new();
    let [a, b] = subject.nodes;
    let before = commit_seq(&subject.db);
    let nodes_before = subject.db.node_count().expect("node_count");
    let not_committed = outcome_section("+0", dump(&subject.db));

    subject.plan.configure_panic_at_durability_stage(PAYLOAD);
    subject.plan.arm_panic_at_durability_stage();
    let outcome = on_thread(&subject.db, "recovery-committer", create_third_node);
    assert_eq!(panic_text(outcome), PAYLOAD);
    let lane = lane(&subject.db, LANE_BOUND);

    let (target, db) = subject.reopen();
    let after = commit_seq(&db);
    let nodes = db.node_count().expect("node_count");
    let taken = match (after.checked_sub(before), nodes.checked_sub(nodes_before)) {
        (Some(0), Some(0)) => "not_committed",
        (Some(1), Some(1)) => "committed",
        _ => panic!(
            "not all-or-nothing: commit_seq {before} to {after}, nodes {nodes_before} to {nodes}"
        ),
    };
    let kept = [a, b]
        .into_iter()
        .all(|node| db.node(node).expect("read a node").is_some());
    let produced = outcome_section(&change(before, after), dump(&db));
    let common = vec![
        "fault durability-stage panic".to_owned(),
        "create_node panicked".to_owned(),
        lane.to_owned(),
        consistency(&db),
        format!("kept nodes {}", if kept { "present" } else { "missing" }),
        next_transaction(&db),
    ];
    finish(target, db);

    Outcomes {
        common,
        states: [
            ("not_committed", not_committed),
            ("committed", committed_state()),
        ],
        taken,
        produced,
    }
}

// ---- proofs that the comparison is not vacuous ----

#[test]
fn an_altered_value_fails_the_comparison() {
    let row = reference::row("recovery", "one_shot_single_commit");
    let produced = one_shot_single_commit();
    let mut fixture = Fixture::read(Path::new(REFERENCE_DIR), row).expect("committed reference");
    fixture
        .verify(row, None, &produced)
        .expect("unaltered reference passes");

    let at = fixture
        .lines
        .iter()
        .position(|l| l == "commit_seq_change +0")
        .expect("a failed commit changes nothing");
    fixture.lines[at] = "commit_seq_change +1".to_owned();
    fixture.reseal();

    match fixture.verify(row, None, &produced) {
        Err(Refusal::Differs { line, .. }) => assert_eq!(line, at + 1),
        other => panic!("an altered value was not reported: {other:?}"),
    }
}

#[test]
fn an_altered_taken_outcome_fails_the_comparison() {
    let row = reference::row("recovery", "durability_stage_panic");
    let outcomes = durability_stage_panic();
    let produced = outcomes.produced_lines();
    let mut fixture = Fixture::read(Path::new(REFERENCE_DIR), row).expect("committed reference");
    fixture
        .verify_outcome(row, outcomes.taken, &produced)
        .expect("unaltered reference passes");

    // redb's own outcome is information only.
    let mut relabelled = fixture.clone();
    relabelled.redb_outcome = Some("neither".to_owned());
    relabelled
        .verify_outcome(row, outcomes.taken, &produced)
        .expect("the recorded outcome is not compared");

    let header = format!("outcome {}", outcomes.taken);
    let start = fixture
        .lines
        .iter()
        .position(|l| *l == header)
        .expect("a section for the outcome reached");
    let at = start
        + fixture.lines[start..]
            .iter()
            .position(|l| l.starts_with("commit_seq_change "))
            .expect("the section holds the change");
    fixture.lines[at] = "commit_seq_change +2".to_owned();
    fixture.reseal();

    match fixture.verify_outcome(row, outcomes.taken, &produced) {
        Err(Refusal::Differs { line, .. }) => assert_eq!(line, at + 1),
        other => panic!("an altered value was not reported: {other:?}"),
    }
}

#[test]
fn listing_matches_registry() {
    reference::assert_listing(
        TARGET,
        &[
            "an_altered_value_fails_the_comparison",
            "an_altered_taken_outcome_fails_the_comparison",
            "listing_matches_registry",
        ],
    );
}
