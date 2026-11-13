//! Phase 6, Slice 6, sub-slice 6a, Pass P1, Story 1 gate: the cancellation/deadline-aware profile
//! adapters (`execute_profile_controlled`, `execute_profile_logged_controlled`,
//! `execute_profile_and_commit_controlled`, `execute_profile_and_commit_logged_controlled`) and the
//! new `render_plan_logged` helper. Mirrors `phase4_profile.rs`'s own real on-disk-`Database`
//! fixture shape, plus `phase4_querylog.rs`'s minimal capturing-`tracing::Subscriber` convention for
//! the "logs exactly once" assertions.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use grax_core::{
    CancellationToken, Deadline, ErrorCode, LabelId, MemoryGovernor, StatementOutcome,
};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute_profile_and_commit_controlled,
    execute_profile_and_commit_logged_controlled, execute_profile_controlled,
    execute_profile_logged_controlled, lower_physical, lower_statement, parse_statement,
    push_down_filters, render_plan_logged, select_seed_and_order, BoundStatement,
    PhysicalParsedStatement, ProfileOutcome, QueryLogCtx, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

fn schema(db: &Database) -> LabelId {
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    w.commit().unwrap();
    person
}

/// Bind/lower/plan `src` through the same pipeline every adapter in this file consumes — identical
/// shape to `phase4_profile.rs`'s own `plan` helper.
fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    (physical, scopes)
}

/// The `ErrorCode` a non-`Complete` `ProfileOutcome` carries — panics if `outcome` is `Complete`.
fn outcome_code(outcome: &ProfileOutcome) -> ErrorCode {
    match outcome {
        ProfileOutcome::Complete { .. } => panic!("expected a non-Complete outcome"),
        ProfileOutcome::Partial { error, .. } | ProfileOutcome::Failed(error) => error.code(),
    }
}

// ============================================================================================
// A minimal capturing tracing::Subscriber (mirrors phase4_querylog.rs's own convention exactly)
// ============================================================================================

type CapturedEvent = BTreeMap<String, String>;

#[derive(Clone, Default)]
struct CapturingSubscriber {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

struct RecordVisitor<'a>(&'a mut CapturedEvent);

impl Visit for RecordVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl Subscriber for CapturingSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = CapturedEvent::new();
        event.record(&mut RecordVisitor(&mut fields));
        self.events.lock().unwrap().push(fields);
    }
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

fn capture(f: impl FnOnce()) -> Vec<CapturedEvent> {
    let sub = CapturingSubscriber::default();
    let events = sub.events.clone();
    tracing::subscriber::with_default(sub, f);
    let captured = events.lock().unwrap().clone();
    captured
}

// ============================================================================================
// Story 1 acceptance tests
// ============================================================================================

/// AC: `execute_profile_controlled(..., None, None)` is byte-identical to `execute_profile` — the
/// controlled/uncontrolled split must never let the two drift apart.
#[test]
fn none_none_is_byte_identical_to_uncontrolled() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("none-none-read").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _person = schema(db);
    db.create_node(vec![_person], BTreeMap::new()).unwrap();

    let (physical, scopes) = plan(db, "MATCH (n:Person) RETURN n");
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);

    let uncontrolled = grax_query::execute_profile(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    );
    let controlled = execute_profile_controlled(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    );
    let (
        ProfileOutcome::Complete {
            result: r1,
            plan: p1,
        },
        ProfileOutcome::Complete {
            result: r2,
            plan: p2,
        },
    ) = (uncontrolled, controlled)
    else {
        panic!("expected both to complete");
    };
    assert_eq!(format!("{:?}", r1.rows), format!("{:?}", r2.rows));

    // Compare structure/counters, not `time_coarse` (genuinely non-deterministic wall-clock).
    fn shape(nodes: &[grax_query::ProfiledNode]) -> Vec<(usize, String, u64, u64, usize)> {
        let mut out = Vec::new();
        fn walk(n: &grax_query::ProfiledNode, out: &mut Vec<(usize, String, u64, u64, usize)>) {
            out.push((n.id, n.name.clone(), n.rows, n.work, n.children.len()));
            for c in &n.children {
                walk(c, out);
            }
        }
        for n in nodes {
            walk(n, &mut out);
        }
        out
    }
    assert_eq!(p1.modifier, p2.modifier);
    assert_eq!(shape(&p1.segments), shape(&p2.segments));

    drop(topo);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// AC: a pre-cancelled token reaches the profiled read drive with the exact `Cancelled` code.
#[test]
fn controlled_read_prefired_cancel_is_observed() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cancel-read").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let person = schema(db);
    for _ in 0..5 {
        db.create_node(vec![person], BTreeMap::new()).unwrap();
    }

    let (physical, scopes) = plan(db, "MATCH (n:Person) RETURN n");
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let token = CancellationToken::new();
    token.cancel();

    let outcome = execute_profile_controlled(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
        Some(&token),
        None,
    );
    assert_eq!(
        outcome_code(&outcome),
        ErrorCode::Cancelled,
        "got {outcome:?}"
    );

    drop(topo);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// AC: an already-expired deadline (with no cancel token at all) independently reaches the
/// profiled read drive with the exact `DeadlineExceeded` code.
#[test]
fn controlled_read_expired_deadline_is_observed() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("deadline-read").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let person = schema(db);
    for _ in 0..5 {
        db.create_node(vec![person], BTreeMap::new()).unwrap();
    }

    let (physical, scopes) = plan(db, "MATCH (n:Person) RETURN n");
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let deadline = Deadline::after(std::time::Duration::ZERO);

    let outcome = execute_profile_controlled(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        Some(deadline),
    );
    assert_eq!(
        outcome_code(&outcome),
        ErrorCode::DeadlineExceeded,
        "got {outcome:?}"
    );

    drop(topo);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// AC: `execute_profile_and_commit_controlled` with no control commits durably, exactly like
/// `execute_profile_and_commit`.
#[test]
fn controlled_write_commits_durably_with_no_control() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("commit-no-control").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _person = schema(db);

    let (physical, scopes) = plan(db, "CREATE (:Person)");
    let write = db.begin_write().unwrap();
    let outcome = execute_profile_and_commit_controlled(
        &physical,
        &scopes,
        write,
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
        None,
        None,
    );
    assert!(
        matches!(outcome, ProfileOutcome::Complete { .. }),
        "expected Complete, got {outcome:?}"
    );

    let (read_physical, read_scopes) = plan(db, "MATCH (p:Person) RETURN p");
    let rows = grax_query::execute(
        &read_physical,
        &read_scopes,
        &StoreProductTopology::new(db.snapshot_read().unwrap()),
        &db.catalog().unwrap(),
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    )
    .unwrap();
    assert_eq!(rows.rows.len(), 1, "the profiled write must have committed");

    drop(borrowed);
    owned.close().unwrap();
}

/// AC (Halloween-safe): a token cancelled before the call prevents the profiled write from ever
/// committing.
#[test]
fn controlled_write_prefired_cancel_never_commits() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("commit-cancel").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _person = schema(db);

    let (physical, scopes) = plan(db, "CREATE (:Person)");
    let write = db.begin_write().unwrap();
    let token = CancellationToken::new();
    token.cancel();
    let outcome = execute_profile_and_commit_controlled(
        &physical,
        &scopes,
        write,
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
        Some(&token),
        None,
    );
    assert_eq!(
        outcome_code(&outcome),
        ErrorCode::Cancelled,
        "got {outcome:?}"
    );

    let (read_physical, read_scopes) = plan(db, "MATCH (p:Person) RETURN p");
    let rows = grax_query::execute(
        &read_physical,
        &read_scopes,
        &StoreProductTopology::new(db.snapshot_read().unwrap()),
        &db.catalog().unwrap(),
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    )
    .unwrap();
    assert_eq!(
        rows.rows.len(),
        0,
        "a pre-cancelled profiled write must never commit"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// AC: an already-expired deadline (no cancel token) independently prevents a profiled write from
/// ever committing, with the exact `DeadlineExceeded` code.
#[test]
fn controlled_write_expired_deadline_never_commits() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("commit-deadline").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _person = schema(db);

    let (physical, scopes) = plan(db, "CREATE (:Person)");
    let write = db.begin_write().unwrap();
    let deadline = Deadline::after(std::time::Duration::ZERO);
    let outcome = execute_profile_and_commit_controlled(
        &physical,
        &scopes,
        write,
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
        None,
        Some(deadline),
    );
    assert_eq!(
        outcome_code(&outcome),
        ErrorCode::DeadlineExceeded,
        "got {outcome:?}"
    );

    let (read_physical, read_scopes) = plan(db, "MATCH (p:Person) RETURN p");
    let rows = grax_query::execute(
        &read_physical,
        &read_scopes,
        &StoreProductTopology::new(db.snapshot_read().unwrap()),
        &db.catalog().unwrap(),
        &HashMap::new(),
        db.database_id(),
        &MemoryGovernor::new(1 << 20),
        Caps::default(),
    )
    .unwrap();
    assert_eq!(
        rows.rows.len(),
        0,
        "an expired-deadline profiled write must never commit"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// AC (ADR-038): the controlled logged read/write paths each emit exactly one query-log event,
/// across all four combinations of {read, write} × {success, cancelled}.
#[test]
fn controlled_logged_paths_log_exactly_once() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("log-once").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let person = schema(db);
    db.create_node(vec![person], BTreeMap::new()).unwrap();

    // Successful controlled read.
    let (physical, scopes) = plan(db, "MATCH (n:Person) RETURN n");
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let events = capture(|| {
        let _ = execute_profile_logged_controlled(
            "MATCH (n:Person) RETURN n",
            &physical,
            &scopes,
            &topo,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
            QueryLogCtx::default(),
            None,
            None,
        );
    });
    assert_eq!(events.len(), 1, "successful controlled read: {events:?}");

    // Cancelled controlled read.
    let cancelled_token = CancellationToken::new();
    cancelled_token.cancel();
    let events = capture(|| {
        let _ = execute_profile_logged_controlled(
            "MATCH (n:Person) RETURN n",
            &physical,
            &scopes,
            &topo,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
            QueryLogCtx::default(),
            Some(&cancelled_token),
            None,
        );
    });
    assert_eq!(events.len(), 1, "cancelled controlled read: {events:?}");

    // Successful controlled write.
    let (write_physical, write_scopes) = plan(db, "CREATE (:Person)");
    let write = db.begin_write().unwrap();
    let events = capture(|| {
        let _ = execute_profile_and_commit_logged_controlled(
            "CREATE (:Person)",
            &write_physical,
            &write_scopes,
            write,
            &HashMap::new(),
            db.database_id(),
            &MemoryGovernor::new(1 << 20),
            Caps::default(),
            QueryLogCtx::default(),
            None,
            None,
        );
    });
    assert_eq!(events.len(), 1, "successful controlled write: {events:?}");

    // Cancelled controlled write.
    let (write_physical, write_scopes) = plan(db, "CREATE (:Person)");
    let write = db.begin_write().unwrap();
    let token = CancellationToken::new();
    token.cancel();
    let events = capture(|| {
        let _ = execute_profile_and_commit_logged_controlled(
            "CREATE (:Person)",
            &write_physical,
            &write_scopes,
            write,
            &HashMap::new(),
            db.database_id(),
            &MemoryGovernor::new(1 << 20),
            Caps::default(),
            QueryLogCtx::default(),
            Some(&token),
            None,
        );
    });
    assert_eq!(events.len(), 1, "cancelled controlled write: {events:?}");

    drop(topo);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

/// AC: `render_plan_logged` renders identically to `render_plan` and emits exactly one query-log
/// event, for a read, a write, and index DDL alike.
#[test]
fn render_plan_logged_is_a_pure_logging_addition() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("render-plan-logged").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _person = schema(db);
    {
        let w = db.begin_write().unwrap();
        w.intern_propkey("name").unwrap();
        w.commit().unwrap();
    }

    // Node-for-node shape: (id, name, args-as-(name,value) pairs, child count).
    type NodeShape = (u64, String, Vec<(String, String)>, usize);

    fn flatten_bare(n: &grax_query::PlanNode, out: &mut Vec<NodeShape>) {
        out.push((
            n.id as u64,
            n.name.clone(),
            n.args.clone(),
            n.children.len(),
        ));
        for c in &n.children {
            flatten_bare(c, out);
        }
    }
    fn flatten_public(n: &grax_core::PublicPlanNode, out: &mut Vec<NodeShape>) {
        out.push((
            n.id,
            n.name.clone(),
            n.args
                .iter()
                .map(|a| (a.name.clone(), a.value.clone()))
                .collect(),
            n.children.len(),
        ));
        for c in &n.children {
            flatten_public(c, out);
        }
    }

    for src in [
        "MATCH (n) RETURN n",
        "CREATE (:Person)",
        "CREATE INDEX ON :Person(name)",
        "DROP INDEX ON :Person(name)",
    ] {
        let (physical, _scopes) = plan(db, src);
        let bare = grax_query::render_plan(&physical);
        let mut logged = None;
        let events = capture(|| {
            logged = Some(render_plan_logged(
                src,
                &physical,
                &HashMap::new(),
                QueryLogCtx::default(),
            ));
        });
        assert_eq!(events.len(), 1, "src={src}: {events:?}");
        let event = &events[0];
        assert_eq!(
            event.get("status").map(String::as_str),
            Some("ok"),
            "src={src}: {event:?}"
        );
        assert_eq!(
            event.get("row_count").map(String::as_str),
            Some("0"),
            "src={src}: {event:?}"
        );

        let StatementOutcome::Plan { plan: logged_plan } = logged.unwrap() else {
            panic!("expected StatementOutcome::Plan");
        };
        assert_eq!(bare.segments.len(), logged_plan.segments.len(), "src={src}");
        for (bare_seg, logged_seg) in bare.segments.iter().zip(logged_plan.segments.iter()) {
            let mut bare_flat = Vec::new();
            flatten_bare(bare_seg, &mut bare_flat);
            let mut logged_flat = Vec::new();
            flatten_public(logged_seg, &mut logged_flat);
            assert_eq!(bare_flat, logged_flat, "src={src}");
        }
    }

    drop(borrowed);
    owned.close().unwrap();
}
