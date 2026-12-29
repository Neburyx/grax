//! Phase 4 slice 18 gate: query logging + injection safety (ADR-038). A minimal hand-rolled
//! `tracing::Subscriber` captures every emitted event's fields into a `Vec` for assertion —
//! no extra test-only tracing dependency needed beyond the `tracing`/`tracing-subscriber`
//! already in the workspace.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use grax_core::{CancellationToken, MemoryGovernor, MemoryOwner, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_logged, execute_logged_controlled,
    execute_write_and_commit_logged, execute_write_logged, execute_write_logged_controlled,
    lower_physical, lower_statement, parse_statement, push_down_filters, select_seed_and_order,
    BoundStatement, ExecError, PhysicalParsedStatement, QueryLogCtx, QueryLogOpts, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, TraverseError};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

// ============================================================================================
// A minimal capturing tracing::Subscriber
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

/// Run `f` under a fresh capturing subscriber and return every event it captured.
fn capture(f: impl FnOnce()) -> Vec<CapturedEvent> {
    let sub = CapturingSubscriber::default();
    let events = sub.events.clone();
    tracing::subscriber::with_default(sub, f);
    let captured = events.lock().unwrap().clone();
    captured
}

/// The single `grax_query::querylog` event among `events` (panics if none/more than one, since
/// every test here drives exactly one statement).
fn the_querylog_event(events: &[CapturedEvent]) -> &CapturedEvent {
    assert_eq!(
        events.len(),
        1,
        "expected exactly one event, got {events:?}"
    );
    &events[0]
}

/// No field's captured string value contains `needle` anywhere.
fn assert_no_field_contains(event: &CapturedEvent, needle: &str) {
    for (field, value) in event {
        assert!(
            !value.contains(needle),
            "field {field:?} leaked the needle: {value:?}"
        );
    }
}

// ============================================================================================
// Plumbing (bind/lower/plan), matching the other phase4_*.rs test files' shape
// ============================================================================================

fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (
        Vec<BTreeMap<String, Slot>>,
        Vec<std::collections::BTreeSet<Slot>>,
    ) = match &bound.statement {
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

fn run_logged(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    opts: QueryLogOpts,
) -> (Result<ResultSet, ExecError>, Vec<CapturedEvent>) {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let mut result = None;
    let events = capture(|| {
        result = Some(execute_logged(
            src,
            &physical,
            &scopes,
            &topo,
            &catalog,
            params,
            db.database_id(),
            &gov,
            Caps::default(),
            // Slice 16a: the query-log wrappers now take a `QueryLogCtx`; this helper keeps its
            // `QueryLogOpts` surface (the opt-in tests below still build one) and wraps it with no
            // correlation id, so those tests are unaffected by the correlation carrier.
            QueryLogCtx {
                opts,
                request_id: None,
            },
        ));
    });
    (result.unwrap(), events)
}

// ============================================================================================
// Smoke: execute_logged/execute_write_and_commit_logged behave exactly like their unlogged
// counterparts — logging is purely observational.
// ============================================================================================

#[test]
fn execute_logged_matches_plain_execute() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("smoke").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    w.commit().unwrap();
    db.create_node(vec![person], BTreeMap::new()).unwrap();

    let (physical, scopes) = plan(db, "MATCH (n:Person) RETURN n");
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let plain = execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .unwrap();

    let (logged, events) = run_logged(
        db,
        "MATCH (n:Person) RETURN n",
        &HashMap::new(),
        QueryLogOpts::default(),
    );
    let logged = logged.unwrap();
    assert_eq!(format!("{:?}", plain.rows), format!("{:?}", logged.rows));
    assert_eq!(events.len(), 1, "exactly one query-log event per statement");

    drop(catalog);
    drop(topo);
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// query_log_no_literal_leak / query_log_no_param_leak (the gate tests for redaction)
// ============================================================================================

#[test]
fn query_log_shows_each_comment_as_one_space() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("comment-leak").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let logged = |secret: &str| {
        let src =
            format!("MATCH (n)/* {secret} 7 '{secret}' */RETURN 41 // {secret}\r\n, n/*{secret}*/");
        let (result, events) = run_logged(db, &src, &HashMap::new(), QueryLogOpts::default());
        result.unwrap();
        let event = the_querylog_event(&events);
        assert_no_field_contains(event, secret);
        (
            event.get("normalized_statement").unwrap().to_string(),
            event.get("plan_hash").unwrap().to_string(),
        )
    };
    let first = logged("first-secret");
    assert_eq!(first.0, "MATCH (n) RETURN ?  \r\n, n ");
    assert_eq!(first, logged("another, longer secret"));
    assert_eq!(
        grax_query::normalize("RETURN 1 /* open secret"),
        "<unparseable statement>"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn query_log_no_literal_leak() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("literal-leak").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let sentinel = "SENTINEL-SECRET-INLINE-abc123";
    let src = format!(r#"CREATE (n:Person {{ssn: "{sentinel}"}})"#);

    let (physical, scopes) = plan(db, &src);
    let write = db.begin_write().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let events = capture(|| {
        let _ = execute_write_and_commit_logged(
            &src,
            &physical,
            &scopes,
            write,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
            QueryLogCtx::default(),
            None,
            None,
        );
    });
    let event = the_querylog_event(&events);
    assert_no_field_contains(event, sentinel);
    assert!(
        event
            .get("normalized_statement")
            .unwrap()
            .contains("ssn: ?"),
        "normalized statement must still show the redacted shape: {event:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn query_log_no_param_leak() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("param-leak").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    w.intern_propkey("ssn").unwrap();
    w.commit().unwrap();
    db.create_node(vec![person], BTreeMap::new()).unwrap();

    let sentinel = "SENTINEL-SECRET-PARAM-xyz789";
    let mut params = HashMap::new();
    params.insert("ssn".to_string(), Value::Str(sentinel.to_string()));

    let (_result, events) = run_logged(
        db,
        "MATCH (n:Person) WHERE n.ssn = $ssn RETURN n",
        &params,
        QueryLogOpts::default(),
    );
    let event = the_querylog_event(&events);
    assert_no_field_contains(event, sentinel);
    // The parameter *name* is exactly what ADR-038 says is safe to log.
    assert!(
        event.get("param_names").unwrap().contains("ssn"),
        "param name must still be logged: {event:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn debug_opt_in_reveals_raw_text_and_params_but_default_never_does() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("opt-in").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let sentinel = "SENTINEL-OPT-IN-secret";
    let mut params = HashMap::new();
    params.insert("x".to_string(), Value::Str(sentinel.to_string()));
    let src = "RETURN $x";

    let (_r, default_events) = run_logged(db, src, &params, QueryLogOpts::default());
    let default_event = the_querylog_event(&default_events);
    assert_no_field_contains(default_event, sentinel);
    assert_eq!(
        default_event.get("raw_statement").map(String::as_str),
        Some("None")
    );
    assert_eq!(
        default_event.get("raw_params").map(String::as_str),
        Some("None")
    );

    let (_r, opted_in_events) = run_logged(
        db,
        src,
        &params,
        QueryLogOpts {
            raw_statement: true,
            raw_params: true,
        },
    );
    let opted_in_event = the_querylog_event(&opted_in_events);
    assert!(
        opted_in_event.get("raw_statement").unwrap().contains(src),
        "opt-in must reveal the raw statement text: {opted_in_event:?}"
    );
    assert!(
        opted_in_event.get("raw_params").unwrap().contains(sentinel),
        "opt-in must reveal the raw parameter value: {opted_in_event:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// params_no_injection
// ============================================================================================

/// A parameter value containing Cypher-meta-looking text is compared as an opaque string, never
/// re-parsed/re-interpreted as query syntax. Two-sided proof: (a) a node whose real property is a
/// plain benign value does NOT match when queried with the meta-looking parameter (no injected
/// side query runs), and (b) a node whose real property IS exactly that meta-looking string DOES
/// match (round-trip fidelity — proving it's compared as a literal string, not executed).
#[test]
fn params_no_injection() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("no-injection").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    w.commit().unwrap();

    let payload = "'; MATCH (x) DETACH DELETE x; //";
    let benign = db
        .create_node(
            vec![person],
            BTreeMap::from([(name, Value::Str("Alice".to_string()))]),
        )
        .unwrap();
    let payload_node = db
        .create_node(
            vec![person],
            BTreeMap::from([(name, Value::Str(payload.to_string()))]),
        )
        .unwrap();

    let mut params = HashMap::new();
    params.insert("name".to_string(), Value::Str(payload.to_string()));

    let (physical, scopes) = plan(db, "MATCH (n:Person) WHERE n.name = $name RETURN n");
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let rows = execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .expect("no injection: this must execute as an ordinary, safe comparison");

    assert_eq!(rows.rows.len(), 1, "matches only the payload-valued node");
    match &rows.rows[0][0] {
        grax_core::ResultCell::Node(n) => assert_eq!(n.id, payload_node),
        other => panic!("expected a node, got {other:?}"),
    }

    // Both nodes still exist — no "DETACH DELETE" from the payload ever ran.
    assert!(db
        .snapshot_read()
        .unwrap()
        .node(benign, db.database_id())
        .unwrap()
        .is_some());
    assert!(db
        .snapshot_read()
        .unwrap()
        .node(payload_node, db.database_id())
        .unwrap()
        .is_some());

    drop(catalog);
    drop(topo);
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// A secret must not leak through the *error* path either (ADR-038: "this extends to error and
// panic logs") — `ExecError::InvalidSkipLimit(Value)` embeds the bad value in its `Display`, so
// logging the error's `.to_string()` (instead of a fixed error-kind label) would leak it.
// ============================================================================================

#[test]
fn query_log_error_path_never_leaks_a_secret_via_display_text() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("error-leak").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let sentinel = "SENTINEL-BAD-SKIP-VALUE";
    let mut params = HashMap::new();
    params.insert("n".to_string(), Value::Str(sentinel.to_string()));

    let (result, events) = run_logged(db, "RETURN 1 SKIP $n", &params, QueryLogOpts::default());
    assert!(
        matches!(result, Err(ExecError::InvalidSkipLimit(_))),
        "expected InvalidSkipLimit, got {result:?}"
    );
    let event = the_querylog_event(&events);
    assert_no_field_contains(event, sentinel);
    assert_eq!(
        event.get("error_kind").map(String::as_str),
        Some("invalid_skip_limit"),
        "a fixed error-kind label, not the error's own Display text: {event:?}"
    );
    assert_eq!(event.get("status").map(String::as_str), Some("error"));

    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// execute_logged_controlled (Phase 6 Slice 2c): the additive, cancellation-aware eager read
// boundary. execute_logged is now a `None, None` call into it, so these tests prove the shared
// primitive both paths run through.
// ============================================================================================

#[test]
fn execute_logged_controlled_success_matches_uncontrolled_and_logs_once() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("controlled-success").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    w.commit().unwrap();
    db.create_node(vec![person], BTreeMap::new()).unwrap();

    let src = "MATCH (n:Person) RETURN n";
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let params = HashMap::new();

    // Same physical/scopes/topo/catalog/params for both calls, isolating the added cancellation
    // controls (`None, None` vs. `Some(&token), None`) as the only variable between them.
    let gov_uncontrolled = MemoryGovernor::new(1 << 20);
    let mut uncontrolled = None;
    capture(|| {
        uncontrolled = Some(execute_logged(
            src,
            &physical,
            &scopes,
            &topo,
            &catalog,
            &params,
            db.database_id(),
            &gov_uncontrolled,
            Caps::default(),
            QueryLogCtx::default(),
        ));
    });
    let uncontrolled = uncontrolled.unwrap().unwrap();

    let gov_controlled = MemoryGovernor::new(1 << 20);
    let token = CancellationToken::new();
    let mut controlled = None;
    let events = capture(|| {
        controlled = Some(execute_logged_controlled(
            src,
            &physical,
            &scopes,
            &topo,
            &catalog,
            &params,
            db.database_id(),
            &gov_controlled,
            Caps::default(),
            QueryLogCtx::default(),
            Some(&token),
            None,
        ));
    });
    let controlled = controlled.unwrap().unwrap();

    assert_eq!(
        format!("{:?}", uncontrolled.rows),
        format!("{:?}", controlled.rows),
        "a live, unfired token must not change the eager result"
    );
    assert_eq!(uncontrolled.columns, controlled.columns);

    let event = the_querylog_event(&events);
    assert_eq!(event.get("status").map(String::as_str), Some("ok"));
    assert_eq!(event.get("row_count").map(String::as_str), Some("1"));

    drop(catalog);
    drop(topo);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn execute_logged_controlled_prefired_cancel_is_typed_logs_once_and_releases_memory() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("controlled-cancel").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    w.commit().unwrap();
    db.create_node(vec![person], BTreeMap::new()).unwrap();
    db.create_node(vec![person], BTreeMap::new()).unwrap();
    db.create_node(vec![person], BTreeMap::new()).unwrap();

    let src = "MATCH (n:Person) RETURN n";
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);

    let query_baseline = gov.in_use_by(MemoryOwner::Query);
    let output_baseline = gov.in_use_by(MemoryOwner::OutputChannel);

    let token = CancellationToken::new();
    token.cancel();
    let mut result = None;
    let events = capture(|| {
        result = Some(execute_logged_controlled(
            src,
            &physical,
            &scopes,
            &topo,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
            QueryLogCtx::default(),
            Some(&token),
            None,
        ));
    });
    let result = result.unwrap();

    assert!(
        matches!(result, Err(ExecError::Traverse(TraverseError::Cancelled))),
        "expected a typed Cancelled error, got {result:?}"
    );

    assert_eq!(
        gov.in_use_by(MemoryOwner::Query),
        query_baseline,
        "the Query reservation must be released on cancellation"
    );
    assert_eq!(
        gov.in_use_by(MemoryOwner::OutputChannel),
        output_baseline,
        "the OutputChannel reservation must be released on cancellation"
    );

    let event = the_querylog_event(&events);
    assert_eq!(event.get("status").map(String::as_str), Some("error"));
    assert_eq!(
        event.get("error_kind").map(String::as_str),
        Some("traverse")
    );

    drop(catalog);
    drop(topo);
    drop(borrowed);
    owned.close().unwrap();
}

// ============================================================================================
// execute_write_logged_controlled (Phase 6 Slice 4c, Story 5): the write-side counterpart of
// execute_logged_controlled. execute_write_logged is now a `None, None` call into it, so these
// tests prove the shared primitive both write paths run through.
// ============================================================================================

#[test]
fn execute_write_logged_controlled_success_matches_uncontrolled_and_logs_once() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-controlled-success").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("name").unwrap();
    w.commit().unwrap();

    let src = "CREATE (n:Person {name: 'Zoe'}) RETURN n";
    let (physical, scopes) = plan(db, src);
    let params = HashMap::new();

    // Two independent write transactions -- one per call -- so neither drive's own mutation is
    // visible to the other; each is rolled back afterward, isolating the added cancellation
    // controls (`None, None` vs. `Some(&token), None`) as the only variable between them.
    let gov_uncontrolled = MemoryGovernor::new(1 << 20);
    let write_uncontrolled = db.begin_write().unwrap();
    let topo_uncontrolled = StoreProductTopology::new(write_uncontrolled.local_read());
    let catalog_uncontrolled = write_uncontrolled.catalog();
    let mut uncontrolled = None;
    capture(|| {
        uncontrolled = Some(execute_write_logged(
            src,
            &physical,
            &scopes,
            &topo_uncontrolled,
            &catalog_uncontrolled,
            &write_uncontrolled,
            &params,
            db.database_id(),
            &gov_uncontrolled,
            Caps::default(),
            QueryLogCtx::default(),
        ));
    });
    let uncontrolled = uncontrolled.unwrap().unwrap();
    write_uncontrolled.rollback();

    let gov_controlled = MemoryGovernor::new(1 << 20);
    let write_controlled = db.begin_write().unwrap();
    let topo_controlled = StoreProductTopology::new(write_controlled.local_read());
    let catalog_controlled = write_controlled.catalog();
    let token = CancellationToken::new();
    let mut controlled = None;
    let events = capture(|| {
        controlled = Some(execute_write_logged_controlled(
            src,
            &physical,
            &scopes,
            &topo_controlled,
            &catalog_controlled,
            &write_controlled,
            &params,
            db.database_id(),
            &gov_controlled,
            Caps::default(),
            QueryLogCtx::default(),
            Some(&token),
            None,
        ));
    });
    let controlled = controlled.unwrap().unwrap();
    write_controlled.rollback();

    assert_eq!(
        format!("{:?}", uncontrolled.rows),
        format!("{:?}", controlled.rows),
        "a live, unfired token must not change the write result"
    );
    assert_eq!(uncontrolled.columns, controlled.columns);

    let event = the_querylog_event(&events);
    assert_eq!(event.get("status").map(String::as_str), Some("ok"));
    assert_eq!(event.get("row_count").map(String::as_str), Some("1"));

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn execute_write_logged_controlled_prefired_cancel_is_typed_logs_once_and_releases_memory() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-controlled-cancel").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.commit().unwrap();

    let src = "CREATE (n:Person {name: 'Zoe'}) RETURN n";
    let (physical, scopes) = plan(db, src);
    let write = db.begin_write().unwrap();
    let topo = StoreProductTopology::new(write.local_read());
    let catalog = write.catalog();
    let gov = MemoryGovernor::new(1 << 20);

    let query_baseline = gov.in_use_by(MemoryOwner::Query);
    let output_baseline = gov.in_use_by(MemoryOwner::OutputChannel);

    let token = CancellationToken::new();
    token.cancel();
    let mut result = None;
    let events = capture(|| {
        result = Some(execute_write_logged_controlled(
            src,
            &physical,
            &scopes,
            &topo,
            &catalog,
            &write,
            &HashMap::new(),
            db.database_id(),
            &gov,
            Caps::default(),
            QueryLogCtx::default(),
            Some(&token),
            None,
        ));
    });
    let result = result.unwrap();

    assert!(
        matches!(result, Err(ExecError::Traverse(TraverseError::Cancelled))),
        "expected a typed Cancelled error, got {result:?}"
    );

    assert_eq!(
        gov.in_use_by(MemoryOwner::Query),
        query_baseline,
        "the Query reservation must be released on cancellation"
    );
    assert_eq!(
        gov.in_use_by(MemoryOwner::OutputChannel),
        output_baseline,
        "the OutputChannel reservation must be released on cancellation"
    );

    let event = the_querylog_event(&events);
    assert_eq!(event.get("status").map(String::as_str), Some("error"));

    write.rollback();
    drop(borrowed);
    owned.close().unwrap();
}
