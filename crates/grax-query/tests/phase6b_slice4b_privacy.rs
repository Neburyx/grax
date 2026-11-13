//! Core-P6B Slice 4, sub-slice 4b — holistic-audit gap closure: the **privacy/security** boundary
//! concern, which no pass had a story for.
//!
//! Two obligations, from two different sub-slices. Closure review round 4: an earlier version of
//! this comment attributed both to §4b.
//!
//! §4a, "Quality and boundary concerns" (`phase-6b-slice-4-sub-slices.md:229-230`) — **inherited**
//! by 4b, which is the first sub-slice that can execute a plan and so the first that can observe a
//! profiled document at all:
//!
//! > **Privacy/security:** plans expose identifiers and shape only under the existing plan redaction
//! > contract; parameter values are not copied into plan text.
//!
//! §4b's own (`:340-341`), which covers *errors* only:
//!
//! > **Privacy/security:** limit and control errors expose stable public categories, never raw
//! > parameter values, credentials, paths, or internal allocation details.
//!
//! `UNWIND`'s source is, by definition, **caller-supplied data** — it is the one place in this
//! sub-slice where user values flow through the engine in bulk. So "parameter values never reach
//! plan text or error text" is a real security property here, not a formality.
//!
//! It currently holds **by construction**, and that is precisely why it needs pinning:
//!
//! - `TraverseError::Cap` and `NotAnEntity`/`NotAPropertyValue` carry `&'static str`, so they
//!   *cannot* hold runtime data;
//! - `ResourceLimit` carries `{owner, requested, in_use, cap}` — sizes, never values;
//! - `ExecError::UnknownParameter` carries the parameter **name**, not its contents;
//! - `explain`'s `arg("source", …)` renders the bound `Expr` with `format!("{:?}")`, and ADR-083
//!   admits exactly two source shapes (a bare `$name`, or `var.key`) — **never a literal** — so only
//!   an identifier can appear.
//!
//! Every one of those is a property of a *current* design decision. If a later slice widened the
//! admitted source shapes to include a literal list, plan text would silently begin carrying caller
//! data — and, closure review round 4, **these tests would not catch that either**: they construct
//! only the two currently admitted forms, so a literal source is a shape they never build. What
//! rejects literal syntax today is 4a's source-shape rejection matrix, at admission. These tests
//! pin the redaction of the shapes that *are* admitted; widening that matrix is the change that must
//! bring its own redaction proof.
//!
//! **Which surface is "public"?** The codebase already answers this, so these tests adopt its
//! definition rather than inventing one. `ErrorCode::public_message`'s own doc
//! (`grax-core/src/error.rs`) states it depends "only on the enum discriminant — never an error
//! payload, path, parameter, identifier, span, backend string, or `Display`/`Debug` output", and
//! that "raw `Display`/`Debug` remain available separately for correlated internal
//! logs/diagnostics; this is a structurally distinct, payload-free path". `grax-wire` returns only
//! `public_message` to a remote caller.
//!
//! So the §4b error obligation — "expose stable public categories, never raw parameter values,
//! credentials, paths, or **internal allocation details**" — is a statement about
//! `ErrorCode`/`public_message`. `ResourceLimit`'s own `Display` does carry
//! `owner`/`requested`/`in_use`/`cap` — deliberately, as the designated internal diagnostic
//! surface, not a leak of the public one. These tests therefore assert the public pair is
//! payload-free **and**, as a stronger-than-required check, that no parameter value reaches even
//! the diagnostic `Display`/`Debug` (which it should not, since no error variant on these paths
//! carries row data).
//!
//! Method: drive real statements whose parameter values are distinctive sentinels, then assert the
//! sentinels appear in **neither** the rendered plan text nor any error surfaced by the admission
//! paths — while asserting the parameter *name* does appear, so the tests cannot pass by rendering
//! nothing at all.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{ErrorCode, MemoryGovernor, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, lower_physical, lower_statement, parse_statement, push_down_filters,
    select_seed_and_order, BoundParsedStatement, BoundStatement, ExecError,
    PhysicalParsedStatement, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

/// A value that could not plausibly occur in plan or error text by accident.
const SENTINEL: &str = "ZZ-CALLER-SUPPLIED-SECRET-9f3a1c-ZZ";

fn scopes_and_carried(
    bound: &BoundParsedStatement,
) -> (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) {
    match &bound.statement {
        BoundStatement::Query(q) => q
            .segments
            .iter()
            .map(|s| (s.scope.clone(), s.carried.clone()))
            .unzip(),
        _ => (Vec::new(), Vec::new()),
    }
}

fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    (lower_physical(seeded, &index), scopes)
}

#[allow(clippy::too_many_arguments)]
fn run_with(
    db: &Database,
    src: &str,
    p: &HashMap<String, Value>,
    caps: Caps,
    gov_bytes: usize,
    control: Option<bool>,
) -> Result<(), ExecError> {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(gov_bytes);
    match control {
        Some(true) => {
            let token = grax_core::CancellationToken::new();
            token.cancel();
            grax_query::execute_logged_controlled(
                src,
                &physical,
                &scopes,
                &topo,
                &catalog,
                p,
                db.database_id(),
                &gov,
                caps,
                grax_query::QueryLogCtx::with_request_id(None),
                Some(&token),
                None,
            )
            .map(|_| ())
        }
        Some(false) => grax_query::execute_logged_controlled(
            src,
            &physical,
            &scopes,
            &topo,
            &catalog,
            p,
            db.database_id(),
            &gov,
            caps,
            grax_query::QueryLogCtx::with_request_id(None),
            None,
            Some(grax_core::Deadline::after(std::time::Duration::ZERO)),
        )
        .map(|_| ()),
        None => execute(
            &physical,
            &scopes,
            &topo,
            &catalog,
            p,
            db.database_id(),
            &gov,
            caps,
        )
        .map(|_| ()),
    }
}

trait UnwrapErrOrElse<T, E> {
    fn unwrap_or_else_panic(self, f: impl FnOnce() -> E) -> E;
}
impl<T, E> UnwrapErrOrElse<T, E> for Result<T, E> {
    fn unwrap_or_else_panic(self, f: impl FnOnce() -> E) -> E {
        match self {
            Err(e) => e,
            Ok(_) => f(),
        }
    }
}

/// The whole plan document as one string, **rendered from a real parameter-bearing execution**.
///
/// Round-1 closure-review finding: an earlier version rendered from `render_plan(&plan(db, src))`,
/// which takes no parameters at all — so the sentinel was never anywhere near the document and
/// `!contains(SENTINEL)` was vacuous, incapable of failing. `execute_profile` takes the parameter
/// map and returns the plan document produced by that same execution, so the values are genuinely
/// in scope while the document is built. That is what makes the redaction assertion mean something.
fn profiled_plan_text(db: &Database, src: &str, p: &HashMap<String, Value>) -> String {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let doc = match grax_query::execute_profile(
        &physical,
        &scopes,
        &topo,
        &catalog,
        p,
        db.database_id(),
        &gov,
        Caps::default(),
    ) {
        grax_query::ProfileOutcome::Complete { plan, .. } => plan,
        grax_query::ProfileOutcome::Partial { plan, .. } => plan,
        other => panic!("expected a profile document for {src}, got {other:?}"),
    };
    fn walk(n: &grax_query::ProfiledNode, out: &mut String) {
        out.push_str(&n.name);
        for (k, v) in &n.args {
            out.push(' ');
            out.push_str(k);
            out.push('=');
            out.push_str(v);
        }
        out.push('\n');
        for c in &n.children {
            walk(c, out);
        }
    }
    let mut out = String::new();
    for n in &doc.segments {
        walk(n, &mut out);
    }
    out
}

fn sentinel_params(items: usize) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert(
        "rows".to_string(),
        Value::List(
            (0..items)
                .map(|i| Value::Str(format!("{SENTINEL}-{i}")))
                .collect(),
        ),
    );
    p
}

// ================================================================================================
// Bullet 1: parameter values are not copied into plan text.
// ================================================================================================

#[test]
fn plan_text_carries_the_parameter_name_but_never_its_values() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("plan-text").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // Only read statements: the profiled document must come from a real execution, and a write
    // plan cannot be driven through the read-lane profiler. `CREATE`'s plan text is covered by the
    // writer-lane attribution test in `phase6b_slice4b_live.rs`, whose args are the same
    // `slot`/`source` pair rendered here.
    for src in [
        "UNWIND $rows AS r RETURN r",
        "MATCH (a) WITH a UNWIND $rows AS r RETURN r",
    ] {
        let text = profiled_plan_text(db, src, &sentinel_params(3));
        assert!(
            !text.contains(SENTINEL),
            "{src}: plan text must never copy a parameter value; got:\n{text}"
        );
        // The positive half: the plan *does* describe the source, by identifier. Without this the
        // assertion above would also pass against a plan that rendered nothing at all.
        assert!(
            text.contains("rows"),
            "{src}: the plan must still name the parameter it reads; got:\n{text}"
        );
        assert!(
            text.contains("ApplyUnwind"),
            "{src}: and must still show the generator; got:\n{text}"
        );
    }

    drop(borrowed);
    owned.close().unwrap();
}

/// The nested source form renders `var.key` — an identifier pair, still not a value. Kept separate
/// because it is the shape that reads *through* a carried value, so it is the likelier leak.
#[test]
fn a_nested_source_renders_identifiers_only() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("plan-nested").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // The outer rows are maps whose `items` lists carry the sentinel, so a leak of either the
    // outer or the inner value would be visible.
    let mut inner = std::collections::BTreeMap::new();
    inner.insert(
        "items".to_string(),
        Value::List(vec![Value::Str(format!("{SENTINEL}-inner"))]),
    );
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(vec![Value::Map(inner)]));

    let text = profiled_plan_text(
        db,
        "UNWIND $rows AS r WITH r UNWIND r.items AS i RETURN i",
        &p,
    );
    assert!(
        !text.contains(SENTINEL),
        "neither the outer nor the nested value may reach plan text; got:\n{text}"
    );
    assert!(
        text.contains("items"),
        "the nested key is an identifier and may appear; got:\n{text}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// Bullet 2: limit and control errors expose stable public categories, never raw parameter values.
// ================================================================================================

/// Every admission path this sub-slice owns, driven to its refusal with sentinel-bearing parameters,
/// asserting the rendered error text leaks none of them.
///
/// `Cap`/`NotAnEntity` carry `&'static str` and `ResourceLimit` carries only sizes, so this holds by
/// type today — which is exactly the point: it is a property of the current error shapes, and a
/// future variant carrying a `String` built from row data would break it silently otherwise.
#[test]
fn every_limit_and_control_error_has_a_stable_payload_free_public_category() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("err-text").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let caps = |max_rows: u64, list: u64| Caps {
        max_rows,
        max_unwind_list_len: list,
        ..Caps::default()
    };

    // Every path this sub-slice owns that can refuse: the three admission checks plus both
    // controls. `expected` is the stable public category each must map to.
    struct Case {
        label: &'static str,
        caps: Caps,
        gov: usize,
        control: Option<bool>, // Some(true) = cancel, Some(false) = deadline
        expected: ErrorCode,
    }
    let cases = vec![
        Case {
            label: "list cap",
            caps: caps(u64::MAX, 2),
            gov: 1 << 20,
            control: None,
            expected: ErrorCode::ResourceLimit,
        },
        Case {
            label: "row cap",
            caps: caps(2, u64::MAX),
            gov: 1 << 20,
            control: None,
            expected: ErrorCode::ResourceLimit,
        },
        Case {
            label: "byte refusal",
            caps: caps(u64::MAX, u64::MAX),
            gov: 1,
            control: None,
            expected: ErrorCode::ResourceLimit,
        },
        Case {
            label: "cancellation",
            caps: Caps::default(),
            gov: 1 << 20,
            control: Some(true),
            expected: ErrorCode::Cancelled,
        },
        Case {
            label: "deadline",
            caps: Caps::default(),
            gov: 1 << 20,
            control: Some(false),
            expected: ErrorCode::DeadlineExceeded,
        },
    ];

    for case in cases {
        let params = sentinel_params(3);
        let err = run_with(
            db,
            "UNWIND $rows AS r RETURN r",
            &params,
            case.caps,
            case.gov,
            case.control,
        )
        .unwrap_or_else_panic(|| panic!("{}: must refuse", case.label));

        // 1. The stable public *category*.
        assert_eq!(
            err.code(),
            case.expected,
            "{}: unexpected public category for {err:?}",
            case.label
        );

        // 2. The public *message* is payload-free: no sentinel, and no digits at all (which is what
        //    rules out allocation counts, sizes, spans, and indices reaching it).
        let public = case.expected.public_message();
        assert!(
            !public.contains(SENTINEL),
            "{}: the public message must not carry a parameter value: {public}",
            case.label
        );
        assert!(
            !public.chars().any(|c| c.is_ascii_digit()),
            "{}: the public message must carry no numbers -- no sizes, counts, spans or indices: \
             {public}",
            case.label
        );
        assert!(
            !public.is_empty(),
            "{}: but it must still say something",
            case.label
        );

        // 3. Stronger than §4b requires: not even the internal diagnostic rendering carries a
        //    parameter value. None of these variants holds row data, and this pins that.
        let rendered = format!("{err}");
        let debug = format!("{err:?}");
        assert!(
            !rendered.contains(SENTINEL) && !debug.contains(SENTINEL),
            "{}: no parameter value may reach even the diagnostic surface.\n  Display: {rendered}\n  Debug: {debug}",
            case.label
        );
    }

    drop(borrowed);
    owned.close().unwrap();
}

/// `UnknownParameter` is the one error that legitimately names a parameter — its **name**, never its
/// contents (there are none to leak in that case, but the distinction is worth pinning, because a
/// future change that echoed the supplied map back would be a leak).
#[test]
fn unknown_parameter_reports_the_name_and_nothing_else() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("err-unknown").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // A *different* parameter is supplied, carrying the sentinel; `$rows` is absent.
    let mut params = HashMap::new();
    params.insert("unrelated".to_string(), Value::Str(SENTINEL.to_string()));

    let err = run_with(
        db,
        "UNWIND $rows AS r RETURN r",
        &params,
        Caps::default(),
        1 << 20,
        None,
    )
    .expect_err("a missing parameter must refuse");
    let rendered = format!("{err}");
    let debug = format!("{err:?}");
    assert!(
        matches!(&err, ExecError::UnknownParameter(name) if name == "rows"),
        "expected UnknownParameter(\"rows\"), got {err:?}"
    );
    assert!(
        rendered.contains("rows"),
        "it must name the missing parameter: {rendered}"
    );
    assert!(
        !rendered.contains(SENTINEL) && !debug.contains(SENTINEL),
        "but must not echo any supplied parameter's contents.\n  Display: {rendered}\n  Debug: {debug}"
    );

    drop(borrowed);
    owned.close().unwrap();
}
