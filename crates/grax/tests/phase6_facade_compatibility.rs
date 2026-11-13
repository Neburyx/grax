//! Phase 6 Slice 6a, Pass P6, Story 9a `[proof-only]`: the `grax` public-facade
//! legacy-compatibility closeout, **advancing AC8**.
//!
//! Its own named separation reason from the division is that it needs a single-crate public-facade
//! compatibility fixture neither owning production story builds. Concretely, this file proves three
//! things `embedded_gate.rs` does not:
//!
//! 1. **Signatures** — every one of the seven surviving legacy row/stream entry points still has
//!    byte-exact parameter and return types, proven at *compile time* by `fn`-pointer coercion, so a
//!    change breaks the build rather than an assertion.
//! 2. **Row-only admission, as a full 7x2 matrix** — `embedded_gate.rs`'s
//!    `every_other_entry_point_still_rejects_explain_profile` is a spot-check that exercises each
//!    entry point with only *one* of the two modifiers, so a regression admitting `PROFILE` through
//!    an entry point that still rejects `EXPLAIN` would pass it. This file tests all fourteen
//!    combinations, each against the error variant, its `ErrorCode`, and the specific alternative
//!    its message must name.
//! 3. **Result meanings** — the landed column list and row content are pinned **literally**, and the
//!    five surviving legacy read APIs are then asserted to agree with those same absolute values, so
//!    neither one API's drift nor an identical drift across all five can hide. All four write entry
//!    points' own returned results are pinned literally too, and both legacy write APIs are proven
//!    to persist identically.

#![forbid(unsafe_code)]

use std::collections::HashMap;

use grax::{
    params, CancellationToken, CollectedResultSet, Database, Deadline, Error, ErrorCode, PropMap,
    ReadTxn, ResultCell, ResultSet, Session, Value, WriteTxn,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Two `:Person` nodes, so a read returns a stable, non-empty, order-independent row set.
fn seed(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let mk = |n: &str| -> PropMap {
        let mut m = PropMap::new();
        m.insert(name, Value::Str(n.to_owned()));
        m
    };
    w.create_node(vec![person], mk("Ada")).unwrap();
    w.create_node(vec![person], mk("Grace")).unwrap();
    w.commit().unwrap();
}

const READ: &str = "MATCH (p:Person) RETURN p.name";

/// Sorted scalar strings from a collected result, so cross-API comparison is order-independent
/// (nothing in AC8 pins row order across a streamed vs. collected API).
fn sorted_names(rs: &CollectedResultSet) -> Vec<String> {
    let mut out: Vec<String> = rs
        .rows
        .iter()
        .map(|row| match &row[0] {
            ResultCell::Value(Value::Str(s)) => s.clone(),
            other => panic!("expected a Str cell, got {other:?}"),
        })
        .collect();
    out.sort();
    out
}

/// Drain a streaming `ResultSet` into the same `(columns, sorted names)` shape.
fn drain(mut rs: ResultSet) -> (Vec<String>, Vec<String>) {
    let columns = rs.columns().to_vec();
    let mut names = Vec::new();
    while let Some(batch) = rs.next_batch().unwrap() {
        for row in batch {
            match &row[0] {
                ResultCell::Value(Value::Str(s)) => names.push(s.clone()),
                other => panic!("expected a Str cell, got {other:?}"),
            }
        }
    }
    rs.close();
    names.sort();
    (columns, names)
}

// ================================================================================================
// Test 1 -- signature pinning (compile-time)
// ================================================================================================

/// Every one of the seven legacy row/stream entry points, coerced to an explicitly written `fn`
/// pointer. This test has no runtime assertions **by design**: a change to any parameter type,
/// return type, or arity is a *compile* error here, which is a strictly stronger guarantee than any
/// runtime check could give. `&mut self` methods need a `for<'a>` higher-ranked pointer type.
///
/// `CollectedResultSet` is a re-export alias of `grax_query::ResultSet` (`grax/src/lib.rs`), so it
/// is deliberately spelled with the alias the public API documents rather than the underlying name.
/// `Session<'db>`/`WriteTxn<'db>`'s own lifetime is fixed by their `impl` block rather than being
/// higher-ranked, so it must be a *concrete named* lifetime here -- writing `Session<'_>` inside a
/// `for<..> fn(..)` type would make it a third higher-ranked lifetime and fail to unify with the
/// two-lifetime `fn` item. A generic lifetime parameter supplies that concrete lifetime; the
/// genuinely higher-ranked lifetimes (the receiver borrow and each `&`-argument) stay quantified.
///
/// The `&'db ()` parameter exists solely to bind `'db` in the *signature* -- a lifetime used only in
/// a body is rejected by `clippy::extra_unused_lifetimes`.
#[allow(clippy::type_complexity)] // spelling the full type out IS the proof; see this fn's doc
fn pin_lifetime_parameterised_signatures<'db>(_bind: &'db ()) {
    let _session_run: for<'a, 'c> fn(
        &'a Session<'db>,
        &'c str,
        HashMap<String, Value>,
    ) -> grax::Result<CollectedResultSet> = Session::run;

    let _session_run_controlled: for<'a, 'c, 'd> fn(
        &'a Session<'db>,
        &'c str,
        HashMap<String, Value>,
        &'d CancellationToken,
        Option<Deadline>,
    ) -> grax::Result<CollectedResultSet> = Session::run_controlled;

    let _session_stream: for<'a, 'c> fn(
        &'a Session<'db>,
        &'c str,
        HashMap<String, Value>,
    ) -> grax::Result<ResultSet> = Session::stream;

    let _write_txn_run: for<'a, 'c> fn(
        &'a mut WriteTxn<'db>,
        &'c str,
        HashMap<String, Value>,
    ) -> grax::Result<CollectedResultSet> = WriteTxn::run;

    let _write_txn_run_controlled: for<'a, 'c, 'd> fn(
        &'a mut WriteTxn<'db>,
        &'c str,
        HashMap<String, Value>,
        &'d CancellationToken,
        Option<Deadline>,
    ) -> grax::Result<CollectedResultSet> = WriteTxn::run_controlled;
}

#[test]
#[allow(clippy::type_complexity)] // spelling the full type out IS the proof
fn every_legacy_row_and_stream_signature_is_unchanged() {
    // `ReadTxn` has no lifetime parameter of its own, so its two entry points pin directly.
    let _read_txn_run: for<'a, 'c> fn(
        &'a ReadTxn,
        &'c str,
        HashMap<String, Value>,
    ) -> grax::Result<CollectedResultSet> = ReadTxn::run;

    // Takes `self` BY VALUE, unlike every sibling -- that asymmetry is part of the landed contract.
    let _read_txn_stream: for<'c> fn(
        ReadTxn,
        &'c str,
        HashMap<String, Value>,
    ) -> grax::Result<ResultSet> = ReadTxn::stream;

    // The five lifetime-parameterised ones. Instantiating the helper is what forces its body's own
    // coercions to be type-checked for a real lifetime.
    pin_lifetime_parameterised_signatures(&());
}

// ================================================================================================
// Test 2 -- row-only admission: the full 7x2 matrix
// ================================================================================================

/// `result` is `Err(Error::Unsupported(_))`, classifies as `UnsupportedStatement`, and its message
/// names `expected_alternative`. Generic over `T` (not bounded by `Debug`: `grax::ResultSet`, one
/// real caller's `T`, does not derive it).
fn assert_rejected_naming<T>(result: grax::Result<T>, expected_alternative: &str, case: &str) {
    match result {
        Err(grax::Error::Unsupported(msg)) => {
            assert!(
                msg.contains(expected_alternative),
                "{case}: the rejection must name {expected_alternative:?}, got {msg:?}"
            );
            assert_eq!(
                grax::Error::Unsupported(msg).code(),
                ErrorCode::UnsupportedStatement,
                "{case}: a legacy modifier rejection must classify as UnsupportedStatement"
            );
        }
        Err(other) => panic!("{case}: expected Err(Error::Unsupported(_)), got Err({other:?})"),
        Ok(_) => panic!("{case}: expected Err(Error::Unsupported(_)), got Ok(_)"),
    }
}

#[test]
fn every_legacy_entry_point_rejects_both_modifiers_with_the_right_redirect() {
    const SESSION_ALT: &str = "Session::run_statement_controlled";
    const WRITE_TXN_ALT: &str = "WriteTxn::run_statement_controlled";

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("admission-matrix").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db);
    let token = CancellationToken::new();

    for modifier in ["EXPLAIN", "PROFILE"] {
        let src = format!("{modifier} {READ}");

        // --- Session: run / run_controlled / stream ------------------------------------------
        assert_rejected_naming(
            db.session().run(&src, params! {}),
            SESSION_ALT,
            &format!("Session::run/{modifier}"),
        );
        assert_rejected_naming(
            db.session().run_controlled(&src, params! {}, &token, None),
            SESSION_ALT,
            &format!("Session::run_controlled/{modifier}"),
        );
        assert_rejected_naming(
            db.session().stream(&src, params! {}),
            SESSION_ALT,
            &format!("Session::stream/{modifier}"),
        );

        // --- ReadTxn: run / stream (each needs its own txn; `stream` consumes self) ----------
        let rtx = db.begin_read().unwrap();
        assert_rejected_naming(
            rtx.run(&src, params! {}),
            SESSION_ALT,
            &format!("ReadTxn::run/{modifier}"),
        );
        let rtx_for_stream = db.begin_read().unwrap();
        assert_rejected_naming(
            rtx_for_stream.stream(&src, params! {}),
            SESSION_ALT,
            &format!("ReadTxn::stream/{modifier}"),
        );

        // --- WriteTxn: run / run_controlled (each needs its own txn) -------------------------
        let mut wtx = db.begin_write().unwrap();
        assert_rejected_naming(
            wtx.run(&src, params! {}),
            WRITE_TXN_ALT,
            &format!("WriteTxn::run/{modifier}"),
        );
        wtx.rollback();

        let mut wtx = db.begin_write().unwrap();
        assert_rejected_naming(
            wtx.run_controlled(&src, params! {}, &token, None),
            WRITE_TXN_ALT,
            &format!("WriteTxn::run_controlled/{modifier}"),
        );
        wtx.rollback();
    }

    owned.close().unwrap();
}

/// The positive control for the matrix above. Without it, that test would pass just as well against
/// an engine that rejected these statements *universally* (a parser regression, say), proving
/// nothing about admission **policy**. Here the very same two statements are accepted by exactly the
/// two outcome-preserving boundaries -- so the matrix genuinely proves a policy split, not a
/// blanket failure.
#[test]
fn the_two_outcome_preserving_boundaries_are_the_only_modifier_accepting_apis() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("admission-positive-control").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db);
    let token = CancellationToken::new();

    for modifier in ["EXPLAIN", "PROFILE"] {
        let src = format!("{modifier} {READ}");

        let session_outcome = db
            .session()
            .run_statement_controlled(&src, params! {}, &token, None)
            .unwrap_or_else(|e| panic!("Session boundary must accept {src:?}, got {e:?}"));
        assert!(
            matches!(session_outcome, grax_core::StatementOutcome::Plan { .. }),
            "{src:?} through Session::run_statement_controlled must yield a Plan, got \
             {session_outcome:?}"
        );

        let mut wtx = db.begin_write().unwrap();
        let write_outcome = wtx
            .run_statement_controlled(&src, params! {}, &token, None)
            .unwrap_or_else(|e| panic!("WriteTxn boundary must accept {src:?}, got {e:?}"));
        assert!(
            matches!(write_outcome, grax_core::StatementOutcome::Plan { .. }),
            "{src:?} through WriteTxn::run_statement_controlled must yield a Plan, got \
             {write_outcome:?}"
        );
        wtx.rollback();
    }

    owned.close().unwrap();
}

// ================================================================================================
// Tests 3-4 -- result meanings unchanged
// ================================================================================================

/// All five surviving legacy read APIs must agree exactly, on both the column list and the row
/// content. Absolute expectations first, then cross-agreement on top of them: a regression in any
/// single API shows up as a disagreement with the other four, AND an identical drift across all five
/// shows up against the literal values (round-1 review finding 1 -- an earlier version used
/// `Session::run`'s own output as the sole oracle, which the latter case would have slipped past).
#[test]
fn every_legacy_read_api_agrees_on_columns_and_rows() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("read-agreement").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db);
    let token = CancellationToken::new();

    let via_run = db.session().run(READ, params! {}).unwrap();
    let via_run_controlled = db
        .session()
        .run_controlled(READ, params! {}, &token, None)
        .unwrap();
    let rtx = db.begin_read().unwrap();
    let via_read_txn_run = rtx.run(READ, params! {}).unwrap();

    let (stream_columns, stream_names) = drain(db.session().stream(READ, params! {}).unwrap());
    let rtx_for_stream = db.begin_read().unwrap();
    let (rtx_stream_columns, rtx_stream_names) =
        drain(rtx_for_stream.stream(READ, params! {}).unwrap());

    // ABSOLUTE expectations first (round-1 review finding 1): an earlier version of this test used
    // `Session::run`'s own output as the oracle, so all five APIs could have returned the same
    // *wrong* column name and the same two *wrong* values and still agreed with each other. The
    // landed contract is pinned literally here, and cross-agreement is then checked on top of it --
    // so the test now catches both "one API drifted" and "all five drifted together".
    let expected_columns = vec!["p.name".to_string()];
    let expected_names = vec!["Ada".to_string(), "Grace".to_string()];
    assert_eq!(
        via_run.columns, expected_columns,
        "Session::run must return the landed column list"
    );
    assert_eq!(
        sorted_names(&via_run),
        expected_names,
        "Session::run must return the landed row content"
    );

    for (label, columns, names) in [
        (
            "Session::run_controlled",
            via_run_controlled.columns.clone(),
            sorted_names(&via_run_controlled),
        ),
        (
            "ReadTxn::run",
            via_read_txn_run.columns.clone(),
            sorted_names(&via_read_txn_run),
        ),
        ("Session::stream", stream_columns, stream_names),
        ("ReadTxn::stream", rtx_stream_columns, rtx_stream_names),
    ] {
        assert_eq!(
            columns, expected_columns,
            "{label} must agree with Session::run on columns"
        );
        assert_eq!(
            names, expected_names,
            "{label} must agree with Session::run on row content"
        );
    }

    drop(rtx);
    owned.close().unwrap();
}

/// Every legacy write API's own **returned result** must keep its landed shape. Round-2 review
/// finding 1: an earlier version of this pass discarded both write APIs' `CollectedResultSet`
/// entirely, so both could have started returning wrong columns/rows/statistics while still
/// performing and committing the correct mutation, and nothing would have failed.
///
/// The landed contract for a write with no `RETURN` clause is one **zero-width** row: `columns` is
/// empty and `rows` is `[[]]` -- one row carrying no cells, not zero rows. All four write entry
/// points (both auto-commit and both explicit-transaction, controlled and uncontrolled) are pinned
/// against that literally, so a shared regression across all four cannot hide the way it could
/// behind a relative comparison.
#[test]
fn every_legacy_write_api_returns_the_landed_result_shape() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-result-shape").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db);
    let token = CancellationToken::new();

    /// One zero-width row: no columns, one row with no cells.
    fn assert_landed_write_shape(rs: &CollectedResultSet, label: &str) {
        assert!(
            rs.columns.is_empty(),
            "{label}: a write with no RETURN must produce no columns, got {:?}",
            rs.columns
        );
        assert_eq!(
            rs.rows.len(),
            1,
            "{label}: a write with no RETURN must produce exactly one row, got {:?}",
            rs.rows
        );
        assert!(
            rs.rows[0].is_empty(),
            "{label}: that one row must be zero-width, got {:?}",
            rs.rows[0]
        );
    }

    assert_landed_write_shape(
        &db.session()
            .run("CREATE (:Person {name: 'A'})", params! {})
            .unwrap(),
        "Session::run",
    );
    assert_landed_write_shape(
        &db.session()
            .run_controlled("CREATE (:Person {name: 'B'})", params! {}, &token, None)
            .unwrap(),
        "Session::run_controlled",
    );

    let mut wtx = db.begin_write().unwrap();
    assert_landed_write_shape(
        &wtx.run("CREATE (:Person {name: 'C'})", params! {}).unwrap(),
        "WriteTxn::run",
    );
    assert_landed_write_shape(
        &wtx.run_controlled("CREATE (:Person {name: 'D'})", params! {}, &token, None)
            .unwrap(),
        "WriteTxn::run_controlled",
    );
    wtx.commit().unwrap();

    // All four really landed their node, so none of the shape assertions above passed against a
    // statement that silently did nothing.
    let names = sorted_names(
        &db.session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'A' OR p.name = 'B' OR p.name = 'C' \
                 OR p.name = 'D' RETURN p.name",
                params! {},
            )
            .unwrap(),
    );
    assert_eq!(
        names,
        vec![
            "A".to_string(),
            "B".to_string(),
            "C".to_string(),
            "D".to_string()
        ],
        "all four legacy write APIs must have persisted their own node"
    );

    owned.close().unwrap();
}

/// Both legacy write APIs must persist identically -- the auto-commit one on its own, the explicit
/// one at `commit()`. Asserted through a third API (a fresh read) so neither write API is trusted to
/// report on itself.
#[test]
fn both_legacy_write_apis_persist_identically() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-agreement").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db); // 2 people

    let count = |db: &Database| -> usize {
        db.session()
            .run("MATCH (p:Person) RETURN p", params! {})
            .unwrap()
            .rows
            .len()
    };
    assert_eq!(count(db), 2);

    // Auto-commit write through the legacy Session::run.
    db.session()
        .run("CREATE (:Person {name: 'ViaSession'})", params! {})
        .unwrap();
    assert_eq!(count(db), 3, "Session::run must persist on its own");

    // Explicit-transaction write through the legacy WriteTxn::run: invisible until commit.
    let mut wtx = db.begin_write().unwrap();
    wtx.run("CREATE (:Person {name: 'ViaWriteTxn'})", params! {})
        .unwrap();
    assert_eq!(
        count(db),
        3,
        "WriteTxn::run must not be visible outside the transaction before commit"
    );
    wtx.commit().unwrap();
    assert_eq!(count(db), 4, "WriteTxn::run must persist at commit");

    // Both nodes are really there, by name -- not merely a count that happened to advance.
    let names = sorted_names(
        &db.session()
            .run(
                "MATCH (p:Person) WHERE p.name = 'ViaSession' OR p.name = 'ViaWriteTxn' \
                 RETURN p.name",
                params! {},
            )
            .unwrap(),
    );
    assert_eq!(
        names,
        vec!["ViaSession".to_string(), "ViaWriteTxn".to_string()],
        "both legacy write APIs must have persisted their own node"
    );

    owned.close().unwrap();
}

// ================================================================================================
// Test 5 -- sub-slice 4b Pass 2: plan-conditional default Caps (ADR-084, R13)
// ================================================================================================

/// An ordinary read's behavior is unchanged, and a small, well-within-cap `UNWIND` statement runs
/// to a real result under the finite defaults rather than tripping a spurious resource-limit error; see `cap.a4.unwind.limits`.
///
/// Sub-slice 4b Pass 6 activated `ApplyUnwind`'s compiler arm, so this now exercises what it always
/// meant to: the plan-conditional finite caps (`max_rows`/`max_unwind_list_len` = 1,000,000) reach
/// a genuinely *live* generator. Until that flip the statement refused before any cap was
/// consulted, so the pairing was real but unobservable -- a spurious `Cap` rejection could not have
/// been detected here at all.
#[test]
fn an_embedded_unwind_statement_receives_finite_caps_while_an_ordinary_plan_is_unaffected() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unwind-default-caps").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed(db);

    // Ordinary plan: unaffected, still returns the same two rows.
    let ordinary = db.session().run(READ, params! {}).unwrap();
    assert_eq!(sorted_names(&ordinary).len(), 2);

    // `UNWIND`-containing plan: executes under the finite defaults, one row per item in stored
    // order, never a spurious resource-cap rejection; see `cap.a4.unwind.limits`.
    let mut rows_param = HashMap::new();
    rows_param.insert(
        "rows".to_string(),
        Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
    );
    let rs = match db.session().run("UNWIND $rows AS r RETURN r", rows_param) {
        Ok(rs) => rs,
        other => panic!(
            "expected a real result under the finite plan-conditional caps, not a spurious Cap \
             rejection or a refusal; got {other:?}"
        ),
    };
    assert_eq!(rs.rows.len(), 3);

    // The **discriminating** half (sub-slice 4b holistic-audit finding). Everything above passes
    // just as well under the old unlimited `Caps::default()`, so on its own it does not prove the
    // facade actually threads `default_caps_for`'s finite values through to execution. The only
    // behavioural difference between `max_unwind_list_len: 1_000_000` and `u64::MAX` is at that
    // boundary, so this exercises it directly: exactly 1,000,000 items succeed and 1,000,001 are
    // refused. If this call site ever reverted to `Caps::default()`, the second case would succeed
    // and this test would fail.
    //
    // Cheap enough to do for real (~0.7s). Note the two halves differ in cost: the one-past
    // refusal allocates only the parameter list, because the list-length check precedes any clone
    // or byte reservation — but the exactly-at-cap success genuinely clones the source, reserves
    // its bytes, and materialises a million output rows. (Closure-review correction: an earlier
    // comment claimed "only the parameter list is allocated" for both, which is false for the
    // success case.)
    let at_cap: Vec<Value> = (0..1_000_000i64).map(Value::Int).collect();
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(at_cap));
    let rs = db
        .session()
        .run("UNWIND $rows AS r RETURN r", p)
        .expect("exactly at the plan-conditional list cap must succeed");
    assert_eq!(rs.rows.len(), 1_000_000);

    let one_past: Vec<Value> = (0..1_000_001i64).map(Value::Int).collect();
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(one_past));
    match db.session().run("UNWIND $rows AS r RETURN r", p) {
        Err(Error::Exec(grax_query::ExecError::Traverse(grax_traverse::TraverseError::Cap(
            "max_unwind_list_len",
        )))) => {}
        // Deliberately does not print `other` -- on the failing path it is a 1,000,001-row
        // `ResultSet`, and dumping it produces a ~20MB panic message.
        Ok(rs) => panic!(
            "one past the plan-conditional list cap must be refused -- if this succeeded, the \
             facade is no longer threading the finite caps; got Ok with {} rows",
            rs.rows.len()
        ),
        Err(other) => panic!("expected Cap(\"max_unwind_list_len\"), got {other:?}"),
    }

    owned.close().unwrap();
}
