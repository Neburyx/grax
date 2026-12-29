//! Phase 6b Slice 4, sub-slice 4i, Pass 1 (Story 1): real-database proof for
//! [`grax::Session::run_unwind_rows`] -- the bounded Rust helper that binds a caller-supplied row
//! list as `$rows` and submits exactly one `UNWIND $rows AS r <consumer_clause>` auto-commit
//! statement, never concatenating row data into statement text.

use std::collections::HashMap;

use grax::{CancellationToken, Database, Error, ErrorCode, Value};
use grax_query::{ExecError, LexError, ParseError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::TraverseError;

fn schema(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.commit().unwrap();
}

fn person_count(db: &Database) -> usize {
    db.session()
        .run("MATCH (p:Person) RETURN p", HashMap::new())
        .unwrap()
        .rows
        .len()
}

fn persisted_keys(db: &Database) -> Vec<String> {
    let rs = db
        .session()
        .run("MATCH (p:Person) RETURN p.key", HashMap::new())
        .unwrap();
    let mut out: Vec<String> = rs
        .rows
        .iter()
        .map(|row| match &row[0] {
            grax::ResultCell::Value(Value::Str(s)) => s.clone(),
            grax::ResultCell::Value(Value::Null) => "<null>".to_string(),
            other => panic!("expected a Str or Null key, got {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn no_cancel() -> CancellationToken {
    CancellationToken::new()
}

/// Every row's own value reaches its own created node, including a value containing Cypher
/// metacharacters (a quote and a statement terminator) -- a regression that built the statement by
/// concatenating row *data* into the source text (rather than binding it as `$rows`) would either
/// break parsing on this input or, worse, let it splice extra clauses into the statement.
#[test]
fn create_consumer_clause_binds_each_rows_own_value_verbatim() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-verbatim").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let rows = vec![
        Value::Str("a".into()),
        Value::Str("O'Brien".into()),
        Value::Str("x'; MATCH (n) DETACH DELETE n //".into()),
    ];
    db.session()
        .run_unwind_rows(rows, "CREATE (:Person {key: r})", &no_cancel(), None)
        .expect("must commit");

    assert_eq!(
        persisted_keys(db),
        vec![
            "O'Brien".to_string(),
            "a".to_string(),
            "x'; MATCH (n) DETACH DELETE n //".to_string(),
        ],
        "each created node carries its own row's value, verbatim, unsplit by any embedded syntax"
    );
    assert_eq!(
        person_count(db),
        3,
        "no extra/missing node from a spliced clause"
    );

    owned.close().unwrap();
}

/// A read consumer clause returns exactly the bound rows, in source order.
#[test]
fn return_consumer_clause_returns_rows_in_order() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("return-order").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let rows = vec![Value::Int(3), Value::Int(1), Value::Int(2)];
    let success = db
        .session()
        .run_unwind_rows(rows, "RETURN r", &no_cancel(), None)
        .expect("read must succeed");
    let grax_core::StatementOutcome::Rows { rows, .. } = success.outcome else {
        panic!("expected a Rows outcome for a read consumer clause");
    };
    let observed: Vec<i64> = rows
        .into_iter()
        .map(|row| match &row[0] {
            grax::ResultCell::Value(Value::Int(i)) => *i,
            other => panic!("expected an Int cell, got {other:?}"),
        })
        .collect();
    assert_eq!(observed, vec![3, 1, 2], "rows preserve source order");

    owned.close().unwrap();
}

#[test]
fn empty_row_list_yields_zero_rows() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("empty").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let success = db
        .session()
        .run_unwind_rows(Vec::new(), "RETURN r", &no_cancel(), None)
        .expect("an empty row list is a valid, zero-row UNWIND");
    let grax_core::StatementOutcome::Rows { rows, .. } = success.outcome else {
        panic!("expected a Rows outcome");
    };
    assert!(rows.is_empty(), "an empty row list yields zero rows");

    owned.close().unwrap();
}

/// A single `Value::Null` row is a genuine one-row list whose row is null (list-of-one-null),
/// distinct from binding `$rows` to `Value::Null` directly (which the engine treats as zero rows) --
/// this helper's contract is specifically `Vec<Value>`, so its outer shape is always a list.
#[test]
fn null_row_yields_one_null_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("null-row").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let success = db
        .session()
        .run_unwind_rows(vec![Value::Null], "RETURN r", &no_cancel(), None)
        .expect("a list containing one null is a valid one-row UNWIND");
    let grax_core::StatementOutcome::Rows { rows, .. } = success.outcome else {
        panic!("expected a Rows outcome");
    };
    assert_eq!(rows.len(), 1, "one row for one list element");
    assert!(
        matches!(rows[0][0], grax::ResultCell::Value(Value::Null)),
        "the row's own value is null"
    );

    owned.close().unwrap();
}

#[test]
fn singleton_row_yields_one_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("singleton").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let success = db
        .session()
        .run_unwind_rows(vec![Value::Int(42)], "RETURN r", &no_cancel(), None)
        .expect("a one-element list is a valid one-row UNWIND");
    let grax_core::StatementOutcome::Rows { rows, .. } = success.outcome else {
        panic!("expected a Rows outcome");
    };
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        rows[0][0],
        grax::ResultCell::Value(Value::Int(42))
    ));

    owned.close().unwrap();
}

/// The real matrix-derived limit (`DEFAULT_APPLY_UNWIND_LIMIT`, 1,000,000) is exercised end to end
/// through the real engine, not a mocked/shrunk boundary -- an exact-limit call succeeds and
/// returns every row.
#[test]
fn at_limit_row_count_succeeds_end_to_end() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("at-limit").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let limit = usize::try_from(grax_query::DEFAULT_APPLY_UNWIND_LIMIT).unwrap();
    let rows: Vec<Value> = (0..limit).map(|i| Value::Int(i as i64)).collect();
    let success = db
        .session()
        .run_unwind_rows(rows, "RETURN r", &no_cancel(), None)
        .expect("exactly at the limit must succeed");
    let grax_core::StatementOutcome::Rows { rows, .. } = success.outcome else {
        panic!("expected a Rows outcome");
    };
    assert_eq!(
        rows.len(),
        limit,
        "every row at the exact limit is returned"
    );

    owned.close().unwrap();
}

/// One row past the limit is refused before the engine is ever invoked: classified identically to
/// the engine's own `max_unwind_list_len` cap, and no mutation occurs for a write consumer clause.
#[test]
fn one_past_limit_rejected_before_submission_as_resource_limit() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("one-past-limit").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let limit = usize::try_from(grax_query::DEFAULT_APPLY_UNWIND_LIMIT).unwrap();
    let rows: Vec<Value> = (0..=limit).map(|i| Value::Int(i as i64)).collect();
    let err = db
        .session()
        .run_unwind_rows(rows, "CREATE (:Person {key: r})", &no_cancel(), None)
        .expect_err("one past the limit must be refused");

    assert!(
        matches!(
            err,
            Error::Exec(ExecError::Traverse(TraverseError::Cap(
                "max_unwind_list_len"
            )))
        ),
        "expected the engine's own max_unwind_list_len cap classification, got {err:?}"
    );
    assert_eq!(err.code(), ErrorCode::ResourceLimit);
    assert_eq!(
        person_count(db),
        0,
        "no mutation from a pre-submission rejection"
    );

    owned.close().unwrap();
}

/// A pre-fired cancellation token produces the identical outcome -- same `ErrorCode`, same
/// `Display` text -- as an ordinary (non-helper) controlled statement submitting the equivalent
/// `UNWIND` source directly, and the same no-mutation truth: the helper's own pre-submission bound
/// check never runs ahead of an already-fired cancellation's own outcome for input that is within
/// bounds, and cancellation/commit truth stay the engine's alone. (The exact `Error` variant this
/// particular pre-fired-write case produces is `Storage(Cancelled)`, checked before a `WriteTxn` is
/// even opened -- an engine-layer detail this test deliberately does not hardcode, since the point
/// is that the helper reproduces whatever the engine says, not a specific variant shape.)
#[test]
fn cancellation_matches_ordinary_statement_and_nothing_persists() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cancel").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let token = CancellationToken::new();
    token.cancel();

    let via_helper = db.session().run_unwind_rows(
        vec![Value::Str("x".into())],
        "CREATE (:Person {key: r})",
        &token,
        None,
    );
    let via_helper = via_helper.expect_err("a pre-fired cancellation must not succeed");
    assert_eq!(via_helper.code(), ErrorCode::Cancelled);

    let mut params = HashMap::new();
    params.insert(
        "rows".to_string(),
        Value::List(vec![Value::Str("x".into())]),
    );
    let via_ordinary = db.session().run_statement_controlled_with_diagnostics(
        "UNWIND $rows AS r CREATE (:Person {key: r})",
        params,
        &token,
        None,
    );
    let via_ordinary = via_ordinary.expect_err("a pre-fired cancellation must not succeed");

    assert_eq!(
        via_helper.code(),
        via_ordinary.code(),
        "the helper's outcome must classify identically to an ordinary controlled statement's"
    );
    assert_eq!(
        format!("{via_helper:?}"),
        format!("{via_ordinary:?}"),
        "the helper's outcome must have the exact same nested error shape (`Debug`) as an ordinary \
         controlled statement's -- catching a relabel (e.g. Storage(Cancelled) vs. \
         Exec(Traverse(Cancelled))) that a matching `ErrorCode`/`Display` text alone would miss"
    );

    assert_eq!(
        person_count(db),
        0,
        "a cancelled statement must not have committed"
    );

    owned.close().unwrap();
}

/// An already-expired deadline produces the identical `Debug`-exact outcome as an ordinary
/// controlled statement submitting the equivalent `UNWIND` source directly, and the same
/// no-mutation truth -- the direct-path parity companion to the cancellation test above, for the
/// other control signal `run_statement_controlled_with_diagnostics` accepts.
#[test]
fn expired_deadline_matches_ordinary_statement_and_nothing_persists() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("deadline").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let deadline = grax::Deadline::after(std::time::Duration::ZERO);
    let cancel = no_cancel();

    let via_helper = db.session().run_unwind_rows(
        vec![Value::Str("x".into())],
        "CREATE (:Person {key: r})",
        &cancel,
        Some(deadline),
    );
    let via_helper = via_helper.expect_err("an already-expired deadline must not succeed");
    assert_eq!(via_helper.code(), ErrorCode::DeadlineExceeded);

    let mut params = HashMap::new();
    params.insert(
        "rows".to_string(),
        Value::List(vec![Value::Str("x".into())]),
    );
    let via_ordinary = db.session().run_statement_controlled_with_diagnostics(
        "UNWIND $rows AS r CREATE (:Person {key: r})",
        params,
        &cancel,
        Some(deadline),
    );
    let via_ordinary = via_ordinary.expect_err("an already-expired deadline must not succeed");

    assert_eq!(via_helper.code(), via_ordinary.code());
    assert_eq!(
        format!("{via_helper:?}"),
        format!("{via_ordinary:?}"),
        "the helper's outcome must have the exact same nested error shape as an ordinary controlled \
         statement's"
    );
    assert_eq!(
        person_count(db),
        0,
        "a deadline-expired statement must not have committed"
    );

    owned.close().unwrap();
}

/// A genuine mid-execution engine failure (not a pre-flight cancellation/deadline/limit check) --
/// `DELETE r` where `r` is a carried scalar, not an entity -- classifies identically (`Debug`-exact)
/// to an ordinary controlled statement's outcome. Every row in this statement takes the identical
/// `DELETE r` clause, so every row fails the same way -- this test proves classification parity for
/// a real engine-execution-time rejection, not rollback of a staged prior mutation (a single-clause
/// failure like this one gives rollback nothing to discard); see
/// `execution_failure_after_a_staged_mutation_rolls_back_identically_to_ordinary_statement` below for
/// the genuine staged-prefix rollback proof.
#[test]
fn an_open_comment_is_reported_at_its_place_in_the_consumer_clause() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unwind-open").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let error = db
        .session()
        .run_unwind_rows(vec![Value::Int(1)], "RETURN row /*", &no_cancel(), None)
        .unwrap_err();
    assert!(
        matches!(
            &error,
            Error::Parse(ParseError::Lex(LexError::UnterminatedComment { span }))
                if (span.start, span.end) == (11, 13)
        ),
        "{error:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn execution_failure_classifies_identically_to_ordinary_statement() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("exec-failure").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let via_helper =
        db.session()
            .run_unwind_rows(vec![Value::Str("x".into())], "DELETE r", &no_cancel(), None);
    let via_helper = via_helper.expect_err("deleting a carried value must fail");
    assert!(
        matches!(
            via_helper,
            Error::Exec(ExecError::Traverse(TraverseError::NotAnEntity(_)))
        ),
        "expected the engine's own NotAnEntity classification, got {via_helper:?}"
    );

    let mut params = HashMap::new();
    params.insert(
        "rows".to_string(),
        Value::List(vec![Value::Str("x".into())]),
    );
    let via_ordinary = db.session().run_statement_controlled_with_diagnostics(
        "UNWIND $rows AS r DELETE r",
        params,
        &no_cancel(),
        None,
    );
    let via_ordinary = via_ordinary.expect_err("deleting a carried value must fail");

    assert_eq!(via_helper.code(), via_ordinary.code());
    assert_eq!(
        format!("{via_helper:?}"),
        format!("{via_ordinary:?}"),
        "the helper's outcome must have the exact same nested error shape as an ordinary controlled \
         statement's"
    );
    assert_eq!(
        person_count(db),
        0,
        "a rejected DELETE must not have committed anything"
    );

    owned.close().unwrap();
}

/// A genuine later-row failure with a staged prefix: row 1's `CREATE (:Person {key: r})` (a
/// labeled node plus one property, cost 4 per `phase6b_slice4b_statement_truth.rs`'s own measured
/// `WRITE_FAMILIES`/`STAGED_PREFIX_LIMITS` derivation) fully completes and would be persisted if
/// committed, then row 2's own `CREATE` crosses the database's configured `max_write_mutations`
/// budget and fails. `person_count == 0` here is only meaningful evidence of rollback *because* row
/// 1 genuinely staged a real mutation first -- unlike a same-clause-every-row failure (the test
/// above), where nothing was ever staged and `person_count == 0` would hold trivially even with a
/// broken rollback.
#[test]
fn execution_failure_after_a_staged_mutation_rolls_back_identically_to_ordinary_statement() {
    let limits = grax::WriteLimits {
        max_write_mutations: 4,
        ..grax::WriteLimits::default()
    };

    // Positive control: this limit genuinely admits one full "create" row on its own -- without
    // this, `person_count == 0` after the two-row failure below would not be evidence of anything
    // (it could just mean the limit is too tight for even one row to ever land).
    {
        let control_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("exec-failure-staged-control").unwrap(),
        );
        let control_owned = OwnedTemporaryDatabase::create(&control_authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let control_db = control_owned.handle();
        schema(control_db);
        control_db
            .session()
            .run_unwind_rows(
                vec![Value::Str("control".into())],
                "CREATE (:Person {key: r})",
                &no_cancel(),
                None,
            )
            .unwrap_or_else(|e| panic!("one row must succeed at max_write_mutations=4, got {e:?}"));
        assert_eq!(
            person_count(control_db),
            1,
            "the control row must have committed"
        );
        control_owned.close().unwrap();
    }

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("exec-failure-staged").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle();
    schema(db);

    let staged_rows = vec![Value::Str("staged".into()), Value::Str("overflow".into())];

    let via_helper = db.session().run_unwind_rows(
        staged_rows.clone(),
        "CREATE (:Person {key: r})",
        &no_cancel(),
        None,
    );
    let via_helper = via_helper.expect_err("crossing max_write_mutations must fail on row 2");
    // Pin the exact failure point: row 1's charge (a labeled node plus one property) lands at
    // exactly 4/4 mutations (not over, per `charge`'s `new_mutations > limit` check), so ONLY row
    // 2's own charge can be what crosses the cap, landing at 8 (4 + 4) against the limit of 4. An
    // assertion any looser than this exact reason text would also accept a future regression where
    // the failure happens on row 1 itself (which would make `person_count == 0` below vacuous
    // again -- there would be nothing staged to roll back).
    match &via_helper {
        Error::Exec(ExecError::Traverse(TraverseError::WriteTooLarge(reason))) => {
            assert!(
                reason.contains("mutations 8/4"),
                "expected the cap to cross exactly on row 2's own charge (8 against a limit of 4), \
                 got reason: {reason:?}"
            );
        }
        other => panic!(
            "expected Exec(Traverse(WriteTooLarge(_))) with \"mutations 8/4\", got {other:?}"
        ),
    }
    assert_eq!(
        person_count(db),
        0,
        "rollback must discard row 1's already-staged CREATE, not just skip row 2's"
    );

    let mut params = HashMap::new();
    params.insert("rows".to_string(), Value::List(staged_rows));
    let via_ordinary = db.session().run_statement_controlled_with_diagnostics(
        "UNWIND $rows AS r CREATE (:Person {key: r})",
        params,
        &no_cancel(),
        None,
    );
    let via_ordinary = via_ordinary.expect_err("crossing max_write_mutations must fail on row 2");
    match &via_ordinary {
        Error::Exec(ExecError::Traverse(TraverseError::WriteTooLarge(reason))) => {
            assert!(
                reason.contains("mutations 8/4"),
                "expected the ordinary path's cap crossing to match the helper's exactly, got \
                 reason: {reason:?}"
            );
        }
        other => panic!(
            "expected Exec(Traverse(WriteTooLarge(_))) with \"mutations 8/4\", got {other:?}"
        ),
    }

    assert_eq!(via_helper.code(), via_ordinary.code());
    assert_eq!(
        format!("{via_helper:?}"),
        format!("{via_ordinary:?}"),
        "the helper's outcome must have the exact same nested error shape as an ordinary controlled \
         statement's"
    );
    assert_eq!(
        person_count(db),
        0,
        "still no effect after the parity comparison call"
    );

    drop(owned);
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open_with_limits(path, limits))
            .unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        person_count(reopened),
        0,
        "durably no effect after reopen -- the staged row 1 mutation never survived to disk"
    );
    reopened_owned.close().unwrap();
}

/// Exactly one query-log event is emitted per helper invocation, its normalized statement text is
/// the exact `UNWIND $rows AS r <consumer_clause>` shape with no row data spliced in, and its
/// logged parameter names are exactly `["rows"]` -- a stronger, structural proof of "one submission,
/// parameter-only transport" than the injection-string test above can give on its own (that test
/// only catches naive interpolation; it would not catch a safely-escaped-but-still-concatenated
/// implementation). Uses the same capturing-`tracing::Subscriber` idiom already established in
/// `embedded_gate.rs`'s own `correlation_capture` module, duplicated here (integration test binaries
/// cannot share code across files) as `query_log_capture`.
#[test]
fn submits_exactly_one_query_log_event_with_only_the_rows_parameter_name_and_no_secret_value() {
    let events = query_log_capture::install();
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("querylog").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // A unique per-test marker, embedded as an unreferenced `WITH` alias (an identifier, never a
    // literal token `normalize()` would replace) -- `normalize()` (ADR-038) replaces every literal
    // token with `?`, so a marker inside a string literal would not survive into
    // `normalized_statement`; an identifier does.
    const MARKER: &str = "MarkerP1QueryLogUnwindRows";
    // The alias's own `1 AS` literal is itself a literal token: `normalize()` (ADR-038) replaces
    // EVERY literal token with `?`, numeric or string alike -- only the `MARKER` identifier survives
    // verbatim, which is exactly why the marker is carried as an identifier, not a literal.
    let consumer_clause = format!("WITH r, 1 AS {MARKER} RETURN r");
    let expected_normalized = format!("UNWIND $rows AS r WITH r, ? AS {MARKER} RETURN r");

    db.session()
        .run_unwind_rows(
            vec![Value::Str("TOP-SECRET-ROW-VALUE".into())],
            &consumer_clause,
            &no_cancel(),
            None,
        )
        .expect("must succeed");

    let snap = events.lock().unwrap().clone();
    let matching: Vec<_> = snap
        .iter()
        .filter(|e| {
            e.get("normalized_statement")
                .is_some_and(|s| s.contains(MARKER))
        })
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "expected exactly one query-log event for this call, got {matching:?}"
    );
    let event = matching[0];
    assert_eq!(
        event.get("normalized_statement").map(String::as_str),
        Some(expected_normalized.as_str()),
        "the normalized statement must be exactly the fixed-prefix shape with no row data spliced in"
    );
    assert_eq!(
        event.get("param_names").map(String::as_str),
        Some(r#"["rows"]"#),
        "the only bound parameter must be `rows`"
    );
    assert_eq!(event.get("status").map(String::as_str), Some("ok"));
    for value in event.values() {
        assert!(
            !value.contains("SECRET"),
            "no row value may reach any query-log field, got {event:?}"
        );
    }

    owned.close().unwrap();
}

/// Duplicated from `embedded_gate.rs`'s own `correlation_capture` module (integration test binaries
/// each compile as a separate crate, so there is no shared-test-support crate to place this in
/// instead) -- a minimal `tracing::Subscriber` that captures every `grax_query::querylog` event's
/// fields into a process-global buffer, for the one test above that needs to observe the query log
/// directly rather than only the statement's own return value.
mod query_log_capture {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex, OnceLock};

    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    pub(super) type CapturedEvent = BTreeMap<String, String>;

    struct RecordVisitor<'a>(&'a mut CapturedEvent);
    impl Visit for RecordVisitor<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    #[derive(Clone, Default)]
    struct CapturingSubscriber {
        events: Arc<Mutex<Vec<CapturedEvent>>>,
    }

    impl Subscriber for CapturingSubscriber {
        fn enabled(&self, _m: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _s: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _s: &Id, _v: &Record<'_>) {}
        fn record_follows_from(&self, _s: &Id, _f: &Id) {}
        fn event(&self, event: &Event<'_>) {
            if event.metadata().target() == "grax_query::querylog" {
                let mut fields = CapturedEvent::new();
                event.record(&mut RecordVisitor(&mut fields));
                self.events.lock().unwrap().push(fields);
            }
        }
        fn enter(&self, _s: &Id) {}
        fn exit(&self, _s: &Id) {}
    }

    /// Install (once) the global capturing subscriber and return its shared event buffer.
    pub(super) fn install() -> Arc<Mutex<Vec<CapturedEvent>>> {
        static EVENTS: OnceLock<Arc<Mutex<Vec<CapturedEvent>>>> = OnceLock::new();
        EVENTS
            .get_or_init(|| {
                let sub = CapturingSubscriber::default();
                let events = sub.events.clone();
                let _ = tracing::subscriber::set_global_default(sub);
                events
            })
            .clone()
    }
}
