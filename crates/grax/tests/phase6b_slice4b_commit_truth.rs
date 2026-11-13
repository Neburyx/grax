//! Core-P6B Slice 4, sub-slice 4b, Pass 6 (Story 16, proof-only): the flip's transaction and commit
//! boundary (C1). Now that `UNWIND` executes, an `UNWIND`-led write is the first statement whose
//! *generator* can fail mid-drive, so the atomicity guarantee needs its own proof: every
//! representative failure above the mutation frontier -- a resource cap tripped on a later generated
//! row, a pre-fired cancellation, an expired deadline -- must commit nothing, and empty input must
//! commit nothing *without* an error; see `cap.a4.unwind.limits`. Success must still be durable.
//!
//! Every negative case is checked twice: once in-process, and once after **reopening the database**,
//! so "no prefix was written" is a durability claim rather than an API-surface claim.
//!
//! These fixtures need real commits, a real reopen, and the facade's own control knobs, which is the
//! fixture cost the division cited when separating this story from Story 14's cross-crate activation
//! diff.

use std::collections::HashMap;

use grax::{CancellationToken, Database, Deadline};
use grax_core::Value;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::time::Duration;

fn rows_param(items: Vec<Value>) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(items));
    p
}

fn ints(n: i64) -> Vec<Value> {
    (1..=n).map(Value::Int).collect()
}

/// `MATCH (t:T) RETURN t`'s row count -- the durable effect every case below measures.
fn t_count(db: &Database) -> usize {
    db.session()
        .run("MATCH (t:T) RETURN t", HashMap::new())
        .unwrap()
        .rows
        .len()
}

fn schema(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    w.intern_label("T").unwrap();
    w.intern_propkey("v").unwrap();
    w.commit().unwrap();
}

const CREATE_PER_ROW: &str = "UNWIND $rows AS r CREATE (:T {v: r})";

/// One auto-commit write through the facade's own `drive_write_autocommit` seam over a freshly
/// opened `WriteTxn` (the single transaction owner), with optional control attached -- mirroring
/// `embedded_gate.rs`'s own `drive_autocommit` helper.
fn drive(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
) -> grax::Result<grax::CollectedResultSet> {
    let write = db.storage().begin_write().unwrap();
    let parsed = grax_query::parse_statement(src).unwrap();
    grax::drive_write_autocommit(db, write, src, &parsed, params, cancel, deadline, None)
}

// ================================================================================================
// Empty input: commits nothing, and is NOT an error.
// ================================================================================================

#[test]
fn empty_input_commits_no_writes_without_error() {
    for (tag, source) in [
        ("empty-list", Value::List(Vec::new())),
        ("null", Value::Null),
    ] {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            schema(db);
            let mut p = HashMap::new();
            p.insert("rows".to_string(), source.clone());

            drive(db, CREATE_PER_ROW, &p, None, None)
                .unwrap_or_else(|e| panic!("{tag}: empty input must not be an error, got {e:?}"));
            assert_eq!(t_count(db), 0, "{tag}: nothing created");
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(t_count(reopened), 0, "{tag}: nothing durable either");
        reopened_owned.close().unwrap();
    }
}

// ================================================================================================
// Success is durable -- the positive control every negative case below is measured against.
// ================================================================================================

#[test]
fn a_committed_unwind_led_write_is_durable_after_reopen() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("durable").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);
        drive(db, CREATE_PER_ROW, &rows_param(ints(4)), None, None).expect("must commit");
        assert_eq!(t_count(db), 4);
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        t_count(reopened),
        4,
        "an authoritative commit stays exact after reopen"
    );
    reopened_owned.close().unwrap();
}

// ================================================================================================
// Control failures above the mutation frontier: nothing commits, nothing becomes durable.
// ================================================================================================

#[test]
fn cancellation_before_commit_is_not_durable() {
    use grax_query::ExecError;
    use grax_traverse::TraverseError;

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cancel").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);

        let token = CancellationToken::new();
        token.cancel();
        let err = drive(db, CREATE_PER_ROW, &rows_param(ints(5)), Some(&token), None)
            .expect_err("a cancelled UNWIND-led write must fail");
        assert!(
            matches!(
                err,
                grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))
            ),
            "expected Exec(Traverse(Cancelled)), got {err:?}"
        );
        assert_eq!(t_count(db), 0, "the cancelled write committed nothing");
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        t_count(reopened),
        0,
        "reopen unchanged: a cancelled UNWIND-led write never became durable"
    );
    reopened_owned.close().unwrap();
}

#[test]
fn deadline_expiry_before_commit_is_not_durable() {
    use grax_query::ExecError;
    use grax_traverse::TraverseError;

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("deadline").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);

        // Already expired at the very first control check.
        let err = drive(
            db,
            CREATE_PER_ROW,
            &rows_param(ints(5)),
            None,
            Some(Deadline::after(Duration::ZERO)),
        )
        .expect_err("a deadline-expired UNWIND-led write must fail");
        assert!(
            matches!(
                err,
                grax::Error::Exec(ExecError::Traverse(TraverseError::DeadlineExceeded))
            ),
            "expected Exec(Traverse(DeadlineExceeded)), got {err:?}"
        );
        assert_eq!(t_count(db), 0, "the expired write committed nothing");
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        t_count(reopened),
        0,
        "reopen unchanged: a deadline-expired UNWIND-led write never became durable"
    );
    reopened_owned.close().unwrap();
}

// ================================================================================================
// A resource cap tripped on a *later* generated row: the representative mid-drive failure. Rows
// were already generated and bound before the breach, so this is the case that would expose a
// partial prefix if the write frontier were not atomic.
// ================================================================================================

#[test]
fn a_cap_breach_on_a_later_generated_row_commits_no_prefix() {
    use grax_index::PropIndex;
    use grax_query::{
        bind_statement, lower_physical, lower_statement, push_down_filters, select_seed_and_order,
        ExecError,
    };
    use grax_storage::StoreGraphStats;
    use grax_traverse::{Caps, TraverseError};

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cap-later-row").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);

        // The facade's own plan-conditional caps are 1,000,000, which no test-sized list can reach,
        // so this drives `grax-query`'s commit-owning write entrypoint directly with a small
        // `max_rows` instead. That is the same seam the facade calls; only the cap value differs.
        let src = CREATE_PER_ROW;
        let params = rows_param(ints(5));
        let parsed = grax_query::parse_statement(src).unwrap();
        let catalog = db.storage().catalog().unwrap();
        let bound = bind_statement(&parsed, &catalog).expect("must bind");
        let (scopes, carried): (Vec<_>, Vec<_>) = match &bound.statement {
            grax_query::BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            other => panic!("expected a Query statement, got {other:?}"),
        };
        let logical = lower_statement(&bound);
        let pushed = push_down_filters(logical, &scopes);
        let w = db.storage().begin_write().unwrap();
        let view = w.local_read();
        let stats = StoreGraphStats::new(&view);
        let index = PropIndex::new(&view);
        let seeded =
            select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
        let physical = lower_physical(seeded, &index);
        let gov = grax_core::MemoryGovernor::new(1 << 20);

        // Profiled, so the partial profile proves *where* the breach happened. Codex round-1
        // finding on this pass: asserting only "some Cap error, zero nodes committed" would pass
        // just as well against a regression that rejected before generating any row at all, which
        // is a materially weaker claim than "a later row".
        let outcome = grax_query::execute_profile_and_commit(
            &physical,
            &scopes,
            w,
            &params,
            db.storage().database_id(),
            &gov,
            Caps {
                max_rows: 3,
                ..Caps::default()
            },
        );
        let doc = match outcome {
            grax_query::ProfileOutcome::Partial { plan, error } => {
                assert!(
                    matches!(error, ExecError::Traverse(TraverseError::Cap("max_rows"))),
                    "expected Cap(\"max_rows\"), got {error:?}"
                );
                plan
            }
            other => panic!("expected Partial with a Cap breach, got {other:?}"),
        };

        fn find<'a>(
            nodes: &'a [grax_query::ProfiledNode],
            name: &str,
        ) -> Option<&'a grax_query::ProfiledNode> {
            for n in nodes {
                if n.name == name {
                    return Some(n);
                }
                if let Some(found) = find(&n.children, name) {
                    return Some(found);
                }
            }
            None
        }
        let generator = find(&doc.segments, "ApplyUnwind")
            .expect("the generator must appear in the partial profile");
        assert_eq!(
            generator.rows, 3,
            "exactly the three admitted rows were generated before the fourth tripped the cap -- \
             this is what makes it a *later-row* breach rather than an up-front rejection"
        );

        assert_eq!(
            t_count(db),
            0,
            "no prefix: the first three admitted rows must not have been committed"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        t_count(reopened),
        0,
        "reopen unchanged: a mid-drive cap breach leaves no durable prefix"
    );
    reopened_owned.close().unwrap();
}

// ================================================================================================
// A failure that lands AFTER mutations have already been staged. Every case above fails while the
// input-side `Eager` is still filling, i.e. before the write clause runs at all -- so none of them
// exercises the harder half of C1: a partial write already sitting in the uncommitted write txn.
// ================================================================================================

/// A write-limits breach part-way through the mutations an `UNWIND` drives: the coordinator refuses
/// once cumulative mutations cross the cap, so rollback has real staged work to discard; see `cap.a4.unwind.limits`.
///
/// This is the **poisoning** variant: a Coordinator cap failure poisons the `WriteTxn`, so
/// storage's own commit guard would refuse anyway. It therefore proves rollback of a staged prefix
/// but *not* the harder commit-only-on-`Ok` discipline, which is why
/// `a_nonpoisoning_partial_write_failure_commits_no_prefix` below exists alongside it.
#[test]
fn a_mutation_failure_after_a_staged_prefix_commits_no_prefix() {
    use grax_storage::WriteLimits;

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("staged-prefix").unwrap());
    // Interning the schema is itself mutating work, so it happens under default limits; the tight
    // limit is applied on reopen, where it governs only the statement under test.
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);
    }
    {
        // A cap of two cumulative mutations. The statement generates five create *rows*, but
        // that is not the mutation count: the very first labeled-node create already stages four
        // cumulative mutations (node-count increment, node-record insertion, label-index insertion,
        // and label-count-statistic increment -- there is no property index in this fixture), which crosses
        // the cap of two immediately -- hence the `4/2` the error reports below.
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::open_with_limits(
                path,
                WriteLimits {
                    max_write_mutations: 2,
                    ..WriteLimits::default()
                },
            )
        })
        .unwrap();
        let db = owned.handle();

        let err = drive(db, CREATE_PER_ROW, &rows_param(ints(5)), None, None)
            .expect_err("five creates under max_write_mutations=2 must fail");
        // `WriteTooLarge`'s own message reports the cumulative count at the crossing point
        // ("mutations 4/2" -- the create that crossed the cap accounts for four cumulative writes
        // against a limit of two), which is the direct evidence that mutation work had genuinely
        // been staged into the uncommitted txn before the refusal.
        let staged = match &err {
            grax::Error::Exec(grax_query::ExecError::Traverse(
                grax_traverse::TraverseError::WriteTooLarge(msg),
            )) => msg.to_string(),
            other => panic!("expected Traverse(WriteTooLarge), got {other:?}"),
        };
        assert!(
            staged.contains("mutations 4/2"),
            "the breach must occur partway through the mutations, after a staged prefix: {staged}"
        );
        assert_eq!(err.code(), grax::ErrorCode::WriteTooLarge);
        assert_eq!(
            t_count(db),
            0,
            "no prefix in-process: whatever landed before the crossing must be rolled back"
        );
    }
    let reopened_owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::open_with_limits(path, WriteLimits::default())
    })
    .unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        t_count(reopened),
        0,
        "reopen unchanged: a staged prefix discarded by rollback never became durable"
    );
    reopened_owned.close().unwrap();
}

/// Cancellation that arrives once the commit is already authoritative must NOT be reported as a
/// failure, and must not un-persist anything -- the existing engine contract
/// (`plan/v1/6b/phase-6b-slice-4-sub-slices.md`: "including definitive success if commit already
/// became authoritative"), now exercised through an `UNWIND`-led write for the first time; see `cap.a4.unwind.limits`.
///
/// `drive_write_autocommit_with_entry`'s `on_commit_entry` callback is the exact commit-authority
/// boundary, so firing the token from inside it is the one deterministic way to land a cancellation
/// on the far side of it without a race.
#[test]
fn a_cancellation_at_the_commit_boundary_still_reports_success() {
    use std::cell::Cell;

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("late-cancel").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);

        let token = CancellationToken::new();
        let entered = Cell::new(0usize);

        let write = db.storage().begin_write().unwrap();
        let parsed = grax_query::parse_statement(CREATE_PER_ROW).unwrap();
        let params = rows_param(ints(3));
        let (rs, ()) = grax::drive_write_autocommit_with_entry(
            db,
            write,
            CREATE_PER_ROW,
            &parsed,
            &params,
            Some(&token),
            None,
            None,
            |_rs, _catalog| (),
            || {
                entered.set(entered.get() + 1);
                // The commit is authoritative from here on; a cancellation now must not turn a
                // durable success into a reported failure.
                token.cancel();
            },
        )
        .expect("a cancellation at the commit boundary must still be reported as success");

        assert_eq!(
            entered.get(),
            1,
            "the commit-entry callback fires exactly once"
        );
        assert_eq!(
            rs.rows.len(),
            3,
            "the write's own result still carries one row per generated row"
        );
        assert_eq!(
            t_count(db),
            3,
            "all three rows are present in-process despite the late cancellation"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        t_count(reopened),
        3,
        "an already-authoritative commit stays durable through a late cancellation"
    );
    reopened_owned.close().unwrap();
}

/// The **non-poisoning** partial-write case, and the one that actually exercises
/// `execute_write_and_commit`'s own "never commit after any `Err`" discipline: `NotAPropertyValue`
/// is a `grax-traverse` error, not a Coordinator cap/encoding failure, so it leaves the `WriteTxn`
/// unpoisoned and a caller that blindly committed would durably persist the prefix.
///
/// The recipe mirrors `grax-query`'s own
/// `execute_write_and_commit_rolls_back_a_partial_nonpoisoning_failure`, now driven by a live
/// `UNWIND`: within a single generated row, `Create`'s node loop stages `x` from `r` successfully
/// and only then evaluates `y`'s `bad: a`, where `a` is a carried *node* with no `Value`
/// representation; see `cap.a4.unwind.subset`. So the failure lands strictly after a staged mutation, on the first generated
/// row.
///
/// Round-2 review correction: an earlier draft of this file claimed this shape was unreachable
/// through `UNWIND` because the generator only ever binds `EvalCell::Value`; see `cap.a4.unwind.subset`, `cap.a4.plan_shape.unwind_generator`. That reasoning was
/// wrong -- it overlooked that the staged prefix comes from an *earlier node in the same row's own
/// `CREATE`*, not from an earlier row.
#[test]
fn a_nonpoisoning_partial_write_failure_commits_no_prefix() {
    use grax_query::ExecError;
    use grax_traverse::TraverseError;

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("nonpoisoning-partial").unwrap(),
    );
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        {
            let w = db.storage().begin_write().unwrap();
            let person = w.intern_label("Person").unwrap();
            w.intern_label("Ghost").unwrap();
            w.intern_reltype("KNOWS").unwrap();
            w.intern_propkey("ok").unwrap();
            w.intern_propkey("bad").unwrap();
            w.create_node(vec![person], grax_core::PropMap::new())
                .unwrap();
            w.commit().unwrap();
        }

        let src = "MATCH (a:Person) WITH a UNWIND $rows AS r \
                   CREATE (x:Ghost {ok: r})-[:KNOWS]->(y:Ghost {bad: a})";
        let err = drive(db, src, &rows_param(ints(3)), None, None)
            .expect_err("a carried node in a property position must fail the statement");
        assert!(
            matches!(
                err,
                grax::Error::Exec(ExecError::Traverse(TraverseError::NotAPropertyValue(_)))
            ),
            "expected Traverse(NotAPropertyValue), got {err:?}"
        );

        let ghosts = db
            .session()
            .run("MATCH (g:Ghost) RETURN g", HashMap::new())
            .unwrap();
        assert_eq!(
            ghosts.rows.len(),
            0,
            "no prefix in-process: the successfully-staged `x` must be rolled back, not kept -- \
             nothing poisoned the txn, so this is the commit-only-on-Ok discipline being proven"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    let ghosts = reopened
        .session()
        .run("MATCH (g:Ghost) RETURN g", HashMap::new())
        .unwrap();
    assert_eq!(
        ghosts.rows.len(),
        0,
        "reopen unchanged: a non-poisoning partial write never became durable"
    );
    reopened_owned.close().unwrap();
}
