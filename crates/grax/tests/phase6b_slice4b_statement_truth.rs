//! Core-P6B Slice 4, sub-slice 4b, Pass 8 (Stories 21-22, proof-only): empty-input and later-row
//! rollback breadth, and cancellation/deadline/commit-truth breadth — both across **every**
//! operation family the sub-slice covers, not just the one Pass 6 happened to use.
//!
//! Pass 6's Story 16 delivered eight commit-truth fixtures and **all eight are on the `CREATE`
//! path**. So the gaps this file closes are:
//!
//! - **Story 21:** empty input and later-row failure for read-only, update (`SET`), remove, and
//!   delete — four of the five families untested.
//! - **Story 22:** cancellation and deadline on the **read** path, which had no coverage at all
//!   (every prior control fixture is a write), plus the three non-create write families.
//!
//! Each write family is exercised in its *connected* formulation, because `SET`/`REMOVE`/`DELETE`
//! on a carried value are target errors rather than consumers (Pass 7's target matrix) — so the
//! update/remove/delete families are `CREATE`-then-clause over the created entity.
//!
//! Every negative case is checked in-process **and after reopening the database**, so "no committed
//! partial effect" is a durability claim.

use std::collections::HashMap;

use grax::{CancellationToken, Database, Deadline, Value};
use grax_query::ExecError;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::TraverseError;
use std::time::Duration;

fn schema(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    w.intern_label("T").unwrap();
    // The delete family creates a paired `:Keep` marker per row so its execution is observable.
    w.intern_label("Keep").unwrap();
    w.intern_propkey("v").unwrap();
    w.commit().unwrap();
}

fn rows(n: i64) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert(
        "rows".to_string(),
        Value::List((1..=n).map(Value::Int).collect()),
    );
    p
}

fn source(v: Value) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert("rows".to_string(), v);
    p
}

/// One auto-commit write with optional control attached.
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

/// A read with optional control attached.
fn read(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
) -> grax::Result<grax::CollectedResultSet> {
    match cancel {
        Some(t) => db
            .session()
            .run_controlled(src, params.clone(), t, deadline),
        None => {
            // `run_controlled` requires a token; an unfired one is inert, which is what the
            // deadline-only case needs.
            let inert = CancellationToken::new();
            db.session()
                .run_controlled(src, params.clone(), &inert, deadline)
        }
    }
}

const READ_ONLY: &str = "UNWIND $rows AS r RETURN r";

/// The four write families, in their connected formulations, each with an **observable success
/// signature** so a passing assertion actually proves that family's own clause ran.
///
/// Round-1 review finding: node counts alone prove `CREATE` and nothing else. `SET`/`REMOVE` are
/// invisible to a count, and the delete family's net-zero count is satisfied just as well by the
/// whole create/delete pair being skipped. So:
///
/// - `update`/`remove` are checked by **property state** (`v` present with the row's value, or
///   absent), not by count;
/// - `delete` creates a paired `:Keep` marker per row, so `Keep == n && T == 0` distinguishes
///   "created then deleted" from "never ran" — which a bare `T == 0` cannot.
const WRITE_FAMILIES: &[(&str, &str)] = &[
    ("create", "UNWIND $rows AS r CREATE (:T {v: r})"),
    ("update", "UNWIND $rows AS r CREATE (n:T) SET n.v = r"),
    ("remove", "UNWIND $rows AS r CREATE (n:T {v: r}) REMOVE n.v"),
    (
        "delete",
        "UNWIND $rows AS r CREATE (n:T {v: r}) CREATE (:Keep {v: r}) DELETE n",
    ),
];

/// Per-family `max_write_mutations` limit chosen so a **two-row** drive fails on its very **last**
/// mutation — which, because execution is clause-major, is necessarily inside that family's own
/// final clause.
///
/// **Derived by measurement, and this is the third derivation this pass needed.** Round-1 used a
/// flat limit of 2, which the first labeled-node create already exceeds (cost 4). Round-2 used "the
/// smallest limit admitting one full row", which rests on an invalid ordering assumption: every
/// write clause sits behind an eager breaker, so a drive is **clause-major** — all rows pass
/// `CREATE` before any row reaches `SET`/`REMOVE`/`DELETE`. At those limits the failure landed while
/// creating the *second* node and the target clause had not begun at all.
///
/// The principled construction: take the smallest limit at which a two-row drive fully succeeds and
/// subtract one. The drive then fails at its final mutation, so every earlier clause — including at
/// least one full execution of the target clause — has already run and been staged. Measured:
///
/// | family | 2-row drive succeeds at | limit used | failure reports | 1 row at that limit |
/// |---|---|---|---|---|
/// | create | 8 | 7 | `mutations 8/7` | succeeds |
/// | update | 10 | 9 | `mutations 10/9` | succeeds |
/// | remove | 10 | 9 | `mutations 10/9` | succeeds |
/// | delete | 24 | 23 | `mutations 24/23` | succeeds |
///
/// The one-row success at the same limit is the control: it proves the limit is not simply too
/// small for the statement to do anything, which is what made the earlier versions vacuous.
const STAGED_PREFIX_LIMITS: &[(&str, u64, &str)] = &[
    ("create", 7, "mutations 8/7"),
    ("update", 9, "mutations 10/9"),
    ("remove", 9, "mutations 10/9"),
    ("delete", 23, "mutations 24/23"),
];
/// Every persisted `:T.v`, sorted, with absent properties rendered as `None` — the observable that
/// makes `SET`/`REMOVE` discriminating.
fn t_values(db: &Database) -> Vec<Option<i64>> {
    let rs = db
        .session()
        .run("MATCH (t:T) RETURN t.v", HashMap::new())
        .unwrap();
    let mut out: Vec<Option<i64>> = rs
        .rows
        .iter()
        .map(|row| match &row[0] {
            grax::ResultCell::Value(Value::Int(n)) => Some(*n),
            grax::ResultCell::Value(Value::Null) => None,
            other => panic!("expected Int or Null, got {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn keep_count(db: &Database) -> usize {
    db.session()
        .run("MATCH (k:Keep) RETURN k", HashMap::new())
        .unwrap()
        .rows
        .len()
}

/// The exact observable state a *successful* `n`-row drive of `family` must leave.
fn assert_success_signature_n(db: &Database, family: &str, n: i64, ctx: &str) {
    let vals: Vec<Option<i64>> = (1..=n).map(Some).collect();
    match family {
        // n nodes, each carrying its own row value.
        "create" => assert_eq!(
            t_values(db),
            vals,
            "{family} / {ctx}: each created node carries its own row value"
        ),
        // Created unset, then SET from the row -- so the values prove SET ran, not just CREATE.
        "update" => assert_eq!(
            t_values(db),
            vals,
            "{family} / {ctx}: SET assigned each row's own value"
        ),
        // Created with the value, then REMOVEd -- n nodes, all with `v` absent.
        "remove" => assert_eq!(
            t_values(db),
            vec![None; n as usize],
            "{family} / {ctx}: every node exists and every `v` was removed"
        ),
        // Keep markers survive, the `:T` nodes do not -- which distinguishes "created then
        // deleted" from "never ran".
        "delete" => {
            assert_eq!(
                keep_count(db),
                n as usize,
                "{family} / {ctx}: the paired markers prove the statement ran"
            );
            assert_eq!(
                t_values(db),
                Vec::<Option<i64>>::new(),
                "{family} / {ctx}: and every created :T node was deleted"
            );
        }
        other => panic!("unknown family {other}"),
    }
}

/// The three-row case, which is what most fixtures drive.
fn assert_success_signature(db: &Database, family: &str, ctx: &str) {
    assert_success_signature_n(db, family, 3, ctx);
}

/// The observable state after a drive that must have committed **nothing**.
fn assert_no_effect(db: &Database, family: &str, ctx: &str) {
    assert_eq!(
        t_values(db),
        Vec::<Option<i64>>::new(),
        "{family} / {ctx}: no :T node was committed"
    );
    if family == "delete" {
        assert_eq!(
            keep_count(db),
            0,
            "{family} / {ctx}: not even the paired marker was committed"
        );
    }
}

// ================================================================================================
// Story 21: empty input, every family.
// ================================================================================================

#[test]
fn empty_input_succeeds_with_no_writes_across_every_operation_family() {
    for (empty_label, empty) in [
        ("empty list", Value::List(Vec::new())),
        ("null", Value::Null),
    ] {
        // Read-only family.
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("empty-read").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            schema(db);
            let rs = read(db, READ_ONLY, &source(empty.clone()), None, None)
                .unwrap_or_else(|e| panic!("read-only / {empty_label}: must not error, got {e:?}"));
            assert_eq!(rs.rows.len(), 0, "read-only / {empty_label}: zero rows");
            drop(rs);
            owned.close().unwrap();
        }

        // Every write family.
        for (family, src) in WRITE_FAMILIES {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("empty-{family}")).unwrap(),
            );
            {
                let owned =
                    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
                        .unwrap();
                let db = owned.handle();
                schema(db);
                drive(db, src, &source(empty.clone()), None, None).unwrap_or_else(|e| {
                    panic!("{family} / {empty_label}: empty input must not error, got {e:?}")
                });
                assert_no_effect(db, family, &format!("{empty_label} in-process"));
            }
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened = reopened_owned.handle();
            assert_no_effect(reopened, family, &format!("{empty_label} after reopen"));
            reopened_owned.close().unwrap();
        }
    }
}

// ================================================================================================
// Story 21: a later-row failure leaves no committed partial effect, every family.
// ================================================================================================

/// **Round-1 review finding: the previous version of this test did not prove what it claimed.** A
/// `max_rows` breach on an `UNWIND` write fires inside the generator while the eager input is still
/// filling — profiled as `[("Create", 0), ("ApplyUnwind", 3)]` — so *no mutation clause ever runs*
/// and there is no staged prefix to roll back; see `cap.a4.unwind.limits`. The exact-cap positive control only showed that a
/// separate, successful drive can commit; it said nothing about the failing one.
///
/// A genuine later-row failure has to land **after** at least one mutation has been staged into the
/// uncommitted transaction. `max_write_mutations` does exactly that: the coordinator refuses once
/// cumulative mutation work crosses the cap, part-way through the drive, so rollback has real staged
/// work to discard. Each family is driven under a tight limit applied on **reopen** (the schema and
/// the positive control run under default limits), and the assertion is that the family's own
/// success signature is absent afterwards — in-process and after a second reopen.
#[test]
fn a_later_row_failure_after_staged_mutations_leaves_no_committed_partial_effect_across_every_write_family(
) {
    use grax_storage::WriteLimits;

    for (family, src) in WRITE_FAMILIES {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("later-{family}")).unwrap(),
        );

        // Schema under default limits.
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            schema(db);
            let w = db.storage().begin_write().unwrap();
            w.intern_label("Keep").unwrap();
            w.commit().unwrap();
        }

        // Positive control, still under default limits: this family demonstrably commits, and its
        // own success signature is observable. Without this, "no effect" below is not evidence.
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let db = owned.handle();
            drive(db, src, &rows(3), None, None)
                .unwrap_or_else(|e| panic!("{family}: control drive must commit, got {e:?}"));
            assert_success_signature(db, family, "control");
        }

        // Wipe back to a clean graph so the failure below is measured from empty.
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let db = owned.handle();
            drive(db, "MATCH (t:T) DELETE t", &HashMap::new(), None, None).ok();
            drive(db, "MATCH (k:Keep) DELETE k", &HashMap::new(), None, None).ok();
            assert_no_effect(db, family, "after wipe");
        }

        // The real later-row failure. The limit admits exactly one full row of *this* family, so
        // row 1 completes every clause it has (that is what "smallest limit at which one row
        // succeeds" means) and row 2 crosses the cap — a genuine later-row failure with a staged
        // prefix, rather than a row-one failure.
        let (_, limit, expected_count) = STAGED_PREFIX_LIMITS
            .iter()
            .find(|(f, _, _)| f == family)
            .expect("every family has a derived limit");
        {
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::open_with_limits(
                    path,
                    WriteLimits {
                        max_write_mutations: *limit,
                        ..WriteLimits::default()
                    },
                )
            })
            .unwrap();
            let db = owned.handle();
            // Control at the SAME limit: one row succeeds, so the limit is not merely too small
            // for the statement to accomplish anything -- which is what made the two earlier
            // versions of this fixture vacuous.
            drive(db, src, &rows(1), None, None).unwrap_or_else(|e| {
                panic!("{family}: one row must still succeed at max_write_mutations={limit}, got {e:?}")
            });
            assert_success_signature_n(db, family, 1, "one-row control at the tight limit");

            // Wipe, then the real two-row later-row failure.
            drive(db, "MATCH (t:T) DELETE t", &HashMap::new(), None, None).ok();
            drive(db, "MATCH (k:Keep) DELETE k", &HashMap::new(), None, None).ok();

            let err = drive(db, src, &rows(2), None, None).unwrap_err_or_else(|| {
                panic!("{family}: two rows under max_write_mutations={limit} must fail")
            });
            let msg = match &err {
                grax::Error::Exec(ExecError::Traverse(TraverseError::WriteTooLarge(m))) => {
                    m.to_string()
                }
                other => panic!("{family}: expected Traverse(WriteTooLarge), got {other:?}"),
            };
            // The exact cumulative count pins *where* the drive stopped: this total is one past the
            // limit, i.e. the drive's very last mutation, which is inside the target family's own
            // final clause. So the whole prefix -- including at least one execution of that clause
            // -- had been staged before the refusal.
            assert!(
                msg.contains(expected_count),
                "{family}: expected the drive to reach `{expected_count}` (row 1 staged, row 2 \
                 crossing), got {msg}"
            );
            assert_no_effect(db, family, "after the staged-prefix failure");
        }

        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_no_effect(reopened, family, "after reopen");
        reopened_owned.close().unwrap();
    }
}

/// Read-only's counterpart to the above: the statement fails and delivers no rows.
#[test]
fn a_later_row_failure_on_the_read_path_delivers_no_rows() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("later-read").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Control: exactly at the cap returns all rows.
    let rs = read_capped(db, READ_ONLY, &rows(3), 3).expect("exactly at the cap must succeed");
    assert_eq!(rs.rows.len(), 3);

    let err = read_capped(db, READ_ONLY, &rows(4), 3).expect_err("one past the cap must fail");
    assert!(
        matches!(err, ExecError::Traverse(TraverseError::Cap("max_rows"))),
        "expected Cap(\"max_rows\"), got {err:?}"
    );

    drop(rs);
    owned.close().unwrap();
}

// ================================================================================================
// Story 22: cancellation and deadline on the READ path -- the gap Pass 6 left entirely.
// ================================================================================================

/// **Round-1 review finding on what this does *not* prove.** A pre-fired token or expired deadline
/// is observed by `MaterializeResults::into_batch`, which checks control *before* calling
/// `child.next` — so the drive returns before the generator is ever entered, and this test does not
/// reach `ApplyUnwind`'s own three checkpoints. Those are owned by `grax-traverse`'s own unit tests
/// (`control_checked_before_each_driving_row_pull` / `..._before_source_evaluation_...` /
/// `..._before_each_item_emission`), which use the crate-internal `control_test` hooks to trip
/// control mid-drive deterministically — hooks that are `#[cfg(test)]` and so cannot cross the crate
/// boundary into an integration test.
///
/// What this test *does* prove is the statement-level gap Pass 6 left entirely open: an `UNWIND`
/// **read** under a fired control fails with the correct nested error and delivers no rows at all;
/// see `cap.a4.unwind.limits`.
/// Every prior control fixture in this sub-slice was a write.
#[test]
fn a_controlled_read_fails_with_the_right_error_and_delivers_no_rows() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("read-control").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Control: uncontrolled, the same read succeeds.
    let rs = read(db, READ_ONLY, &rows(3), None, None).expect("uncontrolled read must succeed");
    assert_eq!(rs.rows.len(), 3);

    // Pre-fired cancellation.
    let token = CancellationToken::new();
    token.cancel();
    let err =
        read(db, READ_ONLY, &rows(3), Some(&token), None).expect_err("a cancelled read must fail");
    assert!(
        matches!(
            err,
            grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))
        ),
        "expected Exec(Traverse(Cancelled)), got {err:?}"
    );

    // Already-expired deadline.
    let err = read(
        db,
        READ_ONLY,
        &rows(3),
        None,
        Some(Deadline::after(Duration::ZERO)),
    )
    .expect_err("a deadline-expired read must fail");
    assert!(
        matches!(
            err,
            grax::Error::Exec(ExecError::Traverse(TraverseError::DeadlineExceeded))
        ),
        "expected Exec(Traverse(DeadlineExceeded)), got {err:?}"
    );

    drop(rs);
    owned.close().unwrap();
}

/// `ExecCtx::check_control`'s cancel-before-deadline precedence, at the **statement** level. Pass 5
/// proved it at the operator level; this proves a caller sees the same ordering.
#[test]
fn cancel_takes_precedence_over_deadline_on_the_read_path() {
    // Same caveat as the test above: this pins the precedence a *caller* observes, not the
    // generator's own checkpoint ordering (Pass 5's unit tests own that).
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("read-precedence").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let token = CancellationToken::new();
    token.cancel();
    let err = read(
        db,
        READ_ONLY,
        &rows(3),
        Some(&token),
        Some(Deadline::after(Duration::ZERO)),
    )
    .expect_err("both armed must still fail");
    assert!(
        matches!(
            err,
            grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))
        ),
        "cancellation must win over an equally-expired deadline, got {err:?}"
    );

    owned.close().unwrap();
}

// ================================================================================================
// Story 22: control errors precede commit, every write family.
// ================================================================================================

#[test]
fn control_errors_precede_commit_across_every_write_family() {
    for (family, src) in WRITE_FAMILIES {
        for (control_label, cancel, deadline) in [
            ("cancellation", true, None),
            ("deadline", false, Some(Deadline::after(Duration::ZERO))),
        ] {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("control-{family}-{control_label}"))
                    .unwrap(),
            );
            {
                let owned =
                    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
                        .unwrap();
                let db = owned.handle();
                schema(db);

                let token = CancellationToken::new();
                if cancel {
                    token.cancel();
                }
                let err = drive(
                    db,
                    src,
                    &rows(4),
                    if cancel { Some(&token) } else { None },
                    deadline,
                )
                .unwrap_err_or_else(|| {
                    panic!("{family} / {control_label}: a controlled drive must fail")
                });
                let expected_ok = if cancel {
                    matches!(
                        err,
                        grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))
                    )
                } else {
                    matches!(
                        err,
                        grax::Error::Exec(ExecError::Traverse(TraverseError::DeadlineExceeded))
                    )
                };
                assert!(
                    expected_ok,
                    "{family} / {control_label}: unexpected error {err:?}"
                );
                assert_no_effect(db, family, &format!("{control_label} in-process"));
            }
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened = reopened_owned.handle();
            assert_no_effect(reopened, family, &format!("{control_label} after reopen"));
            reopened_owned.close().unwrap();
        }
    }
}

// ================================================================================================
// Story 22: an authoritative commit survives a late cancellation, every write family.
// ================================================================================================

#[test]
fn an_authoritative_commit_survives_a_late_cancellation_across_every_write_family() {
    use std::cell::Cell;

    for (family, src) in WRITE_FAMILIES {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("late-cancel-{family}")).unwrap(),
        );
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            schema(db);

            let token = CancellationToken::new();
            let entered = Cell::new(0usize);
            let write = db.storage().begin_write().unwrap();
            let parsed = grax_query::parse_statement(src).unwrap();
            let params = rows(3);

            grax::drive_write_autocommit_with_entry(
                db,
                write,
                src,
                &parsed,
                &params,
                Some(&token),
                None,
                None,
                |_rs, _catalog| (),
                || {
                    entered.set(entered.get() + 1);
                    // Past this point the commit is authoritative; a cancellation must not turn a
                    // durable success into a reported failure.
                    token.cancel();
                },
            )
            .unwrap_or_else(|e| {
                panic!(
                    "{family}: a cancellation at the commit boundary must still succeed, got {e:?}"
                )
            });

            assert_eq!(
                entered.get(),
                1,
                "{family}: the commit-entry callback fires exactly once"
            );
        }
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        // The family's own success signature, not a bare count -- round-1 review finding: a count
        // cannot distinguish `SET`/`REMOVE` having run, nor the delete family's create/delete pair
        // from never having run at all.
        assert_success_signature(reopened, family, "after a late cancellation and reopen");
        reopened_owned.close().unwrap();
    }
}

// ================================================================================================
// capped helpers -- `Caps` are not reachable through the facade, so these drive `grax-query`'s own
// commit-owning / read seams directly with an explicit cap. Same seams the facade calls.
// ================================================================================================

fn read_capped(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    max_rows: u64,
) -> Result<grax_query::ResultSet, ExecError> {
    use grax_index::PropIndex;
    use grax_storage::StoreGraphStats;
    use grax_topology::StoreProductTopology;
    use grax_traverse::Caps;

    let parsed = grax_query::parse_statement(src).unwrap();
    let catalog = db.storage().catalog().unwrap();
    let bound = grax_query::bind_statement(&parsed, &catalog).expect("must bind");
    let (scopes, carried): (Vec<_>, Vec<_>) = match &bound.statement {
        grax_query::BoundStatement::Query(q) => q
            .segments
            .iter()
            .map(|s| (s.scope.clone(), s.carried.clone()))
            .unzip(),
        other => panic!("expected a Query statement, got {other:?}"),
    };
    let logical = grax_query::lower_statement(&bound);
    let pushed = grax_query::push_down_filters(logical, &scopes);
    let view = db.storage().snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = grax_query::select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
        .expect("plan ok");
    let physical = grax_query::lower_physical(seeded, &index);
    let topo = StoreProductTopology::new(db.storage().snapshot_read().unwrap());
    let gov = grax_core::MemoryGovernor::new(1 << 20);
    grax_query::execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        params,
        db.storage().database_id(),
        &gov,
        Caps {
            max_rows,
            ..Caps::default()
        },
    )
}

/// `Result::unwrap_err` with a caller-supplied panic, so a family label can be included.
trait UnwrapErrOrElse<T, E> {
    fn unwrap_err_or_else(self, f: impl FnOnce() -> E) -> E;
}

impl<T: std::fmt::Debug, E> UnwrapErrOrElse<T, E> for Result<T, E> {
    fn unwrap_err_or_else(self, f: impl FnOnce() -> E) -> E {
        match self {
            Err(e) => e,
            Ok(_) => f(),
        }
    }
}
