//! Core-P6B Slice 4, sub-slice 4b, Pass 7 (Story 19, proof-only): **mutation**-consumer proof scope
//! for the carried `UNWIND` value.
//!
//! Two halves, matching the story's own wording:
//!
//! 1. `CREATE` property maps and `SET` values genuinely *consume* the carried value — proven by
//!    reading the property back after commit, per row, not merely by counting nodes. Pass 6 already
//!    proved the row *count* for `CREATE`; this proves each row carried its own value.
//! 2. `DELETE`/`SET`/`REMOVE` **targets** retain their existing entity-type errors when handed a
//!    carried *value* instead of an entity — the generator must not have widened what those clauses
//!    accept.
//!
//! Driven through the facade's own auto-commit write seam so schema, commit, and persisted state are
//! all real; the read-back assertions go through `Session::run`.
//!
//! One negative is pinned here that is easy to misread as an `UNWIND` defect:
//! `UNWIND $rows AS r MATCH (a:Person) SET a.key = r` is a **bind** error
//! (`PatternNotConnected`) from the pre-existing pattern-connectivity rule, not an `UNWIND`
//! restriction; see `cap.legacy.plan_shape.disjoint_read_pattern`. `CREATE`-then-`SET` is the connected formulation, and it works.

use std::collections::HashMap;

use grax::{Database, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn schema(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.commit().unwrap();
}

fn rows(items: Vec<Value>) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(items));
    p
}

fn strs(items: &[&str]) -> Vec<Value> {
    items.iter().map(|s| Value::Str((*s).into())).collect()
}

fn drive(db: &Database, src: &str, params: &HashMap<String, Value>) -> grax::Result<()> {
    let write = db.storage().begin_write().unwrap();
    let parsed = grax_query::parse_statement(src).unwrap();
    grax::drive_write_autocommit(db, write, src, &parsed, params, None, None, None).map(|_| ())
}

/// Every persisted `:Person.key` value, sorted, read back through the public session API.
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

fn person_count(db: &Database) -> usize {
    db.session()
        .run("MATCH (p:Person) RETURN p", HashMap::new())
        .unwrap()
        .rows
        .len()
}

// ================================================================================================
// Half 1: consumers that take the carried value.
// ================================================================================================

/// `CREATE` property map. Pass 6 proved one node per row; this proves each node carries **its own**
/// row's value — a regression that bound the same value to every row, or bound null, would pass a
/// count-only assertion.
#[test]
fn create_property_map_consumes_the_carried_value() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("create-propmap").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);

        drive(
            db,
            "UNWIND $rows AS r CREATE (:Person {key: r})",
            &rows(strs(&["x", "y", "z"])),
        )
        .expect("must commit");

        assert_eq!(
            persisted_keys(db),
            vec!["x".to_string(), "y".to_string(), "z".to_string()],
            "each created node carries its own row's value"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        persisted_keys(reopened),
        vec!["x".to_string(), "y".to_string(), "z".to_string()],
        "durable after reopen"
    );
    reopened_owned.close().unwrap();
}

/// `SET` value. `CREATE`-then-`SET` is the connected formulation (see the module doc on
/// `PatternNotConnected`), so the node is created unset and then assigned from the carried value.
#[test]
fn set_value_consumes_the_carried_value() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("set-value").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);

        drive(
            db,
            "UNWIND $rows AS r CREATE (n:Person) SET n.key = r",
            &rows(strs(&["p", "q"])),
        )
        .expect("must commit");

        assert_eq!(
            persisted_keys(db),
            vec!["p".to_string(), "q".to_string()],
            "SET assigned each row's own carried value"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        persisted_keys(reopened),
        vec!["p".to_string(), "q".to_string()],
        "durable after reopen"
    );
    reopened_owned.close().unwrap();
}

/// `REMOVE` after a carried-value `CREATE`: the node survives, the property does not. This is the
/// consumer-side proof that `REMOVE` still operates on the created entity per generated row.
#[test]
fn remove_after_create_consumes_the_carried_row() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("remove-after-create").unwrap(),
    );
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);

        drive(
            db,
            "UNWIND $rows AS r CREATE (n:Person {key: r}) REMOVE n.key",
            &rows(strs(&["a", "b"])),
        )
        .expect("must commit");

        assert_eq!(person_count(db), 2, "both nodes exist");
        assert_eq!(
            persisted_keys(db),
            vec!["<null>".to_string(), "<null>".to_string()],
            "the property was removed from every generated row's node"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(person_count(reopened), 2, "durable after reopen");
    reopened_owned.close().unwrap();
}

// ================================================================================================
// Half 2: targets that must still reject a carried value, unchanged by the flip.
// ================================================================================================

/// `DELETE r` where `r` is a carried *value*, not an entity. The generator must not have widened
/// what `DELETE` accepts: the pre-existing entity-type error stands, and nothing commits.
#[test]
fn delete_of_a_carried_value_preserves_the_entity_type_error() {
    use grax_query::ExecError;
    use grax_traverse::TraverseError;

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("delete-value").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);
        // A node exists, so a wrongly-permissive DELETE would have something to destroy.
        drive(
            db,
            "UNWIND $rows AS r CREATE (:Person {key: r})",
            &rows(strs(&["keep"])),
        )
        .expect("setup must commit");
        assert_eq!(person_count(db), 1);

        let err = drive(db, "UNWIND $rows AS r DELETE r", &rows(strs(&["x", "y"])))
            .expect_err("deleting a carried value must fail");
        assert!(
            matches!(
                err,
                grax::Error::Exec(ExecError::Traverse(TraverseError::NotAnEntity(_)))
            ),
            "expected Traverse(NotAnEntity), got {err:?}"
        );
        assert_eq!(
            person_count(db),
            1,
            "the pre-existing node is untouched -- the failed DELETE committed nothing"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(person_count(reopened), 1, "durable state unchanged");
    reopened_owned.close().unwrap();
}

/// `REMOVE r.key` where `r` is a carried value: same principle for `REMOVE`'s own target rule.
#[test]
fn remove_of_a_carried_value_property_preserves_its_target_type_error() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("remove-value").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);
        drive(
            db,
            "UNWIND $rows AS r CREATE (:Person {key: r})",
            &rows(strs(&["keep"])),
        )
        .expect("setup must commit");

        let err = drive(db, "UNWIND $rows AS r REMOVE r.key", &rows(strs(&["x"])))
            .expect_err("removing a property from a carried value must fail");
        // Structural, not just the broad code: `TraverseError::SlotNotEntity` is the exact
        // pre-existing property-target contract, and another `TypeError` variant passing here
        // would mean that contract had silently changed (round-1 review finding).
        assert!(
            matches!(
                err,
                grax::Error::Exec(grax_query::ExecError::Traverse(
                    grax_traverse::TraverseError::SlotNotEntity(_)
                ))
            ),
            "expected Traverse(SlotNotEntity) for a non-entity REMOVE property target, got {err:?}"
        );
        assert_eq!(err.code(), grax::ErrorCode::TypeError);
        assert_eq!(person_count(db), 1, "nothing committed");
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(person_count(reopened), 1, "durable state unchanged");
    reopened_owned.close().unwrap();
}

/// Pins the pre-existing connectivity rule so it is not mistaken for an `UNWIND` limitation: a
/// standalone `MATCH` pattern coexisting with a carried scope is a **bind** error, independent of
/// this sub-slice; see `cap.legacy.plan_shape.disjoint_read_pattern`. The `CREATE`-then-`SET` form
/// above is the connected formulation that works.
///
/// Round-1 review finding: a *connected* non-`UNWIND` statement is the wrong control; see
/// `cap.legacy.plan_shape.disjoint_read_pattern`. It binds
/// either way, so it passes equally under the opposite explanation ("the rule is `UNWIND`-specific
/// after all"); see `cap.legacy.plan_shape.disjoint_read_pattern`. The discriminating control is a
/// non-`UNWIND` statement with the **same
/// disconnected shape** — a carried scope plus an unrelated pattern — which must produce the same
/// `PatternNotConnected`; see `cap.legacy.plan_shape.disjoint_read_pattern`. Both controls are kept: the disconnected one attributes the rule, the
/// connected one shows the rule is not simply "carried scopes never bind".
#[test]
fn a_standalone_match_set_with_unwind_is_a_bind_error_not_an_unwind_defect() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("match-set-unconnected").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    let catalog = db.storage().catalog().unwrap();

    let bind = |src: &str| {
        let parsed = grax_query::parse_statement(src).unwrap();
        grax_query::bind_statement(&parsed, &catalog)
    };

    // The `UNWIND` form.
    let err = bind("UNWIND $rows AS r MATCH (a:Person) SET a.key = r")
        .expect_err("a standalone MATCH pattern alongside the generator does not bind");
    assert!(
        matches!(err, grax_query::BindError::PatternNotConnected { .. }),
        "expected PatternNotConnected, got {err:?}"
    );

    // Discriminating control: the same *disconnected* shape with no `UNWIND` anywhere -- a carried
    // scope from a plain MATCH/WITH plus an unrelated second pattern; see
    // `cap.legacy.plan_shape.disjoint_read_pattern`. Same error, so the rule is
    // about pattern connectivity, not about the generator.
    let err = bind("MATCH (p:Person) WITH p MATCH (a:Person) SET a.key = 'z'")
        .expect_err("the same disconnected shape without UNWIND must fail the same way");
    assert!(
        matches!(err, grax_query::BindError::PatternNotConnected { .. }),
        "the connectivity rule must be UNWIND-independent, got {err:?}"
    );

    // Positive control: a connected carried scope binds, so the rule is not "carried scopes never
    // bind".
    bind("MATCH (p:Person) WITH p MATCH (p)-[:KNOWS]->(q) RETURN q")
        .expect("a connected carried pattern binds fine");

    drop(catalog);
    owned.close().unwrap();
}

/// `REMOVE` has exactly **two** variants (`remove.rs:64,71`) — a property target and a label target
/// — and their error split mirrors `SET`'s own property/label split. They are separate executor
/// branches, so the property-target test above cannot cover the label one.
///
/// (`SET` has *four* variants, not two; see
/// `set_whole_property_targets_preserve_their_entity_errors_and_the_empty_merge_exception` for the
/// whole-property pair. Round-2 review finding: an earlier revision closed the property/label
/// asymmetry for `SET` only and left the identical gap on `REMOVE`.)
#[test]
fn remove_label_target_on_a_carried_value_preserves_its_node_type_error() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("remove-label-target").unwrap(),
    );
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);
        drive(
            db,
            "UNWIND $rows AS r CREATE (:Person {key: r})",
            &rows(strs(&["keep"])),
        )
        .expect("setup must commit");
        assert_eq!(person_count(db), 1);

        let err = drive(db, "UNWIND $rows AS r REMOVE r:Person", &rows(strs(&["a"])))
            .expect_err("removing a label from a carried value must fail");
        assert!(
            matches!(
                err,
                grax::Error::Exec(grax_query::ExecError::Traverse(
                    grax_traverse::TraverseError::SlotNotNode(_)
                ))
            ),
            "expected Traverse(SlotNotNode) for a non-node REMOVE label target, got {err:?}"
        );
        assert_eq!(person_count(db), 1, "nothing committed");
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(person_count(reopened), 1, "durable state unchanged");
    reopened_owned.close().unwrap();
}

/// `statement::SetItem` has **four** variants. This test covers the two simple ones — `Property`
/// and `Label` — whose pre-existing errors differ:
///
/// - a *property* target that is not an entity → `TraverseError::SlotNotEntity`
/// - a *label* target that is not a node → `TraverseError::SlotNotNode` (labels require a node
///   specifically, not merely an entity)
///
/// The other two (`ReplaceProperties`, `MergeProperties`) are covered by
/// `set_whole_property_targets_preserve_their_entity_errors_and_the_empty_merge_exception`, which
/// also pins ADR-083's empty-merge no-op exception.
#[test]
fn set_targets_preserve_their_distinct_entity_type_errors() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("set-targets").unwrap());
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);
        drive(
            db,
            "UNWIND $rows AS r CREATE (:Person {key: r})",
            &rows(strs(&["keep"])),
        )
        .expect("setup must commit");
        assert_eq!(person_count(db), 1);

        // Property target: the carried value is not an entity.
        let err = drive(db, "UNWIND $rows AS r SET r.key = 'x'", &rows(strs(&["a"])))
            .expect_err("SET on a carried value's property must fail");
        assert!(
            matches!(
                err,
                grax::Error::Exec(grax_query::ExecError::Traverse(
                    grax_traverse::TraverseError::SlotNotEntity(_)
                ))
            ),
            "expected Traverse(SlotNotEntity) for a non-entity SET property target, got {err:?}"
        );

        // Label target: labels require a node specifically.
        let err = drive(db, "UNWIND $rows AS r SET r:Person", &rows(strs(&["a"])))
            .expect_err("SET of a label on a carried value must fail");
        assert!(
            matches!(
                err,
                grax::Error::Exec(grax_query::ExecError::Traverse(
                    grax_traverse::TraverseError::SlotNotNode(_)
                ))
            ),
            "expected Traverse(SlotNotNode) for a non-node SET label target, got {err:?}"
        );

        assert_eq!(person_count(db), 1, "neither failed SET committed anything");
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(person_count(reopened), 1, "durable state unchanged");
    reopened_owned.close().unwrap();
}

/// `SET` has **four** AST/executor variants, not two, and ADR-083 pins a distinct outcome for each
/// against a non-entity target. Round-3 review finding: earlier revisions covered only the
/// single-property and label forms, so the whole-property `Replace`/`Merge` branches — and the
/// documented empty-merge exception — went untested with a carried value.
///
/// Per ADR-083 (`plan/02-design-decisions.md:3427-3439`):
/// - single-property, `Replace` (`SET r = {...}`), and **non-empty** `Merge` (`SET r += {...}`)
///   against a non-entity all raise `TraverseError::SlotNotEntity`;
/// - a **label** target raises `TraverseError::SlotNotNode` instead (covered above);
/// - an **empty** `Merge` (`SET r += {}`) is a *documented exception, not a third error case*: the
///   props loop never executes, so the entity check is never reached, making it a silent
///   pre-existing no-op. This is `UNWIND`-unrelated behavior that ADR-083 neither introduces nor
///   narrows — so the correct assertion is success with unchanged persisted state, not an error.
#[test]
fn set_whole_property_targets_preserve_their_entity_errors_and_the_empty_merge_exception() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("set-whole-prop-targets").unwrap(),
    );
    {
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        schema(db);
        drive(
            db,
            "UNWIND $rows AS r CREATE (:Person {key: r})",
            &rows(strs(&["keep"])),
        )
        .expect("setup must commit");
        assert_eq!(persisted_keys(db), vec!["keep".to_string()]);

        // Whole-property replace and NON-EMPTY merge: both are entity-requiring branches.
        for src in [
            "UNWIND $rows AS r SET r = {key: 'x'}",
            "UNWIND $rows AS r SET r += {key: 'x'}",
        ] {
            let err = drive(db, src, &rows(strs(&["a"])))
                .expect_err("a whole-property SET against a non-entity must fail");
            assert!(
                matches!(
                    err,
                    grax::Error::Exec(grax_query::ExecError::Traverse(
                        grax_traverse::TraverseError::SlotNotEntity(_)
                    ))
                ),
                "{src}: expected Traverse(SlotNotEntity), got {err:?}"
            );
        }

        // EMPTY merge: ADR-083's documented exception -- a silent no-op, NOT an error.
        drive(db, "UNWIND $rows AS r SET r += {}", &rows(strs(&["a"])))
            .expect("an empty merge against a non-entity is a documented silent no-op");

        assert_eq!(
            persisted_keys(db),
            vec!["keep".to_string()],
            "neither the failed branches nor the no-op changed persisted state"
        );
    }
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(
        persisted_keys(reopened),
        vec!["keep".to_string()],
        "durable state unchanged"
    );
    reopened_owned.close().unwrap();
}
