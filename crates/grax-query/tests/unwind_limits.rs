//! The item and row limits and the memory charge of an `UNWIND` over a computed list, and how
//! `EXPLAIN` names its source.

use std::collections::HashMap;

use grax_core::{ErrorCode, MemoryGovernor, StatementOutcome, Value};
use grax_query::{execute_statement, QueryLogCtx};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::Caps;

fn with_db(test: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unwind-limits").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    test(owned.handle());
    owned.close().unwrap();
}

fn run(
    db: &Database,
    statement: &str,
    memory: usize,
    caps: Caps,
) -> Result<StatementOutcome, ErrorCode> {
    let big = Value::List(vec![Value::Str("x".repeat(100)); 1_000]);
    let params = HashMap::from([("big".to_owned(), big)]);
    let governor = MemoryGovernor::new(memory);
    let outcome = execute_statement(
        db,
        statement,
        &params,
        &governor,
        caps,
        QueryLogCtx::with_request_id(None),
    )
    .map_err(|failure| failure.code);
    assert_eq!(governor.in_use(), 0, "{statement}");
    outcome
}

#[test]
fn a_computed_list_keeps_the_item_and_row_limits() {
    with_db(|db| {
        let caps = |max_rows, max_unwind_list_len| Caps {
            max_rows,
            max_unwind_list_len,
            ..Caps::default()
        };
        for statement in [
            "UNWIND [1, 2, 3] AS x RETURN x",
            "WITH [1, 2, 3] AS l UNWIND l AS x RETURN x",
            "UNWIND coalesce([1, 2, 3]) AS x RETURN x",
        ] {
            run(db, statement, 1 << 20, caps(3, 3)).expect(statement);
            for refused in [caps(3, 2), caps(2, 3)] {
                assert_eq!(
                    run(db, statement, 1 << 20, refused).err(),
                    Some(ErrorCode::ResourceLimit),
                    "{statement}"
                );
            }
        }
    });
}

#[test]
fn a_list_repeated_in_a_written_list_is_charged_for_each_copy() {
    with_db(|db| {
        let one_copy = 400_000;
        for statement in [
            "WITH $big AS l UNWIND [l] AS x RETURN count(x)",
            "WITH $big AS l UNWIND l AS x RETURN count(x)",
        ] {
            run(db, statement, one_copy, Caps::default()).expect(statement);
        }
        assert_eq!(
            run(
                db,
                "WITH $big AS l UNWIND [l, l, l] AS x RETURN count(x)",
                one_copy,
                Caps::default()
            )
            .err(),
            Some(ErrorCode::ResourceLimit)
        );
    });
}

#[test]
fn explain_names_the_shape_of_the_source() {
    with_db(|db| {
        for (statement, shape) in [
            ("UNWIND [1] AS x RETURN x", "list_literal"),
            ("UNWIND $big AS x RETURN x", "parameter"),
            ("WITH 1 AS l UNWIND l AS x RETURN x", "variable"),
            ("UNWIND 1 + 1 AS x RETURN x", "expression"),
        ] {
            let outcome = run(
                db,
                &format!("EXPLAIN {statement}"),
                1 << 20,
                Caps::default(),
            );
            let plan = format!("{:?}", outcome.expect(statement));
            assert!(plan.contains(shape), "{statement}: {plan}");
        }
    });
}
