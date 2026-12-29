//! The limits on what a statement may build and hold (`spec/query-language.md` 6.4): one built text
//! or list, and the values held together, which count against the database's memory budget.
//!
//! The budget here is 32 MiB, so one built value may take 4 MiB, the least there is, and a filler
//! reservation leaves a known amount of the budget free.

use std::collections::HashMap;

use grax::{Database, Error, SchedulerConfig, Value};
use grax_core::{ErrorCode, MemoryGovernor, MemoryOwner, Reservation, ResourceLimit};
use grax_query::ExecError;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::TraverseError;

const MIB: usize = 1 << 20;
const BUDGET: usize = 32 * MIB;
const VALUE_LIMIT: usize = 4 * MIB;

struct DiscardEffects;

impl grax_storage::EffectsSink for DiscardEffects {
    fn consume(&self, _: grax_storage::CommitEffects) {}
}

/// Runs `test` on a database of [`BUDGET`] with `free` bytes of it left.
fn with_free(free: usize, test: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("value-limits").unwrap());
    let memory = grax_storage::MemoryConfig {
        total_ceiling: BUDGET,
        store_cache: 16 * MIB,
        ..grax_storage::MemoryConfig::default()
    };
    let limits = grax_storage::WriteLimits {
        max_write_bytes: 8 << 20,
        ..grax_storage::WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let storage = grax_storage::Database::create_with_config(
            path,
            limits,
            memory,
            Box::new(DiscardEffects),
        )?;
        Database::from_storage(storage, SchedulerConfig::default())
    })
    .unwrap();
    let db = owned.handle();
    let governor = db.governor();
    let filler: Reservation = governor
        .try_reserve(
            MemoryOwner::Logging,
            governor.cap() - governor.in_use() - free,
        )
        .unwrap();
    test(db);
    drop(filler);
    owned.close().unwrap();
}

fn text(bytes: usize) -> Value {
    Value::Str("x".repeat(bytes))
}

fn nested(levels: usize) -> Value {
    (0..levels).fold(Value::Int(1), |inner, _| Value::List(vec![inner]))
}

/// `$half` is half the value limit, `$less` and `$more` a byte to either side of it, `$full`
/// the whole limit and `$over` a byte past it.
fn parameters() -> HashMap<String, Value> {
    [
        ("half", text(VALUE_LIMIT / 2)),
        ("less", text(VALUE_LIMIT / 2 - 1)),
        ("more", text(VALUE_LIMIT / 2 + 1)),
        ("full", text(VALUE_LIMIT)),
        ("over", text(VALUE_LIMIT + 1)),
        ("nearly", text(VALUE_LIMIT - 4)),
        ("mib", text(MIB)),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    // As deep as a value may nest, so one level too deep among the items of a list.
    .chain([("deep".to_owned(), nested(64))])
    .chain([(
        "deep_map".to_owned(),
        Value::Map([("k".to_owned(), nested(63))].into()),
    )])
    // Three texts, under the limit on one value, and five, over it.
    .chain([("three".to_owned(), Value::List(vec![text(MIB); 3]))])
    .collect()
}

/// What every owner holds, but for the names that writes add to the dictionaries.
fn charged(governor: &MemoryGovernor) -> usize {
    governor.in_use() - governor.in_use_by(MemoryOwner::Dictionaries)
}

/// The statement's one integer, or its error.
fn run(db: &Database, statement: &str) -> Result<Option<i64>, Error> {
    let before = charged(db.governor());
    let result = db.session().run(statement, parameters()).map(|result| {
        match result.rows.first().and_then(|row| row.first()) {
            Some(grax::ResultCell::Value(Value::Int(n))) => Some(*n),
            _ => None,
        }
    });
    assert_eq!(
        charged(db.governor()),
        before,
        "{statement}: a charge was left behind"
    );
    result
}

fn succeeds(db: &Database, statement: &str) -> Option<i64> {
    run(db, statement).unwrap_or_else(|error| panic!("{statement}: {error:?}"))
}

fn refusal(db: &Database, statement: &str) -> TraverseError {
    match run(db, statement) {
        Err(Error::Exec(ExecError::Traverse(error))) => {
            assert_eq!(error.code(), ErrorCode::ResourceLimit, "{statement}");
            error
        }
        other => panic!("{statement}: {other:?}"),
    }
}

/// The statement is refused by the limit on one value.
fn over_the_limit(db: &Database, statement: &str) {
    let error = refusal(db, statement);
    assert!(
        matches!(error, TraverseError::Cap("max_value_bytes")),
        "{statement}: {error:?}"
    );
}

/// The statement is refused by the memory budget, at a charge to `expected`.
fn over_budget(db: &Database, statement: &str, expected: MemoryOwner) {
    let error = refusal(db, statement);
    assert!(
        matches!(&error, TraverseError::Resource(ResourceLimit { owner, .. }) if *owner == expected),
        "{statement}: {error:?}"
    );
}

fn count(db: &Database, label: &str) -> Option<i64> {
    succeeds(db, &format!("MATCH (n:{label}) RETURN count(n)"))
}

#[test]
fn a_joined_text_is_refused_past_the_limit_wherever_it_is_built() {
    with_free(12 * MIB, |db| {
        succeeds(db, "CREATE (:Kept)");
        let places = [
            "WITH $half + {} AS s RETURN 1",
            "WITH CASE WHEN true THEN $half + {} END AS s RETURN 1",
            "WITH coalesce(null, $half + {}) AS s RETURN 1",
            "MATCH (n:Kept) WITH collect($half + {}) AS c RETURN 1",
            "MATCH (n:Kept) SET n.t = $half + {} RETURN 1",
            "CREATE (:Made {t: $half + {}}) RETURN 1",
        ];
        for place in places {
            succeeds(db, &place.replace("{}", "$less"));
            succeeds(db, &place.replace("{}", "$half"));
            over_the_limit(db, &place.replace("{}", "$more"));
        }
        // The text of a number or a boolean counts as it is joined.
        succeeds(db, "WITH $nearly + true AS s RETURN 1");
        succeeds(db, "WITH 1234 + $nearly AS s RETURN 1");
        over_the_limit(db, "WITH $nearly + false AS s RETURN 1");
        over_the_limit(db, "WITH 1.234 + $nearly AS s RETURN 1");
        // A value that is read or copied is not one that is built, even above the limit.
        succeeds(db, "WITH $over AS a WITH coalesce(a) AS b RETURN 1");
    });
}

#[test]
fn a_joined_list_is_admitted_and_charged_before_it_is_built() {
    with_free(12 * MIB, |db| {
        succeeds(db, "CREATE (:Kept)");
        succeeds(db, "WITH $three + 1 AS l RETURN 1");
        for statement in [
            "RETURN size($three + $three)",
            "RETURN size($three + [$mib])",
            "RETURN size([$mib] + $three)",
            "RETURN size($three + $half)",
            "MATCH (n:Kept) CREATE (:Made) SET n.l = $three + $three",
        ] {
            over_the_limit(db, statement);
        }
        assert_eq!(count(db, "Made"), Some(0));
    });
    // No room for a second copy of `$three`: reading it takes none, joining it is refused.
    with_free(MIB, |db| {
        for read in [
            "RETURN size($three)",
            "RETURN size(coalesce($three, []))",
            "RETURN size(CASE WHEN true THEN $three END)",
        ] {
            assert_eq!(succeeds(db, read), Some(3), "{read}");
        }
        for joined in [
            "RETURN size([] + $three)",
            "RETURN size($three + 1)",
            "RETURN size([] + coalesce($three, []))",
            "RETURN size(CASE WHEN true THEN $three END + 1)",
        ] {
            over_budget(db, joined, MemoryOwner::Query);
        }
        // A `NULL` side builds nothing.
        assert_eq!(succeeds(db, "RETURN size($three + null)"), None);
    });
}

#[test]
fn a_joined_list_nests_no_deeper_than_a_value_may() {
    with_free(12 * MIB, |db| {
        succeeds(db, "RETURN size($deep + [])");
        succeeds(db, "RETURN size([] + $deep + 1)");
        for statement in [
            "RETURN size([] + $deep_map)",
            "RETURN size($deep_map + [])",
            "WITH [] + $deep AS l RETURN size(l + $deep_map)",
        ] {
            let error = refusal(db, statement);
            assert!(
                matches!(error, TraverseError::Cap("max_result_nesting_depth")),
                "{statement}: {error:?}"
            );
        }
    });
}

#[test]
fn a_built_list_is_refused_past_the_limit_with_its_slots() {
    with_free(12 * MIB, |db| {
        // Two halves are over the limit by their slots alone.
        succeeds(db, "WITH [$less] AS l RETURN 1");
        succeeds(db, "WITH [$half, 1] AS l RETURN 1");
        for statement in [
            "WITH [$half, $half] AS l RETURN 1",
            "WITH [$full] AS l RETURN 1",
            "WITH [[$half], [$half]] AS l RETURN 1",
            "UNWIND [$half, $half] AS x RETURN count(x)",
            "UNWIND [coalesce($over, [])] AS x RETURN count(x)",
            "UNWIND [CASE WHEN true THEN $over END] AS x RETURN count(x)",
            "CREATE (:Made {l: [$half, $half]})",
            // A collected list may be over the limit; a list built around it may not.
            "UNWIND [1, 2, 3, 4, 5] AS i WITH collect($mib) AS c WITH [c] AS l RETURN 1",
        ] {
            over_the_limit(db, statement);
        }
        assert_eq!(
            succeeds(
                db,
                "UNWIND [1, 2, 3, 4, 5] AS i WITH collect($mib) AS c RETURN 1"
            ),
            Some(1)
        );
    });
}

#[test]
fn a_statement_that_is_refused_stores_nothing() {
    with_free(12 * MIB, |db| {
        succeeds(db, "CREATE (:Kept {t: 'old'})");
        for statement in [
            "CREATE (:Made) WITH 1 AS one CREATE (:Made {t: $half + $more})",
            "MATCH (n:Kept) CREATE (:Made) SET n.t = 'new', n.u = $half + $more",
        ] {
            over_the_limit(db, statement);
        }
        assert_eq!(count(db, "Made"), Some(0));
        assert_eq!(
            succeeds(db, "MATCH (n:Kept {t: 'old'}) RETURN count(n)"),
            Some(1)
        );
    });
}

#[test]
fn a_create_over_the_budget_stores_nothing() {
    // The three texts are well inside what one write may hold.
    with_free(2 * MIB, |db| {
        over_budget(
            db,
            "CREATE (:Made) CREATE (:Made {a: $mib, b: $mib, c: $mib})",
            MemoryOwner::EagerFrontier,
        );
        assert_eq!(count(db, "Made"), Some(0));
        succeeds(db, "CREATE (:Kept {t: 'old'})");
        over_budget(
            db,
            "MATCH (n:Kept) SET n = {a: $mib, b: $mib, c: $mib}",
            MemoryOwner::EagerFrontier,
        );
        assert_eq!(
            succeeds(db, "MATCH (n:Kept {t: 'old'}) RETURN count(n)"),
            Some(1)
        );
    });
}

#[test]
fn a_list_after_in_is_compared_and_not_built() {
    // One computed item fits beside the text looked for, and the three together do not.
    with_free(5 * MIB / 2, |db| {
        let items = "$mib + '', $mib + '', $mib + ''";
        let statement = format!("UNWIND [1] AS i WITH i, $mib IN [{items}] AS f WHERE f RETURN i");
        assert_eq!(succeeds(db, &statement), Some(1));
    });
    with_free(12 * MIB, |db| {
        let rows = "UNWIND [1] AS i WITH i, ";
        // Three items of half the limit, from the parameters and computed.
        for items in ["$half, $half, $half", "$half + '', $half + '', $half + ''"] {
            let statement = format!("{rows}$half IN [{items}] AS f WHERE f RETURN count(i)");
            assert_eq!(succeeds(db, &statement), Some(1), "{statement}");
        }
        // A list written among the items is built.
        over_the_limit(db, "WITH 1 IN [[$full]] AS f RETURN 1");
        // A match ends neither the evaluation of the items after it nor their nesting check.
        let error = |items: &str| match run(db, &format!("CREATE (:Made {{f: 1 IN [{items}]}})")) {
            Err(Error::Exec(ExecError::Traverse(error))) => error,
            other => panic!("{items}: {other:?}"),
        };
        let failing = error("1, 1 / 0");
        assert!(
            matches!(failing, TraverseError::DivisionByZero),
            "{failing:?}"
        );
        let deep = error("1, $deep");
        assert!(
            matches!(deep, TraverseError::Cap("max_result_nesting_depth")),
            "{deep:?}"
        );
        assert_eq!(count(db, "Made"), Some(0));
    });
}

/// `WITH` items that copy `$mib` under `count` names.
fn copies(count: usize) -> String {
    let items: Vec<String> = (0..count).map(|i| format!("$mib AS a{i}")).collect();
    items.join(", ")
}

#[test]
fn the_values_held_together_count_against_the_budget() {
    with_free(10 * MIB, |db| {
        succeeds(db, &format!("WITH {} RETURN 1", copies(6)));
        let many = format!("WITH {} RETURN 1", copies(12));
        over_budget(db, &many, MemoryOwner::Query);
        // In a later part too, over what the earlier one holds.
        let later = format!(
            "WITH {} WITH coalesce(a0) AS b0, coalesce(a1) AS b1, coalesce(a2) AS b2, \
             coalesce(a3) AS b3, coalesce(a4) AS b4 RETURN 1",
            copies(6)
        );
        over_budget(db, &later, MemoryOwner::Query);
    });
}

#[test]
fn a_value_is_not_counted_again_for_parts_and_rows_that_no_longer_hold_it() {
    with_free(10 * MIB, |db| {
        // Carried under its own name or a new one, a value stays where it is.
        let carried = "WITH s AS t WITH t AS s ".repeat(20);
        succeeds(db, &format!("WITH $mib AS s {carried}RETURN 1"));
        // Each row's value takes the place of the one before it, also across a sort.
        let rows = "UNWIND [1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20] AS i";
        for statement in [
            format!("{rows} WITH $mib + i AS s RETURN count(s)"),
            format!("{rows} WITH i ORDER BY i WITH $mib + i AS s RETURN count(s)"),
        ] {
            succeeds(db, &statement);
        }
    });
}

#[test]
fn a_collected_list_is_charged_once() {
    with_free(10 * MIB, |db| {
        // Six tenths of what is free.
        let six = "UNWIND [1,2,3,4,5,6] AS i WITH collect($mib) AS c";
        assert_eq!(succeeds(db, &format!("{six} RETURN 1")), Some(1));
        // Carried on, it leaves room for three more and not for five.
        let beside = |count| format!("{six} WITH c, {} RETURN 1", copies(count));
        assert_eq!(succeeds(db, &beside(3)), Some(1));
        over_budget(db, &beside(5), MemoryOwner::Query);
    });
}

#[test]
fn a_statement_that_ends_early_leaves_no_charge() {
    with_free(10 * MIB, |db| {
        let before = charged(db.governor());
        // Far more rows than the batches that are read ahead, so the statement is still at one.
        let mut parameters = parameters();
        let rows = (0..20_000).map(Value::Int).collect();
        parameters.insert("rows".to_owned(), Value::List(rows));
        parameters.insert("row".to_owned(), text(128 << 10));
        let mut stream = db
            .session()
            .stream("UNWIND $rows AS i WITH i, $row AS s RETURN i", parameters)
            .unwrap();
        assert!(stream.next_batch().unwrap().is_some());
        // A row's value stays charged until the next one is.
        assert!(db.governor().in_use_by(MemoryOwner::Query) >= 128 << 10);
        drop(stream);
        assert_eq!(charged(db.governor()), before);
    });
}
