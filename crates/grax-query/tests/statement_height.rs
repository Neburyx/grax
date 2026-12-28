//! A statement within the limits on its size runs on the stack held to here, and one past them is
//! refused by name.
//!
//! Each case runs in a child process of this test binary, so that it cannot end the others.
//! A thread of Grax's own has `STATEMENT_THREAD_STACK_BYTES`, and a library caller's may have
//! 2 MiB. Each is tested with half: a debug build against ours, a release build against theirs.

use std::collections::HashMap;
use std::process::Command;

use grax_core::{
    ErrorCode, MemoryGovernor, StatementFailure, StatementOutcome, Value,
    STATEMENT_THREAD_STACK_BYTES,
};
use grax_query::{
    dispatch_statement, execute_dispatched_statement, parse_statement, DispatchError,
    DispatchedStatement, ParseError, QueryLogCtx,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Half of the smaller stack that build is held to.
const STACK: usize = if cfg!(debug_assertions) {
    STATEMENT_THREAD_STACK_BYTES / 2
} else {
    1024 * 1024
};
const CHILD: &str = "GRAX_STATEMENT_HEIGHT_CHILD";

type Executed = Result<StatementOutcome, StatementFailure>;

/// Prepares and runs `source` against a database holding one node.
fn run(source: &str) -> Result<Executed, DispatchError> {
    run_after("CREATE (:A {a: 1})", source)
}

/// Prepares and runs `source` against a database `setup` has written.
fn run_after(setup: &str, source: &str) -> Result<Executed, DispatchError> {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("statement-height").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let seed = dispatch_statement(db, setup)?;
    execute(setup, seed).unwrap();
    let dispatched = dispatch_statement(db, source)?;
    Ok(execute(source, dispatched))
}

fn execute(source: &str, dispatched: DispatchedStatement<'_>) -> Executed {
    let governor = MemoryGovernor::new(1 << 30);
    let caps = dispatched.default_caps();
    let mut params = HashMap::new();
    if source.contains("$one") {
        params.insert("one".to_owned(), Value::List(vec![Value::Int(1)]));
    }
    execute_dispatched_statement(
        source,
        dispatched,
        &params,
        &governor,
        caps,
        QueryLogCtx::default(),
    )
}

#[derive(Clone, Copy)]
enum Expected {
    /// Refused by the parser with the nesting error.
    TooDeep,
    /// Refused when a value is built too deep.
    ValueTooDeep,
    /// Runs, under no prefix, `EXPLAIN` and `PROFILE`.
    Runs,
}

/// In the parent, runs `test` again in a child and reports how the child ended. In the child,
/// checks `source` against `expected`.
fn check(test: &str, expected: Expected, source: impl FnOnce() -> String) {
    if std::env::var_os(CHILD).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([test, "--exact", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        let tail: String = stderr.lines().rev().take(5).collect::<Vec<_>>().join("\n");
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("test result: ok. 1 passed"),
            "child ended with {}: {tail}",
            output.status
        );
        return;
    }
    let source = source();
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || match expected {
            Expected::TooDeep => {
                let result = run(&source);
                assert!(
                    matches!(
                        result,
                        Err(DispatchError::Parse(ParseError::NestingTooDeep { .. }))
                    ),
                    "expected the nesting error, got {result:?}"
                );
            }
            Expected::ValueTooDeep => {
                let failure = run(&source).unwrap().unwrap_err();
                assert_eq!(failure.code, ErrorCode::ResourceLimit);
            }
            Expected::Runs => {
                for prefix in ["", "EXPLAIN ", "PROFILE "] {
                    let result = run(&format!("{prefix}{source}"));
                    assert!(matches!(result, Ok(Ok(_))), "{prefix}: {result:?}");
                }
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

fn repeat(item: &str, separator: &str, count: usize) -> String {
    vec![item; count].join(separator)
}

/// A comparison 96 high: the tallest an expression may be.
fn tallest() -> String {
    format!("n.a{} = 94", " + 1".repeat(93))
}

/// One node with `a` 1, then `steps` relationships in a line.
fn line(steps: usize) -> String {
    format!("CREATE (:L {{a: 1}}){}", "-[:R]->({a: 1})".repeat(steps))
}

/// `parts` parts in all, the first being `first`, the value `l` gaining a level in each of the
/// next ones until it is as deep as a value may be.
fn parts_after(first: &str, parts: usize) -> String {
    let mut out = format!("{first} WITH n, 1 AS l");
    for part in 0..parts - 2 {
        let wrap = usize::from(part < 64);
        out += &format!(" WITH n, {}l{} AS l", "[".repeat(wrap), "]".repeat(wrap));
    }
    out + " RETURN n, l, l = l"
}

/// As [`parts_after`], but each part after the second also does one of the other things a part
/// may do.
fn mixed_parts_after(first: &str, parts: usize) -> String {
    let mut out = format!("{first} WITH n, 1 AS l");
    for part in 0..parts - 2 {
        let wrap = usize::from(part < 64);
        let l = format!("{}l{} AS l", "[".repeat(wrap), "]".repeat(wrap));
        out += &match part % 8 {
            0 => format!(" WITH DISTINCT n, {l}"),
            1 => format!(" WITH n, {l}, count(*) AS c"),
            2 => format!(" WITH n, {l} ORDER BY n.a"),
            3 => format!(" WITH n, {l} SKIP 0"),
            4 => format!(" WITH n, {l} LIMIT 1000"),
            5 => format!(" WITH n, {l} WHERE true"),
            6 => format!(" UNWIND $one AS u{part} WITH n, {l}"),
            _ => format!(" MATCH (n) WITH n, {l}"),
        };
    }
    out + " RETURN n, l, l = l"
}

macro_rules! cases {
    ($($name:ident: $expected:ident, $source:expr;)*) => {$(
        #[test]
        fn $name() {
            check(stringify!($name), Expected::$expected, || $source);
        }
    )*};
}

const LONG: usize = 100_000;
const CLAUSES: usize = 5_000;

cases! {
    arithmetic_chain: TooDeep, format!("RETURN {}", repeat("1", "+", LONG));
    comparison_chain: TooDeep, format!("RETURN {}", repeat("1", " = ", LONG));
    string_test_chain: TooDeep, format!("RETURN {}", repeat("'a'", " CONTAINS ", LONG));
    in_chain: TooDeep, format!("RETURN 1{}", " IN [1]".repeat(LONG));
    is_null_chain: TooDeep, format!("RETURN 1{}", " IS NULL".repeat(LONG));
    property_chain: TooDeep, format!("MATCH (n) RETURN n{}", ".a".repeat(LONG));
    label_chain: TooDeep, format!("MATCH (n) RETURN n{}", ":A.a".repeat(LONG));
    not_chain: TooDeep, format!("RETURN {}true", "NOT ".repeat(LONG));
    minus_chain: TooDeep, format!("RETURN {}1", "- ".repeat(LONG));
    nested_cases: TooDeep, format!(
        "RETURN {}1{}", "CASE WHEN true THEN ".repeat(LONG), " END".repeat(LONG)
    );
    nested_case_operands: TooDeep, format!(
        "RETURN {}1{}", "CASE ".repeat(LONG), " WHEN 1 THEN 1 END".repeat(LONG)
    );
    deepest_cases: Runs, format!(
        "RETURN {}1{}", "CASE WHEN true THEN ".repeat(63), " END".repeat(63)
    );
    a_case_over_the_tallest_expression: TooDeep,
        format!("MATCH (n) RETURN CASE WHEN {} THEN 1 END", tallest());
    // Each parenthesis stays within the parser's recursion limit; the chains inside add up.
    chains_nested_in_parentheses: TooDeep, format!(
        "RETURN {}1{}",
        "(".repeat(50),
        format!("{})", "+1".repeat(2_000)).repeat(50)
    );
    pattern_steps: TooDeep, format!("MATCH (n){} RETURN n", "-[]->()".repeat(CLAUSES));
    paths_sharing_a_variable: TooDeep,
        format!("MATCH {} RETURN n", repeat("(n)-[]->()", ", ", CLAUSES));
    paths_without_a_step: TooDeep,
        format!("MATCH {} RETURN n", repeat("(n)", ", ", CLAUSES));
    with_parts: TooDeep, format!("MATCH (n) {} RETURN n", repeat("WITH n", " ", CLAUSES));
    write_clauses: TooDeep, format!("MATCH (n) {}", repeat("SET n:A", " ", CLAUSES));
    create_clauses: TooDeep, repeat("CREATE ()", " ", CLAUSES);
    match_where_clauses: TooDeep,
        format!("{} RETURN n", repeat("MATCH (n) WHERE true", " ", CLAUSES));
    value_nested_across_parts: ValueTooDeep, format!(
        "WITH [1] AS l {} RETURN 1",
        repeat(&format!("WITH {}l{} AS l", "[".repeat(60), "]".repeat(60)), " ", 60)
    );

    five_hundred_or_terms: Runs,
        format!("MATCH (n) WHERE {} RETURN n", repeat("n.a = 1", " OR ", 500));
    long_and_chain: Runs,
        format!("MATCH (n) WHERE {} RETURN n", repeat("n.a = 1", " AND ", 20_000));
    long_or_chain: Runs,
        format!("MATCH (n) WHERE {} RETURN n", repeat("n.a = 1", " OR ", 20_000));
    one_create_of_a_thousand_nodes: Runs, format!("CREATE {}", repeat("()", ", ", 1_000));
    one_create_of_a_long_path: Runs, line(500);
    one_set_of_many_items: Runs, format!("MATCH (n) SET {}", repeat("n.a = 1", ", ", 5_000));

    // Every limit at once: the operators as pattern steps, under the parts, the tallest
    // expression at the bottom of them and a value as deep as one may be.
    every_limit_reading: Runs, parts_after(
        &format!("MATCH (n){} WHERE {}", "-[]->()".repeat(200), tallest()),
        64,
    );
    // The same with the operators as write clauses, which cost planning the most.
    every_limit_writing: Runs, parts_after(
        &format!(
            "MATCH (n) WHERE {} {}",
            tallest(),
            repeat("SET n.b = 1", " ", 200)
        ),
        64,
    );
    every_limit_mixed_parts: Runs, mixed_parts_after(
        &format!("MATCH (n){} WHERE {}", "-[]->()".repeat(150), tallest()),
        64,
    );
    every_limit_half_each: Runs, parts_after(
        &format!(
            "MATCH (n){} WHERE {} {}",
            "-[]->()".repeat(100),
            tallest(),
            repeat("SET n.b = 1", " ", 100)
        ),
        64,
    );
}

/// The deepest pattern, over rows that reach its far end.
#[test]
fn every_step_matched() {
    const NAME: &str = "every_step_matched";
    if std::env::var_os(CHILD).is_none() {
        return check(NAME, Expected::Runs, String::new);
    }
    let read = parts_after(
        &format!("MATCH (n:L){} WHERE {}", "-[]->()".repeat(200), tallest()),
        64,
    );
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            for prefix in ["", "PROFILE "] {
                let result = run_after(&line(200), &format!("{prefix}{read}"));
                assert!(matches!(result, Ok(Ok(_))), "{prefix}: {result:?}");
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

/// The last source accepted and the first refused, for each limit.
#[test]
fn each_limit_is_exact() {
    /// What the refusal says, without its position.
    fn limit(source: String) -> Option<String> {
        match parse_statement(&source) {
            Ok(_) => None,
            Err(error @ ParseError::NestingTooDeep { .. }) => {
                let said = error.to_string();
                Some(said.rsplit_once(" at ").unwrap().0.to_owned())
            }
            Err(other) => panic!("{other}"),
        }
    }
    let said = |text: &str| Some(text.to_owned());
    let height = "more than 96 levels of operators in one expression";
    let operators = "more than 200 pattern steps, separate paths and write clauses";
    let sum = |terms| format!("RETURN {}", repeat("1", "+", terms));
    assert_eq!((limit(sum(96)), limit(sum(97))), (None, said(height)));
    let steps = |count| format!("MATCH (n){} RETURN n", "-[]->()".repeat(count));
    assert_eq!(
        (limit(steps(200)), limit(steps(201))),
        (None, said(operators))
    );
    let writes = |count| repeat("CREATE ()", " ", count);
    assert_eq!(
        (limit(writes(200)), limit(writes(201))),
        (None, said(operators))
    );
    let both = |count| format!("{} {}", &steps(100)[..steps(100).len() - 9], writes(count));
    assert_eq!(
        (limit(both(100)), limit(both(101))),
        (None, said(operators))
    );
    let parts = |count: usize| format!("MATCH (n) {} RETURN n", repeat("WITH n", " ", count - 1));
    assert_eq!(
        (limit(parts(64)), limit(parts(65))),
        (None, said("more than 64 query parts"))
    );
    let nest = |depth| format!("RETURN {}1{}", "(".repeat(depth), ")".repeat(depth));
    assert_eq!(
        (limit(nest(63)), limit(nest(64))),
        (None, said("more than 64 levels of nested expression"))
    );
    // What one `CREATE` lists is not counted.
    assert_eq!(
        limit(format!("CREATE {}", repeat("()", ", ", 10_000))),
        None
    );
    assert_eq!(limit(line(10_000)), None);

    let source = sum(97);
    let Err(ParseError::NestingTooDeep { span, .. }) = parse_statement(&source) else {
        panic!("accepted");
    };
    assert_eq!(&source[span.start..span.end], "+");
}
