//! External integration coverage for `render_execution_diagnostic` — proves exhaustive, wildcard-
//! free classification of every `grax::Error::Parse`/`Bind` variant reachable from `Session::run`,
//! the spanless fallback for every other facade family (including `Prepare`, which structurally
//! wraps a span-bearing `BindError` but is unconditionally spanless at this boundary), the exact
//! located-diagnostic format (Unicode-scalar-counted indentation/width, minimum-one-caret zero-width
//! spans), and graceful degradation to the spanless fallback for a malformed span — never a panic.

#![forbid(unsafe_code)]

use grax_query::{BindError, LexError, ParseError, Span, TokenKind};
use grax_storage::StorageError;

use grax_cli::{render_execution_diagnostic, render_execution_diagnostic_timed};

#[test]
fn renders_all_lex_error_variants_with_locations() {
    // UnexpectedChar: also proves a non-empty span ending exactly at `source.len()`.
    let error = grax::Error::Parse(ParseError::Lex(LexError::UnexpectedChar {
        ch: '@',
        span: Span::new(7, 8),
    }));
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN @"),
        "error: statement failed: unexpected character '@' at 7..8\nRETURN @\n       ^"
    );

    let error = grax::Error::Parse(ParseError::Lex(LexError::UnterminatedString {
        span: Span::new(0, 4),
    }));
    assert_eq!(
        render_execution_diagnostic(&error, "\"abc"),
        "error: statement failed: unterminated string literal starting at 0..4\n\"abc\n^^^^"
    );

    let error = grax::Error::Parse(ParseError::Lex(LexError::InvalidEscape {
        ch: 'q',
        span: Span::new(0, 2),
    }));
    assert_eq!(
        render_execution_diagnostic(&error, "\\q"),
        "error: statement failed: invalid escape sequence '\\q' at 0..2\n\\q\n^^"
    );

    let error = grax::Error::Parse(ParseError::Lex(LexError::InvalidNumber {
        span: Span::new(0, 5),
        reason: "multiple decimal points".to_string(),
    }));
    assert_eq!(
        render_execution_diagnostic(&error, "1.2.3"),
        "error: statement failed: invalid numeric literal at 0..5: multiple decimal points\n1.2.3\n^^^^^"
    );

    let error = grax::Error::Parse(ParseError::Lex(LexError::UnterminatedParam {
        span: Span::new(0, 1),
    }));
    assert_eq!(
        render_execution_diagnostic(&error, "$"),
        "error: statement failed: expected a parameter name after '$' at 0..1\n$\n^"
    );
}

#[test]
fn renders_all_direct_parse_error_variants_with_locations() {
    let error = grax::Error::Parse(ParseError::UnexpectedToken {
        expected: "a node pattern".to_string(),
        found: TokenKind::Eof,
        span: Span::new(5, 5),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "MATCH"),
        "error: statement failed: expected a node pattern but found Eof at 5..5\nMATCH\n     ^"
    );

    let error = grax::Error::Parse(ParseError::NestingTooDeep {
        span: Span::new(0, 3),
        limit: 64,
        bound: "levels of nested expression",
    });
    assert_eq!(
        render_execution_diagnostic(&error, "abc"),
        "error: statement failed: more than 64 levels of nested expression at 0..3\nabc\n^^^"
    );

    let error = grax::Error::Parse(ParseError::UnsupportedClause {
        keyword: "MERGE",
        span: Span::new(0, 5),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "MERGE (a)"),
        "error: statement failed: 'MERGE' is not supported in v1 at 0..5\nMERGE (a)\n^^^^^"
    );

    let error = grax::Error::Parse(ParseError::ReadAfterWrite {
        span: Span::new(11, 16),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "CREATE (a) MATCH (b)"),
        "error: statement failed: 'MATCH' cannot follow a write clause without an intervening 'WITH' at 11..16\nCREATE (a) MATCH (b)\n           ^^^^^"
    );
}

#[test]
fn renders_all_bind_error_variants_and_falls_back_for_bind_storage() {
    let error = grax::Error::Bind(BindError::UndefinedVariable {
        name: "x".to_string(),
        span: Span::new(7, 8),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN x"),
        "error: statement failed: undefined variable 'x' at 7..8\nRETURN x\n       ^"
    );

    let error = grax::Error::Bind(BindError::UnknownFunction {
        name: "foo".to_string(),
        span: Span::new(7, 10),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN foo()"),
        "error: statement failed: unknown function 'foo' at 7..10\nRETURN foo()\n       ^^^"
    );

    let error = grax::Error::Bind(BindError::WildcardOnlyValidForCount {
        span: Span::new(7, 8),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN *"),
        "error: statement failed: '*' is only valid as count's argument, at 7..8\nRETURN *\n       ^"
    );

    let error = grax::Error::Bind(BindError::PatternNotConnected {
        span: Span::new(4, 7),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "(a),(b)"),
        "error: statement failed: pattern at 4..7 is not connected to the rest of its query part (ADR-066)\n(a),(b)\n    ^^^"
    );

    let error = grax::Error::Bind(BindError::WithItemNeedsAlias {
        span: Span::new(5, 8),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "WITH 1+1"),
        "error: statement failed: WITH item at 5..8 needs an alias (AS name) since it isn't a bare variable reference\nWITH 1+1\n     ^^^"
    );

    let error = grax::Error::Bind(BindError::VariableAlreadyBound {
        name: "a".to_string(),
        span: Span::new(2, 3),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "a a"),
        "error: statement failed: variable 'a' is already bound and cannot be redeclared at 2..3\na a\n  ^"
    );

    let error = grax::Error::Bind(BindError::VarLengthNotAllowedInCreate {
        span: Span::new(0, 3),
    });
    assert_eq!(
        render_execution_diagnostic(&error, "abc"),
        "error: statement failed: variable-length relationships cannot be created at 0..3\nabc\n^^^"
    );

    let error = grax::Error::Bind(BindError::Storage(StorageError::Io(
        "disk read failed".to_string(),
    )));
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN x"),
        "error: statement failed: io error: disk read failed"
    );
}

#[test]
fn spanless_facade_errors_render_only_the_prefixed_engine_message() {
    let error = grax::Error::Exec(grax_query::ExecError::UnknownParameter(
        "missing".to_string(),
    ));
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN $missing"),
        "error: statement failed: unknown parameter $missing"
    );

    let error = grax::Error::Unsupported("EXPLAIN is not executed by Session::run");
    assert_eq!(
        render_execution_diagnostic(&error, "EXPLAIN RETURN 1"),
        "error: statement failed: EXPLAIN is not executed by Session::run"
    );
}

#[test]
fn prepare_bind_errors_remain_spanless_for_the_session_run_boundary() {
    let bind_error = BindError::UndefinedVariable {
        name: "x".to_string(),
        span: Span::new(7, 8),
    };
    let error = grax::Error::Prepare(grax_query::PrepareError::Bind(bind_error));
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN x"),
        "error: statement failed: bind failed: undefined variable 'x' at 7..8"
    );
}

#[test]
fn uses_unicode_scalar_counts_for_caret_indentation_and_width() {
    // `RETURN "` is eight ASCII scalar values (the indentation basis); `é🙂` inside the string is
    // two scalar values spanning six UTF-8 bytes — a byte-counted implementation would produce six
    // carets instead of two.
    let source = "RETURN \"é🙂\"";
    let error = grax::Error::Parse(ParseError::Lex(LexError::UnterminatedString {
        span: Span::new(8, 14),
    }));
    assert_eq!(
        render_execution_diagnostic(&error, source),
        "error: statement failed: unterminated string literal starting at 8..14\nRETURN \"é🙂\"\n        ^^"
    );
}

#[test]
fn zero_width_eof_span_places_one_caret_at_source_end() {
    let error = grax::Error::Parse(grax_query::parse_statement("RETURN").unwrap_err());
    assert_eq!(
        render_execution_diagnostic(&error, "RETURN"),
        "error: statement failed: expected an expression but found Eof at 6..6\nRETURN\n      ^"
    );
}

#[test]
fn malformed_spans_use_exact_spanless_fallback() {
    let expected = "error: statement failed: undefined variable 'x' at 5..3";
    let error = grax::Error::Bind(BindError::UndefinedVariable {
        name: "x".to_string(),
        span: Span::new(5, 3),
    });
    assert_eq!(render_execution_diagnostic(&error, "abcdef"), expected);

    let expected = "error: statement failed: undefined variable 'x' at 2..100";
    let error = grax::Error::Bind(BindError::UndefinedVariable {
        name: "x".to_string(),
        span: Span::new(2, 100),
    });
    assert_eq!(render_execution_diagnostic(&error, "abc"), expected);

    // "é" is two UTF-8 bytes; byte offset 1 falls inside that code point.
    let expected = "error: statement failed: undefined variable 'x' at 1..2";
    let error = grax::Error::Bind(BindError::UndefinedVariable {
        name: "x".to_string(),
        span: Span::new(1, 2),
    });
    assert_eq!(render_execution_diagnostic(&error, "é"), expected);

    let expected = "error: statement failed: undefined variable 'x' at 0..1";
    let error = grax::Error::Bind(BindError::UndefinedVariable {
        name: "x".to_string(),
        span: Span::new(0, 1),
    });
    assert_eq!(render_execution_diagnostic(&error, "é"), expected);
}

#[test]
fn multiline_span_echoes_only_its_own_physical_line_with_unicode_aware_indentation() {
    // Line 1 is unrelated content; the fault is on line 2, after a Unicode scalar ("é", 2 UTF-8
    // bytes / 1 scalar) that a byte-counted indentation formula would misplace the caret by one
    // column for.
    let source = "MATCH (a)\nRETURN é @";
    let error = grax::Error::Parse(ParseError::Lex(LexError::UnexpectedChar {
        ch: '@',
        span: Span::new(20, 21),
    }));
    assert_eq!(
        render_execution_diagnostic(&error, source),
        "error: statement failed: unexpected character '@' at 20..21\nRETURN é @\n         ^"
    );
}

#[test]
fn cross_line_span_falls_back_to_spanless_rendering() {
    // A multi-line string literal used where a node pattern's '(' was expected: the resulting
    // token's own span (its opening quote to its closing quote) genuinely crosses the line 1/line 2
    // boundary. Derived from the real parser, not hand-constructed, so this is a genuinely
    // reachable case, not a hypothetical one.
    let source = "MATCH 'a\nb'";
    let error = grax::Error::Parse(grax_query::parse_statement(source).unwrap_err());
    let rendered = render_execution_diagnostic(&error, source);
    // A spanless render is exactly `prefix` with no embedded newline; asserting no '\n' is present
    // is exactly the proof that no source line was echoed and no caret line was derived -- the
    // property this story's `validate` change exists to guarantee for a cross-line span.
    assert!(
        !rendered.contains('\n'),
        "expected a spanless (single-line) rendering, got: {rendered:?}"
    );
    assert_eq!(
        rendered,
        "error: statement failed: expected LParen but found Str(\"a\\nb\") at 6..11"
    );
}

// ================================================================================================
// Phase 6 Slice 6a, Pass P5, Story 9 (AC5): partial-plan failure presentation
// ================================================================================================

use grax_core::{
    ErrorCode, PublicPlanArg, PublicPlanDocument, PublicPlanNode, PublicPlanProfile,
    StatementFailure,
};

fn plan_node(id: u64, name: &str, profiled: bool, children: Vec<PublicPlanNode>) -> PublicPlanNode {
    PublicPlanNode {
        id,
        name: name.to_string(),
        args: Vec::new(),
        children,
        profile: profiled.then(|| PublicPlanProfile {
            rows: 3,
            work: 5,
            time_coarse: std::time::Duration::from_micros(1500),
        }),
    }
}

/// AC5's positive case: the annotated tree renders BEFORE the typed error, and the error line
/// itself carries only the typed code.
#[test]
fn profile_failure_with_a_partial_plan_renders_the_tree_before_the_typed_error() {
    let plan = PublicPlanDocument {
        segments: vec![plan_node(
            0,
            "Create",
            true,
            vec![plan_node(1, "NodeScan", true, Vec::new())],
        )],
    };
    let error = grax::Error::ProfileFailed(StatementFailure::with_partial_plan(
        ErrorCode::TypeError,
        plan,
    ));
    assert_eq!(
        render_execution_diagnostic(&error, "PROFILE CREATE (:X {bad: y})"),
        "Create[0] rows=3 work=5 time=1.5ms\n  NodeScan[1] rows=3 work=5 time=1.5ms\n\
         error: statement failed: PROFILE execution failed: TypeError"
    );
}

/// Phase 6 Slice 6, sub-slice 6c, Story 4 (AC2): `Some(elapsed)` inserts a "PROFILE elapsed"
/// summary line between the tree and the typed error; `None` reproduces `render_execution_
/// diagnostic`'s own exact output byte-for-byte.
#[test]
fn partial_profile_with_elapsed_shows_the_summary_between_the_tree_and_the_error() {
    let plan = PublicPlanDocument {
        segments: vec![plan_node(
            0,
            "Create",
            true,
            vec![plan_node(1, "NodeScan", true, Vec::new())],
        )],
    };
    let error = grax::Error::ProfileFailed(StatementFailure::with_partial_plan(
        ErrorCode::TypeError,
        plan,
    ));
    assert_eq!(
        render_execution_diagnostic_timed(
            &error,
            "PROFILE CREATE (:X {bad: y})",
            Some(std::time::Duration::from_millis(3)),
        ),
        "Create[0] rows=3 work=5 time=1.5ms\n  NodeScan[1] rows=3 work=5 time=1.5ms\n\
         PROFILE elapsed: 3ms\n\
         error: statement failed: PROFILE execution failed: TypeError"
    );
}

#[test]
fn partial_profile_with_no_elapsed_shows_no_summary_line() {
    let plan = PublicPlanDocument {
        segments: vec![plan_node(
            0,
            "Create",
            true,
            vec![plan_node(1, "NodeScan", true, Vec::new())],
        )],
    };
    let error = grax::Error::ProfileFailed(StatementFailure::with_partial_plan(
        ErrorCode::TypeError,
        plan,
    ));
    assert_eq!(
        render_execution_diagnostic_timed(&error, "PROFILE CREATE (:X {bad: y})", None),
        render_execution_diagnostic(&error, "PROFILE CREATE (:X {bad: y})"),
    );
}

/// AC5's "a failure without a plan shows no fabricated tree": asserted as an exact one-line
/// equality, so a placeholder, an empty tree, or a stray blank line would all fail.
#[test]
fn profile_failure_without_a_partial_plan_renders_no_tree_at_all() {
    let error = grax::Error::ProfileFailed(StatementFailure::new(ErrorCode::TypeError));
    let rendered = render_execution_diagnostic(&error, "PROFILE RETURN 1");
    assert_eq!(
        rendered,
        "error: statement failed: PROFILE execution failed: TypeError"
    );
    assert!(
        !rendered.contains('\n'),
        "a plan-less profile failure must render exactly one line, got: {rendered:?}"
    );
}

/// The direct regression test for the `#[error("... {0:?}")]` defect this pass corrects: the error
/// line must carry only the typed code, never a `Debug` dump of the plan. Fails against the
/// pre-fix format string, which rendered the whole `StatementFailure` (plan included).
#[test]
fn profile_failure_message_never_embeds_the_plan_debug_dump() {
    let plan = PublicPlanDocument {
        segments: vec![PublicPlanNode {
            args: vec![PublicPlanArg {
                name: "marker".to_string(),
                value: "DISTINCTIVE_ARG_VALUE".to_string(),
            }],
            ..plan_node(0, "DistinctiveOperatorName", true, Vec::new())
        }],
    };
    let rendered = render_execution_diagnostic(
        &grax::Error::ProfileFailed(StatementFailure::with_partial_plan(
            ErrorCode::TypeError,
            plan,
        )),
        "PROFILE RETURN 1",
    );
    let error_line = rendered
        .lines()
        .next_back()
        .expect("the render always has at least one line");
    assert_eq!(
        error_line, "error: statement failed: PROFILE execution failed: TypeError",
        "the error line must carry only the typed code"
    );
    for leaked in [
        "PublicPlanNode",
        "PublicPlanDocument",
        "segments",
        "partial_plan",
        "DistinctiveOperatorName",
        "DISTINCTIVE_ARG_VALUE",
    ] {
        assert!(
            !error_line.contains(leaked),
            "the error line must not embed {leaked:?} from the plan's Debug: {error_line:?}"
        );
    }
    // The tree above it, by contrast, must genuinely carry the plan's own content.
    assert!(
        rendered.contains("DistinctiveOperatorName")
            && rendered.contains("marker=DISTINCTIVE_ARG_VALUE"),
        "the rendered tree must carry the plan's real content: {rendered:?}"
    );
}

/// AC5's "annotated" requirement, proven per node: a partial plan mixing a driven (profiled) node
/// with one that never ran distinguishes them individually, not document-wide.
#[test]
fn profiled_and_unprofiled_nodes_in_a_partial_plan_are_distinguished() {
    let plan = PublicPlanDocument {
        segments: vec![plan_node(
            0,
            "Driven",
            true,
            vec![plan_node(1, "NeverRan", false, Vec::new())],
        )],
    };
    let rendered = render_execution_diagnostic(
        &grax::Error::ProfileFailed(StatementFailure::with_partial_plan(
            ErrorCode::TypeError,
            plan,
        )),
        "PROFILE RETURN 1",
    );
    let driven = rendered
        .lines()
        .find(|l| l.contains("Driven["))
        .expect("Driven line present");
    let never_ran = rendered
        .lines()
        .find(|l| l.contains("NeverRan["))
        .expect("NeverRan line present");
    for marker in ["rows=", "work=", "time="] {
        assert!(driven.contains(marker), "{driven:?}");
        assert!(!never_ran.contains(marker), "{never_ran:?}");
    }
}

/// The new branch must be inert for every other error family -- both a spanless one and a
/// span-bearing one still render byte-for-byte what they rendered before this pass.
#[test]
fn every_other_error_family_renders_unchanged() {
    // Spanless: no tree, no extra line.
    let spanless = grax::Error::RollbackOnly;
    let rendered = render_execution_diagnostic(&spanless, "RETURN 1");
    assert!(
        !rendered.contains('\n'),
        "a spanless non-profile error must stay one line, got: {rendered:?}"
    );
    assert!(rendered.starts_with("error: statement failed: "));

    // Span-bearing: the located rendering is unchanged, and gains no tree.
    let located = grax::Error::Parse(ParseError::Lex(LexError::UnexpectedChar {
        ch: '@',
        span: Span::new(7, 8),
    }));
    assert_eq!(
        render_execution_diagnostic(&located, "RETURN @"),
        "error: statement failed: unexpected character '@' at 7..8\nRETURN @\n       ^"
    );

    // A DdlFailed carries a bare ErrorCode and can never carry a plan -- proven inert here too.
    let ddl = grax::Error::DdlFailed(ErrorCode::TypeError);
    let rendered = render_execution_diagnostic(&ddl, "CREATE INDEX ON :X(y)");
    assert!(
        !rendered.contains("rows="),
        "a DdlFailed must never render a tree, got: {rendered:?}"
    );
}
