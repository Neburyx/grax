//! Phase 4 golden-snapshot gates (`insta`). Slice 1: lexer token-stream goldens + malformed-input
//! error goldens. Slice 2 adds the expression-parser
//! goldens; slice 3 adds MATCH/WHERE/RETURN statement
//! goldens below. Later slices add plan/`EXPLAIN` snapshots
//! to this same file rather than new ones, keeping one
//! snapshot file per kind of golden.

use grax_query::{lex, parse, parse_statement, ParseError};

#[test]
fn lex_match_where_return_clause() {
    let tokens =
        lex("MATCH (a:Person {name: $n})-[:KNOWS]->(b) WHERE a.age >= 21 RETURN a, b.name AS n")
            .unwrap();
    insta::assert_debug_snapshot!(tokens);
}

#[test]
fn lex_every_literal_form() {
    let tokens = lex(r#"1 -1 1.5 1.5e10 1.5E-3 0 'single \'quoted\' \\ \n \t' "double \"quoted\"" true false null $param"#).unwrap();
    insta::assert_debug_snapshot!(tokens);
}

#[test]
fn lex_every_operator_and_punctuation() {
    let tokens = lex("( ) [ ] { } , . .. : ; = <> < <= > >= + - * / % += <-[]-> -[]-").unwrap();
    insta::assert_debug_snapshot!(tokens);
}

#[test]
fn lex_every_keyword_case_insensitively() {
    let tokens = lex(
        "match Match MATCH where return as distinct order by asc desc skip limit with \
         create set remove delete detach index on drop explain profile \
         and or not is in starts ends contains merge unwind call optional",
    )
    .unwrap();
    insta::assert_debug_snapshot!(tokens);
}

#[test]
fn lex_var_length_range_syntax() {
    // The `1..5` case is the one deliberately disambiguated from a float in the lexer.
    let tokens = lex("[:R*1..5]").unwrap();
    insta::assert_debug_snapshot!(tokens);
}

#[test]
fn lex_identifier_case_is_preserved_but_keywords_are_not() {
    let tokens = lex("MyVar myVar MY_VAR _leading").unwrap();
    insta::assert_debug_snapshot!(tokens);
}

#[test]
fn lex_multi_byte_utf8_in_string_content() {
    // Identifiers are ASCII-only, but string-literal *content* is unrestricted UTF-8 -- this is
    // exactly where a byte-vs-char span bug would hide, so it gets its own pinned snapshot rather
    // than only appearing in the never-panics proptest alphabet.
    let tokens = lex("RETURN 'café ☃ 日本語'").unwrap();
    insta::assert_debug_snapshot!(tokens);
}

// --- malformed input: error snapshots (never panic) ---

#[test]
fn err_unterminated_string() {
    let err = lex("'unterminated").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_invalid_escape() {
    let err = lex(r"'bad \q escape'").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_invalid_escape_multi_byte() {
    // The escaped char itself is multi-byte -- checks the error span's byte-offset arithmetic
    // isn't just correct for ASCII.
    let err = lex("'bad \\é escape'").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_unexpected_char() {
    let err = lex("MATCH (a) WHERE a.x # 1").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_unterminated_param() {
    let err = lex("RETURN $").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_param_cannot_start_with_digit() {
    let err = lex("RETURN $1").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_integer_literal_overflows_i64() {
    // i64::MAX + 1 -- a clear error, not a silent promotion to float.
    let err = lex("99999999999999999999").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// ============================================================================================
// Slice 2: the expression parser -- golden ASTs (precedence is the thing most worth pinning; a
// silent precedence regression produces a *different, still-valid* tree, which only a snapshot
// catches -- a bare "doesn't panic" check would not).
// ============================================================================================

#[test]
fn expr_every_literal_form() {
    let e = parse("1").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_property_access_chain() {
    let e = parse("a.b.c").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_label_test_single_and_chained() {
    let e = parse("a:Person").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("a:Person:Employee").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_postfix_binds_tighter_than_unary_minus() {
    // -a.b must be -(a.b), not (-a).b.
    let e = parse("-a.b").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_arithmetic_precedence() {
    let e = parse("2 + 3 * 4").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_parens_override_precedence() {
    let e = parse("(2 + 3) * 4").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_unary_minus_binds_tighter_than_multiplication() {
    // -2 * 3 must be (-2) * 3, not -(2 * 3).
    let e = parse("-2 * 3").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_double_unary_minus() {
    let e = parse("- -1").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_and_binds_tighter_than_or() {
    let e = parse("a AND b OR c").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("a OR b AND c").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_not_binds_tighter_than_and_but_looser_than_comparison() {
    // NOT a AND b -> (NOT a) AND b
    let e = parse("NOT a AND b").unwrap();
    insta::assert_debug_snapshot!(e);
    // NOT a = b -> NOT (a = b)
    let e = parse("NOT a = b").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_not_in_composes_without_a_dedicated_token() {
    let e = parse("NOT a IN b").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_is_null_and_is_not_null() {
    let e = parse("a IS NULL").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("a IS NOT NULL").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_string_predicate_operators() {
    let e = parse("a STARTS WITH 'pre'").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("a ENDS WITH 'post'").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("a CONTAINS 'mid'").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_string_concat_reuses_plus() {
    let e = parse("'a' + 'b'").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_function_calls() {
    let e = parse("coalesce(a, b.c, $p)").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("count(*)").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("labels(n)").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("foo()").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_list_literal() {
    let e = parse("[1, 2, 3]").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("[]").unwrap();
    insta::assert_debug_snapshot!(e);
    let e = parse("[x, y + 1, $p]").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_in_with_list_literal() {
    let e = parse("x IN [1, 2, 3]").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_kitchen_sink() {
    let e =
        parse("NOT a.age >= 21 AND (b.name STARTS WITH 'A' OR b.id IN [1,2,3]) AND c IS NOT NULL")
            .unwrap();
    insta::assert_debug_snapshot!(e);
}

// --- malformed expressions: error snapshots (never panic) ---

#[test]
fn err_expr_missing_closing_paren() {
    let err = parse("(1 + 2").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_unexpected_eof() {
    let err = parse("1 +").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_empty_input() {
    let err = parse("").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_starts_without_with() {
    let err = parse("a STARTS 'x'").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_is_without_null() {
    let err = parse("a IS b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_trailing_garbage() {
    let err = parse("1 + 2 3").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_wildcard_cannot_mix_with_other_args() {
    let err = parse("count(*, x)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_propagates_lex_errors() {
    let err = parse("'unterminated").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// --- regression coverage for two crash bugs an independent review found and I fixed ---

#[test]
fn err_expr_deep_nesting_is_a_clean_error_not_a_stack_overflow() {
    // Comfortably over MAX_EXPR_DEPTH (64); before the depth guard this aborted the process
    // (SIGABRT via stack overflow), which is not even a catchable panic. 64 was chosen
    // empirically, not just theoretically: detecting "too deep" still requires physically
    // recursing to the cap first (the frames below it are still live on the stack when the check
    // fires), and a first attempt at 256 *still* overflowed a debug-build test thread's stack --
    // so this value is validated against this codebase's actual per-frame cost, not guessed.
    let src = "(".repeat(80);
    let err = parse(&src).unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_extreme_nesting_is_still_a_clean_error() {
    // The original adversarial repro that motivated the fix (a query source built from 200,000
    // repeated opens) -- proving the cap holds far beyond the proptest's 0..600 sweep, not just
    // near the boundary.
    let src = "(".repeat(200_000);
    let err = parse(&src).unwrap_err();
    assert!(matches!(err, grax_query::ParseError::NestingTooDeep { .. }));
}

#[test]
fn expr_nesting_just_under_the_cap_still_parses() {
    // The depth guard must not be so tight it rejects realistic (if unusually nested) input.
    let src = format!("{}1{}", "(".repeat(50), ")".repeat(50));
    assert!(parse(&src).is_ok());
}

#[test]
fn err_expr_parse_expr_rejects_empty_slice_cleanly() {
    // `parse_expr` is public and accepts a caller-supplied slice -- before the fix, an empty one
    // indexed out of bounds and panicked instead of returning this Err.
    let err = grax_query::parse_expr(&[]).unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// --- additional coverage for cases that already worked but weren't pinned ---

#[test]
fn expr_nested_list_literal() {
    let e = parse("[[1, 2], [3]]").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn expr_property_access_on_a_function_call_result() {
    let e = parse("foo().bar").unwrap();
    insta::assert_debug_snapshot!(e);
}

#[test]
fn err_expr_label_test_requires_an_identifier() {
    let err = parse("a:1").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_expr_list_literal_rejects_trailing_comma() {
    let err = parse("[1, 2,]").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// ============================================================================================
// Slice 3: MATCH/WHERE/RETURN statement parsing -- golden ASTs.
// ============================================================================================

#[test]
fn stmt_minimal_match_return() {
    let s = parse_statement("MATCH (a) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_node_pattern_varieties() {
    let s = parse_statement("MATCH (a:Person {name: $n}) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (:Label) RETURN 1").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH () RETURN 1").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a:A:B) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_relationship_directions() {
    let s = parse_statement("MATCH (a)-[:R]->(b) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a)<-[:R]-(b) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a)-[:R]-(b) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_relationship_variable_and_props() {
    let s = parse_statement("MATCH (a)-[r:R {k: 1}]->(b) RETURN r").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_var_length_forms() {
    let s = parse_statement("MATCH (a)-[:R*]->(b) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a)-[:R*3]->(b) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a)-[:R*1..3]->(b) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a)-[:R*..3]->(b) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a)-[:R*1..]->(b) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_cycle_and_self_loop() {
    let s = parse_statement("MATCH (a)-[:R]->(b)-[:R]->(a) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a)-[:R]->(a) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_chained_pattern() {
    let s = parse_statement("MATCH (a)-[:R1]->(b)-[:R2]->(c) RETURN a, b, c").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_comma_separated_patterns_in_one_match() {
    // Valid syntax -- disjointness is a binder check (slice 6), not a parse-time one.
    let s = parse_statement("MATCH (a), (b) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_multiple_match_clauses() {
    let s = parse_statement("MATCH (a) MATCH (b) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_where_clause() {
    let s = parse_statement("MATCH (a) WHERE a.age > 21 RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_where_per_match_clause() {
    let s = parse_statement("MATCH (a) WHERE a.x > 1 MATCH (b) WHERE b.y < 2 RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_return_distinct_and_alias() {
    let s = parse_statement("MATCH (a) RETURN DISTINCT a.name AS n").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_return_order_by_asc_desc_default() {
    let s = parse_statement("MATCH (a) RETURN a ORDER BY a.name").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a) RETURN a ORDER BY a.name ASC").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a) RETURN a ORDER BY a.name DESC").unwrap();
    insta::assert_debug_snapshot!(s);
    let s = parse_statement("MATCH (a) RETURN a ORDER BY a.age, a.name DESC").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_return_skip_limit() {
    let s = parse_statement("MATCH (a) RETURN a SKIP 5 LIMIT 10").unwrap();
    insta::assert_debug_snapshot!(s);
    // SKIP/LIMIT accept a general expression (e.g. a parameter), not just a literal.
    let s = parse_statement("MATCH (a) RETURN a SKIP $s LIMIT $l").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_return_everything_combined() {
    let s = parse_statement(
        "MATCH (a)-[:R]->(b) WHERE a.age > 21 RETURN DISTINCT a.name AS n, b ORDER BY n DESC SKIP 1 LIMIT 10",
    )
    .unwrap();
    insta::assert_debug_snapshot!(s);
}

// --- malformed statements: error snapshots (never panic) ---

#[test]
fn err_stmt_merge_rejected() {
    let err = parse_statement("MERGE (a) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

/// Core-P6B sub-slice 4a Story 1: a leading `UNWIND` is now real syntax — ADR-082's first reserved
/// position parses into a genuine `UnwindClause` on `Query::unwind`, with exact spans on the
/// clause, its source expression, and its introduced name under `cap.a4.unwind.subset`. This is a
/// parser-only proof.
#[test]
fn stmt_leading_unwind_parses_into_unwind_clause() {
    let s = parse_statement("UNWIND [1,2,3] AS x RETURN x").unwrap();
    let query = match &s.statement {
        grax_query::Statement::Query(q) => q,
        other => panic!("expected Statement::Query, got {other:?}"),
    };
    let unwind = query.unwind.as_ref().expect("leading UNWIND must parse");
    assert_eq!(unwind.name, "x");
    assert_eq!(unwind.span, grax_query::Span::new(0, 19));
    assert_eq!(unwind.name_span, grax_query::Span::new(18, 19));
    assert_eq!(unwind.source.span, grax_query::Span::new(7, 14));
    insta::assert_debug_snapshot!(s);
}

/// Core-P6B sub-slice 4a Story 1: `UNWIND` immediately after a `WITH` boundary — ADR-082's second
/// reserved position — likewise now parses into a real `UnwindClause`, this time on the *final*
/// part's `Query::unwind` (the segment before it has no opening `UNWIND` of its own), as identified
/// by `cap.a4.unwind.subset`.
#[test]
fn stmt_post_with_unwind_parses_into_unwind_clause() {
    let s = parse_statement("MATCH (a) WITH a UNWIND [1,2] AS x RETURN x").unwrap();
    let query = match &s.statement {
        grax_query::Statement::Query(q) => q,
        other => panic!("expected Statement::Query, got {other:?}"),
    };
    assert_eq!(query.segments.len(), 1);
    assert!(
        query.segments[0].unwind.is_none(),
        "the leading segment itself has no opening UNWIND"
    );
    let unwind = query
        .unwind
        .as_ref()
        .expect("post-WITH UNWIND must parse onto the final part");
    assert_eq!(unwind.name, "x");
    assert_eq!(unwind.span, grax_query::Span::new(17, 34));
    assert_eq!(unwind.name_span, grax_query::Span::new(33, 34));
    assert_eq!(unwind.source.span, grax_query::Span::new(24, 29));
    insta::assert_debug_snapshot!(s);
}

/// Malformed `UNWIND` syntax falls through to the ordinary expression/`AS`/identifier parser
/// contracts, not a bespoke `UNWIND`-specific error — a malformed source expression (here, a list
/// literal with a dangling trailing comma) surfaces the same `UnexpectedToken` the ordinary list
/// literal parser produces for any other expression position, and is never `UnsupportedClause`
/// under `cap.a4.unwind.subset`.
#[test]
fn err_stmt_unwind_malformed_source_expr() {
    let err = parse_statement("UNWIND [1,] AS x RETURN x").unwrap_err();
    assert!(
        !matches!(err, grax_query::ParseError::UnsupportedClause { .. }),
        "a malformed UNWIND source expression must not be reported as UnsupportedClause, got \
         {err:?}"
    );
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

/// A missing `AS name` surfaces the same `UnexpectedToken` any other clause expecting `AS` would.
#[test]
fn err_stmt_unwind_missing_as_name() {
    let err = parse_statement("UNWIND $x RETURN $x").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

/// A missing name after `AS` surfaces the ordinary identifier-parser error.
#[test]
fn err_stmt_unwind_missing_name_after_as() {
    let err = parse_statement("UNWIND $x AS RETURN x").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

/// `UNWIND` appearing after a `MATCH` already consumed in the same segment is **not** one of
/// ADR-082's two reserved positions (leading, or immediately after `WITH`). It must not be
/// classified as `ParseError::UnsupportedClause` — that would misreport a structurally wrong
/// position as "recognized, not yet implemented." It falls through to whatever ordinary structural
/// grammar error the rest of the parser naturally produces once `UNWIND` stops being intercepted
/// under `cap.a4.unwind.subset`.
#[test]
fn err_stmt_unwind_after_match_in_same_segment_not_reserved() {
    let err = parse_statement("MATCH (a) UNWIND [1,2] AS x RETURN x").unwrap_err();
    assert!(
        !matches!(err, grax_query::ParseError::UnsupportedClause { .. }),
        "UNWIND after an already-consumed MATCH in the same segment is not a reserved position \
         and must not be reported as UnsupportedClause, got {err:?}"
    );
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

/// `UNWIND` appearing after a write clause in the same segment is likewise never a reserved
/// position (reaching this point in the grammar means the segment's `MATCH`-reading phase has
/// already ended), so it must not be classified as `ParseError::UnsupportedClause` either under
/// `cap.a4.unwind.subset`.
#[test]
fn err_stmt_unwind_after_write_clause_not_reserved() {
    let err = parse_statement("CREATE (a) UNWIND [1,2] AS x RETURN x").unwrap_err();
    assert!(
        !matches!(err, grax_query::ParseError::UnsupportedClause { .. }),
        "UNWIND after a write clause in the same segment is not a reserved position and must not \
         be reported as UnsupportedClause, got {err:?}"
    );
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_call_rejected() {
    let err = parse_statement("CALL foo() RETURN 1").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_optional_match_rejected() {
    let err = parse_statement("OPTIONAL MATCH (a) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn stmt_bare_return_needs_no_match() {
    // Slice 4 deliberately lifts slice 3's "at least one MATCH" restriction (see Query's doc) --
    // a match-free query (just a literal/parameter projection) is valid Cypher and now parses.
    let s = parse_statement("RETURN 1").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn err_stmt_missing_return() {
    let err = parse_statement("MATCH (a)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_unclosed_node_pattern() {
    let err = parse_statement("MATCH (a RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_unclosed_rel_pattern() {
    let err = parse_statement("MATCH (a)-[:R->(b) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_contradictory_relationship_direction() {
    let err = parse_statement("MATCH (a)<-[:R]->(b) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_node_pattern_label_requires_identifier() {
    let err = parse_statement("MATCH (a:1) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// --- additional coverage for cases that already worked but weren't pinned (independent review) ---

#[test]
fn err_stmt_deep_nesting_through_a_property_map_value_is_a_clean_error() {
    // The depth guard is shared with the expression parser, but nothing exercised it through a
    // *statement* path (a property-map value) until now -- confirms it's inherited correctly
    // rather than reset or bypassed on this new route into parse_expr_bp.
    let src = format!("MATCH (a {{k: {}}}) RETURN a", "(".repeat(80));
    let err = parse_statement(&src).unwrap_err();
    assert!(matches!(err, grax_query::ParseError::NestingTooDeep { .. }));
}

#[test]
fn err_stmt_return_with_no_items_is_a_clean_error() {
    let err = parse_statement("MATCH (a) RETURN").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn stmt_anonymous_relationship() {
    let s = parse_statement("MATCH (a)-[]-(b) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_var_length_relationship_with_variable_and_props() {
    let s = parse_statement("MATCH (a)-[r:R*1..3 {k: 1}]-(b) RETURN r").unwrap();
    insta::assert_debug_snapshot!(s);
}

// ============================================================================================
// Slice 4: WITH chaining, EXPLAIN/PROFILE prefix, CREATE/DROP INDEX -- golden ASTs.
// ============================================================================================

#[test]
fn stmt_with_basic() {
    let s = parse_statement("MATCH (a) WITH a RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_with_alias() {
    let s = parse_statement("MATCH (a) WITH a.name AS n RETURN n").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_with_where() {
    let s = parse_statement("MATCH (a) WITH a WHERE a.age > 21 RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_with_order_by_skip_limit_and_where() {
    let s = parse_statement(
        "MATCH (a) WITH a ORDER BY a.name SKIP 1 LIMIT 5 WHERE a.age > 21 RETURN a",
    )
    .unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_with_distinct() {
    let s = parse_statement("MATCH (a) WITH DISTINCT a RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_multiple_with_segments_expand_a_carried_variable() {
    // A representative case: a carried variable expands into a fresh pattern in the next
    // segment. Whether `b` is *actually* connected to the carried `a` is a binder question
    // (ADR-066, slice 6) -- this slice only needs the syntax to assemble into one Segment plus the
    // final part.
    let s = parse_statement("MATCH (a) WITH a MATCH (a)-[:R]->(b) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_with_starting_a_query_with_no_preceding_match() {
    let s = parse_statement("WITH 1 AS x RETURN x").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_ordered_collect_via_with_order_by() {
    // The deterministic-collect motivating case for WITH's ORDER BY.
    let s = parse_statement("WITH 1 AS x ORDER BY x RETURN collect(x)").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_explain_prefix() {
    let s = parse_statement("EXPLAIN MATCH (a) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_profile_prefix() {
    let s = parse_statement("PROFILE MATCH (a) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_create_index() {
    let s = parse_statement("CREATE INDEX ON :Person(name)").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_drop_index() {
    let s = parse_statement("DROP INDEX ON :Person(name)").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_explain_wraps_ddl() {
    // The modifier is orthogonal to the statement kind -- it wraps CREATE/DROP INDEX exactly as
    // uniformly as it wraps a Query, with no special-casing needed in the parser.
    let s = parse_statement("EXPLAIN CREATE INDEX ON :Person(name)").unwrap();
    insta::assert_debug_snapshot!(s);
}

// --- malformed slice-4 syntax: error snapshots (never panic) ---

#[test]
fn err_stmt_double_modifier_rejected() {
    // Only one leading EXPLAIN/PROFILE is valid syntax; a second one falls through to the
    // ordinary statement grammar and fails there, cleanly.
    let err = parse_statement("EXPLAIN PROFILE MATCH (a) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_create_index_requires_colon() {
    let err = parse_statement("CREATE INDEX ON Person(name)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_with_requires_at_least_one_item() {
    let err = parse_statement("MATCH (a) WITH RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_with_star_rejected() {
    // WITH has no `*` shorthand any more than RETURN does -- not in the locked v1 scope.
    let err = parse_statement("MATCH (a) WITH * RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn stmt_with_skip_limit_accepts_a_parameter() {
    // Mirrors RETURN's own SKIP/LIMIT-with-parameter coverage (stmt_return_skip_limit) through
    // the shared parse_projection_body helper.
    let s = parse_statement("MATCH (a) WITH a SKIP $s LIMIT $l RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

// ============================================================================================
// Slice 5: write-clause parsing (CREATE/SET/REMOVE/DELETE/DETACH DELETE) -- golden ASTs.
// ============================================================================================

#[test]
fn stmt_create_then_return() {
    // CREATE <pattern> is a write clause, not the "not yet supported" placeholder slice 4 left
    // here (see git history for that version of this test). The two-token lookahead in
    // `parse_statement_body` must route this to `Statement::Query` (a write-only-then-RETURN
    // part), not attempt `CREATE INDEX` DDL parsing.
    let s = parse_statement("CREATE (a) RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_create_write_only_no_return() {
    // A part with at least one write clause needs no RETURN at all -- a bare write statement.
    let s = parse_statement("CREATE (n:Person {name: 'Ann'})").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_create_pattern_with_relationship() {
    let s = parse_statement("CREATE (a:Person)-[:KNOWS]->(b:Person)").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_create_multiple_comma_separated_patterns() {
    let s = parse_statement("CREATE (a:Person), (b:Company)").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_match_then_create_reusing_a_bound_variable() {
    let s = parse_statement("MATCH (a) CREATE (a)-[:R]->(b:Company) RETURN b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_property() {
    let s = parse_statement("MATCH (a) SET a.age = 30 RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_multiple_properties() {
    let s = parse_statement("MATCH (a) SET a.age = 30, a.name = 'Bob' RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_single_label() {
    let s = parse_statement("MATCH (a) SET a:Admin RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_multiple_labels_on_one_item() {
    let s = parse_statement("MATCH (a) SET a:Admin:Verified RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_mixed_property_and_label_items() {
    let s = parse_statement("MATCH (a) SET a.age = 30, a:Admin RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_replace_properties() {
    // ADR-069's whole-property replace form: `null` in the map removes that key, and any key the
    // map omits is removed too (a full replace) -- semantics belong to slice 15's executor; this
    // only pins the syntax.
    let s = parse_statement("MATCH (a) SET a = {name: 'Bob', age: null} RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_merge_properties() {
    // ADR-069's whole-property merge form: keys the map omits are left untouched.
    let s = parse_statement("MATCH (a) SET a += {age: null} RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_set_repeated_same_kind_in_one_part() {
    // The mixed-kind test above covers CREATE/SET/REMOVE interleaved; this covers the same kind
    // looping twice in a row, which is a distinct path through parse_write_clauses' match arms.
    let s = parse_statement("MATCH (a) SET a.x = 1 SET a.y = 2 RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_remove_property() {
    let s = parse_statement("MATCH (a) REMOVE a.age RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_remove_label() {
    let s = parse_statement("MATCH (a) REMOVE a:Admin RETURN a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_delete_single() {
    let s = parse_statement("MATCH (a) DELETE a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_delete_multiple() {
    let s = parse_statement("MATCH (a)-[r]->(b) DELETE r, a, b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_detach_delete() {
    let s = parse_statement("MATCH (a) DETACH DELETE a").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_write_clause_inside_a_with_segment() {
    // The write clause lands in the non-terminal Segment's own `writes`, not the final part's --
    // confirms `parse_query`'s per-iteration `parse_match_clauses`/`parse_write_clauses` pair runs
    // before checking for `WITH`, exactly like it does for the final part.
    let s = parse_statement("MATCH (a) SET a.x = 1 WITH a MATCH (a)-[:R]->(b) RETURN b").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_multiple_write_clause_kinds_in_one_part_any_order() {
    // SET, REMOVE, and CREATE mixed in one part, in this exact order -- openCypher's
    // `UpdatingClause*` allows any mix/order/count, not just one kind repeated.
    let s =
        parse_statement("MATCH (a) SET a.x = 1 REMOVE a.y CREATE (a)-[:R]->(b:Company) RETURN b")
            .unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_explain_wraps_create() {
    let s = parse_statement("EXPLAIN CREATE (a:Person)").unwrap();
    insta::assert_debug_snapshot!(s);
}

#[test]
fn stmt_profile_wraps_detach_delete() {
    let s = parse_statement("PROFILE MATCH (a) DETACH DELETE a").unwrap();
    insta::assert_debug_snapshot!(s);
}

// --- malformed slice-5 syntax: error snapshots (never panic) ---

#[test]
fn err_stmt_match_after_write_without_with() {
    // Going back to a reading clause after an updating clause in the same part needs a WITH
    // boundary -- openCypher's ReadingClause*/UpdatingClause* ordering, not a "rejected in v1"
    // keyword, so this is ParseError::ReadAfterWrite, not UnsupportedClause.
    let err = parse_statement("CREATE (a) MATCH (b) RETURN b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_merge_after_write_is_still_rejected() {
    // MERGE is itself an updating clause in real Cypher, so it can appear right after another
    // write clause rather than only at a MATCH-starting position -- parse_write_clauses must catch
    // it too, not just parse_match_clauses.
    let err = parse_statement("CREATE (a) MERGE (b) RETURN b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_set_target_needs_a_valid_suffix() {
    // Renamed from err_stmt_set_target_needs_dot_or_colon now that SET has four valid suffixes
    // (., :, =, +=), not two -- see git history for the prior version of this test/message.
    let err = parse_statement("MATCH (a) SET a RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_remove_target_needs_dot_or_colon() {
    let err = parse_statement("MATCH (a) REMOVE a RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_detach_without_delete_keyword() {
    let err = parse_statement("MATCH (a) DETACH RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_no_return_and_no_write_clause() {
    // A part with zero write clauses still requires RETURN -- the omission only applies once
    // there is at least one write clause to let the part end without a projection. The existing
    // stmt_create_index test already covers the CREATE INDEX vs. CREATE-write-clause lookahead not
    // regressing.
    let err = parse_statement("MATCH (a)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// --- zero-item write clauses: each requires at least one item/pattern, same as RETURN/WITH ---

#[test]
fn err_stmt_create_requires_at_least_one_pattern() {
    let err = parse_statement("CREATE RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_set_requires_at_least_one_item() {
    let err = parse_statement("MATCH (a) SET RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_remove_requires_at_least_one_item() {
    let err = parse_statement("MATCH (a) REMOVE RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_delete_requires_at_least_one_item() {
    let err = parse_statement("MATCH (a) DELETE RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn err_stmt_set_trailing_comma_is_a_clean_error() {
    let err = parse_statement("MATCH (a) SET a.x = 1, RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn expr_case_both_forms() {
    let e = parse("case n.a WHEN 1 THEN 'one' when 2 then CASE WHEN n.b THEN 3 END Else $p end.k")
        .unwrap();
    insta::assert_debug_snapshot!(e);
}

/// `case` opens a `CASE` only before what can start an expression and cannot follow one, or `(`
/// or `[`; the other words are names wherever an expression starts.
#[test]
fn the_words_of_a_case_are_not_reserved() {
    let cases = [
        "CASE (-1) WHEN 1 THEN 2 END",
        "CASE [1] WHEN x THEN 2 END",
        "CASE 'a' WHEN x THEN 2 END",
        "CASE NOT x WHEN true THEN 2 END",
        "CASE end WHEN then THEN end ELSE else END",
        "CASE (when) WHEN (case) THEN (case) END",
        "CASE CASE WHEN x THEN y END WHEN 1 THEN 2 END",
    ];
    for src in cases {
        assert!(
            format!("{:?}", parse(src).unwrap()).contains("Case {"),
            "{src}"
        );
    }
    let names = [
        "case",
        "case - 1",
        "case -1",
        "case.x",
        "case:L",
        "case * 2",
        "case IN l",
        "case IS NULL",
        "case CONTAINS 'a'",
        "case STARTS WITH 'a'",
        "coalesce(case, when, then, else, end)",
        "n.case + n.when + n.then + n.else + n.end",
    ];
    for src in names {
        assert!(
            !format!("{:?}", parse(src).unwrap()).contains("Case {"),
            "{src}"
        );
    }
    parse_statement("MATCH (case:case)-[when:then]->(else:end) RETURN case.x AS end ORDER BY end")
        .unwrap();
    parse_statement("MATCH (case) RETURN case ORDER BY case DESC").unwrap();
}

#[test]
fn err_broken_case_says_what_it_expects() {
    // The source, what is expected, and the text the error stands on (empty at the end).
    let table = [
        ("CASE x END", "WHEN", "END"),
        ("CASE x ELSE 1 END", "WHEN", "ELSE"),
        ("case (1)", "WHEN", ""),
        ("CASE WHEN x END", "THEN", "END"),
        ("CASE WHEN x, y THEN 1 END", "THEN", ","),
        ("CASE x WHEN 1, 2 THEN 1 END", "THEN", ","),
        ("CASE WHEN x THEN 1", "WHEN, ELSE or END", ""),
        ("CASE WHEN x THEN 1 ELSE 2", "END", ""),
        ("CASE x ELSE 2 WHEN 1 THEN 1 END", "WHEN", "ELSE"),
        ("CASE WHEN x THEN 1 ELSE 2 ELSE 3 END", "END", "ELSE"),
        ("CASE WHEN x THEN 1 ELSE 2 WHEN y THEN 3 END", "END", "WHEN"),
        ("CASE x WHEN > 5 THEN 1 END", "an expression", ">"),
    ];
    for (src, expected, at) in table {
        let Err(ParseError::UnexpectedToken {
            expected: said,
            span,
            ..
        }) = parse(src)
        else {
            panic!("{src}: {:?}", parse(src));
        };
        assert_eq!(
            (said.as_str(), &src[span.start..span.end]),
            (expected, at),
            "{src}"
        );
        assert!(!at.is_empty() || span.start == src.len(), "{src}: {span}");
    }
}
