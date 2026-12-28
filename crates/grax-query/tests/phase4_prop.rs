//! Phase 4 property/oracle gates. Slice 1: the lexer's fuzz-smoke criterion (the parser never panics
//! or hangs on arbitrary input) — verified here via `proptest` over arbitrary byte-derived strings,
//! since the authoring environment could not download `libfuzzer-sys`/`arbitrary` for a real
//! `cargo-fuzz` target (the same limitation
//! `crates/grax-storage/fuzz/fuzz_targets/orderkey.rs` documents). The actual
//! `fuzz_targets/parser` `cargo-fuzz` harness (unverified-but-present, same precedent) is deferred to
//! slice 19, once there is a full parser to fuzz end-to-end — a lexer-only libFuzzer target now would
//! just be replaced by that one, so it's not built twice.

use grax_query::{lex, parse, parse_statement, Expr, ExprKind, Token, TokenKind};
use proptest::prelude::*;

/// A span bug that doesn't panic (wrong offset, a span that goes backwards, a span past the end of
/// the source) would slip through a bare "doesn't panic" check — these invariants turn the smoke
/// test into a real regression net for the `Cursor` byte/char bookkeeping.
fn assert_span_invariants(src: &str, tokens: &[Token]) {
    assert!(
        !tokens.is_empty(),
        "a token stream must always end in Eof, never be empty"
    );
    let mut prev_end = 0usize;
    for tok in tokens {
        assert!(
            tok.span.start <= tok.span.end,
            "span goes backwards: {:?}",
            tok.span
        );
        assert!(
            tok.span.end <= src.len(),
            "span {:?} runs past the source ({} bytes)",
            tok.span,
            src.len()
        );
        assert!(
            tok.span.start >= prev_end,
            "span {:?} overlaps the previous token (prev ended at {prev_end})",
            tok.span
        );
        prev_end = tok.span.end;
    }
    let last = tokens.last().unwrap();
    assert_eq!(last.kind, TokenKind::Eof, "the last token must be Eof");
    assert_eq!(
        last.span.start, last.span.end,
        "Eof must span an empty range"
    );
    assert_eq!(
        last.span.end,
        src.len(),
        "Eof must sit at the end of the source"
    );
}

/// A parent's span must contain every child's span, recursively — a wrong-precedence bug (an
/// operator grabbing the wrong operand) tends to still produce *some* well-nested tree, but a
/// wrong-offset bug in a `Box::new(...)` swap or a bad `Span::new` argument order would show up here
/// as a child spilling outside its parent, which a bare "doesn't panic" check would miss.
fn assert_expr_span_invariants(src_len: usize, e: &Expr) {
    assert!(
        e.span.start <= e.span.end,
        "expr span goes backwards: {:?}",
        e.span
    );
    assert!(
        e.span.end <= src_len,
        "expr span {:?} runs past the source ({src_len} bytes)",
        e.span
    );
    let check_child = |c: &Expr| {
        assert!(
            c.span.start >= e.span.start && c.span.end <= e.span.end,
            "child span {:?} escapes parent span {:?}",
            c.span,
            e.span
        );
        assert_expr_span_invariants(src_len, c);
    };
    match &e.kind {
        ExprKind::Literal(_)
        | ExprKind::Parameter(_)
        | ExprKind::Variable(_)
        | ExprKind::Wildcard => {}
        ExprKind::PropertyAccess(base, _) => check_child(base),
        ExprKind::LabelTest(base, _) => check_child(base),
        ExprKind::ListLiteral(items) => items.iter().for_each(check_child),
        ExprKind::FunctionCall { args, .. } => args.iter().for_each(check_child),
        ExprKind::Unary { expr, .. } => check_child(expr),
        ExprKind::Binary { lhs, rhs, .. } => {
            check_child(lhs);
            check_child(rhs);
        }
        ExprKind::IsNull { expr, .. } => check_child(expr),
        ExprKind::InList { expr, list } => {
            check_child(expr);
            check_child(list);
        }
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => {
            operand.iter().for_each(|e| check_child(e));
            for (when, then) in branches {
                check_child(when);
                check_child(then);
            }
            otherwise.iter().for_each(|e| check_child(e));
        }
    }
}

proptest! {
    /// Arbitrary UTF-8-ish text (built from a small alphabet biased toward the lexer's own special
    /// characters, so proptest actually reaches string/param/number edge cases instead of mostly
    /// generating plain identifiers) never panics or hangs `lex`, and on success its spans obey the
    /// invariants above.
    #[test]
    fn lex_never_panics_on_arbitrary_input(
        s in prop::collection::vec(
            prop::sample::select(vec![
                'a', 'Z', '_', '0', '9', ' ', '\t', '\n', '(', ')', '[', ']', '{', '}',
                '\'', '"', '\\', '$', '.', ':', ';', ',', '=', '<', '>', '+', '-', '*', '/', '%',
                'é', '\u{0}',
            ]),
            0..64,
        ).prop_map(|cs| cs.into_iter().collect::<String>())
    ) {
        if let Ok(tokens) = lex(&s) {
            assert_span_invariants(&s, &tokens);
        }
    }

    /// Arbitrary raw Unicode scalar values (not just the biased alphabet above) also never panic,
    /// with the same span invariants on success.
    #[test]
    fn lex_never_panics_on_arbitrary_unicode(s in ".*") {
        if let Ok(tokens) = lex(&s) {
            assert_span_invariants(&s, &tokens);
        }
    }

    /// Slice 2's fuzz-smoke criterion: the parser never panics/hangs on arbitrary *lexically valid*
    /// token soup. Built from a vocabulary of whole tokens (not raw chars) — "a", "AND", "(", "1",
    /// "$p", … — joined with spaces, so proptest actually drives the Pratt loop's various branches
    /// (prefix ops, postfix ops, multi-token operators, function calls) instead of mostly bottoming
    /// out in lex errors the way character-soup would. On `Ok`, the resulting tree's spans must obey
    /// the nesting invariant above.
    #[test]
    fn parse_never_panics_on_arbitrary_token_soup(
        words in prop::collection::vec(
            prop::sample::select(vec![
                "a", "b", "n", "x", "y", "coalesce", "count", "labels", "foo",
                "1", "2", "0", "1.5", "'s'", "true", "false", "null", "$p",
                "(", ")", "[", "]", ",", ".", ":", ";",
                "+", "-", "*", "/", "%", "=", "<>", "<", "<=", ">", ">=",
                "AND", "OR", "NOT", "IS", "IN", "STARTS", "WITH", "ENDS", "CONTAINS",
                "CASE", "WHEN", "THEN", "ELSE", "END",
            ]),
            0..24,
        )
    ) {
        let src = words.join(" ");
        if let Ok(e) = parse(&src) {
            assert_expr_span_invariants(src.len(), &e);
        }
    }

    /// The token-soup generator above caps at 24 words, which structurally cannot reach
    /// `MAX_EXPR_DEPTH` (64) — so it could not have caught the stack-overflow-on-deep-nesting bug
    /// this depth guard fixes. This drives nesting depth directly (parens, brackets, and prefix `-`
    /// chains, on both sides of the cap, up to 600 -- well past it) and asserts the same thing every
    /// other proptest here does: never panics/hangs, `Ok` or a clean `Err` either way.
    #[test]
    fn parse_never_panics_on_deeply_nested_input(
        depth in 0usize..600,
        bracket in prop::sample::select(vec!['(', '[']),
        use_prefix_minus in proptest::bool::ANY,
    ) {
        let (open, close) = if bracket == '(' { ("(", ")") } else { ("[", "]") };
        let prefix = if use_prefix_minus { "-".repeat(depth) } else { String::new() };
        let src = format!("{prefix}{}1{}", open.repeat(depth), close.repeat(depth));
        let _ = parse(&src);
    }

    /// Slice 3's fuzz-smoke criterion, same shape as slice 2's `parse_never_panics_on_arbitrary_token_soup`
    /// but over a vocabulary widened with statement-level tokens (MATCH/WHERE/RETURN, node/rel
    /// pattern punctuation, arrows, var-length syntax) so it actually drives `parse_statement`'s new
    /// code paths instead of only ever failing at the first token. Widened again in slice 5 with the
    /// write-clause keywords (SET/REMOVE/DELETE/DETACH), so this also drives `parse_write_clauses`
    /// and the CREATE-INDEX-vs-CREATE-write-clause lookahead. Widened again for ADR-069's
    /// whole-property SET forms (`+=`, and reusing the `{`/`}`/`null` already present here).
    #[test]
    fn parse_statement_never_panics_on_arbitrary_token_soup(
        words in prop::collection::vec(
            prop::sample::select(vec![
                "MATCH", "WHERE", "RETURN", "WITH", "AS", "DISTINCT", "ORDER", "BY", "ASC", "DESC",
                "SKIP", "LIMIT", "MERGE", "UNWIND", "CALL", "OPTIONAL",
                "EXPLAIN", "PROFILE", "CREATE", "DROP", "INDEX", "ON",
                "SET", "REMOVE", "DELETE", "DETACH",
                "a", "b", "r", "R", "Label", "n", "x", "1", "2", "'s'", "$p", "true", "null",
                "(", ")", "[", "]", "{", "}", ",", ".", ":", ";", "*", "-", "<", ">", "=", "+=",
                "AND", "OR", "NOT", "IN", "CASE", "WHEN", "THEN", "ELSE", "END",
            ]),
            0..30,
        )
    ) {
        let src = words.join(" ");
        let _ = parse_statement(&src);
    }
}
