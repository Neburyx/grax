//! External integration coverage for `render_success_diagnostic` (Core-P6B Slice 2, sub-slice 2b,
//! Story 5) — proves the exact authority rendering, Unicode-scalar-counted caret
//! indentation/width, the minimum-one-caret zero-width span, and graceful degradation to the
//! spanless fallback for a reversed, out-of-range, UTF-8-boundary-splitting, or cross-line span —
//! never a panic. `grax_core::Diagnostic::new` is a public constructor over an arbitrary span, so
//! every edge case is reached directly rather than by hunting for a real statement that happens to
//! trigger it.

#![forbid(unsafe_code)]

use grax_core::{Diagnostic, DiagnosticIdentity, DiagnosticSpan};

use grax_cli::render_success_diagnostic;

const MESSAGE: &str = "`CREATE` creates a fresh node here; labels and properties do not match an \
                        existing node. Bind the node with `MATCH` to reuse it; `MERGE` takes the \
                        `UnsupportedClause` error path.";

fn diagnostic(start: usize, end: usize) -> Diagnostic {
    Diagnostic::new(
        DiagnosticIdentity::UnboundCreateNode,
        DiagnosticSpan::new(start, end),
    )
}

#[test]
fn renders_the_authority_statement_exactly() {
    let authority = "MATCH (a:Person {key:1}) CREATE (a)-[:KNOWS]->(b:Person {key:2})";
    assert_eq!(&authority[46..64], "(b:Person {key:2})");
    let rendered = render_success_diagnostic(&diagnostic(46, 64), authority);
    assert_eq!(
        rendered,
        format!(
            "warning[unbound-create-node]: {MESSAGE}\n\
             {authority}\n\
             {indent}{carets}",
            indent = " ".repeat(46),
            carets = "^".repeat(18),
        )
    );
}

#[test]
fn uses_unicode_scalar_counts_for_caret_indentation_and_width() {
    // `labelé (` is a multi-byte scalar (`é`) BEFORE the span, proving the *indentation* is
    // scalar-counted, not byte-counted: its 9 UTF-8 bytes are only 8 scalar values, so a
    // byte-counted implementation would place the caret one column too far right. `é🙂` INSIDE
    // the span is two scalar values spanning six UTF-8 bytes, proving the caret *width* is also
    // scalar-counted -- a byte-counted implementation would produce six carets instead of two.
    let source = "labelé (é🙂)";
    let prefix = "labelé (";
    assert_eq!(prefix.len(), 9, "prefix must be 9 UTF-8 bytes");
    assert_eq!(prefix.chars().count(), 8, "prefix must be 8 scalar values");
    let span_start = prefix.len();
    let span_end = span_start + "é🙂".len();
    let rendered = render_success_diagnostic(&diagnostic(span_start, span_end), source);
    assert_eq!(
        rendered,
        format!("warning[unbound-create-node]: {MESSAGE}\n{source}\n        ^^")
    );
}

#[test]
fn zero_width_span_places_one_caret() {
    let source = "CREATE (n:Marker)";
    let rendered = render_success_diagnostic(&diagnostic(7, 7), source);
    assert_eq!(
        rendered,
        format!("warning[unbound-create-node]: {MESSAGE}\n{source}\n       ^")
    );
}

#[test]
fn reversed_span_falls_back_to_spanless_rendering() {
    let source = "abcdef";
    let rendered = render_success_diagnostic(&diagnostic(5, 3), source);
    assert_eq!(rendered, format!("warning[unbound-create-node]: {MESSAGE}"));
    assert!(!rendered.contains('\n'));
}

#[test]
fn out_of_range_span_falls_back_to_spanless_rendering() {
    let source = "abc";
    let rendered = render_success_diagnostic(&diagnostic(2, 100), source);
    assert_eq!(rendered, format!("warning[unbound-create-node]: {MESSAGE}"));
    assert!(!rendered.contains('\n'));
}

#[test]
fn utf8_boundary_splitting_span_falls_back_to_spanless_rendering() {
    // "é" is two UTF-8 bytes; byte offset 1 falls inside that code point.
    let source = "é";
    let rendered = render_success_diagnostic(&diagnostic(1, 2), source);
    assert_eq!(rendered, format!("warning[unbound-create-node]: {MESSAGE}"));
    assert!(!rendered.contains('\n'));
}

#[test]
fn cross_line_span_falls_back_to_spanless_rendering() {
    let source = "CREATE (n:Marker\n)";
    let rendered = render_success_diagnostic(&diagnostic(7, 18), source);
    assert_eq!(rendered, format!("warning[unbound-create-node]: {MESSAGE}"));
    assert!(
        !rendered.contains('\n'),
        "expected a spanless (single-line) rendering, got: {rendered:?}"
    );
}
