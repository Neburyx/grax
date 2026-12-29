//! Normalized-statement rendering + plan hashing (ADR-038).
//! Query logs must never contain a literal token verbatim — [`normalize`] produces the redacted
//! statement text the log actually records, and [`plan_hash`] gives a stable-within-one-process id
//! for correlating repeated occurrences of the same plan (ADR-038: "a statement/plan hash for
//! correlating repeated queries" — not a cryptographic or cross-version-stable hash, just enough to
//! group identical plans in one log stream).

use std::hash::{DefaultHasher, Hash, Hasher};

use crate::explain::{PlanDocument, PlanNode};
use crate::lexer::{lex_with_comments, TokenKind};

/// Redact every literal token in `src` (`Int`/`Float`/`Str`/`Bool`/`Null` — ADR-038's "every literal
/// token replaced with a placeholder") to `?`, leaving every other byte of the source — keywords,
/// identifiers, `$param` names, punctuation, and all original whitespace/formatting — untouched.
/// Operates on the lexer's token stream rather than the AST: it needs no grammar/binder knowledge,
/// so it works uniformly across every clause position a literal can appear in (pattern inline
/// properties, `WHERE`, `SET`/`CREATE` property maps, `SKIP`/`LIMIT`) without a second, hand-
/// maintained "where do literals live in each clause" list to keep in sync with the parser.
///
/// `{ssn: "123-45-6789"}` normalizes to `{ssn: ?}` — the quoted literal's *entire* span (quotes
/// included) is replaced, never partially redacted.
///
/// Each comment becomes one space, so nothing written in one is logged.
///
/// Infallible: a source string the lexer itself rejects (which normal callers never pass, since
/// they're logging a statement that already parsed) still redacts to a fixed, safe placeholder
/// rather than falling back to logging the raw, unredacted text — a lex failure must never become a
/// leak path.
pub fn normalize(src: &str) -> String {
    let Ok((tokens, comments)) = lex_with_comments(src) else {
        return "<unparseable statement>".to_string();
    };
    let literals = tokens.iter().filter(|tok| is_literal(&tok.kind));
    let mut hidden: Vec<_> = literals
        .map(|tok| (tok.span, "?"))
        .chain(comments.into_iter().map(|span| (span, " ")))
        .collect();
    hidden.sort_by_key(|(span, _)| span.start);
    let mut out = String::with_capacity(src.len());
    let mut cursor = 0usize;
    for (span, shown) in hidden {
        out.push_str(&src[cursor..span.start]);
        out.push_str(shown);
        cursor = span.end;
    }
    out.push_str(&src[cursor..]);
    out
}

fn is_literal(kind: &TokenKind) -> bool {
    matches!(
        kind,
        TokenKind::Int(_)
            | TokenKind::Float(_)
            | TokenKind::Str(_)
            | TokenKind::Bool(_)
            | TokenKind::Null
    )
}

/// A process-local hash of `plan`'s **structure** — operator names/ids/children shape and each
/// node's *argument keys*, deliberately **never the argument values**.
///
/// `PlanNode::args` (`explain.rs`) renders a node's inline `prop_filters`/`pushed_where`/etc. via
/// `Debug`, which embeds the actual literal `Value`s a residual filter carries (`MATCH (n) WHERE
/// n.ssn = "123-45-6789"` renders a `pushed_where` arg whose *value string* contains that literal
/// verbatim). Hashing the whole node (derived `Hash`, which `PlanDocument`/`PlanNode` do carry, for
/// other callers that legitimately want full structural equality) would fold that literal into the
/// hash — for a low-entropy secret (an SSN, a small integer, a common string) a hash is a fingerprint
/// an attacker can brute-force-match against a candidate dictionary, so this would reopen exactly
/// the leak channel ADR-038 exists to close, just laundered through a hash instead of plain text.
/// Hashing only arg *keys* still distinguishes "this node has a residual filter" from "it doesn't"
/// (the ADR-038 "correlate repeated queries by shape" purpose), without ever hashing what the filter
/// compares against.
///
/// Same non-guarantee `DefaultHasher` (SipHash) always carries: the standard library makes no
/// stability promise across Rust/std versions (it has changed algorithm before and may again) —
/// fine for log correlation within one build's running log stream, not for anything durable that
/// must survive an upgrade.
pub fn plan_hash(plan: &PlanDocument) -> u64 {
    let mut hasher = DefaultHasher::new();
    plan.modifier.hash(&mut hasher);
    plan.segments.len().hash(&mut hasher);
    for seg in &plan.segments {
        hash_node_structure(seg, &mut hasher);
    }
    hasher.finish()
}

fn hash_node_structure(node: &PlanNode, hasher: &mut DefaultHasher) {
    node.id.hash(hasher);
    node.name.hash(hasher);
    node.args.len().hash(hasher);
    for (key, _value) in &node.args {
        key.hash(hasher);
    }
    node.children.len().hash(hasher);
    for child in &node.children {
        hash_node_structure(child, hasher);
    }
}
