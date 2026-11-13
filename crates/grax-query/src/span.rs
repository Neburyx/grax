//! A byte-offset range into the original query source text, carried by every [`crate::Token`] and
//! (in later slices) every AST node. Kept separate from `TokenKind` so downstream slices can attach
//! spans to non-token things (AST nodes, bound expressions) without depending on the lexer.

use std::fmt;

/// `[start, end)` byte offsets into the source `&str` that was lexed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

impl Span {
    pub const fn new(start: usize, end: usize) -> Self {
        Span { start, end }
    }
}

impl fmt::Display for Span {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}..{}", self.start, self.end)
    }
}
