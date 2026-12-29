//! Slice 1: the hand-written lexer. Turns query source text into a flat
//! [`Vec<Token>`], each carrying a [`Span`] — no grammar/clause knowledge here,
//! that's the parser's job (later slices). Two deliberate simplifications, stated
//! rather than silently assumed:
//!
//! - **Keywords are matched case-insensitively** (`MATCH`/`match`/`Match` all lex the same token),
//!   **identifiers are case-sensitive** and preserve their original text — this mirrors real Cypher
//!   and is not pinned by any ADR, so it's a documented convention, not a locked decision.
//! - **Identifiers are ASCII-only** (`[A-Za-z_][A-Za-z0-9_]*`); string-literal *contents* are
//!   unrestricted UTF-8. No backtick-quoted identifiers (`` `weird name` ``) — not in the v1 scope
//!   of the query language.
//! - **Comments** count as blank: `//` up to the next CR or LF, and `/* ... */`, which does not
//!   nest. Neither is a comment inside a string. They make no token; [`lex_with_comments`] gives
//!   their spans.
//!
//! `MERGE`/`UNWIND`/`CALL`/`OPTIONAL` tokenize as dedicated keywords rather than plain identifiers,
//! allowing the parser to return a located typed error. `MERGE`/`CALL`/`OPTIONAL` take the
//! `UnsupportedClause` path. Core-P6B sub-slice 4a routes `UNWIND` at its two ADR-082-reserved
//! grammar positions into a real `UnwindClause`; every other position reaches the structural
//! grammar's `ParseError::UnexpectedToken` path.

use crate::span::Span;

/// One lexed token: its kind plus the source span it came from.
#[derive(Clone, Debug, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub span: Span,
}

/// Every terminal the v1 grammar can be built from. Multi-character operators/patterns that are
/// really a *sequence* of simpler tokens — `->`, `<-`, `[:TYPE*min..max]` — are deliberately **not**
/// combined here; the lexer stays context-free and the parser (which knows it's inside a
/// relationship pattern) composes `Minus`/`Gt`/`Lt` itself.
#[derive(Clone, Debug, PartialEq)]
pub enum TokenKind {
    // --- literals ---
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
    Null,
    /// `$name` — the name, without the leading `$`.
    Param(String),
    /// Any non-keyword identifier: variable, label, relationship type, or property key text — the
    /// parser/binder decide which, based on grammar position.
    Ident(String),

    // --- keywords (case-insensitive) ---
    Match,
    Where,
    Return,
    As,
    Distinct,
    Order,
    By,
    Asc,
    Desc,
    Skip,
    Limit,
    With,
    Create,
    Set,
    Remove,
    Delete,
    Detach,
    Index,
    On,
    Drop,
    Explain,
    Profile,
    And,
    Or,
    Not,
    Is,
    In,
    Starts,
    Ends,
    Contains,
    /// Dedicated keywords whose v1 parser branches return a located typed outcome.
    Merge,
    Unwind,
    Call,
    Optional,

    // --- punctuation ---
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Comma,
    Dot,
    /// `..` — the variable-length range separator, `[:TYPE*min..max]`.
    DotDot,
    Colon,
    Semicolon,

    // --- operators ---
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    /// `+=` — ADR-069's `SET n += {...}` whole-property merge form. Not a general arithmetic
    /// compound-assignment operator; the only grammar position that accepts it is a `SET` item
    /// target.
    PlusEq,

    /// The final token in every stream, spanning the empty range at end-of-input — lets the parser
    /// check "am I at the end?" without a separate `Option` on every peek.
    Eof,
}

/// A lex-time failure, always span-tracked so diagnostics can point at the offending text. Lexing
/// stops at the first error rather than
/// attempting multi-error recovery — v1 keeps this simple; there is no requirement anywhere for a
/// lexer that reports more than one error per call.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum LexError {
    #[error("unexpected character {ch:?} at {span}")]
    UnexpectedChar { ch: char, span: Span },
    #[error("unterminated string literal starting at {span}")]
    UnterminatedString { span: Span },
    #[error("invalid escape sequence '\\{ch}' at {span}")]
    InvalidEscape { ch: char, span: Span },
    #[error("invalid numeric literal at {span}: {reason}")]
    InvalidNumber { span: Span, reason: String },
    /// `$` not followed by a valid identifier start.
    #[error("expected a parameter name after '$' at {span}")]
    UnterminatedParam { span: Span },
    /// The span runs from the `/*` to the end of the source.
    #[error("unterminated comment starting at {span}")]
    UnterminatedComment { span: Span },
}

impl LexError {
    /// Every variant is a failure to tokenize a valid statement, so all six collapse to the same
    /// stable, payload-independent classification.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            LexError::UnexpectedChar { .. } => grax_core::ErrorCode::SyntaxError,
            LexError::UnterminatedString { .. } => grax_core::ErrorCode::SyntaxError,
            LexError::InvalidEscape { .. } => grax_core::ErrorCode::SyntaxError,
            LexError::InvalidNumber { .. } => grax_core::ErrorCode::SyntaxError,
            LexError::UnterminatedParam { .. } => grax_core::ErrorCode::SyntaxError,
            LexError::UnterminatedComment { .. } => grax_core::ErrorCode::SyntaxError,
        }
    }
}

/// Lex `src` into a flat token stream ending in [`TokenKind::Eof`]. Never panics: any input either
/// lexes fully or returns a span-tracked [`LexError`] at the first problem encountered.
pub fn lex(src: &str) -> Result<Vec<Token>, LexError> {
    Ok(lex_with_comments(src)?.0)
}

/// [`lex`], with the spans of the comments, in the order they are written.
pub(crate) fn lex_with_comments(src: &str) -> Result<(Vec<Token>, Vec<Span>), LexError> {
    let mut cur = Cursor::new(src);
    let mut tokens = Vec::new();
    let mut comments = Vec::new();

    loop {
        skip_blank(&mut cur, &mut comments)?;
        let start = cur.byte_offset();
        let Some(c) = cur.peek() else {
            tokens.push(Token {
                kind: TokenKind::Eof,
                span: Span::new(start, start),
            });
            break;
        };

        let kind = match c {
            '(' => {
                cur.advance();
                TokenKind::LParen
            }
            ')' => {
                cur.advance();
                TokenKind::RParen
            }
            '[' => {
                cur.advance();
                TokenKind::LBracket
            }
            ']' => {
                cur.advance();
                TokenKind::RBracket
            }
            '{' => {
                cur.advance();
                TokenKind::LBrace
            }
            '}' => {
                cur.advance();
                TokenKind::RBrace
            }
            ',' => {
                cur.advance();
                TokenKind::Comma
            }
            ';' => {
                cur.advance();
                TokenKind::Semicolon
            }
            ':' => {
                cur.advance();
                TokenKind::Colon
            }
            '+' => {
                cur.advance();
                if cur.peek() == Some('=') {
                    cur.advance();
                    TokenKind::PlusEq
                } else {
                    TokenKind::Plus
                }
            }
            '-' => {
                cur.advance();
                TokenKind::Minus
            }
            '*' => {
                cur.advance();
                TokenKind::Star
            }
            '/' => {
                cur.advance();
                TokenKind::Slash
            }
            '%' => {
                cur.advance();
                TokenKind::Percent
            }
            '.' => {
                cur.advance();
                if cur.peek() == Some('.') {
                    cur.advance();
                    TokenKind::DotDot
                } else {
                    TokenKind::Dot
                }
            }
            '=' => {
                cur.advance();
                TokenKind::Eq
            }
            '<' => {
                cur.advance();
                match cur.peek() {
                    Some('=') => {
                        cur.advance();
                        TokenKind::Lte
                    }
                    Some('>') => {
                        cur.advance();
                        TokenKind::Neq
                    }
                    _ => TokenKind::Lt,
                }
            }
            '>' => {
                cur.advance();
                if cur.peek() == Some('=') {
                    cur.advance();
                    TokenKind::Gte
                } else {
                    TokenKind::Gt
                }
            }
            '$' => lex_param(&mut cur, start)?,
            '\'' | '"' => lex_string(&mut cur, c, start)?,
            _ if c.is_ascii_digit() => lex_number(&mut cur, start)?,
            _ if is_ident_start(c) => lex_ident_or_keyword(&mut cur, start),
            other => {
                return Err(LexError::UnexpectedChar {
                    ch: other,
                    span: Span::new(start, start + other.len_utf8()),
                });
            }
        };
        let end = cur.byte_offset();
        tokens.push(Token {
            kind,
            span: Span::new(start, end),
        });
    }

    Ok((tokens, comments))
}

/// A `(byte_offset, char)`-indexed cursor over the source. Byte offsets (not char indices) are what
/// `Span` needs, since spans slice back into the original `&str`.
struct Cursor<'a> {
    chars: Vec<(usize, char)>,
    pos: usize,
    len_bytes: usize,
    src: &'a str,
}

impl<'a> Cursor<'a> {
    fn new(src: &'a str) -> Self {
        Cursor {
            chars: src.char_indices().collect(),
            pos: 0,
            len_bytes: src.len(),
            src,
        }
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).map(|&(_, c)| c)
    }

    fn peek_at(&self, offset: usize) -> Option<char> {
        self.chars.get(self.pos + offset).map(|&(_, c)| c)
    }

    fn byte_offset(&self) -> usize {
        self.chars
            .get(self.pos)
            .map(|&(b, _)| b)
            .unwrap_or(self.len_bytes)
    }

    /// Advances past the current char, if any.
    fn advance(&mut self) {
        if self.pos < self.chars.len() {
            self.pos += 1;
        }
    }

    fn slice(&self, start_byte: usize, end_byte: usize) -> &'a str {
        &self.src[start_byte..end_byte]
    }
}

/// Passes white space and comments, keeping the span of each comment.
fn skip_blank(cur: &mut Cursor, comments: &mut Vec<Span>) -> Result<(), LexError> {
    loop {
        let start = cur.byte_offset();
        match (cur.peek(), cur.peek_at(1)) {
            (Some(c), _) if c.is_whitespace() => cur.advance(),
            (Some('/'), Some('/')) => {
                while !matches!(cur.peek(), None | Some('\r' | '\n')) {
                    cur.advance();
                }
                comments.push(Span::new(start, cur.byte_offset()));
            }
            (Some('/'), Some('*')) => {
                cur.advance();
                cur.advance();
                while (cur.peek(), cur.peek_at(1)) != (Some('*'), Some('/')) {
                    if cur.peek().is_none() {
                        return Err(LexError::UnterminatedComment {
                            span: Span::new(start, cur.byte_offset()),
                        });
                    }
                    cur.advance();
                }
                cur.advance();
                cur.advance();
                comments.push(Span::new(start, cur.byte_offset()));
            }
            _ => return Ok(()),
        }
    }
}

/// Digits, an optional `.digits` fraction (only when a digit actually follows the dot — this is
/// what keeps `1..5` lexing as `Int(1) DotDot Int(5)` rather than colliding with a float), and an
/// optional exponent (backed off if `e`/`E` isn't actually followed by a valid exponent, so `1e`
/// alone lexes as `Int(1)` then an identifier `e`, not a lex error).
fn lex_number(cur: &mut Cursor, start: usize) -> Result<TokenKind, LexError> {
    while matches!(cur.peek(), Some(c) if c.is_ascii_digit()) {
        cur.advance();
    }

    let mut is_float = false;
    if cur.peek() == Some('.') && matches!(cur.peek_at(1), Some(c) if c.is_ascii_digit()) {
        is_float = true;
        cur.advance();
        while matches!(cur.peek(), Some(c) if c.is_ascii_digit()) {
            cur.advance();
        }
    }

    if matches!(cur.peek(), Some('e') | Some('E')) {
        let save = cur.pos;
        cur.advance();
        if matches!(cur.peek(), Some('+') | Some('-')) {
            cur.advance();
        }
        if matches!(cur.peek(), Some(c) if c.is_ascii_digit()) {
            is_float = true;
            while matches!(cur.peek(), Some(c) if c.is_ascii_digit()) {
                cur.advance();
            }
        } else {
            cur.pos = save;
        }
    }

    let end = cur.byte_offset();
    let text = cur.slice(start, end);
    if is_float {
        let value: f64 =
            text.parse()
                .map_err(|e: std::num::ParseFloatError| LexError::InvalidNumber {
                    span: Span::new(start, end),
                    reason: e.to_string(),
                })?;
        // A float *literal* must denote a finite value -- `1e400` parsing to `inf` would silently
        // change what the text means (e.g. `x < 1e400` becoming vacuously true). `Value::Float` can
        // still hold `±Inf`/`NaN` when *computed*, per `spec/value-semantics.md` §3; a direct literal
        // takes the `InvalidNumber` path.
        if value.is_finite() {
            Ok(TokenKind::Float(value))
        } else {
            Err(LexError::InvalidNumber {
                span: Span::new(start, end),
                reason: "must be finite".to_string(),
            })
        }
    } else {
        text.parse::<i64>()
            .map(TokenKind::Int)
            .map_err(|e| LexError::InvalidNumber {
                span: Span::new(start, end),
                reason: e.to_string(),
            })
    }
}

/// `'...'` or `"..."` with `\\ \' \" \n \t \r` escapes. An unknown escape or an unterminated string
/// is a [`LexError`], never a panic.
fn lex_string(cur: &mut Cursor, quote: char, start: usize) -> Result<TokenKind, LexError> {
    cur.advance(); // opening quote
    let mut s = String::new();
    loop {
        match cur.peek() {
            None => {
                return Err(LexError::UnterminatedString {
                    span: Span::new(start, cur.byte_offset()),
                });
            }
            Some(c) if c == quote => {
                cur.advance();
                break;
            }
            Some('\\') => {
                let esc_start = cur.byte_offset();
                cur.advance();
                match cur.peek() {
                    Some('n') => {
                        s.push('\n');
                        cur.advance();
                    }
                    Some('t') => {
                        s.push('\t');
                        cur.advance();
                    }
                    Some('r') => {
                        s.push('\r');
                        cur.advance();
                    }
                    Some('\\') => {
                        s.push('\\');
                        cur.advance();
                    }
                    Some('\'') => {
                        s.push('\'');
                        cur.advance();
                    }
                    Some('"') => {
                        s.push('"');
                        cur.advance();
                    }
                    Some(other) => {
                        return Err(LexError::InvalidEscape {
                            ch: other,
                            span: Span::new(esc_start, cur.byte_offset() + other.len_utf8()),
                        });
                    }
                    None => {
                        return Err(LexError::UnterminatedString {
                            span: Span::new(start, cur.byte_offset()),
                        });
                    }
                }
            }
            Some(c) => {
                s.push(c);
                cur.advance();
            }
        }
    }
    Ok(TokenKind::Str(s))
}

/// `$` followed by an ASCII identifier (no `$$`, no `$123` — a bare digit after `$` is not a valid
/// parameter name).
fn lex_param(cur: &mut Cursor, start: usize) -> Result<TokenKind, LexError> {
    cur.advance(); // '$'
    let name_start = cur.byte_offset();
    if !matches!(cur.peek(), Some(c) if is_ident_start(c)) {
        return Err(LexError::UnterminatedParam {
            span: Span::new(start, cur.byte_offset()),
        });
    }
    while matches!(cur.peek(), Some(c) if is_ident_continue(c)) {
        cur.advance();
    }
    let end = cur.byte_offset();
    Ok(TokenKind::Param(cur.slice(name_start, end).to_string()))
}

fn lex_ident_or_keyword(cur: &mut Cursor, start: usize) -> TokenKind {
    while matches!(cur.peek(), Some(c) if is_ident_continue(c)) {
        cur.advance();
    }
    let end = cur.byte_offset();
    keyword_or_ident(cur.slice(start, end))
}

/// Whether `c` may START an identifier: ASCII `[A-Za-z_]` (Phase 5 Slice 18.1 — extracted so the
/// lexer's identifier grammar is shared with [`validate_identifier`], never re-implemented).
pub(crate) fn is_ident_start(c: char) -> bool {
    c == '_' || c.is_ascii_alphabetic()
}

/// Whether `c` may CONTINUE an identifier: ASCII `[A-Za-z0-9_]` (Phase 5 Slice 18.1).
pub(crate) fn is_ident_continue(c: char) -> bool {
    c == '_' || c.is_ascii_alphanumeric()
}

/// The complete, single-sourced case-insensitive reserved-token table (Phase 5 Slice 18.1). Returns
/// the reserved [`TokenKind`] for `text` (matched case-insensitively), or `None` for an ordinary
/// identifier. This is the ENTIRE reserved set the lexer recognizes — deliberately including the
/// literal-producing `TRUE`/`FALSE`/`NULL` entries, not merely keyword-shaped variants — so
/// [`keyword_or_ident`] and [`validate_identifier`] share exactly one authoritative table.
fn reserved_token(text: &str) -> Option<TokenKind> {
    let kind = match text.to_ascii_uppercase().as_str() {
        "MATCH" => TokenKind::Match,
        "WHERE" => TokenKind::Where,
        "RETURN" => TokenKind::Return,
        "AS" => TokenKind::As,
        "DISTINCT" => TokenKind::Distinct,
        "ORDER" => TokenKind::Order,
        "BY" => TokenKind::By,
        "ASC" => TokenKind::Asc,
        "DESC" => TokenKind::Desc,
        "SKIP" => TokenKind::Skip,
        "LIMIT" => TokenKind::Limit,
        "WITH" => TokenKind::With,
        "CREATE" => TokenKind::Create,
        "SET" => TokenKind::Set,
        "REMOVE" => TokenKind::Remove,
        "DELETE" => TokenKind::Delete,
        "DETACH" => TokenKind::Detach,
        "INDEX" => TokenKind::Index,
        "ON" => TokenKind::On,
        "DROP" => TokenKind::Drop,
        "EXPLAIN" => TokenKind::Explain,
        "PROFILE" => TokenKind::Profile,
        "AND" => TokenKind::And,
        "OR" => TokenKind::Or,
        "NOT" => TokenKind::Not,
        "IS" => TokenKind::Is,
        "IN" => TokenKind::In,
        "STARTS" => TokenKind::Starts,
        "ENDS" => TokenKind::Ends,
        "CONTAINS" => TokenKind::Contains,
        "TRUE" => TokenKind::Bool(true),
        "FALSE" => TokenKind::Bool(false),
        "NULL" => TokenKind::Null,
        "MERGE" => TokenKind::Merge,
        "UNWIND" => TokenKind::Unwind,
        "CALL" => TokenKind::Call,
        "OPTIONAL" => TokenKind::Optional,
        _ => return None,
    };
    Some(kind)
}

/// Case-insensitive keyword match; `Ident` preserves the original-case text.
fn keyword_or_ident(text: &str) -> TokenKind {
    reserved_token(text).unwrap_or_else(|| TokenKind::Ident(text.to_string()))
}

/// Why a candidate string is not a single, non-reserved identifier (Phase 5 Slice 18.1). Every
/// variant classifies to [`grax_core::ErrorCode::InvalidArgument`] — a structured-field validation
/// failure, distinct from the text-surface `SyntaxError` the statement path produces.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IdentifierError {
    /// The candidate was empty.
    #[error("an identifier must not be empty")]
    Empty,
    /// The candidate is not a single lexical identifier: it has a non-`[A-Za-z0-9_]` character
    /// (whitespace, punctuation, a second token), or its first character is not `[A-Za-z_]` (e.g. a
    /// leading digit).
    #[error("not a single identifier (must match [A-Za-z_][A-Za-z0-9_]* with no whitespace or punctuation)")]
    NotAnIdentifier,
    /// The candidate lexes as one identifier but is a reserved word (case-insensitively), including
    /// the literal-producing `TRUE`/`FALSE`/`NULL`.
    #[error("'{0}' is a reserved word and cannot be used as an identifier")]
    Reserved(String),
}

impl IdentifierError {
    /// The stable classification: every identifier-validation failure is an
    /// [`grax_core::ErrorCode::InvalidArgument`] (a structured-field rejection).
    pub const fn code(&self) -> grax_core::ErrorCode {
        grax_core::ErrorCode::InvalidArgument
    }
}

/// Validate that `s` is exactly ONE non-reserved identifier under the lexer's own grammar (Phase 5
/// Slice 18.1, decision D1). Accepts `s` iff it is non-empty, its first character passes
/// [`is_ident_start`], every character passes [`is_ident_continue`] (so no leading/trailing/embedded
/// whitespace or punctuation, and no second token), and it is absent from the COMPLETE
/// case-insensitive [`reserved_token`] table (including `TRUE`/`FALSE`/`NULL`).
///
/// This is the injection-proof gate the `POST`/`DELETE /indexes` convenience wrappers validate
/// `{label, property}` against before synthesizing a rigid `CREATE INDEX ON :Label(property)` /
/// `DROP INDEX ON :Label(property)`: a validated single non-reserved identifier is guaranteed to lex
/// as exactly one [`TokenKind::Ident`], so no interpolated lexable token can escape the identifier
/// position and no trailing statement can be appended. On failure a wrapper maps this to
/// `InvalidArgument`/400.
pub fn validate_identifier(s: &str) -> Result<(), IdentifierError> {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return Err(IdentifierError::Empty);
    };
    if !is_ident_start(first) {
        return Err(IdentifierError::NotAnIdentifier);
    }
    for c in chars {
        if !is_ident_continue(c) {
            return Err(IdentifierError::NotAnIdentifier);
        }
    }
    if reserved_token(s).is_some() {
        return Err(IdentifierError::Reserved(s.to_string()));
    }
    Ok(())
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    /// The COMPLETE reserved-word set (must mirror [`reserved_token`]'s table exactly, including the
    /// literal-producing `TRUE`/`FALSE`/`NULL`). The test below asserts every entry lexes to a
    /// reserved token (never an `Ident`) and is rejected case-insensitively by `validate_identifier`.
    const RESERVED: &[&str] = &[
        "MATCH", "WHERE", "RETURN", "AS", "DISTINCT", "ORDER", "BY", "ASC", "DESC", "SKIP",
        "LIMIT", "WITH", "CREATE", "SET", "REMOVE", "DELETE", "DETACH", "INDEX", "ON", "DROP",
        "EXPLAIN", "PROFILE", "AND", "OR", "NOT", "IS", "IN", "STARTS", "ENDS", "CONTAINS", "TRUE",
        "FALSE", "NULL", "MERGE", "UNWIND", "CALL", "OPTIONAL",
    ];

    #[test]
    fn validate_identifier_accepts_a_plain_ascii_identifier() {
        assert_eq!(validate_identifier("Person"), Ok(()));
        assert_eq!(validate_identifier("name"), Ok(()));
        assert_eq!(validate_identifier("_private"), Ok(()));
        assert_eq!(validate_identifier("p0"), Ok(()));
        assert_eq!(validate_identifier("Person_Name2"), Ok(()));
    }

    #[test]
    fn validate_identifier_rejects_malformed_and_reserved() {
        // Empty.
        assert_eq!(validate_identifier(""), Err(IdentifierError::Empty));
        // Whitespace (the lexer would skip it, so blind interpolation would silently succeed — this
        // is exactly why the wrapper validates rather than interpolates).
        assert_eq!(
            validate_identifier(" Person "),
            Err(IdentifierError::NotAnIdentifier)
        );
        assert_eq!(
            validate_identifier("Person Smith"),
            Err(IdentifierError::NotAnIdentifier)
        );
        // Leading digit / all digits.
        assert_eq!(
            validate_identifier("123"),
            Err(IdentifierError::NotAnIdentifier)
        );
        // Punctuation / injection attempts.
        for bad in [
            "a(b)", "a,b", "a)b", "a`b", "a-b", "a.b", "a:b", "a;b", "a\"b",
        ] {
            assert_eq!(
                validate_identifier(bad),
                Err(IdentifierError::NotAnIdentifier),
                "{bad:?} must be rejected as not-an-identifier"
            );
        }
        // The literal-producing reserved words, in several casings.
        for reserved in [
            "true", "TrUe", "false", "FaLsE", "null", "NuLl", "TRUE", "NULL",
        ] {
            assert_eq!(
                validate_identifier(reserved),
                Err(IdentifierError::Reserved(reserved.to_string())),
                "{reserved:?} must be rejected as reserved"
            );
        }
        // A keyword-shaped reserved word.
        assert_eq!(
            validate_identifier("INDEX"),
            Err(IdentifierError::Reserved("INDEX".to_string()))
        );
    }

    #[test]
    fn every_reserved_word_lexes_reserved_and_is_rejected_case_insensitively() {
        for &word in RESERVED {
            // It lexes to a reserved token (never a plain `Ident`), in every casing.
            for cased in [
                word.to_string(),
                word.to_ascii_lowercase(),
                mixed_case(word),
            ] {
                assert!(
                    reserved_token(&cased).is_some(),
                    "{cased:?} must be a reserved token"
                );
                assert!(
                    !matches!(keyword_or_ident(&cased), TokenKind::Ident(_)),
                    "{cased:?} must never lex to an Ident"
                );
                // And `validate_identifier` rejects it as reserved (case-insensitively).
                assert_eq!(
                    validate_identifier(&cased),
                    Err(IdentifierError::Reserved(cased.clone())),
                    "{cased:?} must be rejected as reserved"
                );
            }
        }
    }

    /// Alternate the case of `word`'s characters (`MATCH` -> `MaTcH`) so the test exercises a genuinely
    /// mixed casing distinct from the all-upper/all-lower cases.
    fn mixed_case(word: &str) -> String {
        word.chars()
            .enumerate()
            .map(|(i, c)| {
                if i % 2 == 0 {
                    c.to_ascii_uppercase()
                } else {
                    c.to_ascii_lowercase()
                }
            })
            .collect()
    }
}
