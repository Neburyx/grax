//! Slice 2: the expression parser — recursive descent with a **Pratt** core for operator
//! precedence. [`parse_expr`] parses a *complete* expression from a token stream (trailing
//! tokens before `Eof` are a parse error); [`parse`] is the `lex` + `parse_expr` convenience
//! for a raw source string.
//!
//! **Precedence table** (low to high — not pinned by any ADR, a documented convention like the
//! lexer's case-sensitivity choices), encoded as binding powers in [`bp`]:
//!
//! ```text
//! OR
//! AND
//! NOT (prefix — binds tighter than AND/OR, but its operand still absorbs a full comparison)
//! comparisons: = <> < <= > >=, IS (NOT) NULL, IN, STARTS WITH, ENDS WITH, CONTAINS
//! + -
//! * / %
//! unary -
//! postfix: .key, :Label  (bind directly to the primary, tighter than everything above)
//! ```
//!
//! This is the standard shape (matches openCypher's actual precedence for this v1 operator set),
//! not a from-scratch design — chosen for predictability, not novelty.
//!
//! Slice 3 extends the same `Parser` with statement-level grammar: node/relationship patterns
//! (`crate::pattern`) and `MATCH`/`WHERE`/`RETURN` (`crate::statement`), reusing this file's
//! expression parser wherever a clause embeds one (property-map values, `WHERE`, `RETURN`
//! projections, `ORDER BY`/`SKIP`/`LIMIT`).

use crate::ast::{balanced_chain, BinaryOp, Expr, ExprKind, UnaryOp};
use crate::bind::{AGGREGATE_FUNCTIONS, SCALAR_FUNCTIONS};
use crate::lexer::{lex, LexError, Token, TokenKind};
use crate::pattern::{Direction, NodePattern, PatternPath, RelPattern, VarLength};
use crate::span::Span;
use crate::statement::{
    CreateClause, CreateIndexStatement, DeleteClause, DropIndexStatement, MatchClause, OrderItem,
    ParsedStatement, Query, RemoveClause, RemoveItem, ReturnClause, ReturnItem, Segment, SetClause,
    SetItem, Statement, StatementModifier, UnwindClause, WithClause, WriteClause,
};

/// Binding powers for the Pratt loop. Spaced by 10 so a later slice can insert an operator between
/// two existing tiers without renumbering everything; `+ 1` on the right side of a binary op's pair
/// is what makes it left-associative (see [`Parser::parse_expr`]'s loop).
mod bp {
    pub const OR: u8 = 10;
    pub const AND: u8 = 20;
    /// The minimum binding power `NOT`'s operand is parsed at — above `AND` (so `NOT a AND b` is
    /// `(NOT a) AND b`, not `NOT (a AND b)`), at or below `COMPARISON` (so `NOT a = b` is
    /// `NOT (a = b)`).
    pub const NOT_OPERAND: u8 = 25;
    pub const COMPARISON: u8 = 30;
    pub const ADDITIVE: u8 = 40;
    pub const MULTIPLICATIVE: u8 = 50;
    /// The minimum binding power unary `-`'s operand is parsed at — above `MULTIPLICATIVE` (so
    /// `-2*3` is `(-2)*3`, not `-(2*3)`).
    pub const UNARY_OPERAND: u8 = 55;
}

/// Recursion-depth cap for [`Parser::parse_expr_node`]: nested parentheses, prefix operators and
/// call or list arguments all pass back through it. It bounds the parser's own stack; the tree it
/// builds is bounded by [`MAX_EXPR_HEIGHT`].
const MAX_EXPR_DEPTH: usize = 64;

// The limits below bound how deep the structures of an accepted statement are, and so the stack that
// the binder, planner, executor and `Drop` use when they recurse over them.

/// The tallest expression tree. A chain of `AND`s or `OR`s is balanced, so its length adds little.
const MAX_EXPR_HEIGHT: usize = 96;

/// Pattern relationships, further `MATCH` paths without one, and write clauses, over the whole
/// statement: each is an operator that owns the one before it. What one `CREATE` lists is one
/// operator, however long.
const MAX_OPERATORS: usize = 200;

/// The parts of a statement, which `WITH` separates.
const MAX_PARTS: usize = 64;

/// A parse-time failure. Like [`LexError`], always span-tracked and never produced by a panic.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum ParseError {
    #[error("expected {expected} but found {found:?} at {span}")]
    UnexpectedToken {
        expected: String,
        found: TokenKind,
        span: Span,
    },
    /// A statement past one of the bounds on its size; `bound` names what there are too many of.
    #[error("more than {limit} {bound} at {span}")]
    NestingTooDeep {
        span: Span,
        limit: usize,
        bound: &'static str,
    },
    /// `MERGE`/`UNWIND`/`CALL`/`OPTIONAL` are lexed as their own keywords specifically so this
    /// variant can name them (`MERGE`/`CALL`/`OPTIONAL` are unsupported in v1, and the error says so),
    /// rather than falling through to a generic `UnexpectedToken`. `MERGE`/`CALL`/`OPTIONAL` still
    /// always produce this variant. `UNWIND` no longer does, as of Core-P6B sub-slice 4a: at its
    /// two ADR-082-reserved grammar positions it now parses as a real
    /// [`crate::statement::UnwindClause`] instead, and at every other position it falls through to
    /// whatever ordinary structural grammar error naturally follows (typically `UnexpectedToken`)
    /// rather than this variant.
    #[error("'{keyword}' is not supported in v1 at {span}")]
    UnsupportedClause { keyword: &'static str, span: Span },
    /// A `MATCH` appeared after a write clause in the same query part with no `WITH` boundary
    /// between them — openCypher's own grammar shape is `ReadingClause* UpdatingClause*`, every
    /// `MATCH` before every write clause; going back to reading needs a fresh part (`WITH`). Named
    /// separately from [`ParseError::UnsupportedClause`] since this isn't a "rejected in v1"
    /// keyword — `MATCH` is fully supported, just not in this position.
    #[error("'MATCH' cannot follow a write clause without an intervening 'WITH' at {span}")]
    ReadAfterWrite { span: Span },
    #[error(transparent)]
    Lex(#[from] LexError),
}

impl ParseError {
    /// `UnexpectedToken`/`ReadAfterWrite` are invalid grammar/grammar-position cases;
    /// `NestingTooDeep` is a statement too large to take: nothing of it has run, and sending it
    /// again does not help; `UnsupportedClause` names a deliberately unsupported v1
    /// feature; `Lex` delegates structurally to the typed lower owner's own classification.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            ParseError::UnexpectedToken { .. } => grax_core::ErrorCode::SyntaxError,
            ParseError::NestingTooDeep { .. } => grax_core::ErrorCode::RequestTooLarge,
            ParseError::UnsupportedClause { .. } => grax_core::ErrorCode::UnsupportedStatement,
            ParseError::ReadAfterWrite { .. } => grax_core::ErrorCode::SyntaxError,
            ParseError::Lex(source) => source.code(),
        }
    }
}

/// Lex `src` and parse a complete expression from it — the `lex` + [`parse_expr`] convenience for
/// callers that don't already have a token stream.
pub fn parse(src: &str) -> Result<Expr, ParseError> {
    let tokens = lex(src)?;
    parse_expr(&tokens)
}

/// Parse a *complete* expression from `tokens`: everything up to (and including requiring) the
/// final [`TokenKind::Eof`]. Trailing tokens after a syntactically-complete expression are a parse
/// error, not silently ignored.
///
/// `tokens` must be non-empty (every stream [`lex`] produces satisfies this — it always appends
/// `Eof` even for an empty source); an empty slice is rejected with a clean error rather than
/// indexing out of bounds, since this function is public and can be called with a hand-built slice.
pub fn parse_expr(tokens: &[Token]) -> Result<Expr, ParseError> {
    if tokens.is_empty() {
        return Err(ParseError::UnexpectedToken {
            expected: "an expression".to_string(),
            found: TokenKind::Eof,
            span: Span::new(0, 0),
        });
    }
    let mut parser = Parser::new(tokens);
    let expr = parser.parse_expr_bp(0)?;
    parser.expect_kind(&TokenKind::Eof)?;
    Ok(expr)
}

/// Lex `src` and parse a complete statement from it: an optional `EXPLAIN`/`PROFILE` prefix
/// (ADR-064) wrapping a [`Statement`] (`MATCH`/`WHERE`/`RETURN`/`WITH`-chains — each optionally
/// opened by a segment-leading `UNWIND`, Core-P6B sub-slice 4a — `CREATE`/`SET`/`REMOVE`/`DELETE`/
/// `DETACH DELETE` write clauses, or `CREATE`/`DROP INDEX`).
pub fn parse_statement(src: &str) -> Result<ParsedStatement, ParseError> {
    let tokens = lex(src)?;
    if tokens.is_empty() {
        return Err(ParseError::UnexpectedToken {
            expected: "a statement".to_string(),
            found: TokenKind::Eof,
            span: Span::new(0, 0),
        });
    }
    let mut parser = Parser::new(&tokens);
    parser.source = src;
    let start = parser.peek_span().start;
    let modifier = if parser.eat(&TokenKind::Explain) {
        Some(StatementModifier::Explain)
    } else if parser.eat(&TokenKind::Profile) {
        Some(StatementModifier::Profile)
    } else {
        None
    };
    let statement = parser.parse_statement_body()?;
    parser.expect_kind(&TokenKind::Eof)?;
    let end = statement.span().end;
    Ok(ParsedStatement {
        modifier,
        statement,
        span: Span::new(start, end),
    })
}

/// The longest column name made from source text, in bytes.
const MAX_COLUMN_NAME: usize = 1024;

/// The column name of the item `tokens` spell: the text of each, with one space where blanks or
/// comments part two. A control character, which only a string can hold, becomes a space. A name
/// over [`MAX_COLUMN_NAME`] bytes is cut at a character and ends in `...`.
fn column_text(source: &str, tokens: &[Token]) -> String {
    const CUT: &str = "...";
    let mut name = String::new();
    let mut last_end = None;
    for token in tokens {
        if last_end.is_some_and(|end| end < token.span.start) {
            name.push(' ');
        }
        last_end = Some(token.span.end);
        let text = source
            .get(token.span.start..token.span.end)
            .unwrap_or_default();
        let shown = text.chars().map(|c| if c.is_control() { ' ' } else { c });
        name.extend(shown.take(MAX_COLUMN_NAME + 1));
        if name.len() > MAX_COLUMN_NAME {
            let mut at = MAX_COLUMN_NAME - CUT.len();
            while !name.is_char_boundary(at) {
                at -= 1;
            }
            name.truncate(at);
            name.push_str(CUT);
            break;
        }
    }
    name
}

/// The parsed pieces `RETURN`/`WITH` share, before either clause adds what comes after (nothing,
/// for `RETURN`; a trailing `WHERE`, for `WITH`) — see [`Parser::parse_projection_body`].
struct ProjectionBody {
    distinct: bool,
    items: Vec<ReturnItem>,
    order_by: Vec<OrderItem>,
    skip: Option<Expr>,
    limit: Option<Expr>,
    /// The byte offset just past the last piece actually present.
    end: usize,
}

/// A cursor over a token slice. `pub(crate)` and reused by later slices' statement-level parsing —
/// this is deliberately not just a private implementation detail of [`parse_expr`].
pub(crate) struct Parser<'t> {
    tokens: &'t [Token],
    /// The text the tokens were lexed from, for column names; empty without one.
    source: &'t str,
    pos: usize,
    /// Current recursion depth through [`Parser::parse_expr_node`] — see [`MAX_EXPR_DEPTH`].
    depth: usize,
    /// The operators counted so far — see [`MAX_OPERATORS`].
    operators: usize,
}

impl<'t> Parser<'t> {
    /// `tokens` must be non-empty — see [`parse_expr`]'s precondition, which is the only public
    /// entry point that can hand this a caller-supplied slice.
    pub(crate) fn new(tokens: &'t [Token]) -> Self {
        Parser {
            tokens,
            source: "",
            pos: 0,
            depth: 0,
            operators: 0,
        }
    }

    /// The current token. In bounds as long as `tokens` is non-empty (see [`Parser::new`]):
    /// [`Parser::advance`] never moves `pos` past the last index.
    fn current(&self) -> &Token {
        &self.tokens[self.pos]
    }

    fn peek(&self) -> &TokenKind {
        &self.current().kind
    }

    fn peek_span(&self) -> Span {
        self.current().span
    }

    /// The span of the token most recently consumed by `advance`/`expect_kind`/`eat`. Used where a
    /// sub-parser called for its side effect (like [`Parser::parse_prop_map`], which returns just
    /// the parsed entries) doesn't itself hand back the end position of what it consumed. Always
    /// in bounds once at least one token has been consumed, which every caller of this method has
    /// already done.
    fn last_span(&self) -> Span {
        self.tokens[self.pos.saturating_sub(1)].span
    }

    /// The kind of the token `offset` positions ahead of the current one, or `None` past the end
    /// of the stream. Used for the one place this grammar needs two-token lookahead: telling
    /// `CREATE INDEX ...` (DDL) apart from a `CREATE (...)` write clause — see
    /// [`Parser::parse_statement_body`].
    fn peek_kind_at(&self, offset: usize) -> Option<&TokenKind> {
        self.tokens.get(self.pos + offset).map(|t| &t.kind)
    }

    fn advance(&mut self) -> Token {
        let tok = self.current().clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }

    /// Consume the current token if it matches `kind`, without erroring either way.
    fn eat(&mut self, kind: &TokenKind) -> bool {
        if self.peek() == kind {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_kind(&mut self, kind: &TokenKind) -> Result<Span, ParseError> {
        if self.peek() == kind {
            Ok(self.advance().span)
        } else {
            Err(ParseError::UnexpectedToken {
                expected: format!("{kind:?}"),
                found: self.peek().clone(),
                span: self.peek_span(),
            })
        }
    }

    /// Whether the current token is `word`, one that is a keyword only where it is looked for.
    fn peek_word(&self, word: &str) -> bool {
        matches!(self.peek(), TokenKind::Ident(name) if name.eq_ignore_ascii_case(word))
    }

    fn eat_word(&mut self, word: &str) -> bool {
        let found = self.peek_word(word);
        if found {
            self.advance();
        }
        found
    }

    /// The error for the current token where `expected` should be.
    fn expected(&self, expected: &str) -> ParseError {
        ParseError::UnexpectedToken {
            expected: expected.to_string(),
            found: self.peek().clone(),
            span: self.peek_span(),
        }
    }

    fn expect_ident(&mut self) -> Result<(String, usize), ParseError> {
        match self.peek().clone() {
            TokenKind::Ident(name) => {
                let span = self.advance().span;
                Ok((name, span.end))
            }
            other => Err(ParseError::UnexpectedToken {
                expected: "an identifier".to_string(),
                found: other,
                span: self.peek_span(),
            }),
        }
    }

    /// The Pratt loop: parse a prefix/primary, then repeatedly fold in infix continuations whose
    /// binding power is `>= min_bp`. A binary op's right-hand recursive call uses `left_bp + 1`,
    /// which is what makes every binary operator here left-associative (`a - b - c` is
    /// `(a - b) - c`).
    ///
    /// Depth-guarded (see [`MAX_EXPR_DEPTH`]): every recursive descent — parens, prefix-operator
    /// chains, function-call/list-literal arguments — passes back through this entry point, so one
    /// counter here bounds all of them. The counter is incremented/decremented around the real work
    /// (not inside it), so it decrements on every exit path, including an early `?` return.
    pub(crate) fn parse_expr_bp(&mut self, min_bp: u8) -> Result<Expr, ParseError> {
        Ok(self.parse_expr_node(min_bp)?.0)
    }

    /// [`Parser::parse_expr_bp`], with the height of the tree it built.
    fn parse_expr_node(&mut self, min_bp: u8) -> Result<(Expr, usize), ParseError> {
        self.depth += 1;
        let result = if self.depth > MAX_EXPR_DEPTH {
            Err(ParseError::NestingTooDeep {
                span: self.peek_span(),
                limit: MAX_EXPR_DEPTH,
                bound: "levels of nested expression",
            })
        } else {
            self.parse_expr_bp_impl(min_bp)
        };
        self.depth -= 1;
        result
    }

    fn parse_expr_bp_impl(&mut self, min_bp: u8) -> Result<(Expr, usize), ParseError> {
        let (mut lhs, mut height) = self.parse_prefix()?;

        loop {
            let at = self.peek_span();
            (lhs, height) = match self.peek() {
                TokenKind::Or if bp::OR >= min_bp => {
                    self.chain((lhs, height), BinaryOp::Or, bp::OR)?
                }
                TokenKind::And if bp::AND >= min_bp => {
                    self.chain((lhs, height), BinaryOp::And, bp::AND)?
                }
                TokenKind::Eq if bp::COMPARISON >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Eq, bp::COMPARISON)?
                }
                TokenKind::Neq if bp::COMPARISON >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Neq, bp::COMPARISON)?
                }
                TokenKind::Lt if bp::COMPARISON >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Lt, bp::COMPARISON)?
                }
                TokenKind::Lte if bp::COMPARISON >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Lte, bp::COMPARISON)?
                }
                TokenKind::Gt if bp::COMPARISON >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Gt, bp::COMPARISON)?
                }
                TokenKind::Gte if bp::COMPARISON >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Gte, bp::COMPARISON)?
                }
                TokenKind::Plus if bp::ADDITIVE >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Add, bp::ADDITIVE)?
                }
                TokenKind::Minus if bp::ADDITIVE >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Sub, bp::ADDITIVE)?
                }
                TokenKind::Star if bp::MULTIPLICATIVE >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Mul, bp::MULTIPLICATIVE)?
                }
                TokenKind::Slash if bp::MULTIPLICATIVE >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Div, bp::MULTIPLICATIVE)?
                }
                TokenKind::Percent if bp::MULTIPLICATIVE >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Mod, bp::MULTIPLICATIVE)?
                }
                TokenKind::Contains if bp::COMPARISON >= min_bp => {
                    self.binary_op((lhs, height), BinaryOp::Contains, bp::COMPARISON)?
                }
                TokenKind::Starts if bp::COMPARISON >= min_bp => {
                    self.advance();
                    self.expect_kind(&TokenKind::With)?;
                    let (rhs, rhs_height) = self.parse_expr_node(bp::COMPARISON + 1)?;
                    let height = self.above(height.max(rhs_height), at)?;
                    (self.combine(lhs, BinaryOp::StartsWith, rhs), height)
                }
                TokenKind::Ends if bp::COMPARISON >= min_bp => {
                    self.advance();
                    self.expect_kind(&TokenKind::With)?;
                    let (rhs, rhs_height) = self.parse_expr_node(bp::COMPARISON + 1)?;
                    let height = self.above(height.max(rhs_height), at)?;
                    (self.combine(lhs, BinaryOp::EndsWith, rhs), height)
                }
                TokenKind::In if bp::COMPARISON >= min_bp => {
                    self.advance();
                    let (list, list_height) = self.parse_expr_node(bp::COMPARISON + 1)?;
                    let height = self.above(height.max(list_height), at)?;
                    let span = Span::new(lhs.span.start, list.span.end);
                    let kind = ExprKind::InList {
                        expr: Box::new(lhs),
                        list: Box::new(list),
                    };
                    (Expr { kind, span }, height)
                }
                TokenKind::Is if bp::COMPARISON >= min_bp => {
                    self.advance();
                    let negated = self.eat(&TokenKind::Not);
                    let end = self.expect_kind(&TokenKind::Null)?.end;
                    let height = self.above(height, at)?;
                    let span = Span::new(lhs.span.start, end);
                    let kind = ExprKind::IsNull {
                        expr: Box::new(lhs),
                        negated,
                    };
                    (Expr { kind, span }, height)
                }
                _ => break,
            };
        }

        Ok((lhs, height))
    }

    /// The height of a node over a child `child` high, or the error at `span` if that is too high.
    fn above(&self, child: usize, span: Span) -> Result<usize, ParseError> {
        Self::within_height(child + 1, span)
    }

    fn within_height(height: usize, span: Span) -> Result<usize, ParseError> {
        if height > MAX_EXPR_HEIGHT {
            Err(ParseError::NestingTooDeep {
                span,
                limit: MAX_EXPR_HEIGHT,
                bound: "levels of operators in one expression",
            })
        } else {
            Ok(height)
        }
    }

    /// A whole run of one of `AND` and `OR`, joined as a balanced tree.
    fn chain(
        &mut self,
        first: (Expr, usize),
        op: BinaryOp,
        left_bp: u8,
    ) -> Result<(Expr, usize), ParseError> {
        let at = self.peek_span();
        let token = self.peek().clone();
        let mut operands = vec![first];
        while self.eat(&token) {
            operands.push(self.parse_expr_node(left_bp + 1)?);
        }
        let (expr, height) = balanced_chain(op, operands);
        Ok((expr, Self::within_height(height, at)?))
    }

    /// Consume a one-token infix operator, parse its right-hand side at `left_bp + 1`
    /// (left-associative), and combine.
    fn binary_op(
        &mut self,
        (lhs, height): (Expr, usize),
        op: BinaryOp,
        left_bp: u8,
    ) -> Result<(Expr, usize), ParseError> {
        let at = self.advance().span;
        let (rhs, rhs_height) = self.parse_expr_node(left_bp + 1)?;
        let height = self.above(height.max(rhs_height), at)?;
        Ok((self.combine(lhs, op, rhs), height))
    }

    fn combine(&self, lhs: Expr, op: BinaryOp, rhs: Expr) -> Expr {
        let span = Span::new(lhs.span.start, rhs.span.end);
        Expr {
            kind: ExprKind::Binary {
                op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
            },
            span,
        }
    }

    /// Prefix operators (`NOT`, unary `-`), falling through to [`Parser::parse_postfix_primary`].
    fn parse_prefix(&mut self) -> Result<(Expr, usize), ParseError> {
        match self.peek() {
            TokenKind::Not => {
                let at = self.advance().span;
                let (operand, height) = self.parse_expr_node(bp::NOT_OPERAND)?;
                let height = self.above(height, at)?;
                let span = Span::new(at.start, operand.span.end);
                let kind = ExprKind::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(operand),
                };
                Ok((Expr { kind, span }, height))
            }
            TokenKind::Minus => {
                let at = self.advance().span;
                let (operand, height) = self.parse_expr_node(bp::UNARY_OPERAND)?;
                let height = self.above(height, at)?;
                let span = Span::new(at.start, operand.span.end);
                let kind = ExprKind::Unary {
                    op: UnaryOp::Neg,
                    expr: Box::new(operand),
                };
                Ok((Expr { kind, span }, height))
            }
            _ => self.parse_postfix_primary(),
        }
    }

    /// A primary atom, then any number of trailing `.key` / `:Label` postfixes — these bind
    /// directly to the atom regardless of any surrounding operator's precedence (e.g. `-a.b` is
    /// `-(a.b)`, since the postfix loop runs *before* [`Parser::parse_prefix`] wraps its result).
    fn parse_postfix_primary(&mut self) -> Result<(Expr, usize), ParseError> {
        let (mut e, mut height) = self.parse_primary()?;
        loop {
            let at = self.peek_span();
            match self.peek() {
                TokenKind::Dot => {
                    height = self.above(height, at)?;
                    self.advance();
                    let (name, end) = self.expect_ident()?;
                    let start = e.span.start;
                    e = Expr {
                        kind: ExprKind::PropertyAccess(Box::new(e), name),
                        span: Span::new(start, end),
                    };
                }
                TokenKind::Colon => {
                    height = self.above(height, at)?;
                    let start = e.span.start;
                    let mut labels = Vec::new();
                    let mut end = e.span.end;
                    while matches!(self.peek(), TokenKind::Colon) {
                        self.advance();
                        let (name, name_end) = self.expect_ident()?;
                        labels.push(name);
                        end = name_end;
                    }
                    e = Expr {
                        kind: ExprKind::LabelTest(Box::new(e), labels),
                        span: Span::new(start, end),
                    };
                }
                _ => break,
            }
        }
        Ok((e, height))
    }

    fn parse_primary(&mut self) -> Result<(Expr, usize), ParseError> {
        let tok = self.current().clone();
        match tok.kind {
            TokenKind::Int(i) => {
                self.advance();
                Ok((
                    Expr {
                        kind: ExprKind::Literal(grax_core::Value::Int(i)),
                        span: tok.span,
                    },
                    1,
                ))
            }
            TokenKind::Float(f) => {
                self.advance();
                Ok((
                    Expr {
                        kind: ExprKind::Literal(grax_core::Value::Float(f)),
                        span: tok.span,
                    },
                    1,
                ))
            }
            TokenKind::Str(s) => {
                self.advance();
                Ok((
                    Expr {
                        kind: ExprKind::Literal(grax_core::Value::Str(s)),
                        span: tok.span,
                    },
                    1,
                ))
            }
            TokenKind::Bool(b) => {
                self.advance();
                Ok((
                    Expr {
                        kind: ExprKind::Literal(grax_core::Value::Bool(b)),
                        span: tok.span,
                    },
                    1,
                ))
            }
            TokenKind::Null => {
                self.advance();
                Ok((
                    Expr {
                        kind: ExprKind::Literal(grax_core::Value::Null),
                        span: tok.span,
                    },
                    1,
                ))
            }
            TokenKind::Param(name) => {
                self.advance();
                Ok((
                    Expr {
                        kind: ExprKind::Parameter(name),
                        span: tok.span,
                    },
                    1,
                ))
            }
            TokenKind::Ident(name) => {
                self.advance();
                if name.eq_ignore_ascii_case("case") && self.opens_case() {
                    self.parse_case(tok.span)
                } else if matches!(self.peek(), TokenKind::LParen) {
                    self.parse_function_call(name, tok.span.start)
                } else {
                    let kind = ExprKind::Variable(name);
                    Ok((
                        Expr {
                            kind,
                            span: tok.span,
                        },
                        1,
                    ))
                }
            }
            TokenKind::LParen => {
                self.advance();
                let (inner, height) = self.parse_expr_node(0)?;
                let end = self.expect_kind(&TokenKind::RParen)?.end;
                // No separate "parenthesized" AST node -- parens are pure grouping, so the
                // returned expression keeps `inner`'s kind unchanged. Its *span* is widened to
                // cover the parens themselves (not just `inner`'s original tighter span), so an
                // error reported against this node points at `(...)`, not just its interior. This
                // only touches the span on the node the parens directly wrap; nested children keep
                // their own original (narrower) spans, so the parent-contains-child span invariant
                // still holds.
                let Expr { kind, .. } = inner;
                let span = Span::new(tok.span.start, end);
                Ok((Expr { kind, span }, height))
            }
            TokenKind::LBracket => self.parse_list_literal(tok.span.start),
            other => Err(ParseError::UnexpectedToken {
                expected: "an expression".to_string(),
                found: other,
                span: tok.span,
            }),
        }
    }

    /// Whether the word `case`, just consumed, opens a `CASE`: only before a token that can start
    /// an expression and cannot follow one, or `(` or `[`. Otherwise it is a name, as in
    /// `case - 1`, `case.x` or `case IN l`.
    fn opens_case(&self) -> bool {
        matches!(
            self.peek(),
            TokenKind::Int(_)
                | TokenKind::Float(_)
                | TokenKind::Str(_)
                | TokenKind::Bool(_)
                | TokenKind::Null
                | TokenKind::Param(_)
                | TokenKind::Ident(_)
                | TokenKind::LParen
                | TokenKind::LBracket
                | TokenKind::Not
        )
    }

    /// The rest of the `CASE` whose first word is at `case`. `WHEN`, `THEN`, `ELSE` and `END` are
    /// words of it only where this looks for them; where an expression starts they are names,
    /// except that `WHEN` directly after `CASE` means there is no operand.
    fn parse_case(&mut self, case: Span) -> Result<(Expr, usize), ParseError> {
        let mut height = 0;
        let operand = if self.peek_word("WHEN") {
            None
        } else {
            Some(Box::new(self.parse_case_part(&mut height)?))
        };
        if !self.eat_word("WHEN") {
            return Err(self.expected("WHEN"));
        }
        let mut branches = Vec::new();
        loop {
            let when = self.parse_case_part(&mut height)?;
            if !self.eat_word("THEN") {
                return Err(self.expected("THEN"));
            }
            branches.push((when, self.parse_case_part(&mut height)?));
            if !self.eat_word("WHEN") {
                break;
            }
        }
        let otherwise = if self.eat_word("ELSE") {
            Some(Box::new(self.parse_case_part(&mut height)?))
        } else {
            None
        };
        let end = self.peek_span().end;
        if !self.eat_word("END") {
            return Err(self.expected(if otherwise.is_some() {
                "END"
            } else {
                "WHEN, ELSE or END"
            }));
        }
        let height = self.above(height, case)?;
        let kind = ExprKind::Case {
            operand,
            branches,
            otherwise,
        };
        let span = Span::new(case.start, end);
        Ok((Expr { kind, span }, height))
    }

    /// One expression of a `CASE`, raising `height` to its own if that is taller.
    fn parse_case_part(&mut self, height: &mut usize) -> Result<Expr, ParseError> {
        let (part, part_height) = self.parse_expr_node(0)?;
        *height = (*height).max(part_height);
        Ok(part)
    }

    /// `name(args)`. A lone `*` argument (`count(*)`) is mutually exclusive with an ordinary
    /// comma-separated argument list — `foo(*, x)` is a parse error, not a mixed argument list.
    fn parse_function_call(
        &mut self,
        name: String,
        start: usize,
    ) -> Result<(Expr, usize), ParseError> {
        // A known function is named in any case, and held as `bind` spells it.
        let known = SCALAR_FUNCTIONS.iter().chain(AGGREGATE_FUNCTIONS);
        let name = match known.into_iter().find(|f| f.eq_ignore_ascii_case(&name)) {
            Some(known) => known.to_string(),
            None => name,
        };
        let at = self.expect_kind(&TokenKind::LParen)?;
        let mut args = Vec::new();
        let mut height = 0;
        if matches!(self.peek(), TokenKind::Star) {
            let star_span = self.peek_span();
            self.advance();
            args.push(Expr {
                kind: ExprKind::Wildcard,
                span: star_span,
            });
            height = 1;
        } else if !matches!(self.peek(), TokenKind::RParen) {
            loop {
                let (arg, arg_height) = self.parse_expr_node(0)?;
                height = height.max(arg_height);
                args.push(arg);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        let end = self.expect_kind(&TokenKind::RParen)?.end;
        let height = self.above(height, at)?;
        let kind = ExprKind::FunctionCall { name, args };
        let span = Span::new(start, end);
        Ok((Expr { kind, span }, height))
    }

    /// `[expr, expr, …]`, including empty `[]`.
    fn parse_list_literal(&mut self, start: usize) -> Result<(Expr, usize), ParseError> {
        let at = self.expect_kind(&TokenKind::LBracket)?;
        let mut items = Vec::new();
        let mut height = 0;
        if !matches!(self.peek(), TokenKind::RBracket) {
            loop {
                let (item, item_height) = self.parse_expr_node(0)?;
                height = height.max(item_height);
                items.push(item);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        let end = self.expect_kind(&TokenKind::RBracket)?.end;
        let height = self.above(height, at)?;
        let kind = ExprKind::ListLiteral(items);
        let span = Span::new(start, end);
        Ok((Expr { kind, span }, height))
    }

    // ============================================================================================
    // Slice 3/4: statement-level grammar (MATCH/WHERE/RETURN/WITH/DDL). Reuses parse_expr_bp
    // wherever a clause embeds an expression (property-map values, WHERE, RETURN/WITH projections,
    // ORDER BY/SKIP/LIMIT).
    // ============================================================================================

    /// Dispatches on the leading keyword to the statement kind it starts. `CREATE INDEX ON
    /// :Label(prop)` is the only shape where `CREATE` means DDL — every other `CREATE` is a write
    /// clause's pattern list, which always starts with `(` right after the keyword, so a plain
    /// two-token lookahead disambiguates the two with no real ambiguity (a valid `CreateClause`
    /// pattern can never start with the `Index` token). `DROP` is unambiguous — v1 has no other
    /// `DROP`-led construct. Anything else falls through to [`Parser::parse_query`].
    fn parse_statement_body(&mut self) -> Result<Statement, ParseError> {
        if matches!(self.peek(), TokenKind::Create)
            && matches!(self.peek_kind_at(1), Some(TokenKind::Index))
        {
            return Ok(Statement::CreateIndex(self.parse_create_index()?));
        }
        match self.peek() {
            TokenKind::Drop => Ok(Statement::DropIndex(self.parse_drop_index()?)),
            _ => Ok(Statement::Query(Box::new(self.parse_query()?))),
        }
    }

    /// `((UNWIND expr AS name)? MATCH* WriteClause* WITH ...)* (UNWIND expr AS name)? MATCH*
    /// WriteClause* (RETURN ... | ε)` — zero or more `WITH`-terminated segments, then a final part,
    /// each optionally opened by `UNWIND` at exactly ADR-082's two reserved positions (leading in
    /// the query's first segment, or immediately after any earlier `WITH` — every non-terminal
    /// [`Segment`], not only the final part, can carry its own opening `UNWIND` — see
    /// [`Parser::parse_segment_opening_unwind`]). Each part's
    /// `RETURN` is mandatory unless that part has at least one write clause (openCypher's own
    /// `ReadingClause* UpdatingClause* Return? ` shape — see [`Query::return_clause`]'s doc for
    /// why). A part's `MATCH`* may be empty, including the very first (`RETURN 1`, `WITH 1 AS x
    /// RETURN x`, and `CREATE (n)` are all valid — see [`Query`]'s doc for why slice 3's "at least
    /// one `MATCH`" restriction is lifted here).
    fn parse_query(&mut self) -> Result<Query, ParseError> {
        let start = self.peek_span().start;
        let mut segments = Vec::new();
        loop {
            let seg_start = self.peek_span().start;
            let unwind = self.parse_segment_opening_unwind()?;
            let matches = self.parse_match_clauses()?;
            let writes = self.parse_write_clauses()?;
            if matches!(self.peek(), TokenKind::With) {
                // This part, and the one the `WITH` opens.
                if segments.len() + 2 > MAX_PARTS {
                    return Err(ParseError::NestingTooDeep {
                        span: self.peek_span(),
                        limit: MAX_PARTS,
                        bound: "query parts",
                    });
                }
                let with_clause = self.parse_with_clause()?;
                let end = with_clause.span.end;
                segments.push(Segment {
                    unwind,
                    matches,
                    writes,
                    with_clause,
                    span: Span::new(seg_start, end),
                });
                continue;
            }
            let (return_clause, end) = if matches!(self.peek(), TokenKind::Return) {
                let r = self.parse_return_clause()?;
                let end = r.span.end;
                (Some(r), end)
            } else if let Some(last_write) = writes.last() {
                (None, last_write.span().end)
            } else {
                // No RETURN and no write clause to let the part end without one -- surface the
                // same located error `expect_kind` would, naming what was actually expected.
                return Err(self.expect_kind(&TokenKind::Return).unwrap_err());
            };
            return Ok(Query {
                segments,
                unwind,
                matches,
                writes,
                return_clause,
                span: Span::new(start, end),
            });
        }
    }

    /// `(UNWIND expr AS name)?` — parses this part/segment's own opening generator if present.
    /// Called exactly once per `parse_query` loop iteration, immediately before
    /// `parse_match_clauses`: on the loop's first iteration that call site is the query's leading
    /// position, and on every later iteration it is immediately after the previous segment's
    /// `WITH` — together, ADR-082's exact two reserved `UNWIND` positions, with no separate
    /// position-tracking state needed. `source` is parsed with the ordinary expression parser;
    /// the binder refuses an aggregate in it; the parser does not
    /// look.
    fn parse_segment_opening_unwind(&mut self) -> Result<Option<UnwindClause>, ParseError> {
        if !matches!(self.peek(), TokenKind::Unwind) {
            return Ok(None);
        }
        let start = self.expect_kind(&TokenKind::Unwind)?.start;
        let source = self.parse_expr_bp(0)?;
        self.expect_kind(&TokenKind::As)?;
        let name_start = self.peek_span().start;
        let (name, name_end) = self.expect_ident()?;
        Ok(Some(UnwindClause {
            source,
            name,
            name_span: Span::new(name_start, name_end),
            span: Span::new(start, name_end),
        }))
    }

    /// `MATCH`*, erroring immediately if a rejected-in-v1 clause keyword starts what would
    /// otherwise be the next `MATCH` — shared by every part (slice 3 had exactly one part, so this
    /// loop lived inline in `parse_query`; slice 4 factors it out to run once per segment).
    ///
    /// `UNWIND` has no arm here: `parse_query` already calls `parse_segment_opening_unwind` once,
    /// immediately before this function, at exactly ADR-082's two reserved positions — so a leading
    /// `Unwind` never reaches this loop's first iteration. `Unwind` seen on a *later* iteration
    /// (after at least one `MATCH` already consumed this segment) is not a reserved position; with
    /// no arm to intercept it, it falls through to the ordinary `_ => break` arm, letting the
    /// surrounding grammar reject it structurally rather than reporting it as a recognized
    /// generator position.
    fn parse_match_clauses(&mut self) -> Result<Vec<MatchClause>, ParseError> {
        let mut matches = Vec::new();
        loop {
            match self.peek() {
                TokenKind::Match => {
                    let first = matches.is_empty();
                    matches.push(self.parse_match_clause(first)?);
                }
                TokenKind::Merge => return Err(self.unsupported_clause_error("MERGE")),
                TokenKind::Call => return Err(self.unsupported_clause_error("CALL")),
                TokenKind::Optional => return Err(self.unsupported_clause_error("OPTIONAL")),
                _ => break,
            }
        }
        Ok(matches)
    }

    /// `(CREATE | SET | REMOVE | DELETE | DETACH DELETE)*`, in any order/count, run immediately
    /// after this part's `MATCH`* — mirrors openCypher's `UpdatingClause*` (any mix of updating
    /// clause kinds, but always *after* every reading clause in the same part). A `MATCH` here
    /// means the part tried to go back to reading without a `WITH` boundary
    /// ([`ParseError::ReadAfterWrite`]); the same rejected-in-v1 keywords `parse_match_clauses`
    /// checks are checked again here, since `MERGE` in particular is itself an updating clause in
    /// real Cypher and can appear in this position rather than the reading-clause one. `UNWIND` is
    /// deliberately **not** checked here: this function only ever runs after
    /// `parse_match_clauses` has already returned for the same segment, so by construction this
    /// position is never one of ADR-082's two reserved `UNWIND` positions (Core-P6B sub-slice 1a)
    /// — an `UNWIND` here falls through to the ordinary `_ => break` arm and is rejected by
    /// whatever structural grammar error naturally follows.
    fn parse_write_clauses(&mut self) -> Result<Vec<WriteClause>, ParseError> {
        let mut writes = Vec::new();
        loop {
            if matches!(
                self.peek(),
                TokenKind::Create
                    | TokenKind::Set
                    | TokenKind::Remove
                    | TokenKind::Delete
                    | TokenKind::Detach
            ) {
                self.count_operator()?;
            }
            match self.peek() {
                TokenKind::Create => writes.push(WriteClause::Create(self.parse_create_clause()?)),
                TokenKind::Set => writes.push(WriteClause::Set(self.parse_set_clause()?)),
                TokenKind::Remove => writes.push(WriteClause::Remove(self.parse_remove_clause()?)),
                TokenKind::Delete | TokenKind::Detach => {
                    writes.push(WriteClause::Delete(self.parse_delete_clause()?))
                }
                TokenKind::Match => {
                    return Err(ParseError::ReadAfterWrite {
                        span: self.peek_span(),
                    })
                }
                TokenKind::Merge => return Err(self.unsupported_clause_error("MERGE")),
                TokenKind::Call => return Err(self.unsupported_clause_error("CALL")),
                TokenKind::Optional => return Err(self.unsupported_clause_error("OPTIONAL")),
                _ => break,
            }
        }
        Ok(writes)
    }

    /// Counts the operator that starts at the current token — see [`MAX_OPERATORS`].
    fn count_operator(&mut self) -> Result<(), ParseError> {
        self.operators += 1;
        if self.operators > MAX_OPERATORS {
            return Err(ParseError::NestingTooDeep {
                span: self.peek_span(),
                limit: MAX_OPERATORS,
                bound: "pattern steps, separate paths and write clauses",
            });
        }
        Ok(())
    }

    fn unsupported_clause_error(&self, keyword: &'static str) -> ParseError {
        ParseError::UnsupportedClause {
            keyword,
            span: self.peek_span(),
        }
    }

    /// `MATCH path (, path)* (WHERE expr)?`.
    ///
    /// `first` says this is the part's first `MATCH`, whose first path alone costs nothing
    /// without a relationship — see [`MAX_OPERATORS`].
    fn parse_match_clause(&mut self, first: bool) -> Result<MatchClause, ParseError> {
        let start = self.expect_kind(&TokenKind::Match)?.start;
        let mut patterns = Vec::new();
        loop {
            let at = self.peek_span();
            let before = self.operators;
            patterns.push(self.parse_pattern_path(true)?);
            if self.operators == before && !(first && patterns.len() == 1) {
                self.operators += 1;
                if self.operators > MAX_OPERATORS {
                    return Err(ParseError::NestingTooDeep {
                        span: at,
                        limit: MAX_OPERATORS,
                        bound: "pattern steps, separate paths and write clauses",
                    });
                }
            }
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        let mut end = patterns.last().expect("at least one pattern").span.end;
        let where_clause = if self.eat(&TokenKind::Where) {
            let expr = self.parse_expr_bp(0)?;
            end = expr.span.end;
            Some(expr)
        } else {
            None
        };
        Ok(MatchClause {
            patterns,
            where_clause,
            span: Span::new(start, end),
        })
    }

    /// `node (rel node)*` — the loop continues exactly as long as the next token can start a
    /// relationship pattern (`-` or `<`), which is what lets this stop cleanly at whatever
    /// terminates the pattern (`WHERE`, `,`, `RETURN`, `EOF`, …) without look-ahead past one token.
    ///
    /// `counted` counts each relationship as an operator, which a `CREATE` path's are not.
    fn parse_pattern_path(&mut self, counted: bool) -> Result<PatternPath, ParseError> {
        let start_node = self.parse_node_pattern()?;
        let span_start = start_node.span.start;
        let mut end = start_node.span.end;
        let mut steps = Vec::new();
        while matches!(self.peek(), TokenKind::Minus | TokenKind::Lt) {
            if counted {
                self.count_operator()?;
            }
            let rel = self.parse_rel_pattern()?;
            let node = self.parse_node_pattern()?;
            end = node.span.end;
            steps.push((rel, node));
        }
        Ok(PatternPath {
            start: start_node,
            steps,
            span: Span::new(span_start, end),
        })
    }

    /// `(variable? :Label* propMap?)`.
    fn parse_node_pattern(&mut self) -> Result<NodePattern, ParseError> {
        let start = self.expect_kind(&TokenKind::LParen)?.start;
        let variable = self.eat_ident_if_present();
        let mut labels = Vec::new();
        while self.eat(&TokenKind::Colon) {
            let (name, _) = self.expect_ident()?;
            labels.push(name);
        }
        let props = if matches!(self.peek(), TokenKind::LBrace) {
            self.parse_prop_map()?
        } else {
            Vec::new()
        };
        let end = self.expect_kind(&TokenKind::RParen)?.end;
        Ok(NodePattern {
            variable,
            labels,
            props,
            span: Span::new(start, end),
        })
    }

    /// `(<-|-) [ variable? (:Type)? (*var_length)? propMap? ] (->|-)`, or `-->`, `<--`, `--` for
    /// empty brackets. Direction comes from which arrowhead(s), if any, were present; `<-[...]->}`
    /// (both) is a clean parse error, not a silently-picked direction.
    fn parse_rel_pattern(&mut self) -> Result<RelPattern, ParseError> {
        let start = self.peek_span().start;
        let has_incoming_arrow = self.eat(&TokenKind::Lt);
        self.expect_kind(&TokenKind::Minus)?;
        let mut variable = None;
        let mut rel_type = None;
        let mut var_length = None;
        let mut props = Vec::new();
        // A second `-` at once is the short form, the same as empty brackets.
        if !matches!(self.peek(), TokenKind::Minus) {
            self.expect_kind(&TokenKind::LBracket)?;
            variable = self.eat_ident_if_present();
            if self.eat(&TokenKind::Colon) {
                rel_type = Some(self.expect_ident()?.0);
            }
            if self.eat(&TokenKind::Star) {
                var_length = Some(self.parse_var_length()?);
            }
            if matches!(self.peek(), TokenKind::LBrace) {
                props = self.parse_prop_map()?;
            }
            self.expect_kind(&TokenKind::RBracket)?;
        }
        let minus_span = self.expect_kind(&TokenKind::Minus)?;
        let mut end = minus_span.end;
        let has_outgoing_arrow = matches!(self.peek(), TokenKind::Gt);
        if has_outgoing_arrow {
            end = self.advance().span.end;
        }
        let span = Span::new(start, end);
        let direction = match (has_incoming_arrow, has_outgoing_arrow) {
            (true, false) => Direction::Incoming,
            (false, true) => Direction::Outgoing,
            (false, false) => Direction::Either,
            (true, true) => {
                return Err(ParseError::UnexpectedToken {
                    expected: "a single relationship direction, not both '<-' and '->'".to_string(),
                    found: TokenKind::Gt,
                    span,
                });
            }
        };
        Ok(RelPattern {
            variable,
            rel_type,
            direction,
            var_length,
            props,
            span,
        })
    }

    /// The content after `*`: bare (`*`), exact (`*N`), or ranged (`*N..`/`*..M`/`*N..M`).
    fn parse_var_length(&mut self) -> Result<VarLength, ParseError> {
        let min = self.eat_int_if_present();
        if self.eat(&TokenKind::DotDot) {
            let max = self.eat_int_if_present();
            Ok(VarLength { min, max })
        } else {
            // No `..`: a bare `*` (min is None, so max stays None too) or an exact count `*N`
            // (min = max = N).
            Ok(VarLength { min, max: min })
        }
    }

    /// `{ key: expr (, key: expr)* }`, including empty `{}`.
    fn parse_prop_map(&mut self) -> Result<Vec<(String, Expr)>, ParseError> {
        self.expect_kind(&TokenKind::LBrace)?;
        let mut props = Vec::new();
        if !matches!(self.peek(), TokenKind::RBrace) {
            loop {
                let (key, _) = self.expect_ident()?;
                self.expect_kind(&TokenKind::Colon)?;
                let value = self.parse_expr_bp(0)?;
                props.push((key, value));
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect_kind(&TokenKind::RBrace)?;
        Ok(props)
    }

    /// `CREATE path (, path)*`.
    fn parse_create_clause(&mut self) -> Result<CreateClause, ParseError> {
        let start = self.expect_kind(&TokenKind::Create)?.start;
        let mut patterns = vec![self.parse_pattern_path(false)?];
        while self.eat(&TokenKind::Comma) {
            patterns.push(self.parse_pattern_path(false)?);
        }
        let end = patterns.last().expect("at least one pattern").span.end;
        Ok(CreateClause {
            patterns,
            span: Span::new(start, end),
        })
    }

    /// `SET item (, item)*`.
    fn parse_set_clause(&mut self) -> Result<SetClause, ParseError> {
        let start = self.expect_kind(&TokenKind::Set)?.start;
        let mut items = vec![self.parse_set_item()?];
        while self.eat(&TokenKind::Comma) {
            items.push(self.parse_set_item()?);
        }
        let end = items.last().expect("at least one SET item").span().end;
        Ok(SetClause {
            items,
            span: Span::new(start, end),
        })
    }

    /// `variable.key = expr`, `variable:Label(:Label)*`, `variable = {key: expr, …}`, or
    /// `variable += {key: expr, …}` — see [`SetItem`]'s doc for the map forms' ADR-069 semantics.
    fn parse_set_item(&mut self) -> Result<SetItem, ParseError> {
        let start = self.peek_span().start;
        let (variable, _) = self.expect_ident()?;
        match self.peek() {
            TokenKind::Dot => {
                self.advance();
                let (key, _) = self.expect_ident()?;
                self.expect_kind(&TokenKind::Eq)?;
                let value = self.parse_expr_bp(0)?;
                let end = value.span.end;
                Ok(SetItem::Property {
                    variable,
                    key,
                    value,
                    span: Span::new(start, end),
                })
            }
            TokenKind::Colon => {
                let mut labels = Vec::new();
                let mut end = start;
                while self.eat(&TokenKind::Colon) {
                    let (name, name_end) = self.expect_ident()?;
                    labels.push(name);
                    end = name_end;
                }
                Ok(SetItem::Label {
                    variable,
                    labels,
                    span: Span::new(start, end),
                })
            }
            TokenKind::Eq => {
                self.advance();
                let props = self.parse_prop_map()?;
                let end = self.last_span().end;
                Ok(SetItem::ReplaceProperties {
                    variable,
                    props,
                    span: Span::new(start, end),
                })
            }
            TokenKind::PlusEq => {
                self.advance();
                let props = self.parse_prop_map()?;
                let end = self.last_span().end;
                Ok(SetItem::MergeProperties {
                    variable,
                    props,
                    span: Span::new(start, end),
                })
            }
            other => Err(ParseError::UnexpectedToken {
                expected: "'.', ':', '=', or '+=' after a SET target variable".to_string(),
                found: other.clone(),
                span: self.peek_span(),
            }),
        }
    }

    /// `REMOVE item (, item)*`.
    fn parse_remove_clause(&mut self) -> Result<RemoveClause, ParseError> {
        let start = self.expect_kind(&TokenKind::Remove)?.start;
        let mut items = vec![self.parse_remove_item()?];
        while self.eat(&TokenKind::Comma) {
            items.push(self.parse_remove_item()?);
        }
        let end = items.last().expect("at least one REMOVE item").span().end;
        Ok(RemoveClause {
            items,
            span: Span::new(start, end),
        })
    }

    /// `variable.key` or `variable:Label(:Label)*`.
    fn parse_remove_item(&mut self) -> Result<RemoveItem, ParseError> {
        let start = self.peek_span().start;
        let (variable, _) = self.expect_ident()?;
        match self.peek() {
            TokenKind::Dot => {
                self.advance();
                let (key, end) = self.expect_ident()?;
                Ok(RemoveItem::Property {
                    variable,
                    key,
                    span: Span::new(start, end),
                })
            }
            TokenKind::Colon => {
                let mut labels = Vec::new();
                let mut end = start;
                while self.eat(&TokenKind::Colon) {
                    let (name, name_end) = self.expect_ident()?;
                    labels.push(name);
                    end = name_end;
                }
                Ok(RemoveItem::Label {
                    variable,
                    labels,
                    span: Span::new(start, end),
                })
            }
            other => Err(ParseError::UnexpectedToken {
                expected: "'.' or ':' after a REMOVE target variable".to_string(),
                found: other.clone(),
                span: self.peek_span(),
            }),
        }
    }

    /// `(DETACH)? DELETE expr (, expr)*`.
    fn parse_delete_clause(&mut self) -> Result<DeleteClause, ParseError> {
        let start = self.peek_span().start;
        let detach = self.eat(&TokenKind::Detach);
        self.expect_kind(&TokenKind::Delete)?;
        let mut items = vec![self.parse_expr_bp(0)?];
        while self.eat(&TokenKind::Comma) {
            items.push(self.parse_expr_bp(0)?);
        }
        let end = items.last().expect("at least one DELETE target").span.end;
        Ok(DeleteClause {
            detach,
            items,
            span: Span::new(start, end),
        })
    }

    /// `RETURN DISTINCT? item (, item)* (ORDER BY item (, item)*)? (SKIP expr)? (LIMIT expr)?`.
    fn parse_return_clause(&mut self) -> Result<ReturnClause, ParseError> {
        let start = self.expect_kind(&TokenKind::Return)?.start;
        let body = self.parse_projection_body()?;
        Ok(ReturnClause {
            distinct: body.distinct,
            items: body.items,
            order_by: body.order_by,
            skip: body.skip,
            limit: body.limit,
            span: Span::new(start, body.end),
        })
    }

    /// `WITH DISTINCT? item (, item)* (ORDER BY ...)? (SKIP expr)? (LIMIT expr)? (WHERE expr)?`.
    fn parse_with_clause(&mut self) -> Result<WithClause, ParseError> {
        let start = self.expect_kind(&TokenKind::With)?.start;
        let body = self.parse_projection_body()?;
        let mut end = body.end;
        let where_clause = if self.eat(&TokenKind::Where) {
            let e = self.parse_expr_bp(0)?;
            end = e.span.end;
            Some(e)
        } else {
            None
        };
        Ok(WithClause {
            distinct: body.distinct,
            items: body.items,
            order_by: body.order_by,
            skip: body.skip,
            limit: body.limit,
            where_clause,
            span: Span::new(start, end),
        })
    }

    /// The `DISTINCT? item (, item)* (ORDER BY ...)? (SKIP expr)? (LIMIT expr)?` body shared by
    /// `RETURN` and `WITH` (they differ only in what comes before it — the keyword itself — and
    /// after — `WITH`'s trailing `WHERE`, which `RETURN` has none of).
    fn parse_projection_body(&mut self) -> Result<ProjectionBody, ParseError> {
        let distinct = self.eat(&TokenKind::Distinct);
        let mut items = vec![self.parse_return_item()?];
        while self.eat(&TokenKind::Comma) {
            items.push(self.parse_return_item()?);
        }
        let mut end = items.last().expect("at least one projection item").span.end;

        let order_by = if self.eat(&TokenKind::Order) {
            self.expect_kind(&TokenKind::By)?;
            let mut order_items = vec![self.parse_order_item()?];
            while self.eat(&TokenKind::Comma) {
                order_items.push(self.parse_order_item()?);
            }
            end = order_items
                .last()
                .expect("at least one order item")
                .span
                .end;
            order_items
        } else {
            Vec::new()
        };

        let skip = if self.eat(&TokenKind::Skip) {
            let e = self.parse_expr_bp(0)?;
            end = e.span.end;
            Some(e)
        } else {
            None
        };

        let limit = if self.eat(&TokenKind::Limit) {
            let e = self.parse_expr_bp(0)?;
            end = e.span.end;
            Some(e)
        } else {
            None
        };

        Ok(ProjectionBody {
            distinct,
            items,
            order_by,
            skip,
            limit,
            end,
        })
    }

    /// `CREATE INDEX ON :Label(prop)`.
    fn parse_create_index(&mut self) -> Result<CreateIndexStatement, ParseError> {
        let start = self.expect_kind(&TokenKind::Create)?.start;
        self.expect_kind(&TokenKind::Index)?;
        self.expect_kind(&TokenKind::On)?;
        self.expect_kind(&TokenKind::Colon)?;
        let (label, _) = self.expect_ident()?;
        self.expect_kind(&TokenKind::LParen)?;
        let (prop, _) = self.expect_ident()?;
        let end = self.expect_kind(&TokenKind::RParen)?.end;
        Ok(CreateIndexStatement {
            label,
            prop,
            span: Span::new(start, end),
        })
    }

    /// `DROP INDEX ON :Label(prop)`.
    fn parse_drop_index(&mut self) -> Result<DropIndexStatement, ParseError> {
        let start = self.expect_kind(&TokenKind::Drop)?.start;
        self.expect_kind(&TokenKind::Index)?;
        self.expect_kind(&TokenKind::On)?;
        self.expect_kind(&TokenKind::Colon)?;
        let (label, _) = self.expect_ident()?;
        self.expect_kind(&TokenKind::LParen)?;
        let (prop, _) = self.expect_ident()?;
        let end = self.expect_kind(&TokenKind::RParen)?.end;
        Ok(DropIndexStatement {
            label,
            prop,
            span: Span::new(start, end),
        })
    }

    /// `expr (AS alias)?`.
    fn parse_return_item(&mut self) -> Result<ReturnItem, ParseError> {
        let first = self.pos;
        let expr = self.parse_expr_bp(0)?;
        let start = expr.span.start;
        let mut end = expr.span.end;
        let after = self.pos;
        let alias = if self.eat(&TokenKind::As) {
            let (name, name_end) = self.expect_ident()?;
            end = name_end;
            Some(name)
        } else {
            None
        };
        let written = match alias {
            Some(_) => String::new(),
            None => column_text(self.source, &self.tokens[first..after]),
        };
        Ok(ReturnItem {
            expr,
            alias,
            written,
            span: Span::new(start, end),
        })
    }

    /// `expr (ASC|DESC)?`.
    fn parse_order_item(&mut self) -> Result<OrderItem, ParseError> {
        let expr = self.parse_expr_bp(0)?;
        let start = expr.span.start;
        let mut end = expr.span.end;
        let descending = match self.peek() {
            TokenKind::Desc => {
                end = self.advance().span.end;
                true
            }
            TokenKind::Asc => {
                end = self.advance().span.end;
                false
            }
            _ => false,
        };
        Ok(OrderItem {
            expr,
            descending,
            span: Span::new(start, end),
        })
    }

    /// Consumes and returns an identifier if the current token is one, without erroring if it
    /// isn't (unlike `expect_ident`) — for the many places a name is *optional*, e.g. an anonymous
    /// node pattern `()`.
    fn eat_ident_if_present(&mut self) -> Option<String> {
        if let TokenKind::Ident(_) = self.peek() {
            let (name, _) = self.expect_ident().expect("just matched Ident");
            Some(name)
        } else {
            None
        }
    }

    /// Same shape as `eat_ident_if_present`, for the optional integer bounds in `*min..max`.
    fn eat_int_if_present(&mut self) -> Option<i64> {
        if let TokenKind::Int(n) = *self.peek() {
            self.advance();
            Some(n)
        } else {
            None
        }
    }
}
