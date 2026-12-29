//! Statement-boundary framing against the real `grax_query` lexer's token/error/span contract
//! (ADR-005: the hand-written lexer/parser is the authoritative statement-framing mechanism, never
//! an ad hoc character scanner). [`frame_statement`] is a pure, stateless classifier over one
//! buffer; [`StatementAccumulator`] wraps it with the growing, multi-line, multi-statement buffer
//! state a shell loop needs. No I/O; no `grax`/`grax-query` API or behavior change.

use grax_query::{lex, LexError, Span, Token, TokenKind};

/// The result of framing `accumulated` against the real lexer's terminator/fault contract.
#[derive(Debug, PartialEq)]
pub enum FramedStatement {
    /// A lexer-confirmed semicolon token outside a string literal was found. `executable` is the
    /// source strictly before that token; `residual` is the source strictly after it. Neither
    /// contains the terminator itself, and `residual` may be empty or whitespace-only.
    Complete {
        executable: String,
        residual: String,
    },
    /// No terminator was found and no definitive lexical fault exists: `accumulated` is lexically
    /// valid so far (with or without a trailing incomplete construct such as an unterminated
    /// string) and requests more input.
    Pending,
    /// `accumulated` contains a definitive lexical fault with no earlier genuine terminator to
    /// rescue it. Carries the exact error a full lex of `accumulated` produced.
    Fault(LexError),
}

/// Classify `accumulated` into [`FramedStatement::Complete`], [`FramedStatement::Pending`], or
/// [`FramedStatement::Fault`] using only the public `grax_query` lexer's tokens, errors, and spans.
pub fn frame_statement(accumulated: &str) -> FramedStatement {
    match lex(accumulated) {
        Ok(tokens) => match first_semicolon(&tokens) {
            Some(span) => complete_at(accumulated, span),
            None => FramedStatement::Pending,
        },
        Err(error) => match find_earlier_terminator(accumulated) {
            Some(span) => complete_at(accumulated, span),
            None if matches!(
                error,
                LexError::UnterminatedString { .. } | LexError::UnterminatedComment { .. }
            ) =>
            {
                FramedStatement::Pending
            }
            None => FramedStatement::Fault(error),
        },
    }
}

fn first_semicolon(tokens: &[Token]) -> Option<Span> {
    tokens
        .iter()
        .find(|token| token.kind == TokenKind::Semicolon)
        .map(|token| token.span)
}

fn complete_at(accumulated: &str, terminator: Span) -> FramedStatement {
    FramedStatement::Complete {
        executable: accumulated[..terminator.start].to_string(),
        residual: accumulated[terminator.end..].to_string(),
    }
}

/// `lex` is whole-buffer and fail-fast: one failing call cannot reveal a genuine terminator that
/// appeared earlier in `accumulated`, before whatever later content caused the failure. Probe every
/// raw `;` byte in increasing position, re-lexing only the prefix ending immediately after it. If
/// that prefix lexes successfully, its final byte can only have been tokenized as
/// `TokenKind::Semicolon`: inside a string or a `/*` comment the truncated prefix fails instead,
/// and inside a `//` comment the `;` is no token. The first prefix whose last token is a semicolon
/// therefore pins the leftmost genuine terminator. Interactive statement buffers are short, so the worst-case
/// O(candidate count x buffer length) cost of this probe is not a practical concern, and it needs
/// no incremental-lexing API that `grax-query` does not already expose.
fn find_earlier_terminator(accumulated: &str) -> Option<Span> {
    for (byte_index, _) in accumulated.match_indices(';') {
        let candidate_end = byte_index + ';'.len_utf8();
        let Ok(tokens) = lex(&accumulated[..candidate_end]) else {
            continue;
        };
        let last = tokens
            .iter()
            .rev()
            .find(|token| token.kind != TokenKind::Eof);
        if matches!(last, Some(token) if token.kind == TokenKind::Semicolon) {
            return last.map(|token| token.span);
        }
    }
    None
}

/// Whether `text` holds nothing but white space and whole comments.
fn is_blank(text: &str) -> bool {
    lex(text).is_ok_and(|tokens| tokens.iter().all(|token| token.kind == TokenKind::Eof))
}

/// Whether a colon-prefixed line may be treated as a shell meta-command. `Fresh` means no
/// content but white space and comments is pending, so the next physical line may start a new statement or a
/// meta-command; `Active` means such content is pending from an earlier incomplete line,
/// so the next physical line is always more query source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccumulatorState {
    Fresh,
    Active,
}

/// The result of asking a [`StatementAccumulator`] for its next complete statement without
/// supplying new input.
#[derive(Debug, PartialEq)]
pub enum NextStatement {
    /// A statement is ready to dispatch. Call [`StatementAccumulator::next_statement`] again
    /// immediately afterward -- another complete statement may already be queued from the same
    /// physical line.
    Complete(String),
    /// No complete statement is ready; request another physical line before draining again.
    Pending,
    /// A definitive lexical fault exists in the current accumulation. `source` is the exact
    /// undispatched text the fault was found in (any earlier statement on the same input was
    /// already drained by a prior `Complete`). The accumulator is already reset to `Fresh`.
    Fault { source: String, error: LexError },
}

/// The result of asking a [`StatementAccumulator`] to finalize at real end-of-input: `run_plain_shell`
/// at real stream exhaustion, `source_file` at a sourced file's own EOF (reachable from either
/// reader, since `:source` itself has no interactive-only restriction), and `run_command`'s one-shot
/// dispatch (sub-slice 3d, Story 3) treating its single supplied line as its own "stream." The
/// terminal reader's own Ctrl-D handling is a distinct concern and never calls this.
#[derive(Debug, PartialEq)]
pub enum Finalization {
    /// No non-whitespace content is pending: ending input here is a normal, successful exit.
    Clean,
    /// Non-whitespace content is pending with no definitive lexical fault -- an unterminated
    /// lexical construct, or lexically valid source with no terminator yet, including either form
    /// left over as residual after an earlier statement on the same physical line. `source` is the
    /// exact undispatched text; the caller must diagnose it as incomplete and dispatch nothing.
    Incomplete { source: String },
}

/// Owns the growing statement buffer across physical lines and same-line residual statements.
/// Advances its internal state unconditionally on every [`StatementAccumulator::next_statement`]
/// call: a drained statement's residual becomes the new buffer regardless of what the caller later
/// does with the returned statement -- execution outcome never owns or clears this queue.
#[derive(Default)]
pub struct StatementAccumulator {
    buffer: String,
}

impl StatementAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    /// [`AccumulatorState::Fresh`] iff no content but white space and comments is pending.
    pub fn state(&self) -> AccumulatorState {
        if is_blank(&self.buffer) {
            AccumulatorState::Fresh
        } else {
            AccumulatorState::Active
        }
    }

    /// Append one physical line (without its line-ending) to the accumulation, joined to any
    /// pending content by a real `\n` so a later multi-line diagnostic can map back to the correct
    /// physical line. Does not itself attempt to extract a statement; call
    /// [`StatementAccumulator::next_statement`] afterward.
    pub fn push_line(&mut self, line: &str) {
        if !self.buffer.is_empty() {
            self.buffer.push('\n');
        }
        self.buffer.push_str(line);
    }

    /// Drain the next complete statement from the current accumulation, if any is already present,
    /// without requiring new input.
    ///
    /// A residual of white space and comments only is reset to a truly empty buffer rather than kept verbatim: kept
    /// verbatim, it would make the next `push_line` prepend a spurious `\n` before the next real
    /// statement (since the buffer would look non-empty), leaking a blank physical line into a
    /// statement the user experiences as fresh and corrupting later line-numbered diagnostics.
    pub fn next_statement(&mut self) -> NextStatement {
        match frame_statement(&self.buffer) {
            FramedStatement::Complete {
                executable,
                residual,
            } => {
                self.buffer = if is_blank(&residual) {
                    String::new()
                } else {
                    residual
                };
                NextStatement::Complete(executable)
            }
            FramedStatement::Pending => {
                // A standalone whitespace-only line must not linger in the buffer: state() already
                // reports Fresh for it (its own check trims), but if the raw bytes stayed, the next
                // push_line would see a non-empty buffer and prepend a real '\n' before the next
                // statement, permanently shifting every absolute byte offset the lexer reports for
                // it. Discarding here keeps a Fresh accumulator's buffer genuinely empty, not just
                // logically so.
                if is_blank(&self.buffer) {
                    self.buffer.clear();
                }
                NextStatement::Pending
            }
            FramedStatement::Fault(error) => {
                let source = std::mem::take(&mut self.buffer);
                NextStatement::Fault { source, error }
            }
        }
    }

    /// Classify the accumulator for the plain-reader path at real end-of-input. Never reports a
    /// definitive lexical fault: [`StatementAccumulator::next_statement`] already reports and
    /// clears that case (resetting the buffer to empty) the moment it occurs, so by the time a
    /// caller reaches real end-of-input without having read another line, only two states remain
    /// possible -- nothing pending, or something incomplete pending.
    pub fn finalize(&self) -> Finalization {
        if is_blank(&self.buffer) {
            Finalization::Clean
        } else {
            Finalization::Incomplete {
                source: self.buffer.clone(),
            }
        }
    }
}
