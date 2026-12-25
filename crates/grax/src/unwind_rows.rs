//! A bounded Rust helper over the embedded auto-commit facade (Phase 6b Slice 4, sub-slice 4i):
//! binds a caller-supplied row list as the sole `$rows` parameter and submits exactly one ordinary
//! `UNWIND $rows AS r <consumer_clause>` statement, so a caller never concatenates row *data* into
//! statement text -- only the fixed prefix and the caller's own consumer-clause text are ever
//! joined as strings; every row value travels solely through the bound parameter.
//!
//! Accepted input shape, the finite row-count limit, and empty/null/singleton behavior are the
//! `UNWIND_SUBSET_ID`/`UNWIND_LIMITS_ID`/`UNWIND_PLAN_SHAPE_ID` capabilities' own
//! (`crates/grax-query/src/capability.rs`) contract, enforced by the existing `ApplyUnwind`
//! operator (`crates/grax-traverse/src/unwind.rs`) exactly as for any other `UNWIND` statement --
//! this helper adds no independent capability table and no second semantic path. It submits one
//! ordinary auto-commit statement per call; no multi-chunk transaction promise.

use std::collections::HashMap;

use grax_core::{CancellationToken, Deadline, Diagnostic, DiagnosticSpan, StatementSuccess, Value};
use grax_query::{BindError, ExecError, LexError, ParseError, Span, DEFAULT_APPLY_UNWIND_LIMIT};
use grax_traverse::TraverseError;

use crate::{Error, Result, Session};

/// The fixed prefix every synthesized `run_unwind_rows` statement begins with. Always valid
/// grammar entirely on its own (a bare `$rows` parameter is one of `UNWIND`'s two ADR-083-admitted
/// source shapes), so no parse/bind span the engine ever produces for the synthesized statement can
/// fall strictly inside it -- every span is confined to the caller's own `consumer_clause` text,
/// shifted back by this exact byte length before any diagnostic or error crosses back out of this
/// module, since every caller (the `grax-cli` worker, a future `RemoteBackend`) only ever retains
/// `consumer_clause`, never the synthesized statement text (which this helper never logs or returns,
/// by the sub-slice's own negative contract).
const UNWIND_ROWS_PREFIX: &str = "UNWIND $rows AS r ";

impl Session<'_> {
    /// Bind `rows` as `$rows` and submit exactly one auto-commit statement
    /// `UNWIND $rows AS r <consumer_clause>`. Every row value travels through the bound parameter,
    /// never interpolated into the statement text.
    ///
    /// `rows.len()` is checked against the matrix-derived [`grax_query::DEFAULT_APPLY_UNWIND_LIMIT`]
    /// before the engine is ever invoked. An outer list above the limit is refused with
    /// `Err(Error::Exec(ExecError::Traverse(TraverseError::Cap("max_unwind_list_len"))))` -- the
    /// identical variant chain and tag the engine's own `ApplyUnwind` operator would produce for
    /// the same condition (same `ErrorCode::ResourceLimit` classification, same message), so this
    /// early rejection is an honest anticipation of the engine's own outcome, not an invented one,
    /// and it adds no new `grax::Error` variant.
    ///
    /// A call at or below the limit delegates exactly once to
    /// [`Session::run_statement_controlled_with_diagnostics`] -- the outcome-preserving,
    /// diagnostics-aware, cancellation/deadline-aware auto-commit entry point -- so ordinary typed
    /// results, errors, cancellation, deadlines, rollback, and commit truth remain the engine's own.
    pub fn run_unwind_rows(
        &self,
        rows: Vec<Value>,
        consumer_clause: &str,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<StatementSuccess> {
        if rows.len() as u64 > DEFAULT_APPLY_UNWIND_LIMIT {
            return Err(Error::Exec(ExecError::Traverse(TraverseError::Cap(
                "max_unwind_list_len",
            ))));
        }
        let src = format!("{UNWIND_ROWS_PREFIX}{consumer_clause}");
        let mut params = HashMap::with_capacity(1);
        params.insert("rows".to_string(), Value::List(rows));
        match self.run_statement_controlled_with_diagnostics(&src, params, cancel, deadline) {
            Ok(mut success) => {
                for diagnostic in &mut success.diagnostics {
                    *diagnostic = shift_diagnostic(diagnostic, UNWIND_ROWS_PREFIX.len());
                }
                Ok(success)
            }
            Err(error) => Err(shift_error_span(error, UNWIND_ROWS_PREFIX.len())),
        }
    }
}

/// Translate `span`'s byte offsets from the synthesized statement's frame into the caller's own
/// `consumer_clause`-relative frame, by subtracting the fixed prefix length. `saturating_sub` is
/// defensive only, never expected to clamp in practice (see [`UNWIND_ROWS_PREFIX`]'s own doc); the
/// `debug_assert` catches a violation in every test/debug build rather than silently mis-locating a
/// diagnostic in release.
fn shift_span(span: Span, prefix_len: usize) -> Span {
    debug_assert!(
        span.start >= prefix_len && span.end >= prefix_len,
        "diagnostic/error span {span:?} unexpectedly falls inside the synthesized UNWIND prefix \
         (len {prefix_len})",
    );
    Span::new(
        span.start.saturating_sub(prefix_len),
        span.end.saturating_sub(prefix_len),
    )
}

fn shift_diagnostic(diagnostic: &Diagnostic, prefix_len: usize) -> Diagnostic {
    let span = diagnostic.span();
    let shifted = shift_span(Span::new(span.start, span.end), prefix_len);
    Diagnostic::new(
        diagnostic.identity(),
        DiagnosticSpan::new(shifted.start, shifted.end),
    )
}

fn shift_lex_error(error: LexError, prefix_len: usize) -> LexError {
    match error {
        LexError::UnexpectedChar { ch, span } => LexError::UnexpectedChar {
            ch,
            span: shift_span(span, prefix_len),
        },
        LexError::UnterminatedString { span } => LexError::UnterminatedString {
            span: shift_span(span, prefix_len),
        },
        LexError::InvalidEscape { ch, span } => LexError::InvalidEscape {
            ch,
            span: shift_span(span, prefix_len),
        },
        LexError::InvalidNumber { span, reason } => LexError::InvalidNumber {
            span: shift_span(span, prefix_len),
            reason,
        },
        LexError::UnterminatedParam { span } => LexError::UnterminatedParam {
            span: shift_span(span, prefix_len),
        },
    }
}

fn shift_parse_error(error: ParseError, prefix_len: usize) -> ParseError {
    match error {
        ParseError::UnexpectedToken {
            expected,
            found,
            span,
        } => ParseError::UnexpectedToken {
            expected,
            found,
            span: shift_span(span, prefix_len),
        },
        ParseError::NestingTooDeep { span, limit, bound } => ParseError::NestingTooDeep {
            span: shift_span(span, prefix_len),
            limit,
            bound,
        },
        ParseError::UnsupportedClause { keyword, span } => ParseError::UnsupportedClause {
            keyword,
            span: shift_span(span, prefix_len),
        },
        ParseError::ReadAfterWrite { span } => ParseError::ReadAfterWrite {
            span: shift_span(span, prefix_len),
        },
        ParseError::Lex(lex_error) => ParseError::Lex(shift_lex_error(lex_error, prefix_len)),
    }
}

fn shift_bind_error(error: BindError, prefix_len: usize) -> BindError {
    match error {
        BindError::UndefinedVariable { name, span } => BindError::UndefinedVariable {
            name,
            span: shift_span(span, prefix_len),
        },
        BindError::UnknownFunction { name, span } => BindError::UnknownFunction {
            name,
            span: shift_span(span, prefix_len),
        },
        BindError::WildcardOnlyValidForCount { span } => BindError::WildcardOnlyValidForCount {
            span: shift_span(span, prefix_len),
        },
        BindError::AggregateNotAllowed { place, span } => BindError::AggregateNotAllowed {
            place,
            span: shift_span(span, prefix_len),
        },
        BindError::VariableNotAllowed { name, place, span } => BindError::VariableNotAllowed {
            name,
            place,
            span: shift_span(span, prefix_len),
        },
        BindError::PatternNotConnected { span } => BindError::PatternNotConnected {
            span: shift_span(span, prefix_len),
        },
        BindError::WithItemNeedsAlias { span } => BindError::WithItemNeedsAlias {
            span: shift_span(span, prefix_len),
        },
        BindError::VariableAlreadyBound { name, span } => BindError::VariableAlreadyBound {
            name,
            span: shift_span(span, prefix_len),
        },
        BindError::VarLengthNotAllowedInCreate { span } => BindError::VarLengthNotAllowedInCreate {
            span: shift_span(span, prefix_len),
        },
        BindError::UnsupportedUnwindSource { span } => BindError::UnsupportedUnwindSource {
            span: shift_span(span, prefix_len),
        },
        BindError::LabelTestOnNonEntity { span } => BindError::LabelTestOnNonEntity {
            span: shift_span(span, prefix_len),
        },
        BindError::Storage(storage_error) => BindError::Storage(storage_error),
    }
}

/// **Exhaustive, no wildcard** -- mirrors `grax-cli/src/diagnostic.rs`'s own `classify()`, which
/// independently derives the same conclusion (only `Parse`/`Bind` ever carry a span). Listing every
/// other variant explicitly means a future span-carrying variant forces a conscious update here too,
/// rather than silently passing an unshifted span through a wildcard arm -- exactly the class of bug
/// this function exists to fix.
fn shift_error_span(error: Error, prefix_len: usize) -> Error {
    match error {
        Error::Parse(parse_error) => Error::Parse(shift_parse_error(parse_error, prefix_len)),
        Error::Bind(bind_error) => Error::Bind(shift_bind_error(bind_error, prefix_len)),
        Error::Core(_)
        | Error::Resource(_)
        | Error::Storage(_)
        | Error::Topology(_)
        | Error::Index(_)
        | Error::Prepare(_)
        | Error::Exec(_)
        | Error::RollbackOnly
        | Error::AlreadyExists(_)
        | Error::Unsupported(_)
        | Error::WriteInReadTxn
        | Error::DdlInReadTxn
        | Error::InvalidSlot { .. }
        | Error::FluentColumnArity { .. }
        | Error::StreamProducerPanicked
        | Error::InvalidServerConfig(_)
        | Error::Scheduler(_)
        | Error::SchedulerStopped
        | Error::DdlFailed(_)
        | Error::ProfileFailed(_) => error,
    }
}
