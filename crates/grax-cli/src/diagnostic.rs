//! Pure, deterministic rendering of a complete CLI diagnostic for a `grax::Error` produced by
//! executing one statement. `source` may span one or more physical lines. A `grax::Error::Parse`/
//! `Bind` whose engine-carried span is trustworthy (numerically valid, UTF-8-boundary-safe, and
//! confined to a single physical line of `source`) renders the engine message, that one physical
//! line, and a caret underline positioned relative to it; every other case — spanless by nature, a
//! malformed span, or a span crossing a physical-line boundary — renders only the engine message.
//! No I/O, no process state.

use grax_query::{BindError, LexError, ParseError, Span};

/// Render the complete CLI diagnostic for `error`, given the exact `source` statement that produced
/// it (one or more physical lines, joined by `\n`, with no terminator or later residual). Includes
/// the established `error: statement failed: ` prefix so the caller can print the returned string
/// verbatim; the result never ends in a trailing newline.
pub fn render_execution_diagnostic(error: &grax::Error, source: &str) -> String {
    render_execution_diagnostic_timed(error, source, None)
}

/// [`render_execution_diagnostic`], with an optional caller-observed elapsed duration shown as an
/// overall "PROFILE elapsed" summary between the partial tree and the typed error (Phase 6 Slice 6,
/// sub-slice 6c, Story 4). `None` reproduces `render_execution_diagnostic`'s own exact output
/// byte-for-byte -- `render_execution_diagnostic` is now a thin wrapper over this function. The
/// summary's own kind is always [`crate::PlanSummaryKind::Profile`], never threaded as a separate
/// parameter: the only `grax::Error` variant `partial_plan` ever extracts a tree from is
/// `ProfileFailed`, since `EXPLAIN` never executes and so can never partially fail mid-drive.
pub fn render_execution_diagnostic_timed(
    error: &grax::Error,
    source: &str,
    elapsed: Option<std::time::Duration>,
) -> String {
    let prefix = format!("error: statement failed: {error}");
    let located = match classify(error).and_then(|span| validate(span, source)) {
        Some(span) => render_located(&prefix, source, span),
        None => prefix,
    };
    match partial_plan(error) {
        // Phase 6 Slice 6a, Story 9 (AC5): the annotated partial tree comes FIRST, then (Story 4)
        // the optional summary, then the typed error -- the tree/summary are context for the
        // failure, so a caller printing this verbatim still ends on the error line, exactly as it
        // does for every other error family.
        Some(plan) => {
            let doc: grax_wire::WirePlanDocument = plan.clone().into();
            let summary = elapsed.map(|elapsed| crate::PlanSummary {
                kind: crate::PlanSummaryKind::Profile,
                elapsed,
            });
            format!(
                "{}\n{located}",
                crate::presentation::render_plan_table_timed(&doc, summary)
            )
        }
        None => located,
    }
}

/// Render the complete CLI presentation of one success-side diagnostic (Core-P6B R05), given the
/// exact `source` statement it was raised against. Reuses this module's own `validate`/
/// `render_located` unchanged -- the located-rendering algorithm (line lookup, Unicode-scalar caret
/// width, reversed/out-of-range/UTF-8-boundary/cross-line fallback to a spanless render) is exactly
/// the one [`render_execution_diagnostic_timed`] already uses for a failure; a success diagnostic's
/// span is produced by the same binder that produces error spans, so it deserves the identical
/// rendering guarantees, not a second implementation.
pub fn render_success_diagnostic(diagnostic: &grax_core::Diagnostic, source: &str) -> String {
    let prefix = format!(
        "{}[{}]: {}",
        diagnostic.severity().as_str(),
        diagnostic.identity().as_str(),
        diagnostic.message()
    );
    let span = Span::new(diagnostic.span().start, diagnostic.span().end);
    match validate(span, source) {
        Some(span) => render_located(&prefix, source, span),
        None => prefix,
    }
}

/// The partial plan `error` carries, if any -- ADR-064's `ProfileOutcome::Partial`: a `PROFILE` that
/// collected real, already-annotated counters before execution failed.
/// [`grax::Error::ProfileFailed`] is the only variant that can carry one (it is the only variant
/// holding a [`grax_core::StatementFailure`]; the sibling `Error::DdlFailed` holds a bare
/// `ErrorCode` and its own doc records that its call site can never attach a plan).
///
/// **Exhaustive, no wildcard**, matching [`classify`]'s own discipline in this module: a `_ => None`
/// arm would be correct today but would silently render no tree if a future `Error` variant ever
/// carried a plan. Listing every variant makes that a compile error demanding a deliberate decision
/// instead (round-1 review finding 2).
fn partial_plan(error: &grax::Error) -> Option<&grax_core::PublicPlanDocument> {
    match error {
        grax::Error::ProfileFailed(failure) => failure.partial_plan.as_ref(),
        grax::Error::Parse(_)
        | grax::Error::Bind(_)
        | grax::Error::Core(_)
        | grax::Error::Resource(_)
        | grax::Error::Storage(_)
        | grax::Error::Topology(_)
        | grax::Error::Index(_)
        | grax::Error::Prepare(_)
        | grax::Error::Exec(_)
        | grax::Error::RollbackOnly
        | grax::Error::AlreadyExists(_)
        | grax::Error::Unsupported(_)
        | grax::Error::WriteInReadTxn
        | grax::Error::DdlInReadTxn
        | grax::Error::InvalidSlot { .. }
        | grax::Error::FluentColumnArity { .. }
        | grax::Error::StreamProducerPanicked
        | grax::Error::InvalidServerConfig(_)
        | grax::Error::Scheduler(_)
        | grax::Error::SchedulerStopped
        | grax::Error::DdlFailed(_) => None,
    }
}

fn classify(error: &grax::Error) -> Option<Span> {
    match error {
        grax::Error::Parse(parse_error) => Some(classify_parse(parse_error)),
        grax::Error::Bind(bind_error) => classify_bind(bind_error),
        grax::Error::Core(_)
        | grax::Error::Resource(_)
        | grax::Error::Storage(_)
        | grax::Error::Topology(_)
        | grax::Error::Index(_)
        | grax::Error::Prepare(_)
        | grax::Error::Exec(_)
        | grax::Error::RollbackOnly
        | grax::Error::AlreadyExists(_)
        | grax::Error::Unsupported(_)
        | grax::Error::WriteInReadTxn
        | grax::Error::DdlInReadTxn
        | grax::Error::InvalidSlot { .. }
        | grax::Error::FluentColumnArity { .. }
        | grax::Error::StreamProducerPanicked
        | grax::Error::InvalidServerConfig(_)
        | grax::Error::Scheduler(_)
        | grax::Error::SchedulerStopped
        | grax::Error::DdlFailed(_)
        | grax::Error::ProfileFailed(_) => None,
    }
}

fn classify_parse(error: &ParseError) -> Span {
    match error {
        ParseError::UnexpectedToken { span, .. } => *span,
        ParseError::NestingTooDeep { span, .. } => *span,
        ParseError::UnsupportedClause { span, .. } => *span,
        ParseError::ReadAfterWrite { span } => *span,
        ParseError::Lex(lex_error) => classify_lex(lex_error),
    }
}

fn classify_lex(error: &LexError) -> Span {
    match error {
        LexError::UnexpectedChar { span, .. } => *span,
        LexError::UnterminatedString { span } => *span,
        LexError::InvalidEscape { span, .. } => *span,
        LexError::InvalidNumber { span, .. } => *span,
        LexError::UnterminatedParam { span } => *span,
    }
}

fn classify_bind(error: &BindError) -> Option<Span> {
    match error {
        BindError::UndefinedVariable { span, .. } => Some(*span),
        BindError::UnknownFunction { span, .. } => Some(*span),
        BindError::WildcardOnlyValidForCount { span } => Some(*span),
        BindError::AggregateNotAllowed { span, .. } => Some(*span),
        BindError::VariableNotAllowed { span, .. } => Some(*span),
        BindError::PatternNotConnected { span } => Some(*span),
        BindError::WithItemNeedsAlias { span } => Some(*span),
        BindError::VariableAlreadyBound { span, .. } => Some(*span),
        BindError::VarLengthNotAllowedInCreate { span } => Some(*span),
        BindError::UnsupportedUnwindSource { span } => Some(*span),
        BindError::LabelTestOnNonEntity { span } => Some(*span),
        BindError::Storage(_) => None,
    }
}

/// Reject a span unsafe to slice `source` with (a reversed range, an out-of-bounds endpoint, or an
/// endpoint that splits a multi-byte UTF-8 character) or one whose covered text crosses a
/// physical-line boundary, since only a span confined to one physical line is eligible for located
/// rendering. Only a span that passes every check is returned; callers must not slice on any other
/// outcome.
fn validate(span: Span, source: &str) -> Option<Span> {
    if span.start <= span.end
        && span.end <= source.len()
        && source.is_char_boundary(span.start)
        && source.is_char_boundary(span.end)
        && !source[span.start..span.end].contains('\n')
    {
        Some(span)
    } else {
        None
    }
}

fn render_located(prefix: &str, source: &str, span: Span) -> String {
    let line_start = source[..span.start].rfind('\n').map_or(0, |i| i + 1);
    let line_end = source[span.end..]
        .find('\n')
        .map_or(source.len(), |i| span.end + i);
    let line = &source[line_start..line_end];

    let indent_width = source[line_start..span.start].chars().count();
    let caret_width = source[span.start..span.end].chars().count().max(1);

    let mut out = String::with_capacity(prefix.len() + line.len() + indent_width + caret_width + 2);
    out.push_str(prefix);
    out.push('\n');
    out.push_str(line);
    out.push('\n');
    out.extend(std::iter::repeat_n(' ', indent_width));
    out.extend(std::iter::repeat_n('^', caret_width));
    out
}
