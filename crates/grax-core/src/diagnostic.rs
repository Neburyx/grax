//! Core-P6B Slice 2 (A2) — the one transport-neutral, producer-independent success-diagnostic
//! vocabulary. `grax-query` is the sole decision-maker for *when* a `Diagnostic` applies (Core-P6B's
//! "one canonical producer" rule); this module owns only the frozen *shape* of the value, exactly as
//! `grax-core`'s outcome.rs owns `StatementOutcome`'s shape while `grax-query` decides its content.
//! No serde/wire derive (ADR-039/047 — an explicit versioned wire mapping comes later, in sub-slice
//! 2d); no dependency on any other Grax crate.

/// A stable identity for one kind of success-side diagnostic. Exhaustive matches over this type
/// (`public_message`/`severity`) have no wildcard, so a future identity forces a conscious update at
/// every call site — mirrors `grax_core::ErrorCode`'s own discipline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DiagnosticIdentity {
    /// Core-P6B-R05: a named `CREATE`-introduced node whose pattern carries label/property syntax
    /// that can look like an existing-node predicate, but is fresh (ADR-082 clause 2).
    UnboundCreateNode,
}

impl DiagnosticIdentity {
    /// The stable, wire-safe textual identity — never the `Debug` spelling, which is free to
    /// reformat.
    pub const fn as_str(self) -> &'static str {
        match self {
            DiagnosticIdentity::UnboundCreateNode => "unbound-create-node",
        }
    }

    /// A fixed, allowlisted public message depending **only** on the identity — never source text,
    /// a variable name, a property value, or any other statement-derived content. Mirrors
    /// `ErrorCode::public_message`'s exact contract (`crates/grax-core/src/error.rs`).
    pub const fn public_message(self) -> &'static str {
        match self {
            DiagnosticIdentity::UnboundCreateNode => {
                "`CREATE` creates a fresh node here; labels and properties do not match an existing \
                 node. Bind the node with `MATCH` to reuse it; `MERGE` takes the `UnsupportedClause` error path."
            }
        }
    }

    /// The one severity this identity always carries. A `Diagnostic` is constructed only through
    /// [`Diagnostic::new`], which calls this rather than accepting a caller-supplied severity — so
    /// severity can never disagree with identity.
    pub const fn severity(self) -> DiagnosticSeverity {
        match self {
            DiagnosticIdentity::UnboundCreateNode => DiagnosticSeverity::Warning,
        }
    }
}

/// A diagnostic's severity. `Warning` is the only variant Core-P6B needs; kept as its own type
/// (rather than folded into `DiagnosticIdentity`) because a later identity may share a severity with
/// an existing one, and a consumer should be able to branch on severity without an identity match.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DiagnosticSeverity {
    Warning,
}

impl DiagnosticSeverity {
    pub const fn as_str(self) -> &'static str {
        match self {
            DiagnosticSeverity::Warning => "warning",
        }
    }
}

/// `[start, end)` UTF-8 byte offsets into the executed statement's source text — the query parser's
/// own span convention (`grax_query::Span`), reproduced here rather than imported, since `grax-core`
/// depends on no other Grax crate (a consumer that already holds a `grax_query::Span` converts it
/// with `DiagnosticSpan::new(span.start, span.end)`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DiagnosticSpan {
    pub start: usize,
    pub end: usize,
}

impl DiagnosticSpan {
    pub const fn new(start: usize, end: usize) -> Self {
        DiagnosticSpan { start, end }
    }
}

/// A non-fatal advisory attached to a successful statement outcome (Core-P6B R05). Every field is
/// private and reached only through a read-only accessor, and the only constructor is
/// [`Diagnostic::new`] — a caller can never assemble a mismatched identity/severity pair or an
/// unallowlisted message, because there is no field to set them independently.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Diagnostic {
    identity: DiagnosticIdentity,
    span: DiagnosticSpan,
}

impl Diagnostic {
    pub const fn new(identity: DiagnosticIdentity, span: DiagnosticSpan) -> Self {
        Diagnostic { identity, span }
    }

    pub const fn identity(&self) -> DiagnosticIdentity {
        self.identity
    }

    pub const fn severity(&self) -> DiagnosticSeverity {
        self.identity.severity()
    }

    pub const fn message(&self) -> &'static str {
        self.identity.public_message()
    }

    pub const fn span(&self) -> DiagnosticSpan {
        self.span
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn _assert_send_sync<T: Send + Sync + 'static>() {}
    #[test]
    fn diagnostic_is_send_sync_static() {
        _assert_send_sync::<Diagnostic>();
    }

    #[test]
    fn identity_as_str_is_stable() {
        assert_eq!(
            DiagnosticIdentity::UnboundCreateNode.as_str(),
            "unbound-create-node"
        );
    }

    #[test]
    fn public_message_is_fixed_and_exact() {
        let expected = "`CREATE` creates a fresh node here; labels and properties do not match an \
                         existing node. Bind the node with `MATCH` to reuse it; `MERGE` takes the \
                         `UnsupportedClause` error path.";
        assert_eq!(
            DiagnosticIdentity::UnboundCreateNode.public_message(),
            expected
        );
        // Re-assert to prove this is a `const fn` over the identity, not derived from mutable state.
        assert_eq!(
            DiagnosticIdentity::UnboundCreateNode.public_message(),
            expected
        );
    }

    #[test]
    fn severity_always_agrees_with_identity() {
        assert_eq!(
            DiagnosticIdentity::UnboundCreateNode.severity(),
            DiagnosticSeverity::Warning
        );
        let diagnostic = Diagnostic::new(
            DiagnosticIdentity::UnboundCreateNode,
            DiagnosticSpan::new(0, 1),
        );
        assert_eq!(diagnostic.severity(), DiagnosticSeverity::Warning);
    }

    #[test]
    fn severity_as_str_is_stable() {
        assert_eq!(DiagnosticSeverity::Warning.as_str(), "warning");
    }

    #[test]
    fn diagnostic_span_round_trips() {
        let span = DiagnosticSpan::new(46, 64);
        assert_eq!(span.start, 46);
        assert_eq!(span.end, 64);
    }

    #[test]
    fn diagnostic_accessors_expose_constructor_values() {
        let span = DiagnosticSpan::new(46, 64);
        let diagnostic = Diagnostic::new(DiagnosticIdentity::UnboundCreateNode, span);
        assert_eq!(diagnostic.identity(), DiagnosticIdentity::UnboundCreateNode);
        assert_eq!(diagnostic.severity(), DiagnosticSeverity::Warning);
        assert_eq!(
            diagnostic.message(),
            DiagnosticIdentity::UnboundCreateNode.public_message()
        );
        assert_eq!(diagnostic.span(), span);
    }
}
