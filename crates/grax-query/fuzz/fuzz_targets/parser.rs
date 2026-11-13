//! `cargo fuzz run parser` — coverage-guided fuzzing of the lexer+parser over arbitrary UTF-8 input
//! (`plan/4/phase-4-slices.md` slice 19; deferred here from slice 1/2 deliberately — one target for
//! the whole lex→parse pipeline once the full v1 grammar exists, not a lexer-only target that would
//! just be replaced by this one). Complementary to `phase4_prop.rs`'s `proptest`-based fuzz-smoke
//! tests (`lex_never_panics_on_arbitrary_input`, `parse_statement_never_panics_on_arbitrary_token_soup`,
//! etc.) the same way `orderkey.rs` is complementary to its own crate's proptest oracle: libFuzzer's
//! mutation engine explores raw byte-level input space far longer, with a persisted corpus, versus
//! proptest's bounded case count per `cargo test` run.
//!
//! **Not verified in the authoring environment** — this repo's Cargo registry mirror only proxies
//! index metadata for brand-new crates; the actual `.crate` download for `libfuzzer-sys` resolves to
//! `static.crates.io` directly, which the corporate network blocks (the same constraint
//! `crates/grax-storage/fuzz/fuzz_targets/orderkey.rs` already documents). `#![forbid(unsafe_code)]`
//! is intentionally absent here for the identical reason `orderkey.rs` omits it:
//! `libfuzzer-sys`'s own macro-generated `main` requires `unsafe` at its FFI boundary.

#![no_main]

use grax_query::{lex, parse_statement};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &str| {
    // The lexer must never panic on arbitrary UTF-8 input, whether or not it's valid query syntax —
    // `libfuzzer-sys`'s `&str` harness already skips non-UTF-8 byte sequences for us, matching
    // `lexer.rs`'s own documented scope ("string-literal *contents* are unrestricted UTF-8").
    let _ = lex(data);

    // The parser must never panic either, and every span a successfully parsed statement carries
    // must stay within the source it was parsed from — an out-of-bounds span would panic the very
    // first time anything (`crate::redact::normalize`, an error-location report) ever slices `data`
    // with it.
    if let Ok(parsed) = parse_statement(data) {
        assert!(
            parsed.span.start <= parsed.span.end && parsed.span.end <= data.len(),
            "span {:?} out of bounds for a {}-byte input",
            parsed.span,
            data.len()
        );
    }
});
