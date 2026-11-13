//! Shared success-diagnostic expectation fixtures for Phase 6 CLI integration tests (Core-P6B
//! Slice 2, sub-slice 2b, Story 5): every CLI-process test that dispatches a
//! `CREATE (var:Label {prop: value}) RETURN var`-shaped write must now expect the engine's
//! `UnboundCreateNode` warning on stderr. Computing the exact expected bytes here, once, rather
//! than hand-transcribing each call site's own byte span or announcement text.
#![forbid(unsafe_code)]
#![allow(dead_code)]

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// The exact warning line (with its trailing `\n`) `statement` must produce through
/// `grax_cli::render_success_diagnostic`, computed by running it for real against a disposable
/// scratch database and rendering the one diagnostic it carries. Diagnostics are a bind-time fact
/// (proven in Core-P6B sub-slice 2b Stories 2/3 to be independent of runtime row count or
/// committed schema), so an unrelated empty database yields the identical diagnostic a real run
/// against any caller's own database would. `statement` must be the exact executable text (no
/// trailing `;`), matching what the accumulator actually dispatches.
pub fn expected_unbound_create_warning(statement: &str) -> Vec<u8> {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("uw-scratch").unwrap());
    let scratch_db =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(scratch_db);
    let scratch =
        OwnedTemporaryDatabase::create(&authority, |path| grax::Database::open(path)).unwrap();
    let success = scratch
        .handle()
        .session()
        .run_statement_controlled_with_diagnostics(
            statement,
            std::collections::HashMap::new(),
            &grax::CancellationToken::new(),
            None,
        )
        .unwrap_or_else(|error| panic!("expected {statement:?} to succeed, got {error}"));
    assert_eq!(
        success.diagnostics.len(),
        1,
        "expected exactly one diagnostic for {statement:?}, got {:?}",
        success.diagnostics
    );
    let rendered = grax_cli::render_success_diagnostic(&success.diagnostics[0], statement);
    let expected = format!("{rendered}\n").into_bytes();
    drop(rendered);
    drop(success);
    scratch.close().unwrap();
    expected
}

/// The exact `in :source {path:?}:` announcement line `SourceContext::announce_before_diagnostic`
/// writes immediately before the first diagnostic (of any kind) for a statement dispatched from a
/// sourced file -- reproduced here rather than hand-transcribed, since `{path:?}` is a `Debug`
/// escape of the path string, not the raw path text.
pub fn source_announcement(path: &std::path::Path) -> Vec<u8> {
    format!("in :source {:?}:\n", path.to_str().unwrap()).into_bytes()
}
