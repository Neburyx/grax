//! Phase 6 Slice 7, sub-slice 7a, Stories 1b/2b/3a: the public application-entry boundary.
//!
//! Story 1b's own regression: import and typecheck the confined public entry from *outside* the
//! crate, using controlled arguments, in-memory input/output, and hand-built closures for the
//! terminal case -- proving the boundary is reachable and correctly typed without reaching through
//! any private module (`Backend`, `ShellSession`, `PersistentShellState`, `WorkerSlot`,
//! `ControlRegistry`, `PreparedTarget`, `OpenedDatabase`, `RemoteBackend` are all unreachable from
//! this file, by construction -- it never imports anything but `grax_cli`'s own public items).
//!
//! Story 3a's own new evidence: `shipped_main_invokes_public_application_entry`, a structural
//! assertion over `main.rs`'s own source text. Compilation alone cannot prove this -- the binary
//! could compile after reintroducing a private orchestration path of its own -- so this is a real
//! regression, not a restatement of what the compiler already checks.
#![forbid(unsafe_code)]

use std::io::Cursor;
use std::sync::Arc;

use grax_cli::{
    execute_command, execute_piped, execute_terminal, parse_args, LineEvent, OutputSink,
    ParsedArgs, TargetSpec, TerminalAdapter,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// A minimal in-memory [`OutputSink`] for this file's own tests -- never touches real stdio.
#[derive(Default)]
struct RecordingOutput {
    out: String,
    err: String,
}

impl OutputSink for RecordingOutput {
    fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
        self.out.push_str(text);
        self.out.push('\n');
        Ok(())
    }

    fn write_line_err(&mut self, text: &str) {
        self.err.push_str(text);
        self.err.push('\n');
    }

    fn write_err_raw(&mut self, text: &str) {
        self.err.push_str(text);
    }
}

/// A fresh no-op observation tap for this file's tests that have no observation-behavior of their
/// own to assert (Phase 6 Slice 7, sub-slice 7a, Story 4).
fn discard_tap() -> grax_cli::ObservationTap {
    grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
}

fn temporary_database(tag: &str) -> (TemporaryCleanupAuthority, std::path::PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(database);
    (authority, path)
}

#[test]
fn parse_args_classifies_open_connect_usage_and_invalid_utf8() {
    let usage = parse_args(std::iter::empty::<std::ffi::OsString>());
    assert!(matches!(usage, ParsedArgs::Usage));

    let ready = parse_args(
        ["open", "/tmp/does-not-matter.graxdb"]
            .into_iter()
            .map(std::ffi::OsString::from),
    );
    match ready {
        ParsedArgs::Ready { target, command } => {
            assert!(matches!(target, TargetSpec::Open(_)));
            assert!(command.is_none());
        }
        _ => panic!("expected Ready"),
    }

    let with_command = parse_args(
        ["connect", "http://example.invalid:9999", "-c", "RETURN 1;"]
            .into_iter()
            .map(std::ffi::OsString::from),
    );
    match with_command {
        ParsedArgs::Ready { target, command } => {
            assert!(
                matches!(target, TargetSpec::Connect(url) if url == "http://example.invalid:9999")
            );
            assert_eq!(command.as_deref(), Some("RETURN 1;"));
        }
        _ => panic!("expected Ready"),
    }
}

#[test]
fn execute_command_runs_a_real_embedded_statement_through_the_public_boundary() {
    let (authority, path) = temporary_database("execute-command");

    let mut out = RecordingOutput::default();
    let code = execute_command(
        TargetSpec::Open(path.clone()),
        "RETURN 1;",
        &mut out,
        &discard_tap(),
    );

    assert_eq!(code, std::process::ExitCode::SUCCESS);
    assert!(
        out.out.contains('1'),
        "expected the rendered result to contain 1, got: {:?}",
        out.out
    );
    assert!(
        out.err.is_empty(),
        "expected no diagnostics, got: {:?}",
        out.err
    );

    authority.checked_cleanup().unwrap();
}

#[test]
fn execute_piped_runs_a_scripted_session_through_the_public_boundary() {
    let (authority, path) = temporary_database("execute-piped");

    let mut out = RecordingOutput::default();
    let mut reader = Cursor::new(b"RETURN 1;\n:quit\n".to_vec());
    let code = execute_piped(
        TargetSpec::Open(path.clone()),
        &mut reader,
        &mut out,
        &discard_tap(),
    );

    assert_eq!(code, std::process::ExitCode::SUCCESS);
    assert!(
        out.out.contains('1'),
        "expected the rendered result to contain 1, got: {:?}",
        out.out
    );

    authority.checked_cleanup().unwrap();
}

#[test]
fn execute_terminal_runs_a_scripted_session_through_hand_built_closures() {
    let (authority, path) = temporary_database("execute-terminal");

    let mut out = RecordingOutput::default();
    let mut lines = vec!["RETURN 1;".to_string(), ":quit".to_string()].into_iter();
    let mut dispatched = Vec::new();
    let mut clean_quit_calls = 0usize;
    // Records the relative order `init`/`install_sigint` fire in -- Pass P2 REVISE round 1: `init`
    // must run before `install_sigint` (and before every other callback), since it is what a real
    // caller uses to defer editor construction/history I/O until the target has already opened.
    // `RefCell`-shared for the same reason `main.rs`'s own callbacks share one editor: two `FnMut`
    // closures both need to record into it, and they are never invoked concurrently.
    let call_order: std::cell::RefCell<Vec<&'static str>> = std::cell::RefCell::new(Vec::new());

    let mut init = || -> Result<Option<String>, String> {
        call_order.borrow_mut().push("init");
        Ok(None)
    };
    let mut read_line = || -> LineEvent {
        match lines.next() {
            Some(line) => LineEvent::Submitted(line),
            None => LineEvent::Eof,
        }
    };
    let mut install_sigint = |_closure: Arc<dyn Fn() + Send + Sync>| -> Result<(), String> {
        call_order.borrow_mut().push("install_sigint");
        Ok(())
    };
    let mut record_dispatched = |line: &str| {
        dispatched.push(line.to_string());
    };
    let mut clean_quit = || -> Result<(), String> {
        clean_quit_calls += 1;
        Ok(())
    };

    let terminal = TerminalAdapter {
        init: &mut init,
        read_line: &mut read_line,
        install_sigint: &mut install_sigint,
        record_dispatched: &mut record_dispatched,
        clean_quit: &mut clean_quit,
    };
    let code = execute_terminal(
        TargetSpec::Open(path.clone()),
        terminal,
        &mut out,
        &discard_tap(),
    );

    assert_eq!(code, std::process::ExitCode::SUCCESS);
    assert_eq!(
        call_order.into_inner(),
        vec!["init", "install_sigint"],
        "init must run exactly once, strictly before install_sigint"
    );
    assert_eq!(
        clean_quit_calls, 1,
        "clean_quit must be called exactly once on :quit"
    );
    assert_eq!(dispatched, vec!["RETURN 1;".to_string()]);
    assert!(
        out.out.contains('1'),
        "expected the rendered result to contain 1, got: {:?}",
        out.out
    );

    authority.checked_cleanup().unwrap();
}

/// Replaces every `//`/`/* */` comment and every `"..."` string-literal body in `src` with spaces,
/// preserving byte offsets and line breaks. `main.rs` contains no raw strings and no nested block
/// comments, so this narrow stripper (unlike `application.rs`'s own byte-level confinement scanner)
/// does not need to handle either -- it exists solely so
/// [`shipped_main_invokes_public_application_entry`] cannot be satisfied by a doc comment, a plain
/// comment, or a string literal that merely mentions an entry point's name.
/// Round-5 review of this same pass: an earlier version had no char-literal awareness at all, so a
/// `'{'`/`'}'` char literal in real production code would desynchronize every downstream brace-based
/// scanner this function feeds (`find_all_fn_bodies`, `production_impl_bodies`) -- this function was
/// originally written and verified only against `main.rs`'s own much smaller source (Story 3a), then
/// reused against the much larger `application.rs` by later passes without a matching re-verification.
/// Fixed by adding the identical char-literal-vs-lifetime disambiguation this crate's own sibling
/// scanner already established as this project's precedent
/// (`backend_boundary.rs`'s `count_braces_outside_strings_and_comments`, Phase 6 Slice 7, sub-slice
/// 7a, Story 5): a bare `'a` lifetime is left untouched, distinguished from a genuine `'x'`/`'\x'`
/// char literal by requiring a plausible closing quote at the expected offset. Raw strings
/// (`r"..."`/`r#"..."#`) and nested block comments are deliberately **not** handled, matching that
/// same sibling scanner's own established, already-accepted scope boundary -- and confirmed absent
/// from `application.rs`'s own production code today (verified by inspection before this pass).
fn strip_comments_and_strings(src: &str) -> String {
    let bytes = src.as_bytes();
    let mut out = vec![b' '; bytes.len()];
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    if bytes[i] == b'\n' {
                        out[i] = b'\n';
                    }
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
                i = (i + 1).min(bytes.len());
            }
            b'\'' => {
                if i + 2 < bytes.len() && bytes[i + 1] != b'\\' && bytes[i + 2] == b'\'' {
                    i += 3; // 'x'
                } else if i + 3 < bytes.len() && bytes[i + 1] == b'\\' && bytes[i + 3] == b'\'' {
                    i += 4; // '\x'
                } else {
                    i += 1; // a bare lifetime ('a) -- not a char literal, leave the rest untouched.
                }
            }
            b => {
                out[i] = b;
                i += 1;
            }
        }
    }
    String::from_utf8(out)
        .expect("stripping never splits a UTF-8 code point: only ASCII bytes are ever replaced")
}

/// True if `name` appears in `stripped` as a genuine call expression -- `name` at a word boundary,
/// immediately followed (ignoring whitespace) by `(`, **or** by a turbofish `::<..>` then `(`
/// (`name::<T>(..)`; round-4 review of this same pass found an earlier version missed this real,
/// unexceptional Rust call shape entirely) -- and not immediately preceded by the `fn ` keyword (which
/// would make this a definition of `name`, not a call to it).
fn contains_genuine_call(stripped: &str, name: &str) -> bool {
    let bytes = stripped.as_bytes();
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut start = 0;
    while let Some(rel) = stripped[start..].find(name) {
        let at = start + rel;
        let before_ok = at == 0 || !is_ident(bytes[at - 1]);
        let after = at + name.len();
        let after_ok = after >= bytes.len() || !is_ident(bytes[after]);
        if before_ok && after_ok {
            let mut j = after;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if bytes.get(j) == Some(&b':') && bytes.get(j + 1) == Some(&b':') {
                let after_colons = stripped[j + 2..].trim_start();
                if after_colons.starts_with('<') {
                    let after_generics = skip_generic_params(after_colons);
                    j = stripped.len() - after_generics.len();
                }
            }
            let is_call = bytes.get(j) == Some(&b'(');
            let preceding = stripped[..at].trim_end();
            let is_definition = preceding.ends_with("fn");
            if is_call && !is_definition {
                return true;
            }
        }
        start = at + name.len();
    }
    false
}

/// Phase 6 Slice 7, sub-slice 7a, Story 3a: `main.rs` must call the public application entry
/// (`execute_command`/`execute_piped`/`execute_terminal`) rather than retaining, or reintroducing, a
/// private orchestration path of its own. Compilation cannot catch a regression here -- the binary
/// could still compile calling some other, private-reaching path -- so this is a real structural
/// check, not a restatement of the type checker.
///
/// Pass P2 REVISE round 1: the original version of this test only checked `source.contains(entry)`,
/// which a doc comment, an ordinary comment, or the `use grax_cli::{...}` import line alone already
/// satisfies -- it never actually confirmed a call expression existed. Fixed by stripping every
/// comment and string literal first, then requiring a genuine `name(` call-expression shape.
///
/// Pass P2 REVISE round 2: an unqualified `execute_command(...)` call-expression shape still does not
/// establish *which* `execute_command` is being called -- a local `fn`, a `const` function pointer, a
/// `static`, a closure bound to that name, or an import from some other module could all supply an
/// unqualified call of that shape, and the round-1 "no local `fn {entry}`" check rejects only one of
/// those possibilities. `main.rs` therefore now calls each entry point through its fully qualified
/// `grax_cli::{entry}(...)` path (see `main.rs`'s own `use` block comment), which cannot resolve to
/// anything but the real public item declared in `grax_cli`'s crate root -- there is no other item
/// named `execute_command`/`execute_piped`/`execute_terminal` at that path, by the type checker's own
/// namespace rules. This test requires exactly that fully qualified call shape.
#[test]
fn shipped_main_invokes_public_application_entry() {
    let main_rs = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join("main.rs");
    let source = std::fs::read_to_string(&main_rs).expect("main.rs must be readable");
    let stripped = strip_comments_and_strings(&source);

    for entry in ["execute_command", "execute_piped", "execute_terminal"] {
        let qualified = format!("grax_cli::{entry}");
        assert!(
            contains_genuine_call(&stripped, &qualified),
            "main.rs must call the public entry point through its fully qualified path \
             `{qualified}(...)`, not merely mention the name in a comment, string, import, or an \
             unqualified call that could resolve elsewhere; found none"
        );
        let local_definition = format!("fn {entry}");
        assert!(
            !stripped.contains(&local_definition),
            "main.rs must not define its own local `{entry}`, which would be confusing alongside \
             the real public entry point of the same name"
        );
    }
}

/// Phase 6 Slice 7, sub-slice 7a, Story 4 (AC3): the structured-observation tap fires, exactly
/// once, with the real table presentation, for an embedded tabular result reached entirely through
/// the public boundary (no private module reached to construct or drive this).
#[test]
fn execute_command_observes_the_table_presentation_exactly_once_through_the_public_boundary() {
    let (authority, path) = temporary_database("observe-tap");

    // A shared ordered event log, written to by both the tap and the output channel (round-1
    // review finding 1): proves genuine causal ordering -- the tap firing strictly before the
    // rendered text reaches `out` -- not merely that both eventually happened somewhere during the
    // call.
    let log: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>> =
        std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));

    type ObservedRow = (Vec<String>, usize, Vec<String>);
    struct RecordingSink {
        log: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
        rows: std::sync::Arc<std::sync::Mutex<Vec<ObservedRow>>>,
    }
    impl grax_cli::ObservationSink for RecordingSink {
        fn observe_table(&mut self, presentation: &grax_cli::TablePresentation) {
            self.log.lock().unwrap().push("observe");
            let row_texts: Vec<String> = presentation
                .rows
                .iter()
                .flat_map(|row| row.iter().map(|cell| cell.text.clone()))
                .collect();
            self.rows.lock().unwrap().push((
                presentation.columns.clone(),
                presentation.rows.len(),
                row_texts,
            ));
        }
        fn observe_rows(&mut self, _columns: &[String], _rows: &[Vec<grax_wire::WireCell>]) {
            panic!("a table-format statement must never call observe_rows");
        }
    }

    struct OrderLoggingOutput {
        log: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
        inner: RecordingOutput,
    }
    impl OutputSink for OrderLoggingOutput {
        fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
            self.log.lock().unwrap().push("output");
            self.inner.write_line_out(text)
        }
        fn write_line_err(&mut self, text: &str) {
            self.inner.write_line_err(text);
        }
        fn write_err_raw(&mut self, text: &str) {
            self.inner.write_err_raw(text);
        }
    }

    let observed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let tap = grax_cli::ObservationTap::new(RecordingSink {
        log: log.clone(),
        rows: observed.clone(),
    });
    let mut out = OrderLoggingOutput {
        log: log.clone(),
        inner: RecordingOutput::default(),
    };
    let code = execute_command(
        TargetSpec::Open(path.clone()),
        "RETURN 1 AS n;",
        &mut out,
        &tap,
    );

    assert_eq!(code, std::process::ExitCode::SUCCESS);
    let observed = observed.lock().unwrap();
    assert_eq!(
        observed.len(),
        1,
        "the tap must fire exactly once for one successful tabular statement"
    );
    let (columns, row_count, row_texts) = &observed[0];
    assert_eq!(columns, &vec!["n".to_string()]);
    assert_eq!(*row_count, 1);
    assert_eq!(
        row_texts,
        &vec!["1".to_string()],
        "the tap must observe the actual rendered cell text, not just column/row shape"
    );
    assert_eq!(
        *log.lock().unwrap(),
        vec!["observe", "output"],
        "the tap must fire strictly before the rendered text reaches the output channel"
    );

    drop(observed);
    authority.checked_cleanup().unwrap();
}

// ================================================================================================
// Phase 6 Slice 7, sub-slice 7a, Story 6 (AC5): controlled-entry terminal unreachability.
// ================================================================================================

/// Static, type-level proof (the primary evidence -- the stronger claim) that the two controlled
/// entry points cannot carry a terminal line event, a history-recording hook, or a SIGINT
/// installer: their exact parameter lists are pinned below (mirroring
/// `tests/embedded_compatibility.rs`'s own `fn`-pointer-coercion convention), and neither one names
/// [`TerminalAdapter`] or any field of it. `execute_terminal`'s own pin, alongside them, makes that
/// asymmetry a compile-time fact rather than a claim -- it is the *only* one of the three whose
/// signature can even name `TerminalAdapter`, and `TerminalAdapter::install_sigint` is the *only*
/// place in the entire public boundary an installer closure appears at all (see `lib.rs`'s own
/// `TerminalAdapter` definition). A future change widening `execute_command`/`execute_piped` to
/// accept a `TerminalAdapter`, a `LineEvent`, or an installer closure fails to compile here, not
/// merely somewhere downstream.
#[test]
fn controlled_entries_carry_no_terminal_capability_in_their_own_signatures() {
    let _controlled_command: for<'a, 'b, 'c> fn(
        TargetSpec,
        &'a str,
        &'b mut dyn OutputSink,
        &'c grax_cli::ObservationTap,
    ) -> std::process::ExitCode = execute_command;

    let _controlled_piped: for<'a, 'b, 'c> fn(
        TargetSpec,
        &'a mut dyn std::io::BufRead,
        &'b mut dyn OutputSink,
        &'c grax_cli::ObservationTap,
    ) -> std::process::ExitCode = execute_piped;

    let _terminal_only: for<'a, 'b, 'c> fn(
        TargetSpec,
        TerminalAdapter<'a>,
        &'b mut dyn OutputSink,
        &'c grax_cli::ObservationTap,
    ) -> std::process::ExitCode = execute_terminal;
}

/// The call-graph half of the same proof: signatures alone cannot rule out a controlled entry's own
/// *implementation* privately constructing a `TerminalAdapter` internally (a signature says nothing
/// about a function's body). This reads `application.rs`'s own source (the private implementation
/// behind the three public wrappers) and confirms `execute_command`'s and `execute_piped`'s own
/// call graphs -- **transitively**, not just their own immediate bodies (Phase 6 Slice 7,
/// sub-slice 7a, Pass P5 holistic-review finding 3: a one-hop check would stay green if a future
/// change introduced a terminal-reaching call one helper down, e.g. inside `run_command`, which
/// `execute_command` itself delegates to) -- never reach `run_terminal_shell`, the one function that
/// ever invokes `(terminal.install_sigint)(..)` or reads a `TerminalAdapter` field. Reuses this
/// file's own `strip_comments_and_strings`/`contains_genuine_call` (Story 3a) rather than a second
/// scanner.
///
/// **Covers `impl` methods too (round-2 review of this same pass), not only free functions.** An
/// earlier version of this scanner walked only the column-0 free-function graph and separately
/// tripwired *any* new production `impl` block as a forced-audit signal -- round 2 correctly rejected
/// that as still fail-open in practice: it could not see a terminal-reaching call added to an
/// *existing* allowlisted `impl`'s own method, a second `impl` block for an already-allowlisted type
/// (silently absorbed by a `dedup()`), or a generic `impl<T> Type<T> { .. }` header (which failed to
/// parse under the old scanner's plain `"impl "`-prefix check and was silently skipped entirely).
/// `transitively_calls` now builds one combined name -> body map covering both column-0 free
/// functions ([`top_level_fn_names`]) and every method inside a column-0 production `impl` block
/// ([`production_impl_bodies`] + [`method_names_in_impl_body`]), then runs the identical breadth-first
/// search over that combined graph. `contains_genuine_call` already cannot distinguish a free-function
/// call from a method call syntactically (`value.foo()` and `foo()` both match a bare `foo`), so
/// folding method names into the same flat graph is a natural generalization of that existing
/// heuristic, not a new one -- and it is conservative in the safe direction: a same-named collision
/// between two unrelated functions can only ever cause an *extra* body to be explored (a possible
/// false alarm demanding manual review), never a missed one. That safety property only actually holds
/// because [`transitively_calls`] maps each name to *every* body declared under it, not just the
/// first one found -- round-3 review of this same pass caught an earlier version that kept only one
/// body per name, under which a collision could silently *shadow* a genuine reachable body instead
/// (see that function's own doc comment).
#[test]
fn controlled_entries_never_transitively_reach_the_terminal_driver() {
    let application_rs = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join("application.rs");
    let source = std::fs::read_to_string(&application_rs).expect("application.rs must be readable");
    let stripped = strip_comments_and_strings(&source);

    for entry in ["execute_command", "execute_piped"] {
        assert!(
            !transitively_calls(&stripped, entry, "run_terminal_shell"),
            "application::{entry} must never be able to reach run_terminal_shell, at any call-graph \
             depth, through either a free function or an `impl` method -- a controlled invocation \
             must be structurally unable to reach the terminal driver, not merely unlikely to in \
             today's implementation"
        );
    }
}

/// Strips any leading visibility/qualifier keyword from a `fn` declaration's own line -- any
/// combination/order of `pub`, `pub(crate)`, `pub(super)`, `pub(in ..)`, `async`, `unsafe`, `const`,
/// `extern`/`extern "C"` (the ABI string, if present, is already blanked to whitespace by
/// [`strip_comments_and_strings`], so a bare `extern` keyword check already handles both forms) --
/// then requires a literal `fn `, returning everything after it. Shared by [`top_level_fn_names`] and
/// [`method_names_in_impl_body`] (round-4 review of this same pass found an earlier, per-caller
/// fixed-prefix-list version of each recognized only `fn`/`pub fn`/`pub(crate) fn`, silently missing
/// every other valid form).
fn strip_fn_qualifiers(mut rest: &str) -> Option<&str> {
    loop {
        if let Some(r) = rest.strip_prefix("pub(") {
            if let Some(close) = r.find(')') {
                rest = r[close + 1..].trim_start();
                continue;
            }
        }
        let word_boundary = |r: &str| r.starts_with(|c: char| c.is_whitespace());
        let next = ["pub", "async", "unsafe", "const", "extern"]
            .into_iter()
            .find_map(|kw| rest.strip_prefix(kw).filter(|r| word_boundary(r)));
        match next {
            Some(r) => rest = r.trim_start(),
            None => break,
        }
    }
    rest.strip_prefix("fn ")
}

/// Every top-level (column-0) `fn` definition's own name in `stripped` (already comment/string-free),
/// regardless of visibility/qualifier keyword (see [`strip_fn_qualifiers`]). Restricted to column-0
/// declarations so this never conflates an `impl` method or a `#[cfg(test)]`-module helper (both
/// indented in this file's own established style) with the real, module-level production function of
/// that name -- verified before writing this check that `application.rs`'s entire production call
/// chain from `execute_command`/`execute_piped` down through `run_command`/`run_plain_shell`/
/// `run_switching_loop`/`run_terminal_shell` is built entirely from column-0 free functions.
/// [`production_impl_bodies`]/[`method_names_in_impl_body`] separately cover `impl` methods, which
/// this function deliberately excludes for the same reason.
fn top_level_fn_names(stripped: &str) -> Vec<String> {
    let mut names = Vec::new();
    for line in stripped.lines() {
        if line.starts_with(char::is_whitespace) {
            continue;
        }
        if let Some(rest) = strip_fn_qualifiers(line) {
            if let Some(paren) = rest.find('(') {
                let name = rest[..paren].split('<').next().unwrap_or("").trim();
                if !name.is_empty() {
                    names.push(name.to_string());
                }
            }
        }
    }
    names
}

/// Skips a leading balanced `<...>` generic-parameter list, if present, returning the remainder
/// (trimmed). `stripped` is already comment/string-free, so a nested `<` inside e.g. a trait bound
/// (`impl<T: Trait<U>> ..`) is safe to count as an ordinary bracket -- **except** a `->` arrow (e.g. a
/// `Fn() -> Vec<u8>` bound), whose own `>` is not a closing bracket at all; round-4 review of this same
/// pass found an earlier version miscounted exactly that case (`impl<F: Fn() -> Vec<u8>> Type<F>`
/// closed one level early on the arrow's `>`, then treated the header as ending mid-bound). `->` is now
/// skipped as one atomic two-byte unit, never touching `depth`.
fn skip_generic_params(s: &str) -> &str {
    if !s.starts_with('<') {
        return s;
    }
    let bytes = s.as_bytes();
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'>') {
            i += 2;
            continue;
        }
        match bytes[i] {
            b'<' => depth += 1,
            b'>' => {
                depth -= 1;
                if depth == 0 {
                    return s[i + 1..].trim_start();
                }
            }
            _ => {}
        }
        i += 1;
    }
    s
}

/// Every column-0 production `impl` block's own body text in `stripped`, paired with its
/// implementing type's bare name -- e.g. `impl SourceContext<'_> {` yields `("SourceContext",
/// "<body>")`, and `impl<T> ProbeGeneric<T> {` yields `("ProbeGeneric", "<body>")` (round-3 review of
/// this same pass found an earlier version of this parser mishandled the generic-header case,
/// stripping only the header's own leading `<` and leaving `"T> ProbeGeneric<T>"` behind --
/// [`skip_generic_params`] now skips the whole balanced `<..>` list first). Restricted to blocks
/// appearing before the `#[cfg(test)] mod tests { .. }` boundary, the same "everything after this
/// point is test-owned" convention [`top_level_fn_names`] relies on (a bare `"\nmod tests {"` search
/// is enough: nothing before it is itself nested inside another item at column 0 in this file's own
/// established style). Reuses brace counting, safe here because `stripped` is already
/// comment/string-free.
fn production_impl_bodies(stripped: &str) -> Vec<(String, String)> {
    let test_boundary = stripped.find("\nmod tests {").unwrap_or(stripped.len());
    let production = &stripped[..test_boundary];
    let bytes = production.as_bytes();

    let mut bodies = Vec::new();
    let mut offset = 0usize;
    for line in production.lines() {
        let line_start = offset;
        offset += line.len() + 1;
        if !(line.starts_with("impl ") || line.starts_with("impl<")) {
            continue;
        }
        let Some(brace_rel) = production[line_start..].find('{') else {
            continue;
        };
        let brace_at = line_start + brace_rel;
        let after_impl = skip_generic_params(line["impl".len()..].trim_start());
        let type_name = after_impl
            .split(['<', ' ', '{'])
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        if type_name.is_empty() {
            continue;
        }

        let mut depth = 1usize;
        let mut i = brace_at + 1;
        while depth > 0 && i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        bodies.push((
            type_name,
            production[brace_at + 1..i.saturating_sub(1)].to_string(),
        ));
    }
    bodies
}

/// Every method name declared directly inside one `impl` block's own body text (as returned by
/// [`production_impl_bodies`]) -- i.e. every `fn` indented by exactly one level (4 spaces) relative to
/// the block's own opening brace, never a further-nested closure or inner item -- regardless of
/// visibility/qualifier keyword (see [`strip_fn_qualifiers`]).
fn method_names_in_impl_body(body: &str) -> Vec<String> {
    let mut names = Vec::new();
    for line in body.lines() {
        if !line.starts_with("    ") || line.starts_with("     ") {
            continue; // not indented by exactly one level -- a further-nested item, not a method.
        }
        if let Some(after_fn) = strip_fn_qualifiers(line.trim_start()) {
            if let Some(paren) = after_fn.find('(') {
                let name = after_fn[..paren].split('<').next().unwrap_or("").trim();
                if !name.is_empty() {
                    names.push(name.to_string());
                }
            }
        }
    }
    names
}

/// A real breadth-first reachability search over `application.rs`'s own combined free-function +
/// `impl`-method call graph: starting from `start`'s own body, does control ever reach a genuine call
/// to `target`, at any depth? Visits each discovered name at most once (guards against a cycle in the
/// real call graph turning this into an infinite loop).
///
/// Maps each name to **every** body declared under it (`HashMap<String, Vec<String>>`), not just the
/// first one found -- round-3 review of this same pass found an earlier `or_insert_with` version kept
/// only one body per name, so a same-named collision (a method sharing a free function's name, or two
/// different `impl` blocks' methods sharing a name) would silently *shadow* a genuine reachable body
/// instead of adding a spurious one, defeating the whole point of a fail-closed proof. Every body
/// registered under a visited name is checked for a genuine call to `target`, and every name any of
/// those bodies genuinely calls is enqueued -- so a collision can now only ever cause *extra*
/// exploration, never missed exploration, matching the safety argument this design actually depends
/// on. Free-function names are deduplicated (via a `HashSet`) before collection, since a
/// `#[cfg(..)]`-gated pair of same-named definitions would otherwise appear twice in
/// `top_level_fn_names`'s own returned list -- harmless (each `find_all_fn_bodies` call finds every
/// real occurrence regardless), just avoids doing the same global search twice for no reason.
fn transitively_calls(stripped: &str, start: &str, target: &str) -> bool {
    let mut bodies: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    let free_fn_names: std::collections::HashSet<String> =
        top_level_fn_names(stripped).into_iter().collect();
    for name in &free_fn_names {
        for body in find_all_fn_bodies(stripped, name) {
            bodies
                .entry(name.clone())
                .or_default()
                .push(body.to_string());
        }
    }
    for (_type_name, impl_body) in production_impl_bodies(stripped) {
        for method in method_names_in_impl_body(&impl_body) {
            for body in find_all_fn_bodies(&impl_body, &method) {
                bodies
                    .entry(method.clone())
                    .or_default()
                    .push(body.to_string());
            }
        }
    }

    let mut visited = std::collections::HashSet::new();
    let mut queue = std::collections::VecDeque::new();
    queue.push_back(start.to_string());
    visited.insert(start.to_string());

    while let Some(current) = queue.pop_front() {
        let Some(candidate_bodies) = bodies.get(&current) else {
            continue;
        };
        if candidate_bodies
            .iter()
            .any(|body| contains_genuine_call(body, target))
        {
            return true;
        }
        let callees: Vec<String> = bodies
            .keys()
            .filter(|name| {
                !visited.contains(*name)
                    && candidate_bodies
                        .iter()
                        .any(|body| contains_genuine_call(body, name))
            })
            .cloned()
            .collect();
        for name in callees {
            visited.insert(name.clone());
            queue.push_back(name);
        }
    }
    false
}

/// Every occurrence of `fn name(...) { ... }` (or `fn name<..>(...) { ... }`, generics skipped via
/// [`skip_generic_params`]) inside `stripped` (already comment/string-free, so plain paren/brace
/// counting is safe), returning each one's own body text -- **every** occurrence, not just the first
/// (round-4 review of this same pass: a single-occurrence version would register only one body for a
/// `#[cfg(..)]`-gated pair of mutually exclusive same-named definitions, silently discarding whichever
/// one is not textually first -- the same shadowing hazard [`transitively_calls`]'s own `Vec`-per-name
/// map exists to close). A word-boundary check after `name` rejects a longer identifier's own prefix
/// match (e.g. `fn visit_target_extra(` must never satisfy a search for `visit_target`). Generics
/// support closes a separate, concrete gap the same round found: `application.rs`'s own real, currently
/// reachable `fn visit_target<R>(..)` was invisible to an earlier version of this function, which
/// searched only for the literal `"fn visit_target("` and found no match.
fn find_all_fn_bodies<'a>(stripped: &'a str, name: &str) -> Vec<&'a str> {
    let marker = format!("fn {name}");
    let bytes = stripped.as_bytes();
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';

    let mut bodies = Vec::new();
    let mut search_from = 0usize;
    while let Some(rel) = stripped[search_from..].find(&marker) {
        let at = search_from + rel;
        let after_name = at + marker.len();
        if bytes.get(after_name).is_some_and(|&b| is_ident(b)) {
            search_from = after_name;
            continue;
        }

        let mut i = after_name;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if bytes.get(i) == Some(&b'<') {
            let after_generics = skip_generic_params(&stripped[i..]);
            i = stripped.len() - after_generics.len();
        }
        if bytes.get(i) != Some(&b'(') {
            search_from = after_name;
            continue;
        }
        let params_open = i;

        let mut depth = 1i32;
        let mut j = params_open + 1;
        while j < bytes.len() && depth > 0 {
            match bytes[j] {
                b'(' => depth += 1,
                b')' => depth -= 1,
                _ => {}
            }
            j += 1;
        }
        let params_close = j;

        let Some(brace_rel) = stripped[params_close..].find('{') else {
            search_from = after_name;
            continue;
        };
        let body_open = params_close + brace_rel;

        let mut depth = 1i32;
        let mut k = body_open + 1;
        while k < bytes.len() && depth > 0 {
            match bytes[k] {
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
            k += 1;
        }
        bodies.push(&stripped[body_open..k]);
        search_from = k;
    }
    bodies
}

/// The secondary, runtime companion to the static proofs above (covers AC5's own verbatim wording,
/// "never ... installs the global SIGINT handler," directly rather than only by construction):
/// invoking *both* controlled entries -- `execute_command` and `execute_piped` -- repeatedly and
/// interleaved must never install the process's real SIGINT handler. Extended to cover
/// `execute_piped` (Phase 6 Slice 7, sub-slice 7a, Pass P5 holistic-review finding 3: the original
/// version exercised only `execute_command`, though AC5's own wording, "controlled repeated
/// invocation," covers both non-terminal forms). `ctrlc::set_handler` can only ever succeed once per
/// process -- if any call above had installed it, this fresh, explicit installation attempt would
/// fail with `MultipleHandlers`. Nextest gives every test its own process, so no other test's own
/// installation can interfere.
#[test]
fn neither_controlled_entry_ever_installs_the_global_sigint_handler_even_called_repeatedly() {
    let (authority, path) = temporary_database("no-sigint-controlled");

    let mut out1 = RecordingOutput::default();
    let code1 = execute_command(
        TargetSpec::Open(path.clone()),
        "RETURN 1;",
        &mut out1,
        &discard_tap(),
    );
    assert_eq!(code1, std::process::ExitCode::SUCCESS);

    let mut out2 = RecordingOutput::default();
    let mut reader2 = Cursor::new(b"RETURN 1;\n:quit\n".to_vec());
    let code2 = execute_piped(
        TargetSpec::Open(path.clone()),
        &mut reader2,
        &mut out2,
        &discard_tap(),
    );
    assert_eq!(code2, std::process::ExitCode::SUCCESS);

    let mut out3 = RecordingOutput::default();
    let code3 = execute_command(
        TargetSpec::Open(path.clone()),
        "RETURN 1;",
        &mut out3,
        &discard_tap(),
    );
    assert_eq!(code3, std::process::ExitCode::SUCCESS);

    let mut out4 = RecordingOutput::default();
    let mut reader4 = Cursor::new(b"RETURN 1;\n:quit\n".to_vec());
    let code4 = execute_piped(
        TargetSpec::Open(path.clone()),
        &mut reader4,
        &mut out4,
        &discard_tap(),
    );
    assert_eq!(code4, std::process::ExitCode::SUCCESS);

    assert!(
        ctrlc::set_handler(|| {}).is_ok(),
        "neither execute_command nor execute_piped may ever install the process's global SIGINT \
         handler, even called repeatedly and interleaved -- a prior installation from any call \
         above would make this fresh attempt fail with MultipleHandlers"
    );

    authority.checked_cleanup().unwrap();
}

// ================================================================================================
// Phase 6 Slice 7, sub-slice 7a, Pass P5 (holistic-review finding 1): a panicking observation sink
// must never suppress or alter the caller's own rendered text or process outcome.
// ================================================================================================

/// A sink that panics from every one of its own methods -- the deliberately misbehaving
/// implementation all three tests below drive through the real public boundary.
struct PanickingSink;
impl grax_cli::ObservationSink for PanickingSink {
    fn observe_table(&mut self, _presentation: &grax_cli::TablePresentation) {
        panic!("a deliberately misbehaving observation sink");
    }
    fn observe_rows(&mut self, _columns: &[String], _rows: &[Vec<grax_wire::WireCell>]) {
        panic!("a deliberately misbehaving observation sink");
    }
}

/// A panic payload whose own `Drop` impl panics a second time -- the exact adversarial case
/// `ObservationTap`'s own `std::mem::forget` fix (Pass P5 holistic-review, round-4 review of this same
/// pass) exists to defend against: an ordinary `let _ = catch_unwind(..)` drops the caught `Err`
/// payload immediately, and if that drop itself panics, the second panic starts fresh (not "while
/// already unwinding," so it is not an abort) and propagates as an ordinary unwind straight through
/// `observe_table`'s own frame -- past the still-live `MutexGuard`'s own drop point, poisoning the
/// mutex and escaping into the caller's real outcome after all.
struct PayloadThatPanicsOnDrop;
impl Drop for PayloadThatPanicsOnDrop {
    fn drop(&mut self) {
        panic!("a payload whose own Drop panics a second time");
    }
}

/// A sink that panics via [`std::panic::panic_any`] with a [`PayloadThatPanicsOnDrop`] payload,
/// instead of `PanickingSink`'s own ordinary string-payload panic -- the three existing
/// `PanickingSink`-based coverage tests' panics use an ordinary `&str`/`String` payload (via the
/// `panic!` macro), whose own `Drop` is a no-op, so none of them can exercise the payload-disposal
/// defect this sink specifically targets.
struct DoublePanicSink;
impl grax_cli::ObservationSink for DoublePanicSink {
    fn observe_table(&mut self, _presentation: &grax_cli::TablePresentation) {
        std::panic::panic_any(PayloadThatPanicsOnDrop);
    }
    fn observe_rows(&mut self, _columns: &[String], _rows: &[Vec<grax_wire::WireCell>]) {
        std::panic::panic_any(PayloadThatPanicsOnDrop);
    }
}

/// Replaces every `Elapsed: <value>` substring's own value with a fixed placeholder, leaving
/// everything else (including the rest of that same line) untouched. The two runs the tests below
/// compare are two genuinely separate statement executions against two separate databases, so their
/// own wall-clock timing can never be expected to agree bit-for-bit even when every other byte of
/// output is identical -- normalizing it out is what lets the rest of the comparison be exact rather
/// than a weaker substring check.
fn normalize_elapsed(text: &str) -> String {
    const MARKER: &str = "Elapsed: ";
    let mut result = String::new();
    let mut remainder = text;
    while let Some(idx) = remainder.find(MARKER) {
        result.push_str(&remainder[..idx]);
        result.push_str(MARKER);
        result.push_str("<elapsed>");
        let after_marker = &remainder[idx + MARKER.len()..];
        let value_end = after_marker.find('\n').unwrap_or(after_marker.len());
        remainder = &after_marker[value_end..];
    }
    result.push_str(remainder);
    result
}

/// The three tests below each compare a panicking-sink run against a same-shape baseline run using
/// [`grax_cli::DiscardObservation`] instead, on a *separate* fresh database, and require the two
/// runs' own `ExitCode` and captured `OutputSink` text -- with wall-clock timing normalized out via
/// [`normalize_elapsed`], the one legitimate source of byte-level difference between two otherwise
/// identical executions -- to match exactly, not merely that the panicking run's own output happens
/// to contain an expected substring. This is deliberately a stronger proof than substring matching:
/// it catches a suppressed line, a reordered line, a duplicated line, or an altered outcome equally,
/// exactly the failure modes the sub-slice's own contract ("must not suppress, duplicate, reorder, or
/// alter") names. It does not, and cannot, observe the real process's own stderr: the default Rust
/// panic hook writes its own diagnostic there directly during unwinding, entirely outside this
/// crate's `OutputSink`/tap machinery (see [`grax_cli::ObservationSink::observe_table`]'s own doc
/// comment) -- there is no in-process capture mechanism for that text available to this test file,
/// only for `OutputSink` calls, which is exactly what a real caller's own rendered output and outcome
/// are made of.
#[test]
fn a_panicking_sink_never_suppresses_or_alters_the_idle_statement_outcome() {
    let (baseline_authority, baseline_path) = temporary_database("panic-sink-idle-baseline");
    let mut baseline_out = RecordingOutput::default();
    let baseline_code = execute_command(
        TargetSpec::Open(baseline_path.clone()),
        "RETURN 1;",
        &mut baseline_out,
        &discard_tap(),
    );

    let (panic_authority, panic_path) = temporary_database("panic-sink-idle-panic");
    let tap = grax_cli::ObservationTap::new(PanickingSink);
    let mut panic_out = RecordingOutput::default();
    let panic_code = execute_command(
        TargetSpec::Open(panic_path.clone()),
        "RETURN 1;",
        &mut panic_out,
        &tap,
    );

    assert_eq!(
        panic_code, baseline_code,
        "a panicking observation sink must never turn a successful idle statement into a failure"
    );
    assert_eq!(
        normalize_elapsed(&panic_out.out),
        normalize_elapsed(&baseline_out.out),
        "a panicking observation sink must never suppress, duplicate, reorder, or alter the \
         rendered result"
    );
    assert_eq!(
        panic_out.err, baseline_out.err,
        "a panicking observation sink must never surface as a shell-visible diagnostic"
    );

    baseline_authority.checked_cleanup().unwrap();
    panic_authority.checked_cleanup().unwrap();
}

/// The active-transaction analogue of the test above: dispatches the same panicking sink against a
/// statement running inside an open transaction (`:begin` ... `:commit`), reaching
/// `Backend::execute_active_statement`'s own synchronous path rather than the idle worker thread.
#[test]
fn a_panicking_sink_never_suppresses_or_alters_the_active_transaction_statement_outcome() {
    let (baseline_authority, baseline_path) = temporary_database("panic-sink-active-baseline");
    let mut baseline_out = RecordingOutput::default();
    let mut baseline_reader = Cursor::new(b":begin\nRETURN 1;\n:commit\n:quit\n".to_vec());
    let baseline_code = execute_piped(
        TargetSpec::Open(baseline_path.clone()),
        &mut baseline_reader,
        &mut baseline_out,
        &discard_tap(),
    );

    let (panic_authority, panic_path) = temporary_database("panic-sink-active-panic");
    let tap = grax_cli::ObservationTap::new(PanickingSink);
    let mut panic_out = RecordingOutput::default();
    let mut panic_reader = Cursor::new(b":begin\nRETURN 1;\n:commit\n:quit\n".to_vec());
    let panic_code = execute_piped(
        TargetSpec::Open(panic_path.clone()),
        &mut panic_reader,
        &mut panic_out,
        &tap,
    );

    assert_eq!(
        panic_code, baseline_code,
        "a panicking observation sink must never turn a successful active-transaction statement \
         into a failure"
    );
    assert_eq!(
        normalize_elapsed(&panic_out.out),
        normalize_elapsed(&baseline_out.out),
        "a panicking observation sink must never suppress, duplicate, reorder, or alter the \
         rendered result"
    );
    assert_eq!(
        panic_out.err, baseline_out.err,
        "a panicking observation sink must never surface as a shell-visible diagnostic"
    );

    baseline_authority.checked_cleanup().unwrap();
    panic_authority.checked_cleanup().unwrap();
}

/// The `observe_rows` analogue of the two tests above (Phase 6 Slice 7, sub-slice 7a, Pass P5
/// round-2 review finding 3): both tests above run in the default table format, so they only ever
/// reach `ObservationTap::observe_table` -- `PanickingSink::observe_rows` is never called, and
/// `observe_rows`'s own `catch_unwind` could regress unnoticed. `:format json` (an embedded JSON
/// result) reaches [`grax_cli::ObservationSink::observe_rows`] instead, per that method's own doc
/// comment, so this drives the identical exact-comparison proof through that call instead.
#[test]
fn a_panicking_sink_never_suppresses_or_alters_the_json_format_statement_outcome() {
    let (baseline_authority, baseline_path) = temporary_database("panic-sink-json-baseline");
    let mut baseline_out = RecordingOutput::default();
    let mut baseline_reader = Cursor::new(b":format json\nRETURN 1;\n:quit\n".to_vec());
    let baseline_code = execute_piped(
        TargetSpec::Open(baseline_path.clone()),
        &mut baseline_reader,
        &mut baseline_out,
        &discard_tap(),
    );

    let (panic_authority, panic_path) = temporary_database("panic-sink-json-panic");
    let tap = grax_cli::ObservationTap::new(PanickingSink);
    let mut panic_out = RecordingOutput::default();
    let mut panic_reader = Cursor::new(b":format json\nRETURN 1;\n:quit\n".to_vec());
    let panic_code = execute_piped(
        TargetSpec::Open(panic_path.clone()),
        &mut panic_reader,
        &mut panic_out,
        &tap,
    );

    assert_eq!(
        panic_code, baseline_code,
        "a panicking observation sink must never turn a successful JSON-format statement into a \
         failure"
    );
    assert_eq!(
        normalize_elapsed(&panic_out.out),
        normalize_elapsed(&baseline_out.out),
        "a panicking observation sink must never suppress, duplicate, reorder, or alter the \
         rendered JSON result"
    );
    assert_eq!(
        panic_out.err, baseline_out.err,
        "a panicking observation sink must never surface as a shell-visible diagnostic"
    );

    baseline_authority.checked_cleanup().unwrap();
    panic_authority.checked_cleanup().unwrap();
}

/// The payload-disposal analogue of the three `PanickingSink`-based tests above: uses
/// [`DoublePanicSink`] instead, so the caught panic's own payload has a `Drop` that itself panics.
/// Same exact baseline-vs-panic comparison; the only difference is what happens *after* the panic is
/// caught, not how it is caught. Reaches `ObservationTap::observe_table` only -- the idle path uses
/// the default table format -- so it alone cannot prove `observe_rows`'s own `mem::forget` fix; see
/// the sibling JSON-format test below for that (round-5 review of this same pass: this test alone left
/// `observe_rows`'s own payload-disposal path uncovered, mirroring the exact
/// `observe_table`-vs-`observe_rows` coverage gap round 2 already found and closed for the ordinary
/// `PanickingSink` tests).
#[test]
fn a_sink_panicking_with_a_panic_on_drop_payload_never_suppresses_or_alters_the_idle_statement_outcome(
) {
    let (baseline_authority, baseline_path) = temporary_database("double-panic-sink-idle-baseline");
    let mut baseline_out = RecordingOutput::default();
    let baseline_code = execute_command(
        TargetSpec::Open(baseline_path.clone()),
        "RETURN 1;",
        &mut baseline_out,
        &discard_tap(),
    );

    let (panic_authority, panic_path) = temporary_database("double-panic-sink-idle-panic");
    let tap = grax_cli::ObservationTap::new(DoublePanicSink);
    let mut panic_out = RecordingOutput::default();
    let panic_code = execute_command(
        TargetSpec::Open(panic_path.clone()),
        "RETURN 1;",
        &mut panic_out,
        &tap,
    );

    assert_eq!(
        panic_code, baseline_code,
        "a sink panicking with a panic-on-drop payload must never turn a successful idle statement \
         into a failure"
    );
    assert_eq!(
        normalize_elapsed(&panic_out.out),
        normalize_elapsed(&baseline_out.out),
        "a sink panicking with a panic-on-drop payload must never suppress, duplicate, reorder, or \
         alter the rendered result"
    );
    assert_eq!(
        panic_out.err, baseline_out.err,
        "a sink panicking with a panic-on-drop payload must never surface as a shell-visible diagnostic"
    );

    baseline_authority.checked_cleanup().unwrap();
    panic_authority.checked_cleanup().unwrap();
}

/// The `observe_rows` analogue of the test above: uses a `:format json` piped script (as
/// `a_panicking_sink_never_suppresses_or_alters_the_json_format_statement_outcome` does for the
/// ordinary `PanickingSink`) so `DoublePanicSink::observe_rows`'s own payload-disposal path is
/// actually exercised, not merely `observe_table`'s.
#[test]
fn a_sink_panicking_with_a_panic_on_drop_payload_never_suppresses_or_alters_the_json_format_statement_outcome(
) {
    let (baseline_authority, baseline_path) = temporary_database("double-panic-sink-json-baseline");
    let mut baseline_out = RecordingOutput::default();
    let mut baseline_reader = Cursor::new(b":format json\nRETURN 1;\n:quit\n".to_vec());
    let baseline_code = execute_piped(
        TargetSpec::Open(baseline_path.clone()),
        &mut baseline_reader,
        &mut baseline_out,
        &discard_tap(),
    );

    let (panic_authority, panic_path) = temporary_database("double-panic-sink-json-panic");
    let tap = grax_cli::ObservationTap::new(DoublePanicSink);
    let mut panic_out = RecordingOutput::default();
    let mut panic_reader = Cursor::new(b":format json\nRETURN 1;\n:quit\n".to_vec());
    let panic_code = execute_piped(
        TargetSpec::Open(panic_path.clone()),
        &mut panic_reader,
        &mut panic_out,
        &tap,
    );

    assert_eq!(
        panic_code, baseline_code,
        "a sink panicking with a panic-on-drop payload must never turn a successful JSON-format \
         statement into a failure"
    );
    assert_eq!(
        normalize_elapsed(&panic_out.out),
        normalize_elapsed(&baseline_out.out),
        "a sink panicking with a panic-on-drop payload must never suppress, duplicate, reorder, or \
         alter the rendered JSON result"
    );
    assert_eq!(
        panic_out.err, baseline_out.err,
        "a sink panicking with a panic-on-drop payload must never surface as a shell-visible diagnostic"
    );

    baseline_authority.checked_cleanup().unwrap();
    panic_authority.checked_cleanup().unwrap();
}
