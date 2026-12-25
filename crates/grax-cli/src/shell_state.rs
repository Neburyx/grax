//! Per-SESSION (not per-connection) dispatch state shared by every top-level entrypoint and by
//! `dispatch_line`/`dispatch_pending_statements`/`source_file` (Phase 6 Slice 5, Stories 18-20: the
//! complete consolidation into one session type). Phase 6 Slice 5, sub-slice 5d, Story 1 split this
//! state into two lifetime classes to enable runtime backend switching, which Story 4 then landed:
//! [`PersistentShellState`] owns `presentation` (format plus, since Phase 6 Slice 6, sub-slice 6c,
//! timing), the `WorkerSlot`, and the accumulator/nested-source
//! frame stack -- state that survives every target switch (AC5), i.e. every connection/database this
//! one running shell process ever visits in turn, not just one -- while [`ShellSession`] is a
//! short-lived borrowing view over one target residence's backend plus a `&mut` reference to that
//! persistent state. Every existing caller of `ShellSession` separately owns one
//! `PersistentShellState` value that genuinely does outlive however many backends a session visits in
//! turn (`run_terminal_shell`/`run_plain_shell`/`run_command`, Story 4, each construct it
//! once and reuse it across every `ShellSession::new` call their own shared outer target-switching
//! loop makes -- `run_switching_loop`, one function all three call, not three separate copies) and
//! passes a `&mut` reference into [`ShellSession::new`] each time. As of Phase 6 Slice 7, sub-slice
//! 7a, Pass P2, all of those callers live in this library's own `application.rs`, not the shipped
//! binary's `main.rs`.
//!
//! `control`/`backend` are a plain shared reference each, borrowed for the call's duration, never
//! mutated through this struct (the transaction itself lives behind `backend`'s own interior
//! mutability, not as a field here, so this invariant still holds). No `grax::Database` field: none
//! of `application.rs`'s own production/shared-shell code reaches it directly any longer -- only the
//! target owner itself still holds the value, to keep it alive for as long as `backend` borrows it.
//!
//! `control`/`backend`/`state` are `pub(crate)` on `ShellSession`, not behind accessor methods: every
//! caller of this type is `application.rs` itself, in the same library crate, so a field access
//! imposes no visibility loosening beyond what the separate local variables/parameters this struct
//! replaces already had. Likewise `presentation`/`slot` on `PersistentShellState`. `input_frames` is
//! one exception, kept private behind five narrow methods on `PersistentShellState`: unlike the other
//! fields, its invariant -- never empty, a top-level frame present from construction onward -- is
//! exactly the kind of thing a raw field access (an errant `pop()` at the top level) could silently
//! violate.
//!
//! [`SourceFrame`]/`source_frames` (Phase 6 Slice 5, sub-slice 5d, Story 2b) is the other: each
//! active `:source`d file's own path, remaining lines, and accumulated `RecoverableFailure`, kept
//! entirely behind narrow methods for the identical reason -- `application.rs`'s `source_file`/
//! `drive_source_frame`/`resume_open_sources` (Story 4) own pushing/popping in lockstep with
//! `input_frames`, and a raw field access could desynchronize the two stacks or read stale traversal
//! state. `input_frames` also leaves nested frames unpopped on an early return (exactly like
//! `source_frames`), but no code ever combines *across* levels of `input_frames` while unwinding past
//! one -- each frame is read only by the dispatch that is currently, actively processing lines into
//! it, never by an enclosing caller reading "my own accumulator" after a nested one has already
//! returned. `source_frames` does not have that luxury: `drive_source_frame`'s own `Leave` handling
//! *does* read back its own frame's accumulated failure on the way up through a `:quit`/`Switch` that
//! left inner frames unpopped, so it is addressed **by the index `push_source_frame` returns**, not by
//! "innermost" -- an enclosing frame's own drive call, unwinding past a nested one that left frames
//! open, must keep reading and writing *its own* frame specifically, not whatever inner frame now
//! happens to be on top of the stack (which, for `:quit`, is finished for good; for `Switch`, is
//! deliberately left interrupted for `resume_open_sources` to drive again later).

use crate::backend;
use crate::embedded_backend;
use crate::statement_control;
use crate::{PresentationOptions, RecoverableFailure};

/// `text` without the byte order mark some editors put at the start of a file, which would otherwise
/// hide a command on the first line.
pub(crate) fn without_byte_order_mark(text: &str) -> &str {
    text.strip_prefix('\u{feff}').unwrap_or(text)
}

/// One active `:source`d file's own traversal state (Phase 6 Slice 5, sub-slice 5d, Story 2b):
/// its path, remaining lines, and accumulated `RecoverableFailure`, owned outside any single Rust
/// stack frame so a target switch (Story 4) can unwind through however many nested
/// `source_file`/`drive_source_frame`/`dispatch_line` calls are active without losing any open file's
/// position -- nothing important lives in a Rust-local variable any nested call would otherwise have
/// to keep alive on the native call stack. Pushed by `source_file` alongside the existing per-file
/// [`PersistentShellState::push_frame`] statement accumulator, so the two stacks always grow together
/// one-for-one; popped by `drive_source_frame`'s own EOF fall-through (Story 4: extracted out of
/// `source_file`'s former body, shared with `resume_open_sources`'s own resumption path), alongside
/// [`PersistentShellState::pop_frame`].
///
/// `path` is read twice by `drive_source_frame` (Story 4): once up front, cloned into a local
/// `SourceContext` used for every line this frame dispatches (including a resumed frame's own lines,
/// where the original recursive-call-stack `SourceContext` that pushed it no longer exists -- this is
/// what makes diagnostic attribution survive a switch, not merely the next-line position); and once
/// more from the already-popped, fully owned frame value at its own EOF-incomplete diagnostic. Neither
/// site holds a *live* borrow of `session.state` concurrently with the `&mut ShellSession` that
/// `dispatch_line` also needs on every call -- the first clones out to a plain local before looping,
/// the second reads from an owned value obtained by popping.
pub(crate) struct SourceFrame {
    path: String,
    lines: Vec<String>,
    next_line: usize,
    failure: RecoverableFailure,
}

impl SourceFrame {
    fn new(path: String, content: &str) -> Self {
        Self {
            path,
            lines: without_byte_order_mark(content)
                .lines()
                .map(str::to_string)
                .collect(),
            next_line: 0,
            failure: RecoverableFailure::None,
        }
    }

    /// This frame's own file path -- read by `drive_source_frame` (see this struct's own doc comment
    /// for its two call sites).
    pub(crate) fn path(&self) -> &str {
        &self.path
    }

    /// The next not-yet-dispatched line, cloned out (never a borrow into this frame): `drive_source_frame`
    /// passes it straight to `dispatch_line`, which also takes `&mut ShellSession` -- and `state`'s
    /// own `source_frames` lives behind that same borrow, so a line borrowed from it could never
    /// coexist with the `&mut` call that dispatches it. `None` once every line has been consumed.
    pub(crate) fn next_line(&mut self) -> Option<String> {
        let line = self.lines.get(self.next_line)?.clone();
        self.next_line += 1;
        Some(line)
    }

    /// Whether any line not yet dispatched holds anything.
    pub(crate) fn has_lines_left(&self) -> bool {
        self.lines[self.next_line..]
            .iter()
            .any(|line| !line.trim().is_empty())
    }

    pub(crate) fn add_failure(&mut self, status: RecoverableFailure) {
        self.failure = self.failure.or(status);
    }

    pub(crate) fn failure(&self) -> RecoverableFailure {
        self.failure
    }
}

/// State that survives every target switch (Phase 6 Slice 5, sub-slice 5d, AC5, landed by Story 4):
/// the selected output format and timing presentation (Phase 6 Slice 6, sub-slice 6c), the
/// idle-statement worker slot, the top-level/nested-source input-accumulator frame stack, and
/// (Story 2b) the resumable source-frame stack tracking every currently-open `:source`d file.
/// Constructed once per shell session and reused, unreset, across however many backends that
/// session visits in turn.
pub(crate) struct PersistentShellState {
    pub(crate) presentation: PresentationOptions,
    pub(crate) slot: embedded_backend::WorkerSlot,
    input_frames: Vec<grax_cli::StatementAccumulator>,
    source_frames: Vec<SourceFrame>,
    /// Whether a database given up during the session could not be closed.
    pub(crate) close_failed: bool,
    /// Set for piped input and `-c`, where nobody reads a refusal before the next statement runs:
    /// a `:begin` that starts no transaction then ends the run.
    pub(crate) stop_on_refused_begin: bool,
    /// Set when a script sourced in a terminal has to stop, and cleared once its files are closed.
    pub(crate) stop_script: bool,
    /// Whether a script being stopped had anything left to run.
    pub(crate) script_left_unrun: bool,
    /// Whether any line of piped input has been read.
    pub(crate) input_started: bool,
}

impl PersistentShellState {
    pub(crate) fn new() -> Self {
        Self {
            presentation: PresentationOptions::default_on(),
            slot: embedded_backend::WorkerSlot::new(),
            input_frames: vec![grax_cli::StatementAccumulator::new()],
            source_frames: Vec::new(),
            close_failed: false,
            stop_on_refused_begin: false,
            stop_script: false,
            script_left_unrun: false,
            input_started: false,
        }
    }

    /// Open a new source frame for `path`'s already-read `content` -- called by `source_file` when a
    /// `:source`d file begins, mirroring [`PersistentShellState::push_frame`]'s own per-file
    /// accumulator push exactly (both are pushed together, at the same call site). Returns the new
    /// frame's own index (from the bottom of the stack): the caller must keep it and pass it back to
    /// [`source_frame_at`](Self::source_frame_at)/[`source_frame_mut_at`](Self::source_frame_mut_at)
    /// to address specifically *its own* frame later, never assuming it remains the innermost one --
    /// see [`SourceFrame`]'s own doc comment and this module's own doc comment for why.
    pub(crate) fn push_source_frame(&mut self, path: String, content: &str) -> usize {
        self.source_frames.push(SourceFrame::new(path, content));
        self.source_frames.len() - 1
    }

    /// How many source frames are currently open (Phase 6 Slice 5, sub-slice 5d, Story 4) -- zero
    /// means no `:source`d file is mid-traversal, which is what a target switch's own resumption check
    /// (`application.rs`'s `resume_open_sources`) uses to decide whether there is anything left to resume
    /// before falling back to ordinary top-level input.
    pub(crate) fn source_frame_count(&self) -> usize {
        self.source_frames.len()
    }

    /// Pop and return the innermost source frame -- called by `drive_source_frame` (`application.rs`, Story
    /// 4) only on its loop's normal fall-through exit, exactly mirroring
    /// [`PersistentShellState::pop_frame`]'s own early-return-leaves-it-on-the-stack rule (see
    /// `drive_source_frame`'s own doc comment). By the time any invocation of it reaches its own
    /// fall-through exit, every frame it pushed for a nested `:source` has already been popped in
    /// turn, so the innermost frame remaining is always that invocation's own -- the same index
    /// `push_source_frame` returned it.
    pub(crate) fn pop_source_frame(&mut self) -> SourceFrame {
        self.source_frames
            .pop()
            .expect("pop_source_frame: called with no active source frame")
    }

    /// The source frame at `index` (from the bottom of the stack, as returned by
    /// `push_source_frame`) -- for a caller that needs *that specific* frame's own state, not
    /// necessarily the innermost one currently on the stack. Panics if `index` is out of range,
    /// which no production call site can trigger: each caller supplies only an index
    /// `push_source_frame` itself already returned, and frames are only ever appended, never
    /// removed except by a `pop_source_frame` call the owning caller itself controls.
    pub(crate) fn source_frame_at(&self, index: usize) -> &SourceFrame {
        &self.source_frames[index]
    }

    pub(crate) fn source_frame_mut_at(&mut self, index: usize) -> &mut SourceFrame {
        &mut self.source_frames[index]
    }

    /// Push a fresh, empty frame -- called by `source_file` when a `:source`d file begins, so its
    /// own accumulation is independent of whatever frame is already active.
    pub(crate) fn push_frame(&mut self) {
        self.input_frames
            .push(grax_cli::StatementAccumulator::new());
    }

    /// Pop and return the innermost frame -- called by `drive_source_frame` (`application.rs`, Story 4) only
    /// on its loop's normal fall-through exit (an early return, e.g. `:quit`/`Switch`, leaves the
    /// frame on the stack deliberately: see `drive_source_frame`'s own doc comment). Panics if called
    /// with only the
    /// top-level frame remaining, which no production call site ever does -- an explicit `assert!`
    /// before popping, not a bare `Vec::pop().expect(..)`: with exactly one frame left, `pop()`
    /// would otherwise succeed and silently leave `input_frames` empty, defeating the "never empty"
    /// invariant `current_frame`/`current_frame_mut` depend on instead of panicking as documented.
    pub(crate) fn pop_frame(&mut self) -> grax_cli::StatementAccumulator {
        assert!(
            self.input_frames.len() > 1,
            "pop_frame: the top-level frame is never popped"
        );
        self.input_frames
            .pop()
            .expect("just asserted len() > 1, so pop() cannot return None")
    }

    /// The innermost active frame -- the one every top-level entrypoint and `dispatch_line` read
    /// and mutate through `current_frame`/`current_frame_mut`.
    pub(crate) fn current_frame(&self) -> &grax_cli::StatementAccumulator {
        self.input_frames
            .last()
            .expect("input_frames is never empty")
    }

    pub(crate) fn current_frame_mut(&mut self) -> &mut grax_cli::StatementAccumulator {
        self.input_frames
            .last_mut()
            .expect("input_frames is never empty")
    }

    /// Replace the innermost frame with a fresh, empty one -- the terminal reader's own
    /// abandon-and-restart behavior on Ctrl-C and Ctrl-D-mid-statement.
    pub(crate) fn reset_current_frame(&mut self) {
        *self.current_frame_mut() = grax_cli::StatementAccumulator::new();
    }
}

pub(crate) struct ShellSession<'a> {
    pub(crate) control: &'a statement_control::ControlRegistry,
    pub(crate) backend: &'a dyn backend::Backend,
    pub(crate) state: &'a mut PersistentShellState,
    /// The caller-supplied output channels (Phase 6 Slice 7, sub-slice 7a, Story 1a). A sibling
    /// field of `state` rather than a field *inside* it, deliberately: Rust borrows struct fields
    /// disjointly, so `session.out` and `session.state.current_frame_mut()` can be held at once. A
    /// sink living on `PersistentShellState` would collide with its own accessors on every
    /// dispatch that both accumulates input and reports a diagnostic.
    pub(crate) out: &'a mut dyn crate::OutputSink,
    /// The caller-supplied structured-observation tap (Phase 6 Slice 7, sub-slice 7a, Story 4). A
    /// sibling field for the identical reason `out` is: kept alongside `state`/`backend`, never
    /// nested inside `PersistentShellState`, so it never competes for a borrow with either.
    pub(crate) tap: &'a crate::ObservationTap,
}

impl<'a> ShellSession<'a> {
    pub(crate) fn new(
        control: &'a statement_control::ControlRegistry,
        backend: &'a dyn backend::Backend,
        state: &'a mut PersistentShellState,
        out: &'a mut dyn crate::OutputSink,
        tap: &'a crate::ObservationTap,
    ) -> Self {
        Self {
            control,
            backend,
            state,
            out,
            tap,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    /// A local capturing [`crate::OutputSink`] so this module's own tests need no real stdio
    /// (Phase 6 Slice 7, sub-slice 7a, Story 1a).
    #[derive(Default)]
    struct TestOutput {
        out: String,
        err: String,
    }

    impl crate::OutputSink for TestOutput {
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

    /// Phase 6 Slice 5, Story 20 (round 1 review finding): `pop_frame` must panic rather than
    /// silently leave `input_frames` empty when called with only the top-level frame remaining --
    /// a bare `Vec::pop().expect(..)` would not: `pop()` succeeds and returns `Some` right up until
    /// the vec is already empty, so it would only ever panic on a *second* wrongful pop, not the
    /// first one that actually breaks the invariant. Proves the `assert!` added in response to that
    /// finding fires on the very first offending call.
    ///
    /// Round 2 review finding: a plain `#[should_panic]` test never reaches its own trailing
    /// cleanup (the panic unwinds past it), leaking this test's real temp `.graxdb` file on every
    /// successful run. Uses `std::panic::catch_unwind` instead, so the cleanup below always runs
    /// regardless of outcome. `AssertUnwindSafe` is sound here: the only mutation `pop_frame`
    /// performs before its panicking `assert!` is none at all (the length check runs strictly
    /// before any `Vec::pop()` call), so `session` is left in its original, valid state on the
    /// caught-panic path -- there is no partially-mutated state for a later access to observe.
    #[test]
    fn pop_frame_panics_when_only_the_top_level_frame_remains() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("pop-frame-invariant").unwrap(),
        );
        let db =
            OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
                .unwrap();
        drop(db);
        let database = OwnedTemporaryDatabase::create(&authority, |path| {
            crate::embedded_backend::open_database(path)
        })
        .unwrap();
        let backend = crate::embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();
        let mut state = PersistentShellState::new();
        let mut out = TestOutput::default();
        let tap = crate::ObservationTap::new(crate::DiscardObservation);
        let session = ShellSession::new(&control, &backend, &mut state, &mut out, &tap);

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            session.state.pop_frame();
        }));

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();

        let panic_payload = result.expect_err("pop_frame must panic with only the top-level frame");
        let message = panic_payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic_payload.downcast_ref::<&str>().copied())
            .expect("panic payload must be a string message");
        assert_eq!(message, "pop_frame: the top-level frame is never popped");
    }
}
