//! Process panic-hook sanitization for server-owned execution units.
//!
//! Rust invokes the process panic hook before a surrounding `catch_unwind` can sanitize the
//! terminal error. The server therefore marks only the synchronous read/writer execution bodies
//! that it catches, suppresses the prior hook for panics in those bodies, and stashes the panic's
//! code location for the existing bounded query-log event. The storage index scheduler's thread is
//! not the server's to guard, so the hook knows it by its name and reports its panics without their
//! message. Unrelated panics continue to the hook that was installed before the first successful
//! service start.

use std::cell::{Cell, RefCell};
use std::io::Write;
use std::sync::Once;

use grax_storage::EngineIdentity;

use crate::host::printable_location;

/// The name storage gives its index scheduler's thread. A panic there can carry internal text and
/// nothing of the server's catches its unwind, so it is recognised by this name.
const SCHEDULER_THREAD: &str = "grax-index-scheduler";

thread_local! {
    static GUARD_DEPTH: Cell<usize> = const { Cell::new(0) };
    static STASHED_LOCATION: RefCell<Option<String>> = const { RefCell::new(None) };
}

static INSTALL_HOOK: Once = Once::new();

/// Marks one synchronous execution unit whose unwind is caught and converted to a sanitized error.
///
/// The depth is nesting-safe because an execution boundary may itself call another guarded unit.
pub(crate) struct ExecutionUnitPanicGuard;

impl ExecutionUnitPanicGuard {
    pub(crate) fn new() -> Self {
        let _ = GUARD_DEPTH.try_with(|depth| depth.set(depth.get().saturating_add(1)));
        Self
    }
}

impl Drop for ExecutionUnitPanicGuard {
    fn drop(&mut self) {
        let _ = GUARD_DEPTH.try_with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

/// Whether the current thread is inside at least one guarded execution unit.
pub(crate) fn guarded() -> bool {
    GUARD_DEPTH
        .try_with(|depth| depth.get() > 0)
        .unwrap_or(false)
}

/// Install the server-owned sanitizing panic hook once per process.
///
/// The host entry installs it before its first step. A process that needs its own hook must install
/// it before that and before the first successful `ExecutionService::start`; replacing the process
/// hook while server execution is active is unsupported. Guarded panics never call the prior hook or
/// perform I/O here. A panic on the index scheduler's thread, of whichever database in the process,
/// does not call it either: one line with the thread and the code location goes to standard error.
pub(crate) fn install_sanitizing_panic_hook() {
    INSTALL_HOOK.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if guarded() {
                let location = info
                    .location()
                    .map(|location| format!("{}:{}", location.file(), location.line()))
                    .unwrap_or_else(|| "<unknown>".to_owned());
                let _ = STASHED_LOCATION.try_with(|stashed| {
                    if let Ok(mut stashed) = stashed.try_borrow_mut() {
                        *stashed = Some(location);
                    }
                });
                return;
            }
            if std::thread::current().name() == Some(SCHEDULER_THREAD) {
                let location = info
                    .location()
                    .map(|location| format!("{}:{}", location.file(), location.line()))
                    .unwrap_or_default();
                // A failed write is let go: the hook must not panic.
                let _ = writeln!(
                    std::io::stderr(),
                    "engine_identity={} event=thread_panicked thread={SCHEDULER_THREAD} location={}",
                    EngineIdentity::of_this_build().persisted_name(),
                    printable_location(&location)
                );
                return;
            }
            prev(info);
        }));
    });
}

/// Take and clear the sanitized panic location stashed by the guarded hook on this thread.
pub(crate) fn take_stashed_location() -> Option<String> {
    STASHED_LOCATION
        .try_with(|stashed| {
            stashed
                .try_borrow_mut()
                .ok()
                .and_then(|mut stashed| stashed.take())
        })
        .ok()
        .flatten()
}
