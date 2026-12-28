//! Process panic-hook sanitization for server-owned execution units.
//!
//! Rust invokes the process panic hook before a surrounding `catch_unwind` can sanitize the
//! terminal error. The server therefore marks only the synchronous read/writer execution bodies
//! that it catches, suppresses the prior hook for panics in those bodies, and stashes the panic's
//! code location for the existing bounded query-log event. Outside those bodies, a panic on a
//! thread of Grax's own, known by its `grax-` name or by a [`GraxThreadScope`], is reported without
//! its message. Unrelated panics continue to the hook that was installed before the first
//! installation of this one.

use std::cell::{Cell, RefCell};
use std::io::Write;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Once;

use grax_core::panic_relay;
use grax_storage::EngineIdentity;

use crate::host::printable_location;

/// Thread names that start with this are Grax's own. Reserved.
const THREAD_PREFIX: &str = "grax-";

thread_local! {
    static GUARD_DEPTH: Cell<usize> = const { Cell::new(0) };
    static SCOPE_DEPTH: Cell<usize> = const { Cell::new(0) };
    static STASHED_LOCATION: RefCell<Option<String>> = const { RefCell::new(None) };
}

static INSTALL_HOOK: Once = Once::new();

/// The panics the hook has reported for Grax's own threads. It only grows.
static REPORTED: AtomicUsize = AtomicUsize::new(0);

/// How many panics the hook has reported for threads of Grax's own, in this process. A contained
/// panic is not among them. A panic is counted before its thread unwinds.
pub(crate) fn reported_panics() -> usize {
    REPORTED.load(Ordering::SeqCst)
}

/// Marks one synchronous execution unit whose unwind is caught and converted to a sanitized error.
///
/// Taking it means "this panic is answered and does not change the exit code": the hook neither
/// reports nor counts it. A holder that answers no caller has to set the exit class itself.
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

/// Marks the current thread as Grax's for as long as it lives, whatever it is named. Marks nest,
/// and one stays on the thread that made it.
pub(crate) struct GraxThreadScope(PhantomData<*const ()>);

impl GraxThreadScope {
    pub(crate) fn new() -> Self {
        let _ = SCOPE_DEPTH.try_with(|depth| depth.set(depth.get().saturating_add(1)));
        Self(PhantomData)
    }
}

impl Drop for GraxThreadScope {
    fn drop(&mut self) {
        let _ = SCOPE_DEPTH.try_with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

fn marked() -> bool {
    SCOPE_DEPTH
        .try_with(|depth| depth.get() > 0)
        .unwrap_or(false)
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
/// perform I/O here. Another panic on a thread whose name starts with `grax-` (reserved), or on a
/// thread marked by a [`GraxThreadScope`], does not call it either: one line with the thread and
/// the code location goes to standard error. A runtime the caller builds is the caller's.
pub(crate) fn install_sanitizing_panic_hook() {
    INSTALL_HOOK.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let here = || {
                info.location()
                    .map(|location| format!("{}:{}", location.file(), location.line()))
            };
            // A query's worker: the thread it works for raises the panic again.
            if panic_relay::held(here) {
                return;
            }
            let location = || panic_relay::raised_from().or_else(here);
            if guarded() {
                let location = location().unwrap_or_else(|| "<unknown>".to_owned());
                let _ = STASHED_LOCATION.try_with(|stashed| {
                    if let Ok(mut stashed) = stashed.try_borrow_mut() {
                        *stashed = Some(location);
                    }
                });
                return;
            }
            if !report(&location().unwrap_or_default()) {
                prev(info);
            }
        }));
    });
}

/// Report and count a panic of the current thread, unless the thread is not Grax's to speak for.
fn report(location: &str) -> bool {
    let current = std::thread::current();
    // An embedder's thread name is never printed.
    let own = current
        .name()
        .filter(|name| name.starts_with(THREAD_PREFIX));
    if own.is_none() && !marked() {
        return false;
    }
    REPORTED.fetch_add(1, Ordering::SeqCst);
    // A failed write is let go: the hook must not panic.
    let _ = writeln!(
        std::io::stderr(),
        "engine_identity={} event=thread_panicked thread={} location={}",
        EngineIdentity::of_this_build().persisted_name(),
        own.unwrap_or("host"),
        printable_location(location)
    );
    true
}

/// Report and count a caught guarded panic that is about to be raised again to end its thread,
/// which `resume_unwind` does without running the hook.
pub(crate) fn report_rethrown_panic() {
    report(&take_stashed_location().unwrap_or_default());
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use std::panic::{self, catch_unwind};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    const CHILD: &str = "GRAX_TEST_PANIC_CHILD";
    /// A panic message that must reach no output.
    pub(crate) const MARKER: &str = "SECRET_THREAD_PAYLOAD";
    const BOUND: Duration = Duration::from_secs(10);

    /// Run `body` in a bounded child of this test binary, the panic hook being the process's.
    /// `test` is the calling test's full name. The parent gets the lines the hook wrote.
    pub(crate) fn in_child(test: &str, body: fn()) -> Option<Vec<String>> {
        if std::env::var_os(CHILD).is_some() {
            body();
            return None;
        }
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, "1")
            .env("RUST_BACKTRACE", "0")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let bound = Instant::now() + Duration::from_secs(60);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= bound {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the child did not exit");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        let out = String::from_utf8_lossy(&output.stdout);
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{out}{err}");
        assert!(out.contains("1 passed"), "the test did not run: {out}");
        assert!(!out.contains(MARKER) && !err.contains(MARKER), "{out}{err}");
        Some(err.lines().map(str::to_owned).collect())
    }

    /// The hook wrote exactly one line, for `thread`, at a place in `file`.
    pub(crate) fn assert_one_line(lines: &[String], thread: &str, file: &str) {
        let start = format!(
            "engine_identity=rocksdb event=thread_panicked thread={thread} location={file}:"
        );
        assert!(
            lines.len() == 1 && lines[0].starts_with(&start),
            "{lines:?}"
        );
    }

    static EARLIER: AtomicUsize = AtomicUsize::new(0);

    /// Put a counting hook in place, and the server's over it.
    pub(crate) fn install_over_counter() {
        panic::set_hook(Box::new(|_| {
            EARLIER.fetch_add(1, Ordering::SeqCst);
        }));
        install_sanitizing_panic_hook();
    }

    /// How often the earlier hook was reached.
    pub(crate) fn earlier_calls() -> usize {
        EARLIER.load(Ordering::SeqCst)
    }

    /// Run `work` on a thread of that name, and wait until the thread has let go of everything.
    pub(crate) fn on_thread(name: Option<&str>, work: fn()) {
        let (held, ended) = mpsc::channel::<()>();
        let builder = std::thread::Builder::new();
        let builder = match name {
            Some(name) => builder.name(name.to_owned()),
            None => builder,
        };
        builder
            .spawn(move || {
                let _held = held;
                work();
            })
            .unwrap();
        assert_eq!(
            ended.recv_timeout(BOUND),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }

    fn fail() {
        panic!("{MARKER}");
    }

    fn grax_and_other_threads() {
        install_over_counter();
        on_thread(Some("grax-example"), fail);
        assert_eq!(earlier_calls(), 0);
        on_thread(None, fail);
        on_thread(Some("worker"), fail);
        assert_eq!(earlier_calls(), 2);
    }

    #[test]
    fn a_panic_on_a_grax_thread_writes_one_line_and_calls_no_earlier_hook() {
        if let Some(lines) = in_child(
            "panic_hook::tests::a_panic_on_a_grax_thread_writes_one_line_and_calls_no_earlier_hook",
            grax_and_other_threads,
        ) {
            assert_one_line(&lines, "grax-example", "panic_hook.rs");
        }
    }

    fn counted_panics() {
        install_over_counter();
        let before = reported_panics();
        on_thread(Some("worker"), fail);
        on_thread(Some("grax-example"), || {
            let _guard = ExecutionUnitPanicGuard::new();
            assert!(catch_unwind(fail).is_err());
        });
        assert_eq!(reported_panics(), before);
        on_thread(Some("grax-example"), fail);
        on_thread(Some("worker"), || {
            let _scope = GraxThreadScope::new();
            assert!(catch_unwind(fail).is_err());
        });
        assert_eq!(reported_panics(), before + 2);
    }

    #[test]
    fn only_the_panics_reported_for_grax_threads_are_counted() {
        in_child(
            "panic_hook::tests::only_the_panics_reported_for_grax_threads_are_counted",
            counted_panics,
        );
    }

    /// A panic on a worker of this thread, raised again here.
    fn fail_on_a_worker() {
        let caught = std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name("grax-query".to_owned())
                .spawn_scoped(scope, || panic_relay::hold(fail).unwrap_err())
                .unwrap()
                .join()
                .unwrap()
        });
        panic_relay::raise(caught);
    }

    fn relayed_panics() {
        install_over_counter();
        on_thread(Some("grax-example"), || {
            let before = reported_panics();
            let _guard = ExecutionUnitPanicGuard::new();
            assert!(catch_unwind(fail).is_err());
            let own = take_stashed_location();
            assert!(catch_unwind(fail_on_a_worker).is_err());
            // Neither counted nor reported, and said to be where the worker's was.
            assert_eq!(take_stashed_location(), own);
            assert_eq!(reported_panics(), before);
        });
        let before = reported_panics();
        on_thread(Some("grax-example"), fail_on_a_worker);
        assert_eq!(reported_panics(), before + 1);
        assert_eq!(earlier_calls(), 0);
    }

    #[test]
    fn a_workers_panic_is_that_of_the_thread_it_works_for() {
        if let Some(lines) = in_child(
            "panic_hook::tests::a_workers_panic_is_that_of_the_thread_it_works_for",
            relayed_panics,
        ) {
            assert_one_line(&lines, "grax-example", "panic_hook.rs");
        }
    }

    fn marked_twice() {
        install_over_counter();
        on_thread(Some("worker"), || {
            let outer = GraxThreadScope::new();
            drop(GraxThreadScope::new());
            // The inner mark is gone and the outer one holds.
            assert!(catch_unwind(fail).is_err());
            assert_eq!(earlier_calls(), 0);
            drop(outer);
            assert!(catch_unwind(fail).is_err());
        });
        assert_eq!(earlier_calls(), 1);
    }

    #[test]
    fn a_marked_thread_is_covered_only_while_marked() {
        if let Some(lines) = in_child(
            "panic_hook::tests::a_marked_thread_is_covered_only_while_marked",
            marked_twice,
        ) {
            assert_one_line(&lines, "host", "panic_hook.rs");
        }
    }

    fn guarded_on_a_grax_thread() {
        install_over_counter();
        on_thread(Some("grax-example"), || {
            let _guard = ExecutionUnitPanicGuard::new();
            assert!(catch_unwind(fail).is_err());
            assert!(take_stashed_location().is_some());
        });
        assert_eq!(earlier_calls(), 0);
    }

    #[test]
    fn a_guarded_panic_stays_silent_on_a_grax_thread() {
        if let Some(lines) = in_child(
            "panic_hook::tests::a_guarded_panic_stays_silent_on_a_grax_thread",
            guarded_on_a_grax_thread,
        ) {
            assert_eq!(lines, Vec::<String>::new());
        }
    }
}
