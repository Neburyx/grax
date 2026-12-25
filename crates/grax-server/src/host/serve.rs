//! The host's runtime, the only one the server builds, and the wait for unfinished work.

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{sleep, Instant};

use super::{caught, Diagnostics, ExitClass, Failure};
use crate::hosted::LateCloseStatus;
use crate::panic_hook::ExecutionUnitPanicGuard;
use crate::ExecutionService;

/// Blocking threads beyond one for each read slot: one for the shutdown coordinator and one for the
/// late close. No deadline runs while either waits for a thread, so anything else that comes to hold
/// one is added here.
const HOST_BLOCKING_THREADS: usize = 2;

/// The pause between two tries of the late close.
const RETRY_PAUSE: Duration = Duration::from_secs(1);

/// How often the wait is said, after the first time.
const NOTICE_EVERY: Duration = Duration::from_secs(30);

/// Run `work` on a current-thread runtime of the host's own, and end that runtime within `teardown`
/// whatever `work` came to. A panic in `work` itself is kept quiet and its location returned; one in
/// a task of the runtime is left to the panic hook.
pub(super) fn run<T>(
    read_slots: usize,
    teardown: Duration,
    work: impl Future<Output = T>,
) -> Result<T, Failure> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .thread_name("grax-host-worker")
        .thread_stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
        .max_blocking_threads(read_slots.saturating_add(HOST_BLOCKING_THREADS))
        .build()
        .map_err(|error| {
            Failure::new("runtime", error.kind()).with_class(ExitClass::ServiceRefused)
        })?;
    let ran = caught(|| {
        runtime.block_on(async {
            let mut work = pin!(work);
            // Each poll of the host's own future is guarded. Tasks are polled outside it.
            poll_fn(|context| contained_poll(work.as_mut(), context)).await
        })
    });
    // Never dropped instead: that would wait for a blocking task for as long as it runs.
    let ended = caught(move || runtime.shutdown_timeout(teardown));
    ran.and_then(|value| ended.map(|()| value))
        .map_err(Failure::panicked)
}

fn contained_poll<F: Future>(
    work: std::pin::Pin<&mut F>,
    context: &mut std::task::Context<'_>,
) -> std::task::Poll<F::Output> {
    let _guard = ExecutionUnitPanicGuard::new();
    work.poll(context)
}

/// Close what a shutdown of `service` left open, trying until its durable work is finished. The
/// wait has no bound: nothing may be closed, and the process may not end, while that work is left.
///
/// Call it only once the shutdown has published its report: before that it answers `NotDue` too.
pub(super) async fn wait_for_late_close(
    service: &Arc<ExecutionService>,
    diagnostics: &mut Diagnostics,
) -> LateCloseStatus {
    let mut said: Option<Instant> = None;
    loop {
        let closing = Arc::clone(service);
        match tokio::task::spawn_blocking(move || closing.close_after_settlement()).await {
            // A call that did not return says nothing of the work, so it does not end the wait. Its
            // error carries the panic's message and is not read.
            Ok(LateCloseStatus::Unsettled) | Err(_) => {}
            Ok(done) => return done,
        }
        if said.is_none_or(|at| at.elapsed() >= NOTICE_EVERY) {
            // A line that cannot be written changes nothing.
            let _ = diagnostics.write(format_args!("event=waiting detail=unfinished_work"));
            said = Some(Instant::now());
        }
        sleep(RETRY_PAUSE).await;
    }
}
