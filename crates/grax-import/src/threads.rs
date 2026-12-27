//! Named threads for work that is not a pass over the files.

use std::sync::Arc;

use crate::load::LoadError;

/// Runs each of `items` on a thread of its own and gives what they return, in order. All are
/// joined before this returns.
pub(crate) fn each_on_a_thread<T: Send + 'static, R: Send + 'static>(
    items: Vec<T>,
    run: impl Fn(T) -> R + Send + Sync + 'static,
) -> Result<Vec<R>, LoadError> {
    each_on_a_thread_or_stop(items, || {}, run)
}

/// The same; if a thread does not start, `stop` tells those that did, before they are waited for.
pub(crate) fn each_on_a_thread_or_stop<T: Send + 'static, R: Send + 'static>(
    items: Vec<T>,
    stop: impl FnOnce(),
    run: impl Fn(T) -> R + Send + Sync + 'static,
) -> Result<Vec<R>, LoadError> {
    let run = Arc::new(run);
    let mut threads = Vec::with_capacity(items.len());
    let mut unstarted = None;
    for item in items {
        let run = Arc::clone(&run);
        let spawned = std::thread::Builder::new()
            .name("grax-import-worker".to_owned())
            .spawn(move || run(item));
        match spawned {
            Ok(thread) => threads.push(thread),
            Err(error) => {
                unstarted = Some(error);
                break;
            }
        }
    }
    if unstarted.is_some() {
        stop();
    }
    let joined: Vec<_> = threads.into_iter().map(|thread| thread.join()).collect();
    if let Some(error) = unstarted {
        return Err(LoadError::Thread(error));
    }
    let given: Result<Vec<R>, _> = joined.into_iter().collect();
    given.map_err(|_| LoadError::Panicked)
}
