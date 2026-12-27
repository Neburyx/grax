//! Numbered jobs, as a step has one for each range of its sorts, taken by several threads.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use grax_core::CancellationToken;

use crate::load::LoadError;
use crate::threads::each_on_a_thread_or_stop;

/// The ranges of a sort for each thread, so that one that is slow does not hold up the rest.
pub(crate) const RANGES: usize = 4;

/// The bounds of range `at` of those `cuts` make: the first of them and the last are open.
pub(crate) fn range_of(cuts: &[Vec<u8>], at: usize) -> (Option<&[u8]>, Option<&[u8]>) {
    let from = at.checked_sub(1).and_then(|at| cuts.get(at));
    (from.map(Vec::as_slice), cuts.get(at).map(Vec::as_slice))
}

/// What the threads share: a job is taken in the same step as the look at whether to go on.
#[derive(Default)]
struct Queue {
    next: usize,
    /// The failure of the lowest job that has one.
    failure: Option<(usize, LoadError)>,
    /// A thread did not start, or a job panicked.
    stopped: bool,
}

fn lock(queue: &Mutex<Queue>) -> MutexGuard<'_, Queue> {
    queue.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Held while a job runs: if it unwinds, no further job is begun.
struct StopOnPanic<'a>(&'a Mutex<Queue>);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            lock(self.0).stopped = true;
        }
    }
}

/// Runs the jobs from 0 up to `jobs`, each thread with one of `states`, and gives the states
/// back with what the jobs made, in the order of the jobs. After a failure or a panic, or if a
/// thread does not start, no further job is begun; of failures, that of the lowest job is
/// reported.
pub(crate) fn each_job<S: Send + 'static, R: Send + 'static>(
    states: Vec<S>,
    jobs: usize,
    cancel: &CancellationToken,
    run: impl Fn(&mut S, usize) -> Result<R, LoadError> + Send + Sync + 'static,
) -> Result<(Vec<S>, Vec<R>), LoadError> {
    let queue = Arc::new(Mutex::new(Queue::default()));
    let (token, shared) = (cancel.clone(), Arc::clone(&queue));
    let unstarted = Arc::clone(&queue);
    let stop = move || lock(&unstarted).stopped = true;
    let worked = each_on_a_thread_or_stop(states, stop, move |mut state| {
        let take = || {
            let mut queue = lock(&shared);
            let done = queue.stopped || queue.failure.is_some() || token.is_cancelled();
            (!done && queue.next < jobs).then(|| {
                queue.next += 1;
                queue.next - 1
            })
        };
        let mut made = Vec::new();
        while let Some(job) = take() {
            let _stop = StopOnPanic(&shared);
            match run(&mut state, job) {
                Ok(result) => made.push((job, result)),
                Err(error) => {
                    let failure = &mut lock(&shared).failure;
                    if failure.as_ref().is_none_or(|(failed, _)| job < *failed) {
                        *failure = Some((job, error));
                    }
                }
            }
        }
        (state, made)
    })?;
    if cancel.is_cancelled() {
        return Err(LoadError::Cancelled);
    }
    if let Some((_, error)) = lock(&queue).failure.take() {
        return Err(error);
    }
    let mut states = Vec::with_capacity(worked.len());
    let mut made = Vec::with_capacity(jobs);
    for (state, results) in worked {
        states.push(state);
        made.extend(results);
    }
    if made.len() != jobs {
        return Err(LoadError::Sink("a job of the import was not done".into()));
    }
    made.sort_unstable_by_key(|(job, _)| *job);
    Ok((states, made.into_iter().map(|(_, result)| result).collect()))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::Sender;
    use std::sync::Barrier;
    use std::time::Duration;

    use super::*;

    #[test]
    fn results_are_in_the_order_of_the_jobs_whatever_the_threads() {
        for threads in [1, 2, 7] {
            let cancel = CancellationToken::new();
            let states = vec![0; threads];
            let (states, made) = each_job(states, 100, &cancel, |done, job| {
                *done += 1;
                Ok(job * 2)
            })
            .unwrap();
            assert_eq!(made, (0..100).map(|job| job * 2).collect::<Vec<_>>());
            assert_eq!(states.iter().sum::<usize>(), 100);
        }
    }

    #[test]
    fn the_failure_of_the_lowest_job_is_reported_and_a_cancel_outranks_it() {
        for threads in [1, 4] {
            let cancel = CancellationToken::new();
            let run = |(): &mut (), job: usize| match job {
                3 | 4 => Err(LoadError::Sink(format!("job {job}").into())),
                _ => Ok(()),
            };
            let error = each_job(vec![(); threads], 50, &cancel, run).err();
            assert_eq!(error.unwrap().to_string(), "job 3");
            let token = cancel.clone();
            let error = each_job(vec![(); threads], 50, &cancel, move |(), job| {
                if job == 5 {
                    token.cancel();
                }
                Ok(())
            });
            assert!(matches!(error, Err(LoadError::Cancelled)));
        }
    }

    #[test]
    fn a_job_that_panics_stops_the_others() {
        let cancel = CancellationToken::new();
        let ran = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&ran);
        let done = each_job(vec![(); 4], 1000, &cancel, move |(), job| {
            count.fetch_add(1, Ordering::Relaxed);
            assert!(job > 0, "the first job panics");
            std::thread::sleep(Duration::from_millis(1));
            Ok(())
        });
        assert!(matches!(done, Err(LoadError::Panicked)));
        let ran = ran.load(Ordering::Relaxed);
        assert!(ran < 100, "{ran}");
    }

    /// Sends when it is dropped, here with the thread that holds it.
    struct Ended(Sender<()>);

    impl Drop for Ended {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    #[test]
    fn of_two_failures_that_arrive_the_later_job_first_the_lower_is_reported() {
        thread_local!(static ENDED: RefCell<Option<Ended>> = const { RefCell::new(None) });
        let cancel = CancellationToken::new();
        let (ended, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        let both = Barrier::new(2);
        let done = each_job(vec![(); 2], 2, &cancel, move |(), job| {
            both.wait();
            if job == 1 {
                ENDED.set(Some(Ended(ended.clone())));
            } else {
                // Until the thread of job 1 is gone, so that its failure is in.
                wait.lock().unwrap().recv().unwrap();
            }
            Err::<(), _>(LoadError::Sink(format!("job {job}").into()))
        });
        assert_eq!(done.err().unwrap().to_string(), "job 0");
    }

    #[test]
    fn a_cancel_outranks_an_error_of_the_same_job() {
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let done = each_job(vec![(); 2], 10, &cancel, move |(), job| {
            if job < 2 {
                return Ok(());
            }
            token.cancel();
            Err::<(), _>(LoadError::Sink("refused".into()))
        });
        assert!(matches!(done, Err(LoadError::Cancelled)));
    }

    #[test]
    fn the_ranges_of_some_cuts_cover_every_key() {
        let cuts = vec![vec![2], vec![5]];
        let bounds: Vec<_> = (0..3).map(|at| range_of(&cuts, at)).collect();
        let (two, five) = (Some(&cuts[0][..]), Some(&cuts[1][..]));
        assert_eq!(bounds, [(None, two), (two, five), (five, None)]);
        assert_eq!(range_of(&[], 0), (None, None));
    }
}
