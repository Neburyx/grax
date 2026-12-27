//! Numbered jobs, as a step has one for each range of its sorts, taken by several threads.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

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

/// Runs the jobs from 0 up to `jobs`, each thread with one of `states`, and gives the states
/// back with what the jobs made, in the order of the jobs. After a failure, or if a thread does
/// not start, no further job is begun; the error is that of the lowest job that failed.
pub(crate) fn each_job<S: Send + 'static, R: Send + 'static>(
    states: Vec<S>,
    jobs: usize,
    cancel: &CancellationToken,
    run: impl Fn(&mut S, usize) -> Result<R, LoadError> + Send + Sync + 'static,
) -> Result<(Vec<S>, Vec<R>), LoadError> {
    let next = Arc::new(AtomicUsize::new(0));
    let failure = Arc::new(Mutex::new(None::<(usize, LoadError)>));
    let (token, shared) = (cancel.clone(), Arc::clone(&failure));
    let unstarted = Arc::new(AtomicBool::new(false));
    let stopped = Arc::clone(&unstarted);
    let stop = move || unstarted.store(true, Ordering::Relaxed);
    let worked = each_on_a_thread_or_stop(states, stop, move |mut state| {
        let lock = || shared.lock().unwrap_or_else(PoisonError::into_inner);
        let mut made = Vec::new();
        let stop = || token.is_cancelled() || stopped.load(Ordering::Relaxed);
        while lock().is_none() && !stop() {
            let job = next.fetch_add(1, Ordering::Relaxed);
            if job >= jobs {
                break;
            }
            match run(&mut state, job) {
                Ok(result) => made.push((job, result)),
                Err(error) => {
                    let mut failure = lock();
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
    let failed = failure
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some((_, error)) = failed {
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
    fn the_ranges_of_some_cuts_cover_every_key() {
        let cuts = vec![vec![2], vec![5]];
        let bounds: Vec<_> = (0..3).map(|at| range_of(&cuts, at)).collect();
        let (two, five) = (Some(&cuts[0][..]), Some(&cuts[1][..]));
        assert_eq!(bounds, [(None, two), (two, five), (five, None)]);
        assert_eq!(range_of(&[], 0), (None, None));
    }
}
