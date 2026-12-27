//! How pieces pass between the thread that cuts them and the threads that work on them. A fixed
//! number of pieces is in flight: the cutter waits for one to come back before it reads on.
//!
//! Pieces are numbered as they are cut. Names are settled in that order, each piece in its turn.
//! When a piece fails, those before it still finish, so that the failure reported is that of the
//! earliest piece whatever the threads; those after it are given up, and nothing waits for them.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use super::LoadError;
use crate::{Header, Options, Piece};

/// A piece to be worked on.
pub(crate) struct Job {
    pub(crate) number: u64,
    pub(crate) first_id: u64,
    pub(crate) header: Arc<Header>,
    /// The marks of the piece's group.
    pub(crate) options: Options,
    pub(crate) piece: Piece,
}

struct State<S> {
    free: Vec<Piece>,
    queue: VecDeque<Job>,
    /// No piece is cut any more.
    closed: bool,
    /// The number of the piece whose turn it is.
    turn: u64,
    /// The failure of the earliest piece that has one.
    failure: Option<(u64, LoadError)>,
    shared: S,
    /// How often a thread was found to have to wait.
    #[cfg(test)]
    waits: usize,
}

impl<S> State<S> {
    fn given_up(&self, number: u64) -> bool {
        matches!(&self.failure, Some((failed, _)) if *failed < number)
    }
}

pub(crate) struct Flow<S> {
    state: Mutex<State<S>>,
    changed: Condvar,
}

impl<S> Flow<S> {
    /// `shared` is what the pieces settle in turn.
    pub(crate) fn new(pieces: usize, shared: S) -> Self {
        let state = State {
            free: std::iter::repeat_with(Piece::default)
                .take(pieces)
                .collect(),
            queue: VecDeque::new(),
            closed: false,
            turn: 0,
            failure: None,
            shared,
            #[cfg(test)]
            waits: 0,
        };
        Self {
            state: Mutex::new(state),
            changed: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<S>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait_while<'a>(
        &self,
        state: MutexGuard<'a, State<S>>,
        mut blocked: impl FnMut(&mut State<S>) -> bool,
    ) -> MutexGuard<'a, State<S>> {
        // Counted under the lock: whoever sees the count finds the thread waiting.
        let waited = self.changed.wait_while(state, |state| {
            let blocked = blocked(state);
            #[cfg(test)]
            {
                state.waits += usize::from(blocked);
            }
            blocked
        });
        waited.unwrap_or_else(PoisonError::into_inner)
    }

    /// A piece to fill, when one is free; `None` once anything has failed.
    pub(crate) fn free_piece(&self) -> Option<Piece> {
        let state = self.lock();
        let mut state = self.wait_while(state, |s| s.free.is_empty() && s.failure.is_none());
        match state.failure {
            Some(_) => None,
            None => state.free.pop(),
        }
    }

    pub(crate) fn send(&self, job: Job) {
        self.lock().queue.push_back(job);
        self.changed.notify_all();
    }

    /// No more pieces come.
    pub(crate) fn close(&self) {
        self.lock().closed = true;
        self.changed.notify_all();
    }

    /// The next piece to work on; `None` when there is none and none will come.
    pub(crate) fn next_job(&self) -> Option<Job> {
        let state = self.lock();
        let mut state = self.wait_while(state, |s| s.queue.is_empty() && !s.closed);
        loop {
            let job = state.queue.pop_front()?;
            if !state.given_up(job.number) {
                return Some(job);
            }
            state.free.push(job.piece);
        }
    }

    pub(crate) fn give_back(&self, piece: Piece) {
        self.lock().free.push(piece);
        self.changed.notify_all();
    }

    /// Waits for the turn of piece `number`, runs `settle` in it and passes the turn on. `None`
    /// if an earlier piece has failed, and then the turn never comes.
    pub(crate) fn in_turn<T>(&self, number: u64, settle: impl FnOnce(&mut S) -> T) -> Option<T> {
        let state = self.lock();
        let mut state = self.wait_while(state, |s| s.turn != number && !s.given_up(number));
        if state.given_up(number) {
            return None;
        }
        let settled = settle(&mut state.shared);
        state.turn += 1;
        drop(state);
        self.changed.notify_all();
        Some(settled)
    }

    /// Keeps what a piece made, after its turn.
    pub(crate) fn keep(&self, keep: impl FnOnce(&mut S)) {
        keep(&mut self.lock().shared);
    }

    /// Records that piece `number` failed. A panic outranks every refusal, also an earlier one:
    /// that the report does not depend on the threads holds for refusals, not for panics.
    pub(crate) fn fail(&self, number: u64, error: LoadError) {
        let mut state = self.lock();
        let replaces = match &state.failure {
            None => true,
            Some((_, LoadError::Panicked)) => false,
            Some((failed, _)) => matches!(error, LoadError::Panicked) || number < *failed,
        };
        if replaces {
            // What is given up stays given up, so the number never goes up.
            let number = state.failure.take().map_or(number, |(f, _)| f.min(number));
            state.failure = Some((number, error));
        }
        drop(state);
        self.changed.notify_all();
    }

    /// Whether anything has failed.
    pub(crate) fn failed(&self) -> bool {
        self.lock().failure.is_some()
    }

    /// What the pieces settled, or the failure. Called when no thread works any more.
    pub(crate) fn finish(self) -> Result<S, LoadError> {
        let state = self.state.into_inner();
        let state = state.unwrap_or_else(PoisonError::into_inner);
        match state.failure {
            Some((_, error)) => Err(error),
            None => Ok(state.shared),
        }
    }
}

/// The threads that work on the pieces. Dropped without being joined, as when the cutter
/// unwinds, it records a panic and still waits for them.
pub(crate) struct Team<'a, S, T> {
    flow: &'a Flow<S>,
    threads: Vec<JoinHandle<T>>,
}

impl<'a, S, T> Team<'a, S, T> {
    pub(crate) fn new(flow: &'a Flow<S>) -> Self {
        Self {
            flow,
            threads: Vec::new(),
        }
    }

    pub(crate) fn add(&mut self, thread: JoinHandle<T>) {
        self.threads.push(thread);
    }

    /// Closes the flow and waits: what the threads gave back, and whether one panicked.
    pub(crate) fn join(mut self) -> (Vec<T>, bool) {
        self.flow.close();
        let mut panicked = false;
        let given = self.threads.drain(..).filter_map(|thread| {
            let joined = thread.join();
            panicked |= joined.is_err();
            joined.ok()
        });
        (given.collect(), panicked)
    }
}

impl<S, T> Drop for Team<'_, S, T> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Before the close: no thread may take the end of the pieces for success.
            self.flow.fail(0, LoadError::Panicked);
        }
        self.flow.close();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// Held while a piece is worked on: if the thread unwinds with it, the piece has failed.
pub(crate) struct InFlight<'a, S> {
    flow: &'a Flow<S>,
    number: u64,
}

impl<'a, S> InFlight<'a, S> {
    pub(crate) fn new(flow: &'a Flow<S>, number: u64) -> Self {
        Self { flow, number }
    }
}

impl<S> Drop for InFlight<'_, S> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.flow.fail(self.number, LoadError::Panicked);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    /// Returns once a thread waits on `flow`.
    fn until_one_waits<S>(flow: &Flow<S>) {
        while flow.lock().waits == 0 {
            std::thread::yield_now();
        }
    }

    fn refused(what: &str) -> LoadError {
        LoadError::Thread(io::Error::other(what.to_owned()))
    }

    #[test]
    fn a_piece_that_waits_is_released_when_an_earlier_one_fails_or_panics() {
        for panics in [false, true] {
            let flow = Arc::new(Flow::new(1, ()));
            let held = Arc::clone(&flow);
            let waiting = std::thread::spawn(move || held.in_turn(1, |()| ()).is_none());
            until_one_waits(&flow);
            let held = Arc::clone(&flow);
            let failing = std::thread::spawn(move || {
                let _in_flight = InFlight::new(&held, 0);
                assert!(!panics, "a piece that panics");
                held.fail(0, refused("first"));
            });
            assert_eq!(failing.join().is_err(), panics);
            assert!(waiting.join().unwrap());
            assert!(flow.free_piece().is_none());
            let error = Arc::into_inner(flow).unwrap().finish().unwrap_err();
            assert_eq!(matches!(error, LoadError::Panicked), panics);
        }
    }

    #[test]
    fn a_cutter_that_waits_for_a_piece_is_released_by_a_failure() {
        let flow = Arc::new(Flow::new(1, ()));
        let taken = flow.free_piece();
        assert!(taken.is_some());
        let held = Arc::clone(&flow);
        let cutter = std::thread::spawn(move || held.free_piece().is_none());
        until_one_waits(&flow);
        flow.fail(0, refused("first"));
        assert!(cutter.join().unwrap());
    }

    #[test]
    fn pieces_before_a_failed_one_take_their_turn_and_the_earliest_failure_stays() {
        let flow = Flow::new(1, Vec::new());
        flow.fail(2, refused("third"));
        for number in 0..3 {
            let settled = flow.in_turn(number, |settled| settled.push(number));
            assert!(settled.is_some());
        }
        assert!(flow.in_turn(3, |_| ()).is_none());
        flow.fail(1, refused("second"));
        flow.fail(4, refused("fifth"));
        let error = flow.finish().unwrap_err().to_string();
        assert!(error.ends_with("second"), "{error}");
    }
}
