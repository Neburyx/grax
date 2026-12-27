//! A stage of the import: the groups of one kind are cut into pieces on the calling thread and
//! each thread works on one piece at a time.

use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use grax_core::CancellationToken;

use super::flow::{Flow, InFlight, Job, Team};
use super::LoadError;
use crate::places::Places;
use crate::Source;

/// How much runs at once.
pub struct Work<S> {
    /// The pieces in flight, which bounds the memory. Not zero.
    pub pieces: usize,
    /// One for each thread; not empty.
    pub sinks: Vec<S>,
    /// Looked at before each piece is cut and before it is worked on.
    pub cancel: CancellationToken,
    /// Raised by the rows of each piece that is done.
    pub rows: Arc<AtomicU64>,
}

/// What one thread does with the pieces.
pub(super) trait Worker: Send + 'static {
    /// What the pieces settle in turn.
    type Shared: Send + 'static;
    /// What the thread gives back.
    type Sink: Send + 'static;

    fn piece(&mut self, flow: &Flow<Self::Shared>, job: &Job) -> Result<(), LoadError>;

    /// No piece is left; `failed` if the stage has failed.
    fn end(self, failed: bool) -> Self::Sink;
}

pub(super) fn check<S>(work: &Work<S>) -> Result<(), LoadError> {
    if work.pieces == 0 || work.sinks.is_empty() {
        let none = "an import needs a piece and a thread";
        return Err(grax_storage::StorageError::InvalidArgument { reason: none }.into());
    }
    Ok(())
}

/// What the pieces settled, what the threads gave back, and where each row's id is from.
type Ran<W> = (<W as Worker>::Shared, Vec<<W as Worker>::Sink>, Places);

/// Runs a thread for each of `workers` over the files of `sources`, in that order.
pub(super) fn run<R: Read, W: Worker>(
    sources: Vec<Source<R>>,
    pieces: usize,
    cancel: &CancellationToken,
    rows: &Arc<AtomicU64>,
    workers: Vec<W>,
    shared: W::Shared,
) -> Result<Ran<W>, LoadError> {
    let flow = Arc::new(Flow::new(pieces, shared));
    let mut team = Team::new(&flow);
    let mut unstarted = None;
    for worker in workers {
        let (flow, cancel) = (Arc::clone(&flow), cancel.clone());
        let rows = Arc::clone(rows);
        let spawned = std::thread::Builder::new()
            .name("grax-import-worker".to_owned())
            .spawn(move || work(&flow, &cancel, &rows, worker));
        match spawned {
            Ok(thread) => team.add(thread),
            Err(error) => {
                unstarted = Some(error);
                break;
            }
        }
    }
    let places = match unstarted {
        Some(_) => Places::default(),
        None => cut(&flow, cancel, sources),
    };
    let (sinks, panicked) = team.join();
    if let Some(error) = unstarted {
        return Err(LoadError::Thread(error));
    }
    let flow = Arc::into_inner(flow).ok_or(LoadError::Panicked)?;
    let shared = flow.finish()?;
    if panicked {
        return Err(LoadError::Panicked);
    }
    Ok((shared, sinks, places))
}

/// Cuts the groups one after another and gives each piece its ids.
fn cut<R: Read, S>(flow: &Flow<S>, cancel: &CancellationToken, sources: Vec<Source<R>>) -> Places {
    let mut places = Places::default();
    let mut number = 0;
    for (group, mut source) in sources.into_iter().enumerate() {
        let header = Arc::clone(source.header());
        loop {
            let Some(mut piece) = flow.free_piece() else {
                return places;
            };
            if cancel.is_cancelled() {
                flow.fail(number, LoadError::Cancelled);
                return places;
            }
            match source.next_piece(&mut piece) {
                Ok(true) => {
                    let first_id = places.take(group, &header, &piece);
                    let header = Arc::clone(&header);
                    flow.send(Job {
                        number,
                        first_id,
                        header,
                        options: source.options(),
                        piece,
                    });
                    number += 1;
                }
                Ok(false) => {
                    flow.give_back(piece);
                    break;
                }
                Err(error) => {
                    flow.fail(number, error.into());
                    return places;
                }
            }
        }
    }
    places
}

/// A thread: piece after piece until none is left.
fn work<W: Worker>(
    flow: &Flow<W::Shared>,
    cancel: &CancellationToken,
    rows: &AtomicU64,
    mut worker: W,
) -> W::Sink {
    while let Some(job) = flow.next_job() {
        let _in_flight = InFlight::new(flow, job.number);
        let done = match cancel.is_cancelled() {
            true => Err(LoadError::Cancelled),
            false => worker.piece(flow, &job),
        };
        match done {
            Ok(()) => {
                rows.fetch_add(job.piece.rows(), Ordering::Relaxed);
            }
            Err(error) => flow.fail(job.number, error),
        }
        flow.give_back(job.piece);
    }
    worker.end(flow.failed())
}
