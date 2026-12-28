//! Folds one aggregation on several threads. The label under the aggregation's input is cut into
//! chunks of ids, each thread compiles its own pipeline over one chunk at a time, and the folds of
//! the chunks are taken into one in id order, which is the order a single scan has its rows in.
//!
//! The statement's own thread folds the leading chunks first, until it has seen enough rows to
//! settle how the fold goes and which label bitmaps are worth building. Whatever a part is refused,
//! the operator folds its input once more on one thread, as if it had never been split.
//!
//! Each part scans its ids as one scan of the label would. Where any took the pass over the node
//! records, the parts have to have given as many nodes as the label counts; if not, one thread
//! scans the label again and reports it.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::ops::RangeInclusive;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;

use grax_core::panic_relay::{self, Caught};
use grax_core::{
    CancellationToken, DatabaseId, Deadline, LabelId, MemoryGovernor, Value,
    STATEMENT_THREAD_STACK_BYTES,
};
use grax_storage::{RangeTally, RefCatalog, SnapshotRead, StorageError};
use grax_topology::{StoreProductTopology, TopologyError};
use grax_traverse::{Aggregate, Caps, ExecCtx, Folded, NoProfile, Parts, TraverseError};

use crate::eval::{ParameterSets, SharedSets};
use crate::execute::{compile_part, ExecError, SplitPlan};
use crate::label_bitmap::{LabelBitmaps, SharedBitmaps};
use crate::physical::{PhysicalOp, PhysicalPlan};
use crate::statement_catalog::StatementCatalog;
use crate::Slot;

/// The chunks a label is cut into. It does not depend on the threads, so that the rows are added
/// up in the same order on any number of them, unless memory is refused: then one thread folds
/// them all, in its own order.
const CHUNKS: usize = 64;
/// The most threads one statement starts, whatever it may use.
const MOST_THREADS: usize = 16;
/// The rows the statement's own thread folds before others start.
const LEADING_ROWS: u64 = 16_384;

/// That the statement may fold on `threads` threads, and the snapshot they fork.
pub(crate) struct SplitBy<'t> {
    pub(crate) read: &'t SnapshotRead,
    pub(crate) threads: usize,
}

/// The label whose scan the input stands on, if it is that scan and expansions from it.
pub(crate) fn anchor(input: &PhysicalPlan) -> Option<LabelId> {
    let PhysicalPlan::Scan(scan) = input else {
        return None;
    };
    let mut op = scan;
    loop {
        match op {
            PhysicalOp::Expand { child, .. } => op = child.as_ref(),
            PhysicalOp::LabelScan { label, .. } => return Some(*label),
            _ => return None,
        }
    }
}

/// What the scans of all the chunks have given.
#[derive(Default)]
struct Scanned {
    yielded: AtomicU64,
    passed: AtomicBool,
    /// The node records the threads asked the engine for.
    #[cfg(test)]
    record_reads: AtomicU64,
    /// The threads that ran, the sets of lists they built, and the folds that saw themselves
    /// stopped.
    #[cfg(test)]
    workers: AtomicU64,
    #[cfg(test)]
    sets_built: AtomicU64,
    #[cfg(test)]
    halted: AtomicU64,
    /// The faults that had a worker panic, and the rows the workers answered from a set.
    #[cfg(test)]
    panics: AtomicU64,
    #[cfg(test)]
    set_hits: AtomicU64,
    /// A fold has come to where it is held.
    #[cfg(test)]
    holding: AtomicBool,
}

impl Scanned {
    fn add(&self, (yielded, passed): (u64, bool)) {
        self.yielded.fetch_add(yielded, Ordering::Relaxed);
        self.passed.fetch_or(passed, Ordering::Relaxed);
    }

    /// Whether `counted`, the label's stored count, allows for what was given.
    fn agrees_with(&self, counted: u64) -> bool {
        !self.passed.load(Ordering::Relaxed) || self.yielded.load(Ordering::Relaxed) == counted
    }
}

/// The parts of one aggregation.
pub(crate) struct Split<'t> {
    pub(crate) read: &'t SnapshotRead,
    pub(crate) threads: usize,
    pub(crate) label: LabelId,
    pub(crate) plan: SplitPlan,
    pub(crate) scopes: &'t BTreeMap<String, Slot>,
    pub(crate) next_scope: Option<&'t BTreeMap<String, Slot>>,
    pub(crate) params: &'t HashMap<String, Value>,
    pub(crate) db: DatabaseId,
    pub(crate) governor: &'t MemoryGovernor,
    pub(crate) caps: Caps,
    pub(crate) cancel: Option<CancellationToken>,
    pub(crate) deadline: Option<Deadline>,
}

/// Ends the work of chunks whose folds are no longer wanted.
struct Halt {
    /// No further chunk is taken up.
    stop: AtomicBool,
    /// Each chunk's fold looks at its own, as it looks at a statement's cancel.
    tokens: Vec<CancellationToken>,
}

impl Halt {
    /// The chunks' tokens are children of the statement's: its cancel is seen by every fold as it
    /// is by the statement's own thread.
    fn new(chunks: usize, statement: Option<&CancellationToken>) -> Self {
        let token = |_| statement.map_or_else(CancellationToken::new, CancellationToken::child);
        Self {
            stop: AtomicBool::new(false),
            tokens: (0..chunks).map(token).collect(),
        }
    }

    /// Stops the chunks after `chunk`, which has failed. Those before it go on, for one of them
    /// may fail too and its error would be the statement's.
    fn above(&self, chunk: usize) {
        self.stop.store(true, Ordering::Relaxed);
        for token in self.tokens.iter().skip(chunk + 1) {
            token.cancel();
        }
    }

    fn all(&self) {
        self.stop.store(true, Ordering::Relaxed);
        self.tokens.iter().for_each(CancellationToken::cancel);
    }
}

struct HaltOnDrop<'h>(&'h Halt);

impl Drop for HaltOnDrop<'_> {
    fn drop(&mut self) {
        self.0.all();
    }
}

/// What the leading thread has built and the others only read.
struct Shared {
    bitmaps: SharedBitmaps,
    sets: SharedSets,
}

/// What one thread needs to fold chunks, with its own forks of the snapshot.
struct Worker<'a> {
    plan: &'a SplitPlan,
    topology: StoreProductTopology<SnapshotRead>,
    scope: &'a BTreeMap<String, Slot>,
    next_scope: Option<&'a BTreeMap<String, Slot>>,
    params: &'a HashMap<String, Value>,
    db: DatabaseId,
    governor: &'a MemoryGovernor,
    caps: Caps,
    /// The statement's, for a test to cancel.
    #[cfg(test)]
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
    scanned: &'a Scanned,
    /// Chunks whose fold a test has fail.
    #[cfg(test)]
    failing: &'static [usize],
    /// The chunk at which a test has the statement cancelled.
    #[cfg(test)]
    cancel_at: Option<usize>,
    /// What a test has happen as a thread comes to a chunk.
    #[cfg(test)]
    faults: tests::Faults,
}

/// Why a part did not give a fold.
enum Failed {
    /// Something was refused that one thread may get by without.
    Refused,
    Error(TraverseError),
    Panicked(Caught),
}

impl From<TraverseError> for Failed {
    fn from(error: TraverseError) -> Self {
        match error {
            TraverseError::Resource(_)
            | TraverseError::Storage(StorageError::Resource(_))
            | TraverseError::Topology(TopologyError::Storage(StorageError::Resource(_))) => {
                Self::Refused
            }
            error => Self::Error(error),
        }
    }
}

impl From<ExecError> for Failed {
    fn from(error: ExecError) -> Self {
        match error {
            ExecError::Traverse(error) => error.into(),
            // The statement's own thread has compiled the same plan.
            _ => Self::Refused,
        }
    }
}

impl Worker<'_> {
    /// Folds chunks as they come up until none is left or one has failed, sending each's fold.
    fn run(
        &self,
        chunks: &[RangeInclusive<u64>],
        next: &AtomicUsize,
        halt: &Halt,
        shared: &Shared,
        by_node: Option<usize>,
        send: &mpsc::Sender<(usize, Result<Folded, Failed>)>,
    ) {
        let view = self.topology.read();
        let lookups = RefCatalog::new(view);
        // Kept across the chunks, so that a property's name is looked up once and not for each row.
        let catalog = StatementCatalog::new(&lookups, false);
        let param_cache = RefCell::default();
        let parameter_sets = ParameterSets::holding(&shared.sets);
        let tally = if self.scanned.passed.load(Ordering::Relaxed) {
            RangeTally::after_a_pass()
        } else {
            RangeTally::default()
        };
        let bitmaps = Rc::new(RefCell::new(LabelBitmaps::frozen(
            view,
            self.governor,
            &shared.bitmaps,
        )));
        #[cfg(test)]
        self.scanned.workers.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        let (built, hits) = crate::eval::SET_USE.get();
        while !halt.stop.load(Ordering::Relaxed) {
            let chunk = next.fetch_add(1, Ordering::Relaxed);
            let Some(ids) = chunks.get(chunk) else {
                break;
            };
            #[cfg(test)]
            tests::cancel(self.cancel_at, chunk, &self.cancel);
            #[cfg(test)]
            self.faults.come_to(chunk, halt, self.scanned);
            let part = self.chunk(
                ids.clone(),
                None,
                by_node,
                false,
                &bitmaps,
                &parameter_sets,
                &catalog,
                &param_cache,
                &tally,
                Some(&halt.tokens[chunk]),
            );
            #[cfg(test)]
            let part = tests::failed(self.failing, chunk, part);
            if part.is_err() {
                halt.above(chunk);
            }
            if send.send((chunk, part)).is_err() {
                break;
            }
        }
        #[cfg(test)]
        tests::used(self.scanned, built, hits);
    }

    /// Folds the chunk `ids` into `into`, or into a new part that folds by node as `by_node` says.
    #[allow(clippy::too_many_arguments)]
    fn chunk<'w>(
        &'w self,
        ids: RangeInclusive<u64>,
        into: Option<Folded>,
        by_node: Option<usize>,
        leading: bool,
        bitmaps: &Rc<RefCell<LabelBitmaps<'w, SnapshotRead>>>,
        parameter_sets: &ParameterSets,
        catalog: &'w StatementCatalog<'w>,
        param_cache: &'w RefCell<HashMap<String, Value>>,
        tally: &'w RangeTally,
        cancel: Option<&CancellationToken>,
    ) -> Result<Folded, Failed> {
        let mut part = compile_part(
            self.plan,
            ids,
            tally,
            &self.topology,
            catalog,
            self.scope,
            self.next_scope,
            self.params,
            param_cache,
            self.db,
            self.governor,
            self.caps,
            cancel.cloned(),
            self.deadline,
            Rc::clone(bitmaps),
            parameter_sets.clone(),
        )?;
        let folded = match into {
            Some(folded) => folded,
            None if leading => part.aggregate.start_fold(self.governor)?,
            None => part.aggregate.start_part(self.governor, by_node)?,
        };
        let profile = NoProfile;
        let mut ctx = ExecCtx::new(&profile, self.governor, self.caps);
        if let Some(cancel) = cancel {
            ctx = ctx.with_cancel(cancel.clone());
        }
        if let Some(deadline) = self.deadline {
            ctx = ctx.with_deadline(deadline);
        }
        #[cfg(test)]
        let before = self.topology.read().node_reads_for_test();
        let whole = part
            .aggregate
            .fold(folded, part.input.as_mut(), &mut part.frame, &ctx)?;
        #[cfg(test)]
        self.scanned.record_reads.fetch_add(
            self.topology.read().node_reads_for_test() - before,
            Ordering::Relaxed,
        );
        self.scanned.add(tally.take());
        whole.ok_or(Failed::Refused)
    }
}

impl Split<'_> {
    fn worker<'a>(&'a self, scanned: &'a Scanned) -> Worker<'a> {
        Worker {
            scanned,
            plan: &self.plan,
            topology: StoreProductTopology::with_governor(self.read.fork(), self.governor.clone()),
            scope: self.scopes,
            next_scope: self.next_scope,
            params: self.params,
            db: self.db,
            governor: self.governor,
            caps: self.caps,
            #[cfg(test)]
            cancel: self.cancel.clone(),
            deadline: self.deadline,
            #[cfg(test)]
            failing: tests::FAILING.get(),
            #[cfg(test)]
            cancel_at: tests::CANCEL_AT.get(),
            #[cfg(test)]
            faults: tests::FAULTS.get(),
        }
    }

    /// The chunks of the label's ids, ascending and apart.
    fn chunks(&self) -> Result<Vec<RangeInclusive<u64>>, TraverseError> {
        let rows = self.read.label_cardinality(self.label)?;
        if rows <= leading_rows() {
            return Ok(Vec::new());
        }
        let ranges = self.read.label_ranges(self.label.get())?;
        let count = ranges.len().min(CHUNKS);
        Ok((0..count)
            .map(|i| {
                let first = i * ranges.len() / count;
                let last = (i + 1) * ranges.len() / count - 1;
                *ranges[first].start()..=*ranges[last].end()
            })
            .collect())
    }

    /// The whole input folded, if the scans of its chunks gave what the label counts.
    fn folded<P>(
        &self,
        aggregate: &Aggregate<'_, P>,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<Folded, Failed> {
        let scanned = Scanned::default();
        let folded = self.folded_in_chunks(aggregate, ctx, &scanned);
        #[cfg(test)]
        tests::seen(&scanned);
        let folded = folded?;
        let counted = self
            .read
            .label_cardinality(self.label)
            .map_err(TraverseError::from)?;
        if !scanned.agrees_with(counted) {
            return Err(Failed::Refused);
        }
        Ok(folded)
    }

    /// The leading chunks folded here, the rest on their own threads.
    fn folded_in_chunks<P>(
        &self,
        aggregate: &Aggregate<'_, P>,
        ctx: &ExecCtx<'_, P>,
        scanned: &Scanned,
    ) -> Result<Folded, Failed> {
        let chunks = self.chunks()?;
        if chunks.len() < 2 {
            return Err(Failed::Refused);
        }
        let (mut folded, done, shared) = self.lead(&chunks, scanned)?;
        if done == chunks.len() {
            return Ok(folded);
        }
        let threads = self.threads.min(chunks.len() - done).min(MOST_THREADS);
        let by_node = folded.by_node().then(|| folded.limit() / threads);
        let next = AtomicUsize::new(done);
        let halt = Halt::new(chunks.len(), self.cancel.as_ref());
        let (send, receive) = mpsc::channel();
        let (next, halt, chunks, shared) = (&next, &halt, &chunks, &shared);
        let (mut failed, mut panicked) = (None, None);
        std::thread::scope(|scope| {
            // However this thread leaves, a panic included, the others stop.
            let _halted = HaltOnDrop(halt);
            for nth in 0..threads {
                let worker = self.worker(scanned);
                let send = send.clone();
                let work = move || {
                    let folding = || worker.run(chunks, next, halt, shared, by_node, &send);
                    if let Err(caught) = panic_relay::hold(folding) {
                        halt.all();
                        // The channel is read to its end, so this arrives.
                        let _ = send.send((usize::MAX, Err(Failed::Panicked(caught))));
                    }
                };
                if spawn_refused(nth)
                    || std::thread::Builder::new()
                        .name("grax-query".to_owned())
                        .stack_size(STATEMENT_THREAD_STACK_BYTES)
                        .spawn_scoped(scope, work)
                        .is_err()
                {
                    halt.all();
                    failed = Some(Failed::Refused);
                    break;
                }
            }
            drop(send);
            // Taken in id order, so the error of the lowest chunk is the statement's. Read to the
            // end whatever fails, for a panic outranks what was found before it.
            let mut early = BTreeMap::new();
            let mut at = done;
            for (chunk, part) in &receive {
                if let Err(Failed::Panicked(caught)) = part {
                    panicked.get_or_insert(caught);
                    continue;
                }
                early.insert(chunk, part);
                while let Some(part) = early.remove(&at).filter(|_| failed.is_none()) {
                    let taken =
                        part.and_then(|part| Ok(aggregate.absorb(&mut folded, part, ctx)?));
                    match taken {
                        Ok(true) => {
                            count_part();
                            at += 1;
                        }
                        other => {
                            halt.all();
                            failed = Some(other.err().unwrap_or(Failed::Refused));
                        }
                    }
                }
            }
            if at < chunks.len() {
                failed.get_or_insert(Failed::Refused);
            }
        });
        if let Some(caught) = panicked {
            return Err(Failed::Panicked(caught));
        }
        failed.map_or(Ok(folded), Err)
    }

    /// Folds chunks from the first until the rows have settled how the fold goes, and says how
    /// many it folded and which bitmaps the parts get.
    fn lead(
        &self,
        chunks: &[RangeInclusive<u64>],
        scanned: &Scanned,
    ) -> Result<(Folded, usize, Shared), Failed> {
        let worker = self.worker(scanned);
        let view = worker.topology.read();
        let lookups = RefCatalog::new(view);
        // Kept across the chunks, so that a property's name is looked up once and not for each row.
        let catalog = StatementCatalog::new(&lookups, false);
        let param_cache = RefCell::default();
        let parameter_sets = ParameterSets::default();
        let tally = RangeTally::default();
        let bitmaps = Rc::new(RefCell::new(LabelBitmaps::new(
            view,
            self.governor,
            self.cancel.clone(),
            self.deadline,
            true,
        )));
        let mut folded = None;
        let mut done = 0;
        for ids in chunks {
            #[cfg(test)]
            worker.faults.lead(done);
            let into = worker.chunk(
                ids.clone(),
                folded,
                None,
                true,
                &bitmaps,
                &parameter_sets,
                &catalog,
                &param_cache,
                &tally,
                self.cancel.as_ref(),
            )?;
            done += 1;
            let enough = into.rows() >= leading_rows();
            folded = Some(into);
            if enough {
                break;
            }
        }
        let folded = folded.ok_or(Failed::Refused)?;
        let bitmaps = bitmaps
            .borrow_mut()
            .share(done as u64, chunks.len() as u64)?;
        let sets = parameter_sets.shared();
        Ok((folded, done, Shared { bitmaps, sets }))
    }
}

impl<P> Parts<P> for Split<'_> {
    fn fold(
        &mut self,
        aggregate: &Aggregate<'_, P>,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<Option<Folded>, TraverseError> {
        match self.folded(aggregate, ctx) {
            Ok(folded) => Ok(Some(folded)),
            Err(Failed::Refused) => {
                count_refusal();
                Ok(None)
            }
            Err(Failed::Error(error)) => Err(error),
            Err(Failed::Panicked(caught)) => panic_relay::raise(caught),
        }
    }
}

/// The rows the statement's own thread folds before others start. An anchor label with no more
/// nodes than this is folded on that thread alone.
fn leading_rows() -> u64 {
    #[cfg(test)]
    if let Some(rows) = tests::LEADING.get() {
        return rows;
    }
    LEADING_ROWS
}

/// Whether a test has the `nth` thread not start.
fn spawn_refused(_nth: usize) -> bool {
    #[cfg(test)]
    let refused = tests::REFUSED_SPAWN.get() == Some(_nth);
    #[cfg(not(test))]
    let refused = false;
    refused
}

fn count_refusal() {
    #[cfg(test)]
    tests::REFUSALS.with(|refusals| refusals.set(refusals.get() + 1));
}

fn count_part() {
    #[cfg(test)]
    tests::PARTS.with(|parts| parts.set(parts.get() + 1));
}

#[cfg(test)]
#[path = "parallel_tests.rs"]
mod tests;
