//! The import up to the resolved ends: the memory planned as a whole before the first thread,
//! the node files, the relationship files, and the joins of their ids, range by range.

#[cfg(test)]
mod tests;

use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use grax_core::CancellationToken;
use grax_storage::BulkLoad;

use crate::join::{join, Cut, Findings, Side, EDGE_RANGE};
use crate::load::Work;
use crate::load::{load_nodes, load_relationships, IndexName, LoadError, Nodes, Relationships};
use crate::lowest::REPORTED_JOIN_ERRORS;
use crate::runs::{EdgeRuns, EdgeSorts, EndRuns, EndSorts, Making, NodeRuns, NodeSorts};
use crate::runs::{SortedEnds, Writers};
use crate::sort::{Budget, Grant, SortError, SortFolder, Sorted};
use crate::source::{parsed_bytes, HEAD_BYTES};
use crate::threads::each_on_a_thread_or_stop;
use crate::{Source, Spaces};

/// What a thread of a stage holds beside the text and parsed rows of its pieces: its table.
const THREAD_BYTES: usize = 48 << 20;
/// The pieces in flight for each thread.
const PIECES: usize = 2;
/// No machine gets more, however many are asked for.
const MAX_THREADS: usize = 1024;
/// The least and most one writer of a sort holds.
const WRITER: std::ops::RangeInclusive<usize> = 1 << 20..=512 << 20;
/// The least and most the buffers of one join's ranges get.
const JOIN_BYTES: std::ops::RangeInclusive<usize> = 4 << 20..=16 << 20;
/// What a writer should hold, on average over the sorts: with less, a large import merges runs
/// more than once. Threads are given up for it.
const WANTED_WRITER: usize = 32 << 20;
/// The ranges of keys for each thread, so that one that is slow does not hold up the rest.
const RANGES: usize = 4;

/// The part of each sort in what is left for them, about as large as what goes through it.
const SHARES: Writers = Writers {
    ids: 14,
    labels: 4,
    index: 9,
    starts: 20,
    ends: 20,
    segments: 30,
    resolved: 12,
};

/// How much runs, and in what memory.
#[derive(Debug, Clone, Copy)]
struct Plan {
    /// The threads of each stage and of the joins.
    threads: usize,
    /// What one writer of each sort holds.
    writers: Writers,
    /// For the pieces and tables of a stage.
    stage_bytes: usize,
    /// For the buffers of all joins together.
    join_bytes: usize,
}

impl Plan {
    /// As many threads as `memory` has room for, up to `threads`, beside what `sources` hold
    /// before their turn.
    fn new(
        memory: usize,
        threads: usize,
        piece_bytes: usize,
        sources: usize,
    ) -> Result<Self, LoadError> {
        let sorts = SHARES.all().len();
        let thread = piece_bytes
            .checked_mul(PIECES)
            .and_then(|text| text.checked_add(parsed_bytes(piece_bytes)))
            .and_then(|bytes| bytes.checked_add(THREAD_BYTES));
        let heads = sources.checked_mul(HEAD_BYTES);
        // The bytes of a stage, of the joins and of everything.
        let need = |threads: usize, writer: usize| {
            let stage = thread?.checked_mul(threads)?.checked_add(heads?)?;
            let least = threads.checked_mul(*JOIN_BYTES.start())?;
            let most = threads.checked_mul(*JOIN_BYTES.end())?;
            let join = (memory / 16).clamp(least, most);
            let writers = threads.checked_mul(sorts * writer)?;
            Some((stage, join, stage.checked_add(join)?.checked_add(writers)?))
        };
        let fits = |&(_, _, all): &(usize, usize, usize)| all <= memory;
        let affordable = (memory / THREAD_BYTES).clamp(1, MAX_THREADS);
        let mut counts = (1..=threads.clamp(1, affordable)).rev();
        let wanted = counts.find(|&n| need(n, WANTED_WRITER).filter(fits).is_some());
        let threads = wanted.unwrap_or(1);
        let found = need(threads, *WRITER.start()).filter(fits);
        let Some((stage_bytes, join_bytes, needed)) = found else {
            // The joins' part grows with the memory, so the least is more than what one
            // thread needs beside it.
            let beside = need(1, *WRITER.start()).map(|(_, join, all)| all - join);
            let least = beside.and_then(|beside| {
                let join = beside.div_ceil(15);
                beside.checked_add(join.clamp(*JOIN_BYTES.start(), *JOIN_BYTES.end()))
            });
            let least = least.map_or_else(|| "more".to_owned(), |least| format!("{least} bytes"));
            let what = format!("the import needs {least} of memory and has {memory} bytes");
            return Err(LoadError::Sink(what.into()));
        };
        // Beside the least, for each thread.
        let spare = (memory - needed) / threads;
        let total: usize = SHARES.all().iter().sum();
        let writers = SHARES.map(|share| {
            let extra = spare as u128 * share as u128 / total as u128;
            (WRITER.start() + extra as usize).min(*WRITER.end())
        });
        Ok(Self {
            threads,
            writers,
            stage_bytes,
            join_bytes,
        })
    }

    fn bytes(&self) -> usize {
        let sorts: usize = self.writers.all().iter().sum();
        self.stage_bytes + self.join_bytes + self.threads * sorts
    }
}

pub(crate) struct Settings<'a> {
    /// All the memory of the import.
    pub(crate) memory: usize,
    pub(crate) threads: usize,
    /// For the sort files; must not exist, and is gone when the sorts are.
    pub(crate) folder: &'a Path,
    pub(crate) cancel: &'a CancellationToken,
    /// Run when a join begins.
    #[cfg(test)]
    pub(crate) at_join: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// The import with its ends resolved.
pub(crate) struct Resolved {
    pub(crate) nodes: Nodes<NodeRuns>,
    pub(crate) relationships: Relationships<EdgeRuns>,
    /// Label and node.
    pub(crate) labels: Sorted,
    /// The keys of all indexes.
    pub(crate) index: Sorted,
    /// Types and properties by edge.
    pub(crate) segments: Sorted,
    /// The node at each end of each edge, by `cut`.
    pub(crate) ends: SortedEnds,
    pub(crate) cut: Cut,
    /// The sorts that needed a pass of merging, for the command to say.
    pub(crate) passes: Vec<&'static str>,
    /// The ranges of keys that were joined.
    #[cfg(test)]
    pub(crate) ranges: usize,
    /// Held while the sorts are.
    pub(crate) memory: Grant,
}

/// Loads the files into `load` as far as records can be written before the edges, and resolves
/// every end. Refused if an id is given twice or an end has no node.
pub(crate) fn resolve<R: Read>(
    load: &BulkLoad,
    nodes: Vec<Source<R>>,
    relationships: Vec<Source<R>>,
    spaces: &Spaces,
    indexes: &[IndexName],
    settings: &Settings<'_>,
) -> Result<Resolved, LoadError> {
    let done = stages(load, nodes, relationships, spaces, indexes, settings);
    // Whatever stopped it then: a cancelled import is reported as that.
    done.map_err(|error| match settings.cancel.is_cancelled() {
        true => LoadError::Cancelled,
        false => error,
    })
}

fn sort_error(error: SortError) -> LoadError {
    LoadError::Sink(error.into())
}

fn stages<R: Read>(
    load: &BulkLoad,
    nodes: Vec<Source<R>>,
    relationships: Vec<Source<R>>,
    spaces: &Spaces,
    indexes: &[IndexName],
    settings: &Settings<'_>,
) -> Result<Resolved, LoadError> {
    let sources = nodes.iter().chain(&relationships);
    let piece_bytes = sources.map(|source| source.options().piece_bytes).max();
    let plan = Plan::new(
        settings.memory,
        settings.threads,
        piece_bytes.unwrap_or(0),
        nodes.len() + relationships.len(),
    )?;
    let budget = Budget::new(settings.memory);
    let reserved = budget.reserve(plan.bytes(), settings.cancel);
    let mut grant = reserved.map_err(sort_error)?;
    let folder = SortFolder::create(settings.folder).map_err(sort_error)?;
    let making = Making {
        folder: &folder,
        writers: plan.threads,
        bytes: plan.writers,
        cancel: settings.cancel,
    };
    let node_sorts = NodeSorts::new(&making, &mut grant).map_err(sort_error)?;
    let edge_sorts = EdgeSorts::new(&making, &mut grant).map_err(sort_error)?;
    let end_sorts = EndSorts::new(&making, &mut grant).map_err(sort_error)?;

    let work = Work {
        pieces: PIECES * plan.threads,
        sinks: node_sorts.sinks(&making).map_err(sort_error)?,
        cancel: settings.cancel.clone(),
    };
    let mut nodes = load_nodes(load, nodes, indexes, work)?;
    let node_runs = node_sorts.finish(std::mem::take(&mut nodes.sinks))?;
    let work = Work {
        pieces: PIECES * plan.threads,
        sinks: edge_sorts.sinks(&making).map_err(sort_error)?,
        cancel: settings.cancel.clone(),
    };
    let mut relationships = load_relationships(&nodes, relationships, work)?;
    let edge_runs = edge_sorts.finish(std::mem::take(&mut relationships.sinks))?;

    let mut passes = node_runs.passes;
    passes.extend(edge_runs.passes);
    let edges = relationships.places.count();
    join_room(&plan, edges, settings)?;
    let cut = Cut::plan(edges, EDGE_RANGE, plan.threads, plan.join_bytes)?;
    let sorts = [&node_runs.ids, &edge_runs.starts, &edge_runs.ends];
    let cuts = cuts(sorts, RANGES * plan.threads);
    #[cfg(test)]
    let ranges = cuts.len() + 1;
    let joins = Arc::new(Joins {
        ids: node_runs.ids,
        starts: edge_runs.starts,
        ends: edge_runs.ends,
        cuts,
        cut,
        cancel: settings.cancel.clone(),
        next: AtomicUsize::new(0),
        failure: Mutex::new(None),
        unstarted: AtomicBool::new(false),
        #[cfg(test)]
        at_join: settings.at_join.clone(),
    });
    let sinks = end_sorts.sinks(&making).map_err(sort_error)?;
    let shared = Arc::clone(&joins);
    let stopped = Arc::clone(&joins);
    let stop = move || stopped.unstarted.store(true, Ordering::Relaxed);
    let joined = each_on_a_thread_or_stop(sinks, stop, move |files| shared.work(files))?;
    if let Some((_, error)) = joins.failure().take() {
        return Err(error);
    }
    if settings.cancel.is_cancelled() {
        return Err(LoadError::Cancelled);
    }
    // The ids and the ends by id are done with.
    drop(joins);
    let mut findings = Findings::new(REPORTED_JOIN_ERRORS);
    let mut sinks = Vec::with_capacity(joined.len());
    for (files, found) in joined {
        sinks.push(files);
        findings.merge(found);
    }
    if let Some(refused) = findings.refusals(&nodes.places, &relationships.places, spaces) {
        let total = refused.total;
        let first = refused.first.into_iter().next();
        let first = first.ok_or_else(|| LoadError::Sink("an id of no row was refused".into()))?;
        return Err(LoadError::Ids {
            first: Box::new(first),
            total,
        });
    }
    let ends = end_sorts.finish(sinks)?;
    passes.extend(&ends.passes);
    Ok(Resolved {
        nodes,
        relationships,
        labels: node_runs.labels,
        index: node_runs.index,
        segments: edge_runs.segments,
        ends,
        cut,
        passes,
        #[cfg(test)]
        ranges,
        memory: grant,
    })
}

/// Refuses more edges than the joins' buffers have room for, saying what would do.
fn join_room(plan: &Plan, edges: u64, settings: &Settings<'_>) -> Result<(), LoadError> {
    let least = Cut::least_bytes(edges, EDGE_RANGE, 1);
    if least.saturating_mul(plan.threads as u128) <= plan.join_bytes as u128 {
        return Ok(());
    }
    let most = *JOIN_BYTES.end() as u128;
    let what = if least <= most {
        // A sixteenth of the memory goes to the joins, however many threads it then has room for.
        let threads = settings.threads.clamp(1, MAX_THREADS);
        let memory = 16 * least * threads as u128;
        format!(
            "{edges} relationships need {memory} bytes of memory for {threads} threads, and \
             there are {}",
            settings.memory
        )
    } else {
        let ranges = most / Cut::least_bytes(1, EDGE_RANGE, 1);
        let possible = ranges * u128::from(EDGE_RANGE);
        format!("{edges} relationships are more than the {possible} an import can join")
    };
    Err(LoadError::Sink(what.into()))
}

/// The keys that cut the node ids and both ends alike, so that a range of each is small.
fn cuts(sorts: [&Sorted; 3], ranges: usize) -> Vec<Vec<u8>> {
    let each = sorts.iter().flat_map(|sorted| sorted.boundaries(ranges));
    let mut cuts: Vec<_> = each.collect();
    cuts.sort_unstable();
    cuts.dedup();
    cuts
}

/// What the threads of the joins share. A job is one side of one range.
struct Joins {
    ids: Sorted,
    starts: Sorted,
    ends: Sorted,
    cuts: Vec<Vec<u8>>,
    cut: Cut,
    cancel: CancellationToken,
    next: AtomicUsize,
    /// The failure of the lowest job that has one.
    failure: Mutex<Option<(usize, LoadError)>>,
    /// A thread of the joins did not start: the others give up.
    unstarted: AtomicBool,
    #[cfg(test)]
    at_join: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Joins {
    fn failure(&self) -> std::sync::MutexGuard<'_, Option<(usize, LoadError)>> {
        self.failure.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Joins job after job until none is left, one fails or the import is cancelled.
    fn work(&self, mut files: EndRuns) -> (EndRuns, Findings) {
        let mut findings = Findings::new(REPORTED_JOIN_ERRORS);
        let stopped = || self.cancel.is_cancelled() || self.unstarted.load(Ordering::Relaxed);
        while self.failure().is_none() && !stopped() {
            let job = self.next.fetch_add(1, Ordering::Relaxed);
            if job >= 2 * (self.cuts.len() + 1) {
                break;
            }
            if let Err(error) = self.job(job, &mut files, &mut findings) {
                let mut failure = self.failure();
                if failure.as_ref().is_none_or(|(failed, _)| job < *failed) {
                    *failure = Some((job, error));
                }
            }
        }
        (files, findings)
    }

    fn job(
        &self,
        job: usize,
        files: &mut EndRuns,
        findings: &mut Findings,
    ) -> Result<(), LoadError> {
        #[cfg(test)]
        if let Some(at_join) = &self.at_join {
            at_join();
        }
        let range = job / 2;
        let (side, ends) = if job.is_multiple_of(2) {
            (Side::Start, &self.starts)
        } else {
            (Side::End, &self.ends)
        };
        let from = range.checked_sub(1).map(|at| self.cuts[at].as_slice());
        let to = self.cuts.get(range).map(Vec::as_slice);
        let mut nodes = self.ids.range(from, to).map_err(sort_error)?;
        let mut ends = ends.range(from, to).map_err(sort_error)?;
        join(&mut nodes, &mut ends, side, self.cut, files, findings)
    }
}
