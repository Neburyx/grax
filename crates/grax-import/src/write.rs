//! The tables written once the ids are resolved. A step reads its sorts range by range, on
//! several threads, and gives one stretch a range, in the order of the ranges.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use grax_core::{CancellationToken, EdgeId, LabelId, NodeId, RelTypeId, Value};
use grax_storage::BULK_FILTER_KEYS;
use grax_storage::{AdjacencyGroup, AdjacencyWriter, BulkLoad, BulkRows, RowsHandle, Stretch};
use grax_wire::MAX_VALUE_BYTES;

use crate::join::{resolved, Cut, EndsIn, Side};
use crate::load::LoadError;
use crate::queue::{each_job, range_of, RANGES};
use crate::row::MAX_ELEMENTS;
use crate::runs::{adjacency_of, pair_of, AdjacencyRuns, AdjacencySorts, Making, PairRuns};
use crate::runs::{PairSort, Segments, SortedEnds, Writers};
use crate::sort::{Budget, Grant, Merge, SortError, SortFolder, Sorted};

/// The most an open table file holds for its filter: eight bytes of each key it can take, and
/// the filter it builds of them when it ends.
const FILTER_BYTES: usize = 10 * BULK_FILTER_KEYS as usize;

/// What a thread holds to write one table, its filter and its blocks, and one of the adjacency
/// step, which writes four tables, two of them with a filter.
const TABLE_THREAD_BYTES: usize = FILTER_BYTES + (6 << 20);
const ADJACENCY_THREAD_BYTES: usize = 2 * FILTER_BYTES + (12 << 20);

/// The most one edge's row takes while it is written: the elements of its lists as values, each
/// with a text's smallest allocation; its segments put together; and its encoded record, in a
/// buffer that doubles as it grows.
const EDGE_ROW_BYTES: usize = MAX_ELEMENTS * (size_of::<Value>() + 16) + 3 * MAX_VALUE_BYTES;

/// What one thread of the edge step holds with ranges of `range` edge ids: the two ends of each
/// edge of its range, and its table and a row.
pub(crate) const fn edge_thread_bytes(range: u64) -> usize {
    TABLE_THREAD_BYTES + EDGE_ROW_BYTES + 16 * range as usize
}

fn sort_error(error: SortError) -> LoadError {
    LoadError::Sink(error.into())
}

/// A sort and the cuts of its ranges; a sort without records has no range.
struct Ranged {
    sorted: Sorted,
    cuts: Vec<Vec<u8>>,
}

impl Ranged {
    fn new(sorted: Sorted, threads: usize) -> Self {
        let cuts = sorted.boundaries(RANGES * threads);
        Self { sorted, cuts }
    }

    fn count(&self) -> usize {
        match self.sorted.records() {
            0 => 0,
            _ => self.cuts.len() + 1,
        }
    }

    fn range(&self, at: usize) -> Result<Merge<'_>, LoadError> {
        let (from, to) = range_of(&self.cuts, at);
        self.sorted.range(from, to).map_err(sort_error)
    }
}

/// What a step needs of the import that the ids were resolved for.
pub(crate) struct Step<'a> {
    pub(crate) load: &'a BulkLoad,
    pub(crate) cut: Cut,
    /// The nodes of the import.
    pub(crate) nodes: u64,
    pub(crate) threads: usize,
    pub(crate) writers: Writers,
    pub(crate) folder: &'a Arc<SortFolder>,
    pub(crate) budget: &'a Budget,
    pub(crate) cancel: &'a CancellationToken,
}

impl Step<'_> {
    fn making(&self) -> Making<'_> {
        Making {
            folder: self.folder,
            writers: self.threads,
            bytes: self.writers,
            cancel: self.cancel,
        }
    }

    /// The memory of a step that has `sorts` bytes of new sorts and threads of `each` bytes,
    /// as many as have room, and their number.
    fn reserve(&self, name: &str, sorts: usize, each: usize) -> Result<(usize, Grant), LoadError> {
        let free = self.budget.free();
        let threads = (free.saturating_sub(sorts) / each).min(self.threads);
        let needed = sorts.saturating_add(threads.max(1).saturating_mul(each));
        // The plan of the import leaves room for one thread.
        if needed > free {
            let what = format!("writing the {name} needs {needed} bytes of memory and has {free}");
            return Err(LoadError::Sink(what.into()));
        }
        let grant = self
            .budget
            .reserve(needed, self.cancel)
            .map_err(sort_error)?;
        Ok((threads, grant))
    }

    /// Whatever stopped a step: a cancelled import is reported as that.
    fn outcome<T>(&self, done: Result<T, LoadError>) -> Result<T, LoadError> {
        done.map_err(|error| match self.cancel.is_cancelled() {
            true => LoadError::Cancelled,
            false => error,
        })
    }
}

/// What the edge step gives.
pub(crate) struct Edges {
    pub(crate) stretches: Vec<Stretch>,
    /// Source, type and edge, with the destination.
    pub(crate) out: Sorted,
    /// Destination, type and edge, with the source.
    pub(crate) into: Sorted,
    /// The edges from a node to itself.
    pub(crate) loops: u64,
    pub(crate) passes: Vec<&'static str>,
}

/// Writes the edges from their segments and resolved ends, which are dropped with them, and
/// sorts them by either end. `spare` is what the stages and the joins had, and is given back;
/// nothing else may hold memory of the budget but the sorts that are still to be read.
pub(crate) fn edges(
    step: &Step<'_>,
    spare: Grant,
    segments: Sorted,
    ends: SortedEnds,
) -> Result<Edges, LoadError> {
    drop(spare);
    step.outcome(write_edges(step, segments, ends))
}

fn write_edges(step: &Step<'_>, segments: Sorted, ends: SortedEnds) -> Result<Edges, LoadError> {
    let making = step.making();
    let edges = step.cut.edges;
    let each = edge_thread_bytes(edges.min(step.cut.edge_range));
    let (threads, mut grant) = step.reserve("edges", AdjacencySorts::bytes(&making), each)?;
    let sorts = AdjacencySorts::new(&making, &mut grant).map_err(sort_error)?;
    let jobs = usize::try_from(edges.div_ceil(step.cut.edge_range));
    let jobs = jobs.map_err(|_| LoadError::Sink("too many ranges of edge ids".into()))?;
    let states = sorts.sinks(threads.max(1)).map_err(sort_error)?;
    let input = Arc::new((segments, ends));
    let (cut, nodes) = (step.cut, step.nodes);
    let (runs, stretches) = with_rows(step, states, jobs, move |rows, runs, job| {
        let (segments, ends) = &*input;
        edge_stretch(rows, segments, ends, cut, nodes, job as u64, runs)
    })?;
    let sorted = sorts.finish(runs)?;
    Ok(Edges {
        stretches,
        out: sorted.out,
        into: sorted.into,
        loops: sorted.loops,
        passes: sorted.passes,
    })
}

/// Runs the jobs of a step, each thread with a handle that rows are written through.
fn with_rows<S: Send + 'static, R: Send + 'static>(
    step: &Step<'_>,
    states: Vec<S>,
    jobs: usize,
    run: impl Fn(BulkRows<'_>, &mut S, usize) -> Result<R, LoadError> + Send + Sync + 'static,
) -> Result<(Vec<S>, Vec<R>), LoadError> {
    let states: Result<Vec<_>, LoadError> = states
        .into_iter()
        .map(|state| Ok((step.load.rows_handle()?, state)))
        .collect();
    let (states, made) = each_job(states?, jobs, step.cancel, move |(handle, state), job| {
        run(handle.rows(), state, job)
    })?;
    let states = states.into_iter().map(|(handle, state)| {
        handle.finish();
        state
    });
    Ok((states.collect(), made))
}

/// What the adjacency step gives.
pub(crate) struct Adjacencies {
    pub(crate) stretches: Vec<Stretch>,
    /// Source, destination, type and edge.
    pub(crate) pairs: Sorted,
    pub(crate) passes: Vec<&'static str>,
}

/// Writes both adjacencies, the degrees and the self-loop counts from the two sorts of the
/// edges, which are dropped with it, and sorts the edges by their two ends.
pub(crate) fn adjacency(
    step: &Step<'_>,
    out: Sorted,
    into: Sorted,
) -> Result<Adjacencies, LoadError> {
    step.outcome(write_adjacency(step, out, into))
}

fn write_adjacency(step: &Step<'_>, out: Sorted, into: Sorted) -> Result<Adjacencies, LoadError> {
    let making = step.making();
    // No node is split: both sorts are cut where one of them begins a node.
    let parts = RANGES * step.threads;
    let cuts = out
        .boundaries(parts)
        .into_iter()
        .chain(into.boundaries(parts));
    let mut cuts: Vec<Vec<u8>> = cuts
        .filter_map(|cut| Some(cut.get(..8)?.to_vec()))
        .collect();
    cuts.sort_unstable();
    cuts.dedup();
    let jobs = match out.records() {
        0 => 0,
        _ => cuts.len() + 1,
    };
    let (threads, mut grant) = step.reserve(
        "adjacencies",
        PairSort::bytes(&making),
        ADJACENCY_THREAD_BYTES,
    )?;
    let sort = PairSort::new(&making, &mut grant).map_err(sort_error)?;
    let states = sort.sinks(threads.max(1)).map_err(sort_error)?;
    let input = Arc::new((out, into, cuts));
    let (runs, stretches) = with_rows(step, states, jobs, move |rows, pairs, job| {
        let (out, into, cuts) = &*input;
        let (from, to) = range_of(cuts, job);
        let out = out.range(from, to).map_err(sort_error)?;
        let into = into.range(from, to).map_err(sort_error)?;
        adjacency_stretches(rows, out, into, pairs)
    })?;
    let sorted = sort.finish(runs)?;
    Ok(Adjacencies {
        stretches: stretches.into_iter().flatten().collect(),
        pairs: sorted.pairs,
        passes: sorted.passes,
    })
}

/// One adjacency of a range of nodes.
struct Adjacent<'a, 'b> {
    records: Merge<'b>,
    /// `None` once its stretch is made.
    writer: Option<AdjacencyWriter<'a>>,
    stretch: Option<Stretch>,
}

impl<'a, 'b> Adjacent<'a, 'b> {
    fn new(records: Merge<'b>, writer: AdjacencyWriter<'a>) -> Self {
        Self {
            records,
            writer: Some(writer),
            stretch: None,
        }
    }

    /// The rows of the next node and type, written; each row is shown to `row` as well.
    fn next_group(
        &mut self,
        mut row: impl FnMut(NodeId, RelTypeId, EdgeId, NodeId) -> Result<(), LoadError>,
    ) -> Result<Option<AdjacencyGroup>, LoadError> {
        while let Some(writer) = &mut self.writer {
            let Some((key, payload)) = self.records.next().map_err(sort_error)? else {
                let Some(writer) = self.writer.take() else {
                    break;
                };
                let (stretch, last) = writer.finish()?;
                self.stretch = Some(stretch);
                return Ok(last);
            };
            let (node, ty, edge, other) = adjacency_of(key, payload)?;
            row(node, ty, edge, other)?;
            if let Some(group) = writer.push(node, ty, edge.get(), other)? {
                return Ok(Some(group));
            }
        }
        Ok(None)
    }
}

/// The adjacencies, degrees and self-loops of one range of nodes.
fn adjacency_stretches(
    rows: BulkRows<'_>,
    out: Merge<'_>,
    into: Merge<'_>,
    pairs: &mut PairRuns,
) -> Result<Vec<Stretch>, LoadError> {
    let mut out = Adjacent::new(out, rows.out_adjacency()?);
    let mut into = Adjacent::new(into, rows.in_adjacency()?);
    let mut degrees = rows.degrees()?;
    let mut loops = rows.self_loops()?;
    let mut pair = |src, ty, edge, dst| pairs.push(src, dst, ty, edge).map_err(sort_error);
    let unseen = |_, _, _, _| Ok(());
    let mut next_out = out.next_group(&mut pair)?;
    let mut next_in = into.next_group(unseen)?;
    // By node, the groups of the source's side first.
    loop {
        let incoming = match (&next_out, &next_in) {
            (None, None) => break,
            (Some(out), Some(into)) => into.node < out.node,
            (out, _) => out.is_none(),
        };
        let next = if incoming { &next_in } else { &next_out };
        let Some(group) = *next else {
            break;
        };
        degrees.push(group.node, incoming, group.ty, group.count)?;
        if incoming {
            next_in = into.next_group(unseen)?;
        } else {
            // Both sides show a self-loop: it is counted from this one.
            if group.self_loops > 0 {
                loops.push(group.node, group.ty, group.self_loops)?;
            }
            next_out = out.next_group(&mut pair)?;
        }
    }
    let mut stretches = vec![degrees.finish()?, loops.finish()?];
    stretches.extend(out.stretch);
    stretches.extend(into.stretch);
    Ok(stretches)
}

/// Writes the pairs from their sort, which is dropped with it.
pub(crate) fn pairs(step: &Step<'_>, pairs: Sorted) -> Result<Vec<Stretch>, LoadError> {
    step.outcome(write_pairs(step, pairs))
}

fn write_pairs(step: &Step<'_>, pairs: Sorted) -> Result<Vec<Stretch>, LoadError> {
    let pairs = Ranged::new(pairs, step.threads);
    let jobs = pairs.count();
    let (threads, _grant) = step.reserve("pairs", 0, TABLE_THREAD_BYTES)?;
    let pairs = Arc::new(pairs);
    let states = vec![(); threads.max(1)];
    let (_, stretches) = with_rows(step, states, jobs, move |rows, (), job| {
        let mut records = pairs.range(job)?;
        let mut writer = rows.pairs()?;
        while let Some((key, _)) = records.next().map_err(sort_error)? {
            let (src, dst, ty, edge) = pair_of(key)?;
            writer.push(src, dst, ty, edge.get())?;
        }
        Ok(writer.finish()?)
    })?;
    Ok(stretches)
}

/// The edges of one range of ids.
fn edge_stretch(
    rows: BulkRows<'_>,
    segments: &Sorted,
    ends: &SortedEnds,
    cut: Cut,
    nodes: u64,
    range: u64,
    runs: &mut AdjacencyRuns,
) -> Result<Stretch, LoadError> {
    let starts = resolved(ends, Side::Start, range, cut, nodes)?;
    let destinations = resolved(ends, Side::End, range, cut, nodes)?;
    let first = range * cut.edge_range;
    let edges = first..cut.edges.min(first.saturating_add(cut.edge_range));
    let mut segments = Segments::new(segments, edges).map_err(sort_error)?;
    // An edge's id is its row less the rows below it that are left out.
    let left_out = ends.left_out();
    let mut below = left_out.partition_point(|&row| row < first);
    let mut writer = rows.edges(first - below as u64)?;
    while let Some((EdgeId(row), ty, props)) = segments.next()? {
        if left_out.get(below) == Some(&row) {
            below += 1;
            continue;
        }
        let at = (row - first) as usize;
        let (src, dst) = (NodeId(starts[at]), NodeId(destinations[at]));
        let edge = row - below as u64;
        writer.push(src, dst, ty, props)?;
        runs.push(src, dst, ty, EdgeId(edge)).map_err(sort_error)?;
    }
    Ok(writer.finish()?)
}

/// Writes the label index and the property indexes from their sorts, which are dropped with it,
/// on `threads` threads: no more than filled them.
pub(crate) fn indexes(
    load: &BulkLoad,
    labels: Sorted,
    index: Sorted,
    threads: usize,
    cancel: &CancellationToken,
) -> Result<Vec<Stretch>, LoadError> {
    let labels = Ranged::new(labels, threads);
    let index = Ranged::new(index, threads);
    let label_jobs = labels.count();
    let jobs = label_jobs + index.count();
    let handles: Result<Vec<_>, _> = (0..threads).map(|_| load.rows_handle()).collect();
    let sorts = Arc::new((labels, index));
    let (handles, stretches) = each_job(handles?, jobs, cancel, move |handle, job| {
        let (labels, index) = &*sorts;
        let rows = handle.rows();
        match job.checked_sub(label_jobs) {
            None => label_stretch(rows, labels.range(job)?),
            Some(at) => index_stretch(rows, index.range(at)?),
        }
    })?;
    handles.into_iter().for_each(RowsHandle::finish);
    Ok(stretches)
}

fn label_stretch(rows: BulkRows<'_>, mut records: Merge<'_>) -> Result<Stretch, LoadError> {
    let mut writer = rows.label_index()?;
    while let Some((key, _)) = records.next().map_err(sort_error)? {
        let parts = key.split_first_chunk::<4>().and_then(|(label, node)| {
            Some((
                u32::from_be_bytes(*label),
                u64::from_be_bytes(node.try_into().ok()?),
            ))
        });
        let damaged = || LoadError::Sink("a sorted label row is not one that was written".into());
        let (label, node) = parts.ok_or_else(damaged)?;
        writer.push(LabelId(label), NodeId(node))?;
    }
    Ok(writer.finish()?)
}

fn index_stretch(rows: BulkRows<'_>, mut records: Merge<'_>) -> Result<Stretch, LoadError> {
    let mut writer = rows.index_entries()?;
    while let Some((key, _)) = records.next().map_err(sort_error)? {
        writer.push(key)?;
    }
    Ok(writer.finish()?)
}
