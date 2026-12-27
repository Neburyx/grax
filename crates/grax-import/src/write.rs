//! The tables written once the ids are resolved. A step reads its sorts range by range, on
//! several threads, and gives one stretch a range, in the order of the ranges.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use grax_core::{CancellationToken, EdgeId, LabelId, NodeId, Value};
use grax_storage::{BulkLoad, BulkRows, RowsHandle, Stretch};
use grax_wire::MAX_VALUE_BYTES;

use crate::join::{resolved, Cut, Side};
use crate::load::LoadError;
use crate::queue::{each_job, range_of, RANGES};
use crate::row::MAX_ELEMENTS;
use crate::runs::{AdjacencyRuns, AdjacencySorts, Making, Segments, SortedEnds, Writers};
use crate::sort::{Budget, Grant, Merge, SortError, SortFolder, Sorted};

/// What a thread holds to write one table.
const TABLE_THREAD_BYTES: usize = 16 << 20;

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
    /// What the step takes on each of how many threads: as many as have room beside `sorts`.
    fn threads_and_bytes(&self, sorts: usize) -> Result<(usize, usize), LoadError> {
        let each = edge_thread_bytes(self.cut.edges.min(self.cut.edge_range));
        let free = self.budget.free();
        let threads = (free.saturating_sub(sorts) / each).min(self.threads);
        let needed = sorts.saturating_add(threads.max(1).saturating_mul(each));
        // The plan of the import leaves room for one thread.
        if needed > free {
            let what = format!("writing the edges needs {needed} bytes of memory and has {free}");
            return Err(LoadError::Sink(what.into()));
        }
        Ok((threads, needed))
    }
}

/// What the edge step gives.
pub(crate) struct Edges {
    pub(crate) stretches: Vec<Stretch>,
    /// Source, type and edge, with the destination.
    pub(crate) out: Sorted,
    /// Destination, type and edge, with the source.
    pub(crate) into: Sorted,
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
    let done = write_edges(step, segments, ends);
    // Whatever stopped it then: a cancelled import is reported as that.
    done.map_err(|error| match step.cancel.is_cancelled() {
        true => LoadError::Cancelled,
        false => error,
    })
}

fn write_edges(step: &Step<'_>, segments: Sorted, ends: SortedEnds) -> Result<Edges, LoadError> {
    let making = Making {
        folder: step.folder,
        writers: step.threads,
        bytes: step.writers,
        cancel: step.cancel,
    };
    let edges = step.cut.edges;
    let (threads, needed) = step.threads_and_bytes(AdjacencySorts::bytes(&making))?;
    let mut grant = step
        .budget
        .reserve(needed, step.cancel)
        .map_err(sort_error)?;
    let sorts = AdjacencySorts::new(&making, &mut grant).map_err(sort_error)?;
    let jobs = usize::try_from(edges.div_ceil(step.cut.edge_range));
    let jobs = jobs.map_err(|_| LoadError::Sink("too many ranges of edge ids".into()))?;
    let states = sorts.sinks(threads).map_err(sort_error)?.into_iter();
    let states: Result<Vec<_>, LoadError> = states
        .map(|runs| Ok((step.load.rows_handle()?, runs)))
        .collect();
    let input = Arc::new((segments, ends));
    let (cut, nodes) = (step.cut, step.nodes);
    let (states, stretches) = each_job(states?, jobs, step.cancel, move |state, job| {
        let (handle, runs) = state;
        let (segments, ends) = &*input;
        edge_stretch(handle.rows(), segments, ends, cut, nodes, job as u64, runs)
    })?;
    let runs = states.into_iter().map(|(handle, runs)| {
        handle.finish();
        runs
    });
    let sorted = sorts.finish(runs.collect())?;
    Ok(Edges {
        stretches,
        out: sorted.out,
        into: sorted.into,
        passes: sorted.passes,
    })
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
    let mut writer = rows.edges(first)?;
    while let Some((EdgeId(edge), ty, props)) = segments.next()? {
        let at = (edge - first) as usize;
        let (src, dst) = (NodeId(starts[at]), NodeId(destinations[at]));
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
