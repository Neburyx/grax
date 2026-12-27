//! The tables written once the ids are resolved. A step reads its sorts range by range, on
//! several threads, and gives one stretch a range, in the order of the ranges.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use grax_core::{CancellationToken, LabelId, NodeId};
use grax_storage::{BulkLoad, BulkRows, RowsHandle, Stretch};

use crate::load::LoadError;
use crate::queue::{each_job, range_of, RANGES};
use crate::sort::{Merge, SortError, Sorted};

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
