//! The sorts of an import: what their records hold, the sinks that fill them and the readers of
//! what is sorted. Their files share one folder, gone when the last sort is dropped.

#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use grax_core::{CancellationToken, EdgeId, LabelId, NodeId, PropMap, RelTypeId};
use grax_storage::order_key::MAX_INDEX_KEY_BYTES;
use grax_storage::{decode_record, encode_record};
use grax_wire::MAX_VALUE_BYTES;

use crate::join::{id_key, id_payload, EndsIn, EndsOut, Record, Records, Side};
use crate::join::{CHUNK_KEY, MAX_CHUNK};
use crate::load::{LoadError, NodeSink, RelationshipSink, SinkError};
use crate::sort::{Grant, Merge, RunWriter, SortError, SortFolder, SortPlan, Sorted, Sorter};
use crate::sort::{Threads, BLOCK_BYTES};
use crate::{SpaceId, MAX_ID_BYTES};

/// The property bytes of one segment record; what a relationship has beyond goes into further
/// records.
const SEGMENT_BYTES: usize = 32 << 10;
/// Edge id and part.
const SEGMENT_KEY: usize = 10;
/// Type and length of the properties, ahead of them in the first part.
const SEGMENT_HEADER: usize = 8;

/// The longest key and payload of each sort together.
const ID_RECORD: usize = 4 + MAX_ID_BYTES + 8;
const LABEL_RECORD: usize = 12;
/// Index number and generation, the value, the node.
const INDEX_RECORD: usize = 8 + MAX_INDEX_KEY_BYTES + 8;
const SEGMENT_RECORD: usize = SEGMENT_KEY + SEGMENT_HEADER + SEGMENT_BYTES;
const RESOLVED_RECORD: usize = CHUNK_KEY + MAX_CHUNK;

/// What every sort of one import is made of.
pub(crate) struct Making<'a> {
    pub(crate) folder: &'a Arc<SortFolder>,
    /// The threads that fill a sort, and read it, at once.
    pub(crate) writers: usize,
    pub(crate) writer_bytes: usize,
    pub(crate) cancel: &'a CancellationToken,
}

impl Making<'_> {
    /// A sort whose memory is taken from `grant`.
    fn sorter(
        &self,
        name: &'static str,
        max_record: usize,
        grant: &mut Grant,
    ) -> Result<Sorter, SortError> {
        let plan = SortPlan {
            name,
            writers: self.writers,
            writer_bytes: self.writer_bytes,
            max_record,
            block_bytes: BLOCK_BYTES,
        };
        let available = grant.bytes();
        let Some(grant) = grant.split(plan.bytes()) else {
            return Err(SortError::Budget {
                needed: plan.bytes(),
                available,
            });
        };
        Sorter::new(self.folder, plan, grant, self.cancel.clone())
    }

    fn writers(&self, sorter: &Sorter) -> Result<Vec<RunWriter>, SortError> {
        (0..self.writers).map(|_| sorter.writer()).collect()
    }
}

/// Finishes the writers of a sort, on `threads`, and the sort.
fn sorted(
    sorter: Sorter,
    writers: Vec<RunWriter>,
    threads: &Threads<'_>,
) -> Result<Sorted, SortError> {
    let count = writers.len();
    let left = Mutex::new((writers, None));
    let lock = || left.lock().unwrap_or_else(PoisonError::into_inner);
    let next = || lock().0.pop();
    let work = || {
        while let Some(writer) = next() {
            if let Err(error) = writer.finish() {
                lock().1.get_or_insert(error);
            }
        }
    };
    threads(count, &work);
    // Whatever the threads left.
    work();
    let (_, error) = left.into_inner().unwrap_or_else(PoisonError::into_inner);
    match error {
        Some(error) => Err(error),
        // Refuses if a writer was lost with a thread.
        None => sorter.finish_on(threads),
    }
}

/// The sorts the node files fill.
pub(crate) struct NodeSorts {
    ids: Sorter,
    labels: Sorter,
    index: Sorter,
}

/// One thread's part of [`NodeSorts`].
pub(crate) struct NodeRuns {
    ids: RunWriter,
    labels: RunWriter,
    index: RunWriter,
    key: Vec<u8>,
}

/// What [`NodeSorts`] gives.
pub(crate) struct SortedNodes {
    /// By [`id_key`], each with its node.
    pub(crate) ids: Sorted,
    /// Label and node.
    pub(crate) labels: Sorted,
    /// The keys of all indexes.
    pub(crate) index: Sorted,
}

impl NodeSorts {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        Ok(Self {
            ids: making.sorter("ids", ID_RECORD, grant)?,
            labels: making.sorter("labels", LABEL_RECORD, grant)?,
            index: making.sorter("index", INDEX_RECORD, grant)?,
        })
    }

    pub(crate) fn sinks(&self, making: &Making<'_>) -> Result<Vec<NodeRuns>, SortError> {
        let ids = making.writers(&self.ids)?;
        let labels = making.writers(&self.labels)?;
        let index = making.writers(&self.index)?;
        let runs = ids.into_iter().zip(labels).zip(index);
        Ok(runs
            .map(|((ids, labels), index)| NodeRuns {
                ids,
                labels,
                index,
                key: Vec::new(),
            })
            .collect())
    }

    pub(crate) fn finish(
        self,
        sinks: Vec<NodeRuns>,
        threads: &Threads<'_>,
    ) -> Result<SortedNodes, SortError> {
        let (mut ids, mut labels, mut index) = (Vec::new(), Vec::new(), Vec::new());
        for runs in sinks {
            ids.push(runs.ids);
            labels.push(runs.labels);
            index.push(runs.index);
        }
        Ok(SortedNodes {
            ids: sorted(self.ids, ids, threads)?,
            labels: sorted(self.labels, labels, threads)?,
            index: sorted(self.index, index, threads)?,
        })
    }
}

impl NodeSink for NodeRuns {
    fn id(&mut self, space: SpaceId, id: &str, node: NodeId) -> Result<(), SinkError> {
        id_key(space, id, &mut self.key);
        Ok(self.ids.push(&self.key, &id_payload(node.get()))?)
    }

    fn label(&mut self, label: LabelId, node: NodeId) -> Result<(), SinkError> {
        self.key.clear();
        self.key.extend_from_slice(&label.get().to_be_bytes());
        self.key.extend_from_slice(&node.get().to_be_bytes());
        Ok(self.labels.push(&self.key, &[])?)
    }

    fn index_key(&mut self, key: &[u8]) -> Result<(), SinkError> {
        Ok(self.index.push(key, &[])?)
    }
}

/// The sorts the relationship files fill.
pub(crate) struct EdgeSorts {
    starts: Sorter,
    ends: Sorter,
    segments: Sorter,
}

/// One thread's part of [`EdgeSorts`].
pub(crate) struct EdgeRuns {
    starts: RunWriter,
    ends: RunWriter,
    segments: RunWriter,
    key: Vec<u8>,
    part: Vec<u8>,
}

/// What [`EdgeSorts`] gives.
pub(crate) struct SortedEdges {
    /// By the [`id_key`] of the node the edge starts at, each with its edge.
    pub(crate) starts: Sorted,
    /// The same for the node it ends at.
    pub(crate) ends: Sorted,
    /// Types and properties by edge; read by [`Segments`].
    pub(crate) segments: Sorted,
}

impl EdgeSorts {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        Ok(Self {
            starts: making.sorter("starts", ID_RECORD, grant)?,
            ends: making.sorter("ends", ID_RECORD, grant)?,
            segments: making.sorter("segments", SEGMENT_RECORD, grant)?,
        })
    }

    pub(crate) fn sinks(&self, making: &Making<'_>) -> Result<Vec<EdgeRuns>, SortError> {
        let starts = making.writers(&self.starts)?;
        let ends = making.writers(&self.ends)?;
        let segments = making.writers(&self.segments)?;
        let runs = starts.into_iter().zip(ends).zip(segments);
        Ok(runs
            .map(|((starts, ends), segments)| EdgeRuns {
                starts,
                ends,
                segments,
                key: Vec::new(),
                part: Vec::new(),
            })
            .collect())
    }

    pub(crate) fn finish(
        self,
        sinks: Vec<EdgeRuns>,
        threads: &Threads<'_>,
    ) -> Result<SortedEdges, SortError> {
        let (mut starts, mut ends, mut segments) = (Vec::new(), Vec::new(), Vec::new());
        for runs in sinks {
            starts.push(runs.starts);
            ends.push(runs.ends);
            segments.push(runs.segments);
        }
        Ok(SortedEdges {
            starts: sorted(self.starts, starts, threads)?,
            ends: sorted(self.ends, ends, threads)?,
            segments: sorted(self.segments, segments, threads)?,
        })
    }
}

fn segment_key(edge: u64, part: u16) -> [u8; SEGMENT_KEY] {
    let mut key = [0; SEGMENT_KEY];
    key[..8].copy_from_slice(&edge.to_be_bytes());
    key[8..].copy_from_slice(&part.to_be_bytes());
    key
}

impl RelationshipSink for EdgeRuns {
    fn relationship(
        &mut self,
        edge: EdgeId,
        ty: RelTypeId,
        props: &PropMap,
    ) -> Result<(), SinkError> {
        self.part.clear();
        self.part.extend_from_slice(&ty.get().to_be_bytes());
        // The length, known once the properties are behind it.
        self.part.extend_from_slice(&[0; 4]);
        self.part = encode_record(props, std::mem::take(&mut self.part))?;
        let length = u32::try_from(self.part.len() - SEGMENT_HEADER)?;
        self.part[4..SEGMENT_HEADER].copy_from_slice(&length.to_be_bytes());
        let first = self.part.len().min(SEGMENT_HEADER + SEGMENT_BYTES);
        let (first, rest) = self.part.split_at(first);
        self.segments.push(&segment_key(edge.get(), 0), first)?;
        for (part, chunk) in (1..).zip(rest.chunks(SEGMENT_BYTES)) {
            self.segments.push(&segment_key(edge.get(), part), chunk)?;
        }
        Ok(())
    }

    fn start(&mut self, space: SpaceId, id: &str, edge: EdgeId) -> Result<(), SinkError> {
        id_key(space, id, &mut self.key);
        Ok(self.starts.push(&self.key, &id_payload(edge.get()))?)
    }

    fn end(&mut self, space: SpaceId, id: &str, edge: EdgeId) -> Result<(), SinkError> {
        id_key(space, id, &mut self.key);
        Ok(self.ends.push(&self.key, &id_payload(edge.get()))?)
    }

    fn piece_done(&mut self) -> Result<(), SinkError> {
        Ok(())
    }
}

impl Records for Merge<'_> {
    fn next(&mut self) -> Result<Option<Record<'_>>, SinkError> {
        Ok(Merge::next(self)?)
    }
}

/// The relationships of a range of edge ids, in their order.
pub(crate) struct Segments<'a> {
    records: Merge<'a>,
    edges: Range<u64>,
    bytes: Vec<u8>,
}

impl<'a> Segments<'a> {
    /// Every edge of `edges` must be in `segments`, once.
    pub(crate) fn new(segments: &'a Sorted, edges: Range<u64>) -> Result<Self, SortError> {
        let (from, to) = (edges.start.to_be_bytes(), edges.end.to_be_bytes());
        Ok(Self {
            records: segments.range(Some(&from), Some(&to))?,
            edges,
            bytes: Vec::new(),
        })
    }

    /// The next edge's type and properties.
    pub(crate) fn next(&mut self) -> Result<Option<(EdgeId, RelTypeId, PropMap)>, LoadError> {
        let Some(edge) = self.edges.next() else {
            if next(&mut self.records)?.is_some() {
                return Err(broken("a segment more than the edges have"));
            }
            return Ok(None);
        };
        let first = part(&mut self.records, edge, 0)?;
        let header = first.split_first_chunk::<SEGMENT_HEADER>();
        let (header, rest) = header.ok_or_else(|| broken("a segment is cut short"))?;
        let [a, b, c, d, e, f, g, h] = *header;
        let ty = RelTypeId(u32::from_be_bytes([a, b, c, d]));
        let length = u32::from_be_bytes([e, f, g, h]) as usize;
        // Every part but the last is full, so the length bounds their number.
        if length > MAX_VALUE_BYTES || rest.len() != length.min(SEGMENT_BYTES) {
            return Err(broken("a segment has a wrong length"));
        }
        if length <= SEGMENT_BYTES {
            let props = decode_record(rest)?;
            return Ok(Some((EdgeId(edge), ty, props)));
        }
        self.bytes.clear();
        self.bytes.reserve(length);
        self.bytes.extend_from_slice(rest);
        for number in 1.. {
            let left = length - self.bytes.len();
            if left == 0 {
                break;
            }
            let more = part(&mut self.records, edge, number)?;
            if more.len() != left.min(SEGMENT_BYTES) {
                return Err(broken("a segment has a wrong length"));
            }
            self.bytes.extend_from_slice(more);
        }
        let props = decode_record(&self.bytes)?;
        Ok(Some((EdgeId(edge), ty, props)))
    }
}

fn next<'a>(records: &'a mut Merge<'_>) -> Result<Option<Record<'a>>, LoadError> {
    records
        .next()
        .map_err(|error| LoadError::Sink(error.into()))
}

/// The payload of the next record, which must be that part of that edge.
fn part<'a>(records: &'a mut Merge<'_>, edge: u64, part: u16) -> Result<&'a [u8], LoadError> {
    match next(records)? {
        Some((key, payload)) if key == segment_key(edge, part) => Ok(payload),
        _ => Err(broken("a part of a segment is missing")),
    }
}

fn broken(what: &'static str) -> LoadError {
    LoadError::Sink(what.into())
}

/// The sort that brings the resolved ends of each range together.
pub(crate) struct EndSorts(Sorter);

/// One join's part of [`EndSorts`].
pub(crate) struct EndRuns(RunWriter);

/// What [`EndSorts`] gives.
pub(crate) struct SortedEnds(Sorted);

impl EndSorts {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        making.sorter("resolved", RESOLVED_RECORD, grant).map(Self)
    }

    pub(crate) fn sinks(&self, making: &Making<'_>) -> Result<Vec<EndRuns>, SortError> {
        let writers = making.writers(&self.0)?;
        Ok(writers.into_iter().map(EndRuns).collect())
    }

    pub(crate) fn finish(
        self,
        sinks: Vec<EndRuns>,
        threads: &Threads<'_>,
    ) -> Result<SortedEnds, SortError> {
        let writers = sinks.into_iter().map(|runs| runs.0).collect();
        sorted(self.0, writers, threads).map(SortedEnds)
    }
}

fn chunk_key(side: Side, range: u64) -> Result<[u8; CHUNK_KEY], SinkError> {
    let mut key = [0; CHUNK_KEY];
    key[0] = match side {
        Side::Start => 0,
        Side::End => 1,
    };
    key[1..].copy_from_slice(&u32::try_from(range)?.to_be_bytes());
    Ok(key)
}

impl EndsOut for EndRuns {
    fn append(&mut self, side: Side, range: u64, chunk: &[u8]) -> Result<(), SinkError> {
        Ok(self.0.push(&chunk_key(side, range)?, chunk)?)
    }
}

impl EndsIn for SortedEnds {
    fn read(
        &self,
        side: Side,
        range: u64,
        chunk: &mut dyn FnMut(&[u8]) -> Result<(), SinkError>,
    ) -> Result<(), SinkError> {
        let key = chunk_key(side, range)?;
        // The first key after it.
        let mut after = [0; CHUNK_KEY + 1];
        after[..CHUNK_KEY].copy_from_slice(&key);
        let mut records = self.0.range(Some(&key), Some(&after))?;
        while let Some((_, payload)) = records.next()? {
            chunk(payload)?;
        }
        Ok(())
    }
}
