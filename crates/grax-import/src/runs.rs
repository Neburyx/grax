//! The sorts of an import: what their records hold, the sinks that fill them and the readers of
//! what is sorted. Their files share one folder, gone when the last sort is dropped.

#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;

use grax_core::{CancellationToken, EdgeId, LabelId, NodeId, PropMap, RelTypeId};
use grax_storage::order_key::MAX_INDEX_KEY_BYTES;
use grax_storage::{decode_record, encode_record};
use grax_wire::MAX_VALUE_BYTES;

use crate::join::{id_key, id_payload, EndsIn, EndsOut, Record, Records, Side};
use crate::join::{CHUNK_KEY, MAX_CHUNK};
use crate::load::{IdSink, LoadError, NodeSink, RelationshipSink, SinkError};
use crate::sort::BLOCK_BYTES;
use crate::sort::{Grant, Merge, RunWriter, SortError, SortFolder, SortPlan, Sorted, Sorter};
use crate::threads::each_on_a_thread;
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
/// Beside the chunks of resolved ends, told apart by their first byte: an end without a node, by
/// edge and side, with its id's key. The estimate of the disk a step needs leaves these out.
const MISSING: u8 = 2;
/// A node, a type and an edge.
const ADJACENCY_KEY: usize = 20;
/// What a record takes in a run of either adjacency sort, and of the pair sort.
pub(crate) const ADJACENCY_RECORD_ON_DISK: u64 = 4 + ADJACENCY_KEY as u64 + 8;
pub(crate) const PAIR_RECORD_ON_DISK: u64 = 4 + 28;
pub(crate) const ADJACENCY_RECORD: usize = ADJACENCY_KEY + 8;
/// Source, destination, type and edge.
pub(crate) const PAIR_KEY: usize = 28;

/// A number for each sort of an import.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Writers {
    pub(crate) ids: usize,
    pub(crate) labels: usize,
    pub(crate) index: usize,
    pub(crate) starts: usize,
    pub(crate) ends: usize,
    pub(crate) segments: usize,
    pub(crate) resolved: usize,
}

impl Writers {
    pub(crate) fn all(self) -> [usize; 7] {
        [
            self.ids,
            self.labels,
            self.index,
            self.starts,
            self.ends,
            self.segments,
            self.resolved,
        ]
    }

    pub(crate) fn map(self, f: impl Fn(usize) -> usize) -> Self {
        Self {
            ids: f(self.ids),
            labels: f(self.labels),
            index: f(self.index),
            starts: f(self.starts),
            ends: f(self.ends),
            segments: f(self.segments),
            resolved: f(self.resolved),
        }
    }
}

/// Row, the first row with the id, and the id's key.
const TWICE_RECORD: usize = 8 + 8 + 4 + MAX_ID_BYTES;

/// The ids of the node rows, in search of those given twice.
pub(crate) struct IdSort(Sorter);

/// One thread's part of [`IdSort`].
pub(crate) struct IdRun(RunWriter, Vec<u8>);

impl IdSink for IdRun {
    fn id(&mut self, space: SpaceId, id: &str, row: u64) -> Result<(), SinkError> {
        id_key(space, id, &mut self.1);
        Ok(self.0.push(&self.1, &id_payload(row))?)
    }
}

impl IdSort {
    pub(crate) fn new(
        making: &Making<'_>,
        writer_bytes: usize,
        grant: &mut Grant,
    ) -> Result<Self, SortError> {
        let plan = sort_plan("given", making.writers, ID_RECORD, writer_bytes);
        making.sorter(plan, grant).map(Self)
    }

    pub(crate) fn sinks(&self, making: &Making<'_>) -> Result<Vec<IdRun>, SortError> {
        let writers = making.writers(&self.0)?;
        Ok(writers.into_iter().map(|w| IdRun(w, Vec::new())).collect())
    }

    /// Puts every row whose id an earlier row has into a sort by row, of `writer_bytes` taken
    /// from `held`, and counts them.
    pub(crate) fn twice(
        self,
        sinks: Vec<IdRun>,
        making: &Making<'_>,
        writer_bytes: usize,
        held: &mut Grant,
    ) -> Result<(Twice, u64), LoadError> {
        let failed = |error: SortError| LoadError::Sink(error.into());
        let writers = sinks.into_iter().map(|run| [run.0]).collect();
        let Finished { sorted, .. } = finish([self.0], writers)?;
        let [ids] = sorted;
        let plan = sort_plan("twice", 1, TWICE_RECORD, writer_bytes);
        let available = held.bytes();
        let grant = held.split(plan.bytes()).ok_or(SortError::Budget {
            needed: plan.bytes(),
            available,
        });
        let twice = Sorter::new(
            making.folder,
            plan,
            grant.map_err(failed)?,
            making.cancel.clone(),
        )
        .map_err(failed)?;
        let mut writer = twice.writer().map_err(failed)?;
        let mut total = 0;
        // The id and the first row with it.
        let (mut last, mut first) = (Vec::new(), [0; 8]);
        let mut payload = Vec::new();
        let mut records = ids.range(None, None).map_err(failed)?;
        while let Some((key, row)) = records.next().map_err(failed)? {
            let row = <[u8; 8]>::try_from(row).map_err(|_| broken("an id has no row"))?;
            if key == last {
                total += 1;
                payload.clear();
                payload.extend_from_slice(&first);
                payload.extend_from_slice(key);
                writer.push(&row, &payload).map_err(failed)?;
            } else {
                last.clear();
                last.extend_from_slice(key);
                first = row;
            }
        }
        writer.finish().map_err(failed)?;
        Ok((Twice(twice.finish().map_err(failed)?), total))
    }
}

/// The rows whose id an earlier row has.
pub(crate) struct Twice(Sorted);

/// Given a row, the first row with its id, and the space and text of the id.
pub(crate) type TwiceRow<'a> = dyn FnMut(u64, u64, u32, &str) -> Result<(), SinkError> + 'a;

impl Twice {
    /// The first `limit` of them, in the order of the rows.
    pub(crate) fn each(&self, limit: u64, found: &mut TwiceRow<'_>) -> Result<(), SinkError> {
        let mut records = self.0.range(None, None)?;
        for _ in 0..limit {
            let Some((row, payload)) = records.next()? else {
                break;
            };
            let parts = || {
                let (first, key) = payload.split_first_chunk::<8>()?;
                let (space, id) = key.split_first_chunk::<4>()?;
                Some((u64::from_be_bytes(*first), u32::from_be_bytes(*space), id))
            };
            let (first, space, id) = parts().ok_or("a row given twice is cut short")?;
            let row = u64::from_be_bytes(row.try_into()?);
            found(row, first, space, std::str::from_utf8(id)?)?;
        }
        Ok(())
    }
}

/// What every sort of one import is made of.
pub(crate) struct Making<'a> {
    pub(crate) folder: &'a Arc<SortFolder>,
    /// The threads that fill a sort, and read it, at once.
    pub(crate) writers: usize,
    /// What one writer of each sort holds.
    pub(crate) bytes: Writers,
    pub(crate) cancel: &'a CancellationToken,
}

/// Every sort of an import is planned here, so that what is foreseen for one is what it does.
fn sort_plan(
    name: &'static str,
    writers: usize,
    max_record: usize,
    writer_bytes: usize,
) -> SortPlan {
    SortPlan {
        name,
        writers,
        writer_bytes,
        max_record,
        block_bytes: BLOCK_BYTES,
    }
}

/// The sort of the resolved ends.
pub(crate) fn resolved_plan(writers: usize, bytes: Writers) -> SortPlan {
    sort_plan("resolved", writers, RESOLVED_RECORD, bytes.resolved)
}

/// The sorts of the edges by their source and by their destination, whose writers are as large
/// as those of the sorts of the two ends, which are done with by then.
pub(crate) fn adjacency_plans(writers: usize, bytes: Writers) -> [SortPlan; 2] {
    [("out", bytes.starts), ("in", bytes.ends)]
        .map(|(name, bytes)| sort_plan(name, writers, ADJACENCY_RECORD, bytes))
}

/// The sort of the pairs, whose writers are as large as those of the segments.
pub(crate) fn pair_plan(writers: usize, bytes: Writers) -> SortPlan {
    sort_plan("pairs", writers, PAIR_KEY, bytes.segments)
}

impl Making<'_> {
    /// A sort whose memory is taken from `grant`.
    fn sorter(&self, plan: SortPlan, grant: &mut Grant) -> Result<Sorter, SortError> {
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

/// The sorts that were finished, and the names of those that needed a pass of merging first.
struct Finished<const N: usize> {
    sorted: [Sorted; N],
    passes: Vec<&'static str>,
}

/// Finishes the writers, those of one thread on a thread, and then each sort on a thread of its
/// own, so that what has to be merged first is merged side by side.
fn finish<const N: usize>(
    sorts: [Sorter; N],
    writers: Vec<[RunWriter; N]>,
) -> Result<Finished<N>, LoadError> {
    let failed = |error: SortError| LoadError::Sink(error.into());
    // As many sorts are merged at once as there are threads.
    let at_once = writers.len().max(1);
    let written = each_on_a_thread(writers, |writers| {
        writers.into_iter().try_for_each(RunWriter::finish)
    })?;
    let written: Result<(), _> = written.into_iter().collect();
    written.map_err(failed)?;
    let passes = sorts.iter().filter_map(Sorter::needs_pass).collect();
    let mut waiting = Vec::from(sorts).into_iter().peekable();
    let mut sorted = Vec::with_capacity(N);
    while waiting.peek().is_some() {
        let now: Vec<_> = waiting.by_ref().take(at_once).collect();
        // No further sort is merged once one has failed.
        for finished in each_on_a_thread(now, Sorter::finish)? {
            sorted.push(finished.map_err(failed)?);
        }
    }
    let sorted = <[Sorted; N]>::try_from(sorted);
    let sorted = sorted.map_err(|_| broken("a sort was not finished"))?;
    Ok(Finished { sorted, passes })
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
    /// The sorts that needed a pass of merging.
    pub(crate) passes: Vec<&'static str>,
}

impl NodeSorts {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        Ok(Self {
            ids: making.sorter(
                sort_plan("ids", making.writers, ID_RECORD, making.bytes.ids),
                grant,
            )?,
            labels: making.sorter(
                sort_plan("labels", making.writers, LABEL_RECORD, making.bytes.labels),
                grant,
            )?,
            index: making.sorter(
                sort_plan("index", making.writers, INDEX_RECORD, making.bytes.index),
                grant,
            )?,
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

    pub(crate) fn finish(self, sinks: Vec<NodeRuns>) -> Result<SortedNodes, LoadError> {
        let writers = sinks.into_iter().map(|r| [r.ids, r.labels, r.index]);
        let sorts = [self.ids, self.labels, self.index];
        let Finished { sorted, passes } = finish(sorts, writers.collect())?;
        let [ids, labels, index] = sorted;
        Ok(SortedNodes {
            ids,
            labels,
            index,
            passes,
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
    pub(crate) passes: Vec<&'static str>,
}

impl EdgeSorts {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        Ok(Self {
            starts: making.sorter(
                sort_plan("starts", making.writers, ID_RECORD, making.bytes.starts),
                grant,
            )?,
            ends: making.sorter(
                sort_plan("ends", making.writers, ID_RECORD, making.bytes.ends),
                grant,
            )?,
            segments: making.sorter(
                sort_plan(
                    "segments",
                    making.writers,
                    SEGMENT_RECORD,
                    making.bytes.segments,
                ),
                grant,
            )?,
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

    pub(crate) fn finish(self, sinks: Vec<EdgeRuns>) -> Result<SortedEdges, LoadError> {
        let writers = sinks.into_iter().map(|r| [r.starts, r.ends, r.segments]);
        let sorts = [self.starts, self.ends, self.segments];
        let Finished { sorted, passes } = finish(sorts, writers.collect())?;
        let [starts, ends, segments] = sorted;
        Ok(SortedEdges {
            starts,
            ends,
            segments,
            passes,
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

/// The sorts that bring the edges of each node together: `out` by its source, `into` by its
/// destination. Each record is a node, a type and an edge, with the node at the other end.
pub(crate) struct AdjacencySorts {
    out: Sorter,
    into: Sorter,
}

/// One thread's part of [`AdjacencySorts`].
pub(crate) struct AdjacencyRuns {
    out: RunWriter,
    into: RunWriter,
    /// The edges from a node to itself.
    loops: u64,
}

/// What [`AdjacencySorts`] gives.
pub(crate) struct SortedAdjacency {
    pub(crate) out: Sorted,
    pub(crate) into: Sorted,
    pub(crate) loops: u64,
    pub(crate) passes: Vec<&'static str>,
}

impl AdjacencySorts {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        let [out, into] = adjacency_plans(making.writers, making.bytes);
        Ok(Self {
            out: making.sorter(out, grant)?,
            into: making.sorter(into, grant)?,
        })
    }

    /// The bytes the two sorts take.
    pub(crate) fn bytes(making: &Making<'_>) -> usize {
        making.writers * (making.bytes.starts + making.bytes.ends)
    }

    /// For `threads` threads, no more than the sorts were made for.
    pub(crate) fn sinks(&self, threads: usize) -> Result<Vec<AdjacencyRuns>, SortError> {
        let sink = |_| {
            Ok(AdjacencyRuns {
                out: self.out.writer()?,
                into: self.into.writer()?,
                loops: 0,
            })
        };
        (0..threads).map(sink).collect()
    }

    pub(crate) fn finish(self, sinks: Vec<AdjacencyRuns>) -> Result<SortedAdjacency, LoadError> {
        let loops = sinks.iter().map(|r| r.loops).sum();
        let writers = sinks.into_iter().map(|r| [r.out, r.into]);
        let Finished { sorted, passes } = finish([self.out, self.into], writers.collect())?;
        let [out, into] = sorted;
        Ok(SortedAdjacency {
            out,
            into,
            loops,
            passes,
        })
    }
}

impl AdjacencyRuns {
    pub(crate) fn push(
        &mut self,
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        edge: EdgeId,
    ) -> Result<(), SortError> {
        let key = |node: NodeId| adjacency_key(node, ty, edge);
        self.loops += u64::from(src == dst);
        self.out.push(&key(src), &dst.get().to_be_bytes())?;
        self.into.push(&key(dst), &src.get().to_be_bytes())
    }
}

pub(crate) fn adjacency_key(node: NodeId, ty: RelTypeId, edge: EdgeId) -> [u8; ADJACENCY_KEY] {
    let mut key = [0; ADJACENCY_KEY];
    key[..8].copy_from_slice(&node.get().to_be_bytes());
    key[8..12].copy_from_slice(&ty.get().to_be_bytes());
    key[12..].copy_from_slice(&edge.get().to_be_bytes());
    key
}

/// The node, type and edge of an adjacency record, and the node at the other end.
pub(crate) fn adjacency_of(
    key: &[u8],
    payload: &[u8],
) -> Result<(NodeId, RelTypeId, EdgeId, NodeId), LoadError> {
    let parts = || {
        let (node, rest) = key.split_first_chunk::<8>()?;
        let (ty, edge) = rest.split_first_chunk::<4>()?;
        Some((
            NodeId(u64::from_be_bytes(*node)),
            RelTypeId(u32::from_be_bytes(*ty)),
            EdgeId(u64::from_be_bytes(edge.try_into().ok()?)),
            NodeId(u64::from_be_bytes(payload.try_into().ok()?)),
        ))
    };
    parts().ok_or_else(|| broken("a sorted edge is not one that was written"))
}

/// The sort that brings the edges between each two nodes together.
pub(crate) struct PairSort(Sorter);

/// One thread's part of [`PairSort`].
pub(crate) struct PairRuns(RunWriter);

/// What [`PairSort`] gives.
pub(crate) struct SortedPairs {
    pub(crate) pairs: Sorted,
    pub(crate) passes: Vec<&'static str>,
}

impl PairSort {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        let plan = pair_plan(making.writers, making.bytes);
        making.sorter(plan, grant).map(Self)
    }

    /// The bytes the sort takes.
    pub(crate) fn bytes(making: &Making<'_>) -> usize {
        making.writers * making.bytes.segments
    }

    /// For `threads` threads, no more than the sort was made for.
    pub(crate) fn sinks(&self, threads: usize) -> Result<Vec<PairRuns>, SortError> {
        (0..threads)
            .map(|_| self.0.writer().map(PairRuns))
            .collect()
    }

    pub(crate) fn finish(self, sinks: Vec<PairRuns>) -> Result<SortedPairs, LoadError> {
        let writers = sinks.into_iter().map(|runs| [runs.0]).collect();
        let Finished { sorted, passes } = finish([self.0], writers)?;
        let [pairs] = sorted;
        Ok(SortedPairs { pairs, passes })
    }
}

impl PairRuns {
    pub(crate) fn push(
        &mut self,
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        edge: EdgeId,
    ) -> Result<(), SortError> {
        let mut key = [0; PAIR_KEY];
        key[..8].copy_from_slice(&src.get().to_be_bytes());
        key[8..16].copy_from_slice(&dst.get().to_be_bytes());
        key[16..20].copy_from_slice(&ty.get().to_be_bytes());
        key[20..].copy_from_slice(&edge.get().to_be_bytes());
        self.0.push(&key, &[])
    }
}

/// The source, destination, type and edge of a pair record.
pub(crate) fn pair_of(key: &[u8]) -> Result<(NodeId, NodeId, RelTypeId, EdgeId), LoadError> {
    let parts = || {
        let (src, rest) = key.split_first_chunk::<8>()?;
        let (dst, rest) = rest.split_first_chunk::<8>()?;
        let (ty, edge) = rest.split_first_chunk::<4>()?;
        Some((
            NodeId(u64::from_be_bytes(*src)),
            NodeId(u64::from_be_bytes(*dst)),
            RelTypeId(u32::from_be_bytes(*ty)),
            EdgeId(u64::from_be_bytes(edge.try_into().ok()?)),
        ))
    };
    parts().ok_or_else(|| broken("a sorted pair is not one that was written"))
}

/// The sort that brings the resolved ends of each range together.
pub(crate) struct EndSorts(Sorter);

/// One join's part of [`EndSorts`].
pub(crate) struct EndRuns(RunWriter);

/// What [`EndSorts`] gives.
pub(crate) struct SortedEnds {
    ends: Sorted,
    /// The rows that are left out, rising, and what holds their memory.
    left_out: (Vec<u64>, Option<Grant>),
    pub(crate) passes: Vec<&'static str>,
}

impl EndSorts {
    pub(crate) fn new(making: &Making<'_>, grant: &mut Grant) -> Result<Self, SortError> {
        let plan = resolved_plan(making.writers, making.bytes);
        making.sorter(plan, grant).map(Self)
    }

    pub(crate) fn sinks(&self, making: &Making<'_>) -> Result<Vec<EndRuns>, SortError> {
        let writers = making.writers(&self.0)?;
        Ok(writers.into_iter().map(EndRuns).collect())
    }

    pub(crate) fn finish(self, sinks: Vec<EndRuns>) -> Result<SortedEnds, LoadError> {
        let writers = sinks.into_iter().map(|runs| [runs.0]).collect();
        let Finished { sorted, passes } = finish([self.0], writers)?;
        let [ends] = sorted;
        Ok(SortedEnds {
            ends,
            left_out: Default::default(),
            passes,
        })
    }
}

/// Given the edge, the side and the id's key of an end without a node.
pub(crate) type MissingEnd<'a> = dyn FnMut(u64, Side, &[u8]) -> Result<(), SinkError> + 'a;

impl SortedEnds {
    /// Every end without a node, in the order of the edges, the start before the end.
    pub(crate) fn missing(&self, found: &mut MissingEnd<'_>) -> Result<(), SinkError> {
        let mut records = self.ends.range(Some(&[MISSING]), Some(&[MISSING + 1]))?;
        while let Some((key, payload)) = records.next()? {
            let [_, edge @ .., side] = <[u8; 10]>::try_from(key)?;
            let side = match side {
                0 => Side::Start,
                _ => Side::End,
            };
            found(u64::from_be_bytes(edge), side, payload)?;
        }
        Ok(())
    }

    /// Leaves out the edges of `rows`, which rise, holding `memory` for them.
    pub(crate) fn leave_out(&mut self, rows: Vec<u64>, memory: Option<Grant>) {
        self.left_out = (rows, memory);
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

    fn missing(&mut self, edge: u64, side: Side, id: &[u8]) -> Result<(), SinkError> {
        let mut key = [MISSING; 10];
        key[1..9].copy_from_slice(&edge.to_be_bytes());
        key[9] = side as u8;
        Ok(self.0.push(&key, id)?)
    }
}

impl EndsIn for SortedEnds {
    fn left_out(&self) -> &[u64] {
        &self.left_out.0
    }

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
        let mut records = self.ends.range(Some(&key), Some(&after))?;
        while let Some((_, payload)) = records.next()? {
            chunk(payload)?;
        }
        Ok(())
    }
}
