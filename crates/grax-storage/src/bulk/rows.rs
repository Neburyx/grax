//! The rows of a load, built in key order and written straight into table files. A builder takes
//! one stretch of one family's keys and gives a [`Stretch`]. [`BulkLoad::finish_rows`] takes the
//! stretches of each family in key order and derives the counts and counters from them.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use grax_core::{CancellationToken, LabelId, NodeId, PropKeyId, PropMap, RelTypeId};

use super::{BulkCounters, BulkFailure, BulkLoad, BulkReport};
use crate::db::{codec_error, edge_record, node_record};
use crate::kv::{
    codec::LogicalValue, family::CfId, lifecycle::OwnedFolder, FamilyPart, FamilyWriter,
    SelectedBulkStore,
};
use crate::order_key;
use crate::prop_index::{
    CatalogRow, Generation, IndexId, IndexJobId, IndexState, JobKind, JobRecord, JobStatus,
};
use crate::record::encode;
use crate::tables::{
    k_degree, k_gen, k_index_def, k_label, k_node_ty, k_out, k_pair, k_prop_index,
};
use crate::{DictKind, PathLock, StorageError};

/// An index the load builds. Its number is its place in the list given to
/// [`BulkLoad::finish_rows`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BulkIndex {
    pub number: u32,
    pub label: LabelId,
    pub prop: PropKeyId,
}

/// The one generation of an index that was never retried.
const GENERATION: u32 = 0;

/// The parts of a load, its counters and its indexes.
type Assembled = (Vec<FamilyPart>, BulkCounters, Vec<(LabelId, PropKeyId)>);

/// The rows one [`AdjacencyWriter`] has written for one node and type. Its stretch may have
/// begun or ended within them: the caller adds the groups of one node, direction and type before
/// it hands them to a [`DegreeWriter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdjacencyGroup {
    pub node: NodeId,
    pub ty: RelTypeId,
    pub count: u64,
    /// How many of them lead back to the node. Both adjacencies show each self-loop; the
    /// [`LoopWriter`] takes them once.
    pub self_loops: u64,
}

/// What one builder has written, with what is counted from it.
pub struct Stretch(Content);

enum Content {
    Names {
        kind: DictKind,
        count: u64,
        parts: [FamilyPart; 2],
    },
    Nodes {
        first: u64,
        count: u64,
        labels: BTreeMap<u32, u64>,
        /// The highest node of each label.
        highest: BTreeMap<u32, u64>,
        part: FamilyPart,
    },
    IndexEntries {
        /// The counts of its first and last value, which the neighbouring stretches may share.
        ends: Vec<(Vec<u8>, u64)>,
        /// By index: entries, and values that are wholly in this stretch.
        counts: BTreeMap<u32, (u64, u64)>,
        /// The entries, then the counts of the values between the ends.
        parts: [FamilyPart; 2],
    },
    LabelIndex {
        labels: BTreeMap<u32, u64>,
        part: FamilyPart,
    },
    Edges {
        first: u64,
        count: u64,
        types: BTreeMap<u32, u64>,
        self_loops: u64,
        part: FamilyPart,
    },
    /// The rows of `out_adj` (direction 0) or `in_adj` (1).
    Adjacency {
        direction: u8,
        count: u64,
        part: FamilyPart,
    },
    Degrees {
        /// The sum of its counts in each direction.
        sums: [u64; 2],
        part: FamilyPart,
    },
    Loops {
        sum: u64,
        part: FamilyPart,
    },
    Pairs {
        count: u64,
        part: FamilyPart,
    },
}

/// The writer of one family, taking rows in their logical form.
struct Table<'a> {
    family: CfId,
    writer: FamilyWriter<'a>,
}

impl Table<'_> {
    fn put(&mut self, key: LogicalValue<'_>, value: LogicalValue<'_>) -> Result<(), StorageError> {
        let codecs = self.family.descriptor();
        let key = codecs.key.encode(key).map_err(codec_error)?;
        let value = codecs.value.encode(value).map_err(codec_error)?;
        self.writer.put(key.as_bytes(), value.as_bytes())
    }

    fn finish(self) -> Result<FamilyPart, StorageError> {
        self.writer.finish()
    }
}

/// Makes the builders of one load. They may run on different threads.
#[derive(Clone, Copy)]
pub struct BulkRows<'a> {
    store: &'a SelectedBulkStore,
    load: u128,
    work: &'a OwnedFolder,
}

impl<'a> BulkRows<'a> {
    fn table(&self, family: CfId) -> Result<Table<'a>, StorageError> {
        let writer = self.store.writer(family, self.load, self.work)?;
        Ok(Table { family, writer })
    }

    /// All names of one kind, in the order of their ids, which start at 0.
    pub fn names(&self, kind: DictKind, names: &[&str]) -> Result<Stretch, StorageError> {
        let (forward, reverse) = match kind {
            DictKind::Label => (CfId::LabelFwd, CfId::LabelRev),
            DictKind::RelType => (CfId::ReltypeFwd, CfId::ReltypeRev),
            DictKind::PropKey => (CfId::PropkeyFwd, CfId::PropkeyRev),
        };
        let mut reverse = self.table(reverse)?;
        let mut sorted = BTreeMap::new();
        for (id, name) in names.iter().enumerate() {
            let id = u32::try_from(id).map_err(|_| StorageError::CounterOverflow("name id"))?;
            reverse.put(LogicalValue::U32(id), LogicalValue::Utf8(name))?;
            if sorted.insert(*name, id).is_some() {
                return Err(invalid("a name given twice"));
            }
        }
        let mut forward = self.table(forward)?;
        for (name, id) in sorted {
            forward.put(LogicalValue::Utf8(name), LogicalValue::U32(id))?;
        }
        Ok(Stretch(Content::Names {
            kind,
            count: names.len() as u64,
            parts: [forward.finish()?, reverse.finish()?],
        }))
    }

    /// The entries of the indexes and the counts of their values. The caller chooses how many
    /// stretches to cut them into. Each makes table files of its own, so a small multiple of the
    /// cores, not a number that grows with the values.
    pub fn index_entries(&self) -> Result<IndexWriter<'a>, StorageError> {
        Ok(IndexWriter {
            entries: self.table(CfId::PropIndex)?,
            values: self.table(CfId::StatIndexValueCount)?,
            value: Vec::new(),
            count: 0,
            ends: Vec::new(),
            counts: BTreeMap::new(),
        })
    }

    /// Nodes with consecutive ids from `first`.
    pub fn nodes(&self, first: u64) -> Result<NodeWriter<'a>, StorageError> {
        Ok(NodeWriter {
            table: self.table(CfId::Nodes)?,
            first,
            count: 0,
            labels: BTreeMap::new(),
            highest: BTreeMap::new(),
            keys: Vec::new(),
            ends: Vec::new(),
            record_bytes: 0,
        })
    }

    pub fn label_index(&self) -> Result<LabelIndexWriter<'a>, StorageError> {
        Ok(LabelIndexWriter {
            table: self.table(CfId::LabelIndex)?,
            labels: BTreeMap::new(),
        })
    }

    /// Edges with consecutive ids from `first`.
    pub fn edges(&self, first: u64) -> Result<EdgeWriter<'a>, StorageError> {
        Ok(EdgeWriter {
            table: self.table(CfId::Edges)?,
            first,
            count: 0,
            types: BTreeMap::new(),
            self_loops: 0,
        })
    }

    /// The adjacency of each edge's source.
    pub fn out_adjacency(&self) -> Result<AdjacencyWriter<'a>, StorageError> {
        self.adjacency(CfId::OutAdj, 0)
    }

    /// The adjacency of each edge's destination.
    pub fn in_adjacency(&self) -> Result<AdjacencyWriter<'a>, StorageError> {
        self.adjacency(CfId::InAdj, 1)
    }

    fn adjacency(&self, family: CfId, direction: u8) -> Result<AdjacencyWriter<'a>, StorageError> {
        Ok(AdjacencyWriter {
            table: self.table(family)?,
            direction,
            count: 0,
            group: None,
        })
    }

    /// The number of rows of each node, direction and type.
    pub fn degrees(&self) -> Result<DegreeWriter<'a>, StorageError> {
        Ok(DegreeWriter {
            table: self.table(CfId::Degree)?,
            sums: [0; 2],
        })
    }

    /// The number of self-loops of each node and type that has one.
    pub fn self_loops(&self) -> Result<LoopWriter<'a>, StorageError> {
        Ok(LoopWriter {
            table: self.table(CfId::SelfLoopDegree)?,
            sum: 0,
        })
    }

    pub fn pairs(&self) -> Result<PairWriter<'a>, StorageError> {
        Ok(PairWriter {
            table: self.table(CfId::OutPair)?,
            count: 0,
        })
    }
}

pub struct NodeWriter<'a> {
    table: Table<'a>,
    first: u64,
    count: u64,
    labels: BTreeMap<u32, u64>,
    highest: BTreeMap<u32, u64>,
    /// The index keys of one node, one after another, and where each ends.
    keys: Vec<u8>,
    ends: Vec<usize>,
    record_bytes: usize,
}

impl NodeWriter<'_> {
    /// The size of the record of the last node written.
    pub fn record_bytes(&self) -> usize {
        self.record_bytes
    }

    /// Writes the next node and returns its labels as stored: the rows of the label index.
    /// `indexes` holds those whose label and property have ids by now. Each key the node has in
    /// them goes to `take`, to be handed to an [`IndexWriter`] in key order. A value an index
    /// cannot hold refuses the node before any key is handed on. After an error of `take` the
    /// load must be given up: keys may have been handed on already.
    pub fn push(
        &mut self,
        labels: &[LabelId],
        props: PropMap,
        indexes: &[BulkIndex],
        mut take: impl FnMut(&[u8]) -> Result<(), StorageError>,
    ) -> Result<Vec<LabelId>, StorageError> {
        let id = next_id(self.first, self.count)?;
        let record = node_record(labels, props);
        self.keys.clear();
        self.ends.clear();
        for index in indexes {
            if !record.labels.contains(&index.label) {
                continue;
            }
            if let Some(value) = record.props.get(&index.prop) {
                let value =
                    order_key::encode(value).map_err(|error| StorageError::IndexEncodingError {
                        label: index.label,
                        prop: index.prop,
                        node: NodeId(id),
                        reason: error.to_string(),
                    })?;
                let key = k_prop_index(index.number, GENERATION, &value, id);
                self.keys.extend_from_slice(&key);
                self.ends.push(self.keys.len());
            }
        }
        // All are made before any is handed on: a refused node has handed on none.
        let mut start = 0;
        for &end in &self.ends {
            take(&self.keys[start..end])?;
            start = end;
        }
        let encoded = encode(&record)?;
        self.record_bytes = encoded.len();
        self.table
            .put(LogicalValue::U64(id), LogicalValue::Bytes(&encoded))?;
        self.count += 1;
        for label in &record.labels {
            *self.labels.entry(label.get()).or_default() += 1;
            self.highest.insert(label.get(), id);
        }
        Ok(record.labels)
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Nodes {
            first: self.first,
            count: self.count,
            labels: self.labels,
            highest: self.highest,
            part: self.table.finish()?,
        }))
    }
}

pub struct IndexWriter<'a> {
    entries: Table<'a>,
    values: Table<'a>,
    /// The value of the last entry, as its count is keyed, and its entries so far.
    value: Vec<u8>,
    count: u64,
    ends: Vec<(Vec<u8>, u64)>,
    counts: BTreeMap<u32, (u64, u64)>,
}

impl IndexWriter<'_> {
    /// Takes the next key a [`NodeWriter`] made, in the order of the keys' bytes. A stretch may
    /// begin and end anywhere, also within one value.
    pub fn push(&mut self, key: &[u8]) -> Result<(), StorageError> {
        let (value, node) = key
            .split_last_chunk::<8>()
            .ok_or_else(|| invalid("not an index key"))?;
        let index = index_of(value)?;
        debug_assert_eq!(node.len(), 8);
        self.entries
            .put(LogicalValue::Bytes(key), LogicalValue::Unit)?;
        if value != self.value {
            self.close_value()?;
            self.value.clear();
            self.value.extend_from_slice(value);
        }
        self.count += 1;
        self.counts.entry(index).or_default().0 += 1;
        Ok(())
    }

    /// Writes the count of the value that has ended, unless it is the stretch's first.
    fn close_value(&mut self) -> Result<(), StorageError> {
        if self.count == 0 {
            return Ok(());
        }
        let count = std::mem::take(&mut self.count);
        if self.ends.is_empty() {
            self.ends.push((self.value.clone(), count));
            return Ok(());
        }
        self.counts.entry(index_of(&self.value)?).or_default().1 += 1;
        self.values
            .put(LogicalValue::Bytes(&self.value), LogicalValue::U64(count))
    }

    pub fn finish(mut self) -> Result<Stretch, StorageError> {
        if self.count > 0 {
            self.ends.push((self.value, self.count));
        }
        Ok(Stretch(Content::IndexEntries {
            ends: self.ends,
            counts: self.counts,
            parts: [self.entries.finish()?, self.values.finish()?],
        }))
    }
}

/// The index of a key that begins as an index's keys do.
fn index_of(key: &[u8]) -> Result<u32, StorageError> {
    let number = key.first_chunk().filter(|_| key.len() > 8);
    number
        .map(|number| u32::from_be_bytes(*number))
        .ok_or_else(|| invalid("not an index key"))
}

pub struct LabelIndexWriter<'a> {
    table: Table<'a>,
    labels: BTreeMap<u32, u64>,
}

impl LabelIndexWriter<'_> {
    /// Rows go by label, then node.
    pub fn push(&mut self, label: LabelId, node: NodeId) -> Result<(), StorageError> {
        let key = k_label(label.get(), node.get());
        self.table
            .put(LogicalValue::Bytes(&key), LogicalValue::Unit)?;
        *self.labels.entry(label.get()).or_default() += 1;
        Ok(())
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::LabelIndex {
            labels: self.labels,
            part: self.table.finish()?,
        }))
    }
}

/// No less than the size of the record of an edge with this type and these properties,
/// whatever its ends.
pub fn largest_edge_record_bytes(ty: RelTypeId, props: PropMap) -> Result<usize, StorageError> {
    let end = NodeId(u64::MAX);
    Ok(encode(&edge_record(end, end, ty, props))?.len())
}

/// Edge records.
pub struct EdgeWriter<'a> {
    table: Table<'a>,
    first: u64,
    count: u64,
    types: BTreeMap<u32, u64>,
    self_loops: u64,
}

impl EdgeWriter<'_> {
    pub fn push(
        &mut self,
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        props: PropMap,
    ) -> Result<(), StorageError> {
        let id = next_id(self.first, self.count)?;
        let encoded = encode(&edge_record(src, dst, ty, props))?;
        self.table
            .put(LogicalValue::U64(id), LogicalValue::Bytes(&encoded))?;
        self.count += 1;
        *self.types.entry(ty.get()).or_default() += 1;
        self.self_loops += u64::from(src == dst);
        Ok(())
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Edges {
            first: self.first,
            count: self.count,
            types: self.types,
            self_loops: self.self_loops,
            part: self.table.finish()?,
        }))
    }
}

pub struct AdjacencyWriter<'a> {
    table: Table<'a>,
    direction: u8,
    count: u64,
    /// The rows of the last node and type, so far.
    group: Option<AdjacencyGroup>,
}

impl AdjacencyWriter<'_> {
    /// Rows go by node, type, then edge. `other` is the edge's other end. Returns the group that
    /// this row has ended.
    pub fn push(
        &mut self,
        node: NodeId,
        ty: RelTypeId,
        edge: u64,
        other: NodeId,
    ) -> Result<Option<AdjacencyGroup>, StorageError> {
        let key = k_out(node.get(), ty.get(), edge);
        self.table
            .put(LogicalValue::Bytes(&key), LogicalValue::U64(other.get()))?;
        self.count += 1;
        let self_loops = u64::from(node == other);
        match &mut self.group {
            Some(group) if (group.node, group.ty) == (node, ty) => {
                group.count += 1;
                group.self_loops += self_loops;
                Ok(None)
            }
            group => Ok(group.replace(AdjacencyGroup {
                node,
                ty,
                count: 1,
                self_loops,
            })),
        }
    }

    /// Returns the stretch and the last group.
    pub fn finish(self) -> Result<(Stretch, Option<AdjacencyGroup>), StorageError> {
        let stretch = Stretch(Content::Adjacency {
            direction: self.direction,
            count: self.count,
            part: self.table.finish()?,
        });
        Ok((stretch, self.group))
    }
}

pub struct DegreeWriter<'a> {
    table: Table<'a>,
    sums: [u64; 2],
}

impl DegreeWriter<'_> {
    /// Rows go by node, direction (the source's side first), then type, each once.
    pub fn push(
        &mut self,
        node: NodeId,
        incoming: bool,
        ty: RelTypeId,
        count: u64,
    ) -> Result<(), StorageError> {
        let key = k_degree(node.get(), u8::from(incoming), ty.get());
        self.table
            .put(LogicalValue::Bytes(&key), LogicalValue::U64(count))?;
        add_count(&mut self.sums[usize::from(incoming)], count)
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Degrees {
            sums: self.sums,
            part: self.table.finish()?,
        }))
    }
}

pub struct LoopWriter<'a> {
    table: Table<'a>,
    sum: u64,
}

impl LoopWriter<'_> {
    /// Rows go by node, then type, each once.
    pub fn push(&mut self, node: NodeId, ty: RelTypeId, count: u64) -> Result<(), StorageError> {
        let key = k_node_ty(node.get(), ty.get());
        self.table
            .put(LogicalValue::Bytes(&key), LogicalValue::U64(count))?;
        add_count(&mut self.sum, count)
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Loops {
            sum: self.sum,
            part: self.table.finish()?,
        }))
    }
}

/// Adds a row's count, which is never zero.
fn add_count(sum: &mut u64, count: u64) -> Result<(), StorageError> {
    let added = sum.checked_add(count).filter(|_| count > 0);
    *sum = added.ok_or_else(|| invalid("a count of zero or too large"))?;
    Ok(())
}

pub struct PairWriter<'a> {
    table: Table<'a>,
    count: u64,
}

impl PairWriter<'_> {
    /// Rows go by source, destination, type, then edge.
    pub fn push(
        &mut self,
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        edge: u64,
    ) -> Result<(), StorageError> {
        let key = k_pair(src.get(), dst.get(), ty.get(), edge);
        self.table
            .put(LogicalValue::Bytes(&key), LogicalValue::Unit)?;
        self.count += 1;
        Ok(())
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Pairs {
            count: self.count,
            part: self.table.finish()?,
        }))
    }
}

impl Stretch {
    /// If both are stretches of nodes, moves what `other` counts by label into this one, so
    /// that a load of many stretches holds those counts once. Both still go to the finish.
    pub fn absorb_counts(&mut self, other: &mut Stretch) {
        if let (
            Content::Nodes {
                labels, highest, ..
            },
            Content::Nodes {
                labels: other_labels,
                highest: other_highest,
                ..
            },
        ) = (&mut self.0, &mut other.0)
        {
            add(labels, std::mem::take(other_labels));
            raise(highest, std::mem::take(other_highest));
        }
    }
}

/// What the stretches of a load add up to.
#[derive(Default)]
struct Totals {
    parts: Vec<FamilyPart>,
    /// By kind: labels, relationship types, property keys.
    names: [Option<u64>; 3],
    nodes: u64,
    edges: u64,
    node_labels: BTreeMap<u32, u64>,
    index_labels: BTreeMap<u32, u64>,
    types: BTreeMap<u32, u64>,
    self_loops: u64,
    adjacency: [u64; 2],
    /// The sums of the degree rows in each direction, and of the self-loop rows.
    degrees: [u64; 2],
    loops: u64,
    pairs: u64,
    highest: BTreeMap<u32, u64>,
    indexes: Vec<(LabelId, PropKeyId)>,
    /// The entries of each index, and its different values.
    entries: BTreeMap<u32, (u64, u64)>,
    /// The value the last stretch of entries ended in, not yet written.
    open_value: Option<(Vec<u8>, u64)>,
}

impl Totals {
    /// Adds the count of a value's part to the one that is open, or writes the open one.
    fn value_end(&mut self, rows: BulkRows<'_>, end: (Vec<u8>, u64)) -> Result<(), StorageError> {
        match &mut self.open_value {
            Some((value, count)) if *value == end.0 => *count += end.1,
            _ => {
                self.close_value(rows)?;
                self.open_value = Some(end);
            }
        }
        Ok(())
    }

    fn close_value(&mut self, rows: BulkRows<'_>) -> Result<(), StorageError> {
        if let Some((value, count)) = self.open_value.take() {
            self.entries.entry(index_of(&value)?).or_default().1 += 1;
            let mut table = rows.table(CfId::StatIndexValueCount)?;
            table.put(LogicalValue::Bytes(&value), LogicalValue::U64(count))?;
            self.parts.push(table.finish()?);
        }
        Ok(())
    }

    fn take(&mut self, rows: BulkRows<'_>, stretch: Stretch) -> Result<(), StorageError> {
        match stretch.0 {
            Content::Names { kind, count, parts } => {
                if self.names[kind as usize].replace(count).is_some() {
                    return Err(invalid("the names of one kind given twice"));
                }
                self.parts.extend(parts);
            }
            Content::Nodes {
                first,
                count,
                labels,
                highest,
                part,
            } => {
                follow(&mut self.nodes, first, count)?;
                add(&mut self.node_labels, labels);
                raise(&mut self.highest, highest);
                self.parts.push(part);
            }
            Content::IndexEntries {
                ends,
                counts,
                parts: [entries, values],
            } => {
                for (index, (count, values)) in counts {
                    let total = self.entries.entry(index).or_default();
                    *total = (total.0 + count, total.1 + values);
                }
                // The counts written at the ends go on either side of those between them.
                let mut ends = ends.into_iter();
                if let Some(first) = ends.next() {
                    self.value_end(rows, first)?;
                }
                let last = ends.next();
                if last.is_some() {
                    self.close_value(rows)?;
                }
                self.parts.extend([entries, values]);
                if let Some(last) = last {
                    self.value_end(rows, last)?;
                }
            }
            Content::LabelIndex { labels, part } => {
                add(&mut self.index_labels, labels);
                self.parts.push(part);
            }
            Content::Edges {
                first,
                count,
                types,
                self_loops,
                part,
            } => {
                follow(&mut self.edges, first, count)?;
                add(&mut self.types, types);
                self.self_loops += self_loops;
                self.parts.push(part);
            }
            Content::Adjacency {
                direction,
                count,
                part,
            } => {
                self.adjacency[usize::from(direction)] += count;
                self.parts.push(part);
            }
            Content::Degrees { sums, part } => {
                for (total, sum) in self.degrees.iter_mut().zip(sums) {
                    *total = total.saturating_add(sum);
                }
                self.parts.push(part);
            }
            Content::Loops { sum, part } => {
                self.loops = self.loops.saturating_add(sum);
                self.parts.push(part);
            }
            Content::Pairs { count, part } => {
                self.pairs += count;
                self.parts.push(part);
            }
        }
        Ok(())
    }

    /// Refuses a stretch that was left out or given twice where the counts show it.
    fn check(&self) -> Result<(), StorageError> {
        let [labels, _, propkeys] = self.names.map(Option::unwrap_or_default);
        let named = |&(label, prop): &(LabelId, PropKeyId)| {
            u64::from(label.get()) < labels && u64::from(prop.get()) < propkeys
        };
        if !self.indexes.iter().all(named) {
            return Err(invalid("an index of a name that was not given"));
        }
        let indexes = self.indexes.len();
        if self
            .entries
            .keys()
            .any(|&number| number as usize >= indexes)
        {
            return Err(invalid("an entry of an index that was not given"));
        }
        if self.index_labels != self.node_labels {
            return Err(invalid("the label index does not match the nodes"));
        }
        if self.adjacency != [self.edges; 2] || self.pairs != self.edges {
            return Err(invalid("the adjacency does not match the edges"));
        }
        if self.degrees != [self.edges; 2] {
            return Err(invalid("the degrees do not match the edges"));
        }
        if self.loops != self.self_loops {
            return Err(invalid("the self-loop counts do not match the edges"));
        }
        Ok(())
    }

    fn counters(&self) -> BulkCounters {
        let [labels, reltypes, propkeys] = self.names.map(Option::unwrap_or_default);
        BulkCounters {
            next_node: self.nodes,
            next_edge: self.edges,
            next_label: labels,
            next_reltype: reltypes,
            next_propkey: propkeys,
            next_index: self.indexes.len() as u64,
            next_index_job: self.indexes.len() as u64,
            node_count: self.nodes,
            edge_count: self.edges,
            edges_created: self.edges,
        }
    }
}

impl BulkRows<'_> {
    /// Writes the counts by label and by type; a count of zero has no row.
    fn derived(&self, totals: &Totals) -> Result<[FamilyPart; 2], StorageError> {
        let by_id = |family, counts: &BTreeMap<u32, u64>| {
            let mut table = self.table(family)?;
            for (&id, &count) in counts {
                table.put(LogicalValue::U32(id), LogicalValue::U64(count))?;
            }
            table.finish()
        };
        let labels = by_id(CfId::StatLabelCount, &totals.node_labels)?;
        let types = by_id(CfId::StatReltypeCount, &totals.types)?;
        Ok([labels, types])
    }

    /// Writes what says which indexes there are, each built and in use, and how much each holds.
    fn catalog(&self, totals: &Totals) -> Result<[FamilyPart; 6], StorageError> {
        let number = |at: usize| u32::try_from(at).map_err(|_| invalid("too many indexes"));
        let mut definitions = Vec::new();
        let mut generations = self.table(CfId::IndexNextGeneration)?;
        let mut catalog = self.table(CfId::IndexCatalog)?;
        let mut jobs = self.table(CfId::IndexJobs)?;
        for (at, &(label, prop)) in totals.indexes.iter().enumerate() {
            let index = number(at)?;
            definitions.push((k_index_def(label.get(), prop.get()), index));
            generations.put(LogicalValue::U32(index), LogicalValue::U32(GENERATION + 1))?;
            // As a build leaves it: past the last node of the label, with the value or without.
            let watermark = totals.highest.get(&label.get()).copied();
            let row = encode(&CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark,
                job_id: Some(IndexJobId(index)),
            })?;
            let key = k_gen(index, GENERATION);
            catalog.put(LogicalValue::Bytes(&key), LogicalValue::Bytes(&row))?;
            let job = encode(&JobRecord {
                kind: JobKind::Create,
                index_id: IndexId(index),
                generation: Generation(GENERATION),
                label,
                prop,
                status: JobStatus::Online,
                error: None,
                progress: watermark,
            })?;
            jobs.put(LogicalValue::U32(index), LogicalValue::Bytes(&job))?;
        }
        definitions.sort_unstable();
        let mut by_definition = self.table(CfId::IndexByDefinition)?;
        for (key, index) in definitions {
            let value = k_gen(index, GENERATION);
            by_definition.put(LogicalValue::Bytes(&key), LogicalValue::Bytes(&value))?;
        }
        let counted = |family, of: fn(&(u64, u64)) -> u64| {
            let mut table = self.table(family)?;
            for (&index, counts) in &totals.entries {
                let key = k_gen(index, GENERATION);
                table.put(LogicalValue::Bytes(&key), LogicalValue::U64(of(counts)))?;
            }
            table.finish()
        };
        Ok([
            by_definition.finish()?,
            generations.finish()?,
            catalog.finish()?,
            jobs.finish()?,
            counted(CfId::StatIndexEntryCount, |counts| counts.0)?,
            counted(CfId::StatIndexDistinctCount, |counts| counts.1)?,
        ])
    }
}

/// What a thread that cannot borrow the load writes rows through. While one is held the load is
/// neither finished nor removed, and its path stays claimed. It has to be finished: one that is
/// dropped instead, as by a panic, leaves a load that can only be given up.
pub struct RowsHandle {
    // The engine first: the path stays claimed until it is released.
    store: Arc<SelectedBulkStore>,
    work: Arc<OwnedFolder>,
    load: u128,
    broken: Arc<AtomicBool>,
    finished: bool,
    _path_lock: Arc<PathLock>,
}

impl RowsHandle {
    pub fn rows(&self) -> BulkRows<'_> {
        BulkRows {
            store: &self.store,
            load: self.load,
            work: &self.work,
        }
    }

    /// Says that every writer of this handle was finished and its stretch handed on.
    pub fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for RowsHandle {
    fn drop(&mut self) {
        if !self.finished {
            self.broken.store(true, Ordering::Relaxed);
        }
    }
}

impl BulkLoad {
    /// The load's work folder. Whatever else is put into it has to be gone before the load is
    /// finished or dropped.
    #[doc(hidden)]
    pub fn work_path(&self) -> Result<&Path, StorageError> {
        Ok(self.work_folder()?.path())
    }

    pub fn rows_handle(&self) -> Result<RowsHandle, StorageError> {
        let work = self.work.as_ref();
        Ok(RowsHandle {
            store: Arc::clone(&self.store),
            work: Arc::clone(work.ok_or_else(|| invalid("no work folder"))?),
            load: self.id,
            broken: Arc::clone(&self.broken),
            finished: false,
            _path_lock: Arc::clone(&self.path_lock),
        })
    }

    pub fn rows(&self) -> Result<BulkRows<'_>, StorageError> {
        Ok(BulkRows {
            store: &self.store,
            load: self.id,
            work: self.work_folder()?,
        })
    }

    /// Publishes a load made of `stretches`, those of one family in key order, with `indexes`:
    /// every index of the load, each a label and a property, in the order of their numbers.
    /// `cancel` stops it between families and during the check, until the marker is removed.
    ///
    /// The load is used up. Folders that the error names as left in place have to be deleted by
    /// hand, as have those of a load dropped while a [`RowsHandle`] is held.
    pub fn finish_rows(
        mut self,
        stretches: Vec<Stretch>,
        indexes: &[(LabelId, PropKeyId)],
        cancel: &CancellationToken,
    ) -> Result<BulkReport, BulkFailure> {
        self.cancel = cancel.clone();
        let published = self.assemble(stretches, indexes);
        let published = published
            .and_then(|(parts, counters, indexes)| self.publish(&parts, &counters, indexes));
        published.map_err(|error| self.settle(error))
    }

    fn assemble(
        &self,
        stretches: Vec<Stretch>,
        indexes: &[(LabelId, PropKeyId)],
    ) -> Result<Assembled, StorageError> {
        let twice = |(at, index)| indexes[..at].contains(index);
        if indexes.iter().enumerate().any(twice) {
            return Err(invalid("an index given twice"));
        }
        let rows = self.rows()?;
        let mut totals = Totals {
            indexes: indexes.to_vec(),
            ..Totals::default()
        };
        for stretch in stretches {
            totals.take(rows, stretch)?;
        }
        totals.close_value(rows)?;
        totals.check()?;
        let derived = rows.derived(&totals)?;
        let catalog = rows.catalog(&totals)?;
        let counters = totals.counters();
        totals.parts.extend(derived);
        totals.parts.extend(catalog);
        Ok((totals.parts, counters, totals.indexes))
    }
}

/// Keeps the higher id of each label.
fn raise(total: &mut BTreeMap<u32, u64>, more: BTreeMap<u32, u64>) {
    for (label, node) in more {
        let highest = total.entry(label).or_default();
        *highest = (*highest).max(node);
    }
}

/// Moves `total` past a stretch of ids, which must begin where the ones before it end. A stretch
/// of none begins anywhere.
fn follow(total: &mut u64, first: u64, count: u64) -> Result<(), StorageError> {
    if count == 0 {
        return Ok(());
    }
    if first != *total {
        return Err(invalid("stretches of ids do not follow on one another"));
    }
    *total = next_id(first, count)?;
    Ok(())
}

fn next_id(first: u64, count: u64) -> Result<u64, StorageError> {
    first
        .checked_add(count)
        .ok_or(StorageError::CounterOverflow("bulk id"))
}

fn add<K: Ord>(into: &mut BTreeMap<K, u64>, from: BTreeMap<K, u64>) {
    for (key, count) in from {
        *into.entry(key).or_default() += count;
    }
}

fn invalid(reason: &'static str) -> StorageError {
    StorageError::InvalidArgument { reason }
}
