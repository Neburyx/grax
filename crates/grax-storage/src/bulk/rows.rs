//! The rows of a load, built in key order and written straight into table files. A builder takes
//! one stretch of one family's keys and gives a [`Stretch`]. [`BulkLoad::finish_rows`] takes the
//! stretches of each family in key order and derives the counts and counters from them.

use std::collections::BTreeMap;

use grax_core::{LabelId, NodeId, PropMap, RelTypeId};

use super::{BulkCounters, BulkLoad, BulkReport};
use crate::db::{codec_error, edge_record, node_record};
use crate::kv::{
    codec::LogicalValue, family::CfId, lifecycle::OwnedFolder, FamilyPart, FamilyWriter,
    SelectedBulkStore,
};
use crate::record::encode;
use crate::tables::{k_degree, k_label, k_node_ty, k_out, k_pair};
use crate::{DictKind, StorageError};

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
        part: FamilyPart,
    },
    LabelIndex {
        labels: BTreeMap<u32, u64>,
        part: FamilyPart,
    },
    Edges {
        first: u64,
        count: u64,
        types: BTreeMap<u32, u64>,
        /// Self-loops by node and type.
        loops: BTreeMap<(u64, u32), u64>,
        part: FamilyPart,
    },
    /// The rows of `out_adj` (direction 0) or `in_adj` (1), counted by node and type.
    Adjacency {
        direction: u8,
        runs: Vec<((u64, u32), u64)>,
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

    /// Nodes with consecutive ids from `first`.
    pub fn nodes(&self, first: u64) -> Result<NodeWriter<'a>, StorageError> {
        Ok(NodeWriter {
            table: self.table(CfId::Nodes)?,
            first,
            count: 0,
            labels: BTreeMap::new(),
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
            loops: BTreeMap::new(),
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
            runs: Vec::new(),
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
}

impl NodeWriter<'_> {
    /// Writes the next node and returns its labels as stored: the rows of the label index.
    pub fn push(
        &mut self,
        labels: &[LabelId],
        props: PropMap,
    ) -> Result<Vec<LabelId>, StorageError> {
        let id = next_id(self.first, self.count)?;
        let record = node_record(labels, props);
        let encoded = encode(&record)?;
        self.table
            .put(LogicalValue::U64(id), LogicalValue::Bytes(&encoded))?;
        self.count += 1;
        for label in &record.labels {
            *self.labels.entry(label.get()).or_default() += 1;
        }
        Ok(record.labels)
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Nodes {
            first: self.first,
            count: self.count,
            labels: self.labels,
            part: self.table.finish()?,
        }))
    }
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

/// Edge records.
pub struct EdgeWriter<'a> {
    table: Table<'a>,
    first: u64,
    count: u64,
    types: BTreeMap<u32, u64>,
    loops: BTreeMap<(u64, u32), u64>,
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
        if src == dst {
            *self.loops.entry((src.get(), ty.get())).or_default() += 1;
        }
        Ok(())
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Edges {
            first: self.first,
            count: self.count,
            types: self.types,
            loops: self.loops,
            part: self.table.finish()?,
        }))
    }
}

pub struct AdjacencyWriter<'a> {
    table: Table<'a>,
    direction: u8,
    runs: Vec<((u64, u32), u64)>,
}

impl AdjacencyWriter<'_> {
    /// Rows go by node, type, then edge. `other` is the edge's other end.
    pub fn push(
        &mut self,
        node: NodeId,
        ty: RelTypeId,
        edge: u64,
        other: NodeId,
    ) -> Result<(), StorageError> {
        let key = k_out(node.get(), ty.get(), edge);
        self.table
            .put(LogicalValue::Bytes(&key), LogicalValue::U64(other.get()))?;
        let at = (node.get(), ty.get());
        match self.runs.last_mut() {
            Some((last, count)) if *last == at => *count += 1,
            _ => self.runs.push((at, 1)),
        }
        Ok(())
    }

    pub fn finish(self) -> Result<Stretch, StorageError> {
        Ok(Stretch(Content::Adjacency {
            direction: self.direction,
            runs: self.runs,
            part: self.table.finish()?,
        }))
    }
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
    loops: BTreeMap<(u64, u32), u64>,
    /// By node, direction and type.
    degrees: BTreeMap<(u64, u8, u32), u64>,
    adjacency: [u64; 2],
    pairs: u64,
}

impl Totals {
    fn take(&mut self, stretch: Stretch) -> Result<(), StorageError> {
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
                part,
            } => {
                follow(&mut self.nodes, first, count)?;
                add(&mut self.node_labels, labels);
                self.parts.push(part);
            }
            Content::LabelIndex { labels, part } => {
                add(&mut self.index_labels, labels);
                self.parts.push(part);
            }
            Content::Edges {
                first,
                count,
                types,
                loops,
                part,
            } => {
                follow(&mut self.edges, first, count)?;
                add(&mut self.types, types);
                add(&mut self.loops, loops);
                self.parts.push(part);
            }
            Content::Adjacency {
                direction,
                runs,
                part,
            } => {
                for ((node, ty), count) in runs {
                    self.adjacency[usize::from(direction)] += count;
                    *self.degrees.entry((node, direction, ty)).or_default() += count;
                }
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
        if self.index_labels != self.node_labels {
            return Err(invalid("the label index does not match the nodes"));
        }
        if self.adjacency != [self.edges; 2] || self.pairs != self.edges {
            return Err(invalid("the adjacency does not match the edges"));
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
            next_index: 0,
            next_index_job: 0,
            node_count: self.nodes,
            edge_count: self.edges,
            edges_created: self.edges,
        }
    }
}

impl BulkRows<'_> {
    /// Writes the families that only hold counts; a count of zero has no row.
    fn derived(&self, totals: &Totals) -> Result<[FamilyPart; 4], StorageError> {
        let mut degree = self.table(CfId::Degree)?;
        for (&(node, direction, ty), &count) in &totals.degrees {
            let key = k_degree(node, direction, ty);
            degree.put(LogicalValue::Bytes(&key), LogicalValue::U64(count))?;
        }
        let by_id = |family, counts: &BTreeMap<u32, u64>| {
            let mut table = self.table(family)?;
            for (&id, &count) in counts {
                table.put(LogicalValue::U32(id), LogicalValue::U64(count))?;
            }
            table.finish()
        };
        let labels = by_id(CfId::StatLabelCount, &totals.node_labels)?;
        let types = by_id(CfId::StatReltypeCount, &totals.types)?;
        let mut loops = self.table(CfId::SelfLoopDegree)?;
        for (&(node, ty), &count) in &totals.loops {
            let key = k_node_ty(node, ty);
            loops.put(LogicalValue::Bytes(&key), LogicalValue::U64(count))?;
        }
        Ok([degree.finish()?, labels, types, loops.finish()?])
    }
}

impl BulkLoad {
    pub fn rows(&self) -> Result<BulkRows<'_>, StorageError> {
        Ok(BulkRows {
            store: &self.store,
            load: self.id,
            work: self.work_folder()?,
        })
    }

    /// Publishes a load made of `stretches`, those of one family in key order.
    pub fn finish_rows(mut self, stretches: Vec<Stretch>) -> Result<BulkReport, StorageError> {
        match self.assemble(stretches) {
            Ok((parts, counters)) => self.finish(parts, counters),
            Err(error) => Err(self.failed(error)),
        }
    }

    fn assemble(
        &self,
        stretches: Vec<Stretch>,
    ) -> Result<(Vec<FamilyPart>, BulkCounters), StorageError> {
        let mut totals = Totals::default();
        for stretch in stretches {
            totals.take(stretch)?;
        }
        totals.check()?;
        let derived = self.rows()?.derived(&totals)?;
        let counters = totals.counters();
        totals.parts.extend(derived);
        Ok((totals.parts, counters))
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
