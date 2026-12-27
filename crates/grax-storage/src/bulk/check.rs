//! What the families of a loaded database must agree on, checked from the rows as they are read
//! back. Each agreement is a keyed sum over both sides, added on one and taken off the other, so
//! the memory used grows with the number of parts and reading threads, not with the graph. Sums that come to nothing show that the two sides
//! hold the same rows only with high probability, and nothing about whether those rows are right.

use std::collections::hash_map::RandomState;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hash, Hasher};

use grax_core::{DatabaseId, LabelId, PropKeyId};

use super::BulkCounters;
use crate::kv::{
    codec::{Codec, DecodedValue},
    family::CfId,
    lifecycle::{DatabaseLifecycle, SelectedDatabaseLifecycle},
};
use crate::order_key;
use crate::prop_index::{
    CatalogRow, Generation, IndexId, IndexJobId, IndexState, JobKind, JobRecord, JobStatus,
};
use crate::record::{encode, node_record_picked, probe_edge, probe_node, PropFacts};
use crate::tables::{
    self as t, k_degree, k_gen, k_index_def, k_label, k_node_ty, k_out, k_pair, k_prop_index,
};
use crate::StorageError;

/// The agreements; each has its sum.
#[derive(Clone, Copy)]
enum Sum {
    LabelNames,
    ReltypeNames,
    PropkeyNames,
    LabelIndex,
    LabelCounts,
    Out,
    In,
    Pairs,
    ReltypeCounts,
    Degrees,
    SelfLoops,
    IndexEntries,
    ValueCounts,
    EntryCounts,
    DistinctCounts,
}

const SUMS: [&str; 15] = [
    "label names",
    "relationship type names",
    "property key names",
    "label index",
    "label counts",
    "outgoing adjacency",
    "incoming adjacency",
    "pairs",
    "relationship type counts",
    "degrees",
    "self-loop counts",
    "index entries",
    "value counts",
    "index entry counts",
    "distinct value counts",
];

/// More rows than `meta` of a loaded database can hold.
const META_ROWS: usize = 32;

/// A row of the index catalog: its family, key and value.
type CatalogRows = (usize, Vec<u8>, Vec<u8>);

/// What one reader has seen.
pub(super) struct Tally {
    rows: [u64; CfId::ALL.len()],
    sums: [u128; SUMS.len()],
    meta: Vec<(Vec<u8>, Vec<u8>)>,
    /// The rows that say which indexes there are.
    catalog: Vec<CatalogRows>,
    /// The indexes whose label the node being read has.
    applying: Vec<u32>,
    /// The highest node of each indexed label.
    highest: BTreeMap<u32, u64>,
    /// What was wrong with a row by itself.
    bad: Option<&'static str>,
}

impl Default for Tally {
    fn default() -> Self {
        Self {
            rows: [0; CfId::ALL.len()],
            sums: [0; SUMS.len()],
            meta: Vec::new(),
            catalog: Vec::new(),
            applying: Vec::new(),
            highest: BTreeMap::new(),
            bad: None,
        }
    }
}

pub(super) struct Check {
    keys: [RandomState; 2],
    counters: BulkCounters,
    uuid: DatabaseId,
    indexes: Vec<(LabelId, PropKeyId)>,
}

impl Check {
    pub(super) fn new(
        counters: BulkCounters,
        uuid: DatabaseId,
        indexes: Vec<(LabelId, PropKeyId)>,
    ) -> Self {
        Self {
            keys: [RandomState::new(), RandomState::new()],
            counters,
            uuid,
            indexes,
        }
    }

    pub(super) fn row(&self, family: CfId, tally: &mut Tally, key: &[u8], value: &[u8]) {
        tally.rows[family as usize] += 1;
        if let Err(what) = self.read(family, tally, key, value) {
            tally.bad.get_or_insert(what);
        }
    }

    fn hash(&self, key: &[u8], value: &[u8]) -> u128 {
        let [high, low] = self.keys.each_ref().map(|state| {
            let mut hasher = state.build_hasher();
            key.hash(&mut hasher);
            value.hash(&mut hasher);
            hasher.finish()
        });
        u128::from(high) << 64 | u128::from(low)
    }

    fn read(
        &self,
        family: CfId,
        tally: &mut Tally,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), &'static str> {
        let add = |tally: &mut Tally, sum: Sum, key: &[u8], value: &[u8]| {
            let at = &mut tally.sums[sum as usize];
            *at = at.wrapping_add(self.hash(key, value));
        };
        let take = |tally: &mut Tally, sum: Sum, times: u64, key: &[u8], value: &[u8]| {
            let at = &mut tally.sums[sum as usize];
            *at = at.wrapping_sub(self.hash(key, value).wrapping_mul(times.into()));
        };
        match family {
            CfId::Meta => {
                if tally.meta.len() == META_ROWS {
                    return Err("meta holds too many rows");
                }
                tally.meta.push((key.to_vec(), value.to_vec()));
            }
            CfId::Nodes => {
                let id = number(family.descriptor().key, key)?;
                let counters = &self.counters;
                let (mut previous, mut ascending, mut known) = (None, true, true);
                let mut applying = std::mem::take(&mut tally.applying);
                applying.clear();
                let props = probe_node(value, |label| {
                    ascending &= previous.is_none_or(|previous| previous < label.get());
                    previous = Some(label.get());
                    known &= u64::from(label.get()) < counters.next_label;
                    add(tally, Sum::LabelIndex, &k_label(label.get(), id), &[]);
                    add(tally, Sum::LabelCounts, &label.get().to_be_bytes(), &[]);
                    let indexes = (0u32..).zip(&self.indexes);
                    let of_label = indexes.filter(|(_, index)| index.0 == label);
                    applying.extend(of_label.map(|(number, _)| number));
                })
                .map_err(|_| "a node record")?;
                if !ascending {
                    return Err("a node record");
                }
                if id >= counters.node_count || !known || !self.sound(props)? {
                    return Err("a node outside the totals");
                }
                self.indexed(tally, id, &applying, value)?;
                tally.applying = applying;
            }
            CfId::Edges => {
                let id = number(family.descriptor().key, key)?;
                let (src, dst, ty, props) = probe_edge(value).map_err(|_| "an edge record")?;
                let counters = &self.counters;
                let (src, dst, ty) = (src.get(), dst.get(), ty.get());
                let known = self.sound(props)?;
                if id >= counters.edge_count
                    || src.max(dst) >= counters.node_count
                    || u64::from(ty) >= counters.next_reltype
                    || !known
                {
                    return Err("an edge outside the totals");
                }
                add(tally, Sum::Out, &k_out(src, ty, id), &dst.to_be_bytes());
                add(tally, Sum::In, &k_out(dst, ty, id), &src.to_be_bytes());
                add(tally, Sum::Pairs, &k_pair(src, dst, ty, id), &[]);
                add(tally, Sum::ReltypeCounts, &ty.to_be_bytes(), &[]);
                if src == dst {
                    add(tally, Sum::SelfLoops, &k_node_ty(src, ty), &[]);
                }
            }
            // A name row and its reverse are one row with the sides swapped.
            CfId::LabelFwd => {
                name(family.descriptor().key, key)?;
                self.known(family, value, self.counters.next_label)?;
                add(tally, Sum::LabelNames, key, value);
            }
            CfId::ReltypeFwd => {
                name(family.descriptor().key, key)?;
                self.known(family, value, self.counters.next_reltype)?;
                add(tally, Sum::ReltypeNames, key, value);
            }
            CfId::PropkeyFwd => {
                name(family.descriptor().key, key)?;
                self.known(family, value, self.counters.next_propkey)?;
                add(tally, Sum::PropkeyNames, key, value);
            }
            CfId::LabelRev => {
                name(family.descriptor().value, value)?;
                take(tally, Sum::LabelNames, 1, value, key);
            }
            CfId::ReltypeRev => {
                name(family.descriptor().value, value)?;
                take(tally, Sum::ReltypeNames, 1, value, key);
            }
            CfId::PropkeyRev => {
                name(family.descriptor().value, value)?;
                take(tally, Sum::PropkeyNames, 1, value, key);
            }
            CfId::OutAdj | CfId::InAdj => {
                let key_of: &[u8; 20] = key.try_into().map_err(|_| "an adjacency key")?;
                let node = key_of.first_chunk().map(|node| u64::from_be_bytes(*node));
                let (ty, _) = t::split_out(key_of);
                let (sum, direction) = match family {
                    CfId::OutAdj => (Sum::Out, 0),
                    _ => (Sum::In, 1),
                };
                take(tally, sum, 1, key, value);
                let degree = k_degree(node.unwrap_or_default(), direction, ty);
                take(tally, Sum::Degrees, 1, &degree, &[]);
            }
            CfId::OutPair => take(tally, Sum::Pairs, 1, key, value),
            CfId::LabelIndex => take(tally, Sum::LabelIndex, 1, key, value),
            CfId::PropIndex => {
                let (count_key, _) = key.split_last_chunk::<8>().ok_or("an index key")?;
                let index = count_key.first_chunk::<8>().ok_or("an index key")?;
                add(tally, Sum::ValueCounts, count_key, &[]);
                add(tally, Sum::EntryCounts, index, &[]);
                take(tally, Sum::IndexEntries, 1, key, value);
            }
            // A count row stands for that many of what it counts, and is never zero.
            CfId::Degree
            | CfId::StatLabelCount
            | CfId::StatReltypeCount
            | CfId::SelfLoopDegree
            | CfId::StatIndexEntryCount
            | CfId::StatIndexDistinctCount
            | CfId::StatIndexValueCount => {
                let count = number(family.descriptor().value, value)?;
                if count == 0 {
                    return Err("a count of zero");
                }
                let sum = match family {
                    CfId::Degree => Sum::Degrees,
                    CfId::StatLabelCount => Sum::LabelCounts,
                    CfId::StatReltypeCount => Sum::ReltypeCounts,
                    CfId::SelfLoopDegree => Sum::SelfLoops,
                    CfId::StatIndexEntryCount => Sum::EntryCounts,
                    CfId::StatIndexDistinctCount => Sum::DistinctCounts,
                    _ => Sum::ValueCounts,
                };
                // A value's row is also one of the different values of its index.
                if family == CfId::StatIndexValueCount {
                    let index = key.first_chunk::<8>().ok_or("an index key")?;
                    add(tally, Sum::DistinctCounts, index, &[]);
                }
                // The counted side added one for each.
                let at = &mut tally.sums[sum as usize];
                let counted = self.hash(key, &[]).wrapping_mul(count.into());
                *at = match sum {
                    Sum::Degrees => at.wrapping_add(counted),
                    _ => at.wrapping_sub(counted),
                };
            }
            CfId::IndexByDefinition
            | CfId::IndexCatalog
            | CfId::IndexNextGeneration
            | CfId::IndexJobs => {
                // One row an index in each of the four.
                if tally.catalog.len() == 4 * self.indexes.len() {
                    return Err("more index rows than indexes");
                }
                tally
                    .catalog
                    .push((family as usize, key.to_vec(), value.to_vec()));
            }
        }
        Ok(())
    }

    /// Adds the entries a node has in the indexes of its labels, and notes it for their
    /// watermarks.
    fn indexed(
        &self,
        tally: &mut Tally,
        id: u64,
        applying: &[u32],
        record: &[u8],
    ) -> Result<(), &'static str> {
        if applying.is_empty() {
            return Ok(());
        }
        let index = |number: u32| self.indexes[number as usize];
        for &number in applying {
            let highest = tally.highest.entry(index(number).0.get()).or_default();
            *highest = id.max(*highest);
        }
        let mut refused = false;
        let wanted = |key| applying.iter().any(|&number| index(number).1 == key);
        node_record_picked(record, wanted, |key, value| {
            let Ok(value) = order_key::encode(&value) else {
                refused = true;
                return;
            };
            for &number in applying.iter().filter(|&&number| index(number).1 == key) {
                let expected = self.hash(&k_prop_index(number, 0, &value, id), &[]);
                let at = &mut tally.sums[Sum::IndexEntries as usize];
                *at = at.wrapping_add(expected);
            }
        })
        .map_err(|_| "a node record")?;
        if refused {
            return Err("a value no index holds");
        }
        Ok(())
    }

    /// Refuses a property map no write makes; false if a key is outside the totals.
    fn sound(&self, props: PropFacts) -> Result<bool, &'static str> {
        if !props.ordered || props.null {
            return Err("a record with a repeated key or a null property");
        }
        let count = self.counters.next_propkey;
        Ok(props.max_key.is_none_or(|key| u64::from(key.get()) < count))
    }

    fn known(&self, family: CfId, id: &[u8], count: u64) -> Result<(), &'static str> {
        if number(family.descriptor().value, id)? < count {
            Ok(())
        } else {
            Err("a name id outside the totals")
        }
    }

    /// Whether everything read agrees, with itself, the totals and the `meta` expected of them.
    pub(super) fn finish(&self, tallies: Vec<Tally>) -> Result<(), StorageError> {
        let mut all = Tally::default();
        for tally in tallies {
            for (into, from) in all.rows.iter_mut().zip(tally.rows) {
                *into += from;
            }
            for (into, from) in all.sums.iter_mut().zip(tally.sums) {
                *into = into.wrapping_add(from);
            }
            all.meta.extend(tally.meta);
            all.catalog.extend(tally.catalog);
            for (label, node) in tally.highest {
                let highest = all.highest.entry(label).or_default();
                *highest = node.max(*highest);
            }
            all.bad = all.bad.or(tally.bad);
        }
        let disagree = |what: &str| {
            Err(StorageError::Corrupt(format!(
                "what was loaded does not agree: {what}"
            )))
        };
        if let Some(what) = all.bad {
            return disagree(what);
        }
        let c = &self.counters;
        let rows = |family: CfId| all.rows[family as usize];
        let totals = [
            (rows(CfId::Nodes), [c.node_count, c.next_node]),
            (rows(CfId::Edges), [c.edge_count, c.next_edge]),
            (rows(CfId::Edges), [c.edge_count, c.edges_created]),
            (rows(CfId::LabelFwd), [rows(CfId::LabelRev), c.next_label]),
            (
                rows(CfId::ReltypeFwd),
                [rows(CfId::ReltypeRev), c.next_reltype],
            ),
            (
                rows(CfId::PropkeyFwd),
                [rows(CfId::PropkeyRev), c.next_propkey],
            ),
            (self.indexes.len() as u64, [c.next_index, c.next_index_job]),
        ];
        if totals.iter().any(|&(seen, both)| both != [seen; 2]) {
            return disagree("the totals");
        }
        if let Some(at) = all.sums.iter().position(|&sum| sum != 0) {
            return disagree(SUMS[at]);
        }
        let named = |&(label, prop): &(LabelId, PropKeyId)| {
            u64::from(label.get()) < c.next_label && u64::from(prop.get()) < c.next_propkey
        };
        if !self.indexes.iter().all(named) {
            return disagree("the names of the indexes");
        }
        if all.meta != self.expected_meta() {
            return disagree("meta");
        }
        all.catalog.sort();
        if all.catalog != self.expected_catalog(&all.highest)? {
            return disagree("the index catalog");
        }
        Ok(())
    }

    /// Every row that says which indexes there are, in the order of family and key.
    fn expected_catalog(
        &self,
        highest: &BTreeMap<u32, u64>,
    ) -> Result<Vec<CatalogRows>, StorageError> {
        let mut rows = Vec::new();
        for (number, &(label, prop)) in (0u32..).zip(&self.indexes) {
            let watermark = highest.get(&label.get()).copied();
            let catalog = encode(&CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark,
                job_id: Some(IndexJobId(number)),
            })?;
            let job = encode(&JobRecord {
                kind: JobKind::Create,
                index_id: IndexId(number),
                generation: Generation(0),
                label,
                prop,
                status: JobStatus::Online,
                error: None,
                progress: watermark,
            })?;
            let id = number.to_be_bytes().to_vec();
            let generation = k_gen(number, 0).to_vec();
            let definition = k_index_def(label.get(), prop.get()).to_vec();
            rows.extend([
                (
                    CfId::IndexByDefinition as usize,
                    definition,
                    generation.clone(),
                ),
                (CfId::IndexCatalog as usize, generation, catalog),
                (
                    CfId::IndexNextGeneration as usize,
                    id.clone(),
                    1u32.to_be_bytes().to_vec(),
                ),
                (CfId::IndexJobs as usize, id, job),
            ]);
        }
        rows.sort();
        Ok(rows)
    }

    /// Every row of `meta`, in key order. Listed here apart from the writing of it.
    fn expected_meta(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let c = &self.counters;
        let engine = SelectedDatabaseLifecycle::ENGINE.persisted_name();
        let number = |value: u64| value.to_be_bytes().to_vec();
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = [
            (t::M_SCHEMA_VERSION, number(t::SCHEMA_VERSION.into())),
            (t::M_UUID, self.uuid.0.to_be_bytes().to_vec()),
            (t::M_STORAGE_ENGINE, engine.as_bytes().to_vec()),
            (t::M_COMMIT_SEQ, number(1)),
            (t::M_NEXT_NODE, number(c.next_node)),
            (t::M_NEXT_EDGE, number(c.next_edge)),
            (t::M_NEXT_LABEL, number(c.next_label)),
            (t::M_NEXT_RELTYPE, number(c.next_reltype)),
            (t::M_NEXT_PROPKEY, number(c.next_propkey)),
            (t::M_NEXT_INDEX, number(c.next_index)),
            (t::M_NEXT_INDEX_JOB, number(c.next_index_job)),
            (t::M_NODE_COUNT, number(c.node_count)),
            (t::M_EDGE_COUNT, number(c.edge_count)),
            (t::M_EDGES_CREATED, number(c.edges_created)),
        ]
        .into_iter()
        .map(|(name, value)| (name.as_bytes().to_vec(), value))
        .collect();
        rows.sort();
        rows
    }
}

/// A name is text.
fn name(codec: Codec, bytes: &[u8]) -> Result<(), &'static str> {
    codec.decode(bytes).map(drop).map_err(|_| "a name")
}

/// A `u32` or `u64` read back through its codec.
fn number(codec: Codec, bytes: &[u8]) -> Result<u64, &'static str> {
    match codec.decode(bytes) {
        Ok(DecodedValue::U64(value)) => Ok(value),
        Ok(DecodedValue::U32(value)) => Ok(value.into()),
        _ => Err("a number"),
    }
}
