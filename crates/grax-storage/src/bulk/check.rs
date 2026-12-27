//! What the families of a loaded database must agree on, checked from the rows as they are read
//! back. Each agreement is a keyed sum over both sides, added on one and taken off the other, so
//! the memory used grows with the number of parts and reading threads, not with the graph. Sums that come to nothing show that the two sides
//! hold the same rows only with high probability, and nothing about whether those rows are right.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash, Hasher};

use grax_core::DatabaseId;

use super::BulkCounters;
use crate::kv::{
    codec::{Codec, DecodedValue},
    family::CfId,
    lifecycle::{DatabaseLifecycle, SelectedDatabaseLifecycle},
};
use crate::record::{probe_edge, probe_node, PropFacts};
use crate::tables::{self as t, k_degree, k_label, k_node_ty, k_out, k_pair};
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
}

const SUMS: [&str; 11] = [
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
];

/// More rows than `meta` of a loaded database can hold.
const META_ROWS: usize = 32;

/// What one reader has seen.
pub(super) struct Tally {
    rows: [u64; CfId::ALL.len()],
    sums: [u128; SUMS.len()],
    meta: Vec<(Vec<u8>, Vec<u8>)>,
    /// What was wrong with a row by itself.
    bad: Option<&'static str>,
}

impl Default for Tally {
    fn default() -> Self {
        Self {
            rows: [0; CfId::ALL.len()],
            sums: [0; SUMS.len()],
            meta: Vec::new(),
            bad: None,
        }
    }
}

pub(super) struct Check {
    keys: [RandomState; 2],
    counters: BulkCounters,
    uuid: DatabaseId,
}

impl Check {
    pub(super) fn new(counters: BulkCounters, uuid: DatabaseId) -> Self {
        Self {
            keys: [RandomState::new(), RandomState::new()],
            counters,
            uuid,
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
                let props = probe_node(value, |label| {
                    ascending &= previous.is_none_or(|previous| previous < label.get());
                    previous = Some(label.get());
                    known &= u64::from(label.get()) < counters.next_label;
                    add(tally, Sum::LabelIndex, &k_label(label.get(), id), &[]);
                    add(tally, Sum::LabelCounts, &label.get().to_be_bytes(), &[]);
                })
                .map_err(|_| "a node record")?;
                if !ascending {
                    return Err("a node record");
                }
                if id >= counters.node_count || !known || !self.sound(props)? {
                    return Err("a node outside the totals");
                }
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
            // A count row stands for that many of what it counts, and is never zero.
            CfId::Degree | CfId::StatLabelCount | CfId::StatReltypeCount | CfId::SelfLoopDegree => {
                let count = number(family.descriptor().value, value)?;
                if count == 0 {
                    return Err("a count of zero");
                }
                let sum = match family {
                    CfId::Degree => Sum::Degrees,
                    CfId::StatLabelCount => Sum::LabelCounts,
                    CfId::StatReltypeCount => Sum::ReltypeCounts,
                    _ => Sum::SelfLoops,
                };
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
            | CfId::PropIndex
            | CfId::IndexNextGeneration
            | CfId::StatIndexEntryCount
            | CfId::StatIndexDistinctCount
            | CfId::IndexJobs
            | CfId::StatIndexValueCount => return Err("an index row"),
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
            (0, [c.next_index, c.next_index_job]),
        ];
        if totals.iter().any(|&(seen, both)| both != [seen; 2]) {
            return disagree("the totals");
        }
        if let Some(at) = all.sums.iter().position(|&sum| sum != 0) {
            return disagree(SUMS[at]);
        }
        if all.meta != self.expected_meta() {
            return disagree("meta");
        }
        Ok(())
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
