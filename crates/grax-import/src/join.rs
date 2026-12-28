//! The ids of the files joined with the ids of the nodes. The nodes and one end of the
//! relationships come sorted by id; what an end resolves to is kept by ranges of edge ids.
//!
//! One join reads one range of keys and holds one node key at a time, so its memory does not
//! grow with the relationships of a node, nor with the rows of one id.

#[cfg(test)]
mod tests;

use crate::error::Reason;
use crate::load::{LoadError, SinkError};
use crate::lowest::Lowest;
use crate::places::{Places, Role};
use crate::{Error, SpaceId, Spaces};

/// The edge ids whose ends are kept together.
pub(crate) const EDGE_RANGE: u64 = 1 << 22;

/// A resolved end: the edge's place in its range, and the node.
pub(crate) const ENTRY_BYTES: usize = 12;

/// A key and its payload, lent until the next is asked for.
pub(crate) type Record<'a> = (&'a [u8], &'a [u8]);

/// Records in the order of their keys, and of their payloads where keys are equal.
pub(crate) trait Records {
    fn next(&mut self) -> Result<Option<Record<'_>>, SinkError>;
}

/// The key a node and an end that names it are sorted by.
pub(crate) fn id_key(space: SpaceId, id: &str, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(&space.0.to_be_bytes());
    key.extend_from_slice(id.as_bytes());
}

/// The payload of a node, its id, and of an end, the id of its edge.
pub(crate) fn id_payload(id: u64) -> [u8; 8] {
    id.to_be_bytes()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Side {
    Start,
    End,
}

/// Where the resolved ends go, by side and range of edge ids. Each thread has its own; a chunk
/// is whole entries and stays in one piece.
pub(crate) trait EndsOut {
    fn append(&mut self, side: Side, range: u64, chunk: &[u8]) -> Result<(), SinkError>;
    /// An end that no node has, where those are left out; `key` is its [`id_key`].
    fn missing(&mut self, edge: u64, side: Side, key: &[u8]) -> Result<(), SinkError>;
}

/// The resolved ends of all threads.
pub(crate) trait EndsIn: Sync {
    /// Every chunk of the range, in no order.
    fn read(
        &self,
        side: Side,
        range: u64,
        chunk: &mut dyn FnMut(&[u8]) -> Result<(), SinkError>,
    ) -> Result<(), SinkError>;

    /// The rows of the relationships that are left out, rising: an end of theirs may be
    /// missing.
    fn left_out(&self) -> &[u64] {
        &[]
    }
}

/// The bytes that say which side and range a chunk is of.
pub(crate) const CHUNK_KEY: usize = 5;

/// The largest chunk: the whole entries that fit a record of a sorted run beside its key.
pub(crate) const MAX_CHUNK: usize = (u16::MAX as usize - CHUNK_KEY) / ENTRY_BYTES * ENTRY_BYTES;

/// Smaller chunks would cost more in records and writes than they are worth.
const MIN_CHUNK: usize = 340 * ENTRY_BYTES;

/// How the resolved ends are cut.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cut {
    /// The edges of the import; their ids are the numbers below it.
    pub(crate) edges: u64,
    pub(crate) edge_range: u64,
    /// What is buffered of one range before it is appended.
    pub(crate) buffer_bytes: usize,
}

impl Cut {
    /// The cut for `edges` edges when `joins` joins run at once and their buffers may take
    /// `bytes` together. A join holds, for each range of edge ids, a buffer and what says where
    /// it is.
    /// The least `joins` joins of `edges` edges can have their buffers in.
    pub(crate) fn least_bytes(edges: u64, edge_range: u64, joins: usize) -> u128 {
        let ranges = edges.div_ceil(edge_range.max(1)).max(1);
        let each = (MIN_CHUNK + size_of::<Vec<u8>>()) as u128;
        u128::from(ranges) * joins.max(1) as u128 * each
    }

    pub(crate) fn plan(
        edges: u64,
        edge_range: u64,
        joins: usize,
        bytes: usize,
    ) -> Result<Self, LoadError> {
        // A place in its range has four bytes.
        if edge_range == 0 || edge_range > 1 << 32 {
            return Err(damaged("a range of edge ids is from 1 to 2^32 wide"));
        }
        let ranges = edges.div_ceil(edge_range).max(1);
        let buffers = u128::from(ranges) * joins.max(1) as u128;
        let held = size_of::<Vec<u8>>();
        let each = (bytes as u128 / buffers).saturating_sub(held as u128);
        let each = each.min(MAX_CHUNK as u128) as usize;
        if each < MIN_CHUNK {
            let needed = Self::least_bytes(edges, edge_range, joins);
            let what = format!("the joins need {needed} bytes of memory and have {bytes}");
            return Err(LoadError::Sink(what.into()));
        }
        Ok(Self {
            edges,
            edge_range,
            buffer_bytes: each - each % ENTRY_BYTES,
        })
    }
}

struct Id {
    space: u32,
    text: Box<str>,
}

struct Duplicate {
    id: Id,
    /// The node that had the id first.
    first: u64,
}

/// What the joins refuse. Each join, on its own thread, fills one; they are merged.
pub(crate) struct Findings {
    /// By the node that repeats an id.
    duplicates: Lowest<u64, Duplicate>,
    /// By edge and end, so in the order of the files.
    missing: Lowest<(u64, Side), Id>,
    /// Ends without a node go to the sort of the ends, to be left out, and not here.
    list_missing: bool,
}

/// The refusals of an import's ids: the first in the files, and how many there are.
#[derive(Debug)]
pub(crate) struct Refusals {
    pub(crate) first: Vec<Error>,
    pub(crate) total: u64,
}

impl Findings {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            duplicates: Lowest::new(limit),
            missing: Lowest::new(limit),
            list_missing: false,
        }
    }

    pub(crate) fn listing_missing(mut self, list: bool) -> Self {
        self.list_missing = list;
        self
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.duplicates.merge(other.duplicates);
        self.missing.merge(other.missing);
    }

    /// `None` when nothing is refused. While an id is given twice, only that is reported:
    /// which node an end means is not known.
    pub(crate) fn refusals(
        self,
        nodes: &Places,
        edges: &Places,
        spaces: &Spaces,
    ) -> Option<Refusals> {
        let name = |space| spaces.name(SpaceId(space)).map(Box::from);
        let (total, first) = if self.duplicates.total() > 0 {
            let refuse = |(node, found): (u64, Duplicate)| {
                let reason = Reason::DuplicateId {
                    space: name(found.id.space),
                    id: found.id.text,
                    first: nodes.place(found.first)?,
                };
                nodes.refuse(node, Role::Id, reason)
            };
            (
                self.duplicates.total(),
                self.duplicates.into_kept().filter_map(refuse).collect(),
            )
        } else {
            let refuse = |((edge, side), id): ((u64, Side), Id)| {
                let reason = Reason::MissingNode {
                    space: name(id.space),
                    id: id.text,
                };
                let role = match side {
                    Side::Start => Role::Start,
                    Side::End => Role::End,
                };
                edges.refuse(edge, role, reason)
            };
            (
                self.missing.total(),
                self.missing.into_kept().filter_map(refuse).collect(),
            )
        };
        (total > 0).then_some(Refusals { first, total })
    }
}

/// Joins a range of keys: `nodes` and the ends of one side in that range. The nodes are read
/// to their end also when no end is left. An id given twice is counted by the join of the
/// starts, so once.
pub(crate) fn join(
    nodes: &mut dyn Records,
    ends: &mut dyn Records,
    side: Side,
    cut: Cut,
    files: &mut dyn EndsOut,
    findings: &mut Findings,
) -> Result<(), LoadError> {
    let list_missing = findings.list_missing;
    let mut node = Node {
        records: nodes,
        key: Vec::new(),
        id: 0,
        live: false,
        duplicates: (side == Side::Start).then_some(&mut findings.duplicates),
    };
    node.advance()?;
    let mut out = Buffers::new(side, cut, files)?;
    while let Some((key, payload)) = ends.next().map_err(LoadError::Sink)? {
        let edge = id_of(payload)?;
        if edge >= cut.edges {
            return Err(damaged("an edge id out of range"));
        }
        while node.live && node.key.as_slice() < key {
            node.advance()?;
        }
        if node.live && node.key == key {
            out.push(edge, node.id)?;
        } else if list_missing {
            let listed = out.files.missing(edge, side, key);
            listed.map_err(LoadError::Sink)?;
        } else {
            let id = parts(key)?;
            findings.missing.add((edge, side), || id.owned());
        }
    }
    while node.live {
        node.advance()?;
    }
    out.finish()
}

/// The node the join stands at.
struct Node<'a> {
    records: &'a mut dyn Records,
    key: Vec<u8>,
    id: u64,
    live: bool,
    duplicates: Option<&'a mut Lowest<u64, Duplicate>>,
}

impl Node<'_> {
    /// Goes to the next key; the further nodes of the one left behind are its duplicates.
    fn advance(&mut self) -> Result<(), LoadError> {
        while let Some((key, payload)) = self.records.next().map_err(LoadError::Sink)? {
            let id = id_of(payload)?;
            if self.live && self.key == key {
                if let Some(duplicates) = &mut self.duplicates {
                    let found = parts(key)?;
                    let first = self.id;
                    duplicates.add(id, || Duplicate {
                        id: found.owned(),
                        first,
                    });
                }
                continue;
            }
            self.key.clear();
            self.key.extend_from_slice(key);
            self.id = id;
            self.live = true;
            return Ok(());
        }
        self.live = false;
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Parts<'a> {
    space: u32,
    text: &'a str,
}

impl Parts<'_> {
    fn owned(self) -> Id {
        Id {
            space: self.space,
            text: self.text.into(),
        }
    }
}

fn parts(key: &[u8]) -> Result<Parts<'_>, LoadError> {
    let parts = key.split_first_chunk().and_then(|(space, text)| {
        Some(Parts {
            space: u32::from_be_bytes(*space),
            text: std::str::from_utf8(text).ok()?,
        })
    });
    parts.ok_or_else(|| damaged("a sorted id is not one that was written"))
}

fn id_of(payload: &[u8]) -> Result<u64, LoadError> {
    let id = payload.try_into().map(u64::from_be_bytes);
    id.map_err(|_| damaged("a sorted record has no id"))
}

fn damaged(what: &'static str) -> LoadError {
    LoadError::Sink(what.into())
}

/// The entries of one side on their way to the files.
struct Buffers<'a> {
    side: Side,
    cut: Cut,
    files: &'a mut dyn EndsOut,
    /// One for each range; empty until the range has an entry.
    ranges: Vec<Vec<u8>>,
}

impl<'a> Buffers<'a> {
    fn new(side: Side, cut: Cut, files: &'a mut dyn EndsOut) -> Result<Self, LoadError> {
        let count = usize::try_from(cut.edges.div_ceil(cut.edge_range));
        let count = count.map_err(|_| damaged("too many ranges of edge ids"))?;
        Ok(Self {
            side,
            cut,
            files,
            ranges: std::iter::repeat_with(Vec::new).take(count).collect(),
        })
    }

    /// `edge` is below the number of edges.
    fn push(&mut self, edge: u64, node: u64) -> Result<(), LoadError> {
        let range = edge / self.cut.edge_range;
        let buffer = &mut self.ranges[range as usize];
        // All at once, so that it never takes more than was planned.
        buffer.reserve_exact(self.cut.buffer_bytes.saturating_sub(buffer.len()));
        // Below the width of a range, so within 32 bits.
        let offset = (edge % self.cut.edge_range) as u32;
        buffer.extend_from_slice(&offset.to_le_bytes());
        buffer.extend_from_slice(&node.to_le_bytes());
        if buffer.len() + ENTRY_BYTES > self.cut.buffer_bytes {
            let appended = self.files.append(self.side, range, buffer);
            appended.map_err(LoadError::Sink)?;
            buffer.clear();
        }
        Ok(())
    }

    fn finish(self) -> Result<(), LoadError> {
        for (range, buffer) in (0..).zip(&self.ranges) {
            if !buffer.is_empty() {
                let appended = self.files.append(self.side, range, buffer);
                appended.map_err(LoadError::Sink)?;
            }
        }
        Ok(())
    }
}

/// The nodes at one side of the edges of `range`, by their place in it, from what the joins
/// kept. Refused unless every edge of the import that falls in it came once, with one of the
/// `nodes`.
pub(crate) fn resolved(
    files: &dyn EndsIn,
    side: Side,
    range: u64,
    cut: Cut,
    nodes: u64,
) -> Result<Vec<u64>, LoadError> {
    const NONE: u64 = u64::MAX;
    let start = range.saturating_mul(cut.edge_range);
    let count = cut.edges.saturating_sub(start).min(cut.edge_range);
    let mut ends = vec![NONE; count as usize];
    let mut left = count;
    let left_out = files.left_out();
    let mut take = |chunk: &[u8]| -> Result<(), SinkError> {
        let (entries, rest) = chunk.as_chunks::<ENTRY_BYTES>();
        if !rest.is_empty() {
            return Err("a resolved end is cut short".into());
        }
        for entry in entries {
            let [a, b, c, d, node @ ..] = *entry;
            let at = u32::from_le_bytes([a, b, c, d]) as usize;
            let node = u64::from_le_bytes(node);
            let end = ends.get_mut(at).filter(|end| **end == NONE);
            let end = end.ok_or("a resolved end twice, or of no edge")?;
            if node >= nodes {
                return Err("a resolved end at no node".into());
            }
            *end = node;
            left -= 1;
        }
        Ok(())
    };
    files
        .read(side, range, &mut take)
        .map_err(LoadError::Sink)?;
    let from = left_out.partition_point(|&row| row < start);
    for &row in &left_out[from..] {
        let at = usize::try_from(row - start).ok();
        let Some(end) = at.and_then(|at| ends.get(at)) else {
            break;
        };
        left -= u64::from(*end == NONE);
    }
    if left > 0 {
        return Err(damaged("an edge has no resolved end"));
    }
    Ok(ends)
}
