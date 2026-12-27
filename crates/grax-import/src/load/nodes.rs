//! The node files: ids by place in the files, records written, and what the joins and indexes
//! need handed to a sink.

use std::collections::HashMap;
use std::io::Read;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use grax_core::{DatabaseId, LabelId, NodeId, PropKeyId, PropMap, ResultCell, Value};
use grax_storage::{BulkLoad, BulkRows, RowsHandle, Stretch};
use grax_wire::{
    convert_value, EntityNameResolver, WireCell, WireError, WireNode, MAX_VALUE_BYTES,
};

use super::flow::{Flow, InFlight, Job};
use super::names::MAX_NAME_BYTES;
use super::{LoadError, Names, SinkError};
use crate::places::Places;
use crate::{Error, Parser, Piece, Reason, Row, Source, SpaceId};

/// The largest node, as stored and as an answer carries it.
const MAX_NODE_BYTES: usize = 1 << 20;

/// Takes what a thread finds beside the node records. Each thread has its own.
pub trait NodeSink: Send + 'static {
    /// A node that has an id in the files.
    fn id(&mut self, space: SpaceId, id: &str, node: NodeId) -> Result<(), SinkError>;
    /// A label of a node, once for each.
    fn label(&mut self, label: LabelId, node: NodeId) -> Result<(), SinkError>;
}

/// How much runs at once.
pub struct Work<S> {
    /// The pieces in flight, which bounds the memory. Not zero.
    pub pieces: usize,
    /// One for each thread; not empty.
    pub sinks: Vec<S>,
}

/// What the node files gave.
pub struct Nodes<S> {
    /// In the order of the node ids.
    pub stretches: Vec<Stretch>,
    pub labels: Names,
    pub prop_keys: Names,
    pub sinks: Vec<S>,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the join of ids is not written yet")
    )]
    pub(crate) places: Places,
}

/// The ids of a piece's labels and property keys.
type Ids = (Vec<LabelId>, Vec<PropKeyId>);

/// What the pieces settle in turn.
struct Settled {
    labels: Names,
    prop_keys: Names,
    name_room: usize,
    stretches: Vec<(u64, Stretch)>,
}

/// Reads the node files of `sources`, in that order, and writes their records into `load`.
pub fn load_nodes<R: Read, S: NodeSink>(
    load: &BulkLoad,
    sources: Vec<Source<R>>,
    work: Work<S>,
) -> Result<Nodes<S>, LoadError> {
    load_within(load, sources, work, MAX_NAME_BYTES)
}

pub(super) fn load_within<R: Read, S: NodeSink>(
    load: &BulkLoad,
    sources: Vec<Source<R>>,
    work: Work<S>,
    name_room: usize,
) -> Result<Nodes<S>, LoadError> {
    if work.pieces == 0 || work.sinks.is_empty() {
        let none = "an import needs a piece and a thread";
        return Err(grax_storage::StorageError::InvalidArgument { reason: none }.into());
    }
    let flow = Arc::new(Flow::new(
        work.pieces,
        Settled {
            labels: Names::default(),
            prop_keys: Names::default(),
            name_room,
            stretches: Vec::new(),
        },
    ));
    // All handles first: nothing may fail between the first thread and the last join.
    let handles: Result<Vec<_>, _> = work.sinks.iter().map(|_| load.rows_handle()).collect();
    let mut threads = Vec::with_capacity(work.sinks.len());
    let mut unstarted = None;
    let closer = flow.closer();
    for (sink, rows) in work.sinks.into_iter().zip(handles?) {
        let flow = Arc::clone(&flow);
        let spawned = std::thread::Builder::new()
            .name("grax-import-worker".to_owned())
            .spawn(move || run(&flow, rows, sink));
        match spawned {
            Ok(thread) => threads.push(thread),
            Err(error) => {
                unstarted = Some(error);
                break;
            }
        }
    }
    let places = match unstarted {
        Some(_) => Places::default(),
        None => cut(&flow, sources),
    };
    drop(closer);
    let mut sinks = Vec::with_capacity(threads.len());
    let mut panicked = false;
    for thread in threads {
        match thread.join() {
            Ok(sink) => sinks.push(sink),
            Err(_) => panicked = true,
        }
    }
    if let Some(error) = unstarted {
        return Err(LoadError::Thread(error));
    }
    let flow = Arc::into_inner(flow).ok_or(LoadError::Panicked)?;
    let mut settled = flow.finish()?;
    if panicked {
        return Err(LoadError::Panicked);
    }
    settled
        .stretches
        .sort_unstable_by_key(|(number, _)| *number);
    Ok(Nodes {
        stretches: settled.stretches.into_iter().map(|(_, s)| s).collect(),
        labels: settled.labels,
        prop_keys: settled.prop_keys,
        sinks,
        places,
    })
}

/// Cuts the groups one after another and gives each piece its ids.
fn cut<R: Read>(flow: &Flow<Settled>, sources: Vec<Source<R>>) -> Places {
    let mut places = Places::default();
    let mut number = 0;
    for (group, mut source) in sources.into_iter().enumerate() {
        let header = Arc::clone(source.header());
        loop {
            let Some(mut piece) = flow.free_piece() else {
                return places;
            };
            match source.next_piece(&mut piece) {
                Ok(true) => {
                    let first_id = places.take(group, &header, &piece);
                    let header = Arc::clone(&header);
                    flow.send(Job {
                        number,
                        first_id,
                        header,
                        options: source.options(),
                        piece,
                    });
                    number += 1;
                }
                Ok(false) => {
                    flow.give_back(piece);
                    break;
                }
                Err(error) => {
                    flow.fail(number, error.into());
                    return places;
                }
            }
        }
    }
    places
}

/// A thread: piece after piece until none is left.
fn run<S: NodeSink>(flow: &Flow<Settled>, rows: RowsHandle, mut sink: S) -> S {
    let mut parser = Parser::default();
    let mut parsed = Parsed::default();
    while let Some(job) = flow.next_job() {
        let _in_flight = InFlight::new(flow, job.number);
        let done = parsed
            .read(&mut parser, &job)
            .and_then(|()| parsed.write(flow, rows.rows(), &job, &mut sink));
        if let Err(error) = done {
            flow.fail(job.number, error);
        }
        flow.give_back(job.piece);
    }
    // Otherwise the load is left as one that can only be given up.
    if !flow.failed() {
        rows.finish();
    }
    sink
}

struct NodeData {
    line: u64,
    /// The id's space, and where its text is.
    id: Option<(SpaceId, Range<usize>)>,
    labels: Range<usize>,
    props: Range<usize>,
}

/// The rows of one piece, with names still those of the piece.
#[derive(Default)]
struct Parsed {
    ids: String,
    rows: Vec<NodeData>,
    /// Of each row, its labels as places in `label_names`, each once.
    labels: Vec<usize>,
    /// Of each row, its values by the header's property number.
    props: Vec<(usize, Value)>,
    /// The labels of the piece in the order of first use, each with the line of it.
    label_names: Vec<(String, u64)>,
    label_places: HashMap<String, usize>,
    /// The header's properties that the piece stores, in the order of first use.
    used: Vec<(usize, u64)>,
    seen: Vec<bool>,
}

impl Parsed {
    fn read(&mut self, parser: &mut Parser, job: &Job) -> Result<(), LoadError> {
        self.ids.clear();
        self.rows.clear();
        self.labels.clear();
        self.props.clear();
        self.label_names.clear();
        self.label_places.clear();
        self.used.clear();
        self.seen.clear();
        self.seen.resize(job.header.properties().len(), false);
        let mut rows = parser.rows(&job.header, job.options, &job.piece);
        let mut at = 0;
        while let Some(row) = rows.next() {
            let Row::Node(node) = row? else {
                let reason = Reason::WrongKind("relationships".to_owned());
                return Err(refusal(&job.piece, 1, reason));
            };
            let line = node.line;
            let id = node.id.map(|(space, id)| {
                let start = self.ids.len();
                self.ids.push_str(id);
                (space, start..self.ids.len())
            });
            let first_label = self.labels.len();
            for label in node.labels() {
                let place = match self.label_places.get(label) {
                    Some(&place) => place,
                    None => {
                        let place = self.label_names.len();
                        self.label_names.push((label.to_owned(), line));
                        self.label_places.insert(label.to_owned(), place);
                        place
                    }
                };
                if !self.labels[first_label..].contains(&place) {
                    self.labels.push(place);
                }
            }
            let first_prop = self.props.len();
            for (property, value) in node.properties.drain(..) {
                if !std::mem::replace(&mut self.seen[property], true) {
                    self.used.push((property, line));
                }
                self.props.push((property, value));
            }
            let row = NodeData {
                line,
                id,
                labels: first_label..self.labels.len(),
                props: first_prop..self.props.len(),
            };
            if self.answer_too_large(job, &row, job.first_id + at) {
                return Err(refusal(&job.piece, line, Reason::NodeTooLarge));
            }
            self.rows.push(row);
            at += 1;
        }
        Ok(())
    }

    /// Whether the node is more than one answer value may be.
    fn answer_too_large(&self, job: &Job, row: &NodeData, id: u64) -> bool {
        let names = job.header.properties();
        let labels = &self.labels[row.labels.clone()];
        let props = &self.props[row.props.clone()];
        // Almost every node is far below; only one that may not be is measured.
        let label_bytes = labels.iter().map(|&l| 6 * self.label_names[l].0.len() + 3);
        let prop_bytes = props
            .iter()
            .map(|(p, value)| 6 * names[*p].len() + 4 + at_most(value));
        if 256 + label_bytes.sum::<usize>() + prop_bytes.sum::<usize>() <= MAX_VALUE_BYTES {
            return false;
        }
        let cell = WireCell::Node(WireNode {
            // Every id of a database is written equally long.
            db: DatabaseId(u128::MAX),
            id: NodeId(id),
            labels: labels
                .iter()
                .map(|&l| self.label_names[l].0.clone())
                .collect(),
            props: props
                .iter()
                .filter_map(|(p, value)| {
                    let value = ResultCell::Value(value.clone());
                    let cell = convert_value(&value, &NoNames).ok()?;
                    Some((names[*p].clone(), cell))
                })
                .collect(),
        });
        cell.validate_response_size(MAX_VALUE_BYTES).is_err()
    }

    /// Gives the piece's names their ids, row by row, so that where the room for names ends
    /// does not depend on the pieces. Returns the label ids by place and the property key ids by
    /// the header's numbers, or the line that did not fit.
    fn settle(&self, job: &Job, settled: &mut Settled) -> Result<Ids, (u64, Reason)> {
        let header = job.header.properties();
        let room = &mut settled.name_room;
        let mut labels = Vec::with_capacity(self.label_names.len());
        let mut keys = vec![PropKeyId(0); header.len()];
        let mut used = self.used.iter().peekable();
        let mut new_labels = self.label_names.iter().peekable();
        loop {
            let label_line = new_labels.peek().map(|(_, line)| *line);
            let key_line = used.peek().map(|(_, line)| *line);
            let label_next = match (label_line, key_line) {
                (None, None) => return Ok((labels, keys)),
                (label, key) => label.is_some_and(|label| key.is_none_or(|key| label <= key)),
            };
            if label_next {
                if let Some((name, line)) = new_labels.next() {
                    let id = settled.labels.id(name, room);
                    labels.push(LabelId(id.map_err(|reason| (*line, reason))?));
                }
            } else if let Some(&(property, line)) = used.next() {
                let id = settled.prop_keys.id(&header[property], room);
                keys[property] = PropKeyId(id.map_err(|reason| (line, reason))?);
            }
        }
    }

    /// Settles the piece's names in its turn, then writes its table.
    fn write<S: NodeSink>(
        &mut self,
        flow: &Flow<Settled>,
        rows: BulkRows<'_>,
        job: &Job,
        sink: &mut S,
    ) -> Result<(), LoadError> {
        let settled = flow.in_turn(job.number, |settled| self.settle(job, settled));
        // An earlier piece failed: this one is given up.
        let Some(settled) = settled else {
            return Ok(());
        };
        let (label_ids, keys) =
            settled.map_err(|(line, reason)| refusal(&job.piece, line, reason))?;

        let mut writer = rows.nodes(job.first_id)?;
        let mut props = self.props.drain(..);
        let mut labels = Vec::new();
        for (id, row) in (job.first_id..).zip(&self.rows) {
            labels.clear();
            labels.extend(
                self.labels[row.labels.clone()]
                    .iter()
                    .map(|&l| label_ids[l]),
            );
            let values: PropMap = props
                .by_ref()
                .take(row.props.len())
                .map(|(property, value)| (keys[property], value))
                .collect();
            let stored = writer.push(&labels, values, &[], |_| Ok(()))?;
            if writer.record_bytes() > MAX_NODE_BYTES {
                return Err(refusal(&job.piece, row.line, Reason::NodeTooLarge));
            }
            if let Some((space, text)) = &row.id {
                let text = &self.ids[text.clone()];
                sink.id(*space, text, NodeId(id)).map_err(LoadError::Sink)?;
            }
            for label in stored {
                sink.label(label, NodeId(id)).map_err(LoadError::Sink)?;
            }
        }
        drop(props);
        let stretch = writer.finish()?;
        flow.keep(|settled| settled.stretches.push((job.number, stretch)));
        Ok(())
    }
}

/// The refusal of the row at `line` of `piece`.
fn refusal(piece: &Piece, line: u64, reason: Reason) -> LoadError {
    LoadError::from(Error {
        file: piece
            .path()
            .map_or_else(|| Path::new("").into(), Arc::clone),
        file_index: piece.file_index(),
        line,
        column: None,
        reason,
    })
}

/// No less than the bytes of `value` in an answer: a byte of text takes six at most.
fn at_most(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) => 8,
        Value::Int(_) | Value::Float(_) => 64,
        Value::Str(text) => 6 * text.len() + 2,
        Value::Bytes(bytes) => 2 * bytes.len() + 64,
        Value::List(items) => 2 + items.iter().map(|item| at_most(item) + 1).sum::<usize>(),
        Value::Map(map) => {
            let entry = |(key, item): (&String, &Value)| 6 * key.len() + 4 + at_most(item);
            64 + map.iter().map(entry).sum::<usize>()
        }
    }
}

/// A plain value names nothing.
struct NoNames;

impl EntityNameResolver for NoNames {
    fn label(&self, _: LabelId) -> Result<&str, WireError> {
        Err(WireError::InvalidEntity)
    }

    fn reltype(&self, _: grax_core::RelTypeId) -> Result<&str, WireError> {
        Err(WireError::InvalidEntity)
    }

    fn propkey(&self, _: PropKeyId) -> Result<&str, WireError> {
        Err(WireError::InvalidEntity)
    }
}
