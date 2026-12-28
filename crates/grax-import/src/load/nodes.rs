//! The node files: ids by place in the files, records written, and what the joins and indexes
//! need handed to a sink.

use std::io::Read;
use std::ops::Range;
use std::sync::Arc;

use grax_core::{DatabaseId, LabelId, NodeId, PropMap, Value};
use grax_storage::{BulkLoad, BulkRows, RowsHandle, StorageError, Stretch};
use grax_wire::{WireCell, WireNode};

use super::flow::{Flow, Job};
use super::indexes::{self, IndexName};
use super::rows::{may_be_too_large, refusal, refusal_in, sized, wire_props, Limits, PieceNames};
use super::stage::{self, Work, Worker};
use super::{LoadError, Names, SinkError};
use crate::places::Places;
use crate::source::parsed_bytes;
use crate::{Parser, Reason, Row, Source, SpaceId, MAX_ID_BYTES};

/// Takes what a thread finds beside the node records. Each thread has its own.
pub trait NodeSink: Send + 'static {
    /// A node that has an id in the files.
    fn id(&mut self, space: SpaceId, id: &str, node: NodeId) -> Result<(), SinkError>;
    /// A label of a node, once for each.
    fn label(&mut self, label: LabelId, node: NodeId) -> Result<(), SinkError>;
    /// The key of a node's entry in one of the indexes, for an [`grax_storage::BulkRows`]
    /// index writer to take in the order of the keys.
    fn index_key(&mut self, key: &[u8]) -> Result<(), SinkError>;
}

/// What the node files gave.
pub struct Nodes<S> {
    /// In the order of the node ids.
    pub stretches: Vec<Stretch>,
    /// What the records of all nodes take, before they are compressed.
    pub(crate) record_bytes: u64,
    pub labels: Names,
    pub prop_keys: Names,
    pub sinks: Vec<S>,
    /// What holds for the relationships: the names have taken their part.
    pub(super) limits: Limits,
    pub(super) indexes: Arc<[IndexName]>,
    pub(crate) places: Places,
}

/// What the pieces settle in turn.
struct Settled {
    labels: Names,
    prop_keys: Names,
    name_room: usize,
    stretches: Vec<(u64, Stretch)>,
    record_bytes: u64,
}

/// Every row of the files, as most tests want it.
#[cfg(test)]
pub fn load_nodes<R: Read, S: NodeSink>(
    load: &BulkLoad,
    sources: Vec<Source<R>>,
    indexes: &[IndexName],
    work: Work<S>,
) -> Result<Nodes<S>, LoadError> {
    load_within(load, sources, indexes, work, Limits::default())
}

/// Reads the node files of `sources`, in that order, and writes their records into `load`,
/// without the rows of `left_out`, which rise: the nodes are numbered as if the files did not
/// have them. The keys of `indexes` go to the sinks; [`super::name_indexes`] says what they are
/// of.
pub(crate) fn load_nodes_leaving<R: Read, S: NodeSink>(
    load: &BulkLoad,
    sources: Vec<Source<R>>,
    indexes: &[IndexName],
    work: Work<S>,
    left_out: Arc<Vec<u64>>,
) -> Result<Nodes<S>, LoadError> {
    load_leaving(load, sources, indexes, work, Limits::default(), left_out)
}

#[cfg(test)]
pub(super) fn load_within<R: Read, S: NodeSink>(
    load: &BulkLoad,
    sources: Vec<Source<R>>,
    indexes: &[IndexName],
    work: Work<S>,
    limits: Limits,
) -> Result<Nodes<S>, LoadError> {
    load_leaving(load, sources, indexes, work, limits, Arc::default())
}

fn load_leaving<R: Read, S: NodeSink>(
    load: &BulkLoad,
    sources: Vec<Source<R>>,
    indexes: &[IndexName],
    work: Work<S>,
    limits: Limits,
    left_out: Arc<Vec<u64>>,
) -> Result<Nodes<S>, LoadError> {
    stage::check(&work)?;
    indexes::check(indexes)?;
    let indexes: Arc<[IndexName]> = indexes.into();
    let worker = |sink| {
        Ok(NodeWorker {
            rows: load.rows_handle()?,
            record: limits.record,
            indexes: Arc::clone(&indexes),
            left_out: Arc::clone(&left_out),
            sink,
            parser: Parser::default(),
            parsed: Parsed::default(),
        })
    };
    let workers: Result<Vec<_>, LoadError> = work.sinks.into_iter().map(worker).collect();
    let shared = Settled {
        labels: Names::default(),
        prop_keys: Names::default(),
        name_room: limits.names,
        stretches: Vec::new(),
        record_bytes: 0,
    };
    let (mut settled, sinks, places) = stage::run(
        sources,
        work.pieces,
        &work.cancel,
        &work.rows,
        workers?,
        shared,
    )?;
    settled
        .stretches
        .sort_unstable_by_key(|(number, _)| *number);
    Ok(Nodes {
        stretches: settled.stretches.into_iter().map(|(_, s)| s).collect(),
        record_bytes: settled.record_bytes,
        labels: settled.labels,
        prop_keys: settled.prop_keys,
        sinks,
        limits: Limits {
            names: settled.name_room,
            ..limits
        },
        indexes,
        places,
    })
}

struct NodeWorker<S> {
    rows: RowsHandle,
    /// The largest node.
    record: usize,
    indexes: Arc<[IndexName]>,
    /// The rows that are not nodes, rising.
    left_out: Arc<Vec<u64>>,
    sink: S,
    parser: Parser,
    parsed: Parsed,
}

impl<S: NodeSink> Worker for NodeWorker<S> {
    type Shared = Settled;
    type Sink = S;

    fn piece(&mut self, flow: &Flow<Settled>, job: &Job) -> Result<(), LoadError> {
        // A row that is refused ends the reading; what stands before it is still checked.
        let below = self.left_out.partition_point(|&row| row < job.first_id);
        let first = job.first_id - below as u64;
        let left_out = &self.left_out[below..];
        let refused = self
            .parsed
            .read(&mut self.parser, job, self.record, (first, left_out));
        let into = Target {
            rows: self.rows.rows(),
            record: self.record,
            indexes: &self.indexes,
            sink: &mut self.sink,
        };
        let written = self.parsed.write(flow, job, first, into);
        if self.parsed.held() > parsed_bytes(job.options.piece_bytes) {
            self.parsed = Parsed::default();
            self.parser = Parser::default();
        }
        written.and_then(|()| refused.map_or(Ok(()), Err))
    }

    fn end(self, failed: bool) -> S {
        // Otherwise the load is left as one that can only be given up.
        if !failed {
            self.rows.finish();
        }
        self.sink
    }
}

/// Where a thread's rows and what it finds beside them go.
struct Target<'a, S> {
    rows: BulkRows<'a>,
    /// The largest node.
    record: usize,
    indexes: &'a [IndexName],
    sink: &'a mut S,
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
    /// The labels of the piece's group, as places among its names: every row has them.
    group_labels: Vec<usize>,
    /// Of each row, the other labels it has, each once.
    labels: Vec<usize>,
    /// Of each row, its values by the header's property number.
    props: Vec<(usize, Value)>,
    names: PieceNames,
    /// By place: the number, from 1, of the last row that took the label; the largest number
    /// for a label of the group.
    taken: Vec<usize>,
}

impl Parsed {
    /// Reads the rows of the piece up to the first that is refused. `first_node` is the node of
    /// its first row that is kept; the rows of `left_out` are not.
    fn read(
        &mut self,
        parser: &mut Parser,
        job: &Job,
        record: usize,
        (first_node, mut left_out): (u64, &[u64]),
    ) -> Option<LoadError> {
        self.ids.clear();
        self.rows.clear();
        self.group_labels.clear();
        self.labels.clear();
        self.props.clear();
        self.taken.clear();
        self.names.clear(job.header.properties().len());
        let (lines, cells) = (job.piece.rows() as usize, job.piece.cells());
        let ids = job.piece.buf.len().min(lines * MAX_ID_BYTES);
        self.ids.shrink_to(ids);
        self.ids.reserve_exact(ids);
        sized(&mut self.rows, lines);
        // No more than the header's columns give, however many delimiters the lines hold.
        let labels = match job.header.has_labels() {
            true => (lines + cells).min(lines.saturating_mul(record / 2 + 1)),
            false => 0,
        };
        sized(&mut self.labels, labels);
        let columns = job.header.properties().len();
        sized(&mut self.props, (lines + cells).min(lines * columns));
        let group = job.header.group_labels();
        let mut group_bytes = 0;
        let mut rows = parser.rows(&job.header, job.options, &job.piece);
        let mut at = 0;
        let mut number_of_row = job.first_id;
        while let Some(row) = rows.next() {
            let node = match row {
                Ok(Row::Node(node)) => node,
                Ok(Row::Relationship(_)) => {
                    let reason = Reason::WrongKind("relationships".to_owned());
                    return Some(refusal(&job.piece, 1, reason));
                }
                Err(error) => return Some(error.into()),
            };
            let this = number_of_row;
            number_of_row += 1;
            if left_out.first() == Some(&this) {
                left_out = &left_out[1..];
                continue;
            }
            let line = node.line;
            let id = node.id.map(|(space, id)| {
                let start = self.ids.len();
                self.ids.push_str(id);
                (space, start..self.ids.len())
            });
            if at == 0 {
                for label in group {
                    let place = self.place(label, line);
                    if self.taken[place] != usize::MAX {
                        self.taken[place] = usize::MAX;
                        self.group_labels.push(place);
                        group_bytes += 6 * label.len() + 3;
                    }
                }
            }
            let number = self.rows.len() + 1;
            let first_label = self.labels.len();
            for label in node.own_labels() {
                let place = self.place(label, line);
                if self.taken[place] < number {
                    self.taken[place] = number;
                    self.labels.push(place);
                }
                // More than a node can hold, and held no further.
                if self.labels.len() - first_label > record / 2 {
                    return Some(refusal(&job.piece, line, Reason::NodeTooLarge));
                }
            }
            let first_prop = self.props.len();
            for (property, value) in node.properties.drain(..) {
                self.names.property(property, line);
                self.props.push((property, value));
            }
            let row = NodeData {
                line,
                id,
                labels: first_label..self.labels.len(),
                props: first_prop..self.props.len(),
            };
            if self.answer_too_large(job, &row, group_bytes, first_node + at, record) {
                return Some(refusal(&job.piece, line, Reason::NodeTooLarge));
            }
            self.rows.push(row);
            at += 1;
        }
        None
    }

    /// The place of `label` among the piece's names.
    fn place(&mut self, label: &str, line: u64) -> usize {
        let place = self.names.name(label, line);
        self.taken.resize(self.names.len(), 0);
        place
    }

    /// The bytes the buffers for rows hold on to, roughly.
    fn held(&self) -> usize {
        self.ids.capacity()
            + self.rows.capacity() * size_of::<NodeData>()
            + self.labels.capacity() * size_of::<usize>()
            + self.props.capacity() * size_of::<(usize, Value)>()
            + self.names.held()
    }

    /// Whether the node is more than one answer value may be.
    fn answer_too_large(
        &self,
        job: &Job,
        row: &NodeData,
        group_bytes: usize,
        id: u64,
        limit: usize,
    ) -> bool {
        let names = job.header.properties();
        let labels = &self.labels[row.labels.clone()];
        let props = &self.props[row.props.clone()];
        // Almost every node is far below; only one that may not be is measured.
        let own = labels.iter().map(|&l| 6 * self.names.get(l).len() + 3);
        if !may_be_too_large(limit, group_bytes + own.sum::<usize>(), names, props) {
            return false;
        }
        let cell = WireCell::Node(WireNode {
            // Every id of a database is written equally long.
            db: DatabaseId(u128::MAX),
            id: NodeId(id),
            labels: self
                .group_labels
                .iter()
                .chain(labels)
                .map(|&l| self.names.get(l).to_owned())
                .collect(),
            props: wire_props(names, props),
        });
        cell.validate_response_size(limit).is_err()
    }

    /// Settles the piece's names in its turn, then writes its table.
    fn write<S: NodeSink>(
        &mut self,
        flow: &Flow<Settled>,
        job: &Job,
        first_node: u64,
        into: Target<'_, S>,
    ) -> Result<(), LoadError> {
        let Target {
            rows,
            record,
            indexes,
            sink,
        } = into;
        let settled = flow.in_turn(job.number, |settled| {
            let header = job.header.properties();
            let Settled {
                labels,
                prop_keys,
                name_room,
                ..
            } = settled;
            let ids = self.names.settle(header, labels, prop_keys, name_room);
            (ids, indexes::known(indexes, labels, prop_keys))
        });
        // An earlier piece failed: this one is given up.
        let Some((ids, known)) = settled else {
            return Ok(());
        };

        // Every row of the piece is left out.
        if self.rows.is_empty() && ids.refused.is_none() {
            return Ok(());
        }
        let mut writer = rows.nodes(first_node)?;
        let mut props = self.props.drain(..);
        let mut labels = Vec::new();
        let rows_with_names = self.rows.iter().take_while(|row| ids.fits(row.line));
        let mut record_bytes = 0;
        for (id, row) in (first_node..).zip(rows_with_names) {
            labels.clear();
            let own = &self.labels[row.labels.clone()];
            let all = self.group_labels.iter().chain(own);
            labels.extend(all.map(|&l| LabelId(ids.names[l])));
            let values: PropMap = props
                .by_ref()
                .take(row.props.len())
                .map(|(property, value)| (ids.keys[property], value))
                .collect();
            let mut failed = None;
            let stored = writer.push(&labels, values, &known, |key| {
                sink.index_key(key).map_err(|error| {
                    failed = Some(error);
                    // Only to stop the writer: the sink's error is the one reported.
                    StorageError::Io("the sink of the index keys failed".to_owned())
                })
            });
            if let Some(error) = failed {
                return Err(LoadError::Sink(error));
            }
            let stored = stored.map_err(|error| match error {
                StorageError::IndexEncodingError { prop, reason, .. } => {
                    let index = known.iter().find(|index| index.prop == prop);
                    let name = index.map(|index| &indexes[index.number as usize].property);
                    let column = name.and_then(|name| job.header.property_title(name));
                    let reason = Reason::NotIndexable(reason);
                    refusal_in(&job.piece, row.line, column, reason)
                }
                error => error.into(),
            })?;
            if writer.record_bytes() > record {
                return Err(refusal(&job.piece, row.line, Reason::NodeTooLarge));
            }
            record_bytes += writer.record_bytes() as u64;
            if let Some((space, text)) = &row.id {
                let text = &self.ids[text.clone()];
                sink.id(*space, text, NodeId(id)).map_err(LoadError::Sink)?;
            }
            for label in stored {
                sink.label(label, NodeId(id)).map_err(LoadError::Sink)?;
            }
        }
        drop(props);
        if let Some((line, reason)) = ids.refused {
            return Err(refusal(&job.piece, line, reason));
        }
        let mut stretch = writer.finish()?;
        flow.keep(|settled| {
            settled.record_bytes += record_bytes;
            if let Some((_, first)) = settled.stretches.first_mut() {
                first.absorb_counts(&mut stretch);
            }
            settled.stretches.push((job.number, stretch));
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::path::Path;

    use super::*;
    use crate::{GroupKind, Options, Piece, Spaces};

    #[test]
    fn a_thread_gives_back_the_buffers_a_piece_blew_up() {
        let labels: Vec<String> = ["a", "b", "c", "d"].map(|l| l.repeat(200_000)).into();
        let text = format!(":LABEL\n{}\n", labels.join(";"));
        let files = vec![(Path::new("a").into(), Cursor::new(text.into_bytes()))];
        let kind = GroupKind::Nodes { labels: Vec::new() };
        let options = Options {
            piece_bytes: 1,
            ..Options::default()
        };
        let mut source = Source::new(files, kind, options, &mut Spaces::default()).unwrap();
        let mut piece = Piece::default();
        assert!(source.next_piece(&mut piece).unwrap());
        let job = Job {
            number: 0,
            first_id: 0,
            header: Arc::clone(source.header()),
            options,
            piece,
        };
        let dir = std::env::temp_dir().join(format!("grax-give-back-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let load = BulkLoad::begin(dir.join("db")).unwrap();
        let mut worker = NodeWorker {
            rows: load.rows_handle().unwrap(),
            // Far above the node, so that it is not measured.
            record: usize::MAX,
            indexes: Arc::new([]),
            left_out: Arc::default(),
            sink: Nothing,
            parser: Parser::default(),
            parsed: Parsed::default(),
        };
        let shared = Settled {
            labels: Names::default(),
            prop_keys: Names::default(),
            name_room: usize::MAX,
            stretches: Vec::new(),
            record_bytes: 0,
        };
        worker.piece(&Flow::new(1, shared), &job).unwrap();
        assert_eq!(worker.parsed.held(), 0);
        worker.end(true);
        drop(load);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_row_of_more_list_elements_than_a_record_holds_is_refused_by_line_and_column() {
        let most = grax_wire::MAX_VALUE_BYTES / 2;
        for (elements, refused) in [(most / 2, false), (most / 2 + 1, true)] {
            let list = vec!["1"; elements].join(";");
            let text = format!("a:int[],b:int[]\n{list},{list}\n");
            let files = vec![(Path::new("a").into(), Cursor::new(text.into_bytes()))];
            let kind = GroupKind::Nodes { labels: Vec::new() };
            let options = Options::default();
            let mut source = Source::new(files, kind, options, &mut Spaces::default()).unwrap();
            let mut piece = Piece::default();
            assert!(source.next_piece(&mut piece).unwrap());
            let mut parser = Parser::default();
            let mut rows = parser.rows(source.header(), options, &piece);
            let error = rows.next().unwrap().err();
            assert_eq!(error.is_some(), refused);
            if let Some(error) = error {
                assert!(matches!(error.reason, Reason::ListsTooLong));
                assert_eq!((error.line, error.column.as_deref()), (2, Some("b:int[]")));
            }
        }
    }

    #[test]
    fn the_parsed_rows_of_short_lines_stay_within_their_bound() {
        for (header, row) in [
            ("n:int", "1"),
            ("a:int[],:LABEL", "1;1,a;b"),
            ("a,b,c,d", ",,,"),
        ] {
            let rows = 300_000;
            let text = format!("{header}\n{}", format!("{row}\n").repeat(rows));
            let files = vec![(Path::new("a").into(), Cursor::new(text.into_bytes()))];
            let kind = GroupKind::Nodes { labels: Vec::new() };
            let options = Options::default();
            let mut source = Source::new(files, kind, options, &mut Spaces::default()).unwrap();
            let (mut parser, mut parsed) = (Parser::default(), Parsed::default());
            let (mut read, mut pieces) = (0, 0);
            let mut piece = Piece::default();
            while source.next_piece(&mut piece).unwrap() {
                let job = Job {
                    number: pieces,
                    first_id: read,
                    header: Arc::clone(source.header()),
                    options,
                    piece: std::mem::take(&mut piece),
                };
                assert!(parsed
                    .read(&mut parser, &job, usize::MAX, (read, &[]))
                    .is_none());
                let (held, bound) = (parsed.held(), parsed_bytes(options.piece_bytes));
                assert!(held <= bound, "{header}: {held} of {bound}");
                assert_eq!(parsed.rows.len() as u64, job.piece.rows(), "{header}");
                read += job.piece.rows();
                pieces += 1;
                piece = job.piece;
            }
            assert_eq!(read, rows as u64, "{header}");
        }
    }

    #[test]
    fn delimiters_in_a_field_that_is_not_read_reserve_nothing() {
        let ignored = ";".repeat((8 << 20) - 8);
        let text = format!("n:int,x:IGNORE,:LABEL\n1,{ignored},a\n");
        let files = vec![(Path::new("a").into(), Cursor::new(text.into_bytes()))];
        let kind = GroupKind::Nodes { labels: Vec::new() };
        let options = Options::default();
        let mut source = Source::new(files, kind, options, &mut Spaces::default()).unwrap();
        let mut piece = Piece::default();
        assert!(source.next_piece(&mut piece).unwrap());
        let job = Job {
            number: 0,
            first_id: 0,
            header: Arc::clone(source.header()),
            options,
            piece,
        };
        let mut parsed = Parsed::default();
        let record = grax_wire::MAX_VALUE_BYTES;
        assert!(parsed
            .read(&mut Parser::default(), &job, record, (0, &[]))
            .is_none());
        assert_eq!(parsed.rows.len(), 1);
        // The labels get no more than a node can hold, the rest next to nothing.
        let labels = (record / 2 + 1) * size_of::<usize>();
        assert!(parsed.held() < labels + (16 << 10), "{}", parsed.held());
    }

    struct Nothing;

    impl NodeSink for Nothing {
        fn id(&mut self, _: SpaceId, _: &str, _: NodeId) -> Result<(), SinkError> {
            Ok(())
        }

        fn label(&mut self, _: LabelId, _: NodeId) -> Result<(), SinkError> {
            Ok(())
        }

        fn index_key(&mut self, _: &[u8]) -> Result<(), SinkError> {
            Ok(())
        }
    }
}
