//! The relationship files: ids by place in the files, types and properties checked and named,
//! everything handed to a sink. Their records wait until both ends are known.

use std::io::Read;
use std::ops::Range;

use grax_core::{DatabaseId, EdgeId, NodeId, PropMap, RelTypeId, Value};
use grax_storage::largest_edge_record_bytes;
use grax_wire::{WireCell, WireEdge};

use super::flow::{Flow, Job};
use super::rows::{may_be_too_large, refusal, sized, wire_props, PieceNames};
use super::stage::{self, Work, Worker};
use super::{LoadError, Names, Nodes, SinkError};
use crate::places::Places;
use crate::source::parsed_bytes;
use crate::{Parser, Reason, Row, Source, SpaceId, MAX_ID_BYTES};

/// Takes the relationships. Each thread has its own.
///
/// After a failed load a sink may hold rows of a piece that never ends, and everything it holds
/// is to be thrown away.
pub trait RelationshipSink: Send + 'static {
    /// The type and properties of a relationship. Those of one piece come in the order of their
    /// ids, without a gap.
    fn relationship(
        &mut self,
        edge: EdgeId,
        ty: RelTypeId,
        props: &PropMap,
    ) -> Result<(), SinkError>;
    /// The id in the files of the node the relationship starts at.
    fn start(&mut self, space: SpaceId, id: &str, edge: EdgeId) -> Result<(), SinkError>;
    /// The id in the files of the node the relationship ends at.
    fn end(&mut self, space: SpaceId, id: &str, edge: EdgeId) -> Result<(), SinkError>;
    /// The relationships since the last call are all of their piece. Not called for a piece
    /// that has a row that is refused.
    fn piece_done(&mut self) -> Result<(), SinkError>;
}

/// What the relationship files gave.
pub struct Relationships<S> {
    pub types: Names,
    /// Those of the nodes, followed by the ones only relationships have.
    pub prop_keys: Names,
    pub sinks: Vec<S>,
    /// What the names may still take.
    pub(super) name_room: usize,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the join of ids is not written yet")
    )]
    pub(crate) places: Places,
}

/// What the pieces settle in turn.
struct Settled {
    types: Names,
    prop_keys: Names,
    name_room: usize,
}

/// Reads the relationship files of `sources`, in that order. `nodes` is what the node files of
/// the same import gave: property keys and the room for names go on from there.
pub fn load_relationships<R: Read, N, S: RelationshipSink>(
    nodes: &Nodes<N>,
    sources: Vec<Source<R>>,
    work: Work<S>,
) -> Result<Relationships<S>, LoadError> {
    stage::check(&work)?;
    let workers = work
        .sinks
        .into_iter()
        .map(|sink| RelationshipWorker {
            record: nodes.limits.record,
            sink,
            parser: Parser::default(),
            parsed: Parsed::default(),
        })
        .collect();
    let shared = Settled {
        types: Names::default(),
        prop_keys: nodes.prop_keys.clone(),
        name_room: nodes.limits.names,
    };
    let (settled, sinks, places) = stage::run(sources, work.pieces, &work.cancel, workers, shared)?;
    Ok(Relationships {
        types: settled.types,
        prop_keys: settled.prop_keys,
        name_room: settled.name_room,
        sinks,
        places,
    })
}

struct RelationshipWorker<S> {
    /// The largest relationship.
    record: usize,
    sink: S,
    parser: Parser,
    parsed: Parsed,
}

impl<S: RelationshipSink> Worker for RelationshipWorker<S> {
    type Shared = Settled;
    type Sink = S;

    fn piece(&mut self, flow: &Flow<Settled>, job: &Job) -> Result<(), LoadError> {
        // A row that is refused ends the reading; what stands before it is still checked.
        let refused = self.parsed.read(&mut self.parser, job, self.record);
        let whole = refused.is_none();
        let handed = self
            .parsed
            .hand_over(flow, job, self.record, &mut self.sink, whole);
        if self.parsed.held() > parsed_bytes(job.options.piece_bytes) {
            self.parsed = Parsed::default();
            self.parser = Parser::default();
        }
        handed.and_then(|()| refused.map_or(Ok(()), Err))
    }

    fn end(self, _failed: bool) -> S {
        self.sink
    }
}

struct RelationshipData {
    line: u64,
    /// The type as a place among the piece's names.
    ty: usize,
    /// Each end's space, and where its text is.
    start: (SpaceId, Range<usize>),
    end: (SpaceId, Range<usize>),
    props: Range<usize>,
    /// Its record has to be measured before it is accepted.
    large: bool,
}

/// The rows of one piece, with names still those of the piece.
#[derive(Default)]
struct Parsed {
    ids: String,
    rows: Vec<RelationshipData>,
    /// Of each row, its values by the header's property number.
    props: Vec<(usize, Value)>,
    names: PieceNames,
}

impl Parsed {
    /// The bytes the buffers for rows hold on to, roughly.
    fn held(&self) -> usize {
        self.ids.capacity()
            + self.rows.capacity() * size_of::<RelationshipData>()
            + self.props.capacity() * size_of::<(usize, Value)>()
            + self.names.held()
    }

    /// Reads the rows of the piece up to the first that is refused.
    fn read(&mut self, parser: &mut Parser, job: &Job, record: usize) -> Option<LoadError> {
        self.ids.clear();
        self.rows.clear();
        self.props.clear();
        let header = job.header.properties();
        self.names.clear(header.len());
        let (lines, cells) = (job.piece.rows() as usize, job.piece.cells());
        let ids = job.piece.buf.len().min(lines * 2 * MAX_ID_BYTES);
        self.ids.shrink_to(ids);
        self.ids.reserve_exact(ids);
        sized(&mut self.rows, lines);
        sized(&mut self.props, (lines + cells).min(lines * header.len()));
        let mut rows = parser.rows(&job.header, job.options, &job.piece);
        let mut id = job.first_id;
        while let Some(row) = rows.next() {
            let row = match row {
                Ok(Row::Relationship(row)) => row,
                Ok(Row::Node(_)) => {
                    let reason = Reason::WrongKind("nodes".to_owned());
                    return Some(refusal(&job.piece, 1, reason));
                }
                Err(error) => return Some(error.into()),
            };
            let line = row.line;
            let ty = self.names.name(row.rel_type, line);
            let mut text = |(space, id): (SpaceId, &str)| {
                let start = self.ids.len();
                self.ids.push_str(id);
                (space, start..self.ids.len())
            };
            let (start, end) = (text(row.start), text(row.end));
            let first_prop = self.props.len();
            for (property, value) in row.properties.drain(..) {
                self.names.property(property, line);
                self.props.push((property, value));
            }
            let props = &self.props[first_prop..];
            let large = may_be_too_large(record, 6 * self.names.get(ty).len(), header, props);
            if large && answer_too_large(header, self.names.get(ty), props, id, record) {
                return Some(refusal(&job.piece, line, Reason::RelationshipTooLarge));
            }
            self.rows.push(RelationshipData {
                line,
                ty,
                start,
                end,
                props: first_prop..self.props.len(),
                large,
            });
            id += 1;
        }
        None
    }

    /// Settles the piece's names in its turn, then hands its rows to the sink.
    fn hand_over<S: RelationshipSink>(
        &mut self,
        flow: &Flow<Settled>,
        job: &Job,
        limit: usize,
        sink: &mut S,
        whole: bool,
    ) -> Result<(), LoadError> {
        let settled = flow.in_turn(job.number, |settled| {
            let Settled {
                types,
                prop_keys,
                name_room,
            } = settled;
            let header = job.header.properties();
            self.names.settle(header, types, prop_keys, name_room)
        });
        // An earlier piece failed: this one is given up.
        let Some(ids) = settled else {
            return Ok(());
        };

        let mut props = self.props.drain(..);
        let rows_with_names = self.rows.iter().take_while(|row| ids.fits(row.line));
        for (id, row) in (job.first_id..).zip(rows_with_names) {
            let edge = EdgeId(id);
            let ty = RelTypeId(ids.names[row.ty]);
            let values: PropMap = props
                .by_ref()
                .take(row.props.len())
                .map(|(property, value)| (ids.keys[property], value))
                .collect();
            if row.large && largest_edge_record_bytes(ty, values.clone())? > limit {
                return Err(refusal(&job.piece, row.line, Reason::RelationshipTooLarge));
            }
            sink.relationship(edge, ty, &values)
                .map_err(LoadError::Sink)?;
            let (space, text) = &row.start;
            sink.start(*space, &self.ids[text.clone()], edge)
                .map_err(LoadError::Sink)?;
            let (space, text) = &row.end;
            sink.end(*space, &self.ids[text.clone()], edge)
                .map_err(LoadError::Sink)?;
        }
        drop(props);
        if let Some((line, reason)) = ids.refused {
            return Err(refusal(&job.piece, line, reason));
        }
        if whole {
            sink.piece_done().map_err(LoadError::Sink)?;
        }
        Ok(())
    }
}

/// Whether the relationship is more than one answer value may be.
fn answer_too_large(
    header: &[String],
    ty: &str,
    props: &[(usize, Value)],
    id: u64,
    limit: usize,
) -> bool {
    // The ends are not known yet: they are taken as long as an end can be written.
    let cell = WireCell::Edge(WireEdge {
        db: DatabaseId(u128::MAX),
        id: EdgeId(id),
        ty: ty.to_owned(),
        src: NodeId(u64::MAX),
        dst: NodeId(u64::MAX),
        props: wire_props(header, props),
    });
    cell.validate_response_size(limit).is_err()
}
