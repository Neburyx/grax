//! The ids of the node files alone, read ahead of the nodes where an id given twice is left
//! out.

use std::io::Read;

use super::flow::{Flow, Job};
use super::rows::refusal;
use super::stage::{self, Work, Worker};
use super::{LoadError, SinkError};
use crate::places::Places;
use crate::{Parser, Reason, Row, Source, SpaceId};

/// Takes the ids, each with the number of its row among all node rows.
pub(crate) trait IdSink: Send + 'static {
    fn id(&mut self, space: SpaceId, id: &str, row: u64) -> Result<(), SinkError>;
}

pub(crate) fn read_ids<R: Read, S: IdSink>(
    sources: Vec<Source<R>>,
    work: Work<S>,
) -> Result<(Vec<S>, Places), LoadError> {
    stage::check(&work)?;
    let workers = work.sinks.into_iter().map(|sink| IdWorker {
        sink,
        parser: Parser::default(),
    });
    let workers = workers.collect();
    let ((), sinks, places) =
        stage::run(sources, work.pieces, &work.cancel, &work.rows, workers, ())?;
    Ok((sinks, places))
}

struct IdWorker<S> {
    sink: S,
    parser: Parser,
}

impl<S: IdSink> Worker for IdWorker<S> {
    type Shared = ();
    type Sink = S;

    fn piece(&mut self, _: &Flow<()>, job: &Job) -> Result<(), LoadError> {
        let mut rows = self.parser.rows(&job.header, job.options, &job.piece);
        let mut number = job.first_id;
        while let Some(row) = rows.next() {
            let Row::Node(node) = row? else {
                let reason = Reason::WrongKind("relationships".to_owned());
                return Err(refusal(&job.piece, 1, reason));
            };
            if let Some((space, id)) = node.id {
                self.sink.id(space, id, number).map_err(LoadError::Sink)?;
            }
            number += 1;
        }
        Ok(())
    }

    fn end(self, _: bool) -> S {
        self.sink
    }
}
