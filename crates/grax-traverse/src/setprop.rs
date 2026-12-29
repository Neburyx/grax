//! `SET`: applies each input row's items through the statement's write transaction, in written
//! order, and yields the row unchanged.

use grax_core::{
    DatabaseId, EdgeId, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId, Value,
};
use grax_storage::{LocalTraversalReadProduct, WriteTxn};

use crate::cell::EvalCell;
use crate::create::property_value;
use crate::error::{map_write_error, TraverseError};
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::held::Staged;
use crate::pipe::ProjectFn;
use crate::profile::ProfileSink;

/// One item of a `SET` clause. Every slot names the entity the item writes; every expression is
/// evaluated on the current row's frame.
pub enum SetItemSpec<'t> {
    /// `SET x.key = value`: a node or relationship; a null value removes the key.
    Property {
        slot: usize,
        key: PropKeyId,
        value: ProjectFn<'t>,
    },
    /// `SET x:A:B`: a node; a label it already carries is kept as it is.
    Label { slot: usize, labels: Vec<LabelId> },
    /// `SET x = {..}`: a node or relationship whose properties become exactly the map's non-null
    /// entries.
    Replace {
        slot: usize,
        props: Vec<(PropKeyId, ProjectFn<'t>)>,
    },
    /// `SET x += {..}`: each entry is put in order (a null removes its key); other keys are kept.
    Merge {
        slot: usize,
        props: Vec<(PropKeyId, ProjectFn<'t>)>,
    },
}

/// Applies, for each input row, every item in written order, each staged before the next is
/// evaluated, and yields the row unchanged.
///
/// A property value converts as `CREATE`'s does: an unbound slot, a node, a relationship or a path
/// (also inside a list or map) is `NotAPropertyValue`, raised before storage is called. A property,
/// replace or merge target that is not a node or relationship is `SlotNotEntity`, a label target
/// that is not a node `SlotNotNode`; a merge with no entries checks nothing. A replace reads the
/// entity's current properties through `local_read`, the write's local read view, so a key staged
/// earlier in the same transaction is seen and cleared; an entity that view no longer holds is
/// `DanglingNode` or `DanglingEdge`. Storage errors go through [`map_write_error`]. After an error
/// whatever the row already staged stays staged, and the caller must not commit.
///
/// Each row passes one control checkpoint after it is pulled and before its first item is staged.
/// Under `test` or the `control-test` feature, the live-cursor count is sampled before each staged
/// property and label.
///
/// After an error, or at the end of its input, the input is dropped and every later `next` is
/// `Ok(false)` without a pull.
pub struct SetProp<'t, P, LR> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    items: Vec<SetItemSpec<'t>>,
    write: &'t WriteTxn<'t>,
    local_read: &'t LR,
    db: DatabaseId,
}

impl<'t, P, LR> SetProp<'t, P, LR> {
    /// Stages `items` through `write` per row of `input`, reading through `local_read` (entities of
    /// database `db`), recording rows under `id`.
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        items: Vec<SetItemSpec<'t>>,
        write: &'t WriteTxn<'t>,
        local_read: &'t LR,
        db: DatabaseId,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            items,
            write,
            local_read,
            db,
        }
    }
}

/// The entity a property item writes.
#[derive(Clone, Copy)]
pub(crate) enum Target {
    Node(NodeId),
    Edge(EdgeId),
}

/// The node or relationship in `slot`; any other cell, null included, is `SlotNotEntity`.
pub(crate) fn target_at(frame: &Frame, slot: usize) -> Result<Target, TraverseError> {
    match frame.get(slot) {
        EvalCell::NodeRef(id) => Ok(Target::Node(*id)),
        EvalCell::EdgeRef(id) => Ok(Target::Edge(*id)),
        _ => Err(TraverseError::SlotNotEntity(slot)),
    }
}

impl<P, LR: LocalTraversalReadProduct> SetProp<'_, P, LR> {
    /// Stages one property; a null removes the key.
    fn put(&self, target: Target, key: PropKeyId, value: Value) -> Result<(), TraverseError> {
        #[cfg(any(test, feature = "control-test"))]
        crate::cursor::sample_at_mutation();
        let staged = match (target, value) {
            (Target::Node(id), Value::Null) => self.write.remove_node_prop(id, key),
            (Target::Node(id), value) => self.write.set_node_prop(id, key, value),
            (Target::Edge(id), Value::Null) => self.write.remove_edge_prop(id, key),
            (Target::Edge(id), value) => self.write.set_edge_prop(id, key, value),
        };
        staged.map_err(map_write_error)
    }

    /// The keys `target` holds now, as this transaction sees them.
    fn current_keys(&self, target: Target) -> Result<Vec<PropKeyId>, TraverseError> {
        let props = match target {
            Target::Node(id) => self.local_read.node(id, self.db)?.map(|n| n.props),
            Target::Edge(id) => self.local_read.edge(id, self.db)?.map(|e| e.props),
        };
        let props = props.ok_or(match target {
            Target::Node(id) => TraverseError::DanglingNode(id),
            Target::Edge(id) => TraverseError::DanglingEdge(id),
        })?;
        Ok(props.into_keys().collect())
    }

    fn apply(
        &self,
        item: &SetItemSpec<'_>,
        frame: &Frame,
        governor: &MemoryGovernor,
    ) -> Result<(), TraverseError> {
        match item {
            SetItemSpec::Property { slot, key, value } => {
                let target = target_at(frame, *slot)?;
                let value = property_value(&value(frame)?)?;
                self.put(target, *key, value)
            }
            SetItemSpec::Label { slot, labels } => {
                let node = frame.node_at(*slot)?;
                for label in labels {
                    #[cfg(any(test, feature = "control-test"))]
                    crate::cursor::sample_at_mutation();
                    self.write
                        .add_label(node, *label)
                        .map_err(map_write_error)?;
                }
                Ok(())
            }
            SetItemSpec::Replace { slot, props } => {
                let target = target_at(frame, *slot)?;
                // The new map is held until every entry has been put.
                let mut held = Staged::new(governor, MemoryOwner::EagerFrontier);
                let new = crate::create::props(props, frame, &mut held)?;
                for key in self.current_keys(target)? {
                    if !new.contains_key(&key) {
                        self.put(target, key, Value::Null)?;
                    }
                }
                new.into_iter()
                    .try_for_each(|(key, value)| self.put(target, key, value))
            }
            SetItemSpec::Merge { slot, props } => props.iter().try_for_each(|(key, f)| {
                let target = target_at(frame, *slot)?;
                self.put(target, *key, property_value(&f(frame)?)?)
            }),
        }
    }

    fn step(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError>
    where
        P: ProfileSink,
    {
        let Some(input) = self.input.as_mut() else {
            return Ok(false);
        };
        if !input.next(frame, ctx)? {
            return Ok(false);
        }
        ctx.checkpoint()?;
        for item in &self.items {
            self.apply(item, frame, ctx.governor)?;
        }
        Ok(true)
    }
}

impl<P: ProfileSink, LR: LocalTraversalReadProduct> Operator<P> for SetProp<'_, P, LR> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let step = self.step(frame, ctx);
        if let Ok(true) = step {
            ctx.profile().record_row(self.id);
        } else {
            self.input = None;
        }
        step
    }
}
