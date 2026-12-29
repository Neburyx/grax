//! Folding an aggregation's input in parts: each part is folded by itself, and the parts are
//! taken into the first in the order of their rows.

use std::collections::HashMap;

use grax_core::{MemoryGovernor, MemoryOwner, Reservation};

use super::{Aggregate, ByKey, Group, Partials};
use crate::error::TraverseError;
use crate::exec::{ExecCtx, Operator};
use crate::groupkey::GroupKey;

#[cfg(test)]
thread_local! {
    /// What the governor held each time a group of a part had had its charge moved.
    pub(super) static TAKING_IN: std::cell::RefCell<Vec<usize>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Where a test looks at the governor in the middle of taking a part in.
pub(super) fn taking_in(_governor: &MemoryGovernor) {
    #[cfg(test)]
    TAKING_IN.with_borrow_mut(|seen| seen.push(_governor.in_use()));
}

/// Taking a part in looks at cancel and the deadline once in so many groups.
pub(super) const GROUPS_PER_CHECK: usize = 1024;

/// The groups of a run of rows that have not been emitted yet.
pub struct Folded {
    /// The partial groups by node and the slot the node is in, while the rows are folded so.
    pub(super) partials: Option<(usize, Partials)>,
    pub(super) index: HashMap<GroupKey, usize>,
    pub(super) table: Vec<Group>,
    pub(super) reservation: Reservation,
    pub(super) rows: u64,
    /// A part never goes over to folding by key on its way: its table being refused ends it.
    pub(super) part: bool,
}

impl Folded {
    /// Whether the rows are folded by node.
    pub fn by_node(&self) -> bool {
        self.partials.is_some()
    }

    /// The rows folded into this one.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The most the partial table may take.
    pub fn limit(&self) -> usize {
        self.partials.as_ref().map_or(0, |(_, p)| p.limit())
    }

    /// For the flush after the last row, which alone may open groups by `unique_key` unlooked for.
    pub(super) fn by_key(&mut self, unique_key: Option<usize>) -> ByKey<'_> {
        ByKey {
            index: &mut self.index,
            table: &mut self.table,
            reservation: &mut self.reservation,
            unique_key,
        }
    }
}

/// Folds an aggregation's input somewhere else than in its own input operator.
pub trait Parts<P> {
    /// The whole input folded, or `None` to have the operator fold its own input as if there
    /// were no parts. Called once.
    fn fold(
        &mut self,
        aggregate: &Aggregate<'_, P>,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<Option<Folded>, TraverseError>;
}

impl<'t, P> Aggregate<'t, P> {
    /// Has `parts` fold the input. The input operator stays for when it declines.
    pub fn folding_in_parts(mut self, parts: Box<dyn Parts<P> + 't>) -> Self {
        self.parts = Some(parts);
        self
    }

    /// The input, for a caller that folds it itself.
    pub fn take_input(&mut self) -> Option<Box<dyn Operator<P> + 't>> {
        self.input.take()
    }

    /// An empty fold, as the operator itself starts one.
    pub fn start_fold(&self, governor: &MemoryGovernor) -> Result<Folded, TraverseError> {
        let mut folded = Folded {
            partials: None,
            index: HashMap::new(),
            table: Vec::new(),
            reservation: governor.try_reserve(MemoryOwner::Query, 0)?,
            rows: 0,
            part: false,
        };
        if self.groups.is_empty() {
            self.open(
                Vec::new(),
                None,
                &mut folded.index,
                &mut folded.table,
                &mut folded.reservation,
            )?;
        }
        if let Some(slot) = self.by_node {
            folded.partials = Some((slot, Partials::new(governor, self.sample)?));
        }
        Ok(folded)
    }

    /// An empty part of a fold that has settled how it folds: by node, with a partial table of
    /// at most `limit` bytes, or by key.
    pub fn start_part(
        &self,
        governor: &MemoryGovernor,
        by_node: Option<usize>,
    ) -> Result<Folded, TraverseError> {
        let mut folded = Folded {
            partials: None,
            index: HashMap::new(),
            table: Vec::new(),
            reservation: governor.try_reserve(MemoryOwner::Query, 0)?,
            rows: 0,
            part: true,
        };
        if let (Some(slot), Some(limit)) = (self.by_node, by_node) {
            folded.partials = Some((slot, Partials::part(governor, limit)?));
        }
        Ok(folded)
    }

    /// Takes `part`, the fold of the rows that follow those of `into`, into `into`. `false` when
    /// the memory is refused; `into` is then of no further use. What `part` is charged for a group
    /// moves to `into`, and what of it is a duplicate is released once dropped; `ctx` can stop it
    /// on the way.
    pub fn absorb(
        &self,
        into: &mut Folded,
        mut part: Folded,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<bool, TraverseError> {
        into.rows += part.rows;
        match (&mut into.partials, part.partials) {
            (Some((_, mine)), Some((_, theirs))) => mine.absorb(theirs, self.db, ctx),
            (None, None) => {
                // Its room in the part's charge is what the same keys made again here take.
                drop(std::mem::take(&mut part.index));
                for (nth, group) in part.table.into_iter().enumerate() {
                    if nth % GROUPS_PER_CHECK == 0 {
                        ctx.check_control()?;
                    }
                    let (key, indexed) = Self::indexed(&group.keys, None)?;
                    let bytes = self.group_bytes(&group.keys, indexed)?;
                    let mut values = 0usize;
                    for acc in &group.accs {
                        values = values.saturating_add(acc.held_bytes()?);
                    }
                    // Handed over, not released and charged again: the threads are charging
                    // meanwhile.
                    part.reservation.hand_over(&mut into.reservation, values);
                    let at = match into.index.get(&key) {
                        Some(&at) => {
                            taking_in(ctx.governor);
                            drop((key, group.keys));
                            part.reservation.shrink(bytes);
                            at
                        }
                        None => {
                            part.reservation.hand_over(&mut into.reservation, bytes);
                            taking_in(ctx.governor);
                            let at = self.add_group(group.keys, &mut into.table);
                            into.index.insert(key, at);
                            at
                        }
                    };
                    for (mine, theirs) in into.table[at].accs.iter_mut().zip(group.accs) {
                        mine.merge(theirs, false, self.db, &mut into.reservation)?;
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}
