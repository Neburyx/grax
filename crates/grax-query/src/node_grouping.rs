//! Which aggregations can fold their rows by node first: every grouping key a property of one
//! variable that an expansion reaches, so a node has many rows and its keys are read once.

use std::collections::BTreeMap;

use crate::ast::ExprKind;
use crate::bind::Slot;
use crate::logical::AggregateItem;
use crate::physical::{PhysicalOp, PhysicalPlan};

/// Marks each segment's aggregation that qualifies. The statement must write nothing: the keys are
/// read after the rows.
pub(crate) fn mark(segments: &mut [PhysicalPlan], scopes: &[BTreeMap<String, Slot>]) {
    for (segment, scope) in segments.iter_mut().zip(scopes) {
        mark_segment(segment, scope);
    }
}

fn mark_segment(plan: &mut PhysicalPlan, scope: &BTreeMap<String, Slot>) {
    match plan {
        PhysicalPlan::Aggregate {
            input,
            items,
            by_node,
            ..
        } => {
            *by_node = key_variable(items)
                .and_then(|name| scope.get(name))
                .copied()
                .filter(|slot| reached_by_expand(input, *slot));
        }
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. } => mark_segment(input, scope),
        _ => {}
    }
}

/// The one variable all the keys are properties of, when every aggregate can be folded in parts.
/// This decides what qualifies, apart from the variable being reached by an expansion in a
/// statement that writes nothing.
///
/// `collect` is left out: its list is in row order. A float `sum` or `avg` over several nodes that
/// share a key value adds partial sums, one a node, so it can differ in the last digits from
/// adding the rows in turn, and values near the float limit can overflow where that order did
/// not. An `Int` `sum` is exact, and its range is checked on the total alone.
pub(crate) fn key_variable(items: &[AggregateItem]) -> Option<&str> {
    let mut variable = None;
    for item in items {
        if item.is_aggregate {
            match &item.expr.kind {
                ExprKind::FunctionCall { name, .. }
                    if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") => {}
                _ => return None,
            }
        } else {
            let ExprKind::PropertyAccess(base, _) = &item.expr.kind else {
                return None;
            };
            let ExprKind::Variable(name) = &base.kind else {
                return None;
            };
            if variable.replace(name.as_str()).is_some_and(|v| v != name) {
                return None;
            }
        }
    }
    variable
}

fn reached_by_expand(plan: &PhysicalPlan, slot: Slot) -> bool {
    match plan {
        PhysicalPlan::Scan(op) => op_reaches(op, slot),
        PhysicalPlan::Selection { input, .. } => reached_by_expand(input, slot),
        _ => false,
    }
}

fn op_reaches(op: &PhysicalOp, slot: Slot) -> bool {
    match op {
        PhysicalOp::Expand { child, to, .. } => *to == slot || op_reaches(child, slot),
        PhysicalOp::ExpandInto { child, .. }
        | PhysicalOp::VarLengthExpand { child, .. }
        | PhysicalOp::ResidualFilter { child, .. }
        | PhysicalOp::ApplySeek { child, .. } => op_reaches(child, slot),
        _ => false,
    }
}
