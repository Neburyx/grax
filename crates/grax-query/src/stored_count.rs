//! Which `count` aggregations are answered from the totals that every write keeps, without
//! walking the graph. `execute` and `explain` both ask here, so a plan says what runs.

use grax_core::{Direction, LabelId, RelTypeId};

use crate::ast::ExprKind;
use crate::bind::BoundRelType;
use crate::logical::AggregateItem;
use crate::physical::{PhysicalOp, PhysicalPlan};

/// The one total that every item of a qualifying aggregation equals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Total {
    Nodes,
    Label(LabelId),
    Relationships,
    RelType(RelTypeId),
}

/// The total answering an aggregation of `items` over `input`, if one does. It holds only where
/// `input` is all that drives the aggregation: the statement's first segment.
pub(crate) fn stored_total(input: &PhysicalPlan, items: &[AggregateItem]) -> Option<Total> {
    let PhysicalPlan::Scan(op) = input else {
        return None;
    };
    // The pattern is all that is in scope, and none of its variables can be NULL, so counting one
    // of them counts the rows.
    let counts_rows = |item: &AggregateItem| {
        matches!(&item.expr.kind, ExprKind::FunctionCall { name, args }
            if name == "count"
                && matches!(args.as_slice(), [arg]
                    if matches!(arg.kind, ExprKind::Wildcard | ExprKind::Variable(_))))
    };
    if !items.iter().all(counts_rows) {
        return None;
    }
    match op {
        PhysicalOp::LabelScan {
            label,
            residual_labels,
            prop_filters,
            pushed_where,
            ..
        } if residual_labels.is_empty() && prop_filters.is_empty() && pushed_where.is_empty() => {
            Some(Total::Label(*label))
        }
        PhysicalOp::AllNodesScan { .. } if unfiltered_scan(op).is_some() => Some(Total::Nodes),
        // It reads only the nodes it names, which no stored total counts.
        PhysicalOp::NodeByIdSeek { .. } => None,
        PhysicalOp::Expand {
            child,
            from,
            to,
            rel_type,
            // Undirected, a relationship matches twice and a self-loop once: no total says that.
            direction: Direction::Outgoing | Direction::Incoming,
            edge_prop_filters,
            edge_pushed_where,
            to_prop_filters,
            to_pushed_where,
            to_labels,
            ..
        } if unfiltered_scan(child) == Some(from.0)
            && from != to
            && edge_prop_filters.is_empty()
            && edge_pushed_where.is_empty()
            && to_prop_filters.is_empty()
            && to_pushed_where.is_empty()
            && to_labels.is_empty() =>
        {
            match rel_type {
                BoundRelType::Any => Some(Total::Relationships),
                BoundRelType::Known(ty) => Some(Total::RelType(*ty)),
                BoundRelType::Unknown(_) => None,
            }
        }
        _ => None,
    }
}

/// The slot of a scan over every node with nothing to check.
fn unfiltered_scan(op: &PhysicalOp) -> Option<usize> {
    match op {
        PhysicalOp::AllNodesScan {
            slot,
            prop_filters,
            pushed_where,
            ..
        } if prop_filters.is_empty() && pushed_where.is_empty() => Some(slot.0),
        PhysicalOp::NodeByIdSeek { .. } => None,
        _ => None,
    }
}

/// The operators below a qualifying aggregation: compiled to nothing, but still rows of the plan.
pub(crate) fn skipped_operators(total: Total) -> usize {
    match total {
        Total::Nodes | Total::Label(_) => 1,
        Total::Relationships | Total::RelType(_) => 2,
    }
}
