//! `EXPLAIN` plan-document rendering (ADR-064). Turns an
//! already-lowered [`PhysicalParsedStatement`] into a [`PlanDocument`] — a generic, backend-neutral
//! tree of [`PlanNode`]s (operator id/name/key-args/children, ADR-064's own wording) that is
//! **plan-only, side-effect-free**: this module reads nothing beyond what `stmt` already carries
//! (no read product, no `Catalog` id→name lookup, no execution) and writes nothing. `EXPLAIN
//! CREATE (…)` therefore performs no dictionary interning — a `CREATE` pattern's not-yet-catalogued
//! label/rel-type/prop-key name stays exactly as symbolic as [`crate::bind::BoundLabel::Unknown`]/
//! etc. already represent it (this module never resolves a name either way; `args` render whatever
//! typed field the physical operator already carries via `Debug`).
//!
//! **Why this is a flat `Vec<PlanNode>` per statement, not one merged tree**: a multi-segment query
//! (one or more `WITH` boundaries) has no single static operator connecting segment *N* to segment
//! *N+1* — the "`WITH`-segment fold" is an *apply*, run once per segment-*N* output row, entirely at
//! execution time (slice 13); nothing in [`crate::PhysicalQuery::segments`] itself represents that
//! join, so this renderer doesn't invent one either. `segments` here mirrors
//! [`crate::PhysicalQuery::segments`] 1:1, in order.
//!
//! **Why `VarLengthExpand` sometimes renders as `"VarLengthExpandInto"`**: that name is
//! *only* the plan-document label for a
//! variable-length step whose target is already bound (`PhysicalVarTarget::Node`/`Set`) — physically
//! it is the same [`crate::PhysicalOp::VarLengthExpand`] operator as the fresh-target
//! (`PhysicalVarTarget::Any`) case, not a separate operator type.

use std::collections::HashMap;
use std::fmt;
use std::time::Instant;

use grax_core::{StatementOutcome, Value};
use grax_traverse::Caps;

use crate::bind::{BoundLabel, BoundPropKey};
use crate::capability::{UNWIND_LIMITS_ID, UNWIND_PLAN_SHAPE_ID, UNWIND_SUBSET_ID};
use crate::node_grouping::checked_labels;
use crate::physical::{default_caps_for, PhysicalOp, PhysicalPlan, PhysicalVarTarget};
use crate::querylog::{log_query, QueryLogCtx};
use crate::statement::StatementModifier;
use crate::stored_count::stored_total;
use crate::{Expr, ExprKind, PhysicalParsedStatement, PhysicalStatement};

/// One rendered operator's key/value argument — e.g. `("label", "LabelId(1)")`,
/// `("direction", "Outgoing")`. `value` is already-formatted (`Debug` of whatever typed field the
/// physical operator carries) — see this module's top doc for why no id→name resolution happens
/// here.
pub type PlanArg = (String, String);

/// One node of a rendered plan tree. `id` is assigned in **pre-order** during a single top-to-bottom
/// walk of the physical plan (a node's own id is always smaller than every id in its `children`) —
/// stable and deterministic for a given physical plan, and the addressing scheme slice 17's
/// `PROFILE` per-node `{rows, work, time_coarse}` annotations will key off later (ADR-064).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PlanNode {
    pub id: usize,
    pub name: String,
    pub args: Vec<PlanArg>,
    pub children: Vec<PlanNode>,
}

impl PlanNode {
    fn write_indented(&self, f: &mut fmt::Formatter<'_>, depth: usize) -> fmt::Result {
        let indent = "  ".repeat(depth);
        if self.args.is_empty() {
            writeln!(f, "{indent}{}[{}]", self.name, self.id)?;
        } else {
            let args = self
                .args
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(", ");
            writeln!(f, "{indent}{}[{}]({args})", self.name, self.id)?;
        }
        for child in &self.children {
            child.write_indented(f, depth + 1)?;
        }
        Ok(())
    }
}

impl fmt::Display for PlanNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_indented(f, 0)
    }
}

/// A whole rendered [`PhysicalParsedStatement`]. `segments` mirrors
/// [`crate::PhysicalQuery::segments`] 1:1 for a `Query` (see this module's top doc); a `CreateIndex`/
/// `DropIndex` DDL statement renders as a single childless node (DDL bypasses the operator tree
/// entirely — there is nothing to nest).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PlanDocument {
    pub modifier: Option<StatementModifier>,
    pub segments: Vec<PlanNode>,
}

impl fmt::Display for PlanDocument {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(m) = self.modifier {
            writeln!(f, "{m:?}")?;
        }
        let multi = self.segments.len() > 1;
        for (i, segment) in self.segments.iter().enumerate() {
            if multi {
                writeln!(f, "Segment {i}:")?;
            }
            write!(f, "{segment}")?;
        }
        Ok(())
    }
}

fn arg(key: &str, value: impl fmt::Debug) -> PlanArg {
    (key.to_string(), format!("{value:?}"))
}

fn public_arg(key: &str, value: impl Into<String>) -> PlanArg {
    (key.to_owned(), value.into())
}

fn unwind_source_shape(source: &Expr) -> &'static str {
    match &source.kind {
        ExprKind::Parameter(_) => "parameter",
        ExprKind::PropertyAccess(base, _) if matches!(&base.kind, ExprKind::Variable(_)) => {
            "nested_unwind_map_field"
        }
        ExprKind::ListLiteral(_) => "list_literal",
        ExprKind::Variable(_) => "variable",
        _ => "expression",
    }
}

fn apply_unwind_args(source: &Expr, slot: crate::Slot, caps: Caps) -> Vec<PlanArg> {
    let mut args = vec![arg("slot", slot)];
    args.extend([
        public_arg("source_shape", unwind_source_shape(source)),
        public_arg(
            "capability_refs",
            format!("{UNWIND_SUBSET_ID},{UNWIND_LIMITS_ID},{UNWIND_PLAN_SHAPE_ID}"),
        ),
        public_arg("max_rows", caps.max_rows.to_string()),
        public_arg("max_unwind_list_len", caps.max_unwind_list_len.to_string()),
        public_arg("byte_policy_ref", UNWIND_LIMITS_ID),
        public_arg("work_policy_ref", UNWIND_LIMITS_ID),
    ]);
    args
}

/// Core-P6B sub-slice 4a: renders `child` (an `ApplyUnwind`'s own driving input, or a marker's own
/// self-contained generator) as a real child node when present -- shared by the `EmptyScan`/
/// `Unsupported`/`ApplyUnwind` arms below so none of them ever silently drops it.
fn render_driving_child(
    child: &Option<Box<PhysicalOp>>,
    next_id: &mut usize,
    caps: Caps,
) -> Vec<PlanNode> {
    match child {
        Some(c) => vec![render_op(c, next_id, caps)],
        None => vec![],
    }
}

/// Render residual predicates canonically for an index-seek plan. Execution retains the original
/// expressions (including source order and diagnostic spans); this copy exists only so ADR-085's
/// reordered-conjunction gate observes the same whole `EXPLAIN` document.
fn canonical_pushed_where_arg(key: &str, expressions: &[Expr]) -> PlanArg {
    fn erase_spans(expr: &mut Expr) {
        expr.span = crate::Span::new(0, 0);
        match &mut expr.kind {
            ExprKind::PropertyAccess(base, _) | ExprKind::LabelTest(base, _) => erase_spans(base),
            ExprKind::ListLiteral(items) => items.iter_mut().for_each(erase_spans),
            ExprKind::FunctionCall { args, .. } => args.iter_mut().for_each(erase_spans),
            ExprKind::Unary { expr, .. } | ExprKind::IsNull { expr, .. } => erase_spans(expr),
            ExprKind::Binary { lhs, rhs, .. } => {
                erase_spans(lhs);
                erase_spans(rhs);
            }
            ExprKind::InList { expr, list } => {
                erase_spans(expr);
                erase_spans(list);
            }
            ExprKind::Case {
                operand,
                branches,
                otherwise,
            } => {
                operand.iter_mut().for_each(|e| erase_spans(e));
                for (when, then) in branches {
                    erase_spans(when);
                    erase_spans(then);
                }
                otherwise.iter_mut().for_each(|e| erase_spans(e));
            }
            ExprKind::Literal(_)
            | ExprKind::Parameter(_)
            | ExprKind::Variable(_)
            | ExprKind::Wildcard => {}
        }
    }

    let mut rendered = expressions
        .iter()
        .cloned()
        .map(|mut expr| {
            erase_spans(&mut expr);
            format!("{expr:?}")
        })
        .collect::<Vec<_>>();
    rendered.sort();
    (key.to_string(), format!("[{}]", rendered.join(", ")))
}

/// Core-P6B sub-slice 1c: a stable label for `PhysicalOp::ApplySeek`'s `applied` field's own shape
/// — `lower_seed_scan` only ever produces one of these three variants for it.
fn applied_seek_kind(applied: &PhysicalOp) -> &'static str {
    match applied {
        PhysicalOp::IndexSeekScan { .. } => "IndexSeekScan",
        PhysicalOp::LabelScan { .. } => "LabelScan",
        PhysicalOp::AllNodesScan { .. } => "AllNodesScan",
        PhysicalOp::NodeByIdSeek { .. } => "NodeByIdSeek",
        _ => unreachable!("ApplySeek's applied anchor is always a seed scan"),
    }
}

/// Flattens `applied`'s own typed fields into `applied_*`-prefixed args, mirroring each variant's
/// own arg list above (`IndexSeekScan`/`LabelScan`/`AllNodesScan`) but never rendering it as a
/// second child — see the `PhysicalOp::ApplySeek` arm's own doc comment.
fn applied_seek_args(applied: &PhysicalOp) -> Vec<PlanArg> {
    match applied {
        PhysicalOp::IndexSeekScan {
            key,
            seek,
            residual_labels,
            slot,
            prop_filters,
            pushed_where,
            ..
        } => vec![
            arg("applied_slot", slot),
            arg("applied_key", key),
            arg("applied_predicate", seek),
            arg("applied_residual_labels", residual_labels),
            arg("applied_prop_filters", prop_filters),
            canonical_pushed_where_arg("applied_pushed_where", pushed_where),
        ],
        PhysicalOp::LabelScan {
            label,
            residual_labels,
            slot,
            prop_filters,
            pushed_where,
            ..
        } => vec![
            arg("applied_slot", slot),
            arg("applied_label", label),
            arg("applied_residual_labels", residual_labels),
            arg("applied_prop_filters", prop_filters),
            arg("applied_pushed_where", pushed_where),
        ],
        PhysicalOp::AllNodesScan {
            slot,
            prop_filters,
            pushed_where,
            ..
        } => vec![
            arg("applied_slot", slot),
            arg("applied_prop_filters", prop_filters),
            arg("applied_pushed_where", pushed_where),
        ],
        PhysicalOp::NodeByIdSeek {
            slot,
            ids,
            residual_labels,
            prop_filters,
            pushed_where,
            ..
        } => vec![
            arg("applied_slot", slot),
            arg("applied_ids", ids),
            arg("applied_residual_labels", residual_labels),
            arg("applied_prop_filters", prop_filters),
            canonical_pushed_where_arg("applied_pushed_where", pushed_where),
        ],
        _ => unreachable!("ApplySeek's applied anchor is always a seed scan"),
    }
}

fn next(next_id: &mut usize) -> usize {
    let id = *next_id;
    *next_id += 1;
    id
}

fn render_op(op: &PhysicalOp, next_id: &mut usize, caps: Caps) -> PlanNode {
    let id = next(next_id);
    match op {
        PhysicalOp::Unit { .. } => PlanNode {
            id,
            name: "Unit".to_string(),
            args: vec![],
            children: vec![],
        },
        // Core-P6B sub-slice 4a: `child`, when present, is a self-contained generator this segment
        // also opens with -- rendered as a real child node, honestly, never dropped.
        PhysicalOp::EmptyScan { child, .. } => PlanNode {
            id,
            name: "EmptyScan".to_string(),
            args: vec![],
            children: render_driving_child(child, next_id, caps),
        },
        PhysicalOp::Unsupported { reason, child, .. } => PlanNode {
            id,
            name: "Unsupported".to_string(),
            args: vec![arg("reason", reason)],
            children: render_driving_child(child, next_id, caps),
        },
        // Core-P6B sub-slice 4a: a real, honest node name -- never rendered as `PatternScan`/
        // `AllNodesScan`/etc. `source`/`slot` render via the same `arg(key, impl Debug)` contract
        // every other operator's own `Expr`/`Slot` fields already use.
        PhysicalOp::ApplyUnwind {
            source,
            slot,
            child,
            ..
        } => PlanNode {
            id,
            name: "ApplyUnwind".to_string(),
            args: apply_unwind_args(source, *slot, caps),
            children: render_driving_child(child, next_id, caps),
        },
        PhysicalOp::ResidualFilter {
            child,
            slot,
            labels,
            prop_filters,
            pushed_where,
            ..
        } => {
            let mut args = vec![arg("slot", slot)];
            if !labels.is_empty() {
                args.push(arg("labels", labels));
            }
            args.push(arg("prop_filters", prop_filters));
            args.push(arg("pushed_where", pushed_where));
            PlanNode {
                id,
                name: "ResidualFilter".to_string(),
                args,
                children: vec![render_op(child, next_id, caps)],
            }
        }
        PhysicalOp::AllNodesScan {
            slot,
            prop_filters,
            pushed_where,
            ..
        } => PlanNode {
            id,
            name: "AllNodesScan".to_string(),
            args: vec![
                arg("slot", slot),
                arg("prop_filters", prop_filters),
                arg("pushed_where", pushed_where),
            ],
            children: vec![],
        },
        PhysicalOp::NodeByIdSeek {
            slot,
            ids,
            residual_labels,
            prop_filters,
            pushed_where,
            ..
        } => PlanNode {
            id,
            name: "NodeByIdSeek".to_string(),
            args: vec![
                arg("slot", slot),
                arg("ids", ids),
                arg("residual_labels", residual_labels),
                arg("prop_filters", prop_filters),
                canonical_pushed_where_arg("pushed_where", pushed_where),
            ],
            children: vec![],
        },
        PhysicalOp::LabelScan {
            label,
            residual_labels,
            slot,
            prop_filters,
            pushed_where,
            ..
        } => PlanNode {
            id,
            name: "LabelScan".to_string(),
            args: vec![
                arg("slot", slot),
                arg("label", label),
                arg("residual_labels", residual_labels),
                arg("prop_filters", prop_filters),
                arg("pushed_where", pushed_where),
            ],
            children: vec![],
        },
        PhysicalOp::IndexSeekScan {
            key,
            seek,
            residual_labels,
            slot,
            prop_filters,
            pushed_where,
            ..
        } => PlanNode {
            id,
            name: "IndexSeekScan".to_string(),
            args: vec![
                arg("slot", slot),
                arg("key", key),
                arg("predicate", seek),
                arg("residual_labels", residual_labels),
                arg("prop_filters", prop_filters),
                canonical_pushed_where_arg("pushed_where", pushed_where),
            ],
            children: vec![],
        },
        // Core-P6B ADR-078/sub-slice 1c: `applied`'s own fields render as flattened `applied_*`
        // args on this one node, never as a second rendered child -- ADR-078's "never a right-hand
        // plan child" applies to `EXPLAIN`'s own shape too, and `Compiler::node_groups`' pre-order
        // parity with this function depends on `applied` never consuming an id/group of its own
        // (`crate::execute::Compiler::compile_applied_seek` destructures it directly, the same way).
        PhysicalOp::ApplySeek {
            child,
            applied,
            span: _,
        } => {
            let mut args = vec![arg("applied_kind", applied_seek_kind(applied))];
            args.extend(applied_seek_args(applied));
            PlanNode {
                id,
                name: "ApplySeek".to_string(),
                args,
                children: vec![render_op(child, next_id, caps)],
            }
        }
        PhysicalOp::Expand {
            child,
            from,
            to,
            edge,
            rel_type,
            direction,
            edge_prop_filters,
            edge_pushed_where,
            to_prop_filters,
            to_pushed_where,
            to_labels,
            ..
        } => PlanNode {
            id,
            name: "Expand".to_string(),
            args: vec![
                arg("from", from),
                arg("to", to),
                arg("edge", edge),
                arg("rel_type", rel_type),
                arg("direction", direction),
                arg("edge_prop_filters", edge_prop_filters),
                arg("edge_pushed_where", edge_pushed_where),
                arg("to_labels", to_labels),
                arg("to_prop_filters", to_prop_filters),
                arg("to_pushed_where", to_pushed_where),
            ],
            children: vec![render_op(child, next_id, caps)],
        },
        PhysicalOp::ExpandInto {
            child,
            from,
            target,
            edge,
            rel_type,
            direction,
            edge_prop_filters,
            edge_pushed_where,
            to_prop_filters,
            to_pushed_where,
            to_labels,
            ..
        } => PlanNode {
            id,
            name: "ExpandInto".to_string(),
            args: vec![
                arg("from", from),
                arg("target", target),
                arg("edge", edge),
                arg("rel_type", rel_type),
                arg("direction", direction),
                arg("edge_prop_filters", edge_prop_filters),
                arg("edge_pushed_where", edge_pushed_where),
                arg("to_labels", to_labels),
                arg("to_prop_filters", to_prop_filters),
                arg("to_pushed_where", to_pushed_where),
            ],
            children: vec![render_op(child, next_id, caps)],
        },
        PhysicalOp::VarLengthExpand {
            child,
            from,
            to,
            target,
            edge,
            edge_order,
            min,
            max,
            rel_type,
            direction,
            edge_prop_filters,
            edge_pushed_where,
            to_prop_filters,
            to_pushed_where,
            to_labels,
            ..
        } => {
            let name = match target {
                PhysicalVarTarget::Any => "VarLengthExpand",
                PhysicalVarTarget::Node(_) | PhysicalVarTarget::Set { .. } => "VarLengthExpandInto",
            };
            PlanNode {
                id,
                name: name.to_string(),
                args: vec![
                    arg("from", from),
                    arg("to", to),
                    arg("target", target),
                    arg("edge", edge),
                    arg("edge_order", edge_order),
                    arg("min", min),
                    arg("max", max),
                    arg("rel_type", rel_type),
                    arg("direction", direction),
                    arg("edge_prop_filters", edge_prop_filters),
                    arg("edge_pushed_where", edge_pushed_where),
                    arg("to_labels", to_labels),
                    arg("to_prop_filters", to_prop_filters),
                    arg("to_pushed_where", to_pushed_where),
                ],
                children: vec![render_op(child, next_id, caps)],
            }
        }
    }
}

fn render_physical_plan(plan: &PhysicalPlan, next_id: &mut usize, caps: Caps) -> PlanNode {
    match plan {
        // No separate wrapper node: `Scan` is a marker for "the pattern graph starts here," not a
        // real operator in its own right (see this module's top doc) — the wrapped `PhysicalOp`
        // tree's own root simply continues the same id sequence.
        PhysicalPlan::Scan(op) => render_op(op, next_id, caps),
        PhysicalPlan::Selection {
            input, predicate, ..
        } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "Filter".to_string(),
                args: vec![arg("predicate", predicate)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::Projection {
            input,
            items,
            distinct,
            ..
        } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "Projection".to_string(),
                args: vec![arg("distinct", distinct), arg("items", items)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::Aggregate {
            input,
            items,
            distinct,
            by_node,
            ..
        } => {
            let id = next(next_id);
            let mut args = vec![arg("distinct", distinct), arg("items", items)];
            if let Some(slot) = by_node {
                args.push(public_arg("grouped_by", "node"));
                // Whether a key is unique is found out when the statement runs.
                if !checked_labels(input, *slot).is_empty() {
                    args.push(public_arg("unique_key", "checked_at_run"));
                }
            }
            PlanNode {
                id,
                name: "Aggregate".to_string(),
                args,
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::OrderBy { input, items, .. } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "OrderBy".to_string(),
                args: vec![arg("items", items)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::Skip { input, expr, .. } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "Skip".to_string(),
                args: vec![arg("expr", expr)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::Limit { input, expr, .. } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "Limit".to_string(),
                args: vec![arg("expr", expr)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::Create { input, clause } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "Create".to_string(),
                args: vec![arg("clause", clause)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::SetProp { input, clause } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "SetProp".to_string(),
                args: vec![arg("clause", clause)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::Remove { input, clause } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "Remove".to_string(),
                args: vec![arg("clause", clause)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
        PhysicalPlan::Delete { input, clause } => {
            let id = next(next_id);
            PlanNode {
                id,
                name: "Delete".to_string(),
                args: vec![arg("clause", clause)],
                children: vec![render_physical_plan(input, next_id, caps)],
            }
        }
    }
}

/// Says on the first segment's aggregation that its counts are read, not counted: the operators
/// below it do not run.
fn mark_stored_count(plan: &PhysicalPlan, node: &mut PlanNode) {
    match plan {
        PhysicalPlan::Aggregate { input, items, .. } => {
            if stored_total(input, items).is_some() {
                node.args.push(public_arg("source", "stored totals"));
            }
        }
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. } => {
            if let Some(child) = node.children.first_mut() {
                mark_stored_count(input, child);
            }
        }
        _ => {}
    }
}

fn render_ddl(
    name: &str,
    label: &BoundLabel,
    prop: &BoundPropKey,
    next_id: &mut usize,
) -> PlanNode {
    let id = next(next_id);
    PlanNode {
        id,
        name: name.to_string(),
        args: vec![arg("label", label), arg("prop", prop)],
        children: vec![],
    }
}

/// Renders an already-lowered `stmt` into its [`PlanDocument`] — this module's only entry point.
/// Infallible and side-effect-free (this module's top doc): every value used to build `args` is
/// already sitting in `stmt`, so there is nothing left to fail or to write.
pub fn render_plan(stmt: &PhysicalParsedStatement) -> PlanDocument {
    render_plan_with_caps(stmt, default_caps_for(stmt))
}

/// Caps-aware plan renderer used by PROFILE and dispatch so an execution with caller-supplied
/// finite bounds reports those exact bounds. Kept crate-private: public callers use [`render_plan`]
/// and receive the statement's production defaults.
pub(crate) fn render_plan_with_caps(stmt: &PhysicalParsedStatement, caps: Caps) -> PlanDocument {
    let mut next_id = 0usize;
    let segments = match &stmt.statement {
        PhysicalStatement::Query(q) => {
            let mut segments: Vec<PlanNode> = q
                .segments
                .iter()
                .map(|p| render_physical_plan(p, &mut next_id, caps))
                .collect();
            if let (Some(plan), Some(node)) = (q.segments.first(), segments.first_mut()) {
                mark_stored_count(plan, node);
            }
            segments
        }
        PhysicalStatement::CreateIndex(c) => {
            vec![render_ddl("CreateIndex", &c.label, &c.prop, &mut next_id)]
        }
        PhysicalStatement::DropIndex(d) => {
            vec![render_ddl("DropIndex", &d.label, &d.prop, &mut next_id)]
        }
    };
    PlanDocument {
        modifier: stmt.modifier,
        segments,
    }
}

/// [`render_plan`] plus exactly one query-log event (ADR-038) — the smallest composition every
/// `EXPLAIN` lane (a read, a write, or DDL) shares, mirroring `grax-query::dispatch`'s own private
/// `render_and_log` (Phase 5 Slice 05f3), but `pub` so a caller outside this crate (Phase 6 Slice
/// 6a's `grax` embedded facade) can reach it: `log_query` itself is `pub(crate)`, so a caller that
/// cannot re-enter `dispatch`'s private helper still needs *some* public way to log a rendered
/// `EXPLAIN` exactly once. Never executes, never fails, so it always logs `Ok(0)` (a plan-only
/// render produces no rows) and always returns [`StatementOutcome::Plan`] — never a `Result`.
pub fn render_plan_logged(
    src: &str,
    physical: &PhysicalParsedStatement,
    params: &HashMap<String, Value>,
    ctx: QueryLogCtx<'_>,
) -> StatementOutcome {
    let start = Instant::now();
    let doc = render_plan(physical);
    log_query(src, params, physical, start.elapsed(), Ok(0), ctx);
    StatementOutcome::Plan { plan: doc.into() }
}
