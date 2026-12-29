//! Recognizes the `WHERE` conditions that name a node by its id, and the patterns whose walk may
//! start at such a node.

use std::collections::{HashMap, HashSet};

use grax_core::Value;
use grax_traverse::IdCondition;

use crate::ast::{BinaryOp, Expr, ExprKind};
use crate::bind::{BoundPropKey, Slot};
use crate::logical::PatternGraphPlan;
use crate::optimize::{
    collect_variable_names, known, list_source, value_source_candidate, ListSource, ValueSource,
};

/// Where one condition of a lookup by id takes its ids from.
#[derive(Clone, Debug)]
pub enum IdSource {
    /// `id(n) = value`
    Equals(ValueSource),
    /// `id(n) IN list`
    In(ListSource),
}

impl IdSource {
    /// The condition with its values borrowed from the plan and from `params`.
    pub(crate) fn condition<'t>(&'t self, params: &'t HashMap<String, Value>) -> IdCondition<'t> {
        // What has no value, or is no list, allows no node.
        const NONE: &Value = &Value::Null;
        match self {
            Self::Equals(value) => IdCondition::Equals(known(value, params).unwrap_or(NONE)),
            Self::In(list) => match list.values(params) {
                Some(items) => IdCondition::AnyOf(Box::new(items.iter())),
                None => IdCondition::In(NONE),
            },
        }
    }

    /// The names of the parameters the condition reads.
    pub(crate) fn parameters(&self) -> impl Iterator<Item = &String> {
        let sources = match self {
            Self::Equals(value) | Self::In(ListSource::Whole(value)) => std::slice::from_ref(value),
            Self::In(ListSource::Items(items)) => items,
        };
        sources.iter().filter_map(|source| match source {
            ValueSource::Parameter(name) => Some(name),
            ValueSource::Literal(_) | ValueSource::Correlated(_) => None,
        })
    }
}

/// What `id(n)` is compared with, whatever that is.
enum Compared<'e> {
    Equal(&'e Expr),
    Among(&'e Expr),
}

fn is_id_of_variable(expr: &Expr) -> bool {
    matches!(&expr.kind, ExprKind::FunctionCall { name, args }
        if name == "id" && matches!(args.as_slice(), [arg] if matches!(arg.kind, ExprKind::Variable(_))))
}

/// `id(n) = other`, either side first, or `id(n) IN other`.
fn id_comparison(expr: &Expr) -> Option<Compared<'_>> {
    match &expr.kind {
        ExprKind::Binary {
            op: BinaryOp::Eq,
            lhs,
            rhs,
        } if is_id_of_variable(lhs) => Some(Compared::Equal(rhs)),
        ExprKind::Binary {
            op: BinaryOp::Eq,
            lhs,
            rhs,
        } if is_id_of_variable(rhs) => Some(Compared::Equal(lhs)),
        ExprKind::InList { expr, list } if is_id_of_variable(expr) => Some(Compared::Among(list)),
        _ => None,
    }
}

/// The ids a condition allows, when what `id(n)` is compared with is a literal or a parameter, or
/// for `IN` a written list of them. The condition must name no variable but its node.
pub(crate) fn id_source(condition: &Expr) -> Option<IdSource> {
    match id_comparison(condition)? {
        Compared::Equal(value) => {
            value_source_candidate(value).map(|value| IdSource::Equals(value.into_value_source()))
        }
        Compared::Among(list) => list_source(list).map(IdSource::In),
    }
}

/// The node a walk of `graph` can start from by its id: one compared for equality before one with
/// only `IN`, then the first written.
pub(crate) fn id_start(graph: &PatternGraphPlan) -> Option<Slot> {
    // A lookup takes no rows from below, so it cannot follow an opening `UNWIND`. A pattern with
    // an unknown name matches nothing.
    if graph.driving.is_some() || graph.has_unknown_name() || !walk_may_start_by_id(graph) {
        return None;
    }
    let found = graph.scans.iter().flat_map(|scan| {
        let sources = scan.pushed_where.iter().filter_map(id_source);
        sources.map(move |source| (matches!(source, IdSource::In(_)), scan.slot))
    });
    found.min().map(|(_, slot)| slot)
}

/// Whether the walk of a pattern may start at a node found by its id instead of where it starts
/// otherwise.
///
/// An inline property value that names a variable is checked during the walk and needs that node
/// bound first. A range that is empty reads nothing below it, so with two variable-length
/// relationships another start could hide, or raise, the other one's path length error.
pub fn walk_may_start_by_id(graph: &PatternGraphPlan) -> bool {
    let fixed = |(_, value): &(BoundPropKey, Expr)| {
        let mut names = HashSet::new();
        collect_variable_names(value, &mut names);
        names.is_empty()
    };
    let nodes = graph.scans.iter().flat_map(|scan| &scan.prop_filters);
    let edges = graph.relationships.iter().flat_map(|rel| &rel.prop_filters);
    let ranges = graph
        .relationships
        .iter()
        .filter(|rel| rel.var_length.is_some());
    nodes.chain(edges).all(fixed) && ranges.count() <= 1
}

#[cfg(test)]
mod tests {
    use super::{id_source, IdSource};
    use crate::{lex, parse_expr};

    fn source(condition: &str) -> Option<IdSource> {
        let tokens = lex(condition).expect("a condition");
        id_source(&parse_expr(&tokens).expect("a condition"))
    }

    #[test]
    fn a_node_id_compared_with_a_literal_a_parameter_or_a_list_of_them_is_recognised() {
        for (condition, parameters, list) in [
            ("id(n) = 7", vec![], false),
            ("$x = id(n)", vec!["x"], false),
            ("id(n) = $x", vec!["x"], false),
            ("id(n) IN $xs", vec!["xs"], true),
            ("id(n) IN [1, $x, 2, $y]", vec!["x", "y"], true),
            ("id(n) IN []", vec![], true),
        ] {
            let found = source(condition).unwrap_or_else(|| panic!("{condition}"));
            assert_eq!(matches!(found, IdSource::In(_)), list, "{condition}");
            let named: Vec<_> = found.parameters().collect();
            assert_eq!(named, parameters, "{condition}");
        }
    }

    #[test]
    fn any_other_condition_is_not() {
        for condition in [
            "id(n) <> 7",
            "id(n) < 7",
            "id(n) + 0 = 7",
            "id(n) = 3 + 4",
            "id(n) = -1",
            "coalesce(id(n), 0) = 7",
            "id(n) = row.id",
            "id(n) IN xs",
            "id(n) IN [1, n.x]",
            "7 IN [id(n)]",
            "id(a) = id(b)",
            "id(n) = 7 OR id(n) = 8",
            "NOT id(n) = 7",
            "n.id = 7",
            "labels(n) = $x",
        ] {
            assert!(source(condition).is_none(), "{condition}");
        }
    }
}
