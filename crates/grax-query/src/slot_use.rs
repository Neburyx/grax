//! How much of each pattern node an aggregation reads, for the price of following a relationship
//! to it.

use std::collections::BTreeMap;

use crate::ast::{Expr, ExprKind};
use crate::bind::Slot;
use crate::logical::{AggregateItem, PatternGraphPlan};
use crate::optimize::{referenced_slots, slots_read};

/// Ordered by cost: a slot takes the dearest use it has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SlotUse {
    /// Only its id and labels.
    Unread,
    /// Read once for each group it is the key of.
    KeyOnly,
    ReadPerRow,
}

/// The use of every node slot of `graph` under an aggregation of `items`. `residual` is the
/// predicate filtering the matched rows, if any; `grouped` is the node variable whose properties
/// are all the grouping keys, so they are read once a group; `None` if the rows are not grouped
/// that way.
pub(crate) fn slot_uses(
    graph: &PatternGraphPlan,
    residual: Option<&Expr>,
    items: &[AggregateItem],
    scope: &BTreeMap<String, Slot>,
    grouped: Option<&str>,
) -> BTreeMap<Slot, SlotUse> {
    let mut uses: BTreeMap<Slot, SlotUse> = graph
        .scans
        .iter()
        .map(|scan| (scan.slot, SlotUse::Unread))
        .collect();
    let mut mark = |slot: Slot, how: SlotUse| {
        if let Some(held) = uses.get_mut(&slot) {
            *held = (*held).max(how);
        }
    };
    for scan in &graph.scans {
        if !scan.prop_filters.is_empty() || !scan.pushed_where.is_empty() {
            mark(scan.slot, SlotUse::ReadPerRow);
        }
    }
    let scans = graph.scans.iter().flat_map(|scan| {
        let inline = scan.prop_filters.iter().map(|(_, value)| value);
        inline.chain(&scan.pushed_where)
    });
    let relationships = graph.relationships.iter().flat_map(|rel| {
        let inline = rel.prop_filters.iter().map(|(_, value)| value);
        inline.chain(&rel.pushed_where)
    });
    for filter in scans.chain(relationships).chain(residual) {
        for slot in referenced_slots(filter, scope) {
            mark(slot, SlotUse::ReadPerRow);
        }
    }
    let key = grouped.and_then(|name| scope.get(name)).copied();
    for item in items {
        if item.is_aggregate {
            // Counting a variable takes no more than the row holding it.
            if !counts_a_variable(&item.expr) {
                for slot in slots_read(&item.expr, scope) {
                    mark(slot, SlotUse::ReadPerRow);
                }
            }
            continue;
        }
        for slot in slots_read(&item.expr, scope) {
            let how = if key == Some(slot) {
                SlotUse::KeyOnly
            } else {
                SlotUse::ReadPerRow
            };
            mark(slot, how);
        }
    }
    uses
}

fn counts_a_variable(expr: &Expr) -> bool {
    matches!(&expr.kind, ExprKind::FunctionCall { name, args }
        if name == "count" && matches!(args.as_slice(), [a] if matches!(a.kind, ExprKind::Variable(_))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical::{LogicalPlan, LogicalStatement};
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use SlotUse::{KeyOnly, ReadPerRow, Unread};

    /// The uses of the named nodes of `text`'s one aggregation.
    fn uses(db: &Database, text: &str, grouped: Option<&str>, names: &[&str]) -> Vec<SlotUse> {
        let parsed = crate::parser::parse_statement(text).unwrap();
        let catalog = db.catalog().unwrap();
        let bound = crate::bind::bind_statement(&parsed, &catalog).unwrap();
        let crate::bind::BoundStatement::Query(query) = &bound.statement else {
            panic!("a query");
        };
        let scopes: Vec<_> = query.segments.iter().map(|s| s.scope.clone()).collect();
        let logical = crate::logical::lower_statement(&bound);
        let LogicalStatement::Query(query) =
            crate::optimize::push_down_filters(logical, &scopes).statement
        else {
            panic!("a query");
        };
        let mut plan = &query.segments[0];
        while let LogicalPlan::OrderBy { input, .. } | LogicalPlan::Limit { input, .. } = plan {
            plan = input;
        }
        let LogicalPlan::Aggregate { input, items, .. } = plan else {
            panic!("an aggregation: {plan:?}");
        };
        let (input, residual) = match input.as_ref() {
            LogicalPlan::Selection {
                input, predicate, ..
            } => (input.as_ref(), Some(predicate)),
            other => (other, None),
        };
        let LogicalPlan::PatternScan(graph) = input else {
            panic!("a pattern: {input:?}");
        };
        let all = slot_uses(graph, residual, items, &scopes[0], grouped);
        names.iter().map(|name| all[&scopes[0][*name]]).collect()
    }

    #[test]
    fn a_node_is_key_only_when_nothing_else_reads_it() {
        let target = TemporaryDatabaseTarget::reserve("slot-use").unwrap();
        let authority = TemporaryCleanupAuthority::new(target);
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let of = |text: &str, grouped| uses(db, text, grouped, &["t", "g"]);
        let pattern = "MATCH (t:Title)-[:IN_GENRE]->(g:Genre)";

        let rating = format!("{pattern} RETURN g.name, count(*), avg(t.rating)");
        assert_eq!(of(&rating, Some("g")), [ReadPerRow, KeyOnly]);
        // Without grouping by node, the key is read for every row.
        assert_eq!(of(&rating, None), [ReadPerRow, ReadPerRow]);

        let counted = format!("{pattern} RETURN g.name, count(t) ORDER BY g.name LIMIT 3");
        assert_eq!(of(&counted, Some("g")), [Unread, KeyOnly]);
        let ids = format!("{pattern} RETURN g.name, max(id(t) + 1), min(id(t))");
        assert_eq!(of(&ids, Some("g")), [Unread, KeyOnly]);

        for text in [
            format!("{pattern} WHERE g.name <> 'x' RETURN g.name, count(*)"),
            format!("{pattern} WHERE g.name <> t.name RETURN g.name, count(*)"),
            format!("{pattern} RETURN g.name, count(g.name)"),
            "MATCH (t:Title)-[:IN_GENRE]->(g:Genre {name: 'x'}) RETURN g.name, count(*)".into(),
        ] {
            assert_eq!(of(&text, Some("g"))[1], ReadPerRow, "{text}");
        }

        drop(borrowed);
        owned.close().unwrap();
    }
}
