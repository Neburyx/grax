//! The evaluator: its own matching and writing, sharing no code with the planner, the binder, the
//! executor or the indexes.

use std::collections::BTreeMap;

use grax::ErrorCode;

use crate::*;

/// Variable-length paths over many relationships give rows without end; such a statement is
/// left out before the store is asked.
const MOST_ROWS: usize = 2000;

#[derive(Clone)]
pub struct Row {
    pub nodes: [Option<usize>; 5],
    pub x: V,
    pub rels: BTreeMap<usize, usize>,
    pub used: Vec<usize>,
}

impl Default for Row {
    fn default() -> Row {
        Row {
            nodes: [None; 5],
            x: V::Null,
            rels: BTreeMap::new(),
            used: Vec::new(),
        }
    }
}

impl Graph {
    pub fn value(&self, row: &Row, operand: &Operand) -> V {
        match operand {
            Operand::Lit(v) => v.clone(),
            Operand::Prop(var, key) => row.nodes[*var]
                .and_then(|n| self.nodes[n].as_ref())
                .and_then(|n| n.props.get(key).cloned())
                .unwrap_or(V::Null),
            // Nodes sort by identity, which grows with the order of creation.
            Operand::Node(var) => row.nodes[*var].map_or(V::Null, |n| V::Int(n as i64)),
            Operand::Scalar => row.x.clone(),
        }
    }

    pub fn holds(&self, row: &Row, cond: &Cond) -> Option<bool> {
        let node = |v: usize| row.nodes[v].and_then(|n| self.nodes[n].as_ref());
        match cond {
            Cond::Compare(l, op, r) => {
                let (l, r) = (self.value(row, l), self.value(row, r));
                (l != V::Null && r != V::Null).then(|| (l == r) == (*op == "="))
            }
            Cond::HasLabel(v, label) => Some(node(*v)?.labels.contains(label)),
            Cond::HasType(r, ty) => Some(self.rels[*row.rels.get(r)?].as_ref()?.ty == *ty),
            Cond::NotNull(v, key) => Some(node(*v)?.props.contains_key(key)),
            Cond::Not(c) => self.holds(row, c).map(|b| !b),
            Cond::Either(a, b) => match (self.holds(row, a), self.holds(row, b)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
            Cond::Both(a, b) => match (self.holds(row, a), self.holds(row, b)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
        }
    }

    /// The pattern's node constraints and the `WHERE`, checked once the whole clause is bound.
    pub fn accepts(&self, row: &Row, clause: &Clause) -> bool {
        let pattern = clause
            .paths
            .iter()
            .flat_map(|p| std::iter::once(&p.start).chain(p.hops.iter().map(|(_, n)| n)));
        for pat in pattern {
            let Some(node) = row.nodes[pat.var].and_then(|n| self.nodes[n].as_ref()) else {
                return false;
            };
            if !pat.labels.iter().all(|l| node.labels.contains(l)) {
                return false;
            }
            for (key, operand) in &pat.map {
                let value = self.value(row, operand);
                if value == V::Null || node.props.get(key) != Some(&value) {
                    return false;
                }
            }
        }
        clause
            .filter
            .as_ref()
            .is_none_or(|c| self.holds(row, c) == Some(true))
    }

    /// Every relationship `pat` can take from `node`, with the far node; a self-loop once.
    pub fn steps(&self, row: &Row, node: usize, pat: &RelPat) -> Vec<(usize, usize)> {
        let mut found = Vec::new();
        for (id, rel) in self.rels.iter().enumerate() {
            let Some(rel) = rel else { continue };
            let other = if rel.from == node && pat.arrow != '<' {
                rel.to
            } else if rel.to == node && pat.arrow != '>' {
                rel.from
            } else {
                continue;
            };
            if pat.ty.is_some_and(|ty| ty != rel.ty)
                || pat
                    .w
                    .is_some_and(|w| rel.props.get("w") != Some(&V::Int(w)))
                || row.used.contains(&id)
            {
                continue;
            }
            found.push((id, other));
        }
        found
    }

    pub fn match_clause(&self, row: &Row, clause: &Clause, out: &mut Vec<Row>) {
        self.match_path(row, clause, 0, 0, None, out);
    }

    pub fn bind(row: &Row, var: usize, node: usize) -> Option<Row> {
        match row.nodes[var] {
            Some(bound) if bound != node => None,
            _ => {
                let mut row = row.clone();
                row.nodes[var] = Some(node);
                Some(row)
            }
        }
    }

    /// Path `p`, hop `h`, standing at `at`; `None` before the path's first node is chosen.
    pub fn match_path(
        &self,
        row: &Row,
        clause: &Clause,
        p: usize,
        h: usize,
        at: Option<usize>,
        out: &mut Vec<Row>,
    ) {
        if out.len() > MOST_ROWS {
            return;
        }
        let Some(path) = clause.paths.get(p) else {
            if self.accepts(row, clause) {
                out.push(row.clone());
            }
            return;
        };
        let Some(at) = at else {
            for (id, node) in self.nodes.iter().enumerate() {
                if let (Some(_), Some(next)) = (node, Self::bind(row, path.start.var, id)) {
                    self.match_path(&next, clause, p, 0, Some(id), out);
                }
            }
            return;
        };
        let Some((rel, to)) = path.hops.get(h) else {
            self.match_path(row, clause, p + 1, 0, None, out);
            return;
        };
        match rel.range {
            None => {
                for (id, other) in self.steps(row, at, rel) {
                    let Some(mut next) = Self::bind(row, to.var, other) else {
                        continue;
                    };
                    if let Some(name) = rel.name {
                        if next.rels.insert(name, id).is_some_and(|old| old != id) {
                            continue;
                        }
                    }
                    next.used.push(id);
                    self.match_path(&next, clause, p, h + 1, Some(other), out);
                }
            }
            Some(range) => self.walk(row, clause, p, h, at, 0, range, out),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn walk(
        &self,
        row: &Row,
        clause: &Clause,
        p: usize,
        h: usize,
        at: usize,
        depth: usize,
        range: (usize, usize),
        out: &mut Vec<Row>,
    ) {
        let (rel, to) = &clause.paths[p].hops[h];
        if depth >= range.0 {
            if let Some(next) = Self::bind(row, to.var, at) {
                self.match_path(&next, clause, p, h + 1, Some(at), out);
            }
        }
        if depth < range.1 {
            for (id, other) in self.steps(row, at, rel) {
                let mut next = row.clone();
                next.used.push(id);
                self.walk(&next, clause, p, h, other, depth + 1, range, out);
            }
        }
    }

    /// Runs the statement over this graph: the sorted rows it returns and whether any row reached
    /// its end. `Err` is the error the statement must fail with. `reverse` takes the rows in the other order, to find
    /// statements whose outcome depends on it.
    pub fn evaluate(
        &mut self,
        stmt: &Stmt,
        reverse: bool,
    ) -> Result<(Vec<Vec<V>>, bool), ErrorCode> {
        let mut rows = vec![Row::default()];
        for part in &stmt.parts {
            for clause in &part.clauses {
                let mut next = Vec::new();
                for row in &mut rows {
                    row.used.clear();
                    self.match_clause(row, clause, &mut next);
                }
                rows = next;
                if rows.len() > MOST_ROWS {
                    self.huge = true;
                    return Ok((Vec::new(), false));
                }
            }
            if reverse {
                rows.reverse();
            }
            self.write(&part.writes, &mut rows)?;
            if let Some(with) = &part.with {
                rows = self.project(with, &rows);
            }
        }
        Ok((self.returned(stmt, &rows), !rows.is_empty()))
    }

    pub fn project(&mut self, with: &With, rows: &[Row]) -> Vec<Row> {
        // Nodes compare by identity, which for two nodes of one `CREATE` no rule fixes.
        let by_identity = matches!(with.function, Some(("max" | "min", _)))
            || with.order.iter().any(|o| matches!(o, Operand::Node(_)));
        let created = |n: &Option<usize>| {
            n.and_then(|n| self.nodes[n].as_ref())
                .is_some_and(|n| !n.props.contains_key("uid"))
        };
        if by_identity && rows.len() > 1 && rows.iter().any(|r| r.nodes.iter().any(created)) {
            self.tied = true;
        }
        let mut out: Vec<Row> = Vec::new();
        for row in rows {
            let mut next = Row::default();
            for &(from, to) in &with.nodes {
                next.nodes[to] = row.nodes[from];
            }
            next.rels = row.rels.clone();
            next.rels.retain(|name, _| with.rels.contains(name));
            if let Some((v, key)) = with.scalar {
                next.x = self.value(row, &Operand::Prop(v, key));
            }
            if let Some((_, v)) = with.function {
                next.nodes[FUNCTION_NODE] = row.nodes[v];
            }
            if with.aggregates() {
                let extreme = match with.function {
                    Some((f @ ("max" | "min"), _)) => Some(f),
                    _ => None,
                };
                let same = out.iter_mut().find(|r| {
                    r.nodes[..4] == next.nodes[..4]
                        && r.rels == next.rels
                        && r.x == next.x
                        && (extreme.is_some() || r.nodes[4] == next.nodes[4])
                });
                if let Some(group) = same {
                    // Nodes compare by identity, which grows with the order of creation.
                    let (a, b) = (group.nodes[4], next.nodes[4]);
                    group.nodes[4] = match extreme {
                        Some("max") => a.max(b),
                        Some(_) => a.min(b),
                        None => a,
                    };
                    continue;
                }
            }
            out.push(next);
        }
        let key = |graph: &Graph, row: &Row| {
            let part = |o| {
                let value = graph.value(row, o);
                (value == V::Null, value)
            };
            with.order.iter().map(part).collect::<Vec<_>>()
        };
        out.sort_by_cached_key(|row| key(self, row));
        if let Some(limit) = with.limit.filter(|&l| l < out.len()) {
            self.tied |= key(self, &out[limit - 1]) == key(self, &out[limit]);
            out.truncate(limit);
        }
        if let Some(filter) = &with.filter {
            out.retain(|row| self.holds(row, filter) == Some(true));
        }
        out
    }

    /// Applies the writes to every row, clause by clause. `Err` is the error the statement must fail with.
    pub fn write(&mut self, writes: &[Write], rows: &mut [Row]) -> Result<(), ErrorCode> {
        for write in writes {
            // What this clause has given each property: two values would make the order count.
            let mut given: BTreeMap<(usize, &str), V> = BTreeMap::new();
            for row in rows.iter_mut() {
                let target = |v: &usize| row.nodes[*v];
                match write {
                    Write::Set(a, key, operand, plus_one) => {
                        let mut value = self.value(row, operand);
                        if *plus_one {
                            value = match value {
                                V::Int(i) => V::Int(i + 1),
                                V::Null => V::Null,
                                V::List(_) => return Err(ErrorCode::TypeError),
                            };
                        }
                        if let Some(node) = target(a) {
                            let other = given.insert((node, key), value.clone());
                            self.tied |= other.is_some_and(|other| other != value);
                        }
                        self.set(target(a), key, value);
                    }
                    Write::Merge(a, key, value) => self.set(target(a), key, V::Int(*value)),
                    Write::Remove(a, key) => self.set(target(a), key, V::Null),
                    Write::SetRel(r, value) => {
                        if let Some(rel) = row.rels.get(r).and_then(|&r| self.rels[r].as_mut()) {
                            rel.props.insert("w", V::Int(*value));
                        }
                    }
                    Write::SetLabel(a, label) | Write::RemoveLabel(a, label) => {
                        if let Some(node) = target(a).and_then(|n| self.nodes[n].as_mut()) {
                            if matches!(write, Write::SetLabel(..)) {
                                node.labels.insert(label);
                            } else {
                                node.labels.remove(label);
                            }
                        }
                    }
                    Write::Declare(a, label, k) => {
                        let end = End::New(vec![label], vec![("k", Operand::Lit(V::Int(*k)))]);
                        let created = self.create(row, &end);
                        row.nodes[*a] = created;
                    }
                    Write::DeleteRel(r) => {
                        if let Some(&r) = row.rels.get(r) {
                            self.rels[r] = None;
                        }
                    }
                    Write::Delete(a, detach) => {
                        let Some(n) = target(a) else { continue };
                        for rel in &mut self.rels {
                            if rel.as_ref().is_some_and(|r| r.from == n || r.to == n) {
                                if !detach {
                                    return Err(ErrorCode::NodeHasEdges);
                                }
                                *rel = None;
                            }
                        }
                        self.nodes[n] = None;
                    }
                    Write::Create(from, to) => {
                        // Nothing is created from a node that the row does not have.
                        let Some(from) = self.create(row, from) else {
                            continue;
                        };
                        if let Some((to, ty)) = to {
                            let Some(to) = self.create(row, to) else {
                                continue;
                            };
                            self.rels.push(Some(Rel {
                                ty,
                                from,
                                to,
                                props: Props::new(),
                            }));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub fn set(&mut self, node: Option<usize>, key: &'static str, value: V) {
        if let Some(node) = node.and_then(|n| self.nodes[n].as_mut()) {
            match value {
                V::Null => node.props.remove(key),
                value => node.props.insert(key, value),
            };
        }
    }

    pub fn create(&mut self, row: &Row, end: &End) -> Option<usize> {
        match end {
            End::Bound(v) => row.nodes[*v],
            End::New(labels, map) => {
                let mut node = Node {
                    labels: labels.iter().copied().collect(),
                    props: Props::new(),
                };
                for (key, operand) in map {
                    let value = self.value(row, operand);
                    if value != V::Null {
                        node.props.insert(key, value);
                    }
                }
                self.nodes.push(Some(node));
                Some(self.nodes.len() - 1)
            }
        }
    }

    pub fn returned(&self, stmt: &Stmt, rows: &[Row]) -> Vec<Vec<V>> {
        if stmt.returns.is_empty() && stmt.rel_returns.is_empty() {
            return Vec::new();
        }
        let mut out: Vec<Vec<V>> = rows
            .iter()
            .map(|row| {
                let nodes = stmt.returns.iter().map(|o| self.value(row, o));
                let rels = stmt.rel_returns.iter().map(|r| {
                    row.rels
                        .get(r)
                        .and_then(|&r| self.rels[r].as_ref()?.props.get("eid").cloned())
                        .unwrap_or(V::Null)
                });
                nodes.chain(rels).collect()
            })
            .collect();
        out.sort();
        out
    }
}

/// The evaluator against the server on statements written out.
#[test]
fn written_statements_agree_with_the_model() {
    let node = |var, labels: &[&'static str]| NodePat {
        var,
        labels: labels.to_vec(),
        map: Vec::new(),
    };
    let hop = |name, range| RelPat {
        name,
        ty: Some("R"),
        arrow: '>',
        range,
        w: None,
    };
    let part = |start, hops, writes, with| Part {
        clauses: vec![Clause {
            paths: vec![PathPat { start, hops }],
            filter: None,
        }],
        writes,
        with,
    };
    let uid = |var| Operand::Prop(var, "uid");
    let statement = |parts, returns| Stmt {
        parts,
        returns,
        rel_returns: Vec::new(),
    };
    let ends = || vec![uid(0), uid(1)];
    let one = |range| vec![(hop(None, range), node(1, &[]))];
    let sorted = With {
        nodes: vec![(0, 1)],
        count: true,
        order: vec![Operand::Node(1)],
        limit: Some(2),
        ..With::default()
    };
    let statements = [
        statement(vec![part(node(0, &["A"]), one(None), vec![], None)], ends()),
        statement(
            vec![part(node(0, &[]), one(Some((0, 2))), vec![], None)],
            ends(),
        ),
        statement(
            vec![
                part(node(0, &[]), vec![], vec![], Some(sorted)),
                part(node(1, &[]), vec![], vec![], None),
            ],
            vec![uid(1)],
        ),
        statement(
            vec![part(
                node(0, &["A"]),
                vec![],
                vec![
                    Write::Set(0, "k", Operand::Lit(V::Int(2)), false),
                    Write::SetLabel(0, "X"),
                    Write::Remove(0, "j"),
                ],
                None,
            )],
            vec![],
        ),
        statement(
            vec![part(
                node(0, &[]),
                one(None),
                vec![Write::Create(End::Bound(1), Some((End::Bound(0), "S")))],
                None,
            )],
            vec![],
        ),
        statement(
            vec![part(
                node(0, &["B"]),
                vec![],
                vec![Write::Delete(0, true)],
                None,
            )],
            vec![],
        ),
    ];
    let mut rng = Rng(3);
    for _ in 0..4 {
        let mut graph = random_graph(&mut rng);
        let store = Store::new(&INDEXES, &graph);
        for stmt in &statements {
            let text = stmt.text();
            let (rows, _) = graph.evaluate(stmt, false).expect("no refused delete");
            let got = store.run(&text).unwrap_or_else(|e| panic!("{e:?}: {text}"));
            if !stmt.returns.is_empty() {
                assert_eq!(got, rows, "{text}");
            }
            assert_eq!(store.canonical(&graph), graph.canonical(), "{text}");
        }
        store.close();
    }
}
