//! Random statements over a graph, mostly ones that match something.

use crate::*;

pub struct Gen<'a> {
    pub rng: &'a mut Rng,
    pub graph: &'a Graph,
    /// The node each variable is likely to mean, so that patterns often match.
    pub witness: [usize; 4],
    pub bound: Vec<usize>,
    pub carried: Vec<usize>,
    pub names: Vec<usize>,
    pub next_name: usize,
    pub writes: bool,
    pub has_x: bool,
    pub has_m: bool,
    /// A variable and the property of it that an earlier part wrote under a new name.
    pub fresh: Option<(usize, &'static str)>,
}

impl Gen<'_> {
    pub fn witness_value(&mut self, var: usize, key: &'static str) -> V {
        let node = self.graph.nodes[self.witness[var]].as_ref();
        match node.and_then(|n| n.props.get(key)) {
            Some(value) if self.rng.chance(85) => value.clone(),
            _ => V::Int(self.rng.below(3) as i64),
        }
    }

    pub fn node(&mut self, var: usize) -> NodePat {
        let again = self.bound.contains(&var);
        let mut labels = Vec::new();
        let witness = self.graph.nodes[self.witness[var]].as_ref();
        for label in witness.map_or_else(Vec::new, |n| n.labels.iter().copied().collect()) {
            if self.rng.chance(if again { 20 } else { 30 }) {
                labels.push(label);
            }
        }
        if self.rng.chance(4) {
            labels.push(self.rng.pick(&LABELS));
            labels.dedup();
        }
        let mut map = Vec::new();
        let mut from = Vec::new();
        if self.has_m {
            from.push(Operand::Prop(FUNCTION_NODE, self.rng.pick(&["k", "j"])));
        }
        if self.has_x {
            from.push(Operand::Scalar);
        }
        from.extend(self.fresh.map(|(v, key)| Operand::Prop(v, key)));
        if !self.carried.is_empty() && self.rng.chance(6) {
            from.push(Operand::Prop(self.rng.pick(&self.carried), "k"));
        }
        if !again && !from.is_empty() && self.rng.chance(50) {
            // A lookup by a carried value; a label makes an index able to serve it.
            if labels.is_empty() || self.rng.chance(50) {
                labels = vec!["A"];
            }
            map.push((self.rng.pick(&["k", "k", "j"]), self.rng.pick(&from)));
        } else if self.rng.chance(if again { 8 } else { 20 }) {
            let key = self.rng.pick(&["k", "j", "k", "j", "l"]);
            let value = if !self.bound.is_empty() && self.rng.chance(12) {
                Operand::Prop(self.rng.pick(&self.bound), self.rng.pick(&["k", "j"]))
            } else if key == "l" {
                Operand::Lit(V::List(self.rng.pick(&[vec![0], vec![1, 2]])))
            } else {
                Operand::Lit(self.witness_value(var, key))
            };
            map.push((key, value));
            if key != "l" && self.rng.chance(30) {
                let other = if key == "k" { "j" } else { "k" };
                map.push((other, Operand::Lit(self.witness_value(var, other))));
            }
        }
        if !again {
            self.bound.push(var);
        }
        NodePat { var, labels, map }
    }

    pub fn rel(&mut self) -> RelPat {
        let ranges = [(1, 2), (1, 2), (2, 2), (1, 3), (0, 0), (0, 1), (0, 2)];
        let range = self.rng.chance(14).then(|| self.rng.pick(&ranges));
        let name = (range.is_none() && self.rng.chance(45)).then(|| {
            self.next_name += 1;
            self.names.push(self.next_name);
            self.next_name
        });
        let mut ty = self.rng.chance(75).then(|| self.rng.pick(&TYPES));
        if range.is_some_and(|r| r.0 == 0) && self.rng.chance(35) {
            ty = Some(NEVER_STORED);
        }
        RelPat {
            name,
            ty,
            arrow: self.rng.pick(&['>', '>', '<', '-']),
            range,
            w: (range.is_none() && self.rng.chance(6)).then(|| self.rng.below(2) as i64),
        }
    }

    pub fn cond(&mut self, depth: usize) -> Cond {
        let var = self.rng.pick(&self.bound);
        let key = self.rng.pick(&["k", "j"]);
        if !self.names.is_empty() && self.rng.chance(20) {
            return Cond::HasType(self.rng.pick(&self.names), self.rng.pick(&TYPES));
        }
        match self.rng.below(if depth == 0 { 4 } else { 7 }) {
            0 | 1 => {
                let op = self.rng.pick(&["=", "=", "<>"]);
                let rhs = if self.rng.chance(30) {
                    Operand::Prop(self.rng.pick(&self.bound), self.rng.pick(&["k", "j"]))
                } else {
                    Operand::Lit(self.witness_value(var, key))
                };
                Cond::Compare(Operand::Prop(var, key), op, rhs)
            }
            2 => Cond::HasLabel(var, self.rng.pick(&LABELS[..2])),
            3 => Cond::NotNull(var, self.rng.pick(&["k", "j", "l"])),
            4 => Cond::Not(Box::new(self.cond(depth - 1))),
            5 => Cond::Either(Box::new(self.cond(0)), Box::new(self.cond(0))),
            _ => Cond::Both(Box::new(self.cond(0)), Box::new(self.cond(0))),
        }
    }

    /// Two nodes, each found by a label and a value, joined by two relationships.
    pub fn joined_twice(&mut self) -> Vec<PathPat> {
        let rels: Vec<&Rel> = self.graph.rels.iter().flatten().collect();
        if rels.is_empty() {
            return Vec::new();
        }
        let like = self.rng.pick(&rels);
        let x = match self.bound.is_empty() {
            true => self.rng.below(2),
            false => self.rng.pick(&self.bound),
        };
        let y = (x + 1 + self.rng.below(3)) % 4;
        (self.witness[x], self.witness[y]) = (like.from, like.to);
        let [left, right] = [x, y].map(|var| {
            let again = self.bound.contains(&var);
            let mut node = NodePat {
                var,
                labels: Vec::new(),
                map: Vec::new(),
            };
            let witness = self.graph.nodes[self.witness[var]].as_ref();
            if let (false, Some(label)) = (again, witness.and_then(|n| n.labels.first().copied())) {
                let key = self.rng.pick(&["k", "k", "j"]);
                node.labels.push(label);
                node.map
                    .push((key, Operand::Lit(self.witness_value(var, key))));
            }
            if !again {
                self.bound.push(var);
            }
            node
        });
        let rel = |ty| RelPat {
            name: None,
            ty: Some(ty),
            arrow: '>',
            range: None,
            w: None,
        };
        let second = rel(self.rng.pick(&TYPES));
        let again = |n: &NodePat| NodePat {
            var: n.var,
            labels: Vec::new(),
            map: Vec::new(),
        };
        let closing = PathPat {
            start: again(&left),
            hops: vec![(second, again(&right))],
        };
        let mut first = PathPat {
            start: left,
            hops: vec![(rel(like.ty), right)],
        };
        if self.rng.chance(50) {
            let (mut back, end) = first.hops.remove(0);
            back.arrow = '<';
            first = PathPat {
                hops: vec![(back, first.start)],
                start: end,
            };
        }
        vec![first, closing]
    }

    /// A node of its own, found by a carried value: nothing but the lookup leads to it.
    pub fn looked_up(&mut self) -> Option<PathPat> {
        let mut from = Vec::new();
        if self.has_m {
            from.push(Operand::Prop(FUNCTION_NODE, "k"));
        }
        if self.has_x {
            from.push(Operand::Scalar);
        }
        from.extend(self.fresh.map(|(v, key)| Operand::Prop(v, key)));
        // Without an index such a lookup is refused, so it is not asked for often.
        if self.rng.chance(15) {
            from.extend(self.carried.iter().map(|&v| Operand::Prop(v, "k")));
        }
        let free: Vec<usize> = (0..4).filter(|v| !self.bound.contains(v)).collect();
        if from.is_empty() || free.is_empty() || !self.rng.chance(50) {
            return None;
        }
        let var = self.rng.pick(&free);
        self.bound.push(var);
        let start = NodePat {
            var,
            labels: vec!["A"],
            map: vec![("k", self.rng.pick(&from))],
        };
        Some(PathPat {
            start,
            hops: Vec::new(),
        })
    }

    pub fn clause(&mut self) -> Clause {
        let mut paths = Vec::new();
        if self.rng.chance(10) {
            paths = self.joined_twice();
        }
        for _ in 0..self.rng.pick(&[1, 1, 1, 1, 1, 2]) {
            // Start at a variable already in the pattern, so that the pattern is connected.
            let start = if self.bound.is_empty() {
                self.rng.below(3)
            } else {
                self.rng.pick(&self.bound)
            };
            let start = self.node(start);
            let hops = (0..self.rng.pick(&[0, 0, 1, 1, 1, 2]))
                .map(|_| {
                    let rel = self.rel();
                    let to = self.rng.below(4);
                    (rel, self.node(to))
                })
                .collect();
            paths.push(PathPat { start, hops });
        }
        paths.extend(self.looked_up());
        let mut filter = self.rng.chance(12).then(|| self.cond(1));
        if let Some((v, key)) = self.fresh.filter(|_| self.rng.chance(20)) {
            let lhs = Operand::Prop(self.rng.pick(&self.bound), "k");
            filter = Some(Cond::Compare(lhs, "=", Operand::Prop(v, key)));
        }
        Clause { paths, filter }
    }

    pub fn part(&mut self, last: bool) -> Part {
        let count = self.rng.pick(&[1, 1, 2]);
        // The last part of a write may only write, on what the `WITH` before it hands over.
        let none = last && self.writes && !self.bound.is_empty() && self.rng.chance(25);
        let mut clauses: Vec<Clause> = (0..if none { 0 } else { count })
            .map(|_| self.clause())
            .collect();
        if !self.carried.is_empty() && !clauses.is_empty() && self.rng.chance(20) {
            let start = NodePat {
                var: self.rng.pick(&self.carried),
                labels: vec![self.rng.pick(&LABELS[..2])],
                map: Vec::new(),
            };
            let paths = vec![PathPat {
                start,
                hops: Vec::new(),
            }];
            // Before the others, which keep the variables they introduce.
            let filter = None;
            clauses.insert(0, Clause { paths, filter });
        }
        let mut writes = Vec::new();
        if last && self.writes {
            let first = self.write();
            let deletes = matches!(first, Write::Delete(..) | Write::DeleteRel(_));
            writes.push(first);
            if !deletes && self.rng.chance(25) {
                let second = self.write();
                if !matches!(second, Write::Delete(..) | Write::DeleteRel(_)) {
                    writes.push(second);
                }
            }
        } else if self.writes && self.rng.chance(60) {
            if self.rng.chance(50) {
                // A name no graph has stored: the chance of drawing one twice is negligible.
                let key = Box::leak(format!("f{}", self.rng.below(1_000_000_000)).into_boxed_str());
                let v = self.rng.pick(&self.bound);
                writes.push(Write::Set(v, key, Operand::Prop(v, "k"), false));
                self.fresh = Some((v, key));
            } else {
                let write = self.write();
                if !matches!(write, Write::Delete(..) | Write::DeleteRel(_)) {
                    writes.push(write);
                }
            }
        }
        let free: Vec<usize> = (0..4).filter(|v| !self.bound.contains(v)).collect();
        if !last && self.writes && !free.is_empty() && self.rng.chance(25) {
            let var = self.rng.pick(&free);
            let label = self.rng.pick(&LABELS[..2]);
            writes.push(Write::Declare(var, label, self.rng.below(3) as i64));
            self.bound.push(var);
        }
        let with = (!last).then(|| self.with());
        Part {
            clauses,
            writes,
            with,
        }
    }

    pub fn with(&mut self) -> With {
        let mut kept = self.bound.clone();
        while kept.len() > 1 && self.rng.chance(40) {
            kept.remove(self.rng.below(kept.len()));
        }
        if let Some((v, _)) = self.fresh.filter(|(v, _)| !kept.contains(v)) {
            kept.push(v);
        }
        let mut names = kept.clone();
        if self.rng.chance(30) {
            let mut free: Vec<usize> = (0..4).collect();
            names = kept
                .iter()
                .map(|_| free.remove(self.rng.below(free.len())))
                .collect();
        }
        let mut with = With {
            nodes: kept.iter().copied().zip(names.iter().copied()).collect(),
            ..With::default()
        };
        with.rels = self.names.clone();
        with.rels.retain(|_| self.rng.chance(30));
        if self.rng.chance(30) {
            with.scalar = Some((self.rng.pick(&self.bound), self.rng.pick(&["k", "j"])));
        }
        if self.rng.chance(20) {
            let function = self.rng.pick(&["max", "min", "coalesce"]);
            with.function = Some((function, self.rng.pick(&self.bound)));
        }
        with.count = self.rng.chance(20);
        if self.rng.chance(30) {
            // Sorted first by what the scalar reads, then by every node, so that few rows tie.
            let first = match with.scalar {
                Some((v, key)) if names.contains(&v) => Operand::Prop(v, key),
                _ => Operand::Prop(self.rng.pick(&names), self.rng.pick(&["k", "j"])),
            };
            with.order.push(first);
            let grouped = with.aggregates();
            with.order.extend(names.iter().map(|&v| match grouped {
                true => Operand::Node(v),
                false => Operand::Prop(v, "uid"),
            }));
            with.limit = self.rng.chance(60).then(|| 1 + self.rng.below(2));
        }
        if kept.len() >= 2 && self.rng.chance(12) {
            names = kept.clone();
            names.swap(0, 1);
            with.nodes = kept.iter().copied().zip(names.iter().copied()).collect();
            let key = self.rng.pick(&["k", "j"]);
            (with.scalar, with.count) = (Some((kept[0], key)), true);
            with.order = vec![Operand::Prop(kept[0], key)];
            with.order.extend(names.iter().map(|&v| Operand::Node(v)));
            with.function = None;
            with.limit = Some(1);
        }
        self.fresh = self.fresh.and_then(|(v, key)| {
            let renamed = with.nodes.iter().find(|n| n.0 == v);
            renamed.map(|&(_, to)| (to, key))
        });
        self.bound = names.clone();
        self.carried = names;
        self.names = with.rels.clone();
        self.has_x = with.scalar.is_some();
        self.has_m = with.function.is_some();
        with.filter = self.rng.chance(12).then(|| self.cond(1));
        with
    }

    pub fn value(&mut self) -> Operand {
        match self.rng.below(6) {
            0 => Operand::Prop(self.rng.pick(&self.bound), self.rng.pick(&["k", "j"])),
            1 => Operand::Lit(V::Null),
            2 => Operand::Lit(V::List(vec![1, 2])),
            _ => Operand::Lit(V::Int(self.rng.below(3) as i64)),
        }
    }

    pub fn new_end(&mut self) -> End {
        if self.rng.chance(65) {
            return End::Bound(self.rng.pick(&self.bound));
        }
        let labels = vec![self.rng.pick(&LABELS[..2])];
        End::New(labels, vec![("k", self.value())])
    }

    pub fn write(&mut self) -> Write {
        let v = self.rng.pick(&self.bound);
        let key = self.rng.pick(&["k", "j", "x"]);
        match self.rng.below(11) {
            0 => Write::Set(v, key, self.value(), false),
            1 => Write::Set(
                v,
                key,
                Operand::Prop(v, self.rng.pick(&["k", "x"])),
                self.rng.chance(70),
            ),
            2 => Write::Merge(v, key, self.rng.below(3) as i64),
            3 => Write::SetLabel(v, self.rng.pick(&LABELS)),
            4 => Write::Remove(v, key),
            5 => Write::RemoveLabel(v, self.rng.pick(&LABELS)),
            6 if !self.names.is_empty() => Write::DeleteRel(self.rng.pick(&self.names)),
            7 if !self.names.is_empty() => {
                Write::SetRel(self.rng.pick(&self.names), self.rng.below(2) as i64)
            }
            8 => Write::Delete(v, self.rng.chance(75)),
            _ => {
                let from = self.new_end();
                let to = self
                    .rng
                    .chance(75)
                    .then(|| (self.new_end(), self.rng.pick(&TYPES)));
                // A bound node alone is not a thing `CREATE` can make.
                match (from, to) {
                    (End::Bound(_), None) => {
                        Write::Create(End::New(vec!["A"], vec![("k", self.value())]), None)
                    }
                    (from, to) => Write::Create(from, to),
                }
            }
        }
    }

    pub fn returns(&mut self) -> (Vec<Operand>, Vec<usize>) {
        let mut nodes = Vec::new();
        for &v in &self.bound {
            nodes.push(Operand::Prop(v, "uid"));
            if self.rng.chance(25) {
                nodes.push(Operand::Prop(v, self.rng.pick(&["k", "j", "l", "x"])));
            }
        }
        if self.has_x {
            nodes.push(Operand::Scalar);
        }
        if self.has_m {
            nodes.push(Operand::Prop(FUNCTION_NODE, "uid"));
            nodes.push(Operand::Prop(FUNCTION_NODE, "k"));
        }
        (nodes, self.names.clone())
    }
}

/// A statement. `keep`: the variables a fixed `WITH` hands to it, for the tail law.
pub fn statement(rng: &mut Rng, graph: &Graph, writes: bool, keep: &[usize]) -> Stmt {
    let live: Vec<usize> = (0..graph.nodes.len())
        .filter(|&n| graph.nodes[n].is_some())
        .collect();
    let witness = std::array::from_fn(|_| if live.is_empty() { 0 } else { rng.pick(&live) });
    let mut gen = Gen {
        rng,
        graph,
        witness,
        bound: keep.to_vec(),
        carried: keep.to_vec(),
        names: Vec::new(),
        next_name: 0,
        writes,
        has_x: false,
        has_m: false,
        fresh: None,
    };
    let count = gen.rng.pick(&[1, 1, 2, 2, 3]);
    let parts: Vec<Part> = (0..count).map(|i| gen.part(i + 1 == count)).collect();
    let mut stmt = Stmt {
        parts,
        returns: Vec::new(),
        rel_returns: Vec::new(),
    };
    let last = &stmt.parts[count - 1].writes;
    let deletes = last
        .iter()
        .any(|w| matches!(w, Write::Delete(..) | Write::DeleteRel(_)));
    if !writes || (!deletes && gen.rng.chance(40)) {
        (stmt.returns, stmt.rel_returns) = gen.returns();
    }
    stmt
}
