//! The graph the statements run on: the model holds it in memory, the store by `CREATE`.

use std::collections::{BTreeMap, BTreeSet};

pub const LABELS: [&str; 3] = ["A", "B", "X"];
pub const TYPES: [&str; 2] = ["R", "S"];

pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
    pub fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
    pub fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())].clone()
    }
}

/// Ordered as Grax orders values (`spec/value-semantics.md`): integers before lists.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum V {
    Null,
    Int(i64),
    List(Vec<i64>),
}

impl V {
    pub fn text(&self) -> String {
        match self {
            V::Null => "null".into(),
            V::Int(i) => i.to_string(),
            V::List(l) => format!("{l:?}"),
        }
    }
}

pub type Props = BTreeMap<&'static str, V>;

#[derive(Clone, Default)]
pub struct Node {
    pub labels: BTreeSet<&'static str>,
    pub props: Props,
}

#[derive(Clone)]
pub struct Rel {
    pub ty: &'static str,
    pub from: usize,
    pub to: usize,
    pub props: Props,
}

#[derive(Clone, Default)]
pub struct Graph {
    pub nodes: Vec<Option<Node>>,
    pub rels: Vec<Option<Rel>>,
    /// Set by the evaluator where the outcome depends on an order that no rule fixes.
    pub tied: bool,
    /// Set by the evaluator where a statement has more than [`MOST_ROWS`] rows.
    pub huge: bool,
}

impl Graph {
    /// The graph as sorted lines, without identifiers: a node with its relationships' far ends.
    pub fn canonical(&self) -> Vec<String> {
        let name = |n: usize| {
            let node = self.nodes[n].as_ref().expect("end of a relationship");
            format!("{:?} {:?}", node.labels, node.props)
        };
        let mut lines: Vec<String> = (0..self.nodes.len())
            .filter(|&n| self.nodes[n].is_some())
            .map(|n| {
                let mut at: Vec<String> = Vec::new();
                for rel in self.rels.iter().flatten() {
                    if rel.from == n {
                        at.push(format!("-{} {:?}-> {}", rel.ty, rel.props, name(rel.to)));
                    }
                    if rel.to == n {
                        at.push(format!("<-{} {:?}- {}", rel.ty, rel.props, name(rel.from)));
                    }
                }
                at.sort();
                format!("{} {at:?}", name(n))
            })
            .collect();
        lines.sort();
        lines
    }

    /// The `CREATE` that stores this graph.
    pub fn create_text(&self) -> String {
        let props = |p: &Props| {
            let list: Vec<String> = p
                .iter()
                .map(|(k, v)| format!("{k}: {}", v.text()))
                .collect();
            list.join(", ")
        };
        let mut items = Vec::new();
        for (i, node) in self.nodes.iter().enumerate() {
            let Some(node) = node else { continue };
            let labels: String = node.labels.iter().map(|l| format!(":{l}")).collect();
            items.push(format!("(n{i}{labels} {{{}}})", props(&node.props)));
        }
        for rel in self.rels.iter().flatten() {
            let (from, to, p) = (rel.from, rel.to, props(&rel.props));
            items.push(format!("(n{from})-[:{} {{{p}}}]->(n{to})", rel.ty));
        }
        format!("CREATE {}", items.join(", "))
    }
}

pub fn random_graph(rng: &mut Rng) -> Graph {
    let mut graph = Graph::default();
    for i in 0..2 + rng.below(5) {
        let mut node = Node::default();
        for label in &LABELS[..2] {
            if rng.chance(55) {
                node.labels.insert(label);
            }
        }
        node.props.insert("uid", V::Int(i as i64));
        for key in ["k", "j"] {
            if rng.chance(85) {
                node.props.insert(key, V::Int(rng.below(3) as i64));
            }
        }
        if rng.chance(30) {
            let list = rng.pick(&[vec![0], vec![1, 2]]);
            node.props.insert("l", V::List(list));
        }
        graph.nodes.push(Some(node));
    }
    for i in 0..4 + rng.below(8) {
        let from = rng.below(graph.nodes.len());
        // Self-loops and relationships parallel to the previous one, more often than by chance.
        let (from, to) = match (graph.rels.last(), rng.below(10)) {
            (_, 0) => (from, from),
            (Some(Some(last)), 1 | 2) => (last.from, last.to),
            _ => (from, rng.below(graph.nodes.len())),
        };
        let mut props = Props::from([("eid", V::Int(i as i64))]);
        if rng.chance(40) {
            props.insert("w", V::Int(rng.below(2) as i64));
        }
        // Both types are always stored, so that only `NEVER_STORED` is unknown.
        let ty = TYPES.get(i).copied().unwrap_or_else(|| rng.pick(&TYPES));
        graph.rels.push(Some(Rel {
            ty,
            from,
            to,
            props,
        }));
    }
    graph
}
