//! The statements, and their text.

use crate::*;

/// The pattern variables, then the name a function of a node is given.
pub const VARS: [&str; 5] = ["a", "b", "c", "d", "m"];
pub const FUNCTION_NODE: usize = 4;
/// A relationship type that no statement and no graph stores.
pub const NEVER_STORED: &str = "NOSUCH";

#[derive(Clone)]
pub enum Operand {
    Lit(V),
    Prop(usize, &'static str),
    /// The node itself, as a sort key.
    Node(usize),
    /// The value `x` that a `WITH` projected.
    Scalar,
}

impl Operand {
    pub fn text(&self) -> String {
        match self {
            Operand::Lit(v) => v.text(),
            Operand::Prop(var, key) => format!("{}.{key}", VARS[*var]),
            Operand::Node(var) => VARS[*var].into(),
            Operand::Scalar => "x".into(),
        }
    }
}

#[derive(Clone)]
pub struct NodePat {
    pub var: usize,
    pub labels: Vec<&'static str>,
    pub map: Vec<(&'static str, Operand)>,
}

#[derive(Clone)]
pub struct RelPat {
    pub name: Option<usize>,
    pub ty: Option<&'static str>,
    /// `>`: left to right, `<`: right to left, `-`: either.
    pub arrow: char,
    pub range: Option<(usize, usize)>,
    pub w: Option<i64>,
}

#[derive(Clone)]
pub struct PathPat {
    pub start: NodePat,
    pub hops: Vec<(RelPat, NodePat)>,
}

#[derive(Clone)]
pub enum Cond {
    Compare(Operand, &'static str, Operand),
    HasLabel(usize, &'static str),
    /// The label test on the relationship of this name.
    HasType(usize, &'static str),
    NotNull(usize, &'static str),
    Not(Box<Cond>),
    Either(Box<Cond>, Box<Cond>),
    Both(Box<Cond>, Box<Cond>),
}

#[derive(Clone)]
pub struct Clause {
    pub paths: Vec<PathPat>,
    pub filter: Option<Cond>,
}

#[derive(Clone, Default)]
pub struct With {
    /// `(from, as)`: a node variable and the name it has afterwards.
    pub nodes: Vec<(usize, usize)>,
    pub rels: Vec<usize>,
    /// `max`, `min` or `coalesce` of a node, as `m`.
    pub function: Option<(&'static str, usize)>,
    /// `<variable>.<key> AS x`.
    pub scalar: Option<(usize, &'static str)>,
    pub count: bool,
    pub order: Vec<Operand>,
    pub limit: Option<usize>,
    pub filter: Option<Cond>,
}

impl With {
    pub fn aggregates(&self) -> bool {
        self.count || matches!(self.function, Some(("max" | "min", _)))
    }
}

#[derive(Clone)]
pub struct Part {
    pub clauses: Vec<Clause>,
    pub writes: Vec<Write>,
    pub with: Option<With>,
}

#[derive(Clone)]
pub enum End {
    Bound(usize),
    New(Vec<&'static str>, Vec<(&'static str, Operand)>),
}

#[derive(Clone)]
pub enum Write {
    Set(usize, &'static str, Operand, bool),
    Merge(usize, &'static str, i64),
    SetRel(usize, i64),
    SetLabel(usize, &'static str),
    Remove(usize, &'static str),
    RemoveLabel(usize, &'static str),
    DeleteRel(usize),
    /// `CREATE` of one node that the statement can name afterwards.
    Declare(usize, &'static str, i64),
    Delete(usize, bool),
    Create(End, Option<(End, &'static str)>),
}

#[derive(Clone)]
pub struct Stmt {
    pub parts: Vec<Part>,
    /// Empty: no `RETURN`.
    pub returns: Vec<Operand>,
    pub rel_returns: Vec<usize>,
}

pub fn node_text(n: &NodePat) -> String {
    let mut text = format!("({}", VARS[n.var]);
    for label in &n.labels {
        text += &format!(":{label}");
    }
    if !n.map.is_empty() {
        let map: Vec<String> = n
            .map
            .iter()
            .map(|(k, v)| format!("{k}: {}", v.text()))
            .collect();
        text += &format!(" {{{}}}", map.join(", "));
    }
    text + ")"
}

pub fn path_text(path: &PathPat) -> String {
    let mut text = node_text(&path.start);
    for (rel, node) in &path.hops {
        let mut body = rel.name.map_or(String::new(), |r| format!("r{r}"));
        if let Some(ty) = rel.ty {
            body += &format!(":{ty}");
        }
        if let Some((min, max)) = rel.range {
            body += &format!("*{min}..{max}");
        }
        if let Some(w) = rel.w {
            body += &format!(" {{w: {w}}}");
        }
        let (left, right) = match rel.arrow {
            '>' => ("-", "->"),
            '<' => ("<-", "-"),
            _ => ("-", "-"),
        };
        text += &format!("{left}[{body}]{right}{}", node_text(node));
    }
    text
}

pub fn cond_text(c: &Cond) -> String {
    match c {
        Cond::Compare(l, op, r) => format!("{} {op} {}", l.text(), r.text()),
        Cond::HasLabel(v, label) => format!("{}:{label}", VARS[*v]),
        Cond::HasType(r, ty) => format!("r{r}:{ty}"),
        Cond::NotNull(v, key) => format!("{}.{key} IS NOT NULL", VARS[*v]),
        Cond::Not(c) => format!("NOT ({})", cond_text(c)),
        Cond::Either(a, b) => format!("({} OR {})", cond_text(a), cond_text(b)),
        Cond::Both(a, b) => format!("({} AND {})", cond_text(a), cond_text(b)),
    }
}

pub fn write_text(write: &Write) -> String {
    let v = |v: &usize| VARS[*v];
    match write {
        Write::Set(a, k, value, false) => format!("SET {}.{k} = {} ", v(a), value.text()),
        Write::Set(a, k, value, true) => format!("SET {}.{k} = {} + 1 ", v(a), value.text()),
        Write::Merge(a, k, value) => format!("SET {} += {{{k}: {value}}} ", v(a)),
        Write::SetRel(r, value) => format!("SET r{r}.w = {value} "),
        Write::SetLabel(a, l) => format!("SET {}:{l} ", v(a)),
        Write::Remove(a, k) => format!("REMOVE {}.{k} ", v(a)),
        Write::RemoveLabel(a, l) => format!("REMOVE {}:{l} ", v(a)),
        Write::DeleteRel(r) => format!("DELETE r{r} "),
        Write::Declare(a, l, k) => format!("CREATE ({}:{l} {{k: {k}}}) ", v(a)),
        Write::Delete(a, false) => format!("DELETE {} ", v(a)),
        Write::Delete(a, true) => format!("DETACH DELETE {} ", v(a)),
        Write::Create(from, None) => format!("CREATE {} ", end_text(from)),
        Write::Create(from, Some((to, ty))) => {
            format!("CREATE {}-[:{ty}]->{} ", end_text(from), end_text(to))
        }
    }
}

pub fn part_text(part: &Part) -> String {
    let mut text = String::new();
    for clause in &part.clauses {
        let paths: Vec<String> = clause.paths.iter().map(path_text).collect();
        text += &format!("MATCH {} ", paths.join(", "));
        if let Some(filter) = &clause.filter {
            text += &format!("WHERE {} ", cond_text(filter));
        }
    }
    text += &part.writes.iter().map(write_text).collect::<String>();
    let Some(with) = &part.with else { return text };
    let mut items: Vec<String> = with
        .nodes
        .iter()
        .map(|&(from, to)| match from == to {
            true => VARS[from].to_string(),
            false => format!("{} AS {}", VARS[from], VARS[to]),
        })
        .chain(with.rels.iter().map(|r| format!("r{r}")))
        .collect();
    if let Some((v, key)) = with.scalar {
        items.push(format!("{}.{key} AS x", VARS[v]));
    }
    if with.count {
        items.push("count(*) AS cnt".into());
    }
    if let Some((function, v)) = with.function {
        items.push(format!("{function}({}) AS m", VARS[v]));
    }
    text += &format!("WITH {} ", items.join(", "));
    if !with.order.is_empty() {
        let keys: Vec<String> = with.order.iter().map(Operand::text).collect();
        text += &format!("ORDER BY {} ", keys.join(", "));
    }
    if let Some(limit) = with.limit {
        text += &format!("LIMIT {limit} ");
    }
    if let Some(filter) = &with.filter {
        text += &format!("WHERE {} ", cond_text(filter));
    }
    text
}

pub fn end_text(end: &End) -> String {
    match end {
        End::Bound(v) => format!("({})", VARS[*v]),
        End::New(labels, map) => {
            let labels: String = labels.iter().map(|l| format!(":{l}")).collect();
            let map: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("{k}: {}", v.text()))
                .collect();
            format!("({labels} {{{}}})", map.join(", "))
        }
    }
}

impl Stmt {
    pub fn text(&self) -> String {
        let mut text: String = self.parts.iter().map(part_text).collect();
        let items: Vec<String> = self
            .returns
            .iter()
            .map(Operand::text)
            .chain(self.rel_returns.iter().map(|r| format!("r{r}.eid")))
            .collect();
        if !items.is_empty() {
            text += &format!("RETURN {}", items.join(", "));
        }
        text
    }

    pub fn writes(&self) -> bool {
        self.parts.iter().any(|p| !p.writes.is_empty())
    }
}
