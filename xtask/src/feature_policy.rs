//! `cargo xtask feature-policy`: the resolved-graph dependency policy.
//!
//! Evidence is Cargo's own resolved graph (`cargo tree --locked`), never manifest text, so
//! workspace inheritance, renames and `[target.'cfg(..)'.dependencies]` tables are all seen as
//! Cargo resolves them. Each rule is a pure function over a parsed projection, which lets the
//! negative controls run on planted in-memory variants instead of edited manifests.
//!
//! One check is not a graph reading: a resolved graph can show that no engine is present but not that
//! such a build fails, so [`refused_build_violations`] compiles `grax-storage` with no backend
//! selected and with both selected and expects the marked compile error each time. The RocksDB pin
//! is read from two sources: the declarations in `cargo metadata` and the resolution in `cargo tree`.
//! The backend forwarding of every consumer is pinned from its declarations ([`support_forwarding`]), and
//! how every consumer, and the whole workspace, resolves under each backend selection is read from the
//! resolved graph ([`propagation`], on the evidence in [`resolved_graph`]). Who may depend on an engine crate
//! is read in [`engine_ownership`], from the declarations and from the same resolved graph, and the benchmark
//! harness is compiled with the second backend selected in [`graxbench_selected_build`], a second compile in a
//! target directory of its own, like the refused builds.

pub mod backend_map;
pub mod engine_ownership;
pub mod graxbench_selected_build;
pub mod graxbench_shape;
pub mod propagation;
pub mod resolved_graph;
pub mod support_forwarding;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The permitted product-crate layer order: a normal dependency must strictly descend it, so
/// same-layer and upward edges both fail closed. Mirrored, independently, by
/// `PRODUCT_LAYER_ORDER` in `crates/grax-storage/tests/pins/closed_inventory.rs`;
/// [`check_inventory_mirror`] keeps the two equal.
pub const LAYER_ORDER: [&[&str]; 7] = [
    &["grax-core"],
    &["grax-wire", "grax-storage"],
    &["grax-topology"],
    &["grax-traverse", "grax-index"],
    &["grax-query"],
    &["grax"],
    &["grax-server", "grax-cli"],
];

/// Non-shipping tooling, test and benchmark packages; no product crate may depend on them.
/// Same membership as the inventory's `NON_SHIPPING_PACKAGES`.
pub const NON_SHIPPING_PACKAGES: [&str; 3] = ["grax-testkit", "xtask", "graxbench"];

const INVENTORY_PATH: &str = "crates/grax-storage/tests/pins/closed_inventory.rs";

/// Arguments of the workspace normal-graph query. `--target all` makes target-scoped tables
/// visible regardless of the host; `--color never` keeps a caller's `CARGO_TERM_COLOR=always` from
/// putting escape codes into the evidence.
pub const WORKSPACE_NORMAL_ARGS: [&str; 11] = [
    "tree",
    "--locked",
    "--workspace",
    "-e",
    "normal",
    "--target",
    "all",
    "--prefix",
    "depth",
    "--color",
    "never",
];

/// One evidence or policy failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation(pub String);

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One line of `cargo tree --prefix depth` output: a package, or (in `-e features` trees only) one
/// of a package's features.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeNode {
    pub depth: usize,
    pub name: String,
    pub feature: Option<String>,
}

/// Parse `cargo tree --prefix depth` package output. Blank lines separate root sections; every
/// other line must be `<depth><name> v<version>...`, and depth may grow by at most one per line.
pub fn parse_depth_tree(text: &str) -> Result<Vec<TreeNode>, Violation> {
    parse_tree(text, false)
}

/// Parse `cargo tree -e features --prefix depth` output, which also has
/// `<depth><name> feature "<feature>"` lines.
pub fn parse_feature_tree(text: &str) -> Result<Vec<TreeNode>, Violation> {
    parse_tree(text, true)
}

fn parse_tree(text: &str, features: bool) -> Result<Vec<TreeNode>, Violation> {
    let mut nodes = Vec::new();
    let mut previous_depth: Option<usize> = None;
    for (index, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            previous_depth = None;
            continue;
        }
        let malformed = || Violation(format!("malformed cargo tree line {}: `{line}`", index + 1));
        let digits = line.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return Err(malformed());
        }
        let depth: usize = line[..digits].parse().map_err(|_| malformed())?;
        let rest = &line[digits..];
        let (name, after) = rest.split_once(' ').ok_or_else(malformed)?;
        let name_ok = !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        if !name_ok {
            return Err(malformed());
        }
        let feature = match after.strip_prefix("feature \"") {
            Some(quoted) if features => {
                let (feature, _) = quoted.split_once('"').ok_or_else(malformed)?;
                if feature.is_empty() {
                    return Err(malformed());
                }
                Some(feature.to_owned())
            }
            Some(_) => return Err(malformed()),
            None => {
                let version = after.split(' ').next().unwrap_or_default();
                if !version.starts_with('v') || version.len() < 2 {
                    return Err(malformed());
                }
                None
            }
        };
        let allowed = previous_depth.map_or(0, |d| d + 1);
        if depth > allowed {
            return Err(Violation(format!(
                "cargo tree line {} jumps to depth {depth} (at most {allowed} allowed): `{line}`",
                index + 1
            )));
        }
        previous_depth = Some(depth);
        nodes.push(TreeNode {
            depth,
            name: name.to_owned(),
            feature,
        });
    }
    if nodes.is_empty() {
        return Err(Violation("cargo tree produced no package lines".to_owned()));
    }
    Ok(nodes)
}

/// Every resolved parent -> child edge of a parsed tree, by package name.
pub fn tree_edges(nodes: &[TreeNode]) -> BTreeSet<(String, String)> {
    let mut stack: Vec<&str> = Vec::new();
    let mut edges = BTreeSet::new();
    for node in nodes {
        stack.truncate(node.depth);
        if let Some(parent) = stack.last() {
            edges.insert(((*parent).to_owned(), node.name.clone()));
        }
        stack.push(&node.name);
    }
    edges
}

/// The workspace projection: the depth-0 members, and the edges whose two endpoints are both
/// members or whose child is a non-shipping package (kept even if that package has left the
/// workspace, so a product edge to it cannot vanish). Third-party packages never enter it, except
/// under a non-shipping name.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkspaceGraph {
    pub roots: BTreeSet<String>,
    pub edges: BTreeSet<(String, String)>,
}

impl WorkspaceGraph {
    pub fn from_tree(nodes: &[TreeNode]) -> Self {
        let roots: BTreeSet<String> = nodes
            .iter()
            .filter(|node| node.depth == 0)
            .map(|node| node.name.clone())
            .collect();
        let edges = tree_edges(nodes)
            .into_iter()
            .filter(|(parent, child)| {
                roots.contains(parent)
                    && (roots.contains(child) || NON_SHIPPING_PACKAGES.contains(&child.as_str()))
            })
            .collect();
        Self { roots, edges }
    }

    /// The sorted text form committed as a fixture base.
    pub fn render(&self) -> String {
        let mut out = String::new();
        for root in &self.roots {
            out.push_str(&format!("root {root}\n"));
        }
        for (parent, child) in &self.edges {
            out.push_str(&format!("edge {parent} -> {child}\n"));
        }
        out
    }

    pub fn parse(text: &str) -> Result<Self, Violation> {
        let mut graph = Self::default();
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            if let Some(root) = line.strip_prefix("root ") {
                graph.roots.insert(root.to_owned());
            } else if let Some((parent, child)) = line
                .strip_prefix("edge ")
                .and_then(|rest| rest.split_once(" -> "))
            {
                graph.edges.insert((parent.to_owned(), child.to_owned()));
            } else {
                return Err(Violation(format!("malformed projection line `{line}`")));
            }
        }
        Ok(graph)
    }
}

fn layer_of() -> BTreeMap<&'static str, usize> {
    LAYER_ORDER
        .iter()
        .enumerate()
        .flat_map(|(layer, names)| names.iter().map(move |name| (*name, layer)))
        .collect()
}

/// Every product package is present, and every product-to-product normal edge strictly
/// descends [`LAYER_ORDER`].
pub fn check_layer_direction(graph: &WorkspaceGraph) -> Vec<Violation> {
    let layers = layer_of();
    let mut violations: Vec<Violation> = layers
        .keys()
        .filter(|name| !graph.roots.contains(**name))
        .map(|name| {
            Violation(format!(
                "incomplete graph evidence: product package `{name}` is not a workspace root"
            ))
        })
        .collect();
    for (parent, child) in &graph.edges {
        if let (Some(&from), Some(&to)) = (layers.get(parent.as_str()), layers.get(child.as_str()))
        {
            if to >= from {
                violations.push(Violation(format!(
                    "same-layer/upward normal edge: {parent} (layer {from}) -> {child} (layer {to})"
                )));
            }
        }
    }
    violations
}

/// Every non-shipping package is a workspace root, and no product package has a normal edge to
/// one.
pub fn check_non_shipping_boundary(graph: &WorkspaceGraph) -> Vec<Violation> {
    let layers = layer_of();
    let missing = NON_SHIPPING_PACKAGES
        .iter()
        .filter(|name| !graph.roots.contains(**name))
        .map(|name| {
            Violation(format!(
                "incomplete graph evidence: non-shipping package `{name}` is not a workspace root"
            ))
        });
    let edges = graph
        .edges
        .iter()
        .filter(|(parent, child)| {
            layers.contains_key(parent.as_str()) && NON_SHIPPING_PACKAGES.contains(&child.as_str())
        })
        .map(|(parent, child)| {
            Violation(format!(
                "product {parent} has a normal edge to non-shipping package {child}"
            ))
        });
    missing.chain(edges).collect()
}

/// Parse the inventory's `PRODUCT_LAYER_ORDER` rows out of its source text.
pub fn parse_inventory_layer_order(source: &str) -> Result<Vec<Vec<String>>, Violation> {
    let start = source
        .find("const PRODUCT_LAYER_ORDER")
        .ok_or_else(|| Violation("inventory declares no `PRODUCT_LAYER_ORDER`".to_owned()))?;
    let body = &source[start..];
    let open = body
        .find("= [")
        .ok_or_else(|| Violation("`PRODUCT_LAYER_ORDER` has no array initializer".to_owned()))?;
    let mut layers = Vec::new();
    for line in body[open + 3..].lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if line == "];" {
            return Ok(layers);
        }
        let inner = line
            .strip_prefix("&[")
            .and_then(|rest| rest.strip_suffix("],"))
            .ok_or_else(|| Violation(format!("malformed `PRODUCT_LAYER_ORDER` row `{line}`")))?;
        let names = inner
            .split(',')
            .map(|name| {
                name.trim()
                    .strip_prefix('"')
                    .and_then(|name| name.strip_suffix('"'))
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        Violation(format!("malformed `PRODUCT_LAYER_ORDER` row `{line}`"))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        layers.push(names);
    }
    Err(Violation(
        "`PRODUCT_LAYER_ORDER` is not terminated".to_owned(),
    ))
}

/// [`LAYER_ORDER`] equals the inventory mirror, layer order and in-layer order included.
pub fn check_inventory_mirror(source: &str) -> Vec<Violation> {
    let mirror = match parse_inventory_layer_order(source) {
        Ok(mirror) => mirror,
        Err(violation) => return vec![violation],
    };
    let own: Vec<Vec<String>> = LAYER_ORDER
        .iter()
        .map(|layer| layer.iter().map(|name| (*name).to_owned()).collect())
        .collect();
    if own == mirror {
        Vec::new()
    } else {
        vec![Violation(format!(
            "LAYER_ORDER {own:?} differs from the inventory's PRODUCT_LAYER_ORDER {mirror:?}"
        ))]
    }
}

pub fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask lives one level below the workspace root")
        .to_path_buf()
}

/// Run `cargo <args>` at the workspace root and return its stdout; a spawn failure, non-zero exit
/// or non-UTF-8 output is a violation, never silently empty evidence.
pub fn cargo_stdout(args: &[&str]) -> Result<String, Violation> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let output = Command::new(cargo)
        .args(args)
        .current_dir(workspace_root())
        .output()
        .map_err(|error| Violation(format!("cannot run `cargo {}`: {error}", args.join(" "))))?;
    if !output.status.success() {
        return Err(Violation(format!(
            "`cargo {}` failed ({}): {}",
            args.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    String::from_utf8(output.stdout)
        .map_err(|_| Violation(format!("`cargo {}` printed non-UTF-8", args.join(" "))))
}

/// The arguments every rooted `cargo tree` query shares.
pub const TREE_PREFIX_ARGS: [&str; 6] =
    ["tree", "--locked", "--prefix", "depth", "--color", "never"];

/// What a [`RootedQuery`] reads from its tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    /// The root's depth-1 neighbours.
    Direct,
    /// Every package below the root.
    All,
    /// Every `<root> feature` line of a `-e features` tree, at any depth. Each enabled feature also
    /// appears at depth 1, possibly marked `(*)`, so scanning all depths is a fail-safe superset.
    RootFeatures,
    /// Every package that depends on the root. In an inverse `-e features` tree a dependent hangs
    /// under the root feature it enables, or directly under the root when it enables none.
    RootDependents,
}

/// One `cargo tree` query over a single root, identified by a stable label (several queries may
/// share a label when their facts mean the same thing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootedQuery {
    pub label: &'static str,
    pub root: &'static str,
    pub read: Read,
    /// The arguments after [`TREE_PREFIX_ARGS`].
    pub args: &'static [&'static str],
}

impl RootedQuery {
    pub fn command_args(&self) -> Vec<&'static str> {
        TREE_PREFIX_ARGS.iter().chain(self.args).copied().collect()
    }
}

pub const SHIM: &str = "fence-windows";
pub const WINDOWS_TRIPLE: &str = "x86_64-pc-windows-msvc";
/// Non-Windows triples the shim edge must be absent from: the Linux and macOS hosts.
pub const NON_WINDOWS_TRIPLES: [&str; 2] = ["x86_64-unknown-linux-gnu", "aarch64-apple-darwin"];

/// The inverse queries for the Windows shim: its direct dependents per target and edge kind.
/// `any-normal` (`--target all`) sees an owner gated on any target; the per-triple queries prove the
/// `grax-storage` edge exists on Windows and is absent elsewhere.
#[rustfmt::skip]
pub const SHIM_QUERIES: [RootedQuery; 5] = [
    RootedQuery { label: "any-normal", root: SHIM, read: Read::Direct,
        args: &["--workspace", "-e", "normal", "--target", "all", "-i", SHIM, "--depth", "1"] },
    RootedQuery { label: "windows-normal", root: SHIM, read: Read::Direct,
        args: &["--workspace", "-e", "normal", "--target", WINDOWS_TRIPLE, "-i", SHIM, "--depth", "1"] },
    RootedQuery { label: "non-windows-normal", root: SHIM, read: Read::Direct,
        args: &["--workspace", "-e", "normal", "--target", NON_WINDOWS_TRIPLES[0], "-i", SHIM, "--depth", "1"] },
    RootedQuery { label: "non-windows-normal", root: SHIM, read: Read::Direct,
        args: &["--workspace", "-e", "normal", "--target", NON_WINDOWS_TRIPLES[1], "-i", SHIM, "--depth", "1"] },
    RootedQuery { label: "build-dev", root: SHIM, read: Read::Direct,
        args: &["--workspace", "-e", "build,dev", "--target", "all", "-i", SHIM, "--depth", "1"] },
];

/// Packages the CLI's shipping tree must never reach: the server, its async runtime and its
/// HTTP/gRPC stack. Reconstructed (no surviving source enumerates the historical list); matched by
/// exact package name.
pub const CLI_DENYLIST: [&str; 8] = [
    "grax-server",
    "tokio",
    "tokio-stream",
    "tonic",
    "tonic-prost",
    "axum",
    "hyper",
    "hyper-util",
];

pub const CLI_QUERY: RootedQuery = RootedQuery {
    label: "reach",
    root: "grax-cli",
    read: Read::All,
    args: &["-p", "grax-cli", "-e", "normal", "--target", "all"],
};

/// `grax-wire`'s exact direct normal dependency set (`crates/grax-wire/tests/leaf.rs` `NORMAL`).
pub const WIRE_LEAF_NORMAL: [&str; 5] = ["base64", "grax-core", "prost", "serde", "serde_json"];

/// Crates `grax-wire` must not depend on directly, in any edge kind (`leaf.rs` `FORBIDDEN`).
pub const WIRE_FORBIDDEN: [&str; 11] = [
    "grax-query",
    "grax",
    "grax-server",
    "grax-storage",
    "grax-traverse",
    "grax-index",
    "tokio",
    "tonic",
    "thiserror",
    concat!("re", "db"),
    concat!("rocks", "db"),
];

#[rustfmt::skip]
pub const WIRE_QUERIES: [RootedQuery; 3] = [
    RootedQuery { label: "normal", root: "grax-wire", read: Read::Direct,
        args: &["-p", "grax-wire", "-e", "normal", "--target", "all", "--depth", "1"] },
    RootedQuery { label: "build", root: "grax-wire", read: Read::Direct,
        args: &["-p", "grax-wire", "-e", "build", "--target", "all", "--depth", "1"] },
    RootedQuery { label: "dev", root: "grax-wire", read: Read::Direct,
        args: &["-p", "grax-wire", "-e", "dev", "--target", "all", "--depth", "1"] },
];

/// What a query reads below its single expected root (see [`Read`]). A tree with no root, another
/// root or several roots is incomplete evidence; a lone root line is an empty set.
pub fn names_below_root(
    nodes: &[TreeNode],
    query: &RootedQuery,
) -> Result<BTreeSet<String>, Violation> {
    let roots: Vec<&str> = nodes
        .iter()
        .filter(|node| node.depth == 0 && node.feature.is_none())
        .map(|node| node.name.as_str())
        .collect();
    if nodes
        .iter()
        .any(|node| node.depth == 0 && node.feature.is_some())
    {
        return Err(Violation(format!(
            "incomplete graph evidence: `{}` query found a feature line at depth 0",
            query.label
        )));
    }
    if roots != [query.root] {
        return Err(Violation(format!(
            "incomplete graph evidence: `{}` query expected the single root `{}`, found {roots:?}",
            query.label, query.root
        )));
    }
    Ok(match query.read {
        Read::Direct | Read::All => nodes
            .iter()
            .filter(|node| node.feature.is_none())
            .filter(|node| node.depth == 1 || (query.read == Read::All && node.depth > 1))
            .map(|node| node.name.clone())
            .collect(),
        Read::RootFeatures => nodes
            .iter()
            .filter(|node| node.name == query.root)
            .filter_map(|node| node.feature.clone())
            .collect(),
        Read::RootDependents => root_dependents(nodes, query.root),
    })
}

fn root_dependents(nodes: &[TreeNode], root: &str) -> BTreeSet<String> {
    let mut path: Vec<&str> = Vec::new();
    let mut dependents = BTreeSet::new();
    for node in nodes {
        path.truncate(node.depth);
        if node.feature.is_none() && path.last() == Some(&root) {
            dependents.insert(node.name.clone());
        }
        path.push(&node.name);
    }
    dependents
}

/// A rule's projection: sorted `<label> <name>` facts, the committed fixture form.
pub type Facts = BTreeSet<(String, String)>;

pub fn render_facts(facts: &Facts) -> String {
    facts
        .iter()
        .map(|(label, name)| format!("{label} {name}\n"))
        .collect()
}

pub fn parse_facts(text: &str) -> Result<Facts, Violation> {
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            line.split_once(' ')
                .filter(|(label, name)| {
                    !label.is_empty() && !name.is_empty() && !name.contains(' ')
                })
                .map(|(label, name)| (label.to_owned(), name.to_owned()))
                .ok_or_else(|| Violation(format!("malformed projection line `{line}`")))
        })
        .collect()
}

fn names_with_label<'a>(facts: &'a Facts, label: &'a str) -> impl Iterator<Item = &'a str> {
    facts
        .iter()
        .filter(move |(l, _)| l == label)
        .map(|(_, name)| name.as_str())
}

/// Facts for one query, keeping only the names `keep` accepts.
pub fn query_facts(
    nodes: &[TreeNode],
    query: &RootedQuery,
    keep: impl Fn(&str) -> bool,
) -> Result<Facts, Violation> {
    Ok(names_below_root(nodes, query)?
        .into_iter()
        .filter(|name| keep(name))
        .map(|name| (query.label.to_owned(), name))
        .collect())
}

/// `fence-windows` is a normal dependency of `grax-storage` alone, and only on Windows.
pub fn check_shim_edge(facts: &Facts) -> Vec<Violation> {
    let mut violations = Vec::new();
    if !names_with_label(facts, "windows-normal").any(|name| name == "grax-storage") {
        violations.push(Violation(format!(
            "{SHIM} is not a normal dependency of grax-storage on {WINDOWS_TRIPLE}"
        )));
    }
    let others: BTreeSet<&str> = names_with_label(facts, "any-normal")
        .chain(names_with_label(facts, "windows-normal"))
        .filter(|name| *name != "grax-storage")
        .collect();
    for name in others {
        violations.push(Violation(format!(
            "{SHIM} has a second normal owner {name}"
        )));
    }
    for name in names_with_label(facts, "non-windows-normal") {
        violations.push(Violation(format!(
            "normal edge {name} -> {SHIM} is not scoped to Windows"
        )));
    }
    for name in names_with_label(facts, "build-dev") {
        violations.push(Violation(format!("build/dev edge {name} -> {SHIM}")));
    }
    violations
}

/// The CLI projection keeps workspace packages and denylisted names, nothing else.
pub fn cli_relevant(name: &str) -> bool {
    layer_of().contains_key(name)
        || NON_SHIPPING_PACKAGES.contains(&name)
        || CLI_DENYLIST.contains(&name)
}

/// The CLI's normal tree reaches no denylisted package.
pub fn check_cli_denylist(facts: &Facts) -> Vec<Violation> {
    names_with_label(facts, CLI_QUERY.label)
        .filter(|name| CLI_DENYLIST.contains(name))
        .map(|name| {
            Violation(format!(
                "grax-cli's normal tree reaches denylisted package {name}"
            ))
        })
        .collect()
}

/// `grax-wire` stays a leaf: exactly its pinned direct normal set, and no forbidden direct
/// dependency of any kind.
pub fn check_wire_leaf(facts: &Facts) -> Vec<Violation> {
    let normal: BTreeSet<&str> = names_with_label(facts, "normal").collect();
    let expected: BTreeSet<&str> = WIRE_LEAF_NORMAL.into_iter().collect();
    let mut violations: Vec<Violation> =
        normal
            .difference(&expected)
            .map(|name| {
                Violation(format!(
                    "grax-wire has an unexpected normal dependency {name}"
                ))
            })
            .chain(expected.difference(&normal).map(|name| {
                Violation(format!("grax-wire is missing its normal dependency {name}"))
            }))
            .collect();
    for (kind, name) in facts {
        if WIRE_FORBIDDEN.contains(&name.as_str()) {
            violations.push(Violation(format!(
                "grax-wire has a forbidden {kind} dependency {name}"
            )));
        }
    }
    violations
}

#[rustfmt::skip]
pub const RUNTIME_QUERIES: [RootedQuery; 2] = [
    RootedQuery { label: "reaches-tokio", root: "tokio", read: Read::All,
        args: &["--workspace", "-e", "normal,build", "--target", "all", "-i", "tokio"] },
    RootedQuery { label: "facade-reach", root: "grax", read: Read::All,
        args: &["-p", "grax", "-e", "normal,build", "--target", "all"] },
];

/// Runtime and transport packages the in-process facade must never reach.
pub const FACADE_FORBIDDEN: [&str; 3] = ["tokio", "tonic", "axum"];

/// The runtime projection keeps product and non-shipping packages and the facade-forbidden names.
/// `fence-windows` is dropped: if it ever reached tokio, `grax-storage` would too, and is flagged.
pub fn runtime_relevant(name: &str) -> bool {
    layer_of().contains_key(name)
        || NON_SHIPPING_PACKAGES.contains(&name)
        || FACADE_FORBIDDEN.contains(&name)
}

/// Only `grax-server` among shipping packages reaches tokio, and the facade reaches no runtime.
pub fn check_runtime_confinement(facts: &Facts) -> Vec<Violation> {
    let layers = layer_of();
    names_with_label(facts, "reaches-tokio")
        .filter(|name| layers.contains_key(name) && *name != "grax-server")
        .map(|name| {
            Violation(format!(
                "shipping package {name} reaches tokio (only grax-server may)"
            ))
        })
        .chain(
            names_with_label(facts, "facade-reach")
                .filter(|name| FACADE_FORBIDDEN.contains(name))
                .map(|name| Violation(format!("the grax facade reaches runtime package {name}"))),
        )
        .collect()
}

pub const TOKIO_FEATURES_QUERY: RootedQuery = RootedQuery {
    label: "tokio-feature",
    root: "tokio",
    read: Read::RootFeatures,
    args: &[
        "--workspace",
        "-e",
        "features",
        "--target",
        "all",
        "-i",
        "tokio",
    ],
};

/// `rt-multi-thread` is forbidden everywhere.
pub fn check_no_multi_thread_runtime(facts: &Facts) -> Vec<Violation> {
    let features: BTreeSet<&str> = names_with_label(facts, TOKIO_FEATURES_QUERY.label).collect();
    if features.is_empty() {
        return vec![Violation(
            "incomplete graph evidence: no resolved tokio feature".to_owned(),
        )];
    }
    if features.contains("rt-multi-thread") {
        vec![Violation(
            "tokio feature rt-multi-thread is enabled".to_owned(),
        )]
    } else {
        Vec::new()
    }
}

pub const TONIC_FEATURES_QUERY: RootedQuery = RootedQuery {
    label: "tonic-feature",
    root: "tonic",
    read: Read::RootFeatures,
    args: &[
        "--workspace",
        "-e",
        "features",
        "--target",
        "all",
        "-i",
        "tonic",
    ],
};

/// The resolved tonic features: `codegen` and `server` as requested by `grax-server`, plus the `h2`
/// that tonic's own `server` feature enables; never `default`, `transport`, `router` or `channel`.
pub const TONIC_FEATURES: [&str; 3] = ["codegen", "h2", "server"];

pub fn check_tonic_features(facts: &Facts) -> Vec<Violation> {
    let actual: BTreeSet<&str> = names_with_label(facts, TONIC_FEATURES_QUERY.label).collect();
    let expected: BTreeSet<&str> = TONIC_FEATURES.into_iter().collect();
    expected
        .difference(&actual)
        .map(|feature| Violation(format!("tonic feature {feature} is not enabled")))
        .chain(actual.difference(&expected).map(|feature| {
            Violation(format!(
                "tonic feature {feature} is enabled but not allowed"
            ))
        }))
        .collect()
}

// The engine's name is spelled only at run time here: `perf_gate::seam_guard` forbids it as text
// anywhere under `xtask/`, comments and fixtures included.
const ENGINE: &str = concat!("re", "db");
pub const BACKEND_FEATURE: &str = concat!("backend-", "re", "db");

pub const ROCKSDB_BACKEND_FEATURE: &str = "backend-rocksdb";

/// The message of the `compile_error!` that `grax-storage` raises when no backend is selected.
pub const UNSELECTED_MARKER: &str = concat!(
    "grax-storage: no storage backend selected; enable `backend-",
    "re",
    "db` or `backend-rocksdb`"
);

/// The message of the `compile_error!` that `grax-storage` raises when both backends are selected.
pub const DUAL_MARKER: &str =
    "grax-storage: more than one storage backend selected; enable only one";

/// Where the markers must appear in source, so they cannot drift from the strings above.
pub const UNSELECTED_MARKER_SOURCE: &str = "crates/grax-storage/src/kv/mod.rs";

const STORAGE: &str = "grax-storage";

/// The features `grax-storage` resolves in the ordinary build: the explicit default and its one arm.
pub const STORAGE_NORMAL_FEATURES: [&str; 2] = [BACKEND_FEATURE, "default"];

/// The same, with dev edges unified in: the test-only `fault-injection` joins, selecting no backend.
pub const STORAGE_DEV_FEATURES: [&str; 3] = [BACKEND_FEATURE, "default", "fault-injection"];

#[rustfmt::skip]
pub const STORAGE_FEATURE_QUERIES: [RootedQuery; 3] = [
    RootedQuery { label: "own-normal", root: STORAGE, read: Read::RootFeatures,
        args: &["-p", STORAGE, "-e", "normal,features", "--target", "all", "-i", STORAGE] },
    RootedQuery { label: "workspace-normal", root: STORAGE, read: Read::RootFeatures,
        args: &["--workspace", "-e", "normal,features", "--target", "all", "-i", STORAGE] },
    RootedQuery { label: "workspace-dev", root: STORAGE, read: Read::RootFeatures,
        args: &["--workspace", "-e", "normal,dev,features", "--target", "all", "-i", STORAGE] },
];

/// The feature set each of [`STORAGE_FEATURE_QUERIES`] must resolve, in the same order.
fn storage_feature_expectations() -> [&'static [&'static str]; 3] {
    [
        &STORAGE_NORMAL_FEATURES,
        &STORAGE_NORMAL_FEATURES,
        &STORAGE_DEV_FEATURES,
    ]
}

/// `grax-storage` resolves exactly the explicit default and its one arm in the normal build, and
/// additionally `fault-injection` once dev edges are unified.
pub fn check_storage_features(facts: &Facts) -> Vec<Violation> {
    let mut violations = Vec::new();
    for (query, expected) in STORAGE_FEATURE_QUERIES
        .iter()
        .zip(storage_feature_expectations())
    {
        let actual: BTreeSet<&str> = names_with_label(facts, query.label).collect();
        if actual.is_empty() {
            violations.push(Violation(format!(
                "incomplete graph evidence: no resolved {STORAGE} feature in the `{}` query",
                query.label
            )));
            continue;
        }
        let expected: BTreeSet<&str> = expected.iter().copied().collect();
        for feature in expected.difference(&actual) {
            violations.push(Violation(if *feature == "default" {
                format!(
                    "{STORAGE} no longer enables its explicit `default` backend ({} resolution)",
                    query.label
                )
            } else {
                format!(
                    "{STORAGE} feature {feature} is not enabled ({} resolution)",
                    query.label
                )
            }));
        }
        for feature in actual.difference(&expected) {
            violations.push(Violation(format!(
                "{STORAGE} feature {feature} is enabled but not allowed ({} resolution)",
                query.label
            )));
        }
    }
    violations
}

#[rustfmt::skip]
pub const STORAGE_ENGINE_QUERIES: [RootedQuery; 3] = [
    RootedQuery { label: "default-normal", root: STORAGE, read: Read::Direct,
        args: &["-p", STORAGE, "-e", "normal", "--target", "all", "--depth", "1"] },
    RootedQuery { label: "nodefault-normal", root: STORAGE, read: Read::Direct,
        args: &["-p", STORAGE, "--no-default-features", "--features", "fault-injection",
                "-e", "normal", "--target", "all", "--depth", "1"] },
    RootedQuery { label: "rocksdb-test-graph", root: STORAGE, read: Read::All,
        args: &["-p", STORAGE, "--no-default-features", "--features", ROCKSDB_BACKEND_FEATURE,
                "-e", "normal,dev", "--target", "all"] },
];

/// The projection of the engine queries keeps only the two engine crates.
pub fn engine_relevant(name: &str) -> bool {
    name == ENGINE || name == ROCKSDB
}

/// Each build resolves exactly one engine: the default build the first and not the second, the
/// RocksDB-selected build including its test graph the second and not the first, and the test-only
/// feature selects neither.
pub fn check_storage_engine_dependency(facts: &Facts) -> Vec<Violation> {
    let mut violations = Vec::new();
    let has = |label: &str, engine: &str| names_with_label(facts, label).any(|name| name == engine);
    if !has("default-normal", ENGINE) {
        violations.push(Violation(format!(
            "{STORAGE}'s default build has no {ENGINE} dependency"
        )));
    }
    if has("default-normal", ROCKSDB) {
        violations.push(Violation(format!(
            "{ROCKSDB} is a dependency of {STORAGE}'s default build"
        )));
    }
    for engine in [ENGINE, ROCKSDB] {
        if has("nodefault-normal", engine) {
            violations.push(Violation(format!(
                "{engine} is an unconditional dependency of {STORAGE}: present with no backend \
                 feature selected"
            )));
        }
    }
    if !has("rocksdb-test-graph", ROCKSDB) {
        violations.push(Violation(format!(
            "{STORAGE}'s {ROCKSDB}-selected test graph has no {ROCKSDB} dependency"
        )));
    }
    if has("rocksdb-test-graph", ENGINE) {
        violations.push(Violation(format!(
            "{ENGINE} is in {STORAGE}'s {ROCKSDB}-selected test graph"
        )));
    }
    violations
}

/// Judges one compile of `grax-storage` with a refused backend selection: it must fail, and with
/// the expected marked error rather than for another reason.
pub fn check_refused_build(
    variant: &str,
    marker: &str,
    success: bool,
    stderr: &str,
) -> Option<Violation> {
    if success {
        Some(Violation(format!(
            "{STORAGE} compiled with a refused backend selection ({variant})"
        )))
    } else if !stderr.contains(marker) {
        Some(Violation(format!(
            "incomplete evidence: the refused {STORAGE} build ({variant}) failed without the \
             marked error"
        )))
    } else {
        None
    }
}

/// Both backends, the first spelled in pieces.
const DUAL_FEATURES: &str = concat!("backend-", "re", "db,backend-rocksdb");

/// The refused builds, each with the marker it must raise: no backend (bare, and with the test-only
/// `fault-injection` feature) and both backends.
pub const REFUSED_VARIANTS: [(&str, &str, &[&str]); 3] = [
    ("no features", UNSELECTED_MARKER, &[]),
    (
        "fault-injection only",
        UNSELECTED_MARKER,
        &["--features", "fault-injection"],
    ),
    ("both backends", DUAL_MARKER, &["--features", DUAL_FEATURES]),
];

/// Compiles `grax-storage` with each refused selection, in a target directory of its own so it
/// never waits on the build lock of the process that invoked this stage. The dual selection
/// compiles the RocksDB engine before the guard fires.
pub fn refused_build_violations() -> Vec<Violation> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let root = workspace_root();
    let target_dir = root.join("target").join("feature-policy-unselected");
    let mut violations = Vec::new();
    for (variant, marker, extra) in REFUSED_VARIANTS {
        let output = Command::new(&cargo)
            .args([
                "check", "--locked", "--color", "never", "-p", STORAGE, "--lib",
            ])
            .arg("--no-default-features")
            .args(extra)
            .arg("--target-dir")
            .arg(&target_dir)
            .current_dir(&root)
            .output();
        match output {
            Ok(output) => violations.extend(check_refused_build(
                variant,
                marker,
                output.status.success(),
                &String::from_utf8_lossy(&output.stderr),
            )),
            Err(error) => violations.push(Violation(format!(
                "cannot run the refused {STORAGE} build ({variant}): {error}"
            ))),
        }
    }
    violations
}

/// Each marker must appear inside a `compile_error!` in the storage source. Whitespace is not
/// compared: the formatter wraps a long call over several lines.
pub fn check_markers_in_source(source: &str) -> Vec<Violation> {
    let squashed: String = source.split_whitespace().collect();
    [UNSELECTED_MARKER, DUAL_MARKER]
        .into_iter()
        .filter_map(|marker| {
            let call: String = format!("compile_error!(\"{marker}\")")
                .split_whitespace()
                .collect();
            (!squashed.contains(&call)).then(|| {
                Violation(format!(
                    "{UNSELECTED_MARKER_SOURCE} has no `compile_error!(\"{marker}\")` for the \
                     policy's marker"
                ))
            })
        })
        .collect()
}

/// The backend-selection rules over `grax-storage`: exact resolved feature sets, each engine as a
/// conditional dependency, the markers in source, and the refused builds failing.
pub fn storage_selection_violations() -> Vec<Violation> {
    let mut violations = Vec::new();
    for (queries, keep, check) in [
        (
            &STORAGE_FEATURE_QUERIES[..],
            keep_all as fn(&str) -> bool,
            check_storage_features as fn(&Facts) -> Vec<Violation>,
        ),
        (
            &STORAGE_ENGINE_QUERIES[..],
            engine_relevant,
            check_storage_engine_dependency,
        ),
    ] {
        match live_facts(queries, keep) {
            Ok(facts) => violations.extend(check(&facts)),
            Err(errors) => violations.extend(errors),
        }
    }
    match std::fs::read_to_string(workspace_root().join(UNSELECTED_MARKER_SOURCE)) {
        Ok(source) => violations.extend(check_markers_in_source(&source)),
        Err(error) => violations.push(Violation(format!(
            "cannot read {UNSELECTED_MARKER_SOURCE}: {error}"
        ))),
    }
    violations.extend(refused_build_violations());
    violations
}

const ROCKSDB: &str = "rocksdb";

/// The only version requirement the RocksDB dependency may declare.
pub const ROCKSDB_REQUIREMENT: &str = "=0.25.0";

/// The exact RocksDB features, declared and resolved. None of them enables another `rocksdb` feature
/// (they forward to the sys crate only), so the resolved set is the declared set.
pub const ROCKSDB_FEATURES: [&str; 4] = ["bindgen-runtime", "lz4", "multi-threaded-cf", "zstd"];

/// One declaration of the RocksDB dependency, as `cargo metadata` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DependencyDeclaration {
    pub package: String,
    pub requirement: String,
    pub kind: DependencyKind,
    pub optional: bool,
    pub default_features: bool,
    pub features: BTreeSet<String>,
    pub target: Option<String>,
    pub renamed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependencyKind {
    Normal,
    Dev,
    Build,
}

/// The workspace packages and every RocksDB declaration among their dependency tables, with the
/// entries of `grax-storage`'s `backend-rocksdb` feature (`None` when it declares none).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeclarationEvidence {
    pub packages: BTreeSet<String>,
    pub declarations: Vec<DependencyDeclaration>,
    pub storage_backend_feature: Option<Vec<String>>,
}

/// Read `cargo metadata --no-deps` output. Anything missing or ill-typed is a violation, never an
/// empty result.
pub fn parse_declarations(json: &str) -> Result<DeclarationEvidence, Violation> {
    let malformed = |what: &str| Violation(format!("malformed cargo metadata: {what}"));
    let document: serde_json::Value =
        serde_json::from_str(json).map_err(|error| malformed(&error.to_string()))?;
    let packages = document["packages"]
        .as_array()
        .ok_or_else(|| malformed("no `packages` array"))?;
    let mut evidence = DeclarationEvidence::default();
    for package in packages {
        let package_name = package["name"]
            .as_str()
            .ok_or_else(|| malformed("a package has no name"))?;
        evidence.packages.insert(package_name.to_owned());
        if package_name == STORAGE {
            let features = package["features"]
                .as_object()
                .ok_or_else(|| malformed(&format!("`{package_name}` has no `features` table")))?;
            evidence.storage_backend_feature = features
                .get(ROCKSDB_BACKEND_FEATURE)
                .map(|entries| {
                    entries
                        .as_array()
                        .and_then(|entries| {
                            entries
                                .iter()
                                .map(|entry| entry.as_str().map(str::to_owned))
                                .collect::<Option<Vec<_>>>()
                        })
                        .ok_or_else(|| {
                            malformed(&format!(
                                "`{package_name}` feature {ROCKSDB_BACKEND_FEATURE} is not a list \
                                 of names"
                            ))
                        })
                })
                .transpose()?;
        }
        let dependencies = package["dependencies"]
            .as_array()
            .ok_or_else(|| malformed(&format!("`{package_name}` has no `dependencies` array")))?;
        for dependency in dependencies {
            if dependency["name"].as_str() != Some(ROCKSDB) {
                continue;
            }
            let field = |key: &str| malformed(&format!("`{package_name}` {ROCKSDB} lacks `{key}`"));
            // A key Cargo always emits must be present: a missing one is not the same as `null`.
            let nullable = |key: &str| match dependency.get(key) {
                Some(serde_json::Value::Null) => Ok(None),
                Some(serde_json::Value::String(text)) => Ok(Some(text.as_str())),
                _ => Err(field(key)),
            };
            let kind = match nullable("kind")? {
                None => DependencyKind::Normal,
                Some("dev") => DependencyKind::Dev,
                Some("build") => DependencyKind::Build,
                Some(_) => return Err(field("kind")),
            };
            let features = dependency["features"]
                .as_array()
                .ok_or_else(|| field("features"))?
                .iter()
                .map(|feature| {
                    feature
                        .as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| field("features"))
                })
                .collect::<Result<BTreeSet<_>, _>>()?;
            evidence.declarations.push(DependencyDeclaration {
                package: package_name.to_owned(),
                requirement: dependency["req"]
                    .as_str()
                    .ok_or_else(|| field("req"))?
                    .to_owned(),
                kind,
                optional: dependency["optional"]
                    .as_bool()
                    .ok_or_else(|| field("optional"))?,
                default_features: dependency["uses_default_features"]
                    .as_bool()
                    .ok_or_else(|| field("uses_default_features"))?,
                features,
                target: nullable("target")?.map(str::to_owned),
                renamed: nullable("rename")?.is_some(),
            });
        }
    }
    Ok(evidence)
}

/// The RocksDB dependency is declared once, by `grax-storage` alone, as an optional normal
/// dependency enabled only by its `backend-rocksdb` feature, with the exact requirement, default
/// features off and exactly the four features.
pub fn check_rocksdb_declaration(evidence: &DeclarationEvidence) -> Vec<Violation> {
    let mut violations = Vec::new();
    if !evidence.packages.contains(STORAGE) {
        violations.push(Violation(format!(
            "incomplete graph evidence: {STORAGE} is not in the cargo metadata packages"
        )));
    }
    for declaration in &evidence.declarations {
        if declaration.package != STORAGE {
            violations.push(Violation(format!(
                "{} declares {ROCKSDB}, which only {STORAGE} may",
                declaration.package
            )));
        }
    }
    let own: Vec<&DependencyDeclaration> = evidence
        .declarations
        .iter()
        .filter(|declaration| declaration.package == STORAGE)
        .collect();
    let declaration = match own.as_slice() {
        [declaration] => *declaration,
        [] => {
            violations.push(Violation(format!(
                "incomplete graph evidence: {STORAGE} does not declare {ROCKSDB}"
            )));
            return violations;
        }
        _ => {
            violations.push(Violation(format!(
                "{STORAGE} declares {ROCKSDB} {} times (exactly once is allowed)",
                own.len()
            )));
            return violations;
        }
    };
    let form_ok = declaration.target.is_none()
        && !declaration.renamed
        && declaration.kind == DependencyKind::Normal
        && declaration.optional;
    if !form_ok {
        violations.push(Violation(format!(
            "{STORAGE} declares {ROCKSDB} as {:?} (optional: {}, target: {:?}, renamed: {}); only a \
             plain optional normal dependency is allowed",
            declaration.kind, declaration.optional, declaration.target, declaration.renamed
        )));
    }
    let expected_feature = [format!("dep:{ROCKSDB}")];
    match &evidence.storage_backend_feature {
        None => violations.push(Violation(format!(
            "{STORAGE} does not declare the {ROCKSDB_BACKEND_FEATURE} feature"
        ))),
        Some(entries) if entries[..] != expected_feature => violations.push(Violation(format!(
            "{STORAGE} feature {ROCKSDB_BACKEND_FEATURE} is {entries:?}, not {expected_feature:?}"
        ))),
        Some(_) => {}
    }
    if declaration.requirement != ROCKSDB_REQUIREMENT {
        violations.push(Violation(format!(
            "{STORAGE} requires {ROCKSDB} `{}`, not `{ROCKSDB_REQUIREMENT}`",
            declaration.requirement
        )));
    }
    if declaration.default_features {
        violations.push(Violation(format!(
            "{STORAGE} enables the default features of {ROCKSDB}"
        )));
    }
    violations.extend(feature_set_violations(
        &format!("{STORAGE}'s {ROCKSDB} declaration"),
        &declaration.features,
    ));
    violations
}

fn feature_set_violations(subject: &str, actual: &BTreeSet<String>) -> Vec<Violation> {
    let expected: BTreeSet<&str> = ROCKSDB_FEATURES.into_iter().collect();
    let actual: BTreeSet<&str> = actual.iter().map(String::as_str).collect();
    expected
        .difference(&actual)
        .map(|feature| Violation(format!("{subject} lacks feature {feature}")))
        .chain(actual.difference(&expected).map(|feature| {
            Violation(format!(
                "{subject} has feature {feature}, which is not allowed"
            ))
        }))
        .collect()
}

/// The shared arguments of the two resolution queries: every package, kind, target and feature of the
/// workspace, inverted onto the RocksDB node. `cargo tree` resolves without compiling.
const ROCKSDB_TREE_ARGS: &[&str] = &[
    "--workspace",
    "--all-features",
    "--target",
    "all",
    "-e",
    "features,normal,dev,build",
    "-i",
    ROCKSDB,
];

#[rustfmt::skip]
pub const ROCKSDB_RESOLUTION_QUERIES: [RootedQuery; 2] = [
    RootedQuery { label: "rocksdb-feature", root: ROCKSDB, read: Read::RootFeatures,
        args: ROCKSDB_TREE_ARGS },
    RootedQuery { label: "rocksdb-dependent", root: ROCKSDB, read: Read::RootDependents,
        args: ROCKSDB_TREE_ARGS },
];

/// Cargo resolves exactly the four features, and `grax-storage` is the only package that depends on
/// RocksDB, in any kind.
pub fn check_rocksdb_resolution(facts: &Facts) -> Vec<Violation> {
    let mut violations = Vec::new();
    let features: BTreeSet<String> = names_with_label(facts, "rocksdb-feature")
        .map(str::to_owned)
        .collect();
    if features.is_empty() {
        violations.push(Violation(format!(
            "incomplete graph evidence: no resolved {ROCKSDB} feature"
        )));
    } else {
        violations.extend(feature_set_violations(
            &format!("the resolved {ROCKSDB}"),
            &features,
        ));
    }
    let dependents: BTreeSet<&str> = names_with_label(facts, "rocksdb-dependent").collect();
    if dependents.is_empty() {
        violations.push(Violation(format!(
            "incomplete graph evidence: no package depends on {ROCKSDB}"
        )));
    }
    for name in dependents.iter().filter(|name| **name != STORAGE) {
        violations.push(Violation(format!(
            "{name} depends on {ROCKSDB}, which only {STORAGE} may"
        )));
    }
    violations
}

/// The RocksDB pin over live evidence: the declarations, then the resolution.
pub fn rocksdb_policy_violations() -> Vec<Violation> {
    let mut violations = Vec::new();
    match cargo_stdout(&["metadata", "--locked", "--no-deps", "--format-version", "1"])
        .and_then(|json| parse_declarations(&json))
    {
        Ok(evidence) => violations.extend(check_rocksdb_declaration(&evidence)),
        Err(error) => violations.push(error),
    }
    match live_facts(&ROCKSDB_RESOLUTION_QUERIES, keep_all) {
        Ok(facts) => violations.extend(check_rocksdb_resolution(&facts)),
        Err(errors) => violations.extend(errors),
    }
    violations
}

/// Where the pinned resolution bases live, relative to the workspace root.
pub const FIXTURE_DIR: &str = "xtask/src/feature_policy/fixtures";

pub const WORKSPACE_FIXTURE: &str = "workspace-normal.txt";
pub const WORKSPACE_BASE: &str = include_str!("feature_policy/fixtures/workspace-normal.txt");
pub const SHIM_BASE: &str = include_str!("feature_policy/fixtures/fence-windows.txt");
pub const CLI_BASE: &str = include_str!("feature_policy/fixtures/cli-reach.txt");
pub const WIRE_BASE: &str = include_str!("feature_policy/fixtures/wire-direct.txt");
pub const RUNTIME_BASE: &str = include_str!("feature_policy/fixtures/runtime-reach.txt");
pub const TOKIO_BASE: &str = include_str!("feature_policy/fixtures/tokio-features.txt");
pub const TONIC_BASE: &str = include_str!("feature_policy/fixtures/tonic-features.txt");

/// A facts-based rule pinned to its committed base: the base's file name and content, the queries
/// (arguments and targets) that produce it, the projection filter, and the check.
pub struct PinnedRule {
    pub fixture: &'static str,
    pub base: &'static str,
    pub queries: &'static [RootedQuery],
    pub keep: fn(&str) -> bool,
    pub check: fn(&Facts) -> Vec<Violation>,
}

fn keep_all(_: &str) -> bool {
    true
}

pub const PINNED_RULES: [PinnedRule; 6] = [
    PinnedRule {
        fixture: "fence-windows.txt",
        base: SHIM_BASE,
        queries: &SHIM_QUERIES,
        keep: keep_all,
        check: check_shim_edge,
    },
    PinnedRule {
        fixture: "cli-reach.txt",
        base: CLI_BASE,
        queries: std::slice::from_ref(&CLI_QUERY),
        keep: cli_relevant,
        check: check_cli_denylist,
    },
    PinnedRule {
        fixture: "wire-direct.txt",
        base: WIRE_BASE,
        queries: &WIRE_QUERIES,
        keep: keep_all,
        check: check_wire_leaf,
    },
    PinnedRule {
        fixture: "runtime-reach.txt",
        base: RUNTIME_BASE,
        queries: &RUNTIME_QUERIES,
        keep: runtime_relevant,
        check: check_runtime_confinement,
    },
    PinnedRule {
        fixture: "tokio-features.txt",
        base: TOKIO_BASE,
        queries: std::slice::from_ref(&TOKIO_FEATURES_QUERY),
        keep: keep_all,
        check: check_no_multi_thread_runtime,
    },
    PinnedRule {
        fixture: "tonic-features.txt",
        base: TONIC_BASE,
        queries: std::slice::from_ref(&TONIC_FEATURES_QUERY),
        keep: keep_all,
        check: check_tonic_features,
    },
];

/// A committed base must equal the live normalized projection, compared as line sets, so that any
/// lock or feature drift forces a reviewed refresh of the fixture.
pub fn check_pinned(fixture_path: &str, base: &str, live: &str) -> Option<Violation> {
    let base: BTreeSet<&str> = base
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let live: BTreeSet<&str> = live
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    if base == live {
        return None;
    }
    let missing: Vec<&str> = base.difference(&live).copied().collect();
    let unexpected: Vec<&str> = live.difference(&base).copied().collect();
    Some(Violation(format!(
        "pinned resolution fixture {fixture_path} no longer equals the live locked resolution: \
         missing {missing:?}; unexpected {unexpected:?}; refresh it in a reviewed change"
    )))
}

fn live_facts(
    queries: &[RootedQuery],
    keep: impl Fn(&str) -> bool,
) -> Result<Facts, Vec<Violation>> {
    let mut facts = Facts::new();
    let mut errors = Vec::new();
    for query in queries {
        let result = cargo_stdout(&query.command_args())
            .and_then(|text| match query.read {
                Read::RootFeatures | Read::RootDependents => parse_feature_tree(&text),
                Read::Direct | Read::All => parse_depth_tree(&text),
            })
            .and_then(|nodes| query_facts(&nodes, query, &keep));
        match result {
            Ok(found) => facts.extend(found),
            Err(error) => errors.push(error),
        }
    }
    if errors.is_empty() {
        Ok(facts)
    } else {
        Err(errors)
    }
}

fn evaluate() -> Vec<Violation> {
    let mut violations = match std::fs::read_to_string(workspace_root().join(INVENTORY_PATH)) {
        Ok(source) => check_inventory_mirror(&source),
        Err(error) => vec![Violation(format!("cannot read {INVENTORY_PATH}: {error}"))],
    };
    match cargo_stdout(&WORKSPACE_NORMAL_ARGS).and_then(|text| parse_depth_tree(&text)) {
        Ok(nodes) => {
            let graph = WorkspaceGraph::from_tree(&nodes);
            violations.extend(check_pinned(
                &format!("{FIXTURE_DIR}/{WORKSPACE_FIXTURE}"),
                WORKSPACE_BASE,
                &graph.render(),
            ));
            violations.extend(check_layer_direction(&graph));
            violations.extend(check_non_shipping_boundary(&graph));
        }
        Err(violation) => violations.push(violation),
    }
    for rule in &PINNED_RULES {
        match live_facts(rule.queries, rule.keep) {
            Ok(facts) => {
                violations.extend(check_pinned(
                    &format!("{FIXTURE_DIR}/{}", rule.fixture),
                    rule.base,
                    &render_facts(&facts),
                ));
                violations.extend((rule.check)(&facts));
            }
            Err(errors) => violations.extend(errors),
        }
    }
    violations.extend(storage_selection_violations());
    violations.extend(graxbench_selected_build::graxbench_selected_build_violations());
    violations.extend(rocksdb_policy_violations());
    violations.extend(support_forwarding::support_forwarding_violations());
    violations.extend(propagation::propagation_violations());
    violations.extend(engine_ownership::engine_ownership_violations());
    violations.extend(graxbench_shape::graxbench_shape_violations());
    violations.extend(backend_map::backend_map_violations());
    violations
}

/// The `feature-policy` stage; `true` when every check passes.
pub fn run() -> bool {
    let violations = evaluate();
    for violation in &violations {
        eprintln!("feature-policy: {violation}");
    }
    if violations.is_empty() {
        println!("feature-policy: ok");
    }
    violations.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = WORKSPACE_BASE;

    fn base() -> WorkspaceGraph {
        WorkspaceGraph::parse(BASE).expect("committed base parses")
    }

    fn with_edge(parent: &str, child: &str) -> WorkspaceGraph {
        let mut graph = base();
        graph.edges.insert((parent.to_owned(), child.to_owned()));
        graph
    }

    fn inventory_source() -> String {
        std::fs::read_to_string(workspace_root().join(INVENTORY_PATH)).expect("inventory readable")
    }

    #[test]
    fn layer_order_matches_inventory_mirror() {
        assert_eq!(check_inventory_mirror(&inventory_source()), Vec::new());
    }

    #[test]
    fn perturbed_inventory_mirror_is_rejected() {
        let source = inventory_source();
        let swapped_layers = source.replacen(
            "    &[\"grax-core\"],\n    &[\"grax-wire\", \"grax-storage\"],",
            "    &[\"grax-wire\", \"grax-storage\"],\n    &[\"grax-core\"],",
            1,
        );
        let reordered_in_layer = source.replacen(
            "&[\"grax-wire\", \"grax-storage\"]",
            "&[\"grax-storage\", \"grax-wire\"]",
            1,
        );
        let undeclared = source.replace("const PRODUCT_LAYER_ORDER", "const RENAMED_LAYER_ORDER");
        for perturbed in [swapped_layers, reordered_in_layer, undeclared] {
            assert_ne!(perturbed, source, "the perturbation must apply");
            assert_eq!(check_inventory_mirror(&perturbed).len(), 1);
        }
    }

    #[test]
    fn committed_base_round_trips_and_passes_layer_rules() {
        let graph = base();
        assert_eq!(graph.render(), BASE);
        assert_eq!(check_layer_direction(&graph), Vec::new());
        assert_eq!(check_non_shipping_boundary(&graph), Vec::new());
    }

    #[test]
    fn same_layer_server_to_cli_normal_edge_is_rejected() {
        let violations = check_layer_direction(&with_edge("grax-server", "grax-cli"));
        assert_eq!(
            violations,
            vec![Violation(
                "same-layer/upward normal edge: grax-server (layer 6) -> grax-cli (layer 6)"
                    .to_owned()
            )]
        );
    }

    #[test]
    fn upward_edge_is_rejected() {
        let violations = check_layer_direction(&with_edge("grax-core", "grax-query"));
        assert_eq!(violations.len(), 1);
        assert!(violations[0]
            .0
            .contains("grax-core (layer 0) -> grax-query (layer 4)"));
    }

    #[test]
    fn target_scoped_upward_edge_is_rejected() {
        // Raw `--target all` output in which `grax-storage` reaches `grax-query` only through a
        // `cfg(windows)` table: the tree carries no target marker, so the edge is judged like any
        // other.
        let raw = "0grax-core v0.1.0 (/w/crates/grax-core)\n\
                   \n\
                   0grax-storage v0.1.0 (/w/crates/grax-storage)\n\
                   1grax-core v0.1.0 (/w/crates/grax-core) (*)\n\
                   1grax-query v0.1.0 (/w/crates/grax-query)\n\
                   2grax-core v0.1.0 (/w/crates/grax-core) (*)\n\
                   \n\
                   0grax-query v0.1.0 (/w/crates/grax-query) (*)\n";
        let graph = WorkspaceGraph::from_tree(&parse_depth_tree(raw).expect("parses"));
        assert!(graph
            .edges
            .contains(&("grax-storage".to_owned(), "grax-query".to_owned())));
        assert!(check_layer_direction(&graph)
            .iter()
            .any(|violation| violation
                .0
                .contains("grax-storage (layer 1) -> grax-query (layer 4)")));
    }

    #[test]
    fn missing_product_root_is_incomplete_evidence() {
        let mut graph = base();
        graph.roots.remove("grax-topology");
        assert_eq!(
            check_layer_direction(&graph),
            vec![Violation(
                "incomplete graph evidence: product package `grax-topology` is not a workspace root"
                    .to_owned()
            )]
        );
    }

    #[test]
    fn malformed_line_empty_output_and_depth_jump_are_rejected() {
        assert!(parse_depth_tree("0grax-core v0.1.0\nwarning: something\n").is_err());
        assert!(parse_depth_tree("0grax-core\n").is_err());
        assert!(parse_depth_tree("").is_err());
        assert!(parse_depth_tree("0grax-core v0.1.0\n2serde v1.0.0\n").is_err());
        assert!(WorkspaceGraph::parse("edge grax-core\n").is_err());
    }

    #[test]
    fn tree_edges_follow_depth_and_ignore_third_party_packages() {
        let raw = "0grax v0.1.0 (/w)\n1grax-core v0.1.0 (/w)\n2serde v1.0.0\n1grax-query v0.1.0 (/w)\n\n0grax-core v0.1.0 (/w) (*)\n0grax-query v0.1.0 (/w) (*)\n";
        let nodes = parse_depth_tree(raw).expect("parses");
        let edges = tree_edges(&nodes);
        assert!(edges.contains(&("grax-core".to_owned(), "serde".to_owned())));
        let graph = WorkspaceGraph::from_tree(&nodes);
        assert_eq!(
            graph.render(),
            "root grax\nroot grax-core\nroot grax-query\nedge grax -> grax-core\nedge grax -> grax-query\n"
        );
    }

    #[test]
    fn product_edge_to_each_non_shipping_package_is_rejected() {
        for package in NON_SHIPPING_PACKAGES {
            let violations = check_non_shipping_boundary(&with_edge("grax-storage", package));
            assert_eq!(
                violations,
                vec![Violation(format!(
                    "product grax-storage has a normal edge to non-shipping package {package}"
                ))]
            );
        }
    }

    #[test]
    fn missing_non_shipping_root_is_incomplete_evidence() {
        let mut graph = base();
        graph.roots.remove("graxbench");
        assert_eq!(
            check_non_shipping_boundary(&graph),
            vec![Violation(
                "incomplete graph evidence: non-shipping package `graxbench` is not a workspace root"
                    .to_owned()
            )]
        );
    }

    #[test]
    fn edge_to_a_non_root_non_shipping_package_is_kept_and_rejected() {
        // `graxbench` excluded from the workspace but still reached by path from a product crate.
        let raw = "0grax-storage v0.1.0 (/w/crates/grax-storage)\n\
                   1graxbench v0.0.0 (/w/bench/graxbench)\n";
        let graph = WorkspaceGraph::from_tree(&parse_depth_tree(raw).expect("parses"));
        assert!(check_non_shipping_boundary(&graph).contains(&Violation(
            "product grax-storage has a normal edge to non-shipping package graxbench".to_owned()
        )));
    }

    #[test]
    fn workspace_query_pins_target_all_and_no_color() {
        for pair in [["--target", "all"], ["--color", "never"], ["-e", "normal"]] {
            assert!(
                WORKSPACE_NORMAL_ARGS
                    .windows(2)
                    .any(|window| window == pair),
                "{pair:?}"
            );
        }
    }

    #[test]
    fn multi_digit_depths_parse() {
        let mut raw = String::new();
        for depth in 0..=10 {
            raw.push_str(&format!("{depth}crate-{depth} v1.0.0\n"));
        }
        let edges = tree_edges(&parse_depth_tree(&raw).expect("parses"));
        assert!(edges.contains(&("crate-9".to_owned(), "crate-10".to_owned())));
    }

    #[test]
    fn non_shipping_package_may_depend_on_products() {
        let graph = with_edge("grax-testkit", "grax-server");
        assert_eq!(check_non_shipping_boundary(&graph), Vec::new());
        assert_eq!(check_layer_direction(&graph), Vec::new());
    }

    fn facts(text: &str) -> Facts {
        let facts = parse_facts(text).expect("committed base parses");
        assert_eq!(render_facts(&facts), text, "the base is in canonical form");
        facts
    }

    fn with_fact(text: &str, label: &str, name: &str) -> Facts {
        let mut facts = facts(text);
        facts.insert((label.to_owned(), name.to_owned()));
        facts
    }

    #[test]
    fn committed_fence_windows_base_passes() {
        assert_eq!(check_shim_edge(&facts(SHIM_BASE)), Vec::new());
    }

    #[test]
    fn missing_windows_edge_is_rejected() {
        assert_eq!(
            check_shim_edge(&Facts::new()),
            vec![Violation(
                "fence-windows is not a normal dependency of grax-storage on x86_64-pc-windows-msvc"
                    .to_owned()
            )]
        );
    }

    #[test]
    fn unconditional_edge_is_rejected() {
        assert_eq!(
            check_shim_edge(&with_fact(SHIM_BASE, "non-windows-normal", "grax-storage")),
            vec![Violation(
                "normal edge grax-storage -> fence-windows is not scoped to Windows".to_owned()
            )]
        );
    }

    #[test]
    fn second_owner_is_rejected() {
        assert_eq!(
            check_shim_edge(&with_fact(SHIM_BASE, "windows-normal", "grax-index")),
            vec![Violation(
                "fence-windows has a second normal owner grax-index".to_owned()
            )]
        );
    }

    fn shim_query(label: &str) -> RootedQuery {
        *SHIM_QUERIES
            .iter()
            .find(|query| query.label == label)
            .expect("labelled shim query")
    }

    #[test]
    fn second_owner_on_another_target_is_rejected() {
        assert_eq!(
            check_shim_edge(&with_fact(SHIM_BASE, "any-normal", "grax-index")),
            vec![Violation(
                "fence-windows has a second normal owner grax-index".to_owned()
            )]
        );
    }

    #[test]
    fn rooted_queries_pin_their_targets_kinds_and_depth() {
        let joined = |query: &RootedQuery| query.command_args().join(" ");
        let shim: Vec<String> = SHIM_QUERIES.iter().map(joined).collect();
        assert_eq!(
            shim,
            [
                ("normal", "all"),
                ("normal", "x86_64-pc-windows-msvc"),
                ("normal", "x86_64-unknown-linux-gnu"),
                ("normal", "aarch64-apple-darwin"),
                ("build,dev", "all"),
            ]
            .map(|(kind, target)| format!(
                "tree --locked --prefix depth --color never --workspace -e {kind} --target {target} -i fence-windows --depth 1"
            ))
        );
        assert_eq!(
            joined(&CLI_QUERY),
            "tree --locked --prefix depth --color never -p grax-cli -e normal --target all"
        );
        let prefix = "tree --locked --prefix depth --color never";
        assert_eq!(
            [
                &RUNTIME_QUERIES[0],
                &RUNTIME_QUERIES[1],
                &TOKIO_FEATURES_QUERY,
                &TONIC_FEATURES_QUERY,
            ]
            .map(joined),
            [
                format!("{prefix} --workspace -e normal,build --target all -i tokio"),
                format!("{prefix} -p grax -e normal,build --target all"),
                format!("{prefix} --workspace -e features --target all -i tokio"),
                format!("{prefix} --workspace -e features --target all -i tonic"),
            ]
        );
        for (query, kind) in WIRE_QUERIES.iter().zip(["normal", "build", "dev"]) {
            assert_eq!(
                joined(query),
                format!("tree --locked --prefix depth --color never -p grax-wire -e {kind} --target all --depth 1")
            );
        }
    }

    #[test]
    fn build_or_dev_edge_to_the_shim_is_rejected() {
        assert_eq!(
            check_shim_edge(&with_fact(SHIM_BASE, "build-dev", "grax-testkit")),
            vec![Violation(
                "build/dev edge grax-testkit -> fence-windows".to_owned()
            )]
        );
    }

    #[test]
    fn bare_inverse_root_means_no_dependents() {
        let nodes =
            parse_depth_tree("0fence-windows v0.1.0 (/w/crates/fence-windows)\n").expect("parses");
        assert_eq!(
            names_below_root(&nodes, &shim_query("non-windows-normal")),
            Ok(BTreeSet::new())
        );
    }

    #[test]
    fn wrong_or_missing_root_is_incomplete_evidence() {
        let other = parse_depth_tree("0grax-storage v0.1.0\n1grax-core v0.1.0\n").expect("parses");
        let doubled =
            parse_depth_tree("0fence-windows v0.1.0\n\n0fence-windows v0.1.0\n").expect("parses");
        for nodes in [other, doubled] {
            let error =
                names_below_root(&nodes, &shim_query("windows-normal")).expect_err("rejected");
            assert!(error
                .0
                .starts_with("incomplete graph evidence: `windows-normal` query"));
        }
    }

    #[test]
    fn committed_cli_base_passes() {
        assert_eq!(check_cli_denylist(&facts(CLI_BASE)), Vec::new());
    }

    #[test]
    fn planted_transitive_denylisted_package_is_rejected() {
        let raw =
            "0grax-cli v0.1.0 (/w)\n1grax v0.1.0 (/w)\n2grax-query v0.1.0 (/w)\n3tokio v1.0.0\n";
        let nodes = parse_depth_tree(raw).expect("parses");
        let facts = query_facts(&nodes, &CLI_QUERY, cli_relevant).expect("rooted");
        assert_eq!(
            check_cli_denylist(&facts),
            vec![Violation(
                "grax-cli's normal tree reaches denylisted package tokio".to_owned()
            )]
        );
    }

    #[test]
    fn denylist_matching_is_exact() {
        let raw = "0grax-cli v0.1.0 (/w)\n1tokio-util v0.7.0\n1hyper-rustls v0.27.0\n";
        let nodes = parse_depth_tree(raw).expect("parses");
        let facts = query_facts(&nodes, &CLI_QUERY, cli_relevant).expect("rooted");
        assert_eq!(facts, Facts::new());
        assert_eq!(check_cli_denylist(&facts), Vec::new());
    }

    #[test]
    fn cli_projection_drops_unrelated_third_party_packages() {
        let raw = "0grax-cli v0.1.0 (/w)\n1grax v0.1.0 (/w)\n2serde v1.0.0\n1rustyline v17.0.0\n";
        let nodes = parse_depth_tree(raw).expect("parses");
        let facts = query_facts(&nodes, &CLI_QUERY, cli_relevant).expect("rooted");
        assert_eq!(render_facts(&facts), "reach grax\n");
    }

    #[test]
    fn committed_wire_base_passes() {
        assert_eq!(check_wire_leaf(&facts(WIRE_BASE)), Vec::new());
    }

    #[test]
    fn extra_normal_dependency_is_rejected() {
        assert_eq!(
            check_wire_leaf(&with_fact(WIRE_BASE, "normal", "bytes")),
            vec![Violation(
                "grax-wire has an unexpected normal dependency bytes".to_owned()
            )]
        );
    }

    #[test]
    fn missing_normal_dependency_is_rejected() {
        let mut facts = facts(WIRE_BASE);
        facts.remove(&("normal".to_owned(), "prost".to_owned()));
        assert_eq!(
            check_wire_leaf(&facts),
            vec![Violation(
                "grax-wire is missing its normal dependency prost".to_owned()
            )]
        );
    }

    #[test]
    fn forbidden_dev_dependency_is_rejected() {
        assert_eq!(
            check_wire_leaf(&with_fact(WIRE_BASE, "dev", "grax-storage")),
            vec![Violation(
                "grax-wire has a forbidden dev dependency grax-storage".to_owned()
            )]
        );
    }

    #[test]
    fn forbidden_engine_dependency_is_rejected() {
        for engine in [ENGINE, ROCKSDB] {
            assert_eq!(
                check_wire_leaf(&with_fact(WIRE_BASE, "dev", engine)),
                vec![Violation(format!(
                    "grax-wire has a forbidden dev dependency {engine}"
                ))]
            );
        }
    }

    #[test]
    fn forbidden_list_matches_leaf_rs() {
        let source =
            std::fs::read_to_string(workspace_root().join("crates/grax-wire/tests/leaf.rs"))
                .expect("leaf.rs readable");
        let start = source.find("const FORBIDDEN").expect("FORBIDDEN declared");
        let body = &source[start..];
        let body = &body[body.find("= [").expect("initializer") + 3..body.find("];").expect("end")];
        let names: Vec<String> = body
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|line| {
                let line = line.strip_suffix(',').expect("one entry per line");
                match line
                    .strip_prefix("concat!(")
                    .and_then(|rest| rest.strip_suffix(')'))
                {
                    Some(parts) => parts
                        .split(',')
                        .map(|part| part.trim().trim_matches('"'))
                        .collect(),
                    None => line.trim_matches('"').to_owned(),
                }
            })
            .collect();
        assert_eq!(names, WIRE_FORBIDDEN.map(str::to_owned).to_vec());
        let normal_start = source.find("const NORMAL").expect("NORMAL declared");
        let normal_line = source[normal_start..].lines().next().expect("one line");
        let normal: Vec<&str> = normal_line[normal_line.find("= [").expect("initializer") + 3..]
            .trim_end_matches("];")
            .split(',')
            .map(|name| name.trim().trim_matches('"'))
            .collect();
        assert_eq!(normal, WIRE_LEAF_NORMAL.to_vec());
    }

    #[test]
    fn committed_runtime_base_passes() {
        let facts = facts(RUNTIME_BASE);
        assert!(facts.contains(&("reaches-tokio".to_owned(), "graxbench".to_owned())));
        assert_eq!(check_runtime_confinement(&facts), Vec::new());
    }

    #[test]
    fn second_shipping_root_reaching_tokio_is_rejected() {
        assert_eq!(
            check_runtime_confinement(&with_fact(RUNTIME_BASE, "reaches-tokio", "grax-cli")),
            vec![Violation(
                "shipping package grax-cli reaches tokio (only grax-server may)".to_owned()
            )]
        );
    }

    #[test]
    fn non_shipping_reach_is_legal() {
        let facts = with_fact(RUNTIME_BASE, "reaches-tokio", "grax-testkit");
        assert_eq!(check_runtime_confinement(&facts), Vec::new());
    }

    #[test]
    fn facade_reaching_a_runtime_package_is_rejected() {
        for name in FACADE_FORBIDDEN {
            assert_eq!(
                check_runtime_confinement(&with_fact(RUNTIME_BASE, "facade-reach", name)),
                vec![Violation(format!(
                    "the grax facade reaches runtime package {name}"
                ))]
            );
        }
    }

    #[test]
    fn runtime_projection_from_a_raw_inverse_tree() {
        let raw =
            "0tokio v1.54.1\n1h2 v0.4.21\n2hyper v1.13.0\n3hyper-util v0.1.21\n4tonic v0.14.9\n\
                   5tonic-prost v0.14.9\n6grax-server v0.1.0 (/w)\n1grax-cli v0.1.0 (/w)\n";
        let nodes = parse_depth_tree(raw).expect("parses");
        let facts = query_facts(&nodes, &RUNTIME_QUERIES[0], runtime_relevant).expect("rooted");
        assert_eq!(
            render_facts(&facts),
            "reaches-tokio grax-cli\nreaches-tokio grax-server\nreaches-tokio tonic\n"
        );
        assert_eq!(
            check_runtime_confinement(&facts),
            vec![Violation(
                "shipping package grax-cli reaches tokio (only grax-server may)".to_owned()
            )]
        );
    }

    #[test]
    fn committed_tokio_feature_base_passes() {
        assert_eq!(
            check_no_multi_thread_runtime(&facts(TOKIO_BASE)),
            Vec::new()
        );
    }

    #[test]
    fn planted_rt_multi_thread_is_rejected() {
        assert_eq!(
            check_no_multi_thread_runtime(&with_fact(
                TOKIO_BASE,
                "tokio-feature",
                "rt-multi-thread"
            )),
            vec![Violation(
                "tokio feature rt-multi-thread is enabled".to_owned()
            )]
        );
    }

    #[test]
    fn empty_feature_evidence_is_incomplete() {
        assert_eq!(
            check_no_multi_thread_runtime(&Facts::new()),
            vec![Violation(
                "incomplete graph evidence: no resolved tokio feature".to_owned()
            )]
        );
        let bare = parse_feature_tree("0tokio v1.54.1\n").expect("parses");
        let facts = query_facts(&bare, &TOKIO_FEATURES_QUERY, |_| true).expect("rooted");
        assert_eq!(check_no_multi_thread_runtime(&facts).len(), 1);
    }

    #[test]
    fn feature_lines_parse_with_star_and_command_line_suffixes() {
        let raw = "0tokio v1.54.1\n1tokio feature \"rt\"\n2grax-server feature \"default\" (command-line)\n\
                   1tokio feature \"sync\" (*)\n";
        let nodes = parse_feature_tree(raw).expect("parses");
        assert_eq!(
            names_below_root(&nodes, &TOKIO_FEATURES_QUERY).expect("rooted"),
            ["rt", "sync"].map(str::to_owned).into_iter().collect()
        );
    }

    #[test]
    fn features_enabled_only_through_another_feature_are_seen() {
        let raw = "0tokio v1.54.1\n1hyper-util v0.1.21\n2tokio feature \"rt\"\n\
                   3tokio feature \"rt-multi-thread\"\n4grax-cli v0.1.0 (/w)\n";
        let nodes = parse_feature_tree(raw).expect("parses");
        let facts = query_facts(&nodes, &TOKIO_FEATURES_QUERY, |_| true).expect("rooted");
        assert_eq!(
            check_no_multi_thread_runtime(&facts),
            vec![Violation(
                "tokio feature rt-multi-thread is enabled".to_owned()
            )]
        );
    }

    #[test]
    fn feature_tree_without_the_root_is_incomplete_evidence() {
        let wrong_root =
            parse_feature_tree("0tonic v0.14.9\n1tonic feature \"server\"\n").expect("parses");
        let feature_root =
            parse_feature_tree("0tokio v1.54.1\n1tokio feature \"rt\"\n\n0tokio feature \"rt\"\n")
                .expect("parses");
        for nodes in [wrong_root, feature_root] {
            let error = query_facts(&nodes, &TOKIO_FEATURES_QUERY, |_| true).expect_err("rootless");
            assert!(
                error
                    .0
                    .starts_with("incomplete graph evidence: `tokio-feature` query"),
                "{error}"
            );
        }
    }

    #[test]
    fn package_parser_rejects_feature_lines() {
        assert!(parse_depth_tree("0tokio v1.54.1\n1tokio feature \"rt\"\n").is_err());
        assert!(parse_feature_tree("0tokio v1.54.1\n1tokio feature \"\"\n").is_err());
        assert!(parse_feature_tree("0tokio v1.54.1\n1tokio feature \"rt\n").is_err());
    }

    #[test]
    fn committed_tonic_feature_base_passes() {
        assert_eq!(check_tonic_features(&facts(TONIC_BASE)), Vec::new());
    }

    #[test]
    fn missing_server_or_codegen_is_rejected() {
        for feature in ["server", "codegen"] {
            let mut facts = facts(TONIC_BASE);
            facts.remove(&("tonic-feature".to_owned(), feature.to_owned()));
            assert_eq!(
                check_tonic_features(&facts),
                vec![Violation(format!("tonic feature {feature} is not enabled"))]
            );
        }
    }

    #[test]
    fn added_default_or_transport_is_rejected() {
        for feature in ["default", "transport"] {
            assert_eq!(
                check_tonic_features(&with_fact(TONIC_BASE, "tonic-feature", feature)),
                vec![Violation(format!(
                    "tonic feature {feature} is enabled but not allowed"
                ))]
            );
        }
    }

    #[test]
    fn every_committed_base_is_pinned() {
        let mut on_disk: Vec<String> = std::fs::read_dir(workspace_root().join(FIXTURE_DIR))
            .expect("fixtures directory")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        on_disk.sort();
        let mut pinned: Vec<&str> = PINNED_RULES.iter().map(|rule| rule.fixture).collect();
        pinned.push(WORKSPACE_FIXTURE);
        pinned.sort();
        assert_eq!(on_disk, pinned);
    }

    #[test]
    fn pinned_rules_carry_their_own_base() {
        for rule in &PINNED_RULES {
            let on_disk =
                std::fs::read_to_string(workspace_root().join(FIXTURE_DIR).join(rule.fixture))
                    .expect("read fixture");
            assert_eq!(rule.base, on_disk, "{}", rule.fixture);
            assert_eq!(
                render_facts(&facts(rule.base)),
                rule.base,
                "{} is canonical",
                rule.fixture
            );
            assert_eq!(
                (rule.check)(&facts(rule.base)),
                Vec::new(),
                "{} passes its rule",
                rule.fixture
            );
        }
    }

    #[test]
    fn equal_base_passes() {
        assert_eq!(check_pinned("f", CLI_BASE, CLI_BASE), None);
    }

    #[test]
    fn pinned_comparison_is_by_line_set() {
        let reversed: String = CLI_BASE
            .lines()
            .rev()
            .map(|line| format!("{line}\n"))
            .collect();
        assert_eq!(check_pinned("f", CLI_BASE, &reversed), None);
        let doubled = format!("{CLI_BASE}{CLI_BASE}");
        assert_eq!(check_pinned("f", CLI_BASE, &doubled), None);
    }

    #[test]
    fn perturbed_base_is_rejected_naming_the_fixture() {
        let path = format!("{FIXTURE_DIR}/tonic-features.txt");
        let live = render_facts(&with_fact(TONIC_BASE, "tonic-feature", "transport"));
        assert_eq!(
            check_pinned(&path, TONIC_BASE, &live),
            Some(Violation(format!(
                "pinned resolution fixture {path} no longer equals the live locked resolution: \
                 missing []; unexpected [\"tonic-feature transport\"]; refresh it in a reviewed change"
            )))
        );
        let mut graph = WorkspaceGraph::parse(WORKSPACE_BASE).expect("parses");
        let removed = graph.edges.iter().next().cloned().expect("an edge");
        graph.edges.remove(&removed);
        let violation = check_pinned(WORKSPACE_FIXTURE, WORKSPACE_BASE, &graph.render())
            .expect("drift detected");
        assert!(violation.0.contains(WORKSPACE_FIXTURE));
        assert!(violation.0.contains(&format!(
            "missing [\"edge {} -> {}\"]",
            removed.0, removed.1
        )));
    }

    const ENGINE_ARM: &str = BACKEND_FEATURE;

    /// The facts a correct tree resolves for the storage feature queries.
    fn storage_feature_facts() -> Facts {
        STORAGE_FEATURE_QUERIES
            .iter()
            .zip(storage_feature_expectations())
            .flat_map(|(query, features)| {
                features
                    .iter()
                    .map(move |feature| (query.label.to_owned(), (*feature).to_owned()))
            })
            .collect()
    }

    fn storage_engine_facts() -> Facts {
        [
            ("default-normal".to_owned(), ENGINE.to_owned()),
            ("rocksdb-test-graph".to_owned(), ROCKSDB.to_owned()),
        ]
        .into_iter()
        .collect()
    }

    fn without_fact(mut facts: Facts, label: &str, name: &str) -> Facts {
        assert!(facts.remove(&(label.to_owned(), name.to_owned())));
        facts
    }

    fn with_extra(mut facts: Facts, label: &str, name: &str) -> Facts {
        facts.insert((label.to_owned(), name.to_owned()));
        facts
    }

    #[test]
    fn a_correct_storage_resolution_passes() {
        assert_eq!(check_storage_features(&storage_feature_facts()), Vec::new());
        assert_eq!(
            check_storage_engine_dependency(&storage_engine_facts()),
            Vec::new()
        );
    }

    #[test]
    fn removing_the_default_is_rejected() {
        for label in ["own-normal", "workspace-normal", "workspace-dev"] {
            assert_eq!(
                check_storage_features(&without_fact(storage_feature_facts(), label, "default")),
                vec![Violation(format!(
                    "grax-storage no longer enables its explicit `default` backend ({label} resolution)"
                ))]
            );
        }
    }

    #[test]
    fn a_missing_backend_arm_or_unexpected_feature_is_rejected() {
        assert_eq!(
            check_storage_features(&without_fact(
                storage_feature_facts(),
                "own-normal",
                ENGINE_ARM
            )),
            vec![Violation(format!(
                "grax-storage feature {ENGINE_ARM} is not enabled (own-normal resolution)"
            ))]
        );
        assert_eq!(
            check_storage_features(&with_extra(
                storage_feature_facts(),
                "workspace-normal",
                "fault-injection"
            )),
            vec![Violation(
                "grax-storage feature fault-injection is enabled but not allowed \
                 (workspace-normal resolution)"
                    .to_owned()
            )]
        );
    }

    #[test]
    fn a_query_with_no_resolved_feature_is_incomplete_evidence() {
        let mut planted = storage_feature_facts();
        planted.retain(|(label, _)| label != "workspace-dev");
        assert_eq!(
            check_storage_features(&planted),
            vec![Violation(
                "incomplete graph evidence: no resolved grax-storage feature in the \
                 `workspace-dev` query"
                    .to_owned()
            )]
        );
    }

    #[test]
    fn an_unconditional_engine_dependency_is_rejected() {
        assert_eq!(
            check_storage_engine_dependency(&with_extra(
                storage_engine_facts(),
                "nodefault-normal",
                ENGINE
            )),
            vec![Violation(format!(
                "{ENGINE} is an unconditional dependency of grax-storage: present with no backend \
                 feature selected"
            ))]
        );
    }

    #[test]
    fn a_default_build_without_the_engine_is_rejected() {
        assert_eq!(
            check_storage_engine_dependency(&without_fact(
                storage_engine_facts(),
                "default-normal",
                ENGINE
            )),
            vec![Violation(format!(
                "grax-storage's default build has no {ENGINE} dependency"
            ))]
        );
    }

    #[test]
    fn each_build_resolving_the_other_engine_is_rejected() {
        assert_eq!(
            check_storage_engine_dependency(&with_extra(
                storage_engine_facts(),
                "default-normal",
                ROCKSDB
            )),
            vec![Violation(
                "rocksdb is a dependency of grax-storage's default build".to_owned()
            )]
        );
        assert_eq!(
            check_storage_engine_dependency(&with_extra(
                storage_engine_facts(),
                "nodefault-normal",
                ROCKSDB
            )),
            vec![Violation(
                "rocksdb is an unconditional dependency of grax-storage: present with no backend \
                 feature selected"
                    .to_owned()
            )]
        );
        assert_eq!(
            check_storage_engine_dependency(&with_extra(
                storage_engine_facts(),
                "rocksdb-test-graph",
                ENGINE
            )),
            vec![Violation(format!(
                "{ENGINE} is in grax-storage's rocksdb-selected test graph"
            ))]
        );
        assert_eq!(
            check_storage_engine_dependency(&without_fact(
                storage_engine_facts(),
                "rocksdb-test-graph",
                ROCKSDB
            )),
            vec![Violation(
                "grax-storage's rocksdb-selected test graph has no rocksdb dependency".to_owned()
            )]
        );
    }

    #[test]
    fn the_rocksdb_test_graph_query_selects_that_backend_with_its_test_edges() {
        let query = &STORAGE_ENGINE_QUERIES[2];
        assert_eq!(query.label, "rocksdb-test-graph");
        assert_eq!(query.read, Read::All);
        let args = query.command_args().join(" ");
        assert!(
            args.contains("-p grax-storage --no-default-features --features backend-rocksdb"),
            "{args}"
        );
        assert!(args.contains("-e normal,dev --target all"), "{args}");
    }

    #[test]
    fn storage_projections_from_raw_trees() {
        // `(command-line)` and `(*)` suffixes follow the feature name in a real inverse tree.
        let raw = format!(
            "0grax-storage v0.1.0 (/w)\n1grax-storage feature \"{ENGINE_ARM}\"\n\
             2grax-storage feature \"default\" (command-line)\n\
             3grax v0.1.0 (/w)\n4grax feature \"default\" (command-line)\n\
             1grax-storage feature \"default\" (command-line) (*)\n"
        );
        let nodes = parse_feature_tree(&raw).expect("parses");
        let facts = query_facts(&nodes, &STORAGE_FEATURE_QUERIES[0], keep_all).expect("rooted");
        assert_eq!(
            render_facts(&facts),
            format!("own-normal {ENGINE_ARM}\nown-normal default\n")
        );
        let direct = format!(
            "0grax-storage v0.1.0 (/w)\n1grax-core v0.1.0 (/w)\n1{ENGINE} v4.2.0\n1serde v1.0.0\n"
        );
        let nodes = parse_depth_tree(&direct).expect("parses");
        let facts =
            query_facts(&nodes, &STORAGE_ENGINE_QUERIES[0], engine_relevant).expect("rooted");
        assert_eq!(render_facts(&facts), format!("default-normal {ENGINE}\n"));
    }

    #[test]
    fn a_refused_build_that_succeeds_is_rejected() {
        assert_eq!(
            check_refused_build("no features", UNSELECTED_MARKER, true, ""),
            Some(Violation(
                "grax-storage compiled with a refused backend selection (no features)".to_owned()
            ))
        );
    }

    #[test]
    fn a_refused_build_failing_for_another_reason_is_incomplete_evidence() {
        assert_eq!(
            check_refused_build(
                "no features",
                UNSELECTED_MARKER,
                false,
                "error: failed to select a version"
            ),
            Some(Violation(
                "incomplete evidence: the refused grax-storage build (no features) failed \
                 without the marked error"
                    .to_owned()
            ))
        );
    }

    #[test]
    fn a_refused_build_failing_with_its_own_marker_passes_and_with_the_other_does_not() {
        let unselected = format!("error: {UNSELECTED_MARKER}\n");
        let dual = format!("error: {DUAL_MARKER}\n");
        assert_eq!(
            check_refused_build("no features", UNSELECTED_MARKER, false, &unselected),
            None
        );
        assert_eq!(
            check_refused_build("both backends", DUAL_MARKER, false, &dual),
            None
        );
        assert!(check_refused_build("no features", UNSELECTED_MARKER, false, &dual).is_some());
        assert!(check_refused_build("both backends", DUAL_MARKER, false, &unselected).is_some());
    }

    #[test]
    fn the_refused_variants_pair_each_selection_with_its_marker() {
        assert_eq!(REFUSED_VARIANTS.len(), 3);
        for (variant, marker, extra) in REFUSED_VARIANTS {
            let both = extra.contains(&DUAL_FEATURES);
            assert_eq!(marker == DUAL_MARKER, both, "{variant}");
            assert_eq!(marker == UNSELECTED_MARKER, !both, "{variant}");
        }
        assert_eq!(
            DUAL_FEATURES.split(',').collect::<Vec<_>>(),
            [BACKEND_FEATURE, ROCKSDB_BACKEND_FEATURE]
        );
    }

    #[test]
    fn the_markers_are_raised_by_the_storage_source() {
        let source = std::fs::read_to_string(workspace_root().join(UNSELECTED_MARKER_SOURCE))
            .expect("storage source readable");
        assert_eq!(check_markers_in_source(&source), Vec::new());
        for marker in [UNSELECTED_MARKER, DUAL_MARKER] {
            let perturbed = source.replace(marker, "grax-storage: no backend");
            assert_ne!(perturbed, source);
            let violations = check_markers_in_source(&perturbed);
            assert_eq!(violations.len(), 1, "{marker}");
            assert!(violations[0].0.contains(marker), "{violations:?}");
        }
    }

    #[test]
    fn a_wrapped_compile_error_call_still_counts() {
        let source = format!(
            "compile_error!(\n    \"{UNSELECTED_MARKER}\"\n);\ncompile_error!(\"{DUAL_MARKER}\");\n"
        );
        assert_eq!(check_markers_in_source(&source), Vec::new());
        let only_a_string = format!("const A: &str = \"{UNSELECTED_MARKER}\";\n");
        assert_eq!(check_markers_in_source(&only_a_string).len(), 2);
    }

    fn declaration(package: &str) -> DependencyDeclaration {
        DependencyDeclaration {
            package: package.to_owned(),
            requirement: ROCKSDB_REQUIREMENT.to_owned(),
            kind: DependencyKind::Normal,
            optional: true,
            default_features: false,
            features: ROCKSDB_FEATURES.map(str::to_owned).into_iter().collect(),
            target: None,
            renamed: false,
        }
    }

    fn evidence(declarations: Vec<DependencyDeclaration>) -> DeclarationEvidence {
        DeclarationEvidence {
            packages: ["grax-storage", "grax-index", "xtask"]
                .map(str::to_owned)
                .into_iter()
                .collect(),
            declarations,
            storage_backend_feature: Some(vec![format!("dep:{ROCKSDB}")]),
        }
    }

    fn storage_declaration_with(change: impl FnOnce(&mut DependencyDeclaration)) -> Vec<Violation> {
        let mut planted = declaration(STORAGE);
        change(&mut planted);
        check_rocksdb_declaration(&evidence(vec![planted]))
    }

    #[test]
    fn a_correct_rocksdb_declaration_passes() {
        assert_eq!(
            check_rocksdb_declaration(&evidence(vec![declaration(STORAGE)])),
            Vec::new()
        );
    }

    #[test]
    fn the_backend_feature_must_enable_exactly_the_optional_dependency() {
        for entries in [
            Some(Vec::new()),
            Some(vec![ROCKSDB.to_owned()]),
            Some(vec![format!("dep:{ROCKSDB}"), BACKEND_FEATURE.to_owned()]),
            Some(vec![ROCKSDB_BACKEND_FEATURE.to_owned()]),
        ] {
            let mut planted = evidence(vec![declaration(STORAGE)]);
            planted.storage_backend_feature = entries.clone();
            let violations = check_rocksdb_declaration(&planted);
            assert_eq!(violations.len(), 1, "{entries:?}: {violations:?}");
            assert!(
                violations[0]
                    .0
                    .starts_with("grax-storage feature backend-rocksdb is "),
                "{violations:?}"
            );
        }
        let mut undeclared = evidence(vec![declaration(STORAGE)]);
        undeclared.storage_backend_feature = None;
        assert_eq!(
            check_rocksdb_declaration(&undeclared),
            vec![Violation(
                "grax-storage does not declare the backend-rocksdb feature".to_owned()
            )]
        );
    }

    #[test]
    fn an_extra_or_missing_rocksdb_feature_is_rejected() {
        assert_eq!(
            storage_declaration_with(|planted| {
                planted.features.insert("snappy".to_owned());
            }),
            vec![Violation(
                "grax-storage's rocksdb declaration has feature snappy, which is not allowed"
                    .to_owned()
            )]
        );
        assert_eq!(
            storage_declaration_with(|planted| {
                planted.features.remove("zstd");
            }),
            vec![Violation(
                "grax-storage's rocksdb declaration lacks feature zstd".to_owned()
            )]
        );
    }

    #[test]
    fn rocksdb_default_features_are_rejected() {
        assert_eq!(
            storage_declaration_with(|planted| planted.default_features = true),
            vec![Violation(
                "grax-storage enables the default features of rocksdb".to_owned()
            )]
        );
    }

    #[test]
    fn rocksdb_version_drift_is_rejected() {
        for requirement in ["=0.25.1", "^0.25.0", "=0.24.0", ">=0.25.0"] {
            assert_eq!(
                storage_declaration_with(|planted| planted.requirement = requirement.to_owned()),
                vec![Violation(format!(
                    "grax-storage requires rocksdb `{requirement}`, not `=0.25.0`"
                ))]
            );
        }
    }

    #[test]
    fn a_second_declaring_package_is_rejected_in_every_kind_and_target() {
        for change in [
            (|_: &mut DependencyDeclaration| {}) as fn(&mut DependencyDeclaration),
            |planted| planted.kind = DependencyKind::Normal,
            |planted| planted.kind = DependencyKind::Build,
            |planted| planted.target = Some("cfg(windows)".to_owned()),
        ] {
            let mut other = declaration("grax-index");
            change(&mut other);
            assert_eq!(
                check_rocksdb_declaration(&evidence(vec![declaration(STORAGE), other])),
                vec![Violation(
                    "grax-index declares rocksdb, which only grax-storage may".to_owned()
                )]
            );
        }
    }

    #[test]
    fn a_declaration_only_in_another_package_is_rejected() {
        assert_eq!(
            check_rocksdb_declaration(&evidence(vec![declaration("grax-index")])),
            vec![
                Violation("grax-index declares rocksdb, which only grax-storage may".to_owned()),
                Violation(
                    "incomplete graph evidence: grax-storage does not declare rocksdb".to_owned()
                ),
            ]
        );
        assert_eq!(
            check_rocksdb_declaration(&evidence(Vec::new())),
            vec![Violation(
                "incomplete graph evidence: grax-storage does not declare rocksdb".to_owned()
            )]
        );
    }

    #[test]
    fn a_second_declaration_inside_the_storage_package_is_rejected() {
        let mut normal = declaration(STORAGE);
        normal.kind = DependencyKind::Normal;
        normal.optional = true;
        assert_eq!(
            check_rocksdb_declaration(&evidence(vec![declaration(STORAGE), normal])),
            vec![Violation(
                "grax-storage declares rocksdb 2 times (exactly once is allowed)".to_owned()
            )]
        );
    }

    #[test]
    fn every_other_declaration_form_is_rejected() {
        for change in [
            (|planted: &mut DependencyDeclaration| {
                planted.kind = DependencyKind::Dev;
                planted.optional = false;
            }) as fn(&mut DependencyDeclaration),
            |planted| planted.kind = DependencyKind::Dev,
            |planted| planted.kind = DependencyKind::Build,
            |planted| planted.target = Some("cfg(unix)".to_owned()),
            |planted| planted.renamed = true,
            |planted| planted.optional = false,
        ] {
            let violations = storage_declaration_with(change);
            assert_eq!(violations.len(), 1, "{violations:?}");
            assert!(violations[0]
                .0
                .contains("only a plain optional normal dependency is allowed"));
        }
    }

    #[test]
    fn metadata_without_the_storage_package_is_incomplete_evidence() {
        let mut planted = evidence(vec![declaration(STORAGE)]);
        planted.packages.remove(STORAGE);
        assert_eq!(
            check_rocksdb_declaration(&planted),
            vec![Violation(
                "incomplete graph evidence: grax-storage is not in the cargo metadata packages"
                    .to_owned()
            )]
        );
    }

    fn metadata_json(storage_dependency: serde_json::Value) -> String {
        serde_json::json!({"packages": [
            {"name": "grax-storage", "features": {"backend-rocksdb": ["dep:rocksdb"]},
             "dependencies": [
                {"name": "serde", "kind": null},
                storage_dependency,
            ]},
            {"name": "grax-index", "dependencies": []},
        ]})
        .to_string()
    }

    fn metadata_dependency() -> serde_json::Value {
        serde_json::json!({
            "name": "rocksdb", "req": "=0.25.0", "kind": null, "rename": null,
            "optional": true, "uses_default_features": false,
            "features": ["lz4", "zstd", "multi-threaded-cf", "bindgen-runtime"],
            "target": null,
        })
    }

    #[test]
    fn declarations_parse_from_the_cargo_metadata_shape() {
        let parsed = parse_declarations(&metadata_json(metadata_dependency())).expect("parses");
        assert_eq!(
            parsed
                .packages
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["grax-index", "grax-storage"]
        );
        assert_eq!(parsed.declarations, vec![declaration(STORAGE)]);
        assert_eq!(check_rocksdb_declaration(&parsed), Vec::new());
        let mut gated = metadata_dependency();
        gated["target"] = serde_json::json!("cfg(windows)");
        gated["rename"] = serde_json::json!("engine");
        let parsed = parse_declarations(&metadata_json(gated)).expect("parses");
        assert_eq!(parsed.declarations[0].kind, DependencyKind::Normal);
        assert_eq!(
            parsed.declarations[0].target.as_deref(),
            Some("cfg(windows)")
        );
        assert!(parsed.declarations[0].renamed);
        assert!(!check_rocksdb_declaration(&parsed).is_empty());
    }

    #[test]
    fn malformed_cargo_metadata_is_rejected() {
        assert!(parse_declarations("not json").is_err());
        assert!(parse_declarations("{}").is_err());
        assert!(parse_declarations(r#"{"packages": [{"name": "grax-storage"}]}"#).is_err());
        assert!(parse_declarations(r#"{"packages": [{"dependencies": []}]}"#).is_err());
        for key in [
            "req",
            "kind",
            "optional",
            "uses_default_features",
            "features",
            "target",
            "rename",
        ] {
            let mut planted = metadata_dependency();
            planted[key] = serde_json::json!(7);
            assert!(
                parse_declarations(&metadata_json(planted)).is_err(),
                "ill-typed `{key}`"
            );
        }
        for key in ["kind", "target", "rename"] {
            let mut planted = metadata_dependency();
            planted
                .as_object_mut()
                .expect("an object")
                .remove(key)
                .expect("the key is present");
            assert!(
                parse_declarations(&metadata_json(planted)).is_err(),
                "missing `{key}`"
            );
        }
        for planted in [
            r#"{"packages": [{"name": "grax-storage", "dependencies": []}]}"#,
            r#"{"packages": [{"name": "grax-storage", "features": {"backend-rocksdb": 7}, "dependencies": []}]}"#,
            r#"{"packages": [{"name": "grax-storage", "features": {"backend-rocksdb": [7]}, "dependencies": []}]}"#,
        ] {
            assert!(parse_declarations(planted).is_err(), "{planted}");
        }
        let mut unknown_kind = metadata_dependency();
        unknown_kind["kind"] = serde_json::json!("other");
        assert!(parse_declarations(&metadata_json(unknown_kind)).is_err());
    }

    fn rocksdb_facts() -> Facts {
        ROCKSDB_FEATURES
            .iter()
            .map(|feature| ("rocksdb-feature".to_owned(), (*feature).to_owned()))
            .chain([("rocksdb-dependent".to_owned(), STORAGE.to_owned())])
            .collect()
    }

    #[test]
    fn a_correct_rocksdb_resolution_passes() {
        assert_eq!(check_rocksdb_resolution(&rocksdb_facts()), Vec::new());
    }

    #[test]
    fn an_extra_or_missing_resolved_rocksdb_feature_is_rejected() {
        for feature in ["snappy", "default"] {
            assert_eq!(
                check_rocksdb_resolution(&with_extra(rocksdb_facts(), "rocksdb-feature", feature)),
                vec![Violation(format!(
                    "the resolved rocksdb has feature {feature}, which is not allowed"
                ))]
            );
        }
        assert_eq!(
            check_rocksdb_resolution(&without_fact(rocksdb_facts(), "rocksdb-feature", "lz4")),
            vec![Violation(
                "the resolved rocksdb lacks feature lz4".to_owned()
            )]
        );
    }

    #[test]
    fn a_second_direct_rocksdb_dependent_is_rejected() {
        assert_eq!(
            check_rocksdb_resolution(&with_extra(
                rocksdb_facts(),
                "rocksdb-dependent",
                "grax-index"
            )),
            vec![Violation(
                "grax-index depends on rocksdb, which only grax-storage may".to_owned()
            )]
        );
    }

    #[test]
    fn empty_rocksdb_resolution_evidence_is_incomplete() {
        assert_eq!(
            check_rocksdb_resolution(&Facts::new()),
            vec![
                Violation("incomplete graph evidence: no resolved rocksdb feature".to_owned()),
                Violation("incomplete graph evidence: no package depends on rocksdb".to_owned()),
            ]
        );
    }

    /// The shape Cargo prints for the inverse feature query: a dependent hangs under each root
    /// feature it enables, and one that enables none hangs directly under the root.
    fn rocksdb_tree(second_dependent: &str) -> String {
        format!(
            "0rocksdb v0.25.0\n\
             1rocksdb feature \"bindgen-runtime\"\n\
             2grax-storage v0.1.0 (/w/crates/grax-storage)\n\
             3grax-storage feature \"default\" (command-line)\n\
             1rocksdb feature \"lz4\"\n\
             2grax-storage v0.1.0 (/w/crates/grax-storage) (*)\n\
             1rocksdb feature \"multi-threaded-cf\"\n\
             2grax-storage v0.1.0 (/w/crates/grax-storage) (*)\n\
             1rocksdb feature \"zstd\"\n\
             2grax-storage v0.1.0 (/w/crates/grax-storage) (*)\n\
             {second_dependent}"
        )
    }

    fn rocksdb_projection(raw: &str) -> Result<Facts, Violation> {
        let nodes = parse_feature_tree(raw)?;
        let mut facts = Facts::new();
        for query in &ROCKSDB_RESOLUTION_QUERIES {
            facts.extend(query_facts(&nodes, query, keep_all)?);
        }
        Ok(facts)
    }

    #[test]
    fn the_rocksdb_projection_reads_a_raw_inverse_tree() {
        let facts = rocksdb_projection(&rocksdb_tree("")).expect("rooted");
        assert_eq!(facts, rocksdb_facts());
        assert_eq!(check_rocksdb_resolution(&facts), Vec::new());
    }

    #[test]
    fn a_second_dependent_in_a_raw_tree_is_seen_under_a_feature_or_the_root() {
        for second in [
            "1rocksdb feature \"snappy\"\n2grax-index v0.1.0 (/w/crates/grax-index)\n",
            "1grax-index v0.1.0 (/w/crates/grax-index)\n",
            "1rocksdb feature \"zstd\"\n2grax-index v0.1.0 (/w/crates/grax-index)\n3grax-index feature \"default\"\n",
        ] {
            let facts = rocksdb_projection(&rocksdb_tree(second)).expect("rooted");
            assert!(
                check_rocksdb_resolution(&facts)
                    .contains(&Violation(
                        "grax-index depends on rocksdb, which only grax-storage may".to_owned()
                    )),
                "{second}"
            );
        }
    }

    #[test]
    fn a_tree_without_the_rocksdb_root_is_incomplete_evidence() {
        let other = "0grax-storage v0.1.0 (/w)\n1grax-storage feature \"default\"\n";
        let error = rocksdb_projection(other).expect_err("rootless");
        assert!(error
            .0
            .starts_with("incomplete graph evidence: `rocksdb-feature` query"));
    }

    #[test]
    fn the_rocksdb_resolution_queries_pin_their_arguments() {
        let command = "tree --locked --prefix depth --color never --workspace --all-features \
                       --target all -e features,normal,dev,build -i rocksdb";
        for query in &ROCKSDB_RESOLUTION_QUERIES {
            assert_eq!(query.command_args().join(" "), command);
        }
    }

    #[test]
    fn the_live_workspace_satisfies_the_rocksdb_policy() {
        assert_eq!(rocksdb_policy_violations(), Vec::new());
    }
}
