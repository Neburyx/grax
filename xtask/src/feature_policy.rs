//! `cargo xtask feature-policy`: the resolved-graph dependency policy.
//!
//! Evidence is Cargo's own resolved graph (`cargo tree --locked`), never manifest text, so
//! workspace inheritance, renames and `[target.'cfg(..)'.dependencies]` tables are all seen as
//! Cargo resolves them. Each rule is a pure function over a parsed projection, which lets the
//! negative controls run on planted in-memory variants instead of edited manifests.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The permitted product-crate layer order: a normal dependency must strictly descend it, so
/// same-layer and upward edges both fail closed. Mirrored, independently, by
/// `PRODUCT_LAYER_ORDER` in `crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs`;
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

const INVENTORY_PATH: &str = "crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs";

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

/// One package line of `cargo tree --prefix depth` output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeNode {
    pub depth: usize,
    pub name: String,
}

/// Parse `cargo tree --prefix depth` output. Blank lines separate root sections; every other line
/// must be `<depth><name> v<version>...`, and depth may grow by at most one per line.
pub fn parse_depth_tree(text: &str) -> Result<Vec<TreeNode>, Violation> {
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
        let mut fields = line[digits..].split(' ');
        let name = fields.next().unwrap_or_default();
        let version = fields.next().unwrap_or_default();
        let name_ok = !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        if !name_ok || !version.starts_with('v') || version.len() < 2 {
            return Err(malformed());
        }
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

fn evaluate() -> Vec<Violation> {
    let mut violations = match std::fs::read_to_string(workspace_root().join(INVENTORY_PATH)) {
        Ok(source) => check_inventory_mirror(&source),
        Err(error) => vec![Violation(format!("cannot read {INVENTORY_PATH}: {error}"))],
    };
    match cargo_stdout(&WORKSPACE_NORMAL_ARGS).and_then(|text| parse_depth_tree(&text)) {
        Ok(nodes) => {
            let graph = WorkspaceGraph::from_tree(&nodes);
            violations.extend(check_layer_direction(&graph));
            violations.extend(check_non_shipping_boundary(&graph));
        }
        Err(violation) => violations.push(violation),
    }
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

    const BASE: &str = include_str!("feature_policy/fixtures/workspace-normal.txt");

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
}
