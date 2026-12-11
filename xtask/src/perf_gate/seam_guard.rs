//! The pin mirror and mechanism guard for the evidence seam.
//!
//! The closed inventory (`crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs`) pins
//! `xtask/src/perf_gate/evidence.rs` and scans every tracked Rust file for serde compatibility
//! mechanisms. This guard reads those pins, and the inventory's list of decoder shapes, out of the
//! inventory source with syn as string-literal values, so the expectations here are never a second copy that could drift. It then proves, over
//! every file under `xtask/`:
//!
//! - each pinned block occurs exactly once in `evidence.rs`, contiguously;
//! - each governed compatibility line occurs exactly once, the test constant inside the tests module;
//! - the serde mechanism population is exactly the inventory's xtask entries: the one governed alias
//!   and the two reviewed coverage defaults, with no hand-written or renamed `Deserialize`;
//! - the storage-engine spelling appears only on the two governed lines.
//!
//! Every guard is proven able to fire on planted text assembled at run time, so this file itself never
//! spells a governed key or a mechanism the inventory counts.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use syn::visit::Visit;

use crate::feature_policy::workspace_root;

const INVENTORY: &str = "crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs";
const EVIDENCE: &str = "xtask/src/perf_gate/evidence.rs";

/// What the inventory pins about `evidence.rs` and about xtask's mechanism population, read as
/// literal values from its source.
#[derive(Debug, Default)]
struct InventoryPins {
    /// Each `assert_block` pin on `evidence.rs`, as its lines.
    blocks: Vec<Vec<String>>,
    /// Each governed compatibility case on `evidence.rs`: the exact line and the governed key.
    governed_lines: Vec<(String, String)>,
    /// The inventory's mechanism entries for paths under `xtask/`, governed and reviewed together.
    xtask_mechanisms: Vec<String>,
    /// The serde attribute entries the inventory counts as decoder mechanisms (entries that can
    /// accept a second input form without an alias).
    decoder_shapes: Vec<String>,
}

fn lit_str(expr: &syn::Expr) -> Option<String> {
    match expr {
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(lit),
            ..
        }) => Some(lit.value()),
        syn::Expr::Reference(reference) => lit_str(&reference.expr),
        _ => None,
    }
}

fn lit_strs(expr: &syn::Expr) -> Option<Vec<String>> {
    let expr = match expr {
        syn::Expr::Reference(reference) => &*reference.expr,
        other => other,
    };
    let syn::Expr::Array(array) = expr else {
        return None;
    };
    array.elems.iter().map(lit_str).collect()
}

impl<'ast> Visit<'ast> for InventoryPins {
    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        let is_assert_block =
            matches!(&*call.func, syn::Expr::Path(path) if path.path.is_ident("assert_block"));
        let args = call.args.iter().collect::<Vec<_>>();
        if is_assert_block && args.len() == 3 && lit_str(args[0]).as_deref() == Some(EVIDENCE) {
            if let Some(lines) = lit_strs(args[2]) {
                self.blocks.push(lines);
            }
        }
        syn::visit::visit_expr_call(self, call);
    }

    fn visit_item_const(&mut self, item: &'ast syn::ItemConst) {
        let name = item.ident.to_string();
        if name == "SLICE8K_GOVERNED_COMPAT_CASES" {
            let syn::Expr::Array(cases) = &*item.expr else {
                panic!("{name} is a literal array");
            };
            for case in &cases.elems {
                let syn::Expr::Tuple(tuple) = case else {
                    panic!("{name} holds tuples");
                };
                let values = tuple.elems.iter().map(lit_str).collect::<Vec<_>>();
                if let [Some(path), Some(line), Some(key)] = values.as_slice() {
                    if path == EVIDENCE {
                        self.governed_lines.push((line.clone(), key.clone()));
                    }
                }
            }
        }
        if name == "SLICE8_SERDE_DECODER_SHAPES" {
            self.decoder_shapes =
                lit_strs(&item.expr).unwrap_or_else(|| panic!("{name} is a literal list"));
        }
        if name == "SLICE8_GOVERNED_COMPAT_MECHANISMS" || name == "SLICE8_REVIEWED_SERDE_DECODERS" {
            let entries =
                lit_strs(&item.expr).unwrap_or_else(|| panic!("{name} is a literal list"));
            self.xtask_mechanisms.extend(
                entries
                    .into_iter()
                    .filter(|entry| entry.starts_with("xtask/")),
            );
        }
        syn::visit::visit_item_const(self, item);
    }
}

fn read(root: &Path, path: &str) -> String {
    std::fs::read_to_string(root.join(path)).unwrap_or_else(|error| panic!("read {path}: {error}"))
}

fn inventory_pins(root: &Path) -> InventoryPins {
    let parsed = syn::parse_file(&read(root, INVENTORY)).expect("the inventory parses");
    let mut pins = InventoryPins::default();
    pins.visit_file(&parsed);
    pins
}

/// Every file under `xtask/`, as (workspace-relative path, text); a non-UTF-8 file has no text to scan
/// and fails the guard.
fn xtask_files(root: &Path) -> Vec<(String, String)> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let mut entries = std::fs::read_dir(dir)
            .unwrap_or_else(|error| panic!("read {}: {error}", dir.display()))
            .map(|entry| entry.expect("directory entry").path())
            .collect::<Vec<_>>();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push(path);
            }
        }
    }
    let mut paths = Vec::new();
    walk(&root.join("xtask"), &mut paths);
    paths
        .into_iter()
        .map(|path| {
            let relative = path
                .strip_prefix(root)
                .expect("under the root")
                .to_string_lossy()
                .replace('\\', "/");
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("{relative} is not UTF-8 text: {error}"));
            (relative, text)
        })
        .collect()
}

/// The serde mechanisms one Rust file carries, in the inventory's entry format.
#[derive(Default)]
struct Mechanisms<'s> {
    shapes: &'s [String],
    found: Vec<String>,
    deserialize_names: Vec<String>,
}

fn flatten_use(
    tree: &syn::UseTree,
    path: &mut Vec<String>,
    out: &mut Vec<(Vec<String>, String, Option<String>)>,
) {
    match tree {
        syn::UseTree::Path(segment) => {
            path.push(segment.ident.to_string());
            flatten_use(&segment.tree, path, out);
            path.pop();
        }
        syn::UseTree::Name(name) => out.push((path.clone(), name.ident.to_string(), None)),
        syn::UseTree::Rename(rename) => out.push((
            path.clone(),
            rename.ident.to_string(),
            Some(rename.rename.to_string()),
        )),
        syn::UseTree::Group(group) => {
            for tree in &group.items {
                flatten_use(tree, path, out);
            }
        }
        syn::UseTree::Glob(_) => {}
    }
}

#[derive(Default)]
struct UseBindings(Vec<(Vec<String>, String, Option<String>)>);

impl<'ast> Visit<'ast> for UseBindings {
    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        flatten_use(&item.tree, &mut Vec::new(), &mut self.0);
    }
}

impl Mechanisms<'_> {
    fn serde_meta(&mut self, meta: &syn::Meta) {
        let syn::Meta::List(list) = meta else {
            return;
        };
        if list.path.is_ident("cfg_attr") {
            let nested = list.parse_args_with(
                syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
            );
            if let Ok(nested) = nested {
                for meta in nested.iter().skip(1) {
                    self.serde_meta(meta);
                }
            }
            return;
        }
        if !list.path.is_ident("serde") {
            return;
        }
        let tokens = list
            .tokens
            .clone()
            .into_iter()
            .map(|token| token.to_string())
            .collect::<Vec<_>>();
        for window in tokens.windows(3) {
            if window[0] == "alias" && window[1] == "=" {
                self.found.push(format!("serde alias {}", window[2]));
            }
        }
        for (at, token) in tokens.iter().enumerate() {
            let starts_entry = at == 0 || tokens[at - 1] == ",";
            if starts_entry && self.shapes.iter().any(|shape| shape == token) {
                self.found.push(format!("serde {token}"));
            }
        }
    }
}

impl<'ast> Visit<'ast> for Mechanisms<'_> {
    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        let deserialize = item.trait_.as_ref().is_some_and(|(_, path, _)| {
            path.segments.last().is_some_and(|segment| {
                segment.ident == "Deserialize"
                    || self.deserialize_names.contains(&segment.ident.to_string())
            })
        });
        if deserialize {
            let target = match &*item.self_ty {
                syn::Type::Path(path) => path
                    .path
                    .segments
                    .last()
                    .map_or_else(String::new, |segment| segment.ident.to_string()),
                _ => String::new(),
            };
            self.found
                .push(format!("hand-written Deserialize for {target}"));
        }
        syn::visit::visit_item_impl(self, item);
    }

    fn visit_attribute(&mut self, attr: &'ast syn::Attribute) {
        self.serde_meta(&attr.meta);
    }
}

/// Every serde mechanism across the given Rust files, as `<path>: <mechanism>`, sorted. A file that
/// does not parse is an entry of its own, so it fails the guard rather than hiding its mechanisms.
fn mechanisms(files: &[(String, String)], shapes: &[String]) -> Vec<String> {
    let mut all = Vec::new();
    for (path, text) in files.iter().filter(|(path, _)| path.ends_with(".rs")) {
        let Ok(parsed) = syn::parse_file(text) else {
            all.push(format!("{path}: does not parse"));
            continue;
        };
        let mut uses = UseBindings::default();
        uses.visit_file(&parsed);
        // serde's crate-root renames, to a fixed point, then every rename of its `Deserialize`.
        let mut roots = vec!["serde".to_owned()];
        loop {
            let before = roots.len();
            for (prefix, leaf, rename) in &uses.0 {
                if let (true, Some(rename)) = (prefix.is_empty() && roots.contains(leaf), rename) {
                    if !roots.contains(rename) {
                        roots.push(rename.clone());
                    }
                }
            }
            if roots.len() == before {
                break;
            }
        }
        let deserialize_names = uses
            .0
            .iter()
            .filter(|(prefix, leaf, _)| {
                leaf == "Deserialize" && prefix.first().is_some_and(|root| roots.contains(root))
            })
            .filter_map(|(_, _, rename)| rename.clone())
            .collect::<Vec<_>>();
        for name in &deserialize_names {
            all.push(format!("{path}: serde Deserialize renamed {name}"));
        }
        let mut found = Mechanisms {
            shapes,
            deserialize_names,
            ..Mechanisms::default()
        };
        found.visit_file(&parsed);
        all.extend(
            found
                .found
                .into_iter()
                .map(|entry| format!("{path}: {entry}")),
        );
    }
    all.sort();
    all
}

/// Every line, across the given files, that carries the engine word in any letter case, as
/// (path, trimmed line).
fn engine_lines(files: &[(String, String)], word: &str) -> Vec<(String, String)> {
    let word = word.to_ascii_lowercase();
    files
        .iter()
        .flat_map(|(path, text)| {
            text.lines()
                .filter(|line| line.to_ascii_lowercase().contains(&word))
                .map(|line| (path.clone(), line.trim().to_owned()))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The engine word a governed key starts with.
fn engine_word(key: &str) -> &str {
    key.split('_').next().expect("a governed key has a prefix")
}

/// The guard's whole verdict over one evidence text, the xtask file population and the pins.
fn violations(pins: &InventoryPins, evidence: &str, files: &[(String, String)]) -> Vec<String> {
    let mut found = Vec::new();
    if pins.blocks.len() != 2 {
        found.push(format!(
            "expected 2 pinned blocks on {EVIDENCE}, read {}",
            pins.blocks.len()
        ));
    }
    for block in &pins.blocks {
        let count = evidence.matches(block.join("\n").as_str()).count();
        if count != 1 {
            found.push(format!(
                "pinned block `{}` occurs {count} times",
                block[0].trim()
            ));
        }
    }
    if pins.decoder_shapes.len() != 11 {
        found.push(format!(
            "expected 11 decoder shapes in the inventory, read {}",
            pins.decoder_shapes.len()
        ));
    }
    if pins.governed_lines.len() != 2 {
        found.push(format!(
            "expected 2 governed lines on {EVIDENCE}, read {}",
            pins.governed_lines.len()
        ));
    }
    let tests_module = evidence.find("\nmod tests {").unwrap_or(evidence.len());
    for (line, _) in &pins.governed_lines {
        let count = evidence
            .lines()
            .filter(|candidate| candidate.trim() == line)
            .count();
        if count != 1 {
            found.push(format!("governed line `{line}` occurs {count} times"));
        }
        let before_tests = evidence
            .find(line.as_str())
            .is_some_and(|at| at < tests_module);
        if line.starts_with("const ") && before_tests {
            found.push(format!(
                "governed line `{line}` is outside the tests module"
            ));
        }
    }
    let words = pins
        .governed_lines
        .iter()
        .map(|(_, key)| engine_word(key))
        .collect::<BTreeSet<_>>();
    for word in words {
        for (path, text) in engine_lines(files, word) {
            let governed =
                path == EVIDENCE && pins.governed_lines.iter().any(|(line, _)| *line == text);
            if !governed {
                found.push(format!(
                    "{path}: engine spelling outside the governed lines: `{text}`"
                ));
            }
        }
    }
    let mut expected = pins.xtask_mechanisms.clone();
    expected.sort();
    let observed = mechanisms(files, &pins.decoder_shapes);
    if observed != expected {
        found.push(format!(
            "xtask serde mechanisms differ from the inventory: observed {observed:?}, expected {expected:?}"
        ));
    }
    found.sort();
    found.dedup();
    found
}

fn live() -> (InventoryPins, String, Vec<(String, String)>) {
    let root = workspace_root();
    let pins = inventory_pins(&root);
    let evidence = read(&root, EVIDENCE);
    let files = xtask_files(&root);
    (pins, evidence, files)
}

fn with_file(files: &[(String, String)], path: &str, text: String) -> Vec<(String, String)> {
    let mut files = files.to_vec();
    files.push((path.to_owned(), text));
    files
}

#[test]
fn the_inventory_pins_are_read_as_values() {
    let (pins, _, _) = live();
    assert_eq!(pins.blocks.len(), 2, "{pins:?}");
    assert_eq!(pins.governed_lines.len(), 2, "{pins:?}");
    let keys = pins
        .governed_lines
        .iter()
        .map(|(_, key)| key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(keys[0], keys[1], "one governed key");
    assert!(pins
        .blocks
        .iter()
        .any(|block| block.iter().any(|line| line.contains(keys[0]))));
    assert!(pins
        .blocks
        .iter()
        .any(|block| block[0].starts_with("pub fn decode_bundle(")));
    assert_eq!(pins.xtask_mechanisms.len(), 3, "{pins:?}");
    assert_eq!(pins.decoder_shapes.len(), 11, "{pins:?}");
}

#[test]
fn the_evidence_seam_matches_the_inventory_pins_and_mechanism_population() {
    let (pins, evidence, files) = live();
    assert!(files.iter().any(|(path, _)| path == EVIDENCE));
    let found = violations(&pins, &evidence, &files);
    assert!(found.is_empty(), "{found:#?}");
}

#[test]
fn the_pin_guard_fires_on_a_broken_duplicated_or_misplaced_pin() {
    let (pins, evidence, files) = live();
    let alias_line = pins
        .governed_lines
        .iter()
        .map(|(line, _)| line)
        .find(|line| line.starts_with("#["))
        .expect("the alias line")
        .clone();
    let const_line = pins
        .governed_lines
        .iter()
        .map(|(line, _)| line)
        .find(|line| line.starts_with("const "))
        .expect("the const line")
        .clone();
    let decode_line = format!("{}(json: &str)", concat!("pub fn ", "decode_bundle"));
    let cases = [
        (
            "a broken block",
            evidence.replacen(&decode_line, &decode_line.replace("json", "text"), 1),
        ),
        (
            "a duplicated block",
            format!("{evidence}\n{}", pins.blocks[1].join("\n")),
        ),
        (
            "a duplicated alias line",
            evidence.replacen(&alias_line, &format!("{alias_line}\n    {alias_line}"), 1),
        ),
        (
            "a const outside the tests module",
            format!("{const_line}\n{}", evidence.replacen(&const_line, "", 1)),
        ),
        ("a missing const", evidence.replacen(&const_line, "", 1)),
    ];
    for (case, planted) in cases {
        assert_ne!(planted, evidence, "{case} must change the text");
        let planted_files = files
            .iter()
            .map(|(path, text)| {
                let text = if path == EVIDENCE {
                    planted.clone()
                } else {
                    text.clone()
                };
                (path.clone(), text)
            })
            .collect::<Vec<_>>();
        // A broken pin may also move the mechanism population; the pin finding must be among them.
        let found = violations(&pins, &planted, &planted_files);
        assert!(
            found.iter().any(
                |finding| finding.contains("pinned block") || finding.contains("governed line")
            ),
            "{case}: {found:#?}"
        );
    }
}

#[test]
fn the_spelling_guard_fires_outside_the_governed_lines() {
    let (pins, evidence, files) = live();
    let word = engine_word(&pins.governed_lines[0].1).to_owned();
    for (path, text) in [
        ("xtask/src/planted.rs", format!("// {word} in a comment\n")),
        (
            "xtask/src/planted.txt",
            format!("{}\n", word.to_ascii_uppercase()),
        ),
        (EVIDENCE, format!("{evidence}\n// the {word} key again\n")),
    ] {
        let planted_files = with_file(&files, path, text);
        let found = violations(&pins, &evidence, &planted_files);
        assert!(
            found
                .iter()
                .any(|finding| finding.contains("engine spelling outside")),
            "{path}: {found:#?}"
        );
    }
}

#[test]
fn the_mechanism_guard_fires_on_each_planted_mechanism() {
    let (pins, evidence, files) = live();
    let attr = |entry: &str| {
        format!(
            "#[derive(Deserialize)]\n#[{}({entry})]\nstruct Planted {{ field: u8 }}\n",
            "serde"
        )
    };
    let field_attr = |entry: &str| {
        format!(
            "#[derive(Deserialize)]\nstruct Planted {{\n    #[{}({entry})]\n    field: u8,\n}}\n",
            "serde"
        )
    };
    let deserialize = "Deserialize";
    let mut planted = vec![
        ("alias".to_owned(), field_attr(&format!("{} = \"neutral\"", "alias"))),
        (
            "cfg_attr".to_owned(),
            format!(
                "#[cfg_attr(test, {}(default))]\nstruct Planted {{ field: u8 }}\n",
                "serde"
            ),
        ),
        (
            "hand-written".to_owned(),
            format!("impl<'de> {deserialize}<'de> for Planted {{ fn deserialize() {{}} }}\n"),
        ),
        ("renamed".to_owned(), format!("use serde::{deserialize} as Neutral;\n")),
        (
            "renamed crate".to_owned(),
            format!("use serde as s;\nuse s::de::{deserialize} as Neutral;\nimpl<'de> Neutral<'de> for Planted {{}}\n"),
        ),
    ];
    // Every decoder shape the inventory lists, bare on a field and with a value on the container.
    for shape in &pins.decoder_shapes {
        planted.push((shape.clone(), field_attr(shape)));
        planted.push((shape.clone(), attr(&format!("{shape} = \"x\""))));
    }
    for (case, text) in planted {
        // Each planted text parses and yields its own mechanism, so the guard fires for that reason.
        let expected = match case.as_str() {
            "cfg_attr" => "serde default".to_owned(),
            "hand-written" | "renamed crate" => "hand-written Deserialize for Planted".to_owned(),
            "renamed" => "serde Deserialize renamed Neutral".to_owned(),
            "alias" => "serde alias \"neutral\"".to_owned(),
            shape => format!("serde {shape}"),
        };
        let own = mechanisms(
            &[("xtask/src/planted.rs".to_owned(), text.clone())],
            &pins.decoder_shapes,
        );
        assert!(
            own.contains(&format!("xtask/src/planted.rs: {expected}")),
            "{case}: {own:#?}"
        );
        let planted_files = with_file(&files, "xtask/src/planted.rs", text);
        let found = violations(&pins, &evidence, &planted_files);
        assert!(
            found
                .iter()
                .any(|finding| finding.contains("serde mechanisms differ")),
            "{case}: {found:#?}"
        );
    }
    // Removing a reviewed mechanism fires too: the population is exact, not a ceiling.
    let alias_line = pins
        .governed_lines
        .iter()
        .map(|(line, _)| line)
        .find(|line| line.starts_with("#["))
        .expect("the alias line");
    let without_alias = files
        .iter()
        .map(|(path, text)| {
            let text = if path == EVIDENCE {
                text.replacen(alias_line.as_str(), "", 1)
            } else {
                text.clone()
            };
            (path.clone(), text)
        })
        .collect::<Vec<_>>();
    let found = violations(&pins, &evidence, &without_alias);
    assert!(
        found
            .iter()
            .any(|finding| finding.contains("serde mechanisms differ")),
        "{found:#?}"
    );
}
