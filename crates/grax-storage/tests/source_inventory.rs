//! What this crate's production sources are, checked from their syntax.
//!
//! - Every `.rs` file under `src/` is in the module graph of the production build (no `cfg(test)`,
//!   no `fault-injection`, no `edge-id-skip`), or is named in [`TEST_ONLY`] with its route and reason.
//! - Every bang macro in every production file is on [`MACROS`], gated items and inline test modules
//!   included.
//!
//! Platform predicates (`unix`, `windows`, `target_*`) are taken as possibly true, so a platform-only
//! file counts as production. A module or file whose `cfg` uses another name, or a feature other than
//! the crate's own, is refused.
//! Derive and attribute macros are not listed, and a macro is known by its last path segment.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use syn::buffer::{Cursor, TokenBuffer};
use syn::punctuated::Punctuated;
use syn::visit::Visit;

/// How a file that is not in the production build is compiled: which builds that are no unit-test
/// build compile it, by the features they turn on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// Only in unit-test builds.
    CfgTest,
    /// Also in builds with the `fault-injection` feature.
    FaultInjection,
    /// Also in builds with the `edge-id-skip` feature, which a benchmark turns on.
    EdgeIdSkip,
    /// Also in builds with either of the two features.
    EitherFeature,
    /// Also in builds with both features, and with neither alone.
    BothFeatures,
}

/// A new or changed entry needs review: it says that a file takes no part in the product.
type TestOnly = (&'static str, Route, &'static str);

const TEST_ONLY: &[TestOnly] = &[
    (
        "db/edge_creation_tests.rs",
        Route::CfgTest,
        "unit tests of edge creation",
    ),
    (
        "db/partial_write_tests.rs",
        Route::CfgTest,
        "unit tests of writes that fail part way",
    ),
    (
        "db/segment_key_tests.rs",
        Route::CfgTest,
        "unit tests of index segment keys",
    ),
    (
        "db/segment_key_tests/cleanup_resume.rs",
        Route::CfgTest,
        "unit tests of resumed segment cleanup",
    ),
    (
        "db/segment_key_tests/no_search.rs",
        Route::CfgTest,
        "unit tests that segment work does not search",
    ),
    (
        "db/segment_key_tests/same_value.rs",
        Route::CfgTest,
        "unit tests of equal indexed values",
    ),
    (
        "db/segment_key_tests/scan_end.rs",
        Route::CfgTest,
        "unit tests of where a segment scan ends",
    ),
    (
        "db/snapshot_fork_tests.rs",
        Route::CfgTest,
        "unit tests of snapshot forks and the ranges they scan",
    ),
    (
        "db/snapshot_product_tests.rs",
        Route::CfgTest,
        "unit tests of snapshot reads through the database",
    ),
    (
        "kv/backend_map.rs",
        Route::CfgTest,
        "type witnesses for the backend map document",
    ),
    (
        "kv/fault.rs",
        Route::FaultInjection,
        "the fault plan that tests arm",
    ),
    (
        "kv/ordering_cases.rs",
        Route::CfgTest,
        "ordering cases that the unit tests run",
    ),
    (
        "kv/read_fault.rs",
        Route::CfgTest,
        "armed read failures for unit tests",
    ),
    (
        "kv/rocks_impl/auto_traits.rs",
        Route::CfgTest,
        "compile-time thread-safety assertions",
    ),
    (
        "kv/rocks_impl/discarded_writes.rs",
        Route::CfgTest,
        "unit tests of discarded writes",
    ),
    (
        "kv/rocks_impl/fixtures.rs",
        Route::CfgTest,
        "fixtures of the adapter's unit tests",
    ),
    (
        "kv/rocks_impl/latch_tests.rs",
        Route::CfgTest,
        "unit tests of the write latch",
    ),
    (
        "kv/rocks_impl/observe.rs",
        Route::FaultInjection,
        "observations that tests read",
    ),
    (
        "kv/rocks_impl/ordering.rs",
        Route::CfgTest,
        "unit tests of key ordering in the engine",
    ),
    (
        "kv/rocks_impl/pending_view.rs",
        Route::CfgTest,
        "unit tests of the pending write view",
    ),
    (
        "kv/rocks_impl/rejection_fixtures.rs",
        Route::FaultInjection,
        "stores made to be refused, for tests",
    ),
    (
        "kv/rocks_impl/scratch.rs",
        Route::CfgTest,
        "temporary store folders for unit tests",
    ),
    (
        "kv/rocks_impl/seam_scans.rs",
        Route::CfgTest,
        "source scans of the adapter seam",
    ),
    (
        "kv/rocks_impl/traversal/bound_tests.rs",
        Route::CfgTest,
        "unit tests of traversal bounds",
    ),
];

/// The macros that production files may invoke. A new name needs review.
const MACROS: &[&str] = &[
    // Invoked by code that is part of the product.
    "assert",
    "cfg",
    "debug_assert",
    "debug_assert_eq",
    "format",
    "matches",
    "panic",
    "unreachable",
    "vec",
    "write",
    // Invoked only by the gated items and inline test modules of production files.
    "assert_eq",
    "assert_ne",
    "assert_not_impl",
    "concat",
    "eprintln",
    "include_str",
    "module_path",
    "println",
    "prop_assert",
    "prop_assert_eq",
    "prop_oneof",
    "proptest",
    "thread_local",
    "writeln",
];

/// One build whose module graph is walked.
#[derive(Clone, Copy)]
struct Build {
    test: bool,
    fault_injection: bool,
    /// A feature for tests only: no product build turns it on.
    edge_id_skip: bool,
}

const fn build(test: bool, fault_injection: bool, edge_id_skip: bool) -> Build {
    Build {
        test,
        fault_injection,
        edge_id_skip,
    }
}

const PRODUCTION: Build = build(false, false, false);
/// The other builds that are no unit-test build: each feature alone, then both.
const WITH_FEATURES: [Build; 3] = [
    build(false, true, false),
    build(false, false, true),
    build(false, true, true),
];
/// Unit-test builds, with every combination of the features.
const UNIT_TEST: [Build; 4] = [
    build(true, false, false),
    build(true, true, false),
    build(true, false, true),
    build(true, true, true),
];

/// The value of a `cfg` predicate in `build`; `None` for what depends on the platform.
fn evaluate(predicate: &syn::Meta, build: Build) -> Option<bool> {
    match predicate {
        syn::Meta::Path(path) if path.is_ident("test") => Some(build.test),
        syn::Meta::NameValue(nv) if nv.path.is_ident("feature") => Some(match &nv.value {
            syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(name),
                ..
            }) => match name.value().as_str() {
                "default" => true,
                "fault-injection" => build.fault_injection,
                "edge-id-skip" => build.edge_id_skip,
                _ => false,
            },
            _ => false,
        }),
        syn::Meta::List(list) => {
            let operands: Vec<Option<bool>> = predicates(list)
                .iter()
                .map(|operand| evaluate(operand, build))
                .collect();
            if list.path.is_ident("not") {
                operands.first().copied().flatten().map(|value| !value)
            } else if list.path.is_ident("all") {
                combine(&operands, false)
            } else if list.path.is_ident("any") {
                combine(&operands, true)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// `any` (`decides` is true) or `all` (`decides` is false) of three-valued operands.
fn combine(operands: &[Option<bool>], decides: bool) -> Option<bool> {
    if operands.contains(&Some(decides)) {
        Some(decides)
    } else if operands.contains(&None) {
        None
    } else {
        Some(!decides)
    }
}

fn parsed(list: &syn::MetaList) -> syn::Result<Vec<syn::Meta>> {
    let items = list.parse_args_with(Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated)?;
    Ok(items.into_iter().collect())
}

/// The items of an attribute list; none when it cannot be parsed, which [`refusals`] reports.
fn predicates(list: &syn::MetaList) -> Vec<syn::Meta> {
    parsed(list).unwrap_or_default()
}

fn is_platform(name: &syn::Path) -> bool {
    name.get_ident().is_some_and(|ident| {
        let ident = ident.to_string();
        ident == "unix" || ident == "windows" || ident.starts_with("target_")
    })
}

/// What `predicate` uses that [`evaluate`] does not know.
fn unknown(predicate: &syn::Meta, found: &mut Vec<String>) {
    let path = predicate.path();
    match predicate {
        syn::Meta::List(list) if ["all", "any", "not"].iter().any(|name| path.is_ident(name)) => {
            match parsed(list) {
                Ok(operands) => operands.iter().for_each(|operand| unknown(operand, found)),
                Err(e) => found.push(format!("has an unreadable `cfg`: {e}")),
            }
        }
        syn::Meta::NameValue(nv) if path.is_ident("feature") => {
            let name = match &nv.value {
                syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(name),
                    ..
                }) => name.value(),
                _ => String::new(),
            };
            if !["default", "fault-injection", "edge-id-skip"].contains(&name.as_str()) {
                found.push(format!("has unknown feature `{name}`"));
            }
        }
        syn::Meta::Path(_) if path.is_ident("test") => {}
        syn::Meta::Path(_) | syn::Meta::NameValue(_) if is_platform(path) => {}
        _ => {
            let name: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
            found.push(format!("has unknown cfg name `{}`", name.join("::")));
        }
    }
}

/// Why the walk cannot tell from `attrs` when a module or a file is compiled.
fn refusals(attrs: &[syn::Attribute]) -> Vec<String> {
    let mut found = Vec::new();
    for attr in attrs {
        match &attr.meta {
            syn::Meta::List(list) if list.path.is_ident("cfg") => match parsed(list) {
                Ok(items) => items.iter().for_each(|item| unknown(item, &mut found)),
                Err(e) => found.push(format!("has an unreadable `cfg`: {e}")),
            },
            meta => match redirects(meta) {
                Ok(false) => {}
                Ok(true) => found.push(
                    "is moved or configured by an attribute the scan does not read".to_owned(),
                ),
                Err(e) => found.push(format!("has an unreadable `cfg_attr`: {e}")),
            },
        }
    }
    found
}

/// Whether the `cfg` attributes among `attrs` can hold in `build`.
fn compiled(attrs: &[syn::Attribute], build: Build) -> bool {
    attrs.iter().all(|attr| match &attr.meta {
        syn::Meta::List(list) if list.path.is_ident("cfg") => predicates(list)
            .first()
            .is_none_or(|predicate| evaluate(predicate, build) != Some(false)),
        _ => true,
    })
}

/// Whether an attribute can move a module or remove it in a way [`compiled`] does not read.
fn redirects(meta: &syn::Meta) -> syn::Result<bool> {
    if meta.path().is_ident("path") {
        return Ok(true);
    }
    match meta {
        syn::Meta::List(list) if list.path.is_ident("cfg_attr") => {
            for added in parsed(list)?.iter().skip(1) {
                if added.path().is_ident("cfg") || redirects(added)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => Ok(false),
    }
}

fn unraw(ident: &syn::Ident) -> String {
    let name = ident.to_string();
    name.strip_prefix("r#").map(str::to_owned).unwrap_or(name)
}

fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn parse(file: &Path) -> syn::File {
    let text = std::fs::read_to_string(file)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
    syn::parse_file(&text).unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()))
}

/// Follows the `mod` declarations that `build` compiles.
struct ModuleWalk<'a> {
    src: &'a Path,
    build: Build,
    /// The folder of the current module's children.
    dir: PathBuf,
    reached: BTreeSet<String>,
    refused: BTreeSet<String>,
    file: String,
}

impl ModuleWalk<'_> {
    fn enter(&mut self, path: &Path, children: PathBuf) {
        let parsed = parse(path);
        let name = relative(self.src, path);
        for why in refusals(&parsed.attrs) {
            self.refused.insert(format!("{name}: the file {why}"));
        }
        if !compiled(&parsed.attrs, self.build) {
            return;
        }
        self.reached.insert(name.clone());
        let outer_file = std::mem::replace(&mut self.file, name);
        let outer_dir = std::mem::replace(&mut self.dir, children);
        self.visit_file(&parsed);
        self.file = outer_file;
        self.dir = outer_dir;
    }
}

impl<'ast> Visit<'ast> for ModuleWalk<'_> {
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        let name = unraw(&item.ident);
        let refused = refusals(&item.attrs);
        if !refused.is_empty() {
            for why in refused {
                self.refused
                    .insert(format!("{}: `mod {name}` {why}", self.file));
            }
            return;
        }
        if !compiled(&item.attrs, self.build) {
            return;
        }
        let children = self.dir.join(&name);
        if item.content.is_some() {
            let outer = std::mem::replace(&mut self.dir, children);
            syn::visit::visit_item_mod(self, item);
            self.dir = outer;
            return;
        }
        let flat = self.dir.join(format!("{name}.rs"));
        let nested = children.join("mod.rs");
        let path = if flat.is_file() { flat } else { nested };
        self.enter(&path, children);
    }
}

/// The files that `build` compiles, and the declarations the walk refuses to follow.
fn module_graph(src: &Path, build: Build) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut walk = ModuleWalk {
        src,
        build,
        dir: src.to_path_buf(),
        reached: BTreeSet::new(),
        refused: BTreeSet::new(),
        file: String::new(),
    };
    walk.enter(&src.join("lib.rs"), src.to_path_buf());
    (walk.reached, walk.refused)
}

/// Collects the name of every bang macro in one file.
#[derive(Default)]
struct MacroNames(BTreeSet<String>);

impl MacroNames {
    /// Finds `name!(..)`, `name![..]` and `name!{..}` among tokens that `syn` leaves unparsed.
    fn scan(&mut self, mut cursor: Cursor<'_>) {
        // Words that can stand before a unary `!` and a group.
        const NOT_A_MACRO: [&str; 8] = [
            "break", "if", "in", "match", "mut", "return", "while", "yield",
        ];
        while !cursor.eof() {
            if let Some((ident, after)) = cursor.ident() {
                if let Some((punct, rest)) = after.punct() {
                    let name = unraw(&ident);
                    if punct.as_char() == '!'
                        && (rest.any_group().is_some() || name == "macro_rules")
                        && !NOT_A_MACRO.contains(&name.as_str())
                    {
                        self.0.insert(name);
                    }
                }
            }
            if let Some((inside, _, _, after)) = cursor.any_group() {
                self.scan(inside);
                cursor = after;
            } else if let Some((_, after)) = cursor.token_tree() {
                cursor = after;
            } else {
                break;
            }
        }
    }
}

impl<'ast> Visit<'ast> for MacroNames {
    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        if let Some(last) = mac.path.segments.last() {
            self.0.insert(unraw(&last.ident));
        }
        self.scan(TokenBuffer::new2(mac.tokens.clone()).begin());
    }

    fn visit_meta_list(&mut self, list: &'ast syn::MetaList) {
        self.scan(TokenBuffer::new2(list.tokens.clone()).begin());
        syn::visit::visit_meta_list(self, list);
    }
}

fn rs_files(src: &Path, dir: &Path, out: &mut BTreeSet<String>) {
    let entries = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read directory `{}`: {e}", dir.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|e| panic!("failed to read an entry of `{}`: {e}", dir.display()))
            .path();
        if path.is_dir() {
            rs_files(src, &path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.insert(relative(src, &path));
        }
    }
}

/// Every breach of the two rules in the sources under `src`.
fn violations(src: &Path, test_only: &[TestOnly], macros: &[&str]) -> Vec<String> {
    let (production, mut found) = module_graph(src, PRODUCTION);
    let mut reached = |build| {
        let (files, refused) = module_graph(src, build);
        found.extend(refused);
        files
    };
    let with_features = WITH_FEATURES.map(&mut reached);
    let unit_test = UNIT_TEST.map(&mut reached);
    let mut on_disk = BTreeSet::new();
    rs_files(src, src, &mut on_disk);

    for file in on_disk.difference(&production) {
        let compiled_with = with_features.each_ref().map(|files| files.contains(file));
        let route = match compiled_with {
            [true, false, true] => Route::FaultInjection,
            [false, true, true] => Route::EdgeIdSkip,
            [true, true, true] => Route::EitherFeature,
            [false, false, true] => Route::BothFeatures,
            [false, false, false] if unit_test.iter().any(|files| files.contains(file)) => {
                Route::CfgTest
            }
            [false, false, false] => {
                found.insert(format!("{file}: no build compiles it"));
                continue;
            }
            _ => {
                found.insert(format!(
                    "{file}: compiled by features that no route describes"
                ));
                continue;
            }
        };
        match test_only.iter().find(|entry| entry.0 == file) {
            None => found.insert(format!(
                "{file}: not in the production build and not listed as test-only"
            )),
            Some(entry) if entry.1 != route => found.insert(format!(
                "{file}: listed as {:?}, compiled as {route:?}",
                entry.1
            )),
            Some(_) => false,
        };
    }
    for (file, _, reason) in test_only {
        if production.contains(*file) {
            found.insert(format!(
                "{file}: listed as test-only, but the production build has it"
            ));
        } else if !on_disk.contains(*file) {
            found.insert(format!("{file}: listed as test-only, but does not exist"));
        }
        if reason.is_empty() {
            found.insert(format!("{file}: listed without a reason"));
        }
    }
    for file in &production {
        let mut names = MacroNames::default();
        names.visit_file(&parse(&src.join(file)));
        for name in names.0 {
            if !macros.contains(&name.as_str()) {
                found.insert(format!("{file}: macro `{name}!` is not on the allowlist"));
            }
        }
    }
    found.into_iter().collect()
}

#[test]
fn production_sources_hold_the_module_and_macro_rules() {
    let src = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let found = violations(&src, TEST_ONLY, MACROS);
    assert!(found.is_empty(), "{found:#?}");
}

/// A source folder under the system temporary folder, removed on drop.
struct Planted(PathBuf);

impl Planted {
    /// A tree that holds both rules under [`PLANTED_TEST_ONLY`] and [`PLANTED_MACROS`].
    fn new() -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "grax-storage-inventory-{}-{}-{nanos}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to create `{}`: {e}", dir.display()));
        let tree = Self(dir);
        tree.write(
            "lib.rs",
            "mod flat;\nmod nested;\n#[cfg(test)]\nmod checks;\n\
             #[cfg(any(test, feature = \"fault-injection\"))]\nmod fault;\n\
             #[cfg(unix)]\nmod unix;\n\
             #[cfg(not(any(test, feature = \"fault-injection\")))]\nmod product;\n",
        );
        tree.write(
            "flat.rs",
            "mod child;\nfn f(x: bool) { assert!(!x, \"{}\", format!(\"{x}\")); }\n",
        );
        tree.write("flat/child.rs", "");
        tree.write("nested/mod.rs", "mod inline { mod leaf; }\n");
        tree.write("nested/inline/leaf.rs", "");
        tree.write("checks.rs", "mod more;\nfn f() { anything!(); }\n");
        tree.write("checks/more.rs", "");
        tree.write("fault.rs", "fn f() { anything_else!(); }\n");
        tree.write("unix.rs", "");
        tree.write("product.rs", "");
        tree
    }

    fn write(&self, rel: &str, text: &str) {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().expect("a planted file has a parent"))
            .expect("create a planted folder");
        std::fs::write(&path, text).expect("write a planted file");
    }

    fn append(&self, rel: &str, text: &str) {
        let old = std::fs::read_to_string(self.0.join(rel)).expect("read a planted file");
        self.write(rel, &format!("{old}{text}"));
    }

    fn violations(&self, test_only: &[TestOnly]) -> Vec<String> {
        violations(&self.0, test_only, PLANTED_MACROS)
    }
}

impl Drop for Planted {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const PLANTED_TEST_ONLY: &[TestOnly] = &[
    ("checks.rs", Route::CfgTest, "planted"),
    ("checks/more.rs", Route::CfgTest, "planted"),
    ("fault.rs", Route::FaultInjection, "planted"),
];
const PLANTED_MACROS: &[&str] = &["assert", "format"];

#[test]
fn the_planted_tree_holds_the_rules() {
    let found = Planted::new().violations(PLANTED_TEST_ONLY);
    assert!(found.is_empty(), "{found:#?}");
}

#[test]
fn an_undeclared_file_fails() {
    let tree = Planted::new();
    tree.write("orphan.rs", "");
    tree.write("flat/orphan.rs", "");
    assert_eq!(
        tree.violations(PLANTED_TEST_ONLY),
        [
            "flat/orphan.rs: no build compiles it",
            "orphan.rs: no build compiles it"
        ]
    );
}

#[test]
fn a_production_file_behind_a_test_route_fails() {
    for gate in [
        "#[cfg(test)]",
        "#[cfg(all(test, unix))]",
        "#![cfg(test)]",
        "#[cfg(feature = \"fault-injection\")]",
        "#[cfg(feature = \"edge-id-skip\")]",
    ] {
        let tree = Planted::new();
        if gate.starts_with("#!") {
            tree.append("lib.rs", "mod moved;\n");
            tree.write("moved.rs", &format!("{gate}\n"));
        } else {
            tree.append("lib.rs", &format!("{gate}\nmod moved;\n"));
            tree.write("moved.rs", "");
        }
        assert_eq!(
            tree.violations(PLANTED_TEST_ONLY),
            ["moved.rs: not in the production build and not listed as test-only"],
            "{gate}"
        );
    }
}

#[test]
fn a_file_that_the_feature_alone_compiles_is_not_listed_as_unit_test_only() {
    for gate in [
        "#[cfg(feature = \"edge-id-skip\")]",
        "#[cfg(any(test, feature = \"edge-id-skip\"))]",
    ] {
        let tree = Planted::new();
        tree.append("lib.rs", &format!("{gate}\nmod moved;\n"));
        tree.write("moved.rs", "");
        let mut listed = PLANTED_TEST_ONLY.to_vec();
        listed.push(("moved.rs", Route::CfgTest, "planted"));
        assert_eq!(
            tree.violations(&listed),
            ["moved.rs: listed as CfgTest, compiled as EdgeIdSkip"],
            "{gate}"
        );
        listed.pop();
        listed.push(("moved.rs", Route::EdgeIdSkip, "planted"));
        assert!(tree.violations(&listed).is_empty(), "{gate}");
    }
}

#[test]
fn a_file_is_listed_by_every_combination_of_features_that_compiles_it() {
    let fault = "feature = \"fault-injection\"";
    let skip = "feature = \"edge-id-skip\"";
    for (predicate, route) in [
        (format!("all(test, not({skip}))"), Route::CfgTest),
        (format!("all(test, not({fault}), {skip})"), Route::CfgTest),
        (format!("any({fault}, {skip})"), Route::EitherFeature),
        (format!("all({fault}, {skip})"), Route::BothFeatures),
    ] {
        let tree = Planted::new();
        tree.append("lib.rs", &format!("#[cfg({predicate})]\nmod moved;\n"));
        tree.write("moved.rs", "");
        let mut listed = PLANTED_TEST_ONLY.to_vec();
        listed.push(("moved.rs", route, "planted"));
        let found = tree.violations(&listed);
        assert!(found.is_empty(), "{predicate}: {found:#?}");
        listed.pop();
        listed.push(("moved.rs", Route::FaultInjection, "planted"));
        assert_eq!(
            tree.violations(&listed),
            [format!(
                "moved.rs: listed as FaultInjection, compiled as {route:?}"
            )],
            "{predicate}"
        );
    }
    let tree = Planted::new();
    let predicate = format!("all({fault}, not({skip}))");
    tree.append("lib.rs", &format!("#[cfg({predicate})]\nmod moved;\n"));
    tree.write("moved.rs", "");
    assert_eq!(
        tree.violations(PLANTED_TEST_ONLY),
        ["moved.rs: compiled by features that no route describes"]
    );
}

#[test]
fn a_test_gate_on_an_inline_module_covers_its_files() {
    let tree = Planted::new();
    tree.append("lib.rs", "#[cfg(test)]\nmod group { mod moved; }\n");
    tree.write("group/moved.rs", "");
    assert_eq!(
        tree.violations(PLANTED_TEST_ONLY),
        ["group/moved.rs: not in the production build and not listed as test-only"]
    );
}

#[test]
fn a_wrong_test_only_entry_fails() {
    let tree = Planted::new();
    let listed: &[TestOnly] = &[
        ("checks.rs", Route::FaultInjection, "planted"),
        ("checks/more.rs", Route::CfgTest, ""),
        ("fault.rs", Route::FaultInjection, "planted"),
        ("flat.rs", Route::CfgTest, "planted"),
        ("gone.rs", Route::CfgTest, "planted"),
    ];
    assert_eq!(
        tree.violations(listed),
        [
            "checks.rs: listed as FaultInjection, compiled as CfgTest",
            "checks/more.rs: listed without a reason",
            "flat.rs: listed as test-only, but the production build has it",
            "gone.rs: listed as test-only, but does not exist",
        ]
    );
}

#[test]
fn a_module_moved_by_an_attribute_fails() {
    for attribute in [
        "#[path = \"flat.rs\"]",
        "#[cfg_attr(unix, path = \"flat.rs\")]",
        "#[cfg_attr(unix, cfg(test))]",
    ] {
        let tree = Planted::new();
        tree.append("lib.rs", &format!("{attribute}\nmod moved;\n"));
        assert_eq!(
            tree.violations(PLANTED_TEST_ONLY),
            ["lib.rs: `mod moved` is moved or configured by an attribute the scan does not read"],
            "{attribute}"
        );
    }
}

#[test]
fn a_file_that_configures_itself_fails() {
    let tree = Planted::new();
    tree.append("lib.rs", "mod moved;\n");
    tree.write("moved.rs", "#![cfg_attr(unix, cfg(test))]\n");
    assert_eq!(
        tree.violations(PLANTED_TEST_ONLY),
        ["moved.rs: the file is moved or configured by an attribute the scan does not read"]
    );
}

#[test]
fn a_cfg_the_scan_does_not_know_fails() {
    for (predicate, why) in [
        ("miri", "has unknown cfg name `miri`"),
        ("any(test, miri)", "has unknown cfg name `miri`"),
        ("not(doctest)", "has unknown cfg name `doctest`"),
        (
            "debug_assertions",
            "has unknown cfg name `debug_assertions`",
        ),
        ("feature = \"other\"", "has unknown feature `other`"),
        ("=", "has an unreadable `cfg`: "),
    ] {
        for (planted, subject) in [
            (
                format!("#[cfg({predicate})]\nmod moved;\n"),
                "lib.rs: `mod moved`",
            ),
            (format!("#![cfg({predicate})]\n"), "lib.rs: the file"),
        ] {
            let tree = Planted::new();
            if planted.starts_with("#!") {
                let lib = std::fs::read_to_string(tree.0.join("lib.rs")).expect("read lib.rs");
                tree.write("lib.rs", &format!("{planted}{lib}"));
            } else {
                tree.append("lib.rs", &planted);
            }
            let found = tree.violations(PLANTED_TEST_ONLY);
            let expected = format!("{subject} {why}");
            assert!(
                found.iter().any(|line| line.starts_with(&expected)),
                "{planted}: {found:#?}"
            );
        }
    }
}

#[test]
fn an_unlisted_macro_in_a_production_file_fails() {
    for planted in [
        "fn f() { planted!(); }\n",
        "planted! {}\n",
        "fn f() { std::planted![1]; }\n",
        "#[cfg(test)]\nmod tests { fn t() { planted!(); } }\n",
        "#[cfg(feature = \"fault-injection\")]\nfn f() { planted!(); }\n",
        "fn f() { assert!(planted!()); }\n",
        "fn f() { assert!(true, \"{}\", [std::planted!{}]); }\n",
        "#[doc = planted!()]\nfn f() {}\n",
        "#[cfg_attr(unix, doc = planted!())]\nfn f() {}\n",
    ] {
        let tree = Planted::new();
        tree.append("flat/child.rs", planted);
        assert_eq!(
            tree.violations(PLANTED_TEST_ONLY),
            ["flat/child.rs: macro `planted!` is not on the allowlist"],
            "{planted}"
        );
    }
}

#[test]
fn a_macro_definition_in_a_production_file_fails() {
    for planted in [
        "macro_rules! planted { () => {}; }\n",
        "fn f() { assert!({ macro_rules! planted { () => {}; } true }); }\n",
    ] {
        let tree = Planted::new();
        tree.append("flat.rs", planted);
        assert_eq!(
            tree.violations(PLANTED_TEST_ONLY),
            ["flat.rs: macro `macro_rules!` is not on the allowlist"],
            "{planted}"
        );
    }
}

#[test]
fn a_negation_is_not_read_as_a_macro() {
    let tree = Planted::new();
    tree.append(
        "flat/child.rs",
        "fn f(a: bool) { assert!(if !(a) { a != (a) } else { return !(a) }); }\n",
    );
    let found = tree.violations(PLANTED_TEST_ONLY);
    assert!(found.is_empty(), "{found:#?}");
}
