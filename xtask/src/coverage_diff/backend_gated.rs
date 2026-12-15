//! The syntax proof that a changed `src/` file is compiled only under `feature =
//! "backend-rocksdb"`, so the changed-line floor leaves it out while that backend has no coverage
//! selection of its own. Like the test-only proof it fails closed: anything not proven (a missing
//! or ambiguous parent or declaration, a `#[path]` redirect, a declaration inside an inline `mod`,
//! a parse or read failure, any other, mixed or negated predicate) leaves the file in production
//! scope. Only the exact predicate and the one feature name count; nothing else can widen it.
//!
//! The chain above proves one route to the file. Another route (a `#[path]` or an `include!` in
//! some other file, a manifest target path) could compile the same file without the feature, from
//! any target A5 builds, and the chain cannot see it. So the whole workspace is scanned for routes
//! (`source_routes`), and a file stays in scope when any route could reach the gated module that
//! holds it: one that resolves into the module's file or directory, or one that cannot be resolved,
//! or when the workspace cannot be listed, read or lexed. A literal route that resolves elsewhere
//! does not matter.

use syn::{Attribute, Expr, ExprLit, Lit, Meta};

use super::path_identity::RepoPath;
use super::source_routes::{reaches, scan_workspace, List, Read, Workspace};
use super::test_only::{declaration, is_crate_root};

const FEATURE: &str = "backend-rocksdb";

/// How a declaration or a file header conditions compilation.
#[derive(Debug, PartialEq, Eq)]
enum Condition {
    Unconditional,
    OnlyFeature,
    /// Any other predicate, a second conditional attribute, or a `cfg_attr` of any form.
    Other,
}

/// Exactly `#[cfg(feature = "backend-rocksdb")]`: one name-value predicate, no combinator.
fn is_feature_cfg(attr: &Attribute) -> bool {
    matches!(
        attr.parse_args::<Meta>(),
        Ok(Meta::NameValue(pair))
            if pair.path.is_ident("feature")
                && matches!(
                    &pair.value,
                    Expr::Lit(ExprLit { lit: Lit::Str(name), .. }) if name.value() == FEATURE
                )
    )
}

fn condition(attrs: &[Attribute]) -> Condition {
    let conditional: Vec<&Attribute> = attrs
        .iter()
        .filter(|attr| attr.path().is_ident("cfg") || attr.path().is_ident("cfg_attr"))
        .collect();
    match conditional.as_slice() {
        [] => Condition::Unconditional,
        [attr] if attr.path().is_ident("cfg") && is_feature_cfg(attr) => Condition::OnlyFeature,
        _ => Condition::Other,
    }
}

/// The workspace's routes, scanned at most once for a run of questions.
#[derive(Default)]
pub struct RouteScans(Option<Result<Workspace, String>>);

impl RouteScans {
    /// Whether another route to `module` (the gated module's file) or to any file below it cannot
    /// be ruled out. Every failure, and a candidate the listing does not hold, answers yes.
    fn another_route_possible(
        &mut self,
        candidate: &RepoPath,
        module: &RepoPath,
        read: Read<'_>,
        list: List<'_>,
    ) -> bool {
        match self.0.get_or_insert_with(|| scan_workspace(read, list)) {
            Ok(workspace) => {
                !workspace.files.contains(candidate)
                    || !workspace.files.contains(module)
                    || reaches(&workspace.routes, module)
            }
            Err(_) => true,
        }
    }
}

/// Whether `path` is proven to be compiled only under `feature = "backend-rocksdb"`: some file
/// or declaration on its way up to the crate root carries exactly that predicate, no other
/// element carries any conditional attribute, and no other route can reach the gated module.
/// `read` returns a file's committed text, `Ok(None)` when absent; any read error means not
/// proven. `list` returns every committed file under a directory.
pub fn is_backend_gated(
    path: &RepoPath,
    read: Read<'_>,
    list: List<'_>,
    scans: &mut RouteScans,
) -> bool {
    match gated_module(path, read) {
        Some(module) => !scans.another_route_possible(path, &module, read, list),
        None => false,
    }
}

/// The module chain from `path` up to the crate root, proven to carry the feature alone: the
/// outermost file or declaration that carries it, as the file that defines that module.
fn gated_module(path: &RepoPath, read: Read<'_>) -> Option<RepoPath> {
    let Ok(Some(text)) = read(path) else {
        return None;
    };
    let Ok(mut file) = syn::parse_file(&text) else {
        return None;
    };
    let mut current = path.clone();
    let mut module = None;
    loop {
        match condition(&file.attrs) {
            Condition::Other => return None,
            Condition::OnlyFeature => module = Some(current.clone()),
            Condition::Unconditional => {}
        }
        let Some(found) = declaration(&current, read) else {
            return if is_crate_root(&current) {
                module
            } else {
                None
            };
        };
        match condition(&found.attrs) {
            Condition::Other => return None,
            Condition::OnlyFeature => module = Some(current.clone()),
            Condition::Unconditional => {}
        }
        current = found.parent;
        file = found.parent_file;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::test_only::is_test_only;
    use crate::feature_policy::BACKEND_FEATURE;
    use std::collections::BTreeMap;

    fn gated(tree: &[(&str, &str)], path: &str) -> bool {
        let files: BTreeMap<String, String> = tree
            .iter()
            .map(|(p, t)| ((*p).to_owned(), (*t).to_owned()))
            .collect();
        is_backend_gated(
            &RepoPath::parse(path).expect("path"),
            &mut |p| {
                if p.as_str().ends_with("unreadable.rs") {
                    return Err("read failed".to_owned());
                }
                Ok(files.get(p.as_str()).cloned())
            },
            &mut |dir| listed_under(&files, dir),
            &mut RouteScans::default(),
        )
    }

    fn listed_under(files: &BTreeMap<String, String>, dir: &str) -> Result<Vec<RepoPath>, String> {
        files
            .keys()
            .filter(|name| name.starts_with(&format!("{dir}/")))
            .map(|name| RepoPath::parse(name))
            .collect()
    }

    const LIB: &str = "crates/k/src/lib.rs";
    const KV: &str = "crates/k/src/kv/mod.rs";
    const ADAPTER: &str = "crates/k/src/kv/adapter/mod.rs";
    const LEASE: &str = "crates/k/src/kv/adapter/lease.rs";
    const LEAF: &str = "fn helper() {}";

    /// `kv/mod.rs` declares `adapter` under `attr`; `adapter/mod.rs` declares `lease` plainly.
    fn gated_by(attr: &str) -> (bool, bool) {
        let kv = format!("{attr}\nmod adapter;");
        let tree = [
            (LIB, "mod kv;"),
            (KV, kv.as_str()),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        (gated(&tree, ADAPTER), gated(&tree, LEASE))
    }

    #[test]
    fn the_exact_feature_predicate_is_proven_down_the_chain() {
        for attr in [
            r#"#[cfg(feature = "backend-rocksdb")]"#,
            "#[cfg(feature = \"backend-rocksdb\")]\n#[allow(dead_code)]",
            "/// Documented.\n#[allow(dead_code)]\n#[cfg(feature = \"backend-rocksdb\")]",
        ] {
            assert_eq!(gated_by(attr), (true, true), "{attr}");
        }
        assert_eq!(FEATURE, "backend-rocksdb");
    }

    #[test]
    fn any_other_predicate_stays_in_production_scope() {
        let other_engine = format!(r#"#[cfg(feature = "{BACKEND_FEATURE}")]"#);
        for attr in [
            "",
            "#[cfg(test)]",
            r#"#[cfg(any(feature = "backend-rocksdb", unix))]"#,
            r#"#[cfg(any(feature = "backend-rocksdb"))]"#,
            r#"#[cfg(not(feature = "backend-rocksdb"))]"#,
            r#"#[cfg(all(feature = "backend-rocksdb", unix))]"#,
            r#"#[cfg(all(feature = "backend-rocksdb"))]"#,
            r#"#[cfg(all(test, feature = "backend-rocksdb"))]"#,
            r#"#[cfg(feature = "backend-other")]"#,
            r#"#[cfg(feature = "backend-rocksdb-extra")]"#,
            r#"#[cfg(feature = "Backend-RocksDB")]"#,
            r#"#[cfg(target_feature = "backend-rocksdb")]"#,
            r#"#[cfg(feature = "backend-rocksdb", unix)]"#,
            "#[cfg(feature)]",
            "#[cfg(feature = 1)]",
            r#"#[cfg("backend-rocksdb")]"#,
            "#[cfg(backend_rocksdb)]",
            other_engine.as_str(),
            // Two conditional attributes are both required: mixed gating.
            "#[cfg(feature = \"backend-rocksdb\")]\n#[cfg(unix)]",
            "#[cfg(feature = \"backend-rocksdb\")]\n#[cfg(feature = \"backend-rocksdb\")]",
            // A `cfg_attr` may add a condition or a redirect: unknown.
            r#"#[cfg_attr(unix, cfg(feature = "backend-rocksdb"))]"#,
            "#[cfg(feature = \"backend-rocksdb\")]\n#[cfg_attr(unix, allow(dead_code))]",
            "#[cfg(feature = \"backend-rocksdb\")]\n#[path = \"elsewhere.rs\"]",
            "#[cfg(feature = \"backend-rocksdb\")]\n#[cfg_attr(unix, path = \"elsewhere.rs\")]",
        ] {
            assert_eq!(gated_by(attr), (false, false), "{attr}");
        }
    }

    #[test]
    fn a_file_form_module_and_a_gated_header_are_proven() {
        let file_form = [
            (LIB, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            ("crates/k/src/adapter.rs", "mod lease;"),
            ("crates/k/src/adapter/lease.rs", LEAF),
        ];
        assert!(gated(&file_form, "crates/k/src/adapter.rs"));
        assert!(gated(&file_form, "crates/k/src/adapter/lease.rs"));
        // A leaf that gates itself, under an unconditional declaration.
        let header = [
            (LIB, "mod adapter;"),
            (
                "crates/k/src/adapter.rs",
                "#![cfg(feature = \"backend-rocksdb\")]\nfn h() {}",
            ),
        ];
        assert!(gated(&header, "crates/k/src/adapter.rs"));
        // The same gate repeated further down is still the feature alone.
        let repeated = [
            (LIB, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            (
                "crates/k/src/adapter.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod lease;",
            ),
            ("crates/k/src/adapter/lease.rs", LEAF),
        ];
        assert!(gated(&repeated, "crates/k/src/adapter/lease.rs"));
        // A `main.rs`-only crate root declares like `lib.rs`.
        let bin = [
            (
                "crates/k/src/main.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;",
            ),
            ("crates/k/src/adapter.rs", LEAF),
        ];
        assert!(gated(&bin, "crates/k/src/adapter.rs"));
    }

    #[test]
    fn mixed_gating_anywhere_on_the_chain_stays_in_production_scope() {
        // Another predicate above the gated module.
        let above = [
            (LIB, "#[cfg(unix)] mod kv;"),
            (KV, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            (ADAPTER, LEAF),
        ];
        assert!(!gated(&above, ADAPTER));
        // Another predicate below it, on the declaration or in the file.
        let below = [
            (LIB, "mod kv;"),
            (KV, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            (ADAPTER, "#[cfg(not(test))] mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated(&below, LEASE));
        assert!(gated(&below, ADAPTER));
        let inner = [
            (LIB, "mod kv;"),
            (KV, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            (ADAPTER, "#![cfg(unix)]\nmod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated(&inner, ADAPTER));
        assert!(!gated(&inner, LEASE));
        // An inner `cfg_attr` in any file is unknown gating.
        let header = [
            (LIB, "#![cfg_attr(unix, allow(dead_code))]\nmod kv;"),
            (KV, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            (ADAPTER, LEAF),
        ];
        assert!(!gated(&header, ADAPTER));
    }

    #[test]
    fn an_unproven_declaration_stays_in_production_scope() {
        let gate = "#[cfg(feature = \"backend-rocksdb\")]";
        // Nothing gates it; the crate root itself; paths outside `crates/<pkg>/src`.
        let plain = [(LIB, "mod kv;"), (KV, "mod adapter;"), (ADAPTER, LEAF)];
        assert!(!gated(&plain, ADAPTER));
        assert!(!gated(&plain, LIB));
        assert!(!gated(&plain, "crates/k/tests/it.rs"));
        assert!(!gated(&plain, "xtask/src/lib.rs"));
        // A declaration inside an inline `mod` is not a file declaration.
        let inline = format!("mod outer {{ {gate} mod adapter; }}");
        let nested = [(LIB, inline.as_str()), ("crates/k/src/adapter.rs", LEAF)];
        assert!(!gated(&nested, "crates/k/src/adapter.rs"));
        // No parent declares it, or it names another module.
        let orphan = [(LIB, "mod other;"), ("crates/k/src/adapter.rs", LEAF)];
        assert!(!gated(&orphan, "crates/k/src/adapter.rs"));
        assert!(!gated(&orphan, "crates/k/src/missing.rs"));
        // Both crate roots present: the parent is ambiguous.
        let both = [
            (LIB, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            (
                "crates/k/src/main.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;",
            ),
            ("crates/k/src/adapter.rs", LEAF),
        ];
        assert!(!gated(&both, "crates/k/src/adapter.rs"));
        // Both `a.rs` and `a/mod.rs` present: ambiguous.
        let two_parents = [
            (LIB, "mod a;"),
            (
                "crates/k/src/a.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod x;",
            ),
            (
                "crates/k/src/a/mod.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod x;",
            ),
            ("crates/k/src/a/x.rs", LEAF),
        ];
        assert!(!gated(&two_parents, "crates/k/src/a/x.rs"));
        // Declared twice, once gated and once not: ambiguous.
        let twice = [
            (
                LIB,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;\n#[cfg(not(feature = \"backend-rocksdb\"))] mod adapter;",
            ),
            ("crates/k/src/adapter.rs", LEAF),
        ];
        assert!(!gated(&twice, "crates/k/src/adapter.rs"));
        // A same-named inline module beside the gated declaration is another declaration.
        let fallback = [
            (LIB, "mod kv;"),
            (
                KV,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;\n\
                 #[cfg(not(feature = \"backend-rocksdb\"))] mod adapter { mod lease; }",
            ),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated(&fallback, LEASE));
        assert!(!gated(&fallback, ADAPTER));
        let inline_first = [
            (LIB, "mod kv;"),
            (
                KV,
                "mod adapter { pub fn f() {} }\n#[cfg(feature = \"backend-rocksdb\")] mod adapter;",
            ),
            (ADAPTER, LEAF),
        ];
        assert!(!gated(&inline_first, ADAPTER));
        let inline_only = [
            (LIB, "mod kv;"),
            (
                KV,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter { pub fn f() {} }",
            ),
            (ADAPTER, LEAF),
        ];
        assert!(!gated(&inline_only, ADAPTER));
        let mixed_case = [
            (LIB, "mod kv;"),
            (
                KV,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;\n\
                 #[cfg(not(feature = \"backend-rocksdb\"))] mod Adapter { mod lease; }",
            ),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated(&mixed_case, LEASE));
        assert!(!gated(&mixed_case, ADAPTER));
        let mixed_out_of_line = [
            (LIB, "mod kv;"),
            (
                KV,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;\n\
                 #[cfg(not(feature = \"backend-rocksdb\"))] mod ADAPTER;",
            ),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated(&mixed_out_of_line, LEASE));
        assert!(!gated(&mixed_out_of_line, ADAPTER));
        let unrelated_case = [
            (LIB, "mod kv;"),
            (
                KV,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;\nmod Adaptor { }",
            ),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(gated(&unrelated_case, LEASE));
        assert!(gated(&unrelated_case, ADAPTER));
        let without_fallback = [
            (LIB, "mod kv;"),
            (
                KV,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;\nmod other { }",
            ),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(gated(&without_fallback, LEASE));
        // An unparsable parent or leaf proves nothing.
        let broken_parent = [
            (
                LIB,
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter; fn {",
            ),
            ("crates/k/src/adapter.rs", LEAF),
        ];
        assert!(!gated(&broken_parent, "crates/k/src/adapter.rs"));
        let broken_leaf = [
            (LIB, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            ("crates/k/src/adapter.rs", "fn {"),
        ];
        assert!(!gated(&broken_leaf, "crates/k/src/adapter.rs"));
        // A read failure on one parent candidate proves nothing, even if the other declares it.
        let failed = [
            ("crates/k/src/unreadable.rs", LEAF),
            (
                "crates/k/src/unreadable/mod.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod x;",
            ),
            ("crates/k/src/unreadable/x.rs", LEAF),
        ];
        assert!(!gated(&failed, "crates/k/src/unreadable/x.rs"));
    }

    #[test]
    fn a_second_route_to_the_file_anywhere_in_the_package_keeps_it_in_production_scope() {
        let gate = "#[cfg(feature = \"backend-rocksdb\")]";
        let gated_tree = |sibling: &str| {
            let lib = format!("mod kv;\n{sibling}");
            [
                ("crates/k/src/lib.rs".to_owned(), lib),
                (
                    "crates/k/src/kv/mod.rs".to_owned(),
                    format!("{gate} mod adapter;"),
                ),
                (
                    "crates/k/src/kv/adapter/mod.rs".to_owned(),
                    "mod lease;".to_owned(),
                ),
                (
                    "crates/k/src/kv/adapter/lease.rs".to_owned(),
                    LEAF.to_owned(),
                ),
                ("crates/k/src/elsewhere.rs".to_owned(), LEAF.to_owned()),
                ("crates/k/src/kv/other.rs".to_owned(), LEAF.to_owned()),
                ("crates/k2/src/lease.rs".to_owned(), LEAF.to_owned()),
            ]
        };
        let proven = |sibling: &str| {
            let owned = gated_tree(sibling);
            let tree: Vec<(&str, &str)> = owned
                .iter()
                .map(|(path, text)| (path.as_str(), text.as_str()))
                .collect();
            gated(&tree, LEASE)
        };

        // The unrelated sibling forms that leave the proof standing.
        for sibling in [
            "",
            "fn plain() {}",
            "mod elsewhere;",
            "const NOTE: &str = \"#[path = \\\"x.rs\\\"] include!(\\\"x.rs\\\")\";",
            "// #[path = \"lease.rs\"] include!(\"lease.rs\")\nfn commented() {}",
            "const INCLUDED: &str = include_str!(\"lib.rs\");",
            "#[cfg_attr(unix, allow(dead_code))]\nfn attributed() {}",
            "#[cfg_attr(\n    not(test),\n    expect(dead_code, reason = \"a path mentioned in text\")\n)]\nfn multi_line() {}",
            "fn path() {}\nfn call() { path() }",
            // Routes that resolve to files outside the gated module do not matter.
            "#[path = \"elsewhere.rs\"]\nmod elsewhere;",
            "include!(\"kv/other.rs\");",
            "#[cfg_attr(unix, path = \"../../k2/src/lease.rs\")]\nmod other;",
            "include!(concat!(env!(\"OUT_DIR\"), \"/generated.rs\"));",
        ] {
            assert!(proven(sibling), "{sibling}");
        }

        // Each of these could make the same file compile without the feature.
        for sibling in [
            "#[path = \"kv/adapter/lease.rs\"]\nmod again;",
            "#[path\n=\n\"kv/adapter/lease.rs\"] mod again;",
            "#[ path = \"kv/adapter/lease.rs\" ] mod again;",
            "mod inline { #[path = \"../kv/adapter/lease.rs\"] mod again; }",
            "#![path = \"kv/adapter/lease.rs\"]",
            "include!(\"kv/adapter/lease.rs\");",
            "include!(concat!(\n    \"kv/\",\n    \"adapter/lease.rs\"\n));",
            "fn f() { include ! (\"kv/adapter/lease.rs\"); }",
            "macro_rules! m { () => { include!(\"kv/adapter/lease.rs\") } }",
            "#[cfg_attr(unix, path = \"kv/adapter/lease.rs\")]\nmod again;",
            "#[cfg_attr(\n    unix,\n    path = \"kv/adapter/lease.rs\"\n)]\nmod again;",
            "#[cfg_attr(unix, cfg_attr(not(test), path = \"kv/adapter/lease.rs\"))]\nmod again;",
            "#[cfg_attr(\n    unix,\n    allow(dead_code),\n    path = \"kv/adapter/lease.rs\"\n)]\nmod again;",
            "mod broken { fn { }",
            // Forms that cannot be resolved with confidence.
            "use std::include as inc;\ninc!(\"kv/adapter/lease.rs\");",
            "use core::include;",
            "use std::{include};",
            "macro_rules! include { () => {} }",
            "include!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/src/kv/adapter/lease.rs\"));",
            "include!(NAME);",
            "#[path = NAME]\nmod again;",
            "macro_rules! m { ($p:literal) => { #[path = $p] mod again; } }",
            "include!(\"/abs/lease.rs\");",
            // A route to the gated module's own file or directory, by any spelling.
            "#[path = \"kv/adapter/mod.rs\"]\nmod again;",
            "include!(\"./kv/../kv/adapter/lease.rs\");",
        ] {
            assert!(!proven(sibling), "{sibling}");
        }
    }

    #[test]
    fn a_route_from_another_target_package_or_manifest_keeps_it_in_production_scope() {
        let gate = "#[cfg(feature = \"backend-rocksdb\")] mod adapter;";
        let base: [(&str, &str); 5] = [
            ("crates/k/src/lib.rs", "mod kv;"),
            ("crates/k/src/kv/mod.rs", gate),
            ("crates/k/src/kv/adapter/mod.rs", "mod lease;"),
            ("crates/k/src/kv/adapter/lease.rs", LEAF),
            ("crates/k/Cargo.toml", "[package]\nname = \"k\"\n"),
        ];
        let with = |extra: &[(&str, &str)]| {
            let mut tree = base.to_vec();
            tree.extend_from_slice(extra);
            // A later entry replaces an earlier one of the same name.
            let unique: BTreeMap<&str, &str> = tree.into_iter().collect();
            let tree: Vec<(&str, &str)> = unique.into_iter().collect();
            (gated(&tree, LEASE), gated(&tree, ADAPTER))
        };
        assert_eq!(with(&[]), (true, true));

        for (name, extra) in [
            (
                "an integration target",
                [(
                    "crates/k/tests/it.rs",
                    "#[path = \"../src/kv/adapter/lease.rs\"]\nmod lease;",
                )],
            ),
            (
                "an integration target reaching the module file",
                [(
                    "crates/k/tests/it.rs",
                    "#[path = \"../src/kv/adapter/mod.rs\"]\nmod adapter;",
                )],
            ),
            (
                "another package by a relative path",
                [(
                    "crates/other/src/lib.rs",
                    "#[path = \"../../k/src/kv/adapter/lease.rs\"]\nmod lease;",
                )],
            ),
            (
                "an explicit test target",
                [(
                    "crates/k/Cargo.toml",
                    "[package]\nname = \"k\"\n\n[[test]]\nname = \"t\"\npath = \"src/kv/adapter/lease.rs\"\n",
                )],
            ),
            (
                "an explicit library target",
                [(
                    "crates/other/Cargo.toml",
                    "[lib]\npath = \"../k/src/kv/adapter/lease.rs\"\n",
                )],
            ),
            (
                "a benchmark file",
                [(
                    "crates/k/benches/b.rs",
                    "include!(\"../src/kv/adapter/lease.rs\");",
                )],
            ),
            (
                "an aliased include in an example",
                [(
                    "crates/k/examples/e.rs",
                    "use std::include as inc;\ninc!(\"../src/kv/adapter/lease.rs\");",
                )],
            ),
            (
                "a multi-line include in a build script",
                [(
                    "crates/k/build.rs",
                    "include!(concat!(\n    \"src/kv/\",\n    \"adapter/lease.rs\"\n));",
                )],
            ),
            (
                "an unreadable manifest form",
                [("crates/k/Cargo.toml", "[lib]\npath = NAME\n")],
            ),
        ] {
            assert_eq!(with(&extra), (false, false), "{name}");
        }

        type Files<'a> = &'a [(&'a str, &'a str)];
        let unrelated: [(&str, Files<'_>); 4] = [
            (
                "an unrelated resolvable path",
                &[
                    (
                        "crates/cli/src/main.rs",
                        "#[path = \"worker.rs\"]\nmod worker;",
                    ),
                    ("crates/cli/src/worker.rs", LEAF),
                ],
            ),
            (
                "an unrelated manifest target",
                &[
                    (
                        "crates/cli/Cargo.toml",
                        "[[bin]]\nname = \"cli\"\npath = \"src/main.rs\"\n",
                    ),
                    ("crates/cli/src/main.rs", LEAF),
                ],
            ),
            (
                "a file of the same package outside the module",
                &[
                    ("crates/k/tests/it.rs", "include!(\"../src/helper.rs\");"),
                    ("crates/k/src/helper.rs", LEAF),
                ],
            ),
            (
                "the generated include",
                &[(
                    "crates/server/src/grpc.rs",
                    "mod pb { include!(concat!(env!(\"OUT_DIR\"), \"/x.rs\")); }",
                )],
            ),
        ];
        for (name, extra) in unrelated {
            assert_eq!(with(extra), (true, true), "{name}");
        }
    }

    #[test]
    fn a_route_in_another_package_does_not_matter_and_an_unlistable_package_is_not_proven() {
        let gate = "#[cfg(feature = \"backend-rocksdb\")]";
        let tree = [
            ("crates/k/src/lib.rs", "mod kv;"),
            (
                "crates/k/src/kv/mod.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;",
            ),
            ("crates/k/src/kv/adapter.rs", LEAF),
            (
                "crates/other/src/lib.rs",
                "#[path = \"moved.rs\"] mod moved;\ninclude!(\"x.rs\");",
            ),
            ("crates/other/src/moved.rs", LEAF),
            ("crates/other/src/x.rs", LEAF),
        ];
        assert!(gated(&tree, "crates/k/src/kv/adapter.rs"));
        assert_eq!(gate, "#[cfg(feature = \"backend-rocksdb\")]");

        let files: BTreeMap<String, String> = tree
            .iter()
            .map(|(path, text)| ((*path).to_owned(), (*text).to_owned()))
            .collect();
        let target = RepoPath::parse("crates/k/src/kv/adapter.rs").expect("path");
        let mut read = |path: &RepoPath| Ok(files.get(path.as_str()).cloned());
        let proven = |list: List<'_>, read: Read<'_>| {
            is_backend_gated(&target, read, list, &mut RouteScans::default())
        };
        assert!(proven(&mut |dir| listed_under(&files, dir), &mut read));
        assert!(!proven(
            &mut |_| Err("listing failed".to_owned()),
            &mut read
        ));
        assert!(!proven(&mut |_| Ok(Vec::new()), &mut read));
        assert!(!proven(
            &mut |dir| {
                let mut found = listed_under(&files, dir)?;
                found.push(RepoPath::parse("crates/k/src/kv/unreadable.rs").expect("path"));
                Ok(found)
            },
            &mut |path| {
                if path.as_str().ends_with("unreadable.rs") {
                    return Err("read failed".to_owned());
                }
                Ok(files.get(path.as_str()).cloned())
            }
        ));
        assert!(!proven(
            &mut |dir| {
                let mut found = listed_under(&files, dir)?;
                found.push(RepoPath::parse("crates/k/src/kv/vanished.rs").expect("path"));
                Ok(found)
            },
            &mut read
        ));
    }

    #[test]
    fn a_package_is_scanned_once_for_every_file_asked_about() {
        let files: BTreeMap<String, String> = [
            (
                "crates/k/src/lib.rs",
                "#[cfg(feature = \"backend-rocksdb\")] mod adapter;",
            ),
            ("crates/k/src/adapter.rs", LEAF),
            ("crates/k/src/unrelated.rs", LEAF),
        ]
        .iter()
        .map(|(path, text)| ((*path).to_owned(), (*text).to_owned()))
        .collect();
        let mut scans = RouteScans::default();
        let (mut unrelated_reads, mut listings) = (0, 0);
        let target = RepoPath::parse("crates/k/src/adapter.rs").expect("path");
        for _ in 0..3 {
            assert!(is_backend_gated(
                &target,
                &mut |path| {
                    if path.as_str().ends_with("unrelated.rs") {
                        unrelated_reads += 1;
                    }
                    Ok(files.get(path.as_str()).cloned())
                },
                &mut |dir| {
                    listings += 1;
                    listed_under(&files, dir)
                },
                &mut scans,
            ));
        }
        assert_eq!(
            (listings, unrelated_reads),
            (super::super::source_routes::WORKSPACE_ROOTS.len(), 1)
        );
    }

    const STORAGE_SRC: &str = "crates/grax-storage/src";
    const GATED_DIR: &str = "crates/grax-storage/src/kv/rocks_impl";

    fn rust_files(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("directory readable") {
            let path = entry.expect("entry readable").path();
            if path.is_dir() {
                rust_files(&path, found);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                found.push(path);
            }
        }
    }

    /// The `.rs` files and manifests under `dir` that the repository tracks: build output
    /// directories are not part of the committed tree.
    fn tracked_files(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("directory readable") {
            let path = entry.expect("entry readable").path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name != "target") {
                    tracked_files(&path, found);
                }
            } else if path.extension().is_some_and(|extension| extension == "rs")
                || path.file_name().is_some_and(|name| name == "Cargo.toml")
            {
                found.push(path);
            }
        }
    }

    fn working_tree_list(root: &std::path::Path, dir: &str) -> Result<Vec<RepoPath>, String> {
        let mut found = Vec::new();
        if root.join(dir).is_dir() {
            tracked_files(&root.join(dir), &mut found);
        }
        found
            .iter()
            .map(|file| {
                let relative = file.strip_prefix(root).expect("under the root");
                RepoPath::parse(relative.to_str().expect("utf-8 path"))
            })
            .collect()
    }

    fn read_working_tree(
        root: &std::path::Path,
        path: &RepoPath,
    ) -> Result<Option<String>, String> {
        match std::fs::read_to_string(root.join(path.as_str())) {
            Ok(text) => Ok(Some(text)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    fn working_tree_gated(root: &std::path::Path, relative: &str) -> bool {
        is_backend_gated(
            &RepoPath::parse(relative).expect("path"),
            &mut |path| read_working_tree(root, path),
            &mut |dir| working_tree_list(root, dir),
            &mut RouteScans::default(),
        )
    }

    fn working_tree_test_only(root: &std::path::Path, relative: &str) -> bool {
        is_test_only(&RepoPath::parse(relative).expect("path"), &mut |path| {
            read_working_tree(root, path)
        })
    }

    #[test]
    fn every_file_of_the_real_adapter_module_is_proven_gated_or_test_only_and_nothing_else_is() {
        let root = crate::feature_policy::workspace_root();
        let mut files = Vec::new();
        rust_files(&root.join(GATED_DIR), &mut files);
        assert!(files.len() >= 10, "the adapter module has files: {files:?}");
        for file in files {
            let relative = file
                .strip_prefix(&root)
                .expect("under the root")
                .to_str()
                .expect("utf-8 path")
                .to_owned();
            // The support modules are declared test-only inside the gated module, and the
            // test-only proof takes precedence for them; every other file must be proven gated.
            let support = relative.ends_with("/fixtures.rs")
                || relative.ends_with("/scratch.rs")
                || relative.ends_with("/ordering.rs");
            if support {
                assert!(working_tree_test_only(&root, &relative), "{relative}");
            } else {
                assert!(working_tree_gated(&root, &relative), "{relative}");
                assert!(!working_tree_test_only(&root, &relative), "{relative}");
            }
        }
        // The crate root and the module file carry no inner conditional attribute that would hide a
        // sibling from the proof, and no ordinary file is proven by accident.
        for ordinary in [
            "lib.rs",
            "db.rs",
            "kv/mod.rs",
            "kv/lifecycle.rs",
            "kv/owner.rs",
        ] {
            let relative = format!("{STORAGE_SRC}/{ordinary}");
            assert!(!working_tree_gated(&root, &relative), "{relative}");
        }
        for header in ["lib.rs", "kv/mod.rs"] {
            let text = std::fs::read_to_string(root.join(STORAGE_SRC).join(header))
                .expect("source readable");
            let file = syn::parse_file(&text).expect("source parses");
            assert!(
                !file
                    .attrs
                    .iter()
                    .any(|attr| attr.path().is_ident("cfg") || attr.path().is_ident("cfg_attr")),
                "{header} has an inner conditional attribute"
            );
        }
    }

    #[test]
    fn no_path_redirect_or_include_reaches_the_gated_module() {
        use crate::coverage_diff::source_routes::{reaches, scan_workspace, Route};

        let root = crate::feature_policy::workspace_root();
        let workspace = scan_workspace(&mut |path| read_working_tree(&root, path), &mut |dir| {
            working_tree_list(&root, dir)
        })
        .expect("the workspace scans");
        assert!(workspace.files.len() > 100, "{}", workspace.files.len());

        // Every member of the workspace lives under a scanned root.
        let manifest = std::fs::read_to_string(root.join("Cargo.toml")).expect("manifest");
        let members = manifest
            .split("members = [")
            .nth(1)
            .and_then(|rest| rest.split(']').next())
            .expect("members list");
        for member in members
            .split(',')
            .map(|member| member.trim().trim_matches('"'))
        {
            assert!(
                crate::coverage_diff::source_routes::WORKSPACE_ROOTS
                    .iter()
                    .any(|scanned| member == *scanned || member.starts_with(&format!("{scanned}/"))),
                "member {member} is outside the scanned roots"
            );
        }

        // Nothing is unresolved, and the module's file and directory are not named by any route.
        let unresolved: Vec<&Route> = workspace
            .routes
            .iter()
            .filter(|route| matches!(route, Route::Unresolved(_)))
            .collect();
        assert!(unresolved.is_empty(), "{unresolved:?}");
        let module = RepoPath::parse(&format!("{GATED_DIR}/mod.rs")).expect("path");
        assert!(workspace.files.contains(&module));
        assert!(!reaches(&workspace.routes, &module));
        assert!(
            workspace
                .routes
                .iter()
                .any(|route| matches!(route, Route::Resolved(target)
                    if target.as_str() == "crates/grax-cli/src/statement_worker.rs")),
            "the scan sees the existing unrelated redirect"
        );
    }
}
