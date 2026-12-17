//! The exclusion of RocksDB-only source from the A5 changed-line floor, while that backend has no
//! coverage selection of its own. A changed file is excluded only if every one of these holds:
//! it lies under an entry of [`BACKEND_ONLY_TREES`], it is not a Cargo target root, its package's
//! manifest does not name it or the tree, and a syntax proof shows it is compiled only under
//! `feature = "backend-rocksdb"`. The proof fails closed: anything not proven (a missing or
//! ambiguous parent or declaration, a `#[path]` redirect, a declaration inside an inline `mod`, a
//! competing declaration of the same module, a parse or read failure, any other, mixed or negated
//! predicate) leaves the file in production scope. Only the exact predicate and the one feature
//! name count; nothing else can widen it.
//!
//! Another route into a listed tree (a `#[path]`, an `include!`, a Cargo target path) is not
//! inferred here: the listed trees are small and fixed, and the test
//! `no_second_route_names_the_listed_tree` reads the one package that holds them.

use syn::{Attribute, Expr, ExprLit, Lit, Meta};

use super::path_identity::RepoPath;
use super::test_only::{declaration, is_crate_root};

const FEATURE: &str = "backend-rocksdb";

/// The directories that hold RocksDB-only source, each a prefix of repository paths ending in `/`.
/// Every file under an entry must be compiled only when `backend-rocksdb` is selected (or be
/// test-only). A new entry is a reviewed change: list a tree only if nothing in it also compiles
/// without the feature.
pub const BACKEND_ONLY_TREES: [&str; 1] = ["crates/grax-storage/src/kv/rocks_impl/"];

type Read<'a> = &'a mut dyn FnMut(&RepoPath) -> Result<Option<String>, String>;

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

/// Whether `path` is excluded as backend-gated: on [`BACKEND_ONLY_TREES`] and proven gated. `read`
/// returns a file's committed text, `Ok(None)` when absent; any read error means not proven.
pub fn is_backend_gated(path: &RepoPath, read: Read<'_>) -> bool {
    is_gated_under(path, read, &BACKEND_ONLY_TREES)
}

fn is_gated_under(path: &RepoPath, read: Read<'_>, trees: &[&str]) -> bool {
    let Some(tree) = trees.iter().find(|tree| path.as_str().starts_with(**tree)) else {
        return false;
    };
    !is_cargo_root(path) && !manifest_names(path, tree, read) && chain_is_gated(path, read)
}

/// Whether `path` is a Cargo target root that Cargo builds on its own: `src/main.rs`,
/// `src/bin/**`, `build.rs`, and everything under `tests`, `benches` and `examples`.
fn is_cargo_root(path: &RepoPath) -> bool {
    let parts: Vec<&str> = path.as_str().split('/').collect();
    match parts.as_slice() {
        ["crates", _, rest @ ..] => matches!(
            rest,
            ["build.rs"]
                | ["src", "main.rs"]
                | ["src", "bin", ..]
                | ["tests" | "benches" | "examples", ..]
        ),
        _ => true,
    }
}

/// Whether the manifest of `path`'s package mentions the file or the tree (a target path, say). A
/// manifest that cannot be read is not proven; a package without one names nothing.
fn manifest_names(path: &RepoPath, tree: &str, read: Read<'_>) -> bool {
    let mut parts = path.as_str().splitn(3, '/');
    let (Some("crates"), Some(package), Some(inside)) = (parts.next(), parts.next(), parts.next())
    else {
        return true;
    };
    let manifest = format!("crates/{package}/Cargo.toml");
    let Ok(manifest) = RepoPath::parse(&manifest) else {
        return true;
    };
    let text = match read(&manifest) {
        Ok(Some(text)) => text,
        Ok(None) => return false,
        Err(_) => return true,
    };
    let tree_inside = tree
        .strip_prefix(&format!("crates/{package}/"))
        .unwrap_or(tree)
        .trim_end_matches('/');
    text.contains(inside) || text.contains(tree_inside)
}

/// The module chain from `path` up to the crate root, proven to carry the feature alone.
fn chain_is_gated(path: &RepoPath, read: Read<'_>) -> bool {
    let Ok(Some(text)) = read(path) else {
        return false;
    };
    let Ok(mut file) = syn::parse_file(&text) else {
        return false;
    };
    let mut current = path.clone();
    let mut gated = false;
    loop {
        match condition(&file.attrs) {
            Condition::Other => return false,
            Condition::OnlyFeature => gated = true,
            Condition::Unconditional => {}
        }
        let Some(found) = declaration(&current, read) else {
            return gated && is_crate_root(&current);
        };
        match condition(&found.attrs) {
            Condition::Other => return false,
            Condition::OnlyFeature => gated = true,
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

    /// The text of a fixture file whose read fails.
    const UNREADABLE: &str = "<read fails>";

    /// The listed tree of the unit fixtures.
    const TREES: [&str; 1] = ["crates/k/src/"];

    fn gated(tree: &[(&str, &str)], path: &str) -> bool {
        gated_in(tree, path, &TREES)
    }

    fn gated_in(tree: &[(&str, &str)], path: &str, trees: &[&str]) -> bool {
        let files: BTreeMap<String, String> = tree
            .iter()
            .map(|(p, t)| ((*p).to_owned(), (*t).to_owned()))
            .collect();
        is_gated_under(
            &RepoPath::parse(path).expect("path"),
            &mut |p| {
                if p.as_str().ends_with("unreadable.rs")
                    || files.get(p.as_str()).is_some_and(|text| text == UNREADABLE)
                {
                    return Err("read failed".to_owned());
                }
                Ok(files.get(p.as_str()).cloned())
            },
            trees,
        )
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
    fn only_a_listed_file_is_excluded_however_well_its_chain_is_proven() {
        let tree = [
            (LIB, "mod kv;"),
            (KV, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(gated_in(&tree, LEASE, &["crates/k/src/kv/adapter/"]));
        assert!(gated_in(&tree, ADAPTER, &["crates/k/src/kv/adapter/"]));
        assert!(gated_in(
            &tree,
            LEASE,
            &["crates/k/src/kv/adapter/lease.rs"]
        ));
        // Proven by the same chain, but not listed: stays in scope.
        assert!(!gated_in(
            &tree,
            ADAPTER,
            &["crates/k/src/kv/adapter/lease.rs"]
        ));
        assert!(!gated_in(&tree, LEASE, &["crates/other/src/"]));
        assert!(!gated_in(&tree, LEASE, &["crates/k/src/kv/adapt/"]));
        assert!(!gated_in(&tree, LEASE, &["crates/k/SRC/"]));
        assert!(!gated_in(&tree, LEASE, &[]));
        // Listed, but the chain is mixed or unknown.
        let mixed = [
            (LIB, "mod kv;"),
            (
                KV,
                "#[cfg(all(feature = \"backend-rocksdb\", unix))] mod adapter;",
            ),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated_in(&mixed, LEASE, &TREES));
        let ungated = [
            (LIB, "mod kv;"),
            (KV, "mod adapter;"),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated_in(&ungated, LEASE, &TREES));
        // The real constant lists exactly the adapter tree.
        assert_eq!(
            BACKEND_ONLY_TREES,
            ["crates/grax-storage/src/kv/rocks_impl/"]
        );
    }

    #[test]
    fn a_cargo_target_root_stays_in_scope_even_when_the_chain_proves_it_gated() {
        let gate = "#![cfg(feature = \"backend-rocksdb\")]\nfn f() {}";
        let tree = [
            (LIB, "mod bin;\nmod other;"),
            ("crates/k/src/bin.rs", "mod x;"),
            ("crates/k/src/bin/x.rs", gate),
            ("crates/k/src/main.rs", gate),
            ("crates/k/src/other.rs", gate),
            ("crates/k/build.rs", gate),
            ("crates/k/tests/x.rs", gate),
            ("crates/k/benches/x.rs", gate),
            ("crates/k/examples/x.rs", gate),
        ];
        // Control: a module file with the same inner gate is proven.
        let without_main: Vec<(&str, &str)> = tree
            .iter()
            .copied()
            .filter(|(name, _)| !name.ends_with("main.rs"))
            .collect();
        assert!(gated_in(
            &without_main,
            "crates/k/src/other.rs",
            &["crates/k/"]
        ));
        assert!(!gated_in(
            &without_main,
            "crates/k/src/bin/x.rs",
            &["crates/k/"]
        ));
        for root in [
            "crates/k/src/main.rs",
            "crates/k/src/bin/x.rs",
            "crates/k/build.rs",
            "crates/k/tests/x.rs",
            "crates/k/benches/x.rs",
            "crates/k/examples/x.rs",
        ] {
            assert!(!gated_in(&tree, root, &["crates/k/"]), "{root}");
            assert!(!is_gated_under(
                &RepoPath::parse(root).unwrap(),
                &mut |_| Ok(None),
                &["crates/k/"]
            ));
        }
        assert!(is_cargo_root(
            &RepoPath::parse("crates/k/src/bin/deep/x.rs").unwrap()
        ));
        assert!(!is_cargo_root(
            &RepoPath::parse("crates/k/src/binary/x.rs").unwrap()
        ));
        assert!(!is_cargo_root(
            &RepoPath::parse("crates/k/src/kv/tests/x.rs").unwrap()
        ));
    }

    #[test]
    fn a_manifest_that_names_the_file_or_the_tree_keeps_it_in_scope() {
        let tree = |manifest: Option<&'static str>| {
            let mut tree = vec![
                (LIB, "mod kv;"),
                (KV, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
                (ADAPTER, "mod lease;"),
                (LEASE, LEAF),
            ];
            if let Some(text) = manifest {
                tree.push(("crates/k/Cargo.toml", text));
            }
            tree
        };
        let trees = ["crates/k/src/kv/adapter/"];
        assert!(gated_in(&tree(None), LEASE, &trees));
        assert!(gated_in(
            &tree(Some(
                "[package]\nname = \"k\"\n[[test]]\nname = \"t\"\npath = \"tests/t.rs\"\n"
            )),
            LEASE,
            &trees
        ));
        for manifest in [
            "[[test]]\nname = \"t\"\npath = \"src/kv/adapter/lease.rs\"\n",
            "[[bin]]\nname = \"t\"\npath = \"src/kv/adapter/mod.rs\"\n",
            "[lib]\npath = 'src/kv/adapter/other.rs'\n",
            "lib = { path = \"src/kv/adapter/x.rs\" }\n",
        ] {
            assert!(
                !gated_in(&tree(Some(manifest)), LEASE, &trees),
                "{manifest}"
            );
        }
    }

    #[test]
    fn a_manifest_that_cannot_be_read_keeps_the_file_in_scope() {
        let tree = |manifest: Option<&'static str>| {
            let mut tree = vec![
                (LIB, "mod kv;"),
                (KV, "#[cfg(feature = \"backend-rocksdb\")] mod adapter;"),
                (ADAPTER, "mod lease;"),
                (LEASE, LEAF),
            ];
            if let Some(text) = manifest {
                tree.push(("crates/k/Cargo.toml", text));
            }
            tree
        };
        let trees = ["crates/k/src/kv/adapter/"];
        // Control: an absent manifest and a readable one that names nothing prove the file.
        assert!(gated_in(&tree(None), LEASE, &trees));
        assert!(gated_in(
            &tree(Some("[package]\nname = \"k\"\n")),
            LEASE,
            &trees
        ));
        // A manifest that exists but cannot be read may name the file: not proven.
        assert!(!gated_in(&tree(Some(UNREADABLE)), LEASE, &trees));
        assert!(!gated_in(&tree(Some(UNREADABLE)), ADAPTER, &trees));
    }

    #[test]
    fn a_macro_in_a_parent_file_keeps_the_declared_file_in_scope() {
        let gate = "#[cfg(feature = \"backend-rocksdb\")]";
        let off = "#[cfg(not(feature = \"backend-rocksdb\"))]";
        let proven = |kv: &str| {
            let tree = [
                (LIB, "mod kv;"),
                (KV, kv),
                (ADAPTER, "mod lease;"),
                (LEASE, LEAF),
            ];
            (gated(&tree, ADAPTER), gated(&tree, LEASE))
        };
        assert_eq!(proven(&format!("{gate} mod adapter;")), (true, true));
        // `compile_error!` declares nothing.
        assert_eq!(
            proven(&format!("compile_error!(\"no\");\n{gate} mod adapter;")),
            (true, true)
        );
        // A macro may declare the module a second way under the opposite gate.
        for call in [
            format!(
                "macro_rules! m {{ ($n:ident) => {{ mod $n; }} }}\n{gate} mod adapter;\n{off} m!(adapter);"
            ),
            format!("{gate} mod adapter;\nm!(adapter);"),
            format!("{gate} mod adapter;\nother::m! {{ adapter }}"),
            format!("{gate} mod adapter;\nmacro_rules! m {{ () => {{}} }}"),
        ] {
            assert_eq!(proven(&call), (false, false), "{call}");
        }
        // A macro in the crate root breaks the chain above `kv` the same way.
        let root_macro = [
            (LIB, "m!(kv);"),
            (KV, &format!("{gate} mod adapter;")),
            (ADAPTER, "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated(&root_macro, LEASE));
    }

    #[test]
    fn the_declaration_must_match_the_committed_spelling_and_have_no_competitor() {
        let gated_with = |kv: &str| {
            let tree = [
                (LIB, "mod kv;"),
                (KV, kv),
                (ADAPTER, "mod lease;"),
                (LEASE, LEAF),
            ];
            (gated(&tree, ADAPTER), gated(&tree, LEASE))
        };
        let gate = "#[cfg(feature = \"backend-rocksdb\")]";
        let off = "#[cfg(not(feature = \"backend-rocksdb\"))]";
        assert_eq!(gated_with(&format!("{gate} mod adapter;")), (true, true));
        // A lone differently cased declaration is not proof.
        for spelled in ["Adapter", "ADAPTER", "adaptER"] {
            assert_eq!(
                gated_with(&format!("{gate} mod {spelled};")),
                (false, false),
                "{spelled}"
            );
        }
        // A competitor in any spelling, inline or not, under any cfg.
        for competitor in [
            "mod adapter { mod lease; }",
            "mod Adapter { mod lease; }",
            "mod ADAPTER;",
            "mod Adapter;",
            "pub mod aDapter { }",
        ] {
            assert_eq!(
                gated_with(&format!("{gate} mod adapter;\n{off} {competitor}")),
                (false, false),
                "{competitor}"
            );
        }
        // A differently named module is not a competitor.
        assert_eq!(
            gated_with(&format!(
                "{gate} mod adapter;\nmod Adaptor {{ }}\nmod adapters;"
            )),
            (true, true)
        );
        // The file-style module.
        let file_style = [
            (LIB, "mod kv;"),
            (KV, &format!("{gate} mod Adapter;")),
            ("crates/k/src/kv/adapter.rs", "mod lease;"),
            (LEASE, LEAF),
        ];
        assert!(!gated(&file_style, "crates/k/src/kv/adapter.rs"));
        assert!(!gated(&file_style, LEASE));
    }

    const STORAGE_SRC: &str = "crates/grax-storage/src";
    const GATED_DIR: &str = "crates/grax-storage/src/kv/rocks_impl";

    /// What a walk of a directory tree met.
    #[derive(Default)]
    struct Walk {
        files: Vec<std::path::PathBuf>,
        links: Vec<std::path::PathBuf>,
        unreadable: Vec<std::path::PathBuf>,
    }

    /// Every file under `dir` except below the `skip` directories, every symlink met (reported,
    /// never followed, so a link loop cannot hang the walk) and every directory that cannot be
    /// read (never silently skipped).
    fn walk_package(dir: &std::path::Path, skip: &[std::path::PathBuf], walk: &mut Walk) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            walk.unreadable.push(dir.to_owned());
            return;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                walk.unreadable.push(dir.to_owned());
                continue;
            };
            let path = entry.path();
            let Ok(kind) = entry.file_type() else {
                walk.unreadable.push(path);
                continue;
            };
            if kind.is_symlink() {
                walk.links.push(path);
            } else if kind.is_dir() {
                if !skip.contains(&path) {
                    walk_package(&path, skip, walk);
                }
            } else {
                walk.files.push(path);
            }
        }
    }

    fn rust_files(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        let mut walk = Walk::default();
        walk_package(dir, &[], &mut walk);
        assert!(walk.unreadable.is_empty(), "{:?}", walk.unreadable);
        found.extend(
            walk.files
                .into_iter()
                .filter(|path| path.extension().is_some_and(|extension| extension == "rs")),
        );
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
        is_backend_gated(&RepoPath::parse(relative).expect("path"), &mut |path| {
            read_working_tree(root, path)
        })
    }

    fn working_tree_chain_gated(root: &std::path::Path, relative: &str) -> bool {
        chain_is_gated(&RepoPath::parse(relative).expect("path"), &mut |path| {
            read_working_tree(root, path)
        })
    }

    fn working_tree_test_only(root: &std::path::Path, relative: &str) -> bool {
        is_test_only(&RepoPath::parse(relative).expect("path"), &mut |path| {
            read_working_tree(root, path)
        })
    }

    #[test]
    fn every_file_of_the_real_adapter_module_is_proven_gated_or_test_only_and_nothing_else_is() {
        let root = crate::feature_policy::workspace_root();
        assert!(BACKEND_ONLY_TREES.contains(&format!("{GATED_DIR}/").as_str()));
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
                || relative.ends_with("/ordering.rs")
                || relative.ends_with("/seam_scans.rs");
            if support {
                assert!(working_tree_test_only(&root, &relative), "{relative}");
            } else {
                assert!(working_tree_gated(&root, &relative), "{relative}");
                assert!(!working_tree_test_only(&root, &relative), "{relative}");
            }
        }
        // Nothing outside the listed tree is proven by accident: the neutral files compile
        // without the feature, and the chain proof alone says so.
        for ordinary in [
            "lib.rs",
            "db.rs",
            "kv/mod.rs",
            "kv/lifecycle.rs",
            "kv/owner.rs",
            "kv/batch.rs",
            "kv/write.rs",
            "kv/backend_map.rs",
        ] {
            let relative = format!("{STORAGE_SRC}/{ordinary}");
            assert!(!working_tree_gated(&root, &relative), "{relative}");
            assert!(!working_tree_chain_gated(&root, &relative), "{relative}");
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

    /// The directory name of the package whose tree is listed.
    const PACKAGE: &str = "grax-storage";

    /// The text after the `=` of every place `key` is a key of the manifest `line`: a whole
    /// word, bare or quoted, wherever it sits (a dotted key, an inline table or an array element).
    fn key_rests<'a>(line: &'a str, key: &str) -> Vec<&'a str> {
        line.match_indices(key)
            .filter_map(|(at, _)| {
                let before = line[..at].chars().next_back();
                let after = line[at + key.len()..]
                    .trim_start_matches(['"', '\''])
                    .trim_start();
                let rest = after.strip_prefix('=')?;
                before
                    .is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == '-'))
                    .then_some(rest.trim_start())
            })
            .collect()
    }

    fn names_key(line: &str, key: &str) -> bool {
        !key_rests(line, key).is_empty()
    }

    /// The quoted string values of `key` on the manifest `line`.
    fn key_values<'a>(line: &'a str, key: &str) -> Vec<&'a str> {
        key_rests(line, key)
            .into_iter()
            .filter_map(|rest| {
                let quote = rest.chars().next().filter(|c| matches!(c, '"' | '\''))?;
                rest[1..].split(quote).next()
            })
            .collect()
    }

    /// Whether the dependency path `value`, resolved lexically against the package directory
    /// (`crates/<package>`), lands strictly inside the package. The package root itself (the
    /// self-reference) and any path that leaves the package do not, however it is spelled.
    fn enters_package(value: &str, package: &str) -> bool {
        let parts = value.split('/');
        if value.starts_with('/') {
            let named: Vec<&str> = parts.filter(|p| !matches!(*p, "" | "." | "..")).collect();
            return named
                .iter()
                .position(|part| *part == package)
                .is_some_and(|at| at + 1 < named.len());
        }
        let (mut above, mut stack) = (0, vec!["crates", package]);
        for part in parts {
            match part {
                "" | "." => {}
                ".." => {
                    if stack.pop().is_none() {
                        above += 1;
                    }
                }
                other => stack.push(other),
            }
        }
        above == 0 && stack.len() > 2 && stack[..2] == ["crates", package]
    }

    /// Which manifest of the package a file is.
    #[derive(Clone, Copy, PartialEq)]
    enum Manifest {
        /// The package manifest.
        Package,
        /// The manifest of the package's own `fuzz` workspace: its targets stay inside it.
        Fuzz,
    }

    /// The normalised name of a table header line (whitespace, quotes and a trailing comment
    /// dropped), or `None` for any other line.
    fn table_header(line: &str) -> Option<String> {
        let compact: String = line
            .split('#')
            .next()
            .unwrap_or("")
            .chars()
            .filter(|c| !c.is_whitespace() && *c != '"' && *c != '\'')
            .collect();
        (compact.starts_with('[') && compact.ends_with(']')).then_some(compact)
    }

    /// The lines of a package manifest that could point a Cargo target, build script or
    /// dependency at a file of a listed tree: a `path` or `build` key anywhere outside a
    /// dependencies table, a dependency `path` that lands inside the package (not its root), and
    /// any line naming the tree. In the `fuzz` manifest only a key that climbs out of it, or is
    /// absolute, counts, and its dependency paths are not read.
    fn manifest_routes(name: &str, text: &str, manifest: Manifest) -> Vec<String> {
        let mut found = Vec::new();
        let mut dependencies = false;
        for line in text.lines().map(str::trim) {
            if line.to_lowercase().contains("rocks_impl") {
                found.push(format!("{name}: {line}"));
                continue;
            }
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some(header) = table_header(line) {
                dependencies = header.contains("dependencies");
                continue;
            }
            if dependencies {
                if manifest == Manifest::Package
                    && key_values(line, "path")
                        .into_iter()
                        .any(|value| enters_package(value, PACKAGE))
                {
                    found.push(format!("{name}: {line}"));
                }
                continue;
            }
            let climbs = line.contains("..") || line.contains("\"/") || line.contains("'/");
            if (names_key(line, "path") || names_key(line, "build"))
                && (manifest == Manifest::Package || climbs)
            {
                found.push(format!("{name}: {line}"));
            }
        }
        found
    }

    /// The lines of the workspace manifest that point a dependency or a member into a
    /// subdirectory of the package. The `exclude` list is not a member or dependency.
    fn workspace_routes(name: &str, text: &str) -> Vec<String> {
        let into = |text: &str| {
            let inside = format!("{PACKAGE}/");
            text.match_indices(&inside).any(|(at, _)| {
                !text[at + inside.len()..].starts_with(['"', '\''])
                    && !text[at + inside.len()..].is_empty()
            })
        };
        let mut found = Vec::new();
        let mut members = false;
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if names_key(line, "members") || names_key(line, "default-members") {
                members = true;
            }
            let mut hit = members && into(line);
            hit |= key_values(line, "path").into_iter().any(into);
            if hit {
                found.push(format!("{name}: {line}"));
            }
            if members && line.contains(']') {
                members = false;
            }
        }
        found
    }

    /// Whether `text` holds the word `word` (not part of a longer identifier).
    fn has_word(text: &str, word: &str) -> bool {
        let ident = |c: char| c.is_alphanumeric() || c == '_';
        text.match_indices(word).any(|(at, _)| {
            !text[..at].chars().next_back().is_some_and(ident)
                && !text[at + word.len()..].chars().next().is_some_and(ident)
        })
    }

    /// The identifier text without a raw-identifier prefix.
    fn plain(ident: &proc_macro2::Ident) -> String {
        ident.to_string().trim_start_matches("r#").to_owned()
    }

    /// Whether `stream` holds the identifier `path` at any depth.
    fn names_path(stream: proc_macro2::TokenStream) -> bool {
        stream.into_iter().any(|tree| match tree {
            proc_macro2::TokenTree::Ident(ident) => plain(&ident) == "path",
            proc_macro2::TokenTree::Group(group) => names_path(group.stream()),
            _ => false,
        })
    }

    /// The one macro allowed a `tt` fragment, keyed to its file, its name and the exact
    /// token-normalised text of its matcher and body (see [`normalised`]). It is exempt only
    /// because it takes a type's generic arguments and writes no `#` and no attribute-like
    /// bracket group in its body, so it can never assemble an attribute. Changing any field is a
    /// reviewed change.
    struct TtExemption {
        file: &'static str,
        name: &'static str,
        matcher: &'static str,
        body: &'static str,
    }

    const TT_EXEMPTION: TtExemption = TtExemption {
        file: "crates/grax-storage/src/kv/backend_map.rs",
        name: "alias_is",
        matcher: "$ alias : ident $ ( < $ ( $ arg : tt ) , * > ) ? = $ ty : ty",
        body: "{ fn same < A : Is < B > , B > ( ) { } same : : < $ alias $ ( < $ ( $ arg ) , * > ) ? , $ ty > ( ) ; binding ( stringify ! ( $ alias ) , [ stringify ! ( $ ty ) ] ) }",
    };

    /// The tokens of `stream` as text, each token on its own and groups bracketed, so that
    /// whitespace, comments and spacing flags do not matter.
    fn normalised(stream: proc_macro2::TokenStream) -> String {
        use proc_macro2::{Delimiter, TokenTree};
        fn push(stream: proc_macro2::TokenStream, parts: &mut Vec<String>) {
            for tree in stream {
                match tree {
                    TokenTree::Ident(ident) => parts.push(ident.to_string()),
                    TokenTree::Punct(punct) => parts.push(punct.as_char().to_string()),
                    TokenTree::Literal(literal) => parts.push(literal.to_string()),
                    TokenTree::Group(group) => {
                        let (open, close) = match group.delimiter() {
                            Delimiter::Parenthesis => ("(", ")"),
                            Delimiter::Brace => ("{", "}"),
                            Delimiter::Bracket => ("[", "]"),
                            Delimiter::None => ("", ""),
                        };
                        parts.push(open.to_owned());
                        push(group.stream(), parts);
                        parts.push(close.to_owned());
                    }
                }
            }
        }
        let mut parts = Vec::new();
        push(stream, &mut parts);
        parts.retain(|part| !part.is_empty());
        parts.join(" ")
    }

    /// Whether `stream` writes no `#` and no bracket group opening with `path` or `$`, at any
    /// depth: it can assemble no attribute.
    fn writes_no_attribute(stream: proc_macro2::TokenStream) -> bool {
        use proc_macro2::{Delimiter, TokenTree};
        for tree in stream {
            match tree {
                TokenTree::Punct(punct) if punct.as_char() == '#' => return false,
                TokenTree::Group(group) => {
                    if group.delimiter() == Delimiter::Bracket {
                        match group.stream().into_iter().next() {
                            Some(TokenTree::Ident(first)) if plain(&first) == "path" => {
                                return false;
                            }
                            Some(TokenTree::Punct(first)) if first.as_char() == '$' => {
                                return false;
                            }
                            _ => {}
                        }
                    }
                    if !writes_no_attribute(group.stream()) {
                        return false;
                    }
                }
                _ => {}
            }
        }
        true
    }

    /// Whether the `macro_rules!` definition `name` with body `definition`, in the file `file`,
    /// is exactly the exempt one: a single rule `(matcher) => { body }` (and an optional `;`)
    /// whose matcher and body are the stored text, the body writing no attribute.
    fn is_exempt(file: &str, name: &proc_macro2::Ident, definition: &proc_macro2::Group) -> bool {
        is_exempt_with(&TT_EXEMPTION, file, name, definition)
    }

    fn is_exempt_with(
        exemption: &TtExemption,
        file: &str,
        name: &proc_macro2::Ident,
        definition: &proc_macro2::Group,
    ) -> bool {
        use proc_macro2::{Delimiter, TokenTree};
        let parts: Vec<TokenTree> = definition.stream().into_iter().collect();
        let [TokenTree::Group(matcher), TokenTree::Punct(eq), TokenTree::Punct(arrow), TokenTree::Group(body), rest @ ..] =
            parts.as_slice()
        else {
            return false;
        };
        let trailing_ok = match rest {
            [] => true,
            [TokenTree::Punct(semicolon)] => semicolon.as_char() == ';',
            _ => false,
        };
        file == exemption.file
            && plain(name) == exemption.name
            && trailing_ok
            && matcher.delimiter() == Delimiter::Parenthesis
            && eq.as_char() == '='
            && arrow.as_char() == '>'
            && body.delimiter() == Delimiter::Brace
            && normalised(matcher.stream()) == exemption.matcher
            && normalised(body.stream()) == exemption.body
            && writes_no_attribute(body.stream())
    }

    /// What one file's token scan collects.
    struct Scan<'a> {
        name: &'a str,
        found: Vec<String>,
        /// The exempt definition has been met; a second one is scanned like any other.
        exempt_used: bool,
    }

    /// The token-level routes in `stream`: every `include` identifier, an attribute that is
    /// `path` or a `cfg_attr` naming `path`, a `$` inside an attribute, a metavariable used as a
    /// macro name, a `#` that does not open an attribute, a bracket group opening `path =`, and
    /// every `$name:tt` fragment except in the exempt definition. Strings, chars and comments
    /// are not tokens of these kinds, so they never match.
    fn scan_tokens(
        stream: proc_macro2::TokenStream,
        in_attribute: bool,
        allow_tt: bool,
        scan: &mut Scan<'_>,
    ) {
        use proc_macro2::{Delimiter, Spacing, TokenTree};
        let name = scan.name;
        let tokens: Vec<TokenTree> = stream.into_iter().collect();
        let punct = |at: Option<usize>, wanted: char| {
            at.and_then(|at| tokens.get(at))
                .is_some_and(|tree| matches!(tree, TokenTree::Punct(p) if p.as_char() == wanted))
        };
        let mut exempt_group = None;
        for (at, tree) in tokens.iter().enumerate() {
            match tree {
                TokenTree::Ident(ident) if plain(ident) == "include" => {
                    scan.found.push(format!("{name}: an include identifier"));
                }
                TokenTree::Ident(ident) if plain(ident) == "macro_rules" => {
                    let definition = (
                        punct(Some(at + 1), '!'),
                        tokens.get(at + 2),
                        tokens.get(at + 3),
                    );
                    if let (
                        true,
                        Some(TokenTree::Ident(macro_name)),
                        Some(TokenTree::Group(group)),
                    ) = definition
                    {
                        if !scan.exempt_used && is_exempt(name, macro_name, group) {
                            scan.exempt_used = true;
                            exempt_group = Some(at + 3);
                        }
                    }
                }
                TokenTree::Punct(dollar) if dollar.as_char() == '$' => {
                    if in_attribute {
                        scan.found
                            .push(format!("{name}: a metavariable in an attribute"));
                    }
                    let call = matches!(tokens.get(at + 2), Some(TokenTree::Punct(bang))
                        if bang.as_char() == '!' && bang.spacing() == Spacing::Alone);
                    if call && matches!(tokens.get(at + 1), Some(TokenTree::Ident(_))) {
                        scan.found
                            .push(format!("{name}: a metavariable as a macro name"));
                    }
                    let fragment = matches!(tokens.get(at + 1), Some(TokenTree::Ident(_)))
                        && punct(Some(at + 2), ':')
                        && matches!(tokens.get(at + 3), Some(TokenTree::Ident(kind))
                            if plain(kind) == "tt");
                    if fragment && !allow_tt {
                        scan.found
                            .push(format!("{name}: a tt fragment in a macro matcher"));
                    }
                }
                TokenTree::Punct(hash) if hash.as_char() == '#' => {
                    let bracket = |at: usize| {
                        matches!(tokens.get(at), Some(TokenTree::Group(group))
                            if group.delimiter() == Delimiter::Bracket)
                    };
                    if !(bracket(at + 1) || (punct(Some(at + 1), '!') && bracket(at + 2))) {
                        scan.found.push(format!("{name}: a detached #"));
                    }
                }
                TokenTree::Group(group) => {
                    if group.delimiter() == Delimiter::Bracket {
                        let mut inside = group.stream().into_iter();
                        let opens_path = matches!(inside.next(), Some(TokenTree::Ident(first))
                            if plain(&first) == "path");
                        if opens_path
                            && matches!(inside.next(), Some(TokenTree::Punct(eq)) if eq.as_char() == '=')
                        {
                            scan.found
                                .push(format!("{name}: a bracket group opening with path ="));
                        }
                    }
                    let attribute = group.delimiter() == Delimiter::Bracket
                        && (punct(at.checked_sub(1), '#')
                            || (punct(at.checked_sub(1), '!') && punct(at.checked_sub(2), '#')));
                    if attribute {
                        let mut inside = group.stream().into_iter();
                        if let Some(TokenTree::Ident(first)) = inside.next() {
                            match plain(&first).as_str() {
                                "path" => scan.found.push(format!("{name}: a path attribute")),
                                "cfg_attr" if names_path(group.stream()) => {
                                    scan.found.push(format!("{name}: a cfg_attr naming path"));
                                }
                                _ => {}
                            }
                        }
                    }
                    scan_tokens(
                        group.stream(),
                        in_attribute || attribute,
                        allow_tt || exempt_group == Some(at),
                        scan,
                    );
                }
                _ => {}
            }
        }
    }

    /// The routes the whitespace-stripped text scan cannot see, from the lexed tokens of a
    /// source file; a file that does not lex is itself a finding.
    fn lexed_routes(name: &str, text: &str) -> Vec<String> {
        let Ok(tokens) = text.parse::<proc_macro2::TokenStream>() else {
            return vec![format!("{name}: cannot be lexed")];
        };
        let mut scan = Scan {
            name,
            found: Vec::new(),
            exempt_used: false,
        };
        scan_tokens(tokens, false, false, &mut scan);
        scan.found
    }

    /// The constructs of one package file that could compile a file of a listed tree a second
    /// way, as plain text: a path attribute, an include, an include of source text or bytes that
    /// names a listed tree, a module in a build script, `compile_error` named any way but
    /// invoked (it could be shadowed), the lexed routes above, and the manifest forms above.
    fn second_route_constructs(name: &str, text: &str, manifest: Manifest) -> Vec<String> {
        if name.ends_with("Cargo.toml") {
            return manifest_routes(name, text, manifest);
        }
        let mut found = Vec::new();
        if (name == "build.rs" || name.ends_with("/build.rs")) && has_word(text, "mod") {
            found.push(format!("{name}: a module in a build script"));
        }
        let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
        for needle in [
            "#[path",
            "#![path",
            "include!",
            "std::include",
            "core::include",
        ] {
            if compact.contains(needle) {
                found.push(format!("{name}: {needle}"));
            }
        }
        found.extend(lexed_routes(name, text));
        let shadowed = compact
            .match_indices("compile_error")
            .any(|(at, word)| !compact[at + word.len()..].starts_with('!'));
        if shadowed || compact.contains("macro_rules!compile_error") {
            found.push(format!("{name}: compile_error is not only invoked"));
        }
        for (at, _) in compact.match_indices("cfg_attr(") {
            let window: String = compact[at..].chars().take(300).collect();
            let names_path = window.match_indices("path").any(|(index, _)| {
                window[..index].ends_with([',', '(']) && window[index + 4..].starts_with(['=', '('])
            });
            if names_path {
                found.push(format!("{name}: cfg_attr naming a path"));
            }
        }
        for macro_name in ["include_str!(", "include_bytes!("] {
            for (at, _) in compact.match_indices(macro_name) {
                let argument: String = compact[at..].chars().take_while(|c| *c != ')').collect();
                if argument.to_lowercase().contains("rocks_impl") {
                    found.push(format!("{name}: {argument}"));
                }
            }
        }
        found
    }

    /// Every symlink, unreadable directory or file, nested manifest and second-route construct
    /// under the whole `package` directory (only its `target` and `fuzz/target` aside), with the
    /// number of files read.
    fn package_route_findings(
        root: &std::path::Path,
        package: &std::path::Path,
    ) -> (usize, Vec<String>) {
        let mut walk = Walk::default();
        let skip = [package.join("target"), package.join("fuzz/target")];
        walk_package(package, &skip, &mut walk);
        let relative = |path: &std::path::Path| {
            path.strip_prefix(root)
                .expect("under the root")
                .display()
                .to_string()
        };
        let mut found: Vec<String> = walk
            .links
            .iter()
            .map(|link| format!("{}: a symlink", relative(link)))
            .chain(
                walk.unreadable
                    .iter()
                    .map(|path| format!("{}: cannot be read", relative(path))),
            )
            .collect();
        let mut read = 0;
        for file in walk.files {
            let manifest = file.file_name().is_some_and(|name| name == "Cargo.toml");
            let source = file.extension().is_some_and(|extension| extension == "rs");
            if !(manifest || source) {
                continue;
            }
            let name = relative(&file);
            let kind = if file.parent() == Some(package) {
                Manifest::Package
            } else if file == package.join("fuzz/Cargo.toml") {
                Manifest::Fuzz
            } else if manifest {
                found.push(format!("{name}: a nested manifest"));
                continue;
            } else {
                Manifest::Package
            };
            let Ok(text) = std::fs::read_to_string(&file) else {
                found.push(format!("{name}: cannot be read"));
                continue;
            };
            read += 1;
            found.extend(second_route_constructs(&name, &text, kind));
        }
        (read, found)
    }

    #[test]
    fn the_second_route_scan_flags_what_it_is_meant_to_flag() {
        for bad in [
            "#[path = \"kv/rocks_impl/x.rs\"] mod x;",
            "#!  [ path = \"x.rs\" ]",
            "#[\n    path\n    = \"x.rs\"\n] mod x;",
            "#[cfg_attr(unix, path = \"x.rs\")] mod x;",
            "include!(\"x.rs\");",
            "include ! ( concat!(\"a\", \"b\") );",
            "use std::include as inc;",
            "const S: &str = include_str!(\"kv/rocks_impl/mod.rs\");",
            "const B: &[u8] = include_bytes!(\"kv/Rocks_Impl/mod.rs\");",
        ] {
            assert!(
                !second_route_constructs("x.rs", bad, Manifest::Package).is_empty(),
                "{bad}"
            );
        }
        for fine in [
            "const S: &str = include_str!(\"../batch.rs\");",
            "#[cfg_attr(unix, allow(dead_code))] fn f() {}",
            "mod rocks_impl;",
            "mod model { }",
        ] {
            assert!(
                second_route_constructs("x.rs", fine, Manifest::Package).is_empty(),
                "{fine}"
            );
        }
        // A build script declares no module, inline or out of line, wherever the file sits.
        for bad in [
            "mod src { }",
            "mod x;",
            "pub(crate) mod x{}",
            "fn main() {}\n#[cfg(all())]\nmod\tx;",
        ] {
            for name in ["build.rs", "crates/k/build.rs"] {
                assert!(
                    !second_route_constructs(name, bad, Manifest::Package).is_empty(),
                    "{name}: {bad}"
                );
            }
        }
        for fine in [
            "fn main() { println!(\"cargo:rerun-if-changed=build.rs\"); }",
            "fn modify() {}",
        ] {
            assert!(
                second_route_constructs("build.rs", fine, Manifest::Package).is_empty(),
                "{fine}"
            );
        }
        for bad in [
            "[lib]\npath = \"src/x.rs\"\n",
            "[[test]]\nname = \"t\"\npath = \"x.rs\"\n",
            "[package]\nbuild = \"b.rs\"\n",
            "lib.path = \"x.rs\"\n",
            "[[bench]]\n'path' = \"x.rs\"\n",
            "[features]\nx = [\"rocks_impl\"]\n",
            // Header spellings the exact comparison missed.
            "[ lib ]\npath = \"x.rs\"\n",
            "[lib] # the library\npath = \"x.rs\"\n",
            "[[ bin ]]\nname = \"x\"\npath = \"x.rs\"\n",
            "[ \"lib\" ]\npath = \"x.rs\"\n",
            "[package]\nbuild=\"b.rs\"\n",
            // Inline tables and array elements, in the root table or any other.
            "bin = [{ name = \"x\", path = \"tools/x.rs\" }]\n",
            "bin = [\n    { name = \"x\", path = \"tools/x.rs\" },\n]\n",
            "[features]\ntest = [{ \"path\" = \"x.rs\" }]\n",
            "lib = { name = \"x\", path = \"x.rs\" }\n",
        ] {
            assert!(
                !second_route_constructs("Cargo.toml", bad, Manifest::Package).is_empty(),
                "{bad}"
            );
        }
        for fine in [
            "[package]\nname = \"k\"\n[dependencies]\na = { path = \"../a\" }\n[[bench]]\nname = \"b\"\nharness = false\n",
            "[ dev-dependencies ] # tests\na = { path = \"../a\" }\nb.path = \"../b\"\n",
            "[target.'cfg(windows)'.dependencies]\na = { path = \"../a\" }\n",
            "[dependencies.a]\npath = \"../a\"\n",
            "[build-dependencies]\na = { path = \"../a\" }\n",
            "[package]\ndescription = \"a path or a build\"\nrust-version.workspace = true\npathological = 1\n# path = \"x\"\n",
        ] {
            assert!(
                second_route_constructs("Cargo.toml", fine, Manifest::Package).is_empty(),
                "{fine}"
            );
        }
        // A dependency of the package manifest that lands inside the package is a route to
        // that directory; its own root, and anything outside the package, are not.
        for bad in [
            "[dependencies]\nk = { path = \"src\" }\n",
            "[dev-dependencies]\nk = { path = \"./src/kv\" }\n",
            "[dependencies.k]\npath = \"src/kv/rocks_impl\"\n",
            "[build-dependencies]\nk = { version = \"1\", path = \"../grax-storage/src\" }\n",
            "[target.'cfg(unix)'.dependencies]\nk.path = \"fuzz\"\n",
            "[dependencies]\nk = { path = \"../../crates/grax-storage/src\" }\n",
            "[dependencies]\nk = { path = \"../../crates/./grax-storage/fuzz/../src/kv\" }\n",
            "[dependencies]\nk = { path = \"src/../src/kv\" }\n",
        ] {
            assert!(
                !second_route_constructs("Cargo.toml", bad, Manifest::Package).is_empty(),
                "{bad}"
            );
        }
        for fine in [
            "[dev-dependencies]\nk = { path = \".\", default-features = false }\n",
            "[dependencies]\nk = { path = \"./\" }\nj = { path = \"..\" }\n",
            "[dependencies]\nk = { path = \"../grax-testkit\" }\n",
            "[dependencies]\nk = { path = \"../../grax-storage\" }\n",
            "[dependencies]\nk = { path = \"../other/grax-storage/src\" }\n",
            "[dependencies]\nk = { path = \"/elsewhere/x\" }\n",
            "[dependencies]\nk = { path = \"../../crates/grax-storage\" }\n",
            "[dependencies]\nk = { path = \"../../crates/grax-core/src\" }\n",
            "[dependencies]\nk = { path = \"src/..\" }\n",
            "[dependencies]\nk = { path = \"../../../crates/grax-storage/src\" }\n",
            "[dependencies]\nk = { path = \"../../../Grax/grax/crates/grax-storage/src\" }\n",
        ] {
            assert!(
                second_route_constructs("Cargo.toml", fine, Manifest::Package).is_empty(),
                "{fine}"
            );
        }
        // `compile_error` may only be invoked; naming it any other way could shadow it.
        for bad in [
            "macro_rules! compile_error { ($($t:tt)*) => {}; }",
            "macro_rules!compile_error{()=>{}}",
            "use other::compile_error;",
            "use ::core::compile_error as fail;",
            "pub use x::{compile_error};",
            "let compile_error = 1;",
        ] {
            assert!(
                !second_route_constructs("x.rs", bad, Manifest::Package).is_empty(),
                "{bad}"
            );
        }
        for fine in [
            "compile_error!(\"no\");",
            "compile_error ! (\n    \"no\"\n);",
        ] {
            assert!(
                second_route_constructs("x.rs", fine, Manifest::Package).is_empty(),
                "{fine}"
            );
        }
        // The workspace manifest: a path or a member into a subdirectory of the package.
        for bad in [
            "[workspace.dependencies]\nk = { path = \"crates/grax-storage/src\" }\n",
            "[workspace.dependencies]\nk = { path = \"./crates/grax-storage/fuzz\" }\n",
            "[workspace]\nmembers = [\"crates/*\", \"crates/grax-storage/fuzz\"]\n",
            "[workspace]\nmembers = [\n    \"crates/*\",\n    \"crates/grax-storage/*\",\n]\n",
            "[workspace]\ndefault-members = [\"crates/grax-storage/src\"]\n",
        ] {
            assert!(!workspace_routes("Cargo.toml", bad).is_empty(), "{bad}");
        }
        for fine in [
            "[workspace]\nmembers = [\"crates/*\", \"xtask\"]\nexclude = [\"crates/grax-storage/fuzz\"]\n",
            "[workspace]\nexclude = [\n    \"crates/grax-storage/fuzz\",\n]\nmembers = [\"crates/*\"]\n",
            "[workspace.dependencies]\nk = { path = \"crates/grax-storage\" }\nj = { path = \"crates/grax-storage/\" }\nm = { path = \"crates/grax-core\" }\n",
        ] {
            assert!(workspace_routes("Cargo.toml", fine).is_empty(), "{fine}");
        }
        // A nested manifest keeps its own targets inside itself; only a way out counts.
        let nested = "[dependencies]\ng = { path = \"..\" }\n[[bin]]\nname = \"o\"\npath = \"fuzz_targets/o.rs\"\n";
        assert!(second_route_constructs("fuzz/Cargo.toml", nested, Manifest::Fuzz).is_empty());
        assert!(!second_route_constructs("fuzz/Cargo.toml", nested, Manifest::Package).is_empty());
        for bad in [
            "[[bin]]\npath = \"../src/kv/mod.rs\"\n",
            "[[bin]]\npath = \"/abs/x.rs\"\n",
            "[[bin]]\npath = \"../src/kv/rocks_impl/x.rs\"\n",
            "[package]\nbuild = \"../build.rs\"\n",
        ] {
            assert!(
                !second_route_constructs("fuzz/Cargo.toml", bad, Manifest::Fuzz).is_empty(),
                "{bad}"
            );
        }
    }

    #[test]
    fn the_lexed_scan_flags_macro_routes_and_ignores_comments_and_strings() {
        for (rule, bad) in [
            (
                "include identifier",
                "use std::{include as inc};\nfn f() { inc!(\"kv/rocks_impl/lease.rs\"); }",
            ),
            (
                "include identifier",
                "use core::prelude::v1::include as inc;",
            ),
            (
                "include identifier",
                "macro_rules! m { ($i:ident) => { $i!(\"kv/rocks_impl/lease.rs\"); } } m!(include);",
            ),
            ("include identifier", "fn f() { r#include!(\"x.rs\"); }"),
            ("include identifier", "fn f() { let include = 1; }"),
            ("path attribute", "#[r#path = \"x.rs\"] mod x;"),
            ("path attribute", "#![path = \"x.rs\"]"),
            ("path attribute", "#[ path ( \"x\" ) ] mod x;"),
            (
                "cfg_attr naming path",
                "#[cfg_attr(unix, r#path = \"x.rs\")] mod x;",
            ),
            (
                "cfg_attr naming path",
                "#[cfg_attr(all(unix, not(test)), path = \"x.rs\")] mod x;",
            ),
            (
                "metavariable in an attribute",
                "macro_rules! m { ($a:meta) => { #[$a] mod x; } }\nm!(path = \"kv/rocks_impl/lease.rs\");",
            ),
            (
                "metavariable in an attribute",
                "#[cfg_attr($c, $m)] mod x;",
            ),
            (
                "metavariable in an attribute",
                "macro_rules! m { ($a:meta) => { #![$a] } }",
            ),
            (
                "metavariable as a macro name",
                "macro_rules! m { ($i:ident) => { $i!(\"x\"); } }\nm!(other);",
            ),
            (
                "metavariable as a macro name",
                "macro_rules! m { ($i:ident) => { $i ! { } } }",
            ),
            (
                "detached #",
                "macro_rules! attr_on { ($a:tt $($r:tt)*) => { # $a $($r)* }; }\nattr_on!([path = \"kv/rocks_impl/helpers.rs\"] mod helpers_again;);",
            ),
            (
                "detached #",
                "macro_rules! m { ($h:tt $p:ident) => { $h [ $p = \"x\" ] mod x; }; }\nm!(# path);",
            ),
            ("detached #", "fn f() { # }"),
            ("detached #", "macro_rules! m { () => { #! }; }"),
            ("detached #", "macro_rules! m { () => { ## [x] }; }"),
            (
                "bracket group opening with path =",
                "attr_on!([path = \"kv/rocks_impl/helpers.rs\"] mod helpers_again;);",
            ),
            ("bracket group opening with path =", "m!([r#path = \"x\"]);"),
            ("bracket group opening with path =", "fn f() { let a = [path = 1]; }"),
            ("cannot be lexed", "fn f() { \"unterminated }"),
            ("cannot be lexed", "fn f() { ( }"),
        ] {
            let found = lexed_routes("x.rs", bad);
            assert!(
                found.iter().any(|line| line.contains(rule)),
                "{rule}: {bad}: {found:?}"
            );
            assert!(
                !second_route_constructs("x.rs", bad, Manifest::Package).is_empty(),
                "{bad}"
            );
        }
        for fine in [
            "// include path #[path = \"x.rs\"]\nfn f() {}",
            "/* include!(\"x.rs\") #[path = \"x\"] */ fn f() {}",
            "/// uses include and path\n//! the path\nfn f() {}",
            "const A: &str = \"include!(x) #[path = y]\"; const B: char = 'i';",
            "const R: &str = r#\"include #[path]\"#; const S: &[u8] = b\"path\";",
            "fn path() {} struct S { path: u32, included: u8, path_buf: u8, includes: u8 }\nfn g(s: S) -> u32 { s.path }",
            "#[cfg_attr(unix, allow(dead_code))] fn f() {}",
            "#[allow(path_statements)] #[doc = \"path\"] fn f() {}",
            "#[cfg(feature = \"include\")] fn f() {}",
            "macro_rules! m { ($x:expr) => { $x != 1 }; }\nmacro_rules! n { ($x:expr) => { $x }; }",
            "macro_rules! m { ($x:expr) => { assert!($x); }; }",
            "#[derive(Debug, Clone)] struct S;\n#![allow(dead_code)]\n#[cfg(test)] mod t { #[test] fn f() {} }",
            "const R: &str = r#\"# [path = \"x\"] #\"#; const S: &str = \"# #[\"; const C: char = '#';",
            "// # [path = x]\n/* # */ fn f() {}\n/// # Example\nfn g() {}",
            "fn f(path_buf: &[u8], a: [u8; 2]) -> u8 { let b = [path_buf]; let c = [path]; let d = [x = path]; a[0] }",
            "fn f() { let v = [x = path]; let w = [path, 1]; let u = [paths = 1]; }",
        ] {
            assert_eq!(lexed_routes("x.rs", fine), Vec::<String>::new(), "{fine}");
        }
    }

    /// The exempt macro as written in the package.
    const ALIAS_IS: &str = r#"macro_rules! alias_is {
    ($alias:ident $(<$($arg:tt),*>)? = $ty:ty) => {{
        fn same<A: Is<B>, B>() {}
        same::<$alias $(<$($arg),*>)?, $ty>();
        binding(stringify!($alias), [stringify!($ty)])
    }};
}
"#;

    fn tt_findings(name: &str, text: &str) -> usize {
        lexed_routes(name, text)
            .iter()
            .filter(|line| line.contains("a tt fragment"))
            .count()
    }

    #[test]
    fn a_tt_fragment_is_refused_except_in_the_one_named_macro() {
        let home = TT_EXEMPTION.file;
        let elsewhere = "crates/grax-storage/src/kv/other.rs";
        // The exact macro passes in its own file, whatever the whitespace and comments.
        assert_eq!(lexed_routes(home, ALIAS_IS), Vec::<String>::new());
        let spaced = ALIAS_IS
            .replace("$arg:tt", "$arg /* c */ : // c\n tt")
            .replace("{{\n", "{{ // body\n");
        assert_eq!(lexed_routes(home, &spaced), Vec::<String>::new());
        // The same text anywhere else, or a changed name, is refused.
        assert_eq!(tt_findings(elsewhere, ALIAS_IS), 1);
        assert_eq!(
            tt_findings(home, &ALIAS_IS.replace("alias_is", "alias_as")),
            1
        );
        // A changed matcher, a changed body, or a `tt` added inside it is refused.
        for changed in [
            ALIAS_IS.replace("= $ty:ty)", "= $ty:ty $(, $x:ident)?)"),
            ALIAS_IS.replace("same::<", "same2::<"),
            ALIAS_IS.replace("$(<$($arg:tt),*>)?", "$(<$($arg:tt),+>)?"),
            ALIAS_IS.replace(
                "binding(stringify!($alias), [stringify!($ty)])",
                "{ macro_rules! n { ($x:tt) => {}; } binding(stringify!($alias), [stringify!($ty)]) }",
            ),
            ALIAS_IS.replace("}};", "}}; ($x:tt) => {{ }};"),
        ] {
            assert!(tt_findings(home, &changed) >= 1, "{changed}");
        }
        // A body that writes a `#` or an attribute-like bracket group is refused too.
        let with_hash = ALIAS_IS.replace("fn same", "# [allow(unused)] fn same");
        assert!(!lexed_routes(home, &with_hash).is_empty());
        // A second `tt` macro in the same file, or a second `alias_is`, is refused.
        let second = format!("{ALIAS_IS}\nmacro_rules! other {{ ($x:tt) => {{}}; }}\n");
        assert_eq!(tt_findings(home, &second), 1);
        let twice = format!("{ALIAS_IS}\n{ALIAS_IS}");
        assert_eq!(tt_findings(home, &twice), 1);
        // The reviewer's assembling macro, and `tt` in nested repetitions and groups.
        let assemble = "macro_rules! assemble { ($h:tt $d:tt $p:ident) => { $h [ $p = \"kv/rocks_impl/helpers.rs\" ] mod helpers_again; }; }\nassemble!(# [allow(unused)] path);";
        assert_eq!(tt_findings(home, assemble), 2);
        assert_eq!(tt_findings(elsewhere, assemble), 2);
        for nested in [
            "macro_rules! m { ($($a:tt)*) => {}; }",
            "macro_rules! m { ($( $( $a : tt ),* );*) => {}; }",
            "macro_rules! m { ({ [ $a:tt ] }) => {}; }",
            "macro_rules! m { ($a /* c */ : // c\n tt) => {}; }",
            "macro_rules! m { ($r#a:r#tt) => {}; }",
        ] {
            assert!(tt_findings(elsewhere, nested) >= 1, "{nested}");
            assert!(!second_route_constructs(elsewhere, nested, Manifest::Package).is_empty());
        }
        // Other fragment kinds, a local named `tt`, and text that only mentions `:tt` are fine.
        for fine in [
            "macro_rules! m { ($a:ty, $b:ident, $c:expr, $d:literal, $e:pat) => {}; }",
            "fn f(tt: u8) -> u8 { let tt = tt + 1; tt }",
            "const S: &str = \"$a:tt\"; const R: &str = r#\"($x : tt)\"#;",
            "// $a:tt\n/* ($x : tt) */ fn f() {}\n/// $a:tt\nfn g() {}",
            "macro_rules! m { ($x:ident) => { $x::tt() }; }",
            "macro_rules! m { ($a:ident) => { $a : ttx }; }",
            "struct S { tt: u8 } fn f(s: S) -> u8 { s.tt }",
        ] {
            assert_eq!(tt_findings(elsewhere, fine), 0, "{fine}");
        }
        // The real macro in the real file passes only under its own path.
        let root = crate::feature_policy::workspace_root();
        let real = std::fs::read_to_string(root.join(home)).expect("source readable");
        assert!(lexed_routes(home, &real).is_empty());
        assert_eq!(tt_findings(elsewhere, &real), 1);
    }

    #[test]
    fn the_exempt_body_check_refuses_anything_that_could_assemble_an_attribute() {
        let stream = |text: &str| text.parse::<proc_macro2::TokenStream>().expect("lexes");
        for bad in [
            "# x",
            "a ( b { # } )",
            "[path = 1]",
            "x [ r#path ]",
            "[$a]",
            "{ ( [ $p = 1 ] ) }",
        ] {
            assert!(!writes_no_attribute(stream(bad)), "{bad}");
        }
        for fine in [
            "a [b] (c [d]) { e }",
            "binding(stringify!($alias), [stringify!($ty)])",
            "[ paths ] [ x = path ]",
            "",
        ] {
            assert!(writes_no_attribute(stream(fine)), "{fine}");
        }
        // The check is part of the exemption itself: a stored body that matches but writes an
        // attribute is not exempt, and the same exemption without it is.
        let definition = |text: &str| {
            let tokens: Vec<proc_macro2::TokenTree> = stream(text).into_iter().collect();
            let (proc_macro2::TokenTree::Ident(name), proc_macro2::TokenTree::Group(group)) =
                (tokens[2].clone(), tokens[3].clone())
            else {
                panic!("a macro_rules definition: {text}");
            };
            (name, group)
        };
        let exemption = |body| TtExemption {
            file: "f.rs",
            name: "m",
            matcher: "$ a : tt",
            body,
        };
        let (name, group) = definition("macro_rules! m { ($a:tt) => { x }; }");
        assert!(is_exempt_with(&exemption("x"), "f.rs", &name, &group));
        assert!(!is_exempt_with(&exemption("y"), "f.rs", &name, &group));
        assert!(!is_exempt_with(&exemption("x"), "g.rs", &name, &group));
        let (name, group) = definition("macro_rules! m { ($a:tt) => { # [allow(unused)] }; }");
        assert!(!is_exempt_with(
            &exemption("# [ allow ( unused ) ]"),
            "f.rs",
            &name,
            &group
        ));
        // The stored body itself writes no attribute.
        let body = stream(ALIAS_IS);
        assert!(writes_no_attribute(body));
    }

    fn scratch_package(tag: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!("xtask-guard-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("scratch root");
        root
    }

    fn write_file(root: &std::path::Path, relative: &str, text: &str) {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("directories");
        std::fs::write(path, text).expect("file written");
    }

    #[test]
    fn the_guard_reads_the_whole_package_directory_and_skips_only_target() {
        let root = scratch_package("whole");
        write_file(&root, "pkg/Cargo.toml", "[package]\nname = \"p\"\n");
        write_file(&root, "pkg/src/lib.rs", "pub fn f() {}\n");
        write_file(
            &root,
            "pkg/fuzz/Cargo.toml",
            "[[bin]]\npath = \"../src/kv/mod.rs\"\n",
        );
        write_file(&root, "pkg/fuzz/fuzz_targets/t.rs", "include!(\"x.rs\");\n");
        write_file(&root, "pkg/tools/x/y.rs", "#[path = \"z.rs\"] mod z;\n");
        write_file(&root, "pkg/build.rs", "mod src { }\n");
        write_file(
            &root,
            "pkg/target/debug/ignored.rs",
            "include!(\"x.rs\");\n",
        );
        write_file(&root, "pkg/fuzz/target/ignored.rs", "include!(\"x.rs\");\n");
        let (read, found) = package_route_findings(&root, &root.join("pkg"));
        let _ = std::fs::remove_dir_all(&root);
        assert_eq!(read, 6, "{found:?}");
        for expected in [
            "pkg/fuzz/Cargo.toml",
            "pkg/fuzz/fuzz_targets/t.rs: include!",
            "pkg/tools/x/y.rs: #[path",
            "pkg/build.rs: a module in a build script",
        ] {
            assert!(
                found.iter().any(|line| line.contains(expected)),
                "{expected}: {found:?}"
            );
        }
        assert!(
            found.iter().all(|line| !line.contains("ignored")),
            "{found:?}"
        );
        // The text scan and the token scan may both report a file.
        let files: std::collections::BTreeSet<&str> = found
            .iter()
            .filter_map(|line| line.split(": ").next())
            .collect();
        assert_eq!(files.len(), 4, "{found:?}");
    }

    #[test]
    fn only_the_fuzz_manifest_may_be_nested_and_only_the_two_target_directories_are_skipped() {
        // Any nested manifest is a finding, whatever it holds.
        for (relative, text) in [
            ("src/Cargo.toml", "[lib]\npath = \"kv/alt.rs\"\n"),
            ("src/kv/Cargo.toml", "[package]\nbuild = \"b.rs\"\n"),
            ("tools/Cargo.toml", "[package]\nname = \"t\"\n"),
            ("fuzz/inner/Cargo.toml", "[package]\nname = \"t\"\n"),
        ] {
            let root = scratch_package("nested");
            write_file(&root, "pkg/Cargo.toml", "[package]\nname = \"p\"\n");
            write_file(&root, "pkg/src/lib.rs", "pub fn f() {}\n");
            write_file(&root, &format!("pkg/{relative}"), text);
            let (_, found) = package_route_findings(&root, &root.join("pkg"));
            let _ = std::fs::remove_dir_all(&root);
            assert_eq!(
                found,
                [format!("pkg/{relative}: a nested manifest")],
                "{relative}"
            );
        }
        // The exact fuzz manifest, with its own target inside it, is fine; a way out is not.
        let fuzz = |text: &str| {
            let root = scratch_package("fuzz");
            write_file(&root, "pkg/Cargo.toml", "[package]\nname = \"p\"\n");
            write_file(&root, "pkg/fuzz/Cargo.toml", text);
            let (_, found) = package_route_findings(&root, &root.join("pkg"));
            let _ = std::fs::remove_dir_all(&root);
            found
        };
        assert!(fuzz("[[bin]]\nname = \"o\"\npath = \"fuzz_targets/o.rs\"\n").is_empty());
        assert!(!fuzz("[[bin]]\nname = \"o\"\npath = \"../src/lib.rs\"\n").is_empty());
        // Only `<package>/target` and `<package>/fuzz/target` are skipped.
        let root = scratch_package("targets");
        write_file(&root, "pkg/Cargo.toml", "[package]\nname = \"p\"\n");
        write_file(&root, "pkg/src/lib.rs", "pub fn f() {}\n");
        write_file(
            &root,
            "pkg/target/debug/ignored.rs",
            "include!(\"x.rs\");\n",
        );
        write_file(&root, "pkg/fuzz/target/ignored.rs", "include!(\"x.rs\");\n");
        write_file(
            &root,
            "pkg/src/target/mod.rs",
            "#[path = \"z.rs\"] mod z;\n",
        );
        write_file(&root, "pkg/tools/target/x.rs", "include!(\"x.rs\");\n");
        write_file(&root, "pkg/fuzz/inner/target/y.rs", "include!(\"x.rs\");\n");
        let (read, found) = package_route_findings(&root, &root.join("pkg"));
        let _ = std::fs::remove_dir_all(&root);
        assert_eq!(read, 5, "{found:?}");
        let files: std::collections::BTreeSet<&str> = found
            .iter()
            .filter_map(|line| line.split(": ").next())
            .collect();
        assert_eq!(
            files.into_iter().collect::<Vec<_>>(),
            [
                "pkg/fuzz/inner/target/y.rs",
                "pkg/src/target/mod.rs",
                "pkg/tools/target/x.rs",
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_directory_that_cannot_be_read_is_a_finding_not_a_skip() {
        use std::os::unix::fs::PermissionsExt;
        let root = scratch_package("unreadable");
        write_file(&root, "pkg/Cargo.toml", "[package]\nname = \"p\"\n");
        write_file(&root, "pkg/src/lib.rs", "pub fn f() {}\n");
        write_file(&root, "pkg/src/hidden/x.rs", "include!(\"x.rs\");\n");
        let hidden = root.join("pkg/src/hidden");
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o000))
            .expect("permissions");
        let blocked = std::fs::read_dir(&hidden).is_err();
        let (_, found) = package_route_findings(&root, &root.join("pkg"));
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o755))
            .expect("permissions");
        let _ = std::fs::remove_dir_all(&root);
        // Running as a user who can read it anyway proves nothing: the file is found instead.
        if blocked {
            assert_eq!(found, ["pkg/src/hidden: cannot be read"], "{found:?}");
        } else {
            assert!(
                found.iter().any(|line| line.contains("include!")),
                "{found:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_guard_fails_on_a_symlink_and_never_follows_one() {
        let root = scratch_package("links");
        write_file(&root, "pkg/Cargo.toml", "[package]\nname = \"p\"\n");
        write_file(&root, "pkg/src/lib.rs", "pub fn f() {}\n");
        write_file(&root, "pkg/outside_target.rs", "include!(\"x.rs\");\n");
        let package = root.join("pkg");
        std::os::unix::fs::symlink(package.join("src/lib.rs"), package.join("src/alias.rs"))
            .expect("file link");
        // A directory link that loops back to the package and one that leaves it.
        std::os::unix::fs::symlink(&package, package.join("src/loop")).expect("loop link");
        std::os::unix::fs::symlink(&root, package.join("up")).expect("directory link");
        std::os::unix::fs::symlink(root.join("missing"), package.join("dangling.rs"))
            .expect("dangling link");
        let (read, found) = package_route_findings(&root, &package);
        let _ = std::fs::remove_dir_all(&root);
        let links: Vec<&String> = found
            .iter()
            .filter(|line| line.ends_with("a symlink"))
            .collect();
        assert_eq!(links.len(), 4, "{found:?}");
        // The files of the package were read once each; nothing behind a link was.
        assert_eq!(read, 3, "{found:?}");
    }

    #[test]
    fn no_second_route_names_the_listed_tree() {
        let root = crate::feature_policy::workspace_root();
        let (read, mut found) = package_route_findings(&root, &root.join("crates/grax-storage"));
        let workspace =
            std::fs::read_to_string(root.join("Cargo.toml")).expect("manifest readable");
        found.extend(workspace_routes("Cargo.toml", &workspace));
        assert!(read > 50, "the package was read: {read} files");
        assert!(
            found.is_empty(),
            "a second route may name the listed tree: {found:?}"
        );
    }
}
