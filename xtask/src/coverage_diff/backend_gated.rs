//! The syntax proof that a changed `src/` file is compiled only under `feature =
//! "backend-rocksdb"`, so the changed-line floor leaves it out while that backend has no coverage
//! selection of its own. Like the test-only proof it fails closed: anything not proven (a missing
//! or ambiguous parent or declaration, a `#[path]` redirect, a declaration inside an inline `mod`,
//! a parse or read failure, any other, mixed or negated predicate) leaves the file in production
//! scope. Only the exact predicate and the one feature name count; nothing else can widen it.

use syn::{Attribute, Expr, ExprLit, Lit, Meta};

use super::path_identity::RepoPath;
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

/// Record the gate of one element of the chain; `false` when it is not provably the feature alone.
fn admit(attrs: &[Attribute], gated: &mut bool) -> bool {
    match condition(attrs) {
        Condition::Unconditional => true,
        Condition::OnlyFeature => {
            *gated = true;
            true
        }
        Condition::Other => false,
    }
}

/// Whether `path` is proven to be compiled only under `feature = "backend-rocksdb"`: some file
/// or declaration on its way up to the crate root carries exactly that predicate, and no other
/// element carries any conditional attribute. `read` returns a file's committed text, `Ok(None)`
/// when absent; any read error means not proven.
pub fn is_backend_gated(
    path: &RepoPath,
    read: &mut dyn FnMut(&RepoPath) -> Result<Option<String>, String>,
) -> bool {
    let Ok(Some(text)) = read(path) else {
        return false;
    };
    let Ok(mut file) = syn::parse_file(&text) else {
        return false;
    };
    let mut current = path.clone();
    let mut gated = false;
    loop {
        if !admit(&file.attrs, &mut gated) {
            return false;
        }
        let Some(found) = declaration(&current, read) else {
            return gated && is_crate_root(&current);
        };
        if !admit(&found.attrs, &mut gated) {
            return false;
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
        is_backend_gated(&RepoPath::parse(path).expect("path"), &mut |p| {
            if p.as_str().ends_with("unreadable.rs") {
                return Err("read failed".to_owned());
            }
            Ok(files.get(p.as_str()).cloned())
        })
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
        let root = crate::feature_policy::workspace_root();
        let mut files = Vec::new();
        for member in std::fs::read_dir(root.join("crates")).expect("crates readable") {
            let member = member.expect("entry readable").path();
            for part in ["src", "tests", "benches", "examples"] {
                if member.join(part).is_dir() {
                    rust_files(&member.join(part), &mut files);
                }
            }
        }
        assert!(!files.is_empty());
        for file in files {
            let text = std::fs::read_to_string(&file).expect("source readable");
            let redirects = text.lines().filter(|line| {
                let line = line.trim_start();
                line.starts_with("#[path")
                    || line.starts_with("#![path")
                    || line.contains("include")
            });
            for line in redirects {
                assert!(
                    !line.contains("rocks_impl"),
                    "{} redirects into the gated module: {line}",
                    file.display()
                );
            }
        }
        let storage_lib = std::fs::read_to_string(root.join(STORAGE_SRC).join("kv/mod.rs"))
            .expect("source readable");
        assert!(!storage_lib.contains("#[path"));
    }
}
