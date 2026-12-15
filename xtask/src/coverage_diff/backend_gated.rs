//! The syntax proof that a changed `src/` file is compiled only under `feature =
//! "backend-rocksdb"`, so the changed-line floor leaves it out while that backend has no coverage
//! selection of its own. Like the test-only proof it fails closed: anything not proven (a missing
//! or ambiguous parent or declaration, a `#[path]` redirect, a declaration inside an inline `mod`,
//! a parse or read failure, any other, mixed or negated predicate) leaves the file in production
//! scope. Only the exact predicate and the one feature name count; nothing else can widen it.
//!
//! The chain above proves one route to the file. Another route (a `#[path]` or an `include!` in
//! some other file) could compile the same file without the feature, and the chain cannot see it,
//! so a file is also left in scope when any file under its package's `src/` holds a path redirect,
//! a `cfg_attr` that mentions `path`, or an `include!`, or when any of those files cannot be listed,
//! read or lexed.

use std::collections::BTreeMap;

use proc_macro2::{Delimiter, TokenStream, TokenTree};
use syn::{Attribute, Expr, ExprLit, Lit, Meta};

use super::path_identity::RepoPath;
use super::test_only::{declaration, is_crate_root};

type Read<'a> = &'a mut dyn FnMut(&RepoPath) -> Result<Option<String>, String>;
/// Every committed file under a directory, recursively; any error means not proven.
type List<'a> = &'a mut dyn FnMut(&str) -> Result<Vec<RepoPath>, String>;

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

/// Whether `stream` holds an `include!` invocation, a `#[path ..]` or `#![path ..]` attribute, or a
/// `cfg_attr` attribute that mentions `path` at any depth. Comments and string contents are not
/// tokens, so only code counts.
fn may_route(stream: TokenStream) -> bool {
    let trees: Vec<TokenTree> = stream.into_iter().collect();
    trees.iter().enumerate().any(|(at, tree)| match tree {
        TokenTree::Ident(name) => {
            *name == "include"
                && matches!(trees.get(at + 1), Some(TokenTree::Punct(bang)) if bang.as_char() == '!')
        }
        TokenTree::Punct(hash) if hash.as_char() == '#' => attribute_may_route(&trees[at + 1..]),
        TokenTree::Group(group) => may_route(group.stream()),
        _ => false,
    })
}

/// The attribute that starts at `rest`, after a `#`: whether it is `path` or a `cfg_attr` that
/// mentions `path`.
fn attribute_may_route(rest: &[TokenTree]) -> bool {
    let body = match rest {
        [TokenTree::Punct(bang), TokenTree::Group(group), ..] if bang.as_char() == '!' => group,
        [TokenTree::Group(group), ..] => group,
        _ => return false,
    };
    if body.delimiter() != Delimiter::Bracket {
        return false;
    }
    let inner = body.stream();
    match inner.clone().into_iter().next() {
        Some(TokenTree::Ident(name)) if name == "path" => true,
        Some(TokenTree::Ident(name)) if name == "cfg_attr" => mentions_path(inner),
        _ => false,
    }
}

fn mentions_path(stream: TokenStream) -> bool {
    stream.into_iter().any(|tree| match tree {
        TokenTree::Ident(name) => name == "path",
        TokenTree::Group(group) => mentions_path(group.stream()),
        _ => false,
    })
}

/// Per package, whether another route to one of its files cannot be ruled out. A package is
/// scanned once, however many of its files are asked about.
#[derive(Default)]
pub struct RouteScans(BTreeMap<String, bool>);

impl RouteScans {
    /// Whether some `.rs` file under the package's `src/` may reach another file through a path
    /// redirect or an `include!`. `member` is a file of that package; every failure answers yes.
    fn another_route_possible(
        &mut self,
        member: &RepoPath,
        read: Read<'_>,
        list: List<'_>,
    ) -> bool {
        let parts: Vec<&str> = member.as_str().split('/').collect();
        let ["crates", package, "src", ..] = parts.as_slice() else {
            return true;
        };
        let src = format!("crates/{package}/src");
        if let Some(known) = self.0.get(&src) {
            return *known;
        }
        let possible = match list(&src) {
            Ok(files) => {
                !files.contains(member)
                    || files
                        .iter()
                        .filter(|file| file.as_str().ends_with(".rs"))
                        .any(|file| match read(file) {
                            Ok(Some(text)) => match text.parse::<TokenStream>() {
                                Ok(stream) => may_route(stream),
                                Err(_) => true,
                            },
                            _ => true,
                        })
            }
            Err(_) => true,
        };
        self.0.insert(src, possible);
        possible
    }
}

/// Whether `path` is proven to be compiled only under `feature = "backend-rocksdb"`: some file
/// or declaration on its way up to the crate root carries exactly that predicate, no other
/// element carries any conditional attribute, and no other route to the file can exist. `read`
/// returns a file's committed text, `Ok(None)` when absent; any read error means not proven.
/// `list` returns every committed file under a directory.
pub fn is_backend_gated(
    path: &RepoPath,
    read: Read<'_>,
    list: List<'_>,
    scans: &mut RouteScans,
) -> bool {
    chain_is_gated(path, read) && !scans.another_route_possible(path, read, list)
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
        ] {
            assert!(!proven(sibling), "{sibling}");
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
        assert_eq!((listings, unrelated_reads), (1, 1));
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
        is_backend_gated(
            &RepoPath::parse(relative).expect("path"),
            &mut |path| read_working_tree(root, path),
            &mut |dir| {
                let mut found = Vec::new();
                rust_files(&root.join(dir), &mut found);
                found
                    .iter()
                    .map(|file| {
                        let relative = file.strip_prefix(root).expect("under the root");
                        RepoPath::parse(relative.to_str().expect("utf-8 path"))
                    })
                    .collect()
            },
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
