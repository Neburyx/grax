//! S22 (owner ruling D1): the syntax proof that a changed `src/` file is `#[cfg(test)]`-only, so it
//! is excluded from the changed set. The proof fails closed: anything not proven (a missing or
//! ambiguous parent or declaration, a `#[path]` redirect, a declaration inside an inline `mod`, a
//! parse failure) leaves the file in production scope.

use syn::punctuated::Punctuated;
use syn::{Attribute, Item, Meta, Token};

use super::path_identity::RepoPath;

/// `test`, or `all(..)` with an operand that itself requires `test`. `not`, `any` and name-value
/// predicates never qualify.
pub fn requires_test(predicate: &Meta) -> bool {
    match predicate {
        Meta::Path(path) => path.is_ident("test"),
        Meta::List(list) if list.path.is_ident("all") => list
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|operands| operands.iter().any(requires_test)),
        _ => false,
    }
}

/// Some `#[cfg(..)]` among `attrs` requires `test`.
pub fn cfg_requires_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg")
            && attr
                .parse_args::<Meta>()
                .is_ok_and(|predicate| requires_test(&predicate))
    })
}

/// A `#[path]`, or a `cfg_attr` that may carry one (a malformed `cfg_attr` counts, failing closed).
fn redirects(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        if attr.path().is_ident("path") {
            return true;
        }
        if !attr.path().is_ident("cfg_attr") {
            return false;
        }
        match attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) {
            Ok(metas) => metas
                .iter()
                .skip(1)
                .any(|meta| meta.path().is_ident("path")),
            Err(_) => true,
        }
    })
}

/// The module name a file defines and the candidate files that would declare it; `None` for a
/// crate root or a path outside `crates/<pkg>/src/`.
fn parent_candidates(path: &RepoPath) -> Option<(String, Vec<RepoPath>)> {
    let parts: Vec<&str> = path.as_str().split('/').collect();
    let ["crates", package, "src", rest @ ..] = parts.as_slice() else {
        return None;
    };
    let (name, dir) = match rest {
        [] | ["lib.rs"] | ["main.rs"] | ["mod.rs"] => return None,
        [dir @ .., name, "mod.rs"] => (*name, dir),
        [dir @ .., file] => (file.strip_suffix(".rs")?, dir),
    };
    let src = format!("crates/{package}/src");
    let candidates = if dir.is_empty() {
        vec![format!("{src}/lib.rs"), format!("{src}/main.rs")]
    } else {
        let dir = dir.join("/");
        vec![format!("{src}/{dir}.rs"), format!("{src}/{dir}/mod.rs")]
    };
    let candidates = candidates
        .iter()
        .map(|text| RepoPath::parse(text))
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    Some((name.to_owned(), candidates))
}

/// The one declaration of the module a file defines, with the parent file that holds it.
pub(super) struct Declaration {
    pub parent: RepoPath,
    pub attrs: Vec<Attribute>,
}

/// The declaration of the module `path` defines, or `None` unless it is proven: exactly one
/// parent file exists and parses, it holds exactly one declaration of the module, under any cfg
/// (an inline module, or one spelled in another case, is another declaration), and that
/// declaration is spelled exactly as the committed file is named, is not inline and is not
/// redirected, and the parent holds no top-level macro other than `compile_error!`. `read` returns
/// a file's committed text, `Ok(None)` when absent; any read error means not proven, so it can
/// never hide a second parent candidate.
pub(super) fn declaration(
    path: &RepoPath,
    read: &mut dyn FnMut(&RepoPath) -> Result<Option<String>, String>,
) -> Option<Declaration> {
    let (name, candidates) = parent_candidates(path)?;
    let mut present: Vec<(RepoPath, String)> = Vec::new();
    for candidate in candidates {
        match read(&candidate) {
            Ok(Some(text)) => present.push((candidate, text)),
            Ok(None) => {}
            Err(_) => return None,
        }
    }
    let [(parent, text)] = present.as_slice() else {
        return None;
    };
    let parent_file = syn::parse_file(text).ok()?;
    // A macro invocation can declare modules, which no syntax proof here can see.
    if parent_file
        .items
        .iter()
        .any(|item| matches!(item, Item::Macro(call) if !call.mac.path.is_ident("compile_error")))
    {
        return None;
    }
    let wanted = name.to_lowercase();
    let declarations: Vec<&syn::ItemMod> = parent_file
        .items
        .iter()
        .filter_map(|item| match item {
            Item::Mod(module)
                if module
                    .ident
                    .to_string()
                    .trim_start_matches("r#")
                    .to_lowercase()
                    == wanted =>
            {
                Some(module)
            }
            _ => None,
        })
        .collect();
    let [found] = declarations.as_slice() else {
        return None;
    };
    if found.content.is_some()
        || found.ident.to_string().trim_start_matches("r#") != name
        || redirects(&found.attrs)
    {
        return None;
    }
    Some(Declaration {
        parent: parent.clone(),
        attrs: found.attrs.clone(),
    })
}

/// Whether `path` is proven test-only. `read` returns a file's committed text, `Ok(None)` when
/// absent; any read error means not proven.
pub fn is_test_only(
    path: &RepoPath,
    read: &mut dyn FnMut(&RepoPath) -> Result<Option<String>, String>,
) -> bool {
    let Ok(Some(text)) = read(path) else {
        return false;
    };
    let Ok(file) = syn::parse_file(&text) else {
        return false;
    };
    if cfg_requires_test(&file.attrs) {
        return true;
    }
    let Some(found) = declaration(path, read) else {
        return false;
    };
    cfg_requires_test(&found.attrs) || is_test_only(&found.parent, read)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn requires_test_is_recursive() {
        let meta = |text: &str| syn::parse_str::<Meta>(text).expect("meta");
        for yes in ["test", "all(test, unix)", "all(unix, all(test))"] {
            assert!(requires_test(&meta(yes)), "{yes}");
        }
        for no in [
            "all(not(test))",
            "any(test, feature = \"x\")",
            "not(test)",
            "feature = \"test\"",
            "unix",
            "all()",
            "all(unix)",
        ] {
            assert!(!requires_test(&meta(no)), "{no}");
        }
    }

    fn proven(tree: &[(&str, &str)], path: &str) -> bool {
        let files: BTreeMap<String, String> = tree
            .iter()
            .map(|(p, t)| ((*p).to_owned(), (*t).to_owned()))
            .collect();
        is_test_only(&RepoPath::parse(path).expect("path"), &mut |p| {
            if p.as_str().ends_with("unreadable.rs") {
                return Err("read failed".to_owned());
            }
            Ok(files.get(p.as_str()).cloned())
        })
    }

    const LIB: &str = "crates/k/src/lib.rs";

    #[test]
    fn test_only_proof() {
        let leaf = "fn helper() {}";
        let root = "pub mod a;\n#[cfg(test)]\nmod t;\n#[cfg(all(test, unix))] mod u;\n\
                    #[cfg(any(test, feature = \"x\"))] mod c;\n#[cfg(all(not(test)))] mod n;\n\
                    #[cfg(test)] mod d;\n#[cfg(test)] #[path = \"elsewhere.rs\"] mod p;\n\
                    #[cfg(test)] #[cfg_attr(unix, path = \"x.rs\")] mod q;\n\
                    mod inline { #[cfg(test)] mod deep; }\n#[cfg(test)] mod twice;\n#[cfg(not(test))] mod twice;";
        let tree = [
            (LIB, root),
            ("crates/k/src/a.rs", "#[cfg(test)] mod inner; mod plain;"),
            ("crates/k/src/a/inner.rs", leaf),
            ("crates/k/src/a/plain.rs", leaf),
            ("crates/k/src/t.rs", "mod grand;"),
            ("crates/k/src/t/grand.rs", leaf),
            ("crates/k/src/u.rs", leaf),
            ("crates/k/src/c.rs", leaf),
            ("crates/k/src/n.rs", leaf),
            ("crates/k/src/d/mod.rs", leaf),
            ("crates/k/src/p.rs", leaf),
            ("crates/k/src/q.rs", leaf),
            ("crates/k/src/deep.rs", leaf),
            ("crates/k/src/twice.rs", leaf),
            ("crates/k/src/self_gated.rs", "#![cfg(test)]\nfn h() {}"),
            ("crates/k/src/orphan.rs", leaf),
        ];
        for (path, expected) in [
            ("crates/k/src/t.rs", true),
            ("crates/k/src/t/grand.rs", true),
            ("crates/k/src/u.rs", true),
            ("crates/k/src/d/mod.rs", true),
            ("crates/k/src/a/inner.rs", true),
            ("crates/k/src/self_gated.rs", true),
            ("crates/k/src/a.rs", false),
            ("crates/k/src/a/plain.rs", false),
            ("crates/k/src/c.rs", false),
            ("crates/k/src/n.rs", false),
            ("crates/k/src/p.rs", false),
            ("crates/k/src/q.rs", false),
            ("crates/k/src/deep.rs", false),
            ("crates/k/src/twice.rs", false),
            ("crates/k/src/orphan.rs", false),
            ("crates/k/src/missing.rs", false),
            (LIB, false),
        ] {
            assert_eq!(proven(&tree, path), expected, "{path}");
        }
        // Both crate roots present: the parent is ambiguous.
        let both = [
            (LIB, "#[cfg(test)] mod t;"),
            ("crates/k/src/main.rs", "#[cfg(test)] mod t;"),
            ("crates/k/src/t.rs", leaf),
        ];
        assert!(!proven(&both, "crates/k/src/t.rs"));
        // An unparsable parent, or an unparsable file, proves nothing.
        let broken = [
            (LIB, "#[cfg(test)] mod t; fn {"),
            ("crates/k/src/t.rs", leaf),
        ];
        assert!(!proven(&broken, "crates/k/src/t.rs"));
        let broken_leaf = [(LIB, "#[cfg(test)] mod t;"), ("crates/k/src/t.rs", "fn {")];
        assert!(!proven(&broken_leaf, "crates/k/src/t.rs"));
        // A `main.rs`-only crate root declares like `lib.rs`.
        let bin = [
            ("crates/k/src/main.rs", "#[cfg(test)] mod t;"),
            ("crates/k/src/t.rs", leaf),
        ];
        assert!(proven(&bin, "crates/k/src/t.rs"));
        // A read failure on one parent candidate proves nothing, even if the other declares it.
        let failed = [
            // The failing candidate is `unreadable.rs`; the readable one declares `x` test-only,
            // so mapping the error to "absent" would wrongly prove `x.rs`.
            ("crates/k/src/unreadable.rs", leaf),
            ("crates/k/src/unreadable/mod.rs", "#[cfg(test)] mod x;"),
            ("crates/k/src/unreadable/x.rs", leaf),
        ];
        assert!(!proven(&failed, "crates/k/src/unreadable/x.rs"));
        // Both `a.rs` and `a/mod.rs`: ambiguous.
        let two_parents = [
            (LIB, "mod a;"),
            ("crates/k/src/a.rs", "#[cfg(test)] mod x;"),
            ("crates/k/src/a/mod.rs", "#[cfg(test)] mod x;"),
            ("crates/k/src/a/x.rs", leaf),
        ];
        assert!(!proven(&two_parents, "crates/k/src/a/x.rs"));
        // A top-level macro in the parent may declare modules: nothing is proven, whatever its
        // shape; `compile_error!` declares none.
        for call in [
            "macro_rules! m { ($n:ident) => { mod $n; } }\n#[cfg(test)] m!(t);",
            "m!(t);",
            "other::m! { t }",
        ] {
            let with_macro = [
                (LIB, format!("#[cfg(test)] mod t;\n{call}")),
                ("crates/k/src/t.rs", leaf.to_owned()),
            ];
            let tree: Vec<(&str, &str)> =
                with_macro.iter().map(|(p, t)| (*p, t.as_str())).collect();
            assert!(!proven(&tree, "crates/k/src/t.rs"), "{call}");
        }
        let with_error = [
            (LIB, "compile_error!(\"no\");\n#[cfg(test)] mod t;"),
            ("crates/k/src/t.rs", leaf),
        ];
        assert!(proven(&with_error, "crates/k/src/t.rs"));
    }

    const ADAPTER: &str = "crates/k/src/adapter.rs";

    /// Whether `adapter.rs` is proven test-only under the crate root `root`.
    fn adapter_proven(root: &str) -> bool {
        proven(&[(LIB, root), (ADAPTER, "fn helper() {}")], ADAPTER)
    }

    #[test]
    fn a_differently_cased_declaration_or_competitor_proves_nothing() {
        for root in [
            "#[cfg(test)] mod Adapter;",
            "#[cfg(test)] mod adapter;\nmod Adapter { mod lease; }",
            "#[cfg(test)] mod adapter;\nmod ADAPTER;",
        ] {
            assert!(!adapter_proven(root), "{root}");
        }
        // A name that differs by more than case is another module.
        assert!(adapter_proven("#[cfg(test)] mod adapter;\nmod Adaptor {}"));
    }

    #[test]
    fn an_inline_module_of_the_same_name_proves_nothing() {
        for root in [
            "#[cfg(test)] mod adapter { }",
            "mod adapter { pub fn f() {} }\n#[cfg(test)] mod adapter;",
            "#[cfg(test)] mod adapter;\n#[cfg(not(test))] mod adapter { }",
        ] {
            assert!(!adapter_proven(root), "{root}");
        }
        assert!(adapter_proven("#[cfg(test)] mod adapter;\nmod other { }"));
    }
}
