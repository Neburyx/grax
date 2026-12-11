//! S16: the syntax proof that a changed production file absent from the export has no code of its
//! own. A file is declaration-only when its syntax tree holds no function or method body, no
//! closure or async block, no macro invocation (`macro_rules!` included), no unparsed tokens, and
//! no attribute outside a fixed inert set. `derive` is accepted only for derives whose output is
//! marked `#[automatically_derived]` (std's built-ins and serde's), which rustc does not
//! instrument; any other derive disproves the claim, as does anything the visitor cannot vouch for.

use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, Expr, ForeignItem, ImplItem, Item, Meta, Pat, Token, TraitItem, Type};

use super::path_identity::RepoPath;

/// A changed production file proven declaration-only; constructed only by `prove`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionFree {
    path: RepoPath,
    changed: usize,
}

impl RegionFree {
    /// `Ok` only when `source` parses and is declaration-only; `Err` names the first executable
    /// construct found.
    pub fn prove(path: &RepoPath, source: &str, changed: usize) -> Result<Self, String> {
        let file = syn::parse_file(source)
            .map_err(|error| format!("`{path}` does not parse as Rust: {error}"))?;
        let mut finder = Executable(None);
        finder.visit_file(&file);
        match finder.0 {
            Some(what) => Err(format!("`{path}` is not declaration-only: it has {what}")),
            None => Ok(Self {
                path: path.clone(),
                changed,
            }),
        }
    }

    pub fn path(&self) -> &RepoPath {
        &self.path
    }

    pub fn changed(&self) -> usize {
        self.changed
    }
}

/// Attributes that generate no code of their own, matched by full path. `derive` is checked
/// further against `UNINSTRUMENTED_DERIVES`.
const INERT: [&str; 15] = [
    "doc",
    "cfg",
    "allow",
    "warn",
    "deny",
    "forbid",
    "expect",
    "derive",
    "repr",
    "non_exhaustive",
    "must_use",
    "deprecated",
    "path",
    "serde",
    "rustfmt::skip",
];

/// Derives whose generated impls carry `#[automatically_derived]` (full path).
const UNINSTRUMENTED_DERIVES: [&str; 13] = [
    "Debug",
    "Clone",
    "Copy",
    "PartialEq",
    "Eq",
    "PartialOrd",
    "Ord",
    "Hash",
    "Default",
    "Serialize",
    "Deserialize",
    "serde::Serialize",
    "serde::Deserialize",
];

fn path_text(path: &syn::Path) -> String {
    path.segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect::<Vec<_>>()
        .join("::")
}

/// The first construct found that could carry an executable region.
struct Executable(Option<String>);

impl Executable {
    fn found(&mut self, what: impl Into<String>) {
        if self.0.is_none() {
            self.0 = Some(what.into());
        }
    }

    fn check_meta(&mut self, meta: &Meta) {
        let name = path_text(meta.path());
        if name == "cfg_attr" {
            // `cfg_attr(<predicate>, <attr>, ...)`: every conditional attribute must be inert.
            let Meta::List(list) = meta else {
                return self.found("a malformed `cfg_attr`");
            };
            match list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) {
                Ok(metas) if metas.len() >= 2 => {
                    for inner in metas.iter().skip(1) {
                        self.check_meta(inner);
                    }
                }
                _ => self.found("a malformed `cfg_attr`"),
            }
        } else if name == "derive" {
            let Meta::List(list) = meta else {
                return self.found("a malformed `derive`");
            };
            match list.parse_args_with(Punctuated::<syn::Path, Token![,]>::parse_terminated) {
                Ok(derives) => {
                    for derive in &derives {
                        let derive = path_text(derive);
                        if !UNINSTRUMENTED_DERIVES.contains(&derive.as_str()) {
                            self.found(format!("the derive `{derive}`"));
                        }
                    }
                }
                Err(_) => self.found("a malformed `derive`"),
            }
        } else if !INERT.contains(&name.as_str()) {
            self.found(format!("the attribute `#[{name}]`"));
        }
    }
}

impl<'ast> Visit<'ast> for Executable {
    fn visit_attribute(&mut self, attribute: &'ast Attribute) {
        self.check_meta(&attribute.meta);
    }

    fn visit_item(&mut self, item: &'ast Item) {
        match item {
            Item::Fn(_) => self.found("a function body"),
            Item::Verbatim(_) => self.found("unparsed item tokens"),
            _ => visit::visit_item(self, item),
        }
    }

    fn visit_impl_item(&mut self, item: &'ast ImplItem) {
        match item {
            ImplItem::Fn(_) => self.found("a method body"),
            ImplItem::Verbatim(_) => self.found("unparsed impl tokens"),
            _ => visit::visit_impl_item(self, item),
        }
    }

    fn visit_trait_item(&mut self, item: &'ast TraitItem) {
        match item {
            TraitItem::Fn(method) if method.default.is_some() => {
                self.found("a default method body")
            }
            TraitItem::Verbatim(_) => self.found("unparsed trait tokens"),
            _ => visit::visit_trait_item(self, item),
        }
    }

    fn visit_foreign_item(&mut self, item: &'ast ForeignItem) {
        match item {
            ForeignItem::Verbatim(_) => self.found("unparsed foreign tokens"),
            _ => visit::visit_foreign_item(self, item),
        }
    }

    fn visit_expr(&mut self, expr: &'ast Expr) {
        match expr {
            Expr::Closure(_) => self.found("a closure"),
            Expr::Async(_) => self.found("an async block"),
            Expr::Verbatim(_) => self.found("unparsed expression tokens"),
            _ => visit::visit_expr(self, expr),
        }
    }

    fn visit_type(&mut self, ty: &'ast Type) {
        match ty {
            Type::Verbatim(_) => self.found("unparsed type tokens"),
            _ => visit::visit_type(self, ty),
        }
    }

    fn visit_pat(&mut self, pat: &'ast Pat) {
        match pat {
            Pat::Verbatim(_) => self.found("unparsed pattern tokens"),
            _ => visit::visit_pat(self, pat),
        }
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        self.found(format!("a macro invocation `{}!`", path_text(&mac.path)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prove(source: &str) -> Result<RegionFree, String> {
        RegionFree::prove(
            &RepoPath::parse("crates/grax/src/decl.rs").expect("path"),
            source,
            3,
        )
    }

    #[test]
    fn declaration_only_files_are_region_free() {
        let source = r#"
            //! Module docs.
            #![allow(dead_code)]
            pub mod child;
            use std::collections::BTreeMap;
            extern crate alloc;
            /// A record.
            #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
            #[cfg_attr(feature = "serde", derive(serde::Serialize, Deserialize), serde(rename_all = "camelCase"))]
            #[repr(C)]
            pub struct Record { pub id: u64, pub names: BTreeMap<u32, String> }
            #[non_exhaustive]
            pub enum Kind { A = 1, B = 1 << 3 }
            pub union Bits { pub raw: u32, pub f: f32 }
            pub type Map = BTreeMap<u32, Record>;
            pub const LIMIT: usize = 4 * 1024;
            pub static NAMES: [&str; 2] = ["a", "b"];
            pub trait Store { const NAME: &'static str; type Key; fn get(&self, key: u64) -> Option<u64>; }
            impl Store for Record { const NAME: &'static str = "record"; type Key = u64; }
            extern "C" { fn external(x: i32) -> i32; }
            #[cfg(test)]
            mod tests_live_elsewhere;
        "#;
        let proven = prove(source).expect("declaration-only");
        assert_eq!(
            (proven.path().as_str(), proven.changed()),
            ("crates/grax/src/decl.rs", 3)
        );
    }

    #[test]
    fn executable_constructs_disprove_it() {
        for (source, why) in [
            ("fn f() {}", "a function body"),
            ("struct S; impl S { fn m(&self) {} }", "a method body"),
            ("trait T { fn d(&self) {} }", "a default method body"),
            ("static F: fn() -> u8 = || 1;", "a closure"),
            ("const C: u8 = { let f = async {}; 1 };", "an async block"),
            (
                "macro_rules! m { () => {} }",
                "macro invocation `macro_rules!`",
            ),
            (
                "const S: &str = concat!(\"a\", \"b\");",
                "macro invocation `concat!`",
            ),
            (
                "lazy_static::lazy_static! { static ref X: u8 = 1; }",
                "`lazy_static::lazy_static!`",
            ),
            ("#[tokio::main] struct S;", "the attribute `#[tokio::main]`"),
            (
                "#[cfg_attr(test, inventory::submit)] struct S;",
                "`#[inventory::submit]`",
            ),
            ("#[cfg_attr(test)] struct S;", "a malformed `cfg_attr`"),
            ("#[cfg_attr = \"x\"] struct S;", "a malformed `cfg_attr`"),
            ("#[cfg(test)] mod tests { fn t() {} }", "a function body"),
            ("const _: () = { fn f() {} };", "a function body"),
            ("struct S; impl S { m!(); }", "macro invocation `m!`"),
            (
                "#[derive(derive_builder::Builder)] struct S<T>(T);",
                "the derive `derive_builder::Builder`",
            ),
            (
                "#[cfg_attr(feature = \"b\", derive(Builder))] struct S;",
                "the derive `Builder`",
            ),
            ("#[derive = \"Debug\"] struct S;", "a malformed `derive`"),
            ("struct S {", "does not parse"),
        ] {
            let error = prove(source).expect_err(source);
            assert!(error.contains(why), "{source}: {error}");
        }
    }
}
