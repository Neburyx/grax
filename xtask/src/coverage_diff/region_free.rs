//! S16: the syntax proof that a changed production file absent from the export has no code of its
//! own. A file is declaration-only when its syntax tree holds no function or method body, no
//! closure or async block, no macro invocation (`macro_rules!` included), no unparsed tokens, and
//! no attribute outside a fixed inert set. `derive` is accepted only for derives whose output is
//! marked `#[automatically_derived]` (std's built-ins and serde's), which rustc does not
//! instrument; any other derive disproves the claim, as does anything the visitor cannot vouch for.

use std::collections::BTreeSet;

use proc_macro2::Span;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::visit::{self, Visit};
use syn::{
    Attribute, Expr, ForeignItem, ImplItem, Item, Meta, Pat, Signature, Token, TraitItem, Type,
    Visibility,
};

use super::path_identity::RepoPath;
use super::test_only::cfg_requires_test;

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

/// S23 (owner ruling D1): a changed production file absent from the export is either proven
/// region-free, or counted: its added lines inside executable constructs are uncovered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Absent {
    RegionFree(RegionFree),
    Counted(Counted),
}

/// An absent file that is not declaration-only; constructed only by `examine_absent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Counted {
    path: RepoPath,
    reason: String,
    counted: Vec<u32>,
    not_counted: Vec<u32>,
}

impl Counted {
    pub fn path(&self) -> &RepoPath {
        &self.path
    }

    /// Why the file is not declaration-only.
    pub fn reason(&self) -> &str {
        &self.reason
    }

    /// Added lines inside executable constructs: counted as uncovered.
    pub fn counted(&self) -> &[u32] {
        &self.counted
    }

    /// Added lines outside every executable construct.
    pub fn not_counted(&self) -> &[u32] {
        &self.not_counted
    }
}

/// Region-free, or counted; `Err` when the source does not parse or holds unparsed tokens outside
/// the counted spans, so its executable lines cannot be known.
pub fn examine_absent(
    path: &RepoPath,
    source: &str,
    added: &BTreeSet<u32>,
) -> Result<Absent, String> {
    let file = syn::parse_file(source)
        .map_err(|error| format!("`{path}` does not parse as Rust: {error}"))?;
    let mut finder = Executable(None);
    finder.visit_file(&file);
    let Some(what) = finder.0 else {
        return Ok(Absent::RegionFree(RegionFree {
            path: path.clone(),
            changed: added.len(),
        }));
    };
    let mut spans = ExecutableLines::default();
    if !cfg_requires_test(&file.attrs) {
        spans.visit_file(&file);
    }
    if let Some(what) = spans.verbatim {
        return Err(format!(
            "`{path}` holds {what}, so its executable lines cannot be counted"
        ));
    }
    let (counted, not_counted): (Vec<u32>, Vec<u32>) =
        added.iter().partition(|line| spans.lines.contains(line));
    Ok(Absent::Counted(Counted {
        path: path.clone(),
        reason: format!("not declaration-only: it has {what}"),
        counted,
        not_counted,
    }))
}

/// Whether the attribute is non-inert (S16's check).
fn attribute_executable(attribute: &Attribute) -> bool {
    let mut checker = Executable(None);
    checker.check_meta(&attribute.meta);
    checker.0.is_some()
}

/// Lines inside every construct S16 treats as executable (`span-locations` line numbers).
#[derive(Default)]
struct ExecutableLines {
    lines: BTreeSet<u32>,
    verbatim: Option<&'static str>,
}

impl ExecutableLines {
    fn add(&mut self, start: Span, end: Span) {
        let (first, last) = (start.start().line, end.end().line);
        for line in first..=last.max(first) {
            if let Ok(line) = u32::try_from(line) {
                self.lines.insert(line);
            }
        }
    }

    /// From the signature's first token (visibility included, outer attributes excluded).
    fn signature_start(vis: &Visibility, sig: &Signature) -> Span {
        match vis {
            Visibility::Inherited => sig.span(),
            _ => vis.span(),
        }
    }

    /// An item carrying a non-inert attribute counts from that attribute to the item's end.
    fn attributed(&mut self, attrs: &[Attribute], end: Span) {
        if let Some(first) = attrs.iter().find(|attr| attribute_executable(attr)) {
            self.add(first.span(), end);
        }
    }

    fn verbatim(&mut self, what: &'static str) {
        self.verbatim.get_or_insert(what);
    }
}

impl<'ast> Visit<'ast> for ExecutableLines {
    fn visit_attribute(&mut self, attribute: &'ast Attribute) {
        if attribute_executable(attribute) {
            self.add(attribute.span(), attribute.span());
        }
    }

    fn visit_item(&mut self, item: &'ast Item) {
        let attrs: &[Attribute] = match item {
            Item::Const(i) => &i.attrs,
            Item::Enum(i) => &i.attrs,
            Item::ExternCrate(i) => &i.attrs,
            Item::Fn(i) => &i.attrs,
            Item::ForeignMod(i) => &i.attrs,
            Item::Impl(i) => &i.attrs,
            Item::Macro(i) => &i.attrs,
            Item::Mod(i) => &i.attrs,
            Item::Static(i) => &i.attrs,
            Item::Struct(i) => &i.attrs,
            Item::Trait(i) => &i.attrs,
            Item::TraitAlias(i) => &i.attrs,
            Item::Type(i) => &i.attrs,
            Item::Union(i) => &i.attrs,
            Item::Use(i) => &i.attrs,
            _ => &[],
        };
        if cfg_requires_test(attrs) {
            return;
        }
        self.attributed(attrs, item.span());
        match item {
            Item::Fn(function) => {
                let start = Self::signature_start(&function.vis, &function.sig);
                self.add(start, function.block.brace_token.span.close());
            }
            Item::Verbatim(_) => self.verbatim("unparsed item tokens"),
            _ => visit::visit_item(self, item),
        }
    }

    fn visit_impl_item(&mut self, item: &'ast ImplItem) {
        let attrs: &[Attribute] = match item {
            ImplItem::Const(i) => &i.attrs,
            ImplItem::Fn(i) => &i.attrs,
            ImplItem::Type(i) => &i.attrs,
            ImplItem::Macro(i) => &i.attrs,
            _ => &[],
        };
        if cfg_requires_test(attrs) {
            return;
        }
        self.attributed(attrs, item.span());
        match item {
            ImplItem::Fn(method) => {
                let start = Self::signature_start(&method.vis, &method.sig);
                self.add(start, method.block.brace_token.span.close());
            }
            ImplItem::Verbatim(_) => self.verbatim("unparsed impl tokens"),
            _ => visit::visit_impl_item(self, item),
        }
    }

    fn visit_trait_item(&mut self, item: &'ast TraitItem) {
        let attrs: &[Attribute] = match item {
            TraitItem::Const(i) => &i.attrs,
            TraitItem::Fn(i) => &i.attrs,
            TraitItem::Type(i) => &i.attrs,
            TraitItem::Macro(i) => &i.attrs,
            _ => &[],
        };
        if cfg_requires_test(attrs) {
            return;
        }
        self.attributed(attrs, item.span());
        match item {
            TraitItem::Fn(method) => match &method.default {
                Some(body) => self.add(method.sig.span(), body.brace_token.span.close()),
                None => visit::visit_trait_item(self, item),
            },
            TraitItem::Verbatim(_) => self.verbatim("unparsed trait tokens"),
            _ => visit::visit_trait_item(self, item),
        }
    }

    fn visit_foreign_item(&mut self, item: &'ast ForeignItem) {
        let attrs: &[Attribute] = match item {
            ForeignItem::Fn(i) => &i.attrs,
            ForeignItem::Static(i) => &i.attrs,
            ForeignItem::Type(i) => &i.attrs,
            ForeignItem::Macro(i) => &i.attrs,
            _ => &[],
        };
        self.attributed(attrs, item.span());
        match item {
            ForeignItem::Verbatim(_) => self.verbatim("unparsed foreign tokens"),
            _ => visit::visit_foreign_item(self, item),
        }
    }

    fn visit_expr(&mut self, expr: &'ast Expr) {
        match expr {
            Expr::Closure(_) | Expr::Async(_) => {
                let span = expr.span();
                self.add(span, span);
            }
            Expr::Verbatim(_) => self.verbatim("unparsed expression tokens"),
            _ => visit::visit_expr(self, expr),
        }
    }

    fn visit_type(&mut self, ty: &'ast Type) {
        match ty {
            Type::Verbatim(_) => self.verbatim("unparsed type tokens"),
            _ => visit::visit_type(self, ty),
        }
    }

    fn visit_pat(&mut self, pat: &'ast Pat) {
        match pat {
            Pat::Verbatim(_) => self.verbatim("unparsed pattern tokens"),
            _ => visit::visit_pat(self, pat),
        }
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let start = mac
            .path
            .segments
            .first()
            .map_or_else(|| mac.path.span(), |segment| segment.ident.span());
        let start = mac.path.leading_colon.map_or(start, |colon| colon.spans[0]);
        self.add(start, mac.delimiter.span().close());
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

    fn lines_of(source: &str, added: &[u32]) -> Result<(Vec<u32>, Vec<u32>), String> {
        let path = RepoPath::parse("crates/grax/src/x.rs").expect("path");
        match examine_absent(&path, source, &added.iter().copied().collect())? {
            Absent::Counted(counted) => {
                assert_eq!(counted.path(), &path);
                assert!(counted
                    .reason()
                    .starts_with("not declaration-only: it has "));
                Ok((counted.counted().to_vec(), counted.not_counted().to_vec()))
            }
            Absent::RegionFree(_) => Err("region-free".to_owned()),
        }
    }

    #[test]
    fn executable_lines_follow_the_constructs() {
        let all: Vec<u32> = (1..=40).collect();
        let source = "\
/// Docs are not counted.
#[inline]
pub fn generic<T: Clone>(value: T) -> T {
    // inside: counted
    value.clone()
}
pub struct S;
impl S {
    #[must_use]
    pub(crate) fn method<U: Copy>(&self, u: U) -> U {
        u
    }
}
pub trait T {
    fn sig_only(&self);
    fn with_default(&self) {}
}
pub static F: fn() -> u8 = || 1;
foo! {
    anything
}
#[derive(Debug, Error)]
pub enum E {
    #[error(\"x\")]
    X,
}
#[cfg(test)]
mod tests {
    fn t() {}
}
pub const C: u8 = 1;
";
        let (counted, not_counted) = lines_of(source, &all).expect("counted");
        // `#[inline]` is not inert, so `generic` counts from the attribute (line 2); docs (1),
        // the struct, the impl header, `#[must_use]` (inert), the trait signature-only method,
        // the `cfg(test)` module and the const are not counted.
        let expected: Vec<u32> = [
            2, 3, 4, 5, 6, 10, 11, 12, 16, 18, 19, 20, 21, 22, 23, 24, 25, 26,
        ]
        .to_vec();
        assert_eq!(counted, expected);
        let rest: Vec<u32> = all
            .iter()
            .copied()
            .filter(|l| !expected.contains(l))
            .collect();
        assert_eq!(not_counted, rest);
        // Overlap (a closure inside a function) is counted once; only added lines are reported.
        let nested = "fn f() {\n    let g = || {\n        1\n    };\n}\n";
        assert_eq!(
            lines_of(nested, &[2, 3, 9]).expect("counted"),
            (vec![2, 3], vec![9])
        );
        // An attribute macro counts from the attribute to the end of the item.
        let attr = "pub struct A;\n#[tokio::main]\nasync fn main() {\n}\n";
        assert_eq!(
            lines_of(attr, &[1, 2, 3, 4]).expect("counted"),
            (vec![2, 3, 4], vec![1])
        );
        // A whole-file `#![cfg(test)]` with code counts nothing (and S22 excludes it earlier).
        assert_eq!(
            lines_of("#![cfg(test)]\nfn t() {}\n", &[1, 2]).expect("counted"),
            (vec![], vec![1, 2])
        );
        // Declaration-only stays region-free; unparsable is an error.
        assert_eq!(
            lines_of("pub struct S;\n", &[1]),
            Err("region-free".to_owned())
        );
        assert!(lines_of("fn {", &[1])
            .expect_err("parse")
            .contains("does not parse"));
        // Unparsed tokens outside every counted span: the lines cannot be known.
        let error = lines_of("fn f() {}\nmacro m() {}\n", &[1, 2]).expect_err("verbatim");
        assert!(error.contains("unparsed item tokens"), "{error}");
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
