//! `accepted_members()` is complete: it is read against the source, so a new decoder or member
//! cannot be left out, and every accepted member is one the fixtures emit.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use grax_wire::accepted_members;
use grax_wire::fixtures::{all_cases, FixtureEncoding};
use serde_json::Value;
use syn::visit::{self, Visit};

/// The calls which may hand a list on in a variable, by the variable's name.
const FORWARDED: [&str; 3] = ["permitted", "known", "takes"];

fn source_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read a source directory") {
        let path = entry.expect("a directory entry").path();
        if path.is_dir() {
            source_files(&path, out);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path);
        }
    }
}

fn literal(expr: &syn::Expr) -> Option<String> {
    match expr {
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(text),
            ..
        }) => Some(text.value()),
        _ => None,
    }
}

/// The name a path expression ends in, through `&` and a slice of it.
fn named(expr: &syn::Expr) -> Option<String> {
    match expr {
        syn::Expr::Reference(reference) => named(&reference.expr),
        syn::Expr::Index(index) => named(&index.expr),
        syn::Expr::Path(path) => path.path.segments.last().map(|s| s.ident.to_string()),
        _ => None,
    }
}

/// The member names one source file shows a decoder to accept, and the lists it passes that are
/// no named constant.
#[derive(Default)]
struct Found {
    texts: BTreeMap<String, String>,
    lists: Vec<Vec<syn::Expr>>,
    names: BTreeSet<String>,
    unnamed: Vec<String>,
}

impl Found {
    fn read(source: &str) -> Found {
        let file = syn::parse_file(source).expect("a source file parses");
        let mut found = Found::default();
        found.visit_file(&file);
        for list in std::mem::take(&mut found.lists) {
            for element in &list {
                let text = literal(element)
                    .or_else(|| named(element).and_then(|name| found.texts.get(&name).cloned()))
                    .expect("a member list holds names");
                found.names.insert(text);
            }
        }
        found
    }

    fn fields(&mut self, fields: &syn::Fields) {
        for field in fields {
            if let Some(name) = &field.ident {
                self.names.insert(name.to_string());
            }
        }
    }
}

fn binds(pat: &syn::Pat, name: &str) -> bool {
    match pat {
        syn::Pat::Ident(ident) => ident.ident == name,
        syn::Pat::Tuple(tuple) => tuple.elems.iter().any(|pat| binds(pat, name)),
        syn::Pat::Type(typed) => binds(&typed.pat, name),
        _ => false,
    }
}

struct Arrays<'a>(&'a mut Vec<Vec<syn::Expr>>);

impl<'ast> Visit<'ast> for Arrays<'_> {
    fn visit_expr_array(&mut self, array: &'ast syn::ExprArray) {
        self.0.push(array.elems.iter().cloned().collect());
    }
}

/// The text of the `#[serde(..)]` attributes, without spaces.
fn serde_words(attributes: &[syn::Attribute]) -> String {
    attributes
        .iter()
        .filter(|attribute| attribute.path().is_ident("serde"))
        .filter_map(|attribute| attribute.meta.require_list().ok())
        .map(|list| list.tokens.to_string().replace(' ', ""))
        .collect::<Vec<_>>()
        .join(",")
}

impl<'ast> Visit<'ast> for Found {
    fn visit_item_const(&mut self, item: &'ast syn::ItemConst) {
        let name = item.ident.to_string();
        if let Some(text) = literal(&item.expr) {
            if name.ends_with("_KEY") {
                self.names.insert(text.clone());
            }
            self.texts.insert(name, text);
        } else if name.ends_with("_MEMBERS") {
            let syn::Expr::Array(array) = &*item.expr else {
                panic!("{name} is not an array");
            };
            self.lists.push(array.elems.iter().cloned().collect());
        }
        visit::visit_item_const(self, item);
    }

    fn visit_item_struct(&mut self, item: &'ast syn::ItemStruct) {
        if serde_words(&item.attrs).contains("deny_unknown_fields") {
            self.fields(&item.fields);
        }
    }

    fn visit_item_enum(&mut self, item: &'ast syn::ItemEnum) {
        let words = serde_words(&item.attrs);
        if words.contains("deny_unknown_fields") {
            if let Some((_, tag)) = words.split_once("tag=\"") {
                let tag = tag.split('"').next().expect("a tag name");
                self.names.insert(tag.to_owned());
            }
            for variant in &item.variants {
                self.fields(&variant.fields);
            }
        }
    }

    /// An array bound to a name which a call hands on.
    fn visit_local(&mut self, local: &'ast syn::Local) {
        if let Some(init) = &local.init {
            if FORWARDED.iter().any(|name| binds(&local.pat, name)) {
                let mut arrays = Arrays(&mut self.lists);
                arrays.visit_expr(&init.expr);
            }
        }
        visit::visit_local(self, local);
    }

    fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
        if call.method == "get" {
            self.names.extend(call.args.iter().filter_map(literal));
        }
        visit::visit_expr_method_call(self, call);
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        let name = named(&call.func).unwrap_or_default();
        let list_taken = match name.as_str() {
            "only_members" | "entity_members" | "members" => call.args.iter().nth(1),
            _ => None,
        };
        if let Some(list) = list_taken {
            let fine = named(list).is_some_and(|list| {
                list.ends_with("_MEMBERS") || FORWARDED.contains(&list.as_str())
            });
            if !fine {
                self.unnamed.push(name.clone());
            }
        }
        if name.ends_with("member") || name == "string_array" {
            self.names.extend(call.args.iter().filter_map(literal));
        }
        visit::visit_expr_call(self, call);
    }
}

fn accepted() -> BTreeSet<String> {
    accepted_members().into_iter().map(str::to_owned).collect()
}

#[test]
fn every_member_a_decoder_names_is_accepted_members() {
    let mut files = Vec::new();
    source_files(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    let mut names = BTreeSet::new();
    for path in files {
        let source = std::fs::read_to_string(&path).expect("read a source file");
        let found = Found::read(&source);
        assert!(
            found.unnamed.is_empty(),
            "{}: a member list is not a `*_MEMBERS` constant in a call of {:?}",
            path.display(),
            found.unnamed
        );
        names.extend(found.names);
    }
    let accepted = accepted();
    let missing: Vec<_> = names.difference(&accepted).collect();
    assert!(missing.is_empty(), "not in accepted_members(): {missing:?}");
    let unread: Vec<_> = accepted.difference(&names).collect();
    assert!(unread.is_empty(), "no decoder names: {unread:?}");
}

#[test]
fn the_source_reading_finds_each_way_a_member_is_named() {
    let found = Found::read(
        r#"
        const V: &str = "from_const";
        const A_MEMBERS: [&str; 2] = [V, "listed"];
        const B_KEY: &str = "keyed";
        #[serde(deny_unknown_fields)]
        struct S { field: u8 }
        #[serde(tag = "tagged", deny_unknown_fields)]
        enum E { One { inner: u8 } }
        struct Lax { ignored: u8 }
        fn f() {
            u64_member(&m, "read");
            only_members(&m, &A_MEMBERS, "text");
            only_members(&m, &["inline"], "text");
            let takes: &[&str] = match f { _ => &["taken", V] };
            let (value, known): (u8, &[&str]) = (0, &["known"]);
            let other = ["not_a_member"];
            m.get("got");
        }
        "#,
    );
    let names = [
        "field",
        "from_const",
        "got",
        "inner",
        "known",
        "keyed",
        "listed",
        "read",
        "tagged",
        "taken",
    ];
    assert_eq!(found.names, names.map(String::from).into());
    assert_eq!(found.unnamed, ["only_members"]);
}

fn emitted(value: &Value, out: &mut BTreeSet<String>) {
    match value {
        Value::Object(members) => {
            for (name, value) in members {
                out.insert(name.clone());
                emitted(value, out);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| emitted(item, out)),
        _ => {}
    }
}

#[test]
fn every_accepted_member_is_emitted_by_a_fixture() {
    let mut names = BTreeSet::new();
    for case in all_cases() {
        if case.encoding != FixtureEncoding::Json {
            continue;
        }
        let text = std::str::from_utf8(&case.bytes).expect("a JSON case is text");
        let lines: Vec<&str> = if case.path.ends_with(".ndjson") {
            text.lines().collect()
        } else {
            vec![text]
        };
        for line in lines {
            let value = serde_json::from_str(line);
            let value = value.unwrap_or_else(|error| panic!("{}: {error}", case.id));
            emitted(&value, &mut names);
        }
    }
    let never: Vec<_> = accepted()
        .into_iter()
        .filter(|name| !names.contains(name))
        .collect();
    assert!(never.is_empty(), "accepted but never emitted: {never:?}");
}
