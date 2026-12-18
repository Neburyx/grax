//! Source invariants J-1..J-7 of `grax-traverse` (crate-wide constraints): the in-crate
//! equivalents of the closed inventory's obligations
//! (`crates/grax-storage/tests/pins/closed_inventory.rs`), which cannot compile inside
//! Phase RESTORE, plus the manifest, `local_read` and counted-cursor rules.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

use syn::punctuated::Punctuated;
use syn::visit::Visit;

const ENGINE_NEEDLES: [&str; 4] = [
    concat!("re", "db"),
    concat!("storage", "_engine"),
    concat!("storage.grax", ".engine"),
    concat!("rocks", "db"),
];

const NORMAL_DEPENDENCIES: [&str; 4] = ["grax-core", "grax-storage", "grax-topology", "thiserror"];

const DEV_DEPENDENCIES: [&str; 3] = ["grax-testkit", "proptest", "syn"];

/// Banned as a dependency of any kind.
const FORBIDDEN: [&str; 8] = [
    "grax-index",
    "grax-wire",
    concat!("re", "db"),
    concat!("rocks", "db"),
    "tokio",
    "tracing",
    "grax-query",
    "grax",
];

/// J-7's list: every cursor- or stream-returning method of the consumed read traits (from
/// `IndexReadProduct`, `TopologyReadProduct`, `TraversalScanProduct` and `Topology`).
/// `pair` returns an owned `Vec` and is excluded. The list may only grow.
const J7_METHODS: [&str; 7] = [
    "label_cursor",
    "prop_index_cursor",
    "out_cursor",
    "in_cursor",
    "all_nodes_cursor",
    "neighbors",
    "edges_between",
];

/// The one module allowed to open cursors directly: it holds the counted helper (from V2).
const CURSOR_MODULE: &str = "cursor.rs";

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn closed_inventory() -> String {
    let path = crate_root().join("../grax-storage/tests/pins/closed_inventory.rs");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()))
}

struct LitStrs(Vec<String>);

impl<'ast> Visit<'ast> for LitStrs {
    fn visit_lit_str(&mut self, lit: &'ast syn::LitStr) {
        self.0.push(lit.value());
    }
}

/// Every string literal in the closed inventory's `const` named `name`; panics if the const is
/// missing or empty, so a renamed or emptied source never passes vacuously.
fn const_strings(inventory: &syn::File, name: &str) -> Vec<String> {
    let item = inventory
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Const(c) if c.ident == name => Some(c),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the closed inventory has no `const {name}`"));
    let mut strings = LitStrs(Vec::new());
    strings.visit_expr(&item.expr);
    assert!(
        !strings.0.is_empty(),
        "the closed inventory's `{name}` is empty"
    );
    strings.0
}

fn parsed_inventory() -> syn::File {
    syn::parse_file(&closed_inventory()).expect("the closed inventory parses")
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read directory `{}`: {e}", dir.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|e| panic!("failed to read an entry of `{}`: {e}", dir.display()))
            .path();
        if path.is_dir() {
            collect_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

fn sorted_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    collect_files(dir, &mut files);
    files.sort();
    files
}

fn collect_rs_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = sorted_files(dir);
    files.retain(|path| path.extension().is_some_and(|ext| ext == "rs"));
    files
}

fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn unraw(name: &str) -> String {
    name.strip_prefix("r#").unwrap_or(name).to_owned()
}

/// A fresh directory under the system temp dir, removed on drop (including during a panic).
struct TempTree(PathBuf);

impl TempTree {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "grax-traverse-inventory-{tag}-{}-{}-{nanos}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to create `{}`: {e}", dir.display()));
        Self(dir)
    }

    fn write(&self, rel: &str, text: &str) {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().expect("fixture file has a parent"))
            .expect("create fixture directory");
        std::fs::write(&path, text).expect("write fixture file");
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The closed inventory's module-graph directory model fused with its macro visitor: follows
/// inline and out-of-line `mod`s (flat, nested and `#[path]`) and checks every bang macro,
/// `#[cfg(test)]` code included.
struct SourceWalker<'a> {
    allowlist: &'a [String],
    dirs: Vec<(PathBuf, Option<String>)>,
    files: Vec<PathBuf>,
    visited: BTreeSet<PathBuf>,
    unrecognized: BTreeSet<(PathBuf, String)>,
    in_macro_rules_definition: bool,
}

impl SourceWalker<'_> {
    /// A flat file `x.rs` defers its `x/` segment until a child module needs it, as rustc does;
    /// a `#[path]` override resolves against the unfolded directory.
    fn children_dir(&self) -> PathBuf {
        let (dir, pending) = self.dirs.last().expect("walker has a root frame");
        match pending {
            Some(segment) => dir.join(segment),
            None => dir.clone(),
        }
    }

    fn enter(&mut self, file: PathBuf, dir: PathBuf, pending: Option<String>) {
        let text = std::fs::read_to_string(&file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed = syn::parse_file(&text)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        self.visited.insert(file.clone());
        self.files.push(file);
        self.dirs.push((dir, pending));
        self.visit_file(&parsed);
        self.dirs.pop();
        self.files.pop();
    }

    fn resolve(&self, attrs: &[syn::Attribute], name: &str) -> (PathBuf, PathBuf, Option<String>) {
        for attr in attrs {
            if let syn::Meta::NameValue(nv) = &attr.meta {
                if !nv.path.is_ident("path") {
                    continue;
                }
                if let syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(s),
                    ..
                }) = &nv.value
                {
                    let dir = &self.dirs.last().expect("walker has a root frame").0;
                    let resolved = dir.join(s.value());
                    assert!(
                        resolved.is_file(),
                        "`#[path]` on `mod {name};` names missing `{}`",
                        resolved.display()
                    );
                    let parent = resolved.parent().expect("file has a parent").to_path_buf();
                    return (resolved, parent, None);
                }
            }
        }
        let children = self.children_dir();
        let flat = children.join(format!("{name}.rs"));
        if flat.is_file() {
            return (flat, children, Some(name.to_owned()));
        }
        let nested = children.join(name).join("mod.rs");
        if nested.is_file() {
            return (nested, children.join(name), None);
        }
        panic!(
            "cannot resolve `mod {name};` to `{}` or `{}`",
            flat.display(),
            nested.display()
        );
    }
}

impl<'ast> Visit<'ast> for SourceWalker<'_> {
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        let name = unraw(&item.ident.to_string());
        if item.content.is_some() {
            let folded = self.children_dir().join(&name);
            self.dirs.push((folded, None));
            syn::visit::visit_item_mod(self, item);
            self.dirs.pop();
        } else {
            let (file, dir, pending) = self.resolve(&item.attrs, &name);
            self.enter(file, dir, pending);
        }
    }

    fn visit_item_macro(&mut self, item: &'ast syn::ItemMacro) {
        let was_definition = self.in_macro_rules_definition;
        self.in_macro_rules_definition = item.ident.is_some();
        syn::visit::visit_item_macro(self, item);
        self.in_macro_rules_definition = was_definition;
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        if !self.in_macro_rules_definition {
            if let Some(last) = mac.path.segments.last() {
                let name = unraw(&last.ident.to_string());
                if !self.allowlist.contains(&name) {
                    let file = self.files.last().expect("walker is inside a file").clone();
                    self.unrecognized.insert((file, name));
                }
            }
        }
        syn::visit::visit_macro(self, mac);
    }
}

struct SourceWalk {
    visited: BTreeSet<PathBuf>,
    unrecognized: BTreeSet<(String, String)>,
}

fn walk_src(src: &Path, allowlist: &[String]) -> SourceWalk {
    let mut walker = SourceWalker {
        allowlist,
        dirs: Vec::new(),
        files: Vec::new(),
        visited: BTreeSet::new(),
        unrecognized: BTreeSet::new(),
        in_macro_rules_definition: false,
    };
    walker.enter(src.join("lib.rs"), src.to_path_buf(), None);
    SourceWalk {
        unrecognized: walker
            .unrecognized
            .iter()
            .map(|(file, name)| (relative(src, file), name.clone()))
            .collect(),
        visited: walker.visited,
    }
}

/// The symmetric difference between the files the module graph from `lib.rs` visits and the `.rs`
/// files under `src`: an orphan, or a `#[path]` reaching outside `src`.
fn module_graph_mismatch(src: &Path) -> BTreeSet<String> {
    let visited = walk_src(src, &[]).visited;
    let on_disk: BTreeSet<PathBuf> = collect_rs_files(src).into_iter().collect();
    visited
        .symmetric_difference(&on_disk)
        .map(|file| relative(src, file))
        .collect()
}

/// The only manifest lines that may name an engine: the features that forward the backend
/// selection to `grax-storage`, and the `default` feature that enables one of them.
fn allowed_manifest_lines() -> [String; 3] {
    let feature = concat!("backend-", "re", "db");
    let second = concat!("backend-", "rocks", "db");
    [
        format!("default = [\"{feature}\"]"),
        format!("{feature} = [\"grax-storage/{feature}\"]"),
        format!("{second} = [\"grax-storage/{second}\"]"),
    ]
}

/// `(file, needle)` for every engine spelling found, ASCII-case-insensitively, under `root`. The
/// crate's own `Cargo.toml` is read without its allowed forwarding lines; every other line of
/// it, and every other file, is scanned in full.
fn engine_spellings(root: &Path) -> Vec<(String, &'static str)> {
    let mut hits = Vec::new();
    for file in sorted_files(root) {
        let mut bytes = std::fs::read(&file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        if relative(root, &file) == "Cargo.toml" {
            let allowed = allowed_manifest_lines();
            bytes = String::from_utf8_lossy(&bytes)
                .lines()
                .filter(|line| !allowed.iter().any(|allowed| allowed == line.trim()))
                .collect::<Vec<_>>()
                .join("\n")
                .into_bytes();
        }
        let bytes = bytes.to_ascii_lowercase();
        for needle in ENGINE_NEEDLES {
            if bytes
                .windows(needle.len())
                .any(|window| window == needle.as_bytes())
            {
                hits.push((relative(root, &file), needle));
            }
        }
    }
    hits
}

fn forbids_unsafe_code(file: &syn::File) -> bool {
    file.attrs.iter().any(|attr| {
        matches!(attr.style, syn::AttrStyle::Inner(_))
            && matches!(&attr.meta, syn::Meta::List(list)
                if list.path.is_ident("forbid") && list.tokens.to_string() == "unsafe_code")
    })
}

/// A minimal JSON tree: `serde_json` is not an allowed dev-dependency. Numbers keep
/// their source text because the manifest check never reads one.
#[derive(Debug, PartialEq)]
enum Json {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<Json>),
    Obj(Vec<(String, Json)>),
}

impl Json {
    fn get(&self, key: &str) -> &Json {
        self.as_obj()
            .iter()
            .find_map(|(k, v)| (k == key).then_some(v))
            .unwrap_or_else(|| panic!("JSON object has no `{key}`"))
    }

    fn as_obj(&self) -> &[(String, Json)] {
        match self {
            Json::Obj(fields) => fields,
            other => panic!("expected a JSON object, found {other:?}"),
        }
    }

    fn as_arr(&self) -> &[Json] {
        match self {
            Json::Arr(items) => items,
            other => panic!("expected a JSON array, found {other:?}"),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Json::Str(s) => s,
            other => panic!("expected a JSON string, found {other:?}"),
        }
    }

    fn strings(&self) -> Vec<String> {
        self.as_arr()
            .iter()
            .map(|s| s.as_str().to_owned())
            .collect()
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    at: usize,
}

fn parse_json(text: &str) -> Result<Json, String> {
    let mut parser = JsonParser {
        bytes: text.as_bytes(),
        at: 0,
    };
    let value = parser.value()?;
    parser.skip_whitespace();
    if parser.at != parser.bytes.len() {
        return Err(format!("trailing input at byte {}", parser.at));
    }
    Ok(value)
}

impl JsonParser<'_> {
    fn skip_whitespace(&mut self) {
        while matches!(self.bytes.get(self.at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn next(&mut self) -> Result<u8, String> {
        let byte = *self.bytes.get(self.at).ok_or("unexpected end of input")?;
        self.at += 1;
        Ok(byte)
    }

    fn expect(&mut self, byte: u8) -> Result<(), String> {
        self.skip_whitespace();
        match self.next()? {
            found if found == byte => Ok(()),
            found => Err(format!(
                "expected `{}`, found `{}` at byte {}",
                byte as char,
                found as char,
                self.at - 1
            )),
        }
    }

    fn literal(&mut self, word: &str, value: Json) -> Result<Json, String> {
        if self.bytes[self.at..].starts_with(word.as_bytes()) {
            self.at += word.len();
            Ok(value)
        } else {
            Err(format!("invalid literal at byte {}", self.at))
        }
    }

    fn value(&mut self) -> Result<Json, String> {
        self.skip_whitespace();
        match self.bytes.get(self.at).copied() {
            Some(b'{') => self.object(),
            Some(b'[') => self.array(),
            Some(b'"') => self.string().map(Json::Str),
            Some(b'n') => self.literal("null", Json::Null),
            Some(b't') => self.literal("true", Json::Bool(true)),
            Some(b'f') => self.literal("false", Json::Bool(false)),
            Some(b'-' | b'0'..=b'9') => Ok(self.number()),
            Some(other) => Err(format!(
                "unexpected `{}` at byte {}",
                other as char, self.at
            )),
            None => Err("unexpected end of input".to_owned()),
        }
    }

    fn number(&mut self) -> Json {
        let start = self.at;
        while matches!(
            self.bytes.get(self.at),
            Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
        ) {
            self.at += 1;
        }
        Json::Num(String::from_utf8_lossy(&self.bytes[start..self.at]).into_owned())
    }

    fn object(&mut self) -> Result<Json, String> {
        self.expect(b'{')?;
        let mut fields = Vec::new();
        self.skip_whitespace();
        if self.bytes.get(self.at) == Some(&b'}') {
            self.at += 1;
            return Ok(Json::Obj(fields));
        }
        loop {
            self.skip_whitespace();
            let key = self.string()?;
            self.expect(b':')?;
            fields.push((key, self.value()?));
            self.skip_whitespace();
            match self.next()? {
                b',' => {}
                b'}' => return Ok(Json::Obj(fields)),
                other => return Err(format!("expected `,` or `}}`, found `{}`", other as char)),
            }
        }
    }

    fn array(&mut self) -> Result<Json, String> {
        self.expect(b'[')?;
        let mut items = Vec::new();
        self.skip_whitespace();
        if self.bytes.get(self.at) == Some(&b']') {
            self.at += 1;
            return Ok(Json::Arr(items));
        }
        loop {
            items.push(self.value()?);
            self.skip_whitespace();
            match self.next()? {
                b',' => {}
                b']' => return Ok(Json::Arr(items)),
                other => return Err(format!("expected `,` or `]`, found `{}`", other as char)),
            }
        }
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let mut code = 0;
        for _ in 0..4 {
            let digit = (self.next()? as char)
                .to_digit(16)
                .ok_or("invalid `\\u` escape")?;
            code = code * 16 + digit;
        }
        Ok(code)
    }

    fn string(&mut self) -> Result<String, String> {
        self.expect(b'"')?;
        let mut out = Vec::new();
        loop {
            match self.next()? {
                b'"' => return String::from_utf8(out).map_err(|e| e.to_string()),
                b'\\' => {
                    let ch = match self.next()? {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => self.unicode_escape()?,
                        other => return Err(format!("invalid escape `\\{}`", other as char)),
                    };
                    out.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                }
                control @ 0..=0x1f => {
                    return Err(format!("raw control byte {control:#x} in a string"))
                }
                byte => out.push(byte),
            }
        }
    }

    /// The code point of a `\u` escape whose `\u` is already consumed, combining a surrogate pair.
    fn unicode_escape(&mut self) -> Result<char, String> {
        let high = self.hex4()?;
        let code = if (0xD800..0xDC00).contains(&high) {
            if self.next()? != b'\\' || self.next()? != b'u' {
                return Err("unpaired high surrogate".to_owned());
            }
            let low = self.hex4()?;
            if !(0xDC00..0xE000).contains(&low) {
                return Err("invalid low surrogate".to_owned());
            }
            0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00)
        } else {
            high
        };
        char::from_u32(code).ok_or_else(|| format!("invalid code point {code:#x}"))
    }
}

/// A dependency as declared in this crate's manifest; `kind` is `None` for a normal one.
struct Declared {
    name: String,
    kind: Option<String>,
    features: Vec<String>,
}

/// This crate's declared dependencies and features, from `cargo metadata` (the `grax-wire/tests/leaf.rs`
/// pattern; `--no-deps` lists declarations without resolving the graph).
fn declared_manifest() -> (Vec<Declared>, Vec<(String, Vec<String>)>) {
    let manifest = crate_root().join("Cargo.toml");
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--offline",
        ])
        .arg("--manifest-path")
        .arg(&manifest)
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).expect("cargo metadata prints UTF-8");
    let metadata = parse_json(&text).unwrap_or_else(|e| panic!("cargo metadata is not JSON: {e}"));
    let package = metadata
        .get("packages")
        .as_arr()
        .iter()
        .find(|package| package.get("name").as_str() == env!("CARGO_PKG_NAME"))
        .expect("this crate is a workspace member");
    let dependencies = package
        .get("dependencies")
        .as_arr()
        .iter()
        .map(|dependency| Declared {
            name: dependency.get("name").as_str().to_owned(),
            kind: match dependency.get("kind") {
                Json::Null => None,
                kind => Some(kind.as_str().to_owned()),
            },
            features: dependency.get("features").strings(),
        })
        .collect();
    let features = package
        .get("features")
        .as_obj()
        .iter()
        .map(|(name, enables)| (name.clone(), enables.strings()))
        .collect();
    (dependencies, features)
}

/// Every `.rs` file under `src` whose text calls `local_read`.
fn local_read_calls(src: &Path) -> Vec<String> {
    let needle = concat!("local_read", "(");
    collect_rs_files(src)
        .into_iter()
        .filter(|file| {
            std::fs::read_to_string(file)
                .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()))
                .contains(needle)
        })
        .map(|file| relative(src, &file))
        .collect()
}

struct CursorCalls<'a> {
    methods: &'a [&'a str],
    found: Vec<String>,
}

impl CursorCalls<'_> {
    fn check(&mut self, ident: &syn::Ident) {
        let name = unraw(&ident.to_string());
        if self.methods.contains(&name.as_str()) {
            self.found.push(name);
        }
    }
}

impl<'ast> Visit<'ast> for CursorCalls<'_> {
    fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
        self.check(&call.method);
        syn::visit::visit_expr_method_call(self, call);
    }

    /// Path forms, called or used as a value: `Trait::method`, `T::method`, `<R as Trait>::method`.
    /// A single-segment path is a free function, not a trait method.
    fn visit_expr_path(&mut self, path: &'ast syn::ExprPath) {
        if path.qself.is_some() || path.path.segments.len() >= 2 {
            if let Some(last) = path.path.segments.last() {
                self.check(&last.ident);
            }
        }
        syn::visit::visit_expr_path(self, path);
    }

    /// A bang-macro body that parses as comma-separated expressions is walked like code; any
    /// other body (`vec![x; n]`, item-like bodies, non-expression patterns) is not checked.
    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let parser = Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated;
        if let Ok(exprs) = mac.parse_body_with(parser) {
            // The parsed body does not live for `'ast`, so a nested visitor walks it.
            let mut inner = CursorCalls {
                methods: self.methods,
                found: Vec::new(),
            };
            exprs.iter().for_each(|expr| inner.visit_expr(expr));
            self.found.append(&mut inner.found);
        }
        syn::visit::visit_macro(self, mac);
    }
}

/// `(file, method)` for every method-call or path-form use of a method on `methods` in a `.rs` file
/// under `src`, except in the top-level cursor module.
fn uncounted_cursor_calls(src: &Path, methods: &[&str]) -> Vec<(String, String)> {
    let mut hits = Vec::new();
    for file in collect_rs_files(src) {
        let path = relative(src, &file);
        if path == CURSOR_MODULE {
            continue;
        }
        let text = std::fs::read_to_string(&file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        let parsed = syn::parse_file(&text)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut calls = CursorCalls {
            methods,
            found: Vec::new(),
        };
        calls.visit_file(&parsed);
        hits.extend(calls.found.into_iter().map(|method| (path.clone(), method)));
    }
    hits
}

#[test]
fn j1_src_macro_invocations_are_on_the_closed_inventory_allowlist() {
    let allowlist = const_strings(&parsed_inventory(), "KNOWN_MACRO_INVOCATIONS");
    let walk = walk_src(&crate_root().join("src"), &allowlist);
    assert!(
        walk.unrecognized.is_empty(),
        "macro invocations not on KNOWN_MACRO_INVOCATIONS: {:?}",
        walk.unrecognized
    );
}

#[test]
fn j2_src_module_graph_reaches_exactly_the_rs_files() {
    let mismatch = module_graph_mismatch(&crate_root().join("src"));
    assert!(
        mismatch.is_empty(),
        "module graph visits differ from the .rs files under src/: {mismatch:?}"
    );
}

#[test]
fn j3_no_engine_spelling_under_the_crate() {
    let hits = engine_spellings(&crate_root());
    assert!(hits.is_empty(), "engine spellings found: {hits:?}");
}

#[test]
fn j4_lib_rs_forbids_unsafe_code() {
    let path = crate_root().join("src/lib.rs");
    let text = std::fs::read_to_string(&path).expect("read src/lib.rs");
    let parsed = syn::parse_file(&text).expect("src/lib.rs parses");
    assert!(
        forbids_unsafe_code(&parsed),
        "src/lib.rs lacks #![forbid(unsafe_code)]"
    );
}

#[test]
fn j5_manifest_is_exactly_the_ov3_manifest() {
    let (dependencies, features) = declared_manifest();
    let names_of = |kind: Option<&str>| -> BTreeSet<&str> {
        dependencies
            .iter()
            .filter(|d| d.kind.as_deref() == kind)
            .map(|d| d.name.as_str())
            .collect()
    };
    assert_eq!(names_of(None), BTreeSet::from(NORMAL_DEPENDENCIES));
    assert_eq!(names_of(Some("dev")), BTreeSet::from(DEV_DEPENDENCIES));
    assert_eq!(
        dependencies.len(),
        NORMAL_DEPENDENCIES.len() + DEV_DEPENDENCIES.len(),
        "a dependency of another kind, or a duplicate, is declared"
    );

    // Exactly these two: `extra-traits` would let a scanner lean on syn's `Debug`/`PartialEq`.
    let mut syn_features = dependencies
        .iter()
        .find(|d| d.name == "syn")
        .expect("syn is declared")
        .features
        .clone();
    syn_features.sort();
    assert_eq!(syn_features, ["full", "visit"]);

    let feature = concat!("backend-", "re", "db");
    let second = concat!("backend-", "rocks", "db");
    let expected_features: BTreeMap<String, Vec<String>> = BTreeMap::from([
        ("control-test".to_owned(), Vec::new()),
        ("default".to_owned(), vec![feature.to_owned()]),
        (feature.to_owned(), vec![format!("grax-storage/{feature}")]),
        (second.to_owned(), vec![format!("grax-storage/{second}")]),
    ]);
    assert_eq!(
        features.into_iter().collect::<BTreeMap<_, _>>(),
        expected_features
    );

    for dependency in &dependencies {
        assert!(
            !dependency.features.iter().any(|f| f == "fault-injection"),
            "`{}` requests fault-injection",
            dependency.name
        );
    }
    assert_eq!(
        forbidden_dependencies(&dependencies),
        Vec::<&str>::new(),
        "forbidden dependencies"
    );
}

/// The declared dependencies that [`FORBIDDEN`] bans, of any kind.
fn forbidden_dependencies(dependencies: &[Declared]) -> Vec<&str> {
    dependencies
        .iter()
        .map(|dependency| dependency.name.as_str())
        .filter(|name| FORBIDDEN.contains(name))
        .collect()
}

#[test]
fn forbidden_dependency_list_rejects_a_planted_engine() {
    let declared = |name: &str, kind: Option<&str>| Declared {
        name: name.to_owned(),
        kind: kind.map(str::to_owned),
        features: Vec::new(),
    };
    for engine in [concat!("re", "db"), concat!("rocks", "db")] {
        for kind in [None, Some("dev"), Some("build")] {
            let planted = [declared("grax-core", None), declared(engine, kind)];
            assert_eq!(forbidden_dependencies(&planted), [engine], "{kind:?}");
        }
    }
}

#[test]
fn j6_no_local_read_call_under_src() {
    let hits = local_read_calls(&crate_root().join("src"));
    assert!(hits.is_empty(), "local_read calls under src/: {hits:?}");
}

#[test]
fn j7_no_uncounted_cursor_call_under_src() {
    let hits = uncounted_cursor_calls(&crate_root().join("src"), &J7_METHODS);
    assert!(
        hits.is_empty(),
        "cursor-opening calls outside src/{CURSOR_MODULE}: {hits:?}"
    );
}

fn module_fixture() -> TempTree {
    let tree = TempTree::new("modules");
    tree.write(
        "lib.rs",
        "mod flat;\nmod nested;\n#[path = \"elsewhere/renamed.rs\"]\nmod renamed;\n\
         pub fn f() { println!(\"x\"); }\n\
         pub struct S;\nimpl S {\n    pub fn m() {\n        fn inner() { std::dbg!(2); }\n        inner();\n    }\n}\n",
    );
    tree.write(
        "flat.rs",
        "mod child;\n#[cfg(test)]\nmod tests {\n    fn t() { dbg!(1); }\n}\n",
    );
    tree.write("flat/child.rs", "pub fn c() -> Vec<u8> { vec![1] }\n");
    tree.write("nested/mod.rs", "mod leaf;\n");
    tree.write(
        "nested/leaf.rs",
        "macro_rules! helper { () => { println!() }; }\n\
         pub fn g() -> String { format!(\"x\") }\n",
    );
    tree.write("elsewhere/renamed.rs", "pub fn r() { assert!(true); }\n");
    tree
}

#[test]
fn j1_self_test() {
    let allowlist = const_strings(&parsed_inventory(), "KNOWN_MACRO_INVOCATIONS");
    let tree = module_fixture();
    let walk = walk_src(&tree.0, &allowlist);
    let expected: BTreeSet<(String, String)> =
        [("lib.rs", "println"), ("lib.rs", "dbg"), ("flat.rs", "dbg")]
            .into_iter()
            .map(|(file, name)| (file.to_owned(), name.to_owned()))
            .collect();
    assert_eq!(walk.unrecognized, expected);
    assert_eq!(
        walk.visited.into_iter().collect::<Vec<_>>(),
        collect_rs_files(&tree.0)
    );
}

#[test]
fn j2_self_test() {
    let tree = module_fixture();
    assert!(module_graph_mismatch(&tree.0).is_empty());
    tree.write("orphan.rs", "pub fn o() {}\n");
    assert_eq!(
        module_graph_mismatch(&tree.0),
        BTreeSet::from(["orphan.rs".to_owned()])
    );

    let escaping = TempTree::new("escape");
    escaping.write("src/lib.rs", "#[path = \"../outside.rs\"]\nmod outside;\n");
    escaping.write("outside.rs", "pub fn o() {}\n");
    assert_eq!(
        module_graph_mismatch(&escaping.0.join("src")),
        BTreeSet::from(["../outside.rs".to_owned()])
    );
}

#[test]
fn j3_self_test() {
    let tree = TempTree::new("engine");
    tree.write("clean.rs", "pub fn storage() {}\n");
    assert!(engine_spellings(&tree.0).is_empty());
    tree.write("planted.toml", concat!("name = \"Re", "DB\"\n"));
    tree.write(
        "key.rs",
        concat!("const K: &str = \"STORAGE", "_Engine\";\n"),
    );
    tree.write("dotted.md", concat!("storage.grax", ".engine = x\n"));
    tree.write("second.rs", concat!("use Rocks", "DB;\n"));
    let mut hits = engine_spellings(&tree.0);
    hits.sort();
    assert_eq!(
        hits,
        [
            ("dotted.md".to_owned(), ENGINE_NEEDLES[2]),
            ("key.rs".to_owned(), ENGINE_NEEDLES[1]),
            ("planted.toml".to_owned(), ENGINE_NEEDLES[0]),
            ("second.rs".to_owned(), ENGINE_NEEDLES[3]),
        ]
    );
}

#[test]
fn j3_manifest_allows_only_the_forwarding_lines() {
    let allowed_lines = allowed_manifest_lines().join("\n");
    let manifest = |extra: &str| format!("[features]\n{allowed_lines}\n{extra}");

    let allowed = TempTree::new("manifest-allowed");
    allowed.write("Cargo.toml", &manifest(""));
    assert!(engine_spellings(&allowed.0).is_empty());

    for (extra, needle) in [
        (concat!("# selects Re", "dB\n"), ENGINE_NEEDLES[0]),
        (
            concat!("other = [\"grax-storage/backend-re", "db\"]\n"),
            ENGINE_NEEDLES[0],
        ),
        (concat!("# selects Rocks", "DB\n"), ENGINE_NEEDLES[3]),
        (
            concat!("other = [\"grax-storage/backend-rocks", "db\"]\n"),
            ENGINE_NEEDLES[3],
        ),
    ] {
        let planted = TempTree::new("manifest-planted");
        planted.write("Cargo.toml", &manifest(extra));
        assert_eq!(
            engine_spellings(&planted.0),
            [("Cargo.toml".to_owned(), needle)],
            "{extra}"
        );
    }

    // Only the crate's own manifest is exempt: the same lines elsewhere are still a hit.
    let nested = TempTree::new("manifest-nested");
    nested.write("sub/Cargo.toml", &manifest(""));
    assert_eq!(
        engine_spellings(&nested.0),
        [
            ("sub/Cargo.toml".to_owned(), ENGINE_NEEDLES[0]),
            ("sub/Cargo.toml".to_owned(), ENGINE_NEEDLES[3]),
        ]
    );
}

#[test]
fn j5_self_test() {
    let fixture = r#" {"a": [1, -2.5e-3, true, false, null, {}, []],
        "b": {"nested": {"deep": ["x"]}},
        "esc": "q\" s\\ f\/ \b\f\n\r\t \u00e9 \ud83d\ude00"} "#;
    let obj = |fields: Vec<(&str, Json)>| {
        Json::Obj(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
    };
    let expected = obj(vec![
        (
            "a",
            Json::Arr(vec![
                Json::Num("1".to_owned()),
                Json::Num("-2.5e-3".to_owned()),
                Json::Bool(true),
                Json::Bool(false),
                Json::Null,
                obj(vec![]),
                Json::Arr(vec![]),
            ]),
        ),
        (
            "b",
            obj(vec![(
                "nested",
                obj(vec![("deep", Json::Arr(vec![Json::Str("x".to_owned())]))]),
            )]),
        ),
        (
            "esc",
            Json::Str("q\" s\\ f/ \u{8}\u{c}\n\r\t \u{e9} \u{1F600}".to_owned()),
        ),
    ]);
    assert_eq!(parse_json(fixture), Ok(expected));
    for bad in [
        r#"{"a": 1} x"#,
        r#"["\q"]"#,
        r#"["unterminated"#,
        r#"["\ud83d"]"#,
        "[\"raw\ncontrol\"]",
    ] {
        assert!(parse_json(bad).is_err(), "accepted {bad:?}");
    }
}

#[test]
fn j6_self_test() {
    let tree = TempTree::new("local-read");
    tree.write("lib.rs", "mod ops;\npub fn f() {}\n");
    tree.write("ops/write.rs", "pub fn g() {}\n");
    assert!(local_read_calls(&tree.0).is_empty());
    tree.write(
        "ops/write.rs",
        concat!("pub fn g(w: &W) { let _ = w.local", "_read(); }\n"),
    );
    assert_eq!(local_read_calls(&tree.0), ["ops/write.rs"]);
}

/// Positive control: the real walk reaches the scan module, and the exempt cursor module holds
/// exactly the list-method calls J-7 lets through, one per opener.
#[test]
fn j7_positive_control() {
    let src = crate_root().join("src");
    let files: Vec<String> = collect_rs_files(&src)
        .iter()
        .map(|f| relative(&src, f))
        .collect();
    assert!(files.iter().any(|f| f == "scan.rs"), "walked: {files:?}");
    let mut calls = CursorCalls {
        methods: &J7_METHODS,
        found: Vec::new(),
    };
    calls.visit_file(&parse_src(CURSOR_MODULE));
    assert_eq!(
        calls.found,
        [
            "all_nodes_cursor",
            "label_cursor",
            "neighbors",
            "edges_between"
        ]
    );
}

#[test]
fn j7_self_test() {
    let method_call = "pub fn f(t: &T) { let _ = t.label_cursor(1, None); }\n";
    let path_call = "pub fn f(r: &R) { let _ = QueryReadProduct::all_nodes_cursor(r, None); }\n";
    let qself_call =
        "mod m { fn g(r: &R) { let _ = <R as IndexReadProduct>::prop_index_cursor(r, a, b, None); } }\n";
    let path_value = "pub fn f(ns: I) { let _ = ns.map(T::neighbors); }\n";
    let all = [method_call, path_call, qself_call, path_value].concat();

    let tree = TempTree::new("cursor-calls");
    tree.write("lib.rs", "pub fn free() { edges_between(1, 2); }\n");
    tree.write(CURSOR_MODULE, &all);
    assert!(
        uncounted_cursor_calls(&tree.0, &J7_METHODS).is_empty(),
        "the cursor module and single-segment free calls are not hits"
    );
    tree.write("a_method.rs", method_call);
    tree.write("b_path.rs", path_call);
    tree.write("ops/c_qself.rs", qself_call);
    tree.write("ops/d_value.rs", path_value);
    assert_eq!(
        uncounted_cursor_calls(&tree.0, &J7_METHODS),
        [
            ("a_method.rs".to_owned(), "label_cursor".to_owned()),
            ("b_path.rs".to_owned(), "all_nodes_cursor".to_owned()),
            ("ops/c_qself.rs".to_owned(), "prop_index_cursor".to_owned()),
            ("ops/d_value.rs".to_owned(), "neighbors".to_owned()),
        ]
    );
}

#[test]
fn j7_macro_body_self_test() {
    let in_vec = "pub fn f(t: &T) { let _ = vec![t.neighbors(n, d, None)]; }\n";
    let in_assert = "pub fn f(r: &R) { assert!(r.label_cursor(1, None).is_ok()); }\n";
    let nested = "fn t(t: &T) { assert!(matches!(t.edges_between(a, b, d, None), Ok(_))); }\n";
    let residual = "pub fn f(t: &T) { let _ = vec![t.neighbors(n, d, None); 2]; }\n";

    let tree = TempTree::new("macro-bodies");
    tree.write(CURSOR_MODULE, &[in_vec, in_assert, nested].concat());
    tree.write("residual.rs", residual);
    assert!(
        uncounted_cursor_calls(&tree.0, &J7_METHODS).is_empty(),
        "the cursor module is exempt, and a `[x; n]` body is the recorded residual"
    );
    tree.write("a_vec.rs", in_vec);
    tree.write("b_assert.rs", in_assert);
    tree.write("c_nested.rs", nested);
    assert_eq!(
        uncounted_cursor_calls(&tree.0, &J7_METHODS),
        [
            ("a_vec.rs".to_owned(), "neighbors".to_owned()),
            ("b_assert.rs".to_owned(), "label_cursor".to_owned()),
            ("c_nested.rs".to_owned(), "edges_between".to_owned()),
        ]
    );
}

/// The test-only gate every live-cursor item carries, tokens without whitespace.
const CURSOR_GATE: &str = "any(test,feature=\"control-test\")";

fn item_attrs(item: &syn::Item) -> &[syn::Attribute] {
    match item {
        syn::Item::Const(i) => &i.attrs,
        syn::Item::Enum(i) => &i.attrs,
        syn::Item::ExternCrate(i) => &i.attrs,
        syn::Item::Fn(i) => &i.attrs,
        syn::Item::ForeignMod(i) => &i.attrs,
        syn::Item::Impl(i) => &i.attrs,
        syn::Item::Macro(i) => &i.attrs,
        syn::Item::Mod(i) => &i.attrs,
        syn::Item::Static(i) => &i.attrs,
        syn::Item::Struct(i) => &i.attrs,
        syn::Item::Trait(i) => &i.attrs,
        syn::Item::TraitAlias(i) => &i.attrs,
        syn::Item::Type(i) => &i.attrs,
        syn::Item::Union(i) => &i.attrs,
        syn::Item::Use(i) => &i.attrs,
        _ => &[],
    }
}

fn item_label(item: &syn::Item) -> String {
    match item {
        syn::Item::Fn(i) => format!("fn {}", i.sig.ident),
        syn::Item::Struct(i) => format!("struct {}", i.ident),
        syn::Item::Enum(i) => format!("enum {}", i.ident),
        syn::Item::Mod(i) => format!("mod {}", i.ident),
        syn::Item::Static(i) => format!("static {}", i.ident),
        syn::Item::Const(i) => format!("const {}", i.ident),
        syn::Item::Impl(_) => "impl".to_owned(),
        syn::Item::Use(_) => "use".to_owned(),
        syn::Item::Macro(_) => "macro".to_owned(),
        _ => "item".to_owned(),
    }
}

fn cfg_is(attrs: &[syn::Attribute], wanted: &str) -> bool {
    attrs.iter().any(|attr| {
        matches!(&attr.meta, syn::Meta::List(list)
            if list.path.is_ident("cfg") && list.tokens.to_string().replace(' ', "") == wanted)
    })
}

fn carries_cursor_gate(attrs: &[syn::Attribute]) -> bool {
    cfg_is(attrs, CURSOR_GATE)
}

struct IdentFinder<'a> {
    ident: &'a str,
    found: bool,
}

impl<'ast> Visit<'ast> for IdentFinder<'_> {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.found |= ident == self.ident;
    }
}

/// Whether `ty` names `ident` anywhere (so `Result<Counted<X>, E>` names `Counted`).
fn type_names(ty: &syn::Type, ident: &str) -> bool {
    let mut finder = IdentFinder {
        ident,
        found: false,
    };
    finder.visit_type(ty);
    finder.found
}

/// The counted helper set, defined by rule so later openers join it without
/// editing the pin: `struct Counted`, its `impl`s, and any `pub(crate) fn` whose return type names
/// `Counted`; plus the helpers' own imports ([`is_helper_use`]).
fn is_helper_item(item: &syn::Item) -> bool {
    match item {
        syn::Item::Struct(s) => s.ident == "Counted",
        syn::Item::Impl(i) => matches!(&*i.self_ty, syn::Type::Path(p)
            if p.path.segments.last().is_some_and(|seg| seg.ident == "Counted")),
        syn::Item::Fn(f) => {
            matches!(&f.vis, syn::Visibility::Restricted(r) if r.path.is_ident("crate"))
                && matches!(&f.sig.output, syn::ReturnType::Type(_, ty) if type_names(ty, "Counted"))
        }
        _ => false,
    }
}

/// Every identifier an item names.
struct IdentNames(BTreeSet<String>);

impl<'ast> Visit<'ast> for IdentNames {
    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        self.0.insert(ident.to_string());
    }
}

/// The names a `use` tree brings into scope (a rename's alias; a glob imports `*`, which no item
/// names).
fn use_leaves(tree: &syn::UseTree, leaves: &mut Vec<String>) {
    match tree {
        syn::UseTree::Path(p) => use_leaves(&p.tree, leaves),
        syn::UseTree::Name(n) => leaves.push(n.ident.to_string()),
        syn::UseTree::Rename(r) => leaves.push(r.rename.to_string()),
        syn::UseTree::Glob(_) => leaves.push("*".to_owned()),
        syn::UseTree::Group(g) => g.items.iter().for_each(|t| use_leaves(t, leaves)),
    }
}

/// A helper's own import (V2 p1 N4): a `use` rooted at `grax_core`, `grax_storage` or
/// `grax_topology` whose every name is named by a helper item (`helper_names`).
fn is_helper_use(item: &syn::Item, helper_names: &BTreeSet<String>) -> bool {
    let syn::Item::Use(u) = item else {
        return false;
    };
    let mut leaves = Vec::new();
    use_leaves(&u.tree, &mut leaves);
    matches!(&u.tree, syn::UseTree::Path(p)
        if p.ident == "grax_core" || p.ident == "grax_storage" || p.ident == "grax_topology")
        && leaves.iter().all(|leaf| helper_names.contains(leaf))
}

/// Every item in `file` that would survive a build without `test` or `control-test` and is not a
/// helper item: it lacks the gate, is not the narrower `#[cfg(test)]` (the unit-test module), and
/// is outside the counted helper set and its imports.
fn ungated_items(file: &syn::File) -> Vec<String> {
    let mut names = IdentNames(BTreeSet::new());
    let helpers = file.items.iter().filter(|item| is_helper_item(item));
    helpers.for_each(|item| names.visit_item(item));
    file.items
        .iter()
        .filter(|item| {
            let attrs = item_attrs(item);
            !carries_cursor_gate(attrs)
                && !cfg_is(attrs, "test")
                && !is_helper_item(item)
                && !is_helper_use(item, &names.0)
        })
        .map(item_label)
        .collect()
}

/// Whether an item belongs to the counter: it names one of the counter's items, or is the
/// `thread_local!` holding its state.
fn is_counter_item(item: &syn::Item) -> bool {
    const COUNTER: [&str; 4] = [
        "LiveCursorGuard",
        "live_cursors",
        "sample_at_mutation",
        "take_mutation_samples",
    ];
    match item {
        syn::Item::Struct(s) => COUNTER.contains(&s.ident.to_string().as_str()),
        syn::Item::Fn(f) => COUNTER.contains(&f.sig.ident.to_string().as_str()),
        syn::Item::Impl(i) => type_names(&i.self_ty, "LiveCursorGuard"),
        syn::Item::Macro(m) => m.mac.path.is_ident("thread_local"),
        syn::Item::Use(u) => matches!(&u.tree, syn::UseTree::Path(p) if p.ident == "std"),
        _ => false,
    }
}

fn parse_src(name: &str) -> syn::File {
    let path = crate_root().join("src").join(name);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
    syn::parse_file(&text).unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", path.display()))
}

#[test]
fn cursor_rs_compiles_away_without_the_gate() {
    let cursor = parse_src(CURSOR_MODULE);
    let counter: Vec<_> = cursor.items.iter().filter(|i| is_counter_item(i)).collect();
    assert!(
        counter.len() >= 8,
        "expected the counter's uses, thread_local!, guard, impls and functions"
    );
    for item in counter {
        assert!(
            carries_cursor_gate(item_attrs(item)),
            "counter item `{}` lacks the gate",
            item_label(item)
        );
    }
    assert!(
        ungated_items(&cursor).is_empty(),
        "items in src/{CURSOR_MODULE} outside the gate and the helper set: {:?}",
        ungated_items(&cursor)
    );

    let counted = cursor
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Struct(s) if s.ident == "Counted" => Some(s),
            _ => None,
        })
        .expect("src/cursor.rs defines `Counted`");
    let guards: Vec<_> = counted
        .fields
        .iter()
        .filter(|f| type_names(&f.ty, "LiveCursorGuard"))
        .collect();
    assert_eq!(guards.len(), 1, "`Counted` holds exactly one guard");
    assert!(
        carries_cursor_gate(&guards[0].attrs),
        "the guard field compiles away without the gate"
    );

    let lib = parse_src("lib.rs");
    let liveness = lib
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Mod(m) if m.ident == "cursor_liveness" => Some(m),
            _ => None,
        })
        .expect("src/lib.rs declares `cursor_liveness`");
    assert!(matches!(liveness.vis, syn::Visibility::Public(_)));
    assert!(liveness.content.is_some(), "`cursor_liveness` is inline");
    assert!(carries_cursor_gate(&liveness.attrs));
}

#[test]
fn cursor_gate_self_test() {
    let planted = syn::parse_file(
        "#[cfg(any(test, feature = \"control-test\"))]\npub fn gated() {}\npub struct S;\n\
         #[cfg(any(test))]\npub fn test_only() {}\n\
         #[cfg(feature = \"control-test\")]\npub fn feature_only() {}\n\
         #[cfg(test)]\nmod tests {}\n#[cfg(not(test))]\npub fn not_test() {}\n\
         use grax_storage::StorageError;\nuse grax_core::Ext as X;\nuse grax_topology::Topology;\nuse std::sync::Arc;\n\
         pub(crate) struct Counted<C> { c: C }\nimpl<C: Iterator> Iterator for Counted<C> {}\n\
         pub(crate) fn label(r: &R) -> Result<Counted<X>, StorageError> {}\n\
         pub fn public_opener() -> Counted<X> {}\npub(crate) fn helperish() -> u8 {}\n",
    )
    .expect("fixture parses");
    // `Topology` is rooted at a helper crate but no helper names it, so it is not a helper import;
    // `Ext as X` is, because `label` names the alias.
    assert_eq!(
        ungated_items(&planted),
        [
            "struct S",
            "fn test_only",
            "fn feature_only",
            "fn not_test",
            "use",
            "use",
            "fn public_opener",
            "fn helperish",
        ]
    );
}

// ---- Control seam pin --------------------------------------------------------------------------

/// Every `control_test` path in the walked code (expression and type paths, `use` trees, and
/// expression-shaped macro bodies), counted as gated when an item, impl item or statement carrying
/// `CURSOR_GATE` encloses it; `#[cfg(test)]` items are not walked. A macro body that is not a
/// comma-separated expression list is not read here; the featureless compile is its check.
#[derive(Default)]
struct SeamPaths {
    depth: usize,
    gated: usize,
    ungated: Vec<String>,
}

impl SeamPaths {
    fn found(&mut self, path: String) {
        if self.depth > 0 {
            self.gated += 1;
        } else {
            self.ungated.push(path);
        }
    }

    fn under(&mut self, attrs: &[syn::Attribute], walk: impl FnOnce(&mut Self)) {
        if cfg_is(attrs, "test") {
            return;
        }
        let gated = usize::from(carries_cursor_gate(attrs));
        self.depth += gated;
        walk(self);
        self.depth -= gated;
    }
}

/// A statement's own attributes (an expression statement's are its expression's). A form not read
/// here counts as ungated, so the pin fails rather than passes.
fn stmt_attrs(stmt: &syn::Stmt) -> &[syn::Attribute] {
    match stmt {
        syn::Stmt::Local(l) => &l.attrs,
        syn::Stmt::Macro(m) => &m.attrs,
        syn::Stmt::Expr(syn::Expr::Call(c), _) => &c.attrs,
        syn::Stmt::Expr(syn::Expr::MethodCall(m), _) => &m.attrs,
        _ => &[],
    }
}

impl<'ast> Visit<'ast> for SeamPaths {
    fn visit_item(&mut self, item: &'ast syn::Item) {
        self.under(item_attrs(item), |v| syn::visit::visit_item(v, item));
    }

    fn visit_impl_item(&mut self, item: &'ast syn::ImplItem) {
        let attrs: &[syn::Attribute] = match item {
            syn::ImplItem::Fn(f) => &f.attrs,
            syn::ImplItem::Const(c) => &c.attrs,
            syn::ImplItem::Type(t) => &t.attrs,
            _ => &[],
        };
        self.under(attrs, |v| syn::visit::visit_impl_item(v, item));
    }

    fn visit_stmt(&mut self, stmt: &'ast syn::Stmt) {
        self.under(stmt_attrs(stmt), |v| syn::visit::visit_stmt(v, stmt));
    }

    fn visit_path(&mut self, path: &'ast syn::Path) {
        if path.segments.iter().any(|seg| seg.ident == "control_test") {
            let names: Vec<_> = path
                .segments
                .iter()
                .map(|seg| seg.ident.to_string())
                .collect();
            self.found(names.join("::"));
        }
        syn::visit::visit_path(self, path);
    }

    fn visit_use_path(&mut self, path: &'ast syn::UsePath) {
        if path.ident == "control_test" {
            self.found("use control_test".to_owned());
        }
        syn::visit::visit_use_path(self, path);
    }

    fn visit_use_name(&mut self, name: &'ast syn::UseName) {
        if name.ident == "control_test" {
            self.found("use control_test".to_owned());
        }
    }

    fn visit_use_rename(&mut self, rename: &'ast syn::UseRename) {
        if rename.ident == "control_test" {
            self.found(format!("use control_test as {}", rename.rename));
        }
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let parser = Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated;
        if let Ok(exprs) = mac.parse_body_with(parser) {
            // The parsed body does not live for `'ast`, so a nested walker reads it.
            let mut inner = SeamPaths {
                depth: self.depth,
                ..SeamPaths::default()
            };
            exprs.iter().for_each(|expr| inner.visit_expr(expr));
            self.gated += inner.gated;
            self.ungated.append(&mut inner.ungated);
        }
        syn::visit::visit_macro(self, mac);
    }
}

/// The files the seam pin skips: `control_test.rs` and the files of `lib.rs`'s `#[cfg(test)]`
/// modules.
fn seam_exempt_files(lib: &syn::File) -> BTreeSet<String> {
    let test_modules = lib.items.iter().filter_map(|item| match item {
        syn::Item::Mod(m) if cfg_is(&m.attrs, "test") => Some(format!("{}.rs", m.ident)),
        _ => None,
    });
    test_modules.chain(["control_test.rs".to_owned()]).collect()
}

/// Whether `file` defines exactly two `name` fns: one under the gate, and a `const fn` under `not`
/// the gate whose body is the literal `false` (`exec.rs`'s `deadline_forced`, `create.rs`'s
/// `injected_failure`).
fn stub_pair_holds(file: &syn::File, name: &str) -> bool {
    let fns: Vec<&syn::ItemFn> = file
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Fn(f) if f.sig.ident == name => Some(f),
            _ => None,
        })
        .collect();
    let not_gate = format!("not({CURSOR_GATE})");
    let is_stub = |f: &&syn::ItemFn| {
        cfg_is(&f.attrs, &not_gate)
            && f.sig.constness.is_some()
            && matches!(f.block.stmts.as_slice(), [syn::Stmt::Expr(syn::Expr::Lit(l), None)]
                if matches!(&l.lit, syn::Lit::Bool(b) if !b.value))
    };
    fns.len() == 2 && fns.iter().any(|f| carries_cursor_gate(&f.attrs)) && fns.iter().any(is_stub)
}

#[test]
fn control_seam_compiles_away_without_the_gate() {
    let lib = parse_src("lib.rs");
    let seam = lib
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Mod(m) if m.ident == "control_test" => Some(m),
            _ => None,
        })
        .expect("src/lib.rs declares `control_test`");
    assert!(matches!(seam.vis, syn::Visibility::Public(_)));
    assert!(carries_cursor_gate(&seam.attrs));

    let src = crate_root().join("src");
    let exempt = seam_exempt_files(&lib);
    let mut paths = SeamPaths::default();
    for file in collect_rs_files(&src) {
        let name = relative(&src, &file);
        if !exempt.contains(&name) {
            paths.visit_file(&parse_src(&name));
        }
    }
    assert!(
        paths.ungated.is_empty(),
        "`control_test` reached outside the gate: {:?}",
        paths.ungated
    );
    assert!(
        paths.gated >= 3,
        "expected the hook call, the forced read and the create-failure read"
    );
    assert!(stub_pair_holds(&parse_src("exec.rs"), "deadline_forced"));
    assert!(stub_pair_holds(&parse_src("create.rs"), "injected_failure"));
}

#[test]
fn control_seam_self_test() {
    let planted = syn::parse_file(
        "fn ungated() { crate::control_test::on_mutation(); }\n\
         fn stmt() {\n#[cfg(any(test, feature = \"control-test\"))]\n\
         crate::control_test::on_mutation();\n}\n\
         #[cfg(any(test, feature = \"control-test\"))]\n\
         fn item() -> bool { control_test::forced() }\n\
         impl X {\n#[cfg(any(test, feature = \"control-test\"))]\n\
         fn m() { let _g = control_test::ResetGuard::new(); }\n\
         fn n() { assert!(crate::control_test::forced()); }\n}\n\
         #[cfg(test)]\nmod tests { fn t() { crate::control_test::on_mutation(); } }\n\
         use crate::control_test::forced;\nuse crate::control_test as seam;\n\
         use crate::{control_test};\n",
    )
    .expect("fixture parses");
    let mut paths = SeamPaths::default();
    paths.visit_file(&planted);
    assert_eq!(
        paths.ungated,
        [
            "crate::control_test::on_mutation",
            "crate::control_test::forced",
            "use control_test",
            "use control_test as seam",
            "use control_test",
        ]
    );
    assert_eq!(paths.gated, 3);

    let stub = |name: &str, body: &str| {
        let text = format!(
            "#[cfg({CURSOR_GATE})]\nfn {name}() -> bool {{ due() }}\n\
             #[cfg(not({CURSOR_GATE}))]\nconst fn {name}() -> bool {{ {body} }}\n"
        );
        syn::parse_file(&text).expect("stub parses")
    };
    for name in ["deadline_forced", "injected_failure"] {
        assert!(stub_pair_holds(&stub(name, "false"), name));
        assert!(!stub_pair_holds(&stub(name, "true"), name));
        let mut one = stub(name, "false");
        one.items.pop();
        assert!(!stub_pair_holds(&one, name));
    }
    assert!(!stub_pair_holds(
        &stub("deadline_forced", "false"),
        "injected_failure"
    ));
}

// ---- Preflight pin -----------------------------------------------------------------------------

/// The closed inventory's check on `preflight.rs` (`assert_slice8h3_preflight`), and the file it
/// reads.
const PREFLIGHT_PIN_FN: &str = "assert_slice8h3_preflight";
const PREFLIGHT_INCLUDE: &str = "\"../../grax-traverse/src/preflight.rs\"";

struct PinParts {
    strings: Vec<String>,
    includes: Vec<String>,
}

impl<'ast> Visit<'ast> for PinParts {
    fn visit_lit_str(&mut self, lit: &'ast syn::LitStr) {
        self.strings.push(lit.value());
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        if mac.path.is_ident("include_str") {
            self.includes.push(mac.tokens.to_string());
        }
    }
}

/// The pinned doc lines, read from the closed inventory rather than retyped, so drift on either
/// side fails. Panics if the check is missing, reads another file, or pins other than three lines.
fn preflight_pin_block(inventory: &syn::File) -> Vec<String> {
    let check = inventory
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Fn(f) if f.sig.ident == PREFLIGHT_PIN_FN => Some(f),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the closed inventory has no `fn {PREFLIGHT_PIN_FN}`"));
    let mut parts = PinParts {
        strings: Vec::new(),
        includes: Vec::new(),
    };
    parts.visit_block(&check.block);
    assert_eq!(
        parts.includes,
        [PREFLIGHT_INCLUDE],
        "the pin reads `preflight.rs`"
    );
    let block: Vec<String> = parts
        .strings
        .into_iter()
        .filter(|s| s.starts_with("    ///"))
        .collect();
    assert_eq!(
        block.len(),
        3,
        "the pinned block is three doc lines: {block:?}"
    );
    block
}

/// Why `source` fails the pin: a line with an engine spelling, or the block not present exactly
/// once (the inventory's `assert_block` and `assert_engine_free`).
fn preflight_pin_violations(source: &str, block: &[String]) -> Vec<String> {
    let mut out: Vec<String> = source
        .lines()
        .filter(|line| {
            let lower = line.to_ascii_lowercase();
            ENGINE_NEEDLES.iter().any(|needle| lower.contains(needle))
        })
        .map(|line| format!("engine spelling: {}", line.trim()))
        .collect();
    let count = source.matches(block.join("\n").as_str()).count();
    if count != 1 {
        out.push(format!("the pinned block occurs {count} times"));
    }
    out
}

#[test]
fn preflight_pin_from_the_closed_inventory_holds() {
    let block = preflight_pin_block(&parsed_inventory());
    let path = crate_root().join("src/preflight.rs");
    let source = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
    let violations = preflight_pin_violations(&source, &block);
    assert!(violations.is_empty(), "{violations:?}");
}

#[test]
fn preflight_pin_self_test() {
    let block: Vec<String> = ["    /// One", "    /// two", "    /// three."]
        .map(str::to_owned)
        .into();
    let doc = block.join("\n");
    let exact = format!("fn a() {{}}\n{doc}\n    #[test]\n    fn t() {{}}\n");
    assert!(preflight_pin_violations(&exact, &block).is_empty());

    let changed = exact.replace("two", "2");
    assert_eq!(
        preflight_pin_violations(&changed, &block),
        ["the pinned block occurs 0 times"]
    );
    let twice = format!("{exact}{doc}\n    fn u() {{}}\n");
    assert_eq!(
        preflight_pin_violations(&twice, &block),
        ["the pinned block occurs 2 times"]
    );
    let branded = format!("{exact}// sized like {}\n", concat!("Re", "DB"));
    assert_eq!(
        preflight_pin_violations(&branded, &block),
        [concat!("engine spelling: // sized like Re", "DB")]
    );

    let inventory = syn::parse_file(&format!(
        "fn {PREFLIGHT_PIN_FN}() {{ let s = include_str!({PREFLIGHT_INCLUDE}); \
         check(s, &[\"    /// a\", \"    /// b\", \"    /// c\"]); }}"
    ))
    .expect("the planted inventory parses");
    assert_eq!(
        preflight_pin_block(&inventory),
        ["    /// a", "    /// b", "    /// c"]
    );
}

/// The closed inventory's `builder.rs` pin:
/// `Plan`'s default topology parameter, spelled on one line.
const BUILDER_PIN: &str = "T: PlanTopology + ?Sized = StoreProductTopology<SnapshotRead>";

#[test]
fn builder_rs_carries_the_plan_default_pin() {
    assert!(
        closed_inventory().contains(BUILDER_PIN),
        "the inventory's own text"
    );
    let path = crate_root().join("src/builder.rs");
    let source = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()));
    assert!(
        source.contains(BUILDER_PIN),
        "`src/builder.rs` lost the pin"
    );
}

// ---- Shared-dataset path pin -------------------------------------------------------------------

/// The closed inventory's live path check, the one path it pins in this crate, and the token it
/// counts, spelled in two halves so that this file holds none.
const GRAXDB_PIN_FN: &str = "assert_slice8i_terminal_path_classification";
const GRAXDB_PIN_PATH: &str = "crates/grax-traverse/tests/stress_traverse.rs";
const GRAXDB: &str = concat!(".grax", "db");

/// Every `(path, count)` pair of literals in a block, macro arguments included.
struct PathCounts(Vec<(String, usize)>);

impl<'ast> Visit<'ast> for PathCounts {
    fn visit_expr_tuple(&mut self, tuple: &'ast syn::ExprTuple) {
        let lit = |expr: &syn::Expr| match expr {
            syn::Expr::Lit(lit) => Some(lit.lit.clone()),
            _ => None,
        };
        let elems: Vec<_> = tuple.elems.iter().map(lit).collect();
        if let [Some(syn::Lit::Str(path)), Some(syn::Lit::Int(count))] = elems.as_slice() {
            let count = count.base10_parse().expect("a count");
            self.0.push((path.value(), count));
        }
        syn::visit::visit_expr_tuple(self, tuple);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let args = mac.parse_body_with(Punctuated::<syn::Expr, syn::Token![,]>::parse_terminated);
        for arg in args.iter().flatten() {
            self.visit_expr(arg);
        }
    }
}

/// The inventory's count for `GRAXDB_PIN_PATH`, read rather than retyped. Panics unless the check
/// exists and that path is this crate's only entry, at one occurrence.
fn graxdb_pin_entry(inventory: &syn::File) -> usize {
    let check = inventory
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Fn(f) if f.sig.ident == GRAXDB_PIN_FN => Some(f),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the closed inventory has no `fn {GRAXDB_PIN_FN}`"));
    let mut pairs = PathCounts(Vec::new());
    pairs.visit_block(&check.block);
    pairs
        .0
        .retain(|(path, _)| path.starts_with("crates/grax-traverse/"));
    assert_eq!(
        pairs.0,
        [(GRAXDB_PIN_PATH.to_owned(), 1)],
        "the inventory pins one occurrence in this crate"
    );
    pairs.0[0].1
}

/// The inventory's counting rule: an occurrence not followed by an ASCII alphanumeric or `_`.
fn graxdb_occurrences(text: &str) -> usize {
    let counted = |&(at, _): &(usize, &str)| {
        !text[at + GRAXDB.len()..]
            .starts_with(|next: char| next.is_ascii_alphanumeric() || next == '_')
    };
    text.match_indices(GRAXDB).filter(counted).count()
}

/// Every file under `root` with at least one occurrence, by relative path.
fn graxdb_map(root: &Path) -> BTreeMap<String, usize> {
    sorted_files(root)
        .into_iter()
        .filter_map(|file| {
            let bytes = std::fs::read(&file)
                .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
            let count = graxdb_occurrences(&String::from_utf8_lossy(&bytes));
            (count > 0).then(|| (relative(root, &file), count))
        })
        .collect()
}

#[test]
fn graxdb_pin_from_the_closed_inventory_holds() {
    let count = graxdb_pin_entry(&parsed_inventory());
    let path = GRAXDB_PIN_PATH.strip_prefix("crates/grax-traverse/");
    let expected = BTreeMap::from([(path.expect("in this crate").to_owned(), count)]);
    assert_eq!(graxdb_map(&crate_root()), expected);
}

#[test]
fn graxdb_pin_self_test() {
    let tree = TempTree::new("graxdb");
    tree.write("clean.rs", "fn f() {}\n");
    tree.write("longer.rs", &format!("{GRAXDB}_x {GRAXDB}s {GRAXDB}9\n"));
    assert!(
        graxdb_map(&tree.0).is_empty(),
        "followed by `_` or alphanumerics"
    );
    tree.write("two.txt", &format!("\"a{GRAXDB}\" b{GRAXDB}.manifest\n"));
    tree.write("nested/end.rs", &format!("x{GRAXDB}"));
    assert_eq!(
        graxdb_map(&tree.0),
        BTreeMap::from([("nested/end.rs".to_owned(), 1), ("two.txt".to_owned(), 2)])
    );

    let planted = |entries: &str| {
        let text =
            format!("fn {GRAXDB_PIN_FN}() {{ assert_eq!(m, BTreeMap::from([{entries}])); }}");
        syn::parse_file(&text).expect("the planted inventory parses")
    };
    let other = "(\"crates/grax-cli/src/main.rs\", 2)";
    let pin = format!("(\"{GRAXDB_PIN_PATH}\", 1)");
    assert_eq!(graxdb_pin_entry(&planted(&format!("{other}, {pin}"))), 1);
    let wrong = [
        planted(other),
        planted(&pin.replace(", 1)", ", 2)")),
        planted(&format!("{pin}, (\"crates/grax-traverse/src/lib.rs\", 1)")),
    ];
    for inventory in wrong {
        let result = std::panic::catch_unwind(|| graxdb_pin_entry(&inventory));
        assert!(result.is_err(), "a planted inventory that must be refused");
    }
}
