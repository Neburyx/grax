//! Source invariants J-1..J-7 of `grax-traverse` (V document, crate-wide constraints; V1 division
//! §3.6): the in-crate equivalents of the closed inventory's obligations
//! (`crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs`), which cannot compile inside
//! Phase RESTORE, plus the manifest, `local_read` and counted-cursor rules.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

use syn::visit::Visit;

const ENGINE_NEEDLES: [&str; 3] = [
    concat!("re", "db"),
    concat!("storage", "_engine"),
    concat!("storage.grax", ".engine"),
];

const NORMAL_DEPENDENCIES: [&str; 4] = ["grax-core", "grax-storage", "grax-topology", "thiserror"];

const DEV_DEPENDENCIES: [&str; 3] = ["grax-testkit", "proptest", "syn"];

/// Banned as a dependency of any kind (V document manifest rule; division F8).
const FORBIDDEN: [&str; 7] = [
    "grax-index",
    "grax-wire",
    concat!("re", "db"),
    "tokio",
    "tracing",
    "grax-query",
    "grax",
];

/// J-7's V1 seed list. V2's division fixes the full list from the consumed trait definitions and
/// never narrows it (round-3 ruling 2).
const J7_METHODS: [&str; 2] = ["neighbors", "edges_between"];

/// The one module allowed to open cursors directly: it holds the counted helper (from V2).
const CURSOR_MODULE: &str = "cursor.rs";

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn closed_inventory() -> String {
    let path = crate_root().join("../grax-storage/tests/phase_r_slice4b_closed_inventory.rs");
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

/// `(file, needle)` for every engine spelling found, ASCII-case-insensitively, under `root`.
fn engine_spellings(root: &Path) -> Vec<(String, &'static str)> {
    let mut hits = Vec::new();
    for file in sorted_files(root) {
        let bytes = std::fs::read(&file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()))
            .to_ascii_lowercase();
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

/// A minimal JSON tree: `serde_json` is not an allowed dev-dependency (division F8). Numbers keep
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

struct MethodCalls<'a> {
    methods: &'a [&'a str],
    found: Vec<String>,
}

impl<'ast> Visit<'ast> for MethodCalls<'_> {
    fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
        let name = unraw(&call.method.to_string());
        if self.methods.contains(&name.as_str()) {
            self.found.push(name);
        }
        syn::visit::visit_expr_method_call(self, call);
    }
}

/// `(file, method)` for every call to a method on `methods` in a `.rs` file under `src`, except in
/// the top-level cursor module.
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
        let mut calls = MethodCalls {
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

    assert_eq!(features, [("control-test".to_owned(), Vec::new())]);

    for dependency in &dependencies {
        assert!(
            !dependency.features.iter().any(|f| f == "fault-injection"),
            "`{}` requests fault-injection",
            dependency.name
        );
        assert!(
            !FORBIDDEN.contains(&dependency.name.as_str()),
            "forbidden dependency `{}`",
            dependency.name
        );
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
    let mut hits = engine_spellings(&tree.0);
    hits.sort();
    assert_eq!(
        hits,
        [
            ("dotted.md".to_owned(), ENGINE_NEEDLES[2]),
            ("key.rs".to_owned(), ENGINE_NEEDLES[1]),
            ("planted.toml".to_owned(), ENGINE_NEEDLES[0]),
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

#[test]
fn j7_self_test() {
    let call = "pub fn f(topo: &T, n: u64) { let _ = topo.neighbors(n); }\n";
    let tree = TempTree::new("cursor-calls");
    tree.write("lib.rs", "pub fn free(n: u64) { neighbors(n); }\n");
    tree.write(CURSOR_MODULE, call);
    assert!(uncounted_cursor_calls(&tree.0, &J7_METHODS).is_empty());
    tree.write("scan.rs", call);
    tree.write(
        "ops/expand.rs",
        "mod inner { fn g(t: &T) { t.edges_between(1, 2); } }\n",
    );
    assert_eq!(
        uncounted_cursor_calls(&tree.0, &J7_METHODS),
        [
            ("ops/expand.rs".to_owned(), "edges_between".to_owned()),
            ("scan.rs".to_owned(), "neighbors".to_owned()),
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

/// Every item in `file` that would survive a build without `test` or `control-test`: it lacks the
/// gate, and is not the narrower `#[cfg(test)]` (the unit-test module).
fn ungated_items(file: &syn::File) -> Vec<String> {
    file.items
        .iter()
        .filter(|item| {
            let attrs = item_attrs(item);
            !carries_cursor_gate(attrs) && !cfg_is(attrs, "test")
        })
        .map(item_label)
        .collect()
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
    assert!(
        cursor.items.len() >= 8,
        "expected the gated uses, thread_local!, guard, impls and functions"
    );
    assert!(
        ungated_items(&cursor).is_empty(),
        "items in src/{CURSOR_MODULE} without the gate: {:?}",
        ungated_items(&cursor)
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
         #[cfg(test)]\nmod tests {}\n#[cfg(not(test))]\npub fn not_test() {}\n",
    )
    .expect("fixture parses");
    assert_eq!(
        ungated_items(&planted),
        ["struct S", "fn test_only", "fn feature_only", "fn not_test"]
    );
}
