//! In-crate equivalents of the closed inventory's obligations on `grax-wire`
//! (`crates/grax-storage/tests/pins/closed_inventory.rs`), which cannot compile inside
//! Phase RESTORE: I-1 macro allowlist, I-2 module graph, I-3 serde mechanisms, I-4 engine spelling.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use syn::visit::Visit;

/// The I-3 rows this crate carries: from W3 onward, exactly its pinned rows.
const EXPECTED_SERDE_ROWS: [&str; 15] = [
    "crates/grax-wire/src/cell.rs: hand-written Deserialize for RawJson",
    "crates/grax-wire/src/cell.rs: hand-written Deserialize for WireCell",
    "crates/grax-wire/src/codec.rs: serde default",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityAdvertisement",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityId",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityMetadata",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireControlMetadata",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireNdjsonRecord",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireQueryHandle",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireResponseBody",
    "crates/grax-wire/src/dto.rs: serde default",
    "crates/grax-wire/src/dto.rs: serde default",
    "crates/grax-wire/src/plan.rs: hand-written Deserialize for WirePlanDocument",
    "crates/grax-wire/src/plan.rs: serde deserialize_with",
    "crates/grax-wire/src/value.rs: hand-written Deserialize for WireValue",
];

const SERDE_DECODER_SHAPES: [&str; 11] = [
    "default",
    "skip",
    "skip_deserializing",
    "untagged",
    "flatten",
    "deserialize_with",
    "with",
    "other",
    "from",
    "try_from",
    "remote",
];

const ENGINE_NEEDLES: [&str; 4] = [
    concat!("re", "db"),
    concat!("storage", "_engine"),
    concat!("storage.grax", ".engine"),
    concat!("rocks", "db"),
];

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

fn pinned_wire_serde_rows(inventory: &syn::File) -> Vec<String> {
    let rows: Vec<String> = const_strings(inventory, "SLICE8_REVIEWED_SERDE_DECODERS")
        .into_iter()
        .filter(|row| row.starts_with("crates/grax-wire/"))
        .collect();
    assert!(!rows.is_empty(), "no pinned grax-wire serde rows");
    rows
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
            "grax-wire-inventory-{tag}-{}-{}-{nanos}",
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

/// Port of the closed inventory's `Slice8Tokens` serde scanner, without its identifier collection.
#[derive(Default)]
struct SerdeTokens {
    serde_aliases: Vec<String>,
    serde_decoders: Vec<String>,
    deserialize_names: BTreeSet<String>,
    use_bindings: Vec<(Vec<String>, String, Option<String>)>,
}

fn flatten_use(
    tree: &syn::UseTree,
    path: &mut Vec<String>,
    bindings: &mut Vec<(Vec<String>, String, Option<String>)>,
) {
    match tree {
        syn::UseTree::Path(segment) => {
            path.push(segment.ident.to_string());
            flatten_use(&segment.tree, path, bindings);
            path.pop();
        }
        syn::UseTree::Name(name) => bindings.push((path.clone(), name.ident.to_string(), None)),
        syn::UseTree::Rename(rename) => bindings.push((
            path.clone(),
            rename.ident.to_string(),
            Some(rename.rename.to_string()),
        )),
        syn::UseTree::Group(group) => {
            for tree in &group.items {
                flatten_use(tree, path, bindings);
            }
        }
        syn::UseTree::Glob(_) => {}
    }
}

fn deserialize_names(bindings: &[(Vec<String>, String, Option<String>)]) -> BTreeSet<String> {
    let mut roots = BTreeSet::from(["serde".to_owned()]);
    loop {
        let before = roots.len();
        for (path, leaf, rename) in bindings {
            if let (true, Some(rename)) = (path.is_empty() && roots.contains(leaf), rename) {
                roots.insert(rename.clone());
            }
        }
        if roots.len() == before {
            break;
        }
    }
    bindings
        .iter()
        .filter(|(path, leaf, _)| {
            leaf == "Deserialize" && path.first().is_some_and(|root| roots.contains(root))
        })
        .filter_map(|(_, _, rename)| rename.clone())
        .collect()
}

impl<'ast> Visit<'ast> for SerdeTokens {
    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        flatten_use(&item.tree, &mut Vec::new(), &mut self.use_bindings);
        syn::visit::visit_item_use(self, item);
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        let deserialize = item.trait_.as_ref().is_some_and(|(_, path, _)| {
            path.segments.last().is_some_and(|segment| {
                segment.ident == "Deserialize"
                    || self.deserialize_names.contains(&segment.ident.to_string())
            })
        });
        if deserialize {
            if let syn::Type::Path(self_ty) = &*item.self_ty {
                if let Some(last) = self_ty.path.segments.last() {
                    self.serde_decoders
                        .push(format!("hand-written Deserialize for {}", last.ident));
                }
            }
        }
        syn::visit::visit_item_impl(self, item);
    }

    fn visit_attribute(&mut self, attr: &'ast syn::Attribute) {
        self.visit_serde_meta(&attr.meta);
    }
}

impl SerdeTokens {
    fn visit_serde_meta(&mut self, meta: &syn::Meta) {
        let syn::Meta::List(list) = meta else {
            return;
        };
        if list.path.is_ident("cfg_attr") {
            let nested = list.parse_args_with(
                syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
            );
            if let Ok(nested) = nested {
                for meta in nested.iter().skip(1) {
                    self.visit_serde_meta(meta);
                }
            }
            return;
        }
        if !list.path.is_ident("serde") {
            return;
        }
        let tokens = list
            .tokens
            .clone()
            .into_iter()
            .map(|token| token.to_string())
            .collect::<Vec<_>>();
        for window in tokens.windows(3) {
            if window[0] == "alias" && window[1] == "=" {
                self.serde_aliases.push(window[2].clone());
            }
        }
        for (at, token) in tokens.iter().enumerate() {
            let starts_entry = at == 0 || tokens[at - 1] == ",";
            if starts_entry && SERDE_DECODER_SHAPES.contains(&token.as_str()) {
                self.serde_decoders.push(format!("serde {token}"));
            }
        }
    }
}

/// Every serde mechanism row in the `.rs` files under `root`, sorted, each path spelled
/// `{prefix}{path relative to root}`.
fn serde_mechanisms(root: &Path, prefix: &str) -> Vec<String> {
    let mut mechanisms = Vec::new();
    for file in collect_rs_files(root) {
        let text = std::fs::read_to_string(&file)
            .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", file.display()));
        if !(text.contains("serde") || text.contains("Deserialize")) {
            continue;
        }
        let path = format!("{prefix}{}", relative(root, &file));
        let parsed = syn::parse_file(&text)
            .unwrap_or_else(|e| panic!("failed to parse `{}`: {e}", file.display()));
        let mut uses = SerdeTokens::default();
        uses.visit_file(&parsed);
        let names = deserialize_names(&uses.use_bindings);
        for name in &names {
            mechanisms.push(format!("{path}: serde Deserialize renamed {name}"));
        }
        let mut tokens = SerdeTokens {
            deserialize_names: names,
            ..SerdeTokens::default()
        };
        tokens.visit_file(&parsed);
        for alias in tokens.serde_aliases {
            mechanisms.push(format!("{path}: serde alias {alias}"));
        }
        for decoder in tokens.serde_decoders {
            mechanisms.push(format!("{path}: {decoder}"));
        }
    }
    mechanisms.sort();
    mechanisms
}

/// Whether `subset` is contained in `set` counting multiplicity.
fn is_sub_multiset(subset: &[String], set: &[String]) -> bool {
    let mut remaining = set.to_vec();
    subset.iter().all(|row| {
        remaining
            .iter()
            .position(|candidate| candidate == row)
            .map(|at| remaining.swap_remove(at))
            .is_some()
    })
}

/// The health response names the storage engine: a required member, and the value this build
/// sends in it. Only these two spellings, and only in these files.
const MEMBER: &str = ENGINE_NEEDLES[1];
const VALUE: &str = ENGINE_NEEDLES[3];
const ENGINE_ALLOWANCE: [(&str, &str); 24] = [
    (
        "fixtures/v3/control/unsupported_version_health_response.json",
        MEMBER,
    ),
    (
        "fixtures/v3/control/unsupported_version_health_response.json",
        VALUE,
    ),
    (
        "fixtures/v3/control/unsupported_version_health_response.pb",
        VALUE,
    ),
    ("fixtures/v3/health/capability_default.json", MEMBER),
    ("fixtures/v3/health/capability_default.json", VALUE),
    ("fixtures/v3/health/capability_default.pb", VALUE),
    ("fixtures/v3/health/capability_populated.json", MEMBER),
    ("fixtures/v3/health/capability_populated.json", VALUE),
    ("fixtures/v3/health/capability_populated.pb", VALUE),
    ("src/codec.rs", MEMBER),
    ("src/dto.rs", MEMBER),
    ("src/fixtures/health_admin.rs", MEMBER),
    ("src/fixtures/health_admin.rs", VALUE),
    ("src/proto.rs", MEMBER),
    ("tests/consumer_contract_framing_admin.rs", MEMBER),
    ("tests/consumer_contract_proto.rs", MEMBER),
    ("tests/consumer_surface.rs", MEMBER),
    ("tests/fixture_producer.rs", MEMBER),
    ("tests/fixture_producer.rs", VALUE),
    ("tests/health_capabilities.rs", MEMBER),
    ("tests/health_capabilities.rs", VALUE),
    ("tests/proto_admin_control.rs", MEMBER),
    ("tests/proto_checked.rs", MEMBER),
    ("tests/proto_tags.rs", MEMBER),
];

/// The hits that no allowance covers.
fn not_allowed(hits: Vec<(String, &'static str)>) -> Vec<(String, &'static str)> {
    hits.into_iter()
        .filter(|(file, needle)| !ENGINE_ALLOWANCE.contains(&(file.as_str(), *needle)))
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

#[test]
fn src_macro_invocations_are_on_the_closed_inventory_allowlist() {
    let allowlist = const_strings(&parsed_inventory(), "KNOWN_MACRO_INVOCATIONS");
    let walk = walk_src(&crate_root().join("src"), &allowlist);
    assert!(
        walk.unrecognized.is_empty(),
        "macro invocations not on KNOWN_MACRO_INVOCATIONS: {:?}",
        walk.unrecognized
    );
}

#[test]
fn src_module_graph_reaches_every_rs_file() {
    let mismatch = module_graph_mismatch(&crate_root().join("src"));
    assert!(
        mismatch.is_empty(),
        "module graph visits differ from the .rs files under src/: {mismatch:?}"
    );
}

#[test]
fn serde_mechanisms_are_the_expected_subset_of_the_pinned_rows() {
    let pinned = pinned_wire_serde_rows(&parsed_inventory());
    let mut expected: Vec<String> = EXPECTED_SERDE_ROWS
        .iter()
        .map(|r| (*r).to_owned())
        .collect();
    expected.sort();
    assert!(
        is_sub_multiset(&expected, &pinned),
        "expected serde rows {expected:?} are not a sub-multiset of the pinned rows {pinned:?}"
    );
    let mut pinned_sorted = pinned.clone();
    pinned_sorted.sort();
    assert_eq!(
        expected, pinned_sorted,
        "W3-4b: the pinned rows are fully claimed"
    );
    assert_eq!(
        serde_mechanisms(&crate_root(), "crates/grax-wire/"),
        expected
    );
}

#[test]
fn no_engine_spelling_under_the_crate() {
    let hits = not_allowed(engine_spellings(&crate_root()));
    assert!(hits.is_empty(), "engine spellings found: {hits:?}");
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
fn macro_scan_self_test() {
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
fn module_graph_self_test() {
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
fn serde_scan_self_test() {
    let tree = TempTree::new("serde");
    tree.write(
        "src/lib.rs",
        "#[derive(serde::Deserialize)]\n#[serde(untagged)]\npub enum E { A(u8) }\n",
    );
    tree.write("src/other.rs", "use serde::Deserialize as D;\n");
    tree.write(
        "tests/t.rs",
        "struct X;\nimpl<'de> serde::Deserialize<'de> for X {\n    \
         fn deserialize<De: serde::Deserializer<'de>>(_: De) -> Result<Self, De::Error> {\n        \
         unimplemented!()\n    }\n}\n",
    );
    let rows = serde_mechanisms(&tree.0, "");
    assert_eq!(
        rows,
        [
            "src/lib.rs: serde untagged",
            "src/other.rs: serde Deserialize renamed D",
            "tests/t.rs: hand-written Deserialize for X",
        ]
    );
    let pinned = pinned_wire_serde_rows(&parsed_inventory());
    for row in &rows {
        let prefixed = [format!("crates/grax-wire/{row}")];
        assert!(!is_sub_multiset(&prefixed, &pinned), "{row} is pinned");
    }
}

/// An allowance nothing uses would let the spelling come back unnoticed.
#[test]
fn every_engine_allowance_is_used() {
    let hits = engine_spellings(&crate_root());
    let stale: Vec<_> = ENGINE_ALLOWANCE
        .iter()
        .filter(|(file, needle)| !hits.iter().any(|(f, n)| f == file && n == needle))
        .collect();
    assert!(stale.is_empty(), "allowances nothing uses: {stale:?}");
}

/// The allowance is by file and spelling: it covers neither another spelling in a listed file nor
/// a listed spelling in another file.
#[test]
fn engine_allowance_covers_nothing_else() {
    for (file, needle) in ENGINE_ALLOWANCE {
        assert!([MEMBER, VALUE].contains(&needle), "{file}: {needle}");
    }
    let (listed, _) = ENGINE_ALLOWANCE[0];
    let refused = vec![
        (listed.to_owned(), ENGINE_NEEDLES[0]),
        (listed.to_owned(), ENGINE_NEEDLES[2]),
        ("src/unlisted.rs".to_owned(), MEMBER),
        ("src/unlisted.rs".to_owned(), VALUE),
    ];
    assert_eq!(not_allowed(refused.clone()), refused);
}

#[test]
fn engine_spelling_self_test() {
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
    // No allowance names a planted file, so every hit passes through to the refusal.
    assert_eq!(not_allowed(hits.clone()), hits);
}
