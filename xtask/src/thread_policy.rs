//! Every thread and runtime Grax starts must be one the server's panic hook covers: a thread named
//! `grax-` something. This reads the sources and fails on what it cannot show to be so.
//!
//! It does not see threads a dependency starts, anything a macro writes or takes as arguments, a
//! rename made through another crate's re-export or a type alias, build scripts, examples or `fuzz`
//! crates, or the exempt crates. Nor does it show that the hook is installed, or that a caller's
//! thread is marked.

use std::collections::{BTreeSet, HashSet};
use std::fmt;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, Expr, ExprLit, ExprMethodCall, ImplItem, Item, Lit, Meta, Token, UseTree};

use crate::coverage_diff::path_identity::RepoPath;
use crate::coverage_diff::test_only::{cfg_requires_test, is_test_only};

/// The prefix of every thread name the hook knows as Grax's.
const PREFIX: &str = "grax-";

/// The one file that may build a runtime, and only once, naming its threads.
const HOST_RUNTIME: &str = "crates/grax-server/src/host/serve.rs";

/// The files that may start scoped threads: `std::thread::scope` and, inside it, only a builder
/// that names the thread and gives it the statement stack, ending in `spawn_scoped`.
const SCOPED_THREADS: [&str; 1] = ["crates/grax-query/src/parallel.rs"];

/// Crates that are not scanned: `(name, why)`.
const EXEMPT: [(&str, &str); 2] = [
    ("grax-cli", "another program, which never installs the hook"),
    ("grax-testkit", "test support, never shipped"),
];

/// What may be imported from `std::thread`, and from `tokio::runtime`.
const THREAD_IMPORTS: [&str; 8] = [
    "JoinHandle",
    "Thread",
    "ThreadId",
    "Result",
    "current",
    "sleep",
    "yield_now",
    "available_parallelism",
];
const RUNTIME_IMPORTS: [&str; 1] = ["Handle"];

/// One thing in one file that may start a thread the hook does not cover.
#[derive(Debug, Eq, PartialEq)]
pub struct Violation {
    pub path: String,
    pub rule: &'static str,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.rule)
    }
}

/// What the whole tree starts.
#[derive(Debug, Default)]
pub struct Scan {
    pub violations: Vec<Violation>,
    /// The literal names given to threads.
    pub names: BTreeSet<String>,
    /// Those given the stack a statement needs.
    pub sized: BTreeSet<String>,
    /// Those started without it; a name is in both if two threads share it and differ.
    pub unsized_names: BTreeSet<String>,
    /// Whether the one runtime that is allowed has been seen.
    runtime: bool,
}

/// The violations of one file, its test-only items left out.
pub fn check_source(path: &str, file: &syn::File) -> Vec<Violation> {
    let mut scan = Scan::default();
    inspect(path, file, &mut scan);
    scan.violations
}

/// Check every `src` file of every crate under `root` that is not exempt or proven test-only.
pub fn scan(root: &Path) -> Result<Scan, Violation> {
    let failed = |path: &str, rule| Violation {
        path: path.to_owned(),
        rule,
    };
    for (name, _) in EXEMPT {
        if !root.join("crates").join(name).is_dir() {
            return Err(failed(name, "an exempt crate is not there"));
        }
    }
    let mut files = Vec::new();
    let crates = fs::read_dir(root.join("crates"))
        .map_err(|_| failed("crates", "the directory cannot be read"))?;
    for entry in crates {
        let entry = entry.map_err(|_| failed("crates", "the directory cannot be read"))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if EXEMPT.iter().any(|(exempt, _)| *exempt == name) || !entry.path().is_dir() {
            continue;
        }
        sources(root, &format!("crates/{name}/src"), &mut files)?;
    }
    files.sort();

    // The proof wants one possible parent, and a crate with a binary beside its library has two
    // roots. A `main.rs` that declares no module kept in a file is the parent of none.
    let mut read = |path: &RepoPath| match fs::read_to_string(root.join(path.as_str())) {
        Ok(text) if path.as_str().ends_with("/src/main.rs") && declares_nothing(&text) => Ok(None),
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.to_string()),
    };
    let mut scan = Scan::default();
    for path in files {
        let repo = RepoPath::parse(&path).map_err(|_| failed(&path, "not a repository path"))?;
        if is_test_only(&repo, &mut read) {
            continue;
        }
        let text =
            fs::read_to_string(root.join(&path)).map_err(|_| failed(&path, "cannot be read"))?;
        match syn::parse_file(&text) {
            Ok(file) => inspect(&path, &file, &mut scan),
            Err(_) => scan.violations.push(failed(&path, "does not parse")),
        }
    }
    Ok(scan)
}

/// Whether a file declares no module kept in another file, at any depth, and holds no macro that
/// could write such a declaration. An inline module is read into.
fn declares_nothing(text: &str) -> bool {
    struct Declarations(bool);
    impl<'ast> Visit<'ast> for Declarations {
        fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
            match module.content {
                None => self.0 = true,
                Some(_) => visit::visit_item_mod(self, module),
            }
        }

        fn visit_item_macro(&mut self, _: &'ast syn::ItemMacro) {
            self.0 = true;
        }
    }
    syn::parse_file(text).is_ok_and(|file| {
        let mut found = Declarations(false);
        found.visit_file(&file);
        !found.0
    })
}

/// Every `.rs` file under `relative`, as paths from `root`.
fn sources(root: &Path, relative: &str, files: &mut Vec<String>) -> Result<(), Violation> {
    let failed = || Violation {
        path: relative.to_owned(),
        rule: "the directory cannot be read",
    };
    for entry in fs::read_dir(root.join(relative)).map_err(|_| failed())? {
        let entry = entry.map_err(|_| failed())?;
        let path = format!("{relative}/{}", entry.file_name().to_string_lossy());
        if entry.path().is_dir() {
            sources(root, &path, files)?;
        } else if path.ends_with(".rs") {
            files.push(path);
        }
    }
    Ok(())
}

fn inspect(path: &str, file: &syn::File, scan: &mut Scan) {
    if cfg_requires_test(&file.attrs) {
        return;
    }
    Inspector {
        path,
        scan,
        named: HashSet::new(),
    }
    .visit_file(file);
}

struct Inspector<'a> {
    path: &'a str,
    scan: &'a mut Scan,
    /// The builder paths at the root of a chain that names its threads.
    named: HashSet<*const syn::Path>,
}

impl Inspector<'_> {
    fn fail(&mut self, rule: &'static str) {
        self.scan.violations.push(Violation {
            path: self.path.to_owned(),
            rule,
        });
    }

    /// One leaf of a `use`: the segments before it, the name imported (`*` for a glob) and
    /// whether it is renamed.
    fn import(&mut self, parents: &[String], name: &str, renamed: bool) {
        let mut full: Vec<&str> = parents.iter().map(String::as_str).collect();
        if name != "self" {
            full.push(name);
        }
        let other = renamed || name == "*";
        if full == ["tokio", "main"] {
            self.fail("an import of the attribute that builds a runtime");
        }
        if matches!(full.as_slice(), ["std" | "tokio"] | ["std" | "tokio", "*"]) && other {
            self.fail("a renamed or glob import of std or tokio");
        }
        for (module, allowed, rule) in [
            (
                ["std", "thread"],
                &THREAD_IMPORTS[..],
                "an import from std::thread",
            ),
            (
                ["tokio", "runtime"],
                &RUNTIME_IMPORTS[..],
                "an import from tokio::runtime",
            ),
        ] {
            // Wherever it appears: behind `std`, `crate`, a re-export or an import of its parent.
            let Some(at) = full.iter().position(|segment| *segment == module[1]) else {
                continue;
            };
            let fine = match &full[at + 1..] {
                [] => !renamed,
                [item] => !other && allowed.contains(item),
                _ => false,
            };
            if !fine {
                self.fail(rule);
            }
        }
    }

    fn imports(&mut self, tree: &UseTree, parents: &mut Vec<String>) {
        match tree {
            UseTree::Path(path) => {
                parents.push(path.ident.to_string());
                self.imports(&path.tree, parents);
                parents.pop();
            }
            UseTree::Name(leaf) => self.import(parents, &leaf.ident.to_string(), false),
            UseTree::Rename(leaf) => self.import(parents, &leaf.ident.to_string(), true),
            UseTree::Glob(_) => self.import(parents, "*", false),
            UseTree::Group(group) => {
                for tree in &group.items {
                    self.imports(tree, parents);
                }
            }
        }
    }
}

impl<'ast> Visit<'ast> for Inspector<'_> {
    fn visit_item(&mut self, item: &'ast Item) {
        if !cfg_requires_test(item_attrs(item)) {
            visit::visit_item(self, item);
        }
    }

    fn visit_impl_item(&mut self, item: &'ast ImplItem) {
        let attrs = match item {
            ImplItem::Const(item) => &item.attrs[..],
            ImplItem::Fn(item) => &item.attrs[..],
            _ => &[],
        };
        if !cfg_requires_test(attrs) {
            visit::visit_impl_item(self, item);
        }
    }

    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        self.imports(&item.tree, &mut Vec::new());
    }

    fn visit_item_extern_crate(&mut self, item: &'ast syn::ItemExternCrate) {
        if item.rename.is_some() && (item.ident == "std" || item.ident == "tokio") {
            self.fail("a renamed or glob import of std or tokio");
        }
    }

    fn visit_attribute(&mut self, attribute: &'ast Attribute) {
        if segments(attribute.path()) == ["tokio", "main"] || conditional_main(attribute) {
            self.fail("a runtime built by an attribute");
        }
    }

    fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
        let scoped = SCOPED_THREADS.contains(&self.path);
        if call.method == "spawn_scoped" {
            match named_builder(&call.receiver) {
                Some((builder, name))
                    if scoped && statement_sized(&call.receiver, "stack_size") =>
                {
                    self.named.insert(builder);
                    self.record(&call.receiver, "stack_size", name);
                }
                _ => self.fail("a scoped thread"),
            }
        }
        if call.method == "spawn" {
            if let Some((builder, name)) = named_builder(&call.receiver) {
                self.named.insert(builder);
                self.record(&call.receiver, "stack_size", name);
            } else if scoped {
                // The scope's own `spawn` gives a thread neither a name nor the stack.
                self.fail("a scoped thread");
            }
        }
        if call.method == "build" && self.path == HOST_RUNTIME && !self.scan.runtime {
            if let Some((builder, name)) = runtime_builder(&call.receiver) {
                self.named.insert(builder);
                self.record(&call.receiver, "thread_stack_size", name);
                self.scan.runtime = true;
            }
        }
        visit::visit_expr_method_call(self, call);
    }

    fn visit_path(&mut self, path: &'ast syn::Path) {
        let segments = segments(path);
        let pairs: Vec<(&str, &str)> = segments
            .windows(2)
            .map(|pair| (pair[0].as_str(), pair[1].as_str()))
            .collect();
        let scoped = SCOPED_THREADS.contains(&self.path);
        // Code that names the scope can start threads in one opened elsewhere, or call its
        // `spawn` as a function, which the check of method calls does not see.
        if pairs.contains(&("thread", "Scope")) {
            self.fail("a scoped thread");
        }
        match pairs.last() {
            Some(("thread", "scope")) if scoped => {}
            Some(("thread", "spawn" | "scope")) => self.fail("an unnamed thread"),
            Some(("Runtime", "new")) => self.fail("a runtime"),
            _ => {}
        }
        if (pairs.contains(&("runtime", "Builder"))
            && !self.named.contains(&std::ptr::from_ref(path)))
            || pairs.contains(&("runtime", "Runtime"))
        {
            self.fail("a runtime");
        }
        if pairs.contains(&("thread", "Builder")) && !self.named.contains(&std::ptr::from_ref(path))
        {
            self.fail("a thread builder without a `grax-` name before `spawn`");
        }
        visit::visit_path(self, path);
    }
}

impl Inspector<'_> {
    /// Files the thread `chain` builds under `name`, by whether `method` gives it the stack.
    fn record(&mut self, chain: &Expr, method: &str, name: String) {
        if statement_sized(chain, method) {
            self.scan.sized.insert(name.clone());
        } else {
            self.scan.unsized_names.insert(name.clone());
        }
        self.scan.names.insert(name);
    }
}

/// `cfg_attr(.., tokio::main)`, with or without arguments of its own.
fn conditional_main(attribute: &Attribute) -> bool {
    attribute.path().is_ident("cfg_attr")
        && attribute
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|metas| {
                metas
                    .iter()
                    .skip(1)
                    .any(|meta| segments(meta.path()) == ["tokio", "main"])
            })
}

fn segments(path: &syn::Path) -> Vec<String> {
    path.segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect()
}

/// The `Builder::new` path and the thread name of a chain that ends at that builder, if the name in
/// effect is a literal with the prefix.
fn named_builder(mut expr: &Expr) -> Option<(*const syn::Path, String)> {
    let mut name = None;
    loop {
        match expr {
            Expr::MethodCall(call) => {
                // The outermost `name` is the last one set.
                if call.method == "name" && name.is_none() {
                    name = Some(call.args.first().and_then(literal));
                }
                expr = &call.receiver;
            }
            Expr::Call(call) => {
                let Expr::Path(function) = call.func.as_ref() else {
                    return None;
                };
                let name = name??;
                return (segments(&function.path).ends_with(&["Builder".into(), "new".into()])
                    && name.starts_with(PREFIX))
                .then(|| (std::ptr::from_ref(&function.path), name));
            }
            _ => return None,
        }
    }
}

/// The path and the thread name of a chain that starts at
/// `tokio::runtime::Builder::new_current_thread`, if the name in effect is a literal with the prefix.
fn runtime_builder(mut expr: &Expr) -> Option<(*const syn::Path, String)> {
    let mut name = None;
    loop {
        match expr {
            Expr::MethodCall(call) => {
                if call.method == "thread_name_fn" {
                    return None;
                }
                if call.method == "thread_name" && name.is_none() {
                    name = Some(call.args.first().and_then(literal));
                }
                expr = &call.receiver;
            }
            Expr::Call(call) => {
                let Expr::Path(function) = call.func.as_ref() else {
                    return None;
                };
                let name = name??;
                return (segments(&function.path)
                    == ["tokio", "runtime", "Builder", "new_current_thread"]
                    && name.starts_with(PREFIX))
                .then(|| (std::ptr::from_ref(&function.path), name));
            }
            _ => return None,
        }
    }
}

/// Whether a builder chain calls `method` with the statement threads' stack size.
fn statement_sized(mut expr: &Expr, method: &str) -> bool {
    while let Expr::MethodCall(call) = expr {
        if call.method == method {
            return matches!(
                call.args.first(),
                Some(Expr::Path(path))
                    if segments(&path.path).last().is_some_and(|s| s == "STATEMENT_THREAD_STACK_BYTES")
            );
        }
        expr = &call.receiver;
    }
    false
}

/// A string literal, as it is or made owned.
fn literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Lit(ExprLit {
            lit: Lit::Str(text),
            ..
        }) => Some(text.value()),
        Expr::MethodCall(call)
            if call.args.is_empty()
                && ["into", "to_owned", "to_string"]
                    .iter()
                    .any(|method| call.method == method) =>
        {
            literal(&call.receiver)
        }
        _ => None,
    }
}

fn item_attrs(item: &Item) -> &[Attribute] {
    match item {
        Item::Const(item) => &item.attrs,
        Item::Enum(item) => &item.attrs,
        Item::Fn(item) => &item.attrs,
        Item::Impl(item) => &item.attrs,
        Item::Macro(item) => &item.attrs,
        Item::Mod(item) => &item.attrs,
        Item::Static(item) => &item.attrs,
        Item::Struct(item) => &item.attrs,
        Item::Trait(item) => &item.attrs,
        Item::Type(item) => &item.attrs,
        Item::Use(item) => &item.attrs,
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(source: &str) -> Vec<Violation> {
        check_source("planted.rs", &syn::parse_file(source).expect("parses"))
    }

    #[test]
    fn a_runtime_is_built_only_in_the_host_s_file_once_and_with_named_threads() {
        const GOOD: &str = "tokio::runtime::Builder::new_current_thread()\
            .thread_name(\"grax-a\").enable_time().build()";
        let built = |path: &str, chains: &[&str]| {
            let source = format!("fn f() {{ {}; }}", chains.join("; "));
            check_source(path, &syn::parse_file(&source).expect("parses"))
                .into_iter()
                .map(|violation| violation.rule)
                .collect::<Vec<_>>()
        };
        assert_eq!(built(HOST_RUNTIME, &[GOOD]), Vec::<&str>::new());
        assert_eq!(built("planted.rs", &[GOOD]), ["a runtime"]);
        assert_eq!(built(HOST_RUNTIME, &[GOOD, GOOD]), ["a runtime"]);
        for chain in [
            GOOD.replace(".thread_name(\"grax-a\")", ""),
            GOOD.replace("\"grax-a\"", "\"worker\""),
            GOOD.replace("\"grax-a\"", "NAME"),
            GOOD.replace(".enable_time()", ".thread_name_fn(next)"),
            GOOD.replace("new_current_thread", "new_multi_thread"),
        ] {
            assert_eq!(built(HOST_RUNTIME, &[&chain]), ["a runtime"], "{chain}");
        }
    }

    /// The server's threads that parse, bind, plan, run or drop a statement. A new one belongs
    /// here; a thread that does none of these belongs only in the list of every name.
    const STATEMENT_THREADS: [&str; 5] = [
        "grax-host-worker",
        "grax-main",
        "grax-query",
        "grax-stream-producer",
        "grax-writer",
    ];

    #[test]
    fn every_statement_thread_is_given_the_statement_stack() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let server = scan(&root).expect("the tree is read");
        let sized: Vec<_> = server.sized.iter().map(String::as_str).collect();
        assert_eq!(sized, STATEMENT_THREADS);
        // A new thread is either given the stack or listed here as running no statement.
        let others: Vec<_> = server.unsized_names.iter().map(String::as_str).collect();
        assert_eq!(
            others,
            [
                "grax-bulk-verify",
                "grax-import-worker",
                "grax-index-scheduler",
                "grax-log-closer",
                "grax-log-writer",
                "grax-metrics-sample",
                "grax-operator",
                "grax-readiness",
                "grax-readiness-probe",
                "grax-signals",
                "grax-test-holds",
                "grax-watchdog",
            ]
        );

        // The REPL is exempt from the scan above, and every thread it starts but the address
        // lookup and the admin deadline runs or renders a statement.
        let mut files = Vec::new();
        sources(&root, "crates/grax-cli/src", &mut files).expect("the sources are listed");
        let mut cli = Scan::default();
        for path in &files {
            let text = fs::read_to_string(root.join(path)).expect("read");
            let repo = RepoPath::parse(path).expect("a repository path");
            let mut read = |path: &RepoPath| Ok(fs::read_to_string(root.join(path.as_str())).ok());
            if !is_test_only(&repo, &mut read) {
                inspect(path, &syn::parse_file(&text).expect("parses"), &mut cli);
            }
        }
        let unnamed: Vec<_> = cli
            .violations
            .iter()
            .filter(|violation| violation.rule.contains("thread"))
            .collect();
        assert!(unnamed.is_empty(), "{unnamed:?}");
        let unsized_names: Vec<_> = cli.unsized_names.iter().map(String::as_str).collect();
        assert_eq!(unsized_names, ["grax-admin-deadline", "grax-resolve"]);
        assert!(cli.sized.contains("grax-main") && cli.sized.contains("grax-statement"));
    }

    #[test]
    fn an_unsized_thread_is_seen_under_a_sized_threads_name() {
        let source = r#"
            fn start() {
                std::thread::Builder::new()
                    .name("grax-writer".into())
                    .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
                    .spawn(run);
                std::thread::Builder::new().name("grax-writer".into()).spawn(run);
            }
        "#;
        let mut scan = Scan::default();
        inspect(
            "lib.rs",
            &syn::parse_file(source).expect("parses"),
            &mut scan,
        );
        assert!(scan.sized.contains("grax-writer"));
        assert!(scan.unsized_names.contains("grax-writer"));
    }

    #[test]
    fn the_tree_starts_only_covered_threads() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let scan = scan(&root).expect("the tree is read");
        assert_eq!(scan.violations, Vec::new());
        let names: Vec<_> = scan.names.iter().map(String::as_str).collect();
        assert_eq!(
            names,
            [
                "grax-bulk-verify",
                "grax-host-worker",
                "grax-import-worker",
                "grax-index-scheduler",
                "grax-log-closer",
                "grax-log-writer",
                "grax-main",
                "grax-metrics-sample",
                "grax-operator",
                "grax-query",
                "grax-readiness",
                "grax-readiness-probe",
                "grax-signals",
                "grax-stream-producer",
                "grax-test-holds",
                "grax-watchdog",
                "grax-writer",
            ]
        );
    }

    #[test]
    fn each_uncovered_start_fails() {
        const UNNAMED: &str = "an unnamed thread";
        const BUILDER: &str = "a thread builder without";
        const RUNTIME: &str = "a runtime";
        const THREAD_IMPORT: &str = "an import from std::thread";
        const RUNTIME_IMPORT: &str = "an import from tokio::runtime";
        const ROOT: &str = "of std or tokio";
        for (source, rule) in [
            ("fn f() { std::thread::spawn(|| ()); }", UNNAMED),
            ("fn f() { thread::scope(|_| ()); }", UNNAMED),
            ("fn f() { b.spawn_scoped(s, || ()); }", "a scoped thread"),
            ("fn f() { thread::Builder::new().spawn(g); }", BUILDER),
            (
                "fn f() { thread::Builder::new().name(\"worker\".into()).spawn(g); }",
                BUILDER,
            ),
            (
                "fn f() { thread::Builder::new().name(NAME.into()).spawn(g); }",
                BUILDER,
            ),
            (
                "fn f() { thread::Builder::new().name(\"grax-a\".into()).name(n).spawn(g); }",
                BUILDER,
            ),
            (
                "fn f() { let b = thread::Builder::new().name(\"grax-a\".into()); b.spawn(g); }",
                BUILDER,
            ),
            ("fn f() { tokio::runtime::Runtime::new(); }", RUNTIME),
            (
                "fn f() { tokio::runtime::Builder::new_current_thread(); }",
                RUNTIME,
            ),
            ("#[tokio::main] async fn main() {}", "by an attribute"),
            ("use std::thread as t;", THREAD_IMPORT),
            ("use std::thread::{self as t};", THREAD_IMPORT),
            ("use std::thread::*;", THREAD_IMPORT),
            ("use std::thread::Builder as B;", THREAD_IMPORT),
            ("use std::{thread::spawn};", THREAD_IMPORT),
            ("use thread::spawn as start;", THREAD_IMPORT),
            ("use self::thread::spawn;", THREAD_IMPORT),
            ("use super::thread as t;", THREAD_IMPORT),
            ("use crate::host::thread::spawn;", THREAD_IMPORT),
            ("use crate::runtime as rt;", RUNTIME_IMPORT),
            ("use self::runtime::Builder;", RUNTIME_IMPORT),
            ("use super::runtime as rt;", RUNTIME_IMPORT),
            ("fn f() { <tokio::runtime::Runtime>::new(); }", RUNTIME),
            ("use tokio::main;", "of the attribute"),
            (
                "#[cfg_attr(unix, tokio::main)] async fn main() {}",
                "by an attribute",
            ),
            (
                "#[cfg_attr(unix, tokio::main(flavor = \"current_thread\"))] async fn main() {}",
                "by an attribute",
            ),
            ("use tokio::runtime::Builder;", RUNTIME_IMPORT),
            ("use tokio::runtime as rt;", RUNTIME_IMPORT),
            ("use std as s;", ROOT),
            ("use std::*;", ROOT),
            ("use tokio::{self as t};", ROOT),
            ("extern crate std as s;", ROOT),
            ("impl A { fn f() { thread::spawn(g); } }", UNNAMED),
        ] {
            let found = check(source);
            assert!(
                found.iter().any(|violation| violation.rule.contains(rule)),
                "{source}: {found:?}"
            );
        }
    }

    #[test]
    fn a_listed_file_starts_scoped_threads_only_named_and_with_the_statement_stack() {
        let listed = SCOPED_THREADS[0];
        let rules = |path: &str, body: &str| {
            let source = format!("fn f() {{ std::thread::scope(|s| {{ {body}; }}); }}");
            check_source(path, &syn::parse_file(&source).expect("parses"))
                .into_iter()
                .map(|violation| violation.rule)
                .collect::<Vec<_>>()
        };
        const GOOD: &str = "std::thread::Builder::new().name(\"grax-a\".into())\
            .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES).spawn_scoped(s, run)";
        assert_eq!(rules(listed, GOOD), Vec::<&str>::new());
        assert_eq!(
            rules("planted.rs", GOOD),
            [
                "an unnamed thread",
                "a scoped thread",
                "a thread builder without a `grax-` name before `spawn`"
            ]
        );
        for (body, rule) in [
            (
                GOOD.replace(".name(\"grax-a\".into())", ""),
                "a scoped thread",
            ),
            (GOOD.replace("grax-a", "worker"), "a scoped thread"),
            (GOOD.replace("\"grax-a\".into()", "NAME"), "a scoped thread"),
            (
                GOOD.replace(".stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)", ""),
                "a scoped thread",
            ),
            (
                GOOD.replace("grax_core::STATEMENT_THREAD_STACK_BYTES", "1 << 20"),
                "a scoped thread",
            ),
            ("s.spawn(run)".to_owned(), "a scoped thread"),
            ("b.spawn_scoped(s, run)".to_owned(), "a scoped thread"),
            ("std::thread::spawn(run)".to_owned(), "an unnamed thread"),
            (
                "std::thread::Scope::spawn(s, run)".to_owned(),
                "a scoped thread",
            ),
            (
                "std::thread::Builder::new().spawn_scoped(s, run)".to_owned(),
                "a scoped thread",
            ),
        ] {
            let found = rules(listed, &body);
            assert!(found.contains(&rule), "{body}: {found:?}");
        }
        // The scope's type is named nowhere, so no file takes one in.
        let source = "fn f(s: &std::thread::Scope<'_, '_>) { s.spawn(run); }";
        assert_eq!(check(source)[0].rule, "a scoped thread");
        let import = "use std::thread::Scope;";
        assert!(check(import)[0].rule.contains("an import from std::thread"));
    }

    #[test]
    fn covered_starts_and_test_code_pass() {
        for source in [
            "use std::thread; use std::thread::current;",
            "use std::thread::{self, JoinHandle}; use tokio::runtime::Handle;",
            "fn f() { thread::Builder::new().name(\"grax-a\".into()).spawn(g); }",
            "fn f() { std::thread::Builder::new().stack_size(1).name(\"grax-a\".to_owned()).spawn(g); }",
            "#[cfg(test)] mod tests { fn f() { std::thread::spawn(g); } }",
            "#[cfg(all(test, unix))] use std::thread::*;",
            "impl A { #[cfg(test)] fn f() { thread::spawn(g); } }",
            "#![cfg(test)] fn f() { thread::spawn(g); }",
            "#[tokio::test] async fn f() { tokio::spawn(g()); }",
        ] {
            assert_eq!(check(source), Vec::new(), "{source}");
        }
    }

    #[test]
    fn the_scan_skips_only_what_is_proven_test_only() {
        let root = std::env::temp_dir().join(format!("thread-policy-{}", std::process::id()));
        let spawns = "fn f() { std::thread::spawn(g); }";
        for (path, text) in [
            ("grax-cli/src/main.rs", spawns),
            ("grax-testkit/src/lib.rs", spawns),
            ("added/src/lib.rs", "#[cfg(test)] mod proven; mod shipped;"),
            ("added/src/main.rs", "fn main() {}"),
            ("added/src/proven.rs", spawns),
            ("added/src/shipped.rs", spawns),
            ("added/src/deep/undeclared.rs", spawns),
            ("added/src/broken.rs", "fn"),
            // Its binary ships what its library builds for tests only.
            ("both/src/lib.rs", "#[cfg(test)] mod shared;"),
            ("both/src/main.rs", "mod shared;"),
            ("both/src/shared.rs", spawns),
            ("deep/src/lib.rs", "#[cfg(test)] mod shared;"),
            ("deep/src/main.rs", "fn main() { mod inner {} }"),
            ("deep/src/shared.rs", spawns),
            ("filed/src/lib.rs", "#[cfg(test)] mod shared;"),
            ("filed/src/main.rs", "fn main() {} mod inner { mod other; }"),
            ("filed/src/shared.rs", spawns),
            ("written/src/lib.rs", "#[cfg(test)] mod shared;"),
            (
                "written/src/main.rs",
                "fn main() {} mod inner { declare!(); }",
            ),
            ("written/src/shared.rs", spawns),
        ] {
            let path = root.join("crates").join(path);
            fs::create_dir_all(path.parent().expect("a parent")).expect("directories");
            fs::write(path, text).expect("written");
        }
        let found = scan(&root);
        fs::remove_dir_all(root.join("crates/grax-cli")).expect("removed");
        let missing = scan(&root);
        fs::remove_dir_all(&root).expect("removed");

        let paths: Vec<_> = found
            .expect("read")
            .violations
            .into_iter()
            .map(|violation| violation.path)
            .collect();
        assert_eq!(
            paths,
            [
                "crates/added/src/broken.rs",
                "crates/added/src/deep/undeclared.rs",
                "crates/added/src/shipped.rs",
                "crates/both/src/shared.rs",
                "crates/filed/src/shared.rs",
                "crates/written/src/shared.rs",
            ]
        );
        assert_eq!(missing.expect_err("refused").path, "grax-cli");
    }
}
