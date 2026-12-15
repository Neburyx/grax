//! Every way a file of the workspace can name another source file: a `#[path]` attribute (also
//! inside `cfg_attr`), an `include!`, and a manifest target path. The module chain of a file proves
//! one way in; this finds the others. A route whose target is a plain string literal is resolved to
//! a repository path; anything else (a computed argument, an alias of `include`, a path inside an
//! inline module, a file that cannot be read or lexed) is unresolved, and an unresolved route could
//! name any file, so callers treat it as reaching everything.
//!
//! Sources are lexed, not parsed as items, so comments and string contents are not code and line
//! layout does not matter.

use std::collections::BTreeSet;

use proc_macro2::{Delimiter, Literal, TokenStream, TokenTree};

use super::path_identity::RepoPath;

pub type Read<'a> = &'a mut dyn FnMut(&RepoPath) -> Result<Option<String>, String>;
/// Every committed file under a directory, recursively; any error means not proven.
pub type List<'a> = &'a mut dyn FnMut(&str) -> Result<Vec<RepoPath>, String>;

/// The directories that hold every workspace member. A5 builds the workspace's packages and their
/// path dependencies, all of which live here; the isolated spike and fuzz workspaces do not.
pub const WORKSPACE_ROOTS: [&str; 3] = ["crates", "bench", "xtask"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// The route names exactly this repository file.
    Resolved(RepoPath),
    /// The route cannot be resolved with confidence; the text says where and why.
    Unresolved(String),
}

/// The listed files of the workspace and every route found in them.
#[derive(Debug)]
pub struct Workspace {
    pub files: BTreeSet<RepoPath>,
    pub routes: Vec<Route>,
}

/// Lists, reads and scans every `.rs` file and `Cargo.toml` under [`WORKSPACE_ROOTS`]. Any listing
/// or read failure is an error: nothing is then proven.
pub fn scan_workspace(read: Read<'_>, list: List<'_>) -> Result<Workspace, String> {
    let mut files = BTreeSet::new();
    for root in WORKSPACE_ROOTS {
        files.extend(list(root)?);
    }
    let mut routes = Vec::new();
    for file in &files {
        let is_source = file.as_str().ends_with(".rs");
        let is_manifest = file.as_str().rsplit('/').next() == Some("Cargo.toml");
        if !is_source && !is_manifest {
            continue;
        }
        let text = read(file)?.ok_or_else(|| format!("`{file}` was listed but is absent"))?;
        if is_source {
            scan_source(file, &text, &mut routes);
        } else {
            scan_manifest(file, &text, &mut routes);
        }
    }
    Ok(Workspace { files, routes })
}

/// The module file's subtree: the file itself and, for `mod.rs`, `lib.rs` or `main.rs`, its
/// directory, otherwise the directory named like the file.
fn subtree_of(module: &RepoPath) -> (&str, String) {
    let text = module.as_str();
    let (dir, name) = text.rsplit_once('/').unwrap_or(("", text));
    let prefix = match name {
        "mod.rs" | "lib.rs" | "main.rs" => format!("{dir}/"),
        _ => format!("{dir}/{}/", name.trim_end_matches(".rs")),
    };
    (text, prefix)
}

/// Whether some route could compile the module's file or any file below it: any unresolved route,
/// or a resolved one that is the module's file or lies in its directory subtree.
pub fn reaches(routes: &[Route], module: &RepoPath) -> bool {
    let (file, prefix) = subtree_of(module);
    routes.iter().any(|route| match route {
        Route::Unresolved(_) => true,
        Route::Resolved(target) => {
            target.as_str() == file || target.as_str().starts_with(prefix.as_str())
        }
    })
}

fn directory_of(file: &RepoPath) -> &str {
    file.as_str().rsplit_once('/').map_or("", |(dir, _)| dir)
}

/// `relative` joined to `directory`, with `.` and `..` folded; `None` when it leaves the repository
/// or is not a plain relative path.
fn join(directory: &str, relative: &str) -> Option<RepoPath> {
    let mut parts: Vec<&str> = directory
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    for part in relative.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            other => parts.push(other),
        }
    }
    RepoPath::parse(&parts.join("/")).ok()
}

/// The text of a plain string literal: no escape, no raw form, not absolute, no drive.
fn plain(literal: &Literal) -> Option<String> {
    let text = literal.to_string();
    let inner = text.strip_prefix('"')?.strip_suffix('"')?;
    let usable = !inner.is_empty() && !inner.contains(['\\', ':']) && !inner.starts_with('/');
    usable.then(|| inner.to_owned())
}

fn resolve(file: &RepoPath, directory: &str, literal: &Literal, what: &str) -> Route {
    match plain(literal).and_then(|text| join(directory, &text)) {
        Some(target) => Route::Resolved(target),
        None => Route::Unresolved(format!("{file}: {what} {literal} cannot be resolved")),
    }
}

fn is_punct(tree: Option<&TokenTree>, expected: char) -> bool {
    matches!(tree, Some(TokenTree::Punct(punct)) if punct.as_char() == expected)
}

fn is_ident(tree: Option<&TokenTree>, expected: &str) -> bool {
    matches!(tree, Some(TokenTree::Ident(name)) if unraw(&name.to_string()) == expected)
}

fn unraw(name: &str) -> &str {
    name.strip_prefix("r#").unwrap_or(name)
}

fn scan_source(file: &RepoPath, text: &str, out: &mut Vec<Route>) {
    match text.parse::<TokenStream>() {
        Ok(stream) => walk(stream, 0, file, out),
        Err(error) => out.push(Route::Unresolved(format!(
            "{file}: cannot be lexed: {error}"
        ))),
    }
}

/// `depth` counts the enclosing delimiter groups: zero is the file's own item list.
fn walk(stream: TokenStream, depth: usize, file: &RepoPath, out: &mut Vec<Route>) {
    let trees: Vec<TokenTree> = stream.into_iter().collect();
    let mut at = 0;
    while at < trees.len() {
        match &trees[at] {
            TokenTree::Ident(name) if unraw(&name.to_string()) == "include" => {
                match (trees.get(at + 1), trees.get(at + 2)) {
                    (Some(TokenTree::Punct(bang)), Some(TokenTree::Group(arguments)))
                        if bang.as_char() == '!' =>
                    {
                        include_arguments(file, arguments.stream(), out);
                        at += 3;
                        continue;
                    }
                    _ => out.push(Route::Unresolved(format!(
                        "{file}: `include` is named without being invoked (an import or an alias)"
                    ))),
                }
            }
            TokenTree::Punct(hash) if hash.as_char() == '#' => {
                let rest = &trees[at + 1..];
                let rest = if is_punct(rest.first(), '!') {
                    &rest[1..]
                } else {
                    rest
                };
                if let Some(TokenTree::Group(body)) = rest.first() {
                    if body.delimiter() == Delimiter::Bracket {
                        attribute(file, body.stream(), depth, out);
                    }
                }
            }
            TokenTree::Group(group) => walk(group.stream(), depth + 1, file, out),
            _ => {}
        }
        at += 1;
    }
}

/// The arguments of an `include!`: one plain literal, or the generated-file form
/// `concat!(env!("OUT_DIR"), "<literal>", ..)`, which names a file a build script writes under the
/// build output directory and no committed source.
fn include_arguments(file: &RepoPath, arguments: TokenStream, out: &mut Vec<Route>) {
    let trees: Vec<TokenTree> = arguments.into_iter().collect();
    if let [TokenTree::Literal(literal)] = trees.as_slice() {
        out.push(resolve(
            file,
            directory_of(file),
            literal,
            "`include!` argument",
        ));
        return;
    }
    if is_generated_include(&trees) {
        return;
    }
    out.push(Route::Unresolved(format!(
        "{file}: `include!` argument is not a plain string literal"
    )));
}

fn is_generated_include(trees: &[TokenTree]) -> bool {
    let [concat, bang, TokenTree::Group(parts)] = trees else {
        return false;
    };
    if !is_ident(Some(concat), "concat") || !is_punct(Some(bang), '!') {
        return false;
    }
    let parts: Vec<TokenTree> = parts.stream().into_iter().collect();
    let [env, bang, TokenTree::Group(variable), comma, tail @ ..] = parts.as_slice() else {
        return false;
    };
    let variable: Vec<TokenTree> = variable.stream().into_iter().collect();
    let names_out_dir = matches!(variable.as_slice(), [TokenTree::Literal(name)] if name.to_string() == "\"OUT_DIR\"");
    if !is_ident(Some(env), "env") || !is_punct(Some(bang), '!') || !names_out_dir {
        return false;
    }
    if !is_punct(Some(comma), ',') || tail.is_empty() {
        return false;
    }
    tail.iter().enumerate().all(|(at, tree)| match tree {
        TokenTree::Literal(literal) => at % 2 == 0 && stays_in_output_directory(literal),
        TokenTree::Punct(punct) => at % 2 == 1 && punct.as_char() == ',',
        _ => false,
    })
}

/// A plain string literal that is appended to the build output directory and cannot climb out of it.
fn stays_in_output_directory(literal: &Literal) -> bool {
    let text = literal.to_string();
    text.strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .is_some_and(|inner| !inner.contains('\\') && inner.split('/').all(|part| part != ".."))
}

/// The inside of one `#[..]`: a `path`, or a `cfg_attr` that may carry one.
fn attribute(file: &RepoPath, body: TokenStream, depth: usize, out: &mut Vec<Route>) {
    let trees: Vec<TokenTree> = body.into_iter().collect();
    if is_ident(trees.first(), "path") {
        path_attributes(file, &trees, depth, out);
    } else if is_ident(trees.first(), "cfg_attr") {
        path_attributes(file, &trees[1..], depth, out);
    }
}

/// Every `path` among `trees`, at any depth of nesting: `path = "literal"` outside an inline module
/// resolves against the file's directory, and every other form is unresolved.
fn path_attributes(file: &RepoPath, trees: &[TokenTree], depth: usize, out: &mut Vec<Route>) {
    for (at, tree) in trees.iter().enumerate() {
        match tree {
            TokenTree::Ident(name) if unraw(&name.to_string()) == "path" => {
                match (trees.get(at + 1), trees.get(at + 2)) {
                    (Some(TokenTree::Punct(equals)), Some(TokenTree::Literal(literal)))
                        if equals.as_char() == '=' && depth == 0 =>
                    {
                        out.push(resolve(file, directory_of(file), literal, "`#[path]`"));
                    }
                    _ => out.push(Route::Unresolved(format!(
                        "{file}: `path` attribute is not `= \"literal\"` at the top of the file"
                    ))),
                }
            }
            TokenTree::Group(group) => {
                let inner: Vec<TokenTree> = group.stream().into_iter().collect();
                path_attributes(file, &inner, depth, out);
            }
            _ => {}
        }
    }
}

/// `text` up to a `#` that is outside a double-quoted string.
fn without_comment(text: &str) -> &str {
    let mut quoted = false;
    for (at, character) in text.char_indices() {
        match character {
            '"' => quoted = !quoted,
            '#' if !quoted => return &text[..at],
            _ => {}
        }
    }
    text
}

/// The target paths a manifest names: `path` in `[lib]`, `[[bin]]`, `[[test]]`, `[[bench]]` and
/// `[[example]]`, and `build` in `[package]`, each as a plain literal on one line. A `path` key
/// anywhere else outside a dependency table, or in any other form, is unresolved. Dependency
/// tables name package directories, which are scanned like any other, so they are skipped.
fn scan_manifest(file: &RepoPath, text: &str, out: &mut Vec<Route>) {
    let directory = directory_of(file);
    let mut section = String::new();
    for raw in text.lines() {
        let line = without_comment(raw).trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') {
            section = line.split_whitespace().collect();
            continue;
        }
        if section.contains("dependencies") {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let (key, value) = (key.trim(), value.trim());
        let target = matches!(
            section.as_str(),
            "[lib]" | "[[bin]]" | "[[test]]" | "[[bench]]" | "[[example]]"
        );
        let names_path = key
            .split('.')
            .any(|part| part.trim().trim_matches('"') == "path");
        let names_build = section == "[package]" && key == "build";
        if !names_path && !names_build {
            continue;
        }
        let literal = value
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            .filter(|inner| !inner.is_empty() && !inner.contains(['\\', ':', '"']))
            .filter(|inner| !inner.starts_with('/'));
        let wanted = (target && key == "path") || names_build;
        match (wanted, literal) {
            (true, Some(inner)) => match join(directory, inner) {
                Some(target) => out.push(Route::Resolved(target)),
                None => out.push(Route::Unresolved(format!(
                    "{file}: `{key}` {value} leaves the repository"
                ))),
            },
            (true, None) if names_build && matches!(value, "false" | "true") => {}
            _ => out.push(Route::Unresolved(format!(
                "{file}: `{key} = {value}` is not a plain target path"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn path(text: &str) -> RepoPath {
        RepoPath::parse(text).expect("path")
    }

    fn routes_of(file: &str, text: &str) -> Vec<Route> {
        let mut out = Vec::new();
        scan_source(&path(file), text, &mut out);
        out
    }

    fn resolved(target: &str) -> Route {
        Route::Resolved(path(target))
    }

    fn unresolved(routes: &[Route]) -> bool {
        routes
            .iter()
            .any(|route| matches!(route, Route::Unresolved(_)))
    }

    const FILE: &str = "crates/k/src/kv/mod.rs";

    #[test]
    fn a_literal_route_resolves_against_the_containing_files_directory() {
        for (text, target) in [
            ("#[path = \"a.rs\"] mod a;", "crates/k/src/kv/a.rs"),
            ("#[path=\"sub/a.rs\"]\nmod a;", "crates/k/src/kv/sub/a.rs"),
            ("#[ path\n=\n\"../a.rs\" ] mod a;", "crates/k/src/a.rs"),
            ("#![path = \"./a.rs\"]", "crates/k/src/kv/a.rs"),
            ("include!(\"../../tests/a.rs\");", "crates/k/tests/a.rs"),
            ("std::include!(\"a.rs\");", "crates/k/src/kv/a.rs"),
            ("fn f() { include ! ( \"a.rs\" ); }", "crates/k/src/kv/a.rs"),
            (
                "macro_rules! m { () => { include!(\"a.rs\") } }",
                "crates/k/src/kv/a.rs",
            ),
            (
                "#[cfg_attr(unix, path = \"a.rs\")] mod a;",
                "crates/k/src/kv/a.rs",
            ),
            (
                "#[cfg_attr(\n    unix,\n    cfg_attr(not(test), path = \"a.rs\"),\n    allow(dead_code)\n)]\nmod a;",
                "crates/k/src/kv/a.rs",
            ),
        ] {
            assert_eq!(routes_of(FILE, text), [resolved(target)], "{text}");
        }
        assert_eq!(
            routes_of("crates/k/src/lib.rs", "#[path = \"../x/a.rs\"] mod a;"),
            [resolved("crates/k/x/a.rs")]
        );
    }

    #[test]
    fn what_cannot_be_resolved_with_confidence_is_unresolved() {
        for text in [
            "include!(concat!(\"a\", \".rs\"));",
            "include!(concat!(\n    \"kv/\",\n    \"a.rs\"\n));",
            "include!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/a.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), env!(\"X\")));",
            "include!(concat!(env!(\"OUT_DIR\")));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/a.rs\" \"/b.rs\"));",
            "include!(NAME);",
            "include!(r#\"a.rs\"#);",
            "include!(\"/abs/a.rs\");",
            "include!(\"a\\\\b.rs\");",
            "include!(\"C:a.rs\");",
            "include!(\"../../../../../a.rs\");",
            "include!();",
            "#[path = NAME] mod a;",
            "#[path = concat!(\"a\", \".rs\")] mod a;",
            "#[path(\"a.rs\")] mod a;",
            "#[path] mod a;",
            "mod inline { #[path = \"a.rs\"] mod a; }",
            "fn f() { #[path = \"a.rs\"] mod a; }",
            "macro_rules! m { ($p:literal) => { #[path = $p] mod a; } }",
            "macro_rules! m { ($p:literal) => { include!($p) } }",
            "#[cfg_attr(unix, path = NAME)] mod a;",
            "#[cfg_attr(unix, path(\"a.rs\"))] mod a;",
            "#[cfg_attr(unix, path)] mod a;",
            "#[cfg_attr(unix, cfg_attr(not(test), path = concat!(\"a\", \"b\")))] mod a;",
            "use std::include;",
            "use core::include as inc;",
            "use std::{include};",
            "use std::{include, line};",
            "use std::include as inc; inc!(\"a.rs\");",
            "macro_rules! include { () => {} }",
            "let alias = include;",
            "mod broken { fn { }",
            "const BROKEN: &str = \"unterminated;",
        ] {
            assert!(unresolved(&routes_of(FILE, text)), "{text}");
        }
    }

    #[test]
    fn code_that_names_no_route_has_none() {
        for text in [
            "",
            "mod a;\nfn path() {}\nfn call() { path() }",
            "const NOTE: &str = \"#[path = \\\"a.rs\\\"] include!(\\\"a.rs\\\")\";",
            "// #[path = \"a.rs\"] include!(\"a.rs\")\nfn commented() {}",
            "/* #[path = \"a.rs\"] */ fn block() {}",
            "const X: &str = include_str!(\"a.md\");\nconst Y: &[u8] = include_bytes!(\"a.bin\");",
            "#[cfg_attr(unix, allow(dead_code))]\nfn a() {}",
            "#[cfg_attr(\n    not(test),\n    expect(dead_code, reason = \"a path mentioned in text\")\n)]\nfn b() {}",
            "#[doc = \"include\"]\nfn c() {}",
            "include!(concat!(env!(\"OUT_DIR\"), \"/generated.rs\"));",
            "mod generated {\n    include!(concat!(env!(\"OUT_DIR\"), \"/\", \"generated.rs\",));\n}",
        ] {
            assert_eq!(routes_of(FILE, text), [], "{text}");
        }
    }

    #[test]
    fn manifest_targets_resolve_against_the_manifest_directory() {
        let manifest = path("crates/k/Cargo.toml");
        let scan = |text: &str| {
            let mut out = Vec::new();
            scan_manifest(&manifest, text, &mut out);
            out
        };
        assert_eq!(
            scan(
                "[package]\nname = \"k\"\nbuild = \"build/main.rs\"\n\n[lib]\npath = \"src/x.rs\"\n\
                 [[bin]]\nname = \"b\"\npath = \"src/bin/b.rs\"  # comment\n\
                 [[test]]\npath=\"../other/t.rs\"\n[[bench]]\npath = \"benches/b.rs\"\n\
                 [[example]]\npath = \"examples/e.rs\"\n"
            ),
            [
                resolved("crates/k/build/main.rs"),
                resolved("crates/k/src/x.rs"),
                resolved("crates/k/src/bin/b.rs"),
                resolved("crates/other/t.rs"),
                resolved("crates/k/benches/b.rs"),
                resolved("crates/k/examples/e.rs"),
            ]
        );
        assert_eq!(
            scan(
                "[package]\nbuild = false\n[dependencies]\nx = { path = \"../x\" }\n\
                 [dependencies.y]\npath = \"../y\"\n[dev-dependencies]\nz = { path = \"../z\" }\n\
                 [workspace.dependencies]\nw = { path = \"crates/w\" }\n[features]\nf = []\n"
            ),
            []
        );
        for text in [
            "[lib]\npath = NAME\n",
            "[lib]\npath =\n  \"src/x.rs\"\n",
            "[[test]]\npath = \"/abs/t.rs\"\n",
            "[[test]]\npath = \"../../../t.rs\"\n",
            "[[test]]\npath = 'src/t.rs'\n",
            "[package]\nbuild = NAME\n",
            "[package]\nbuild = [\"a.rs\"]\n",
            "[features]\npath = \"src/x.rs\"\n",
            "lib.path = \"src/x.rs\"\n",
            "[package]\nlib.path = \"src/x.rs\"\n",
            "[target.'cfg(unix)'.lib]\npath = \"src/x.rs\"\n",
        ] {
            assert!(unresolved(&scan(text)), "{text}");
        }
    }

    #[test]
    fn a_route_reaches_a_module_only_inside_its_file_or_directory() {
        let reach = |route: Route, module: &str| reaches(&[route], &path(module));
        let dir_module = "crates/k/src/kv/adapter/mod.rs";
        for target in [
            "crates/k/src/kv/adapter/mod.rs",
            "crates/k/src/kv/adapter/lease.rs",
            "crates/k/src/kv/adapter/deep/x.rs",
        ] {
            assert!(reach(resolved(target), dir_module), "{target}");
        }
        for target in [
            "crates/k/src/kv/mod.rs",
            "crates/k/src/kv/adapter.rs",
            "crates/k/src/kv/adapter_other/x.rs",
            "crates/other/src/kv/adapter/lease.rs",
        ] {
            assert!(!reach(resolved(target), dir_module), "{target}");
        }
        let file_module = "crates/k/src/kv/adapter.rs";
        assert!(reach(resolved("crates/k/src/kv/adapter.rs"), file_module));
        assert!(reach(resolved("crates/k/src/kv/adapter/x.rs"), file_module));
        assert!(!reach(resolved("crates/k/src/kv/adapters.rs"), file_module));
        assert!(reach(Route::Unresolved("anything".into()), dir_module));
        assert!(!reaches(&[], &path(dir_module)));
    }

    #[test]
    fn the_workspace_scan_reads_sources_and_manifests_and_fails_closed() {
        let tree: BTreeMap<String, String> = [
            ("crates/k/src/lib.rs", "#[path = \"x.rs\"] mod x;"),
            ("crates/k/src/x.rs", "pub fn x() {}"),
            ("crates/k/Cargo.toml", "[[test]]\npath = \"src/x.rs\"\n"),
            ("crates/k/README.md", "#[path = \"nothing.rs\"]"),
            ("bench/b/src/main.rs", "include!(\"../a.rs\");"),
            ("xtask/src/main.rs", "fn main() {}"),
            ("spikes/s/src/main.rs", "include!(NAME);"),
        ]
        .iter()
        .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()))
        .collect();
        let listed = |dir: &str| -> Result<Vec<RepoPath>, String> {
            tree.keys()
                .filter(|name| name.starts_with(&format!("{dir}/")))
                .map(|name| RepoPath::parse(name))
                .collect()
        };
        let reader = |file: &RepoPath| Ok(tree.get(file.as_str()).cloned());

        let workspace = scan_workspace(&mut { reader }, &mut { listed }).expect("scans");
        assert_eq!(
            workspace.routes,
            [
                resolved("bench/b/a.rs"),
                resolved("crates/k/src/x.rs"),
                resolved("crates/k/src/x.rs"),
            ],
            "the isolated workspace and non-code files are not read"
        );
        assert_eq!(workspace.files.len(), 6);

        assert!(
            scan_workspace(&mut { reader }, &mut |_| Err("listing failed".to_owned())).is_err()
        );
        assert!(scan_workspace(
            &mut |file| {
                if file.as_str().ends_with("x.rs") {
                    return Err("read failed".to_owned());
                }
                Ok(tree.get(file.as_str()).cloned())
            },
            &mut { listed }
        )
        .is_err());
        assert!(scan_workspace(&mut { reader }, &mut |dir| {
            let mut found = listed(dir)?;
            found.push(path("crates/k/src/gone.rs"));
            Ok(found)
        })
        .is_err());
    }
}
