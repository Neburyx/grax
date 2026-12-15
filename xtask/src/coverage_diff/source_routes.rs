//! Every way a file of the workspace can name another source file: a `#[path]` attribute (also
//! inside `cfg_attr`), an `include!`, and a manifest target path. The module chain of a file proves
//! one way in; this finds the others. A route whose target is a plain string literal is resolved to
//! a repository path; anything else (a computed argument, an alias of `include`, a path inside an
//! inline module, a file that cannot be read or lexed) is unresolved, and an unresolved route could
//! name any file, so callers treat it as reaching everything.
//!
//! Sources are lexed, not parsed as items, so comments and string contents are not code and line
//! layout does not matter.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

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

/// The listed files of the workspace and every route found in them and in the files they lead to.
#[derive(Debug)]
pub struct Workspace {
    pub files: BTreeSet<RepoPath>,
    pub routes: Vec<Route>,
}

/// What one scanned file names.
#[derive(Debug, Default)]
struct Found {
    routes: Vec<Route>,
    /// The resolved targets of its `include!` invocations.
    included: Vec<RepoPath>,
    /// Whether it holds a `path` attribute, in any form.
    path_attribute: bool,
    /// Its out-of-line `mod name;` declarations.
    modules: Vec<ModuleDeclaration>,
    /// The resolved routes whose target is compiled as a crate root or an included file of its own.
    alternate: Vec<RepoPath>,
}

/// An out-of-line `mod name;` and the names of the inline `mod x { }` blocks around it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ModuleDeclaration {
    name: String,
    inline: Vec<String>,
}

/// Hops from a listed file that are followed before the scan gives up, the files followed that
/// were not listed, and the largest such file read. Each overflow is an unresolved route.
const MAX_HOPS: usize = 32;
const MAX_FOLLOWED: usize = 2048;
const MAX_FOLLOWED_BYTES: usize = 8 << 20;

/// Lists, reads and scans every `.rs` file and `Cargo.toml` under [`WORKSPACE_ROOTS`], then follows
/// every resolved route to the file it names, whatever its suffix, and scans that too. A resolved
/// route to a file that is not committed is unresolved. Any listing or read failure is an error:
/// nothing is then proven.
pub fn scan_workspace(read: Read<'_>, list: List<'_>) -> Result<Workspace, String> {
    let mut files = BTreeSet::new();
    for root in WORKSPACE_ROOTS {
        files.extend(list(root)?);
    }
    let mut closure = Closure::default();
    let mut inventory: BTreeMap<String, Vec<RepoPath>> = BTreeMap::new();
    for file in &files {
        inventory
            .entry(file.as_str().to_lowercase())
            .or_default()
            .push(file.clone());
    }
    let mut listed = Vec::new();
    for file in &files {
        let is_source = file.as_str().ends_with(".rs");
        let is_manifest = file.as_str().rsplit('/').next() == Some("Cargo.toml");
        if is_source || is_manifest {
            closure.scanned.insert(file.clone());
            listed.push((file.clone(), is_manifest));
        }
    }
    for (file, is_manifest) in listed {
        let text = read(&file)?.ok_or_else(|| format!("`{file}` was listed but is absent"))?;
        let mut found = Found::default();
        if is_manifest {
            scan_manifest(&file, &text, &mut found);
        } else {
            scan_source(&file, &text, &mut found);
        }
        closure.absorb(&file, found, 0);
    }
    let mut followed = 0;
    loop {
        followed += 1;
        if followed > MAX_FOLLOWED {
            closure.routes.push(Route::Unresolved(format!(
                "more than {MAX_FOLLOWED} files are reached only through routes"
            )));
            break;
        }
        let Some((file, hops)) = closure.pending.pop_front() else {
            // Every file queued so far is scanned: expand the alternate roots, one at a time.
            let next = closure
                .alternate
                .iter()
                .find(|(file, _)| !closure.expanded.contains(*file))
                .map(|(file, hops)| (file.clone(), *hops));
            let Some((file, hops)) = next else {
                break;
            };
            closure.expanded.insert(file.clone());
            for declaration in closure.modules.get(&file).cloned().unwrap_or_default() {
                for candidate in module_candidates(&file, &declaration) {
                    let spellings = inventory.get(&candidate.as_str().to_lowercase());
                    match spellings.map(Vec::as_slice) {
                        Some([only]) => closure.reach_module(&file, only.clone(), hops),
                        Some(several) => {
                            closure.routes.push(Route::Unresolved(format!(
                                "{file}: module candidate {candidate} matches {} committed spellings",
                                several.len()
                            )));
                            for spelling in several {
                                closure.reach_module(&file, spelling.clone(), hops);
                            }
                        }
                        None => {
                            if read(&candidate)?.is_some() {
                                closure.reach_module(&file, candidate, hops);
                            }
                        }
                    }
                }
            }
            continue;
        };
        match read(&file)? {
            None => closure.routes.push(Route::Unresolved(format!(
                "a route names {file}, which is not a committed file"
            ))),
            Some(text) if text.len() > MAX_FOLLOWED_BYTES => {
                closure.routes.push(Route::Unresolved(format!(
                    "{file} is reached by a route and is larger than {MAX_FOLLOWED_BYTES} bytes"
                )));
            }
            Some(text) => {
                let spellings = inventory.entry(file.as_str().to_lowercase()).or_default();
                if !spellings.contains(&file) {
                    spellings.push(file.clone());
                }
                let mut found = Found::default();
                scan_source(&file, &text, &mut found);
                closure.absorb(&file, found, hops);
            }
        }
    }
    // A `#[path]` in code that `include!` pulls into another file resolves against that file's
    // directory, which cannot be known from the included file alone.
    // The same holds for an out-of-line `mod name;`.
    let ambiguous: BTreeSet<RepoPath> = closure
        .with_path_attribute
        .union(&closure.with_modules)
        .cloned()
        .collect();
    for file in closure.included.intersection(&ambiguous) {
        closure.routes.push(Route::Unresolved(format!(
            "{file} is included by `include!` and holds a `path` attribute or a module declaration"
        )));
    }
    Ok(Workspace {
        files,
        routes: closure.routes,
    })
}

/// The scan's working state: every route so far, the files already scanned or queued, and the
/// queue of files reached only through a route, with their distance from a listed file.
#[derive(Default)]
struct Closure {
    routes: Vec<Route>,
    scanned: BTreeSet<RepoPath>,
    pending: VecDeque<(RepoPath, usize)>,
    included: BTreeSet<RepoPath>,
    with_path_attribute: BTreeSet<RepoPath>,
    with_modules: BTreeSet<RepoPath>,
    /// The alternate crate roots and the files they declare, with their distance from a listed file.
    alternate: BTreeMap<RepoPath, usize>,
    expanded: BTreeSet<RepoPath>,
    modules: BTreeMap<RepoPath, Vec<ModuleDeclaration>>,
}

impl Closure {
    fn absorb(&mut self, file: &RepoPath, found: Found, hops: usize) {
        self.included.extend(found.included);
        if found.path_attribute {
            self.with_path_attribute.insert(file.clone());
        }
        if !found.modules.is_empty() {
            self.with_modules.insert(file.clone());
            self.modules.insert(file.clone(), found.modules);
        }
        for target in found.alternate {
            self.alternate.entry(target).or_insert(hops + 1);
        }
        for route in found.routes {
            if let Route::Resolved(target) = &route {
                if self.scanned.insert(target.clone()) {
                    if hops + 1 > MAX_HOPS {
                        self.routes.push(Route::Unresolved(format!(
                            "{file}: route to {target} is more than {MAX_HOPS} hops from a listed file"
                        )));
                    } else {
                        self.pending.push_back((target.clone(), hops + 1));
                    }
                }
            }
            self.routes.push(route);
        }
    }

    /// A module `file` declares resolves to the committed file `target`: a route like any other,
    /// scanned if it was not, and expanded in its turn.
    fn reach_module(&mut self, file: &RepoPath, target: RepoPath, hops: usize) {
        if hops + 1 > MAX_HOPS {
            self.routes.push(Route::Unresolved(format!(
                "{file}: module {target} is more than {MAX_HOPS} hops from a listed file"
            )));
            return;
        }
        self.alternate.entry(target.clone()).or_insert(hops + 1);
        if self.scanned.insert(target.clone()) {
            self.pending.push_back((target.clone(), hops + 1));
        }
        self.routes.push(Route::Resolved(target));
    }
}

/// Where `mod name;` can resolve for a declaration in `file`: beside the file or below a directory
/// named like it, as `name.rs` or `name/mod.rs`, inside the directories of the inline modules around
/// the declaration. Both styles are tried for every file, because one reached by a route can be either.
fn module_candidates(file: &RepoPath, declaration: &ModuleDeclaration) -> Vec<RepoPath> {
    let directory = directory_of(file);
    let name = file.as_str().rsplit('/').next().unwrap_or("");
    let stem = name.strip_suffix(".rs").unwrap_or(name);
    let inline = declaration.inline.join("/");
    let module = &declaration.name;
    let mut found = Vec::new();
    for base in [directory.to_owned(), format!("{directory}/{stem}")] {
        for tail in [format!("{module}.rs"), format!("{module}/mod.rs")] {
            let joined: Vec<&str> = [base.as_str(), inline.as_str(), tail.as_str()]
                .into_iter()
                .filter(|part| !part.is_empty())
                .collect();
            found.extend(RepoPath::parse(&joined.join("/")).ok());
        }
    }
    found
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
/// Names are compared lowercased, so a differently cased spelling of the same file, as on a
/// case-insensitive worktree, is a hit too.
pub fn reaches(routes: &[Route], module: &RepoPath) -> bool {
    let (file, prefix) = subtree_of(module);
    let (file, prefix) = (file.to_lowercase(), prefix.to_lowercase());
    routes.iter().any(|route| match route {
        Route::Unresolved(_) => true,
        Route::Resolved(target) => {
            let target = target.as_str().to_lowercase();
            target == file || target.starts_with(&prefix)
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

fn scan_source(file: &RepoPath, text: &str, out: &mut Found) {
    match text.parse::<TokenStream>() {
        Ok(stream) => walk(stream, 0, &[], file, out),
        Err(error) => out.routes.push(Route::Unresolved(format!(
            "{file}: cannot be lexed: {error}"
        ))),
    }
}

/// `depth` counts the enclosing delimiter groups: zero is the file's own item list.
fn walk(stream: TokenStream, depth: usize, inline: &[String], file: &RepoPath, out: &mut Found) {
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
                    _ => out.routes.push(Route::Unresolved(format!(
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
            TokenTree::Ident(keyword) if unraw(&keyword.to_string()) == "mod" => {
                if let Some(TokenTree::Ident(name)) = trees.get(at + 1) {
                    let name = unraw(&name.to_string()).to_owned();
                    match trees.get(at + 2) {
                        Some(TokenTree::Punct(end)) if end.as_char() == ';' => {
                            out.modules.push(ModuleDeclaration {
                                name,
                                inline: inline.to_vec(),
                            });
                            at += 3;
                            continue;
                        }
                        Some(TokenTree::Group(body)) if body.delimiter() == Delimiter::Brace => {
                            let inside = [inline, &[name][..]].concat();
                            walk(body.stream(), depth + 1, &inside, file, out);
                            at += 3;
                            continue;
                        }
                        _ => {}
                    }
                }
            }
            TokenTree::Group(group) => walk(group.stream(), depth + 1, inline, file, out),
            _ => {}
        }
        at += 1;
    }
}

/// The arguments of an `include!`: one plain literal, or the generated-file form
/// `concat!(env!("OUT_DIR"), "<literal>", ..)`, which names a file a build script writes under the
/// build output directory and no committed source.
fn include_arguments(file: &RepoPath, arguments: TokenStream, out: &mut Found) {
    let trees: Vec<TokenTree> = arguments.into_iter().collect();
    if let [TokenTree::Literal(literal)] = trees.as_slice() {
        let route = resolve(file, directory_of(file), literal, "`include!` argument");
        if let Route::Resolved(target) = &route {
            out.included.push(target.clone());
            out.alternate.push(target.clone());
        }
        out.routes.push(route);
        return;
    }
    if is_generated_include(&trees) {
        return;
    }
    out.routes.push(Route::Unresolved(format!(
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
    let mut suffix = String::new();
    for (at, tree) in tail.iter().enumerate() {
        match tree {
            TokenTree::Literal(literal) if at % 2 == 0 => match string_body(literal) {
                Some(body) => suffix.push_str(&body),
                None => return false,
            },
            TokenTree::Punct(punct) if at % 2 == 1 && punct.as_char() == ',' => {}
            _ => return false,
        }
    }
    stays_in_output_directory(&suffix)
}

/// The text of a plain string literal: no escape and no raw form.
fn string_body(literal: &Literal) -> Option<String> {
    let text = literal.to_string();
    let inner = text.strip_prefix('"')?.strip_suffix('"')?;
    (!inner.contains('\\')).then(|| inner.to_owned())
}

/// What follows `env!("OUT_DIR")` once the literals are joined: it must begin with a separator, so
/// it names something inside the directory, and carry no drive prefix, backslash or parent
/// traversal anywhere in the joined text, and end in a file name.
fn stays_in_output_directory(suffix: &str) -> bool {
    suffix.starts_with('/')
        && !suffix.contains([':', '\\'])
        && suffix.split('/').all(|part| part != "..")
        && suffix
            .rsplit('/')
            .next()
            .is_some_and(|name| !name.is_empty() && name != ".")
}

/// The inside of one `#[..]`: a `path`, or a `cfg_attr` that may carry one.
fn attribute(file: &RepoPath, body: TokenStream, depth: usize, out: &mut Found) {
    let trees: Vec<TokenTree> = body.into_iter().collect();
    if is_ident(trees.first(), "path") {
        path_attributes(file, &trees, depth, out);
    } else if is_ident(trees.first(), "cfg_attr") {
        path_attributes(file, &trees[1..], depth, out);
    }
}

/// Every `path` among `trees`, at any depth of nesting: `path = "literal"` outside an inline module
/// resolves against the file's directory, and every other form is unresolved.
fn path_attributes(file: &RepoPath, trees: &[TokenTree], depth: usize, out: &mut Found) {
    for (at, tree) in trees.iter().enumerate() {
        match tree {
            TokenTree::Ident(name) if unraw(&name.to_string()) == "path" => {
                out.path_attribute = true;
                match (trees.get(at + 1), trees.get(at + 2)) {
                    (Some(TokenTree::Punct(equals)), Some(TokenTree::Literal(literal)))
                        if equals.as_char() == '=' && depth == 0 =>
                    {
                        let route = resolve(file, directory_of(file), literal, "`#[path]`");
                        if let Route::Resolved(target) = &route {
                            out.alternate.push(target.clone());
                        }
                        out.routes.push(route);
                    }
                    _ => out.routes.push(Route::Unresolved(format!(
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

/// Manifest keys that name no source file, in a target table and in `[package]`.
const TARGET_KEYS: [&str; 14] = [
    "name",
    "test",
    "doctest",
    "bench",
    "doc",
    "harness",
    "edition",
    "crate-type",
    "crate_type",
    "required-features",
    "proc-macro",
    "proc_macro",
    "plugin",
    "doc-scrape-examples",
];
const PACKAGE_KEYS: [&str; 26] = [
    "name",
    "version",
    "edition",
    "rust-version",
    "description",
    "license",
    "license-file",
    "authors",
    "repository",
    "homepage",
    "documentation",
    "readme",
    "keywords",
    "categories",
    "publish",
    "autolib",
    "autobins",
    "autoexamples",
    "autotests",
    "autobenches",
    "default-run",
    "resolver",
    "links",
    "exclude",
    "include",
    "metadata",
];
const DEPENDENCY_TABLES: [&str; 3] = ["dependencies", "dev-dependencies", "build-dependencies"];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Table {
    /// `[lib]` and the target arrays: a `path` key names a source file.
    Target,
    /// `[package]`: a `build` key names a source file.
    Package,
    /// A table whose keys cannot name a source file.
    Skipped,
}

/// `raw` without its comment, with `depth` moved by the brackets and braces outside strings. An
/// unterminated string or a bracket closed before it opened is an error.
fn code_of(raw: &str, depth: &mut i32) -> Result<String, ()> {
    let mut code = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for character in raw.chars() {
        match quote {
            Some(open) => {
                code.push(character);
                if escaped {
                    escaped = false;
                } else if open == '"' && character == '\\' {
                    escaped = true;
                } else if character == open {
                    quote = None;
                }
            }
            None => match character {
                '"' | '\'' => {
                    quote = Some(character);
                    code.push(character);
                }
                '#' => break,
                '[' | '{' => {
                    *depth += 1;
                    code.push(character);
                }
                ']' | '}' => {
                    *depth -= 1;
                    if *depth < 0 {
                        return Err(());
                    }
                    code.push(character);
                }
                _ => code.push(character),
            },
        }
    }
    if quote.is_some() {
        return Err(());
    }
    Ok(code)
}

fn is_bare(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The dotted segments of a table header: bare names, or a name in matching quotes with no escape.
/// Each is returned with whether it was quoted.
fn header_segments(inner: &str) -> Option<Vec<(String, bool)>> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    for character in inner.chars() {
        match quote {
            Some(open) => {
                current.push(character);
                if character == open {
                    quote = None;
                }
            }
            None if character == '"' || character == '\'' => {
                quote = Some(character);
                current.push(character);
            }
            None if character == '.' => segments.push(std::mem::take(&mut current)),
            None => current.push(character),
        }
    }
    if quote.is_some() {
        return None;
    }
    segments.push(current);
    segments
        .into_iter()
        .map(|segment| {
            let segment = segment.trim();
            if is_bare(segment) {
                return Some((segment.to_owned(), false));
            }
            let open = segment.chars().next().filter(|c| *c == '"' || *c == '\'')?;
            let body = segment.strip_prefix(open)?.strip_suffix(open)?;
            (!body.is_empty() && !body.contains([open, '\\'])).then(|| (body.to_owned(), true))
        })
        .collect()
}

fn is_dependency_table(names: &[&str]) -> bool {
    match names {
        ["workspace", "dependencies"] | ["workspace", "dependencies", _] => true,
        [table] | [table, _] => DEPENDENCY_TABLES.contains(table),
        _ => false,
    }
}

/// The kind of table a header line opens; `None` when it is not understood exactly.
fn classify_header(line: &str) -> Option<Table> {
    let (inner, array) = match line.strip_prefix("[[") {
        Some(rest) => (rest.strip_suffix("]]")?, true),
        None => (line.strip_prefix('[')?.strip_suffix(']')?, false),
    };
    let segments = header_segments(inner)?;
    let names: Vec<&str> = segments.iter().map(|(name, _)| name.as_str()).collect();
    if segments.iter().any(|(_, quoted)| *quoted) {
        let only_the_target_name_is_quoted = segments
            .iter()
            .enumerate()
            .all(|(at, (_, quoted))| !quoted || at == 1)
            && names.len() >= 3
            && names[0] == "target";
        return (!array && only_the_target_name_is_quoted && is_dependency_table(&names[2..]))
            .then_some(Table::Skipped);
    }
    match (array, names.as_slice()) {
        (false, ["package"]) => Some(Table::Package),
        (false, ["lib"]) => Some(Table::Target),
        (true, ["bin" | "test" | "bench" | "example"]) => Some(Table::Target),
        (false, names) if is_dependency_table(names) => Some(Table::Skipped),
        (
            false,
            ["features"]
            | ["workspace"]
            | ["badges"]
            | ["workspace", "package"]
            | ["profile", _]
            | ["patch", _]
            | ["lints", ..]
            | ["workspace", "lints", ..]
            | ["workspace", "metadata", ..]
            | ["package", "metadata", ..],
        ) => Some(Table::Skipped),
        _ => None,
    }
}

/// The inside of a single-line `"double-quoted literal"` value that is a plain relative path.
fn quoted_path(value: &str) -> Option<&str> {
    let inner = value.strip_prefix('"')?.strip_suffix('"')?;
    (!inner.is_empty() && !inner.contains(['"', '\\', ':']) && !inner.starts_with('/'))
        .then_some(inner)
}

/// The target paths a manifest names: a bare `path` key in `[lib]`, `[[bin]]`, `[[test]]`,
/// `[[bench]]` and `[[example]]`, and a bare `build` key in `[package]`, each with a single-line
/// double-quoted literal. The manifest is not parsed as TOML, so anything not read exactly this way
/// is unresolved: a quoted or dotted key, an inline table, a single-quoted, escaped or multi-line
/// value, an unknown key or table header, a key before the first header, a triple-quoted string, an
/// unterminated string or an unbalanced bracket. Dependency tables name package directories, which
/// are scanned like any other, so their keys are skipped.
fn scan_manifest(file: &RepoPath, text: &str, out: &mut Found) {
    let directory = directory_of(file);
    let fail = |out: &mut Found, why: String| {
        out.routes.push(Route::Unresolved(format!("{file}: {why}")));
    };
    if text.contains("\"\"\"") || text.contains("'''") {
        fail(out, "a multi-line string is not read".to_owned());
        return;
    }
    let mut table = None;
    let mut depth = 0;
    for raw in text.lines() {
        let continuation = depth > 0;
        let Ok(code) = code_of(raw, &mut depth) else {
            fail(out, format!("cannot be read: `{}`", raw.trim()));
            return;
        };
        let line = code.trim();
        if continuation || line.is_empty() {
            continue;
        }
        if line.starts_with('[') {
            table = classify_header(line);
            if table.is_none() || depth != 0 {
                fail(out, format!("table header `{line}` is not understood"));
                table = Some(Table::Skipped);
                depth = 0;
            }
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            fail(out, format!("`{line}` is not a `key = value` line"));
            return;
        };
        let (key, value) = (key.trim(), value.trim());
        let single_line = depth == 0;
        let first = key.split('.').next().unwrap_or("").trim();
        let dotted_bare = key.split('.').all(|part| is_bare(part.trim()));
        match table {
            None => fail(out, format!("`{key}` comes before the first table header")),
            Some(Table::Skipped) => {}
            Some(Table::Target) if key == "path" => {
                match quoted_path(value).filter(|_| single_line) {
                    Some(inner) => resolved_target(out, file, directory, inner),
                    None => fail(
                        out,
                        format!("`path = {value}` is not a double-quoted literal"),
                    ),
                }
            }
            Some(Table::Package) if key == "build" => match value {
                "false" | "true" => {}
                _ => match quoted_path(value).filter(|_| single_line) {
                    Some(inner) => resolved_target(out, file, directory, inner),
                    None => fail(
                        out,
                        format!("`build = {value}` is not a double-quoted literal"),
                    ),
                },
            },
            Some(Table::Target) if dotted_bare && is_exact(first, key, &TARGET_KEYS) => {}
            Some(Table::Package) if dotted_bare && PACKAGE_KEYS.contains(&first) => {}
            Some(_) => fail(out, format!("key `{key}` is not understood")),
        }
    }
    if depth != 0 {
        fail(out, "an array or table is still open at the end".to_owned());
    }
}

/// `key` is one of `names`, with no dotted tail.
fn is_exact(first: &str, key: &str, names: &[&str]) -> bool {
    first == key && names.contains(&key)
}

fn resolved_target(out: &mut Found, file: &RepoPath, directory: &str, inner: &str) {
    out.routes.push(match join(directory, inner) {
        Some(target) => {
            if !is_conventional_root(directory, &target) {
                out.alternate.push(target.clone());
            }
            Route::Resolved(target)
        }
        None => Route::Unresolved(format!("{file}: `{inner}` leaves the repository")),
    });
}

/// Whether `target` is one of the package's default crate roots: `src/lib.rs`, `src/main.rs`,
/// `build.rs`, and a file or a `main.rs` in a directory directly under `src/bin`, `tests`,
/// `benches` or `examples`. The library tree below `src/lib.rs` is compiled by its own
/// declarations, which the module chain proves, so it is not an alternate root.
fn is_conventional_root(directory: &str, target: &RepoPath) -> bool {
    let Some(relative) = target
        .as_str()
        .strip_prefix(directory)
        .map(|rest| rest.trim_start_matches('/'))
    else {
        return false;
    };
    let parts: Vec<&str> = relative.split('/').collect();
    match parts.as_slice() {
        ["src", "lib.rs" | "main.rs"] | ["build.rs"] => true,
        ["src", "bin", file] | ["tests" | "benches" | "examples", file] => file.ends_with(".rs"),
        ["src", "bin", _, "main.rs"] | ["tests" | "benches" | "examples", _, "main.rs"] => true,
        _ => false,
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
        let mut out = Found::default();
        scan_source(&path(file), text, &mut out);
        out.routes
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
            "include!(concat!(env!(\"OUT_DIR\"), \"/.\", \"./witness.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/..\", \"/witness.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/../witness.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/a/../witness.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"generated.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"gen\", \"/erated.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/.\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/C:/x.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"\\\\x.rs\"));",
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
            let mut out = Found::default();
            scan_manifest(&manifest, text, &mut out);
            out.routes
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
                 [workspace.dependencies]\nw = { path = \"crates/w\" }\n[features]\nf = []\npath = \"src/x.rs\"\n"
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
            "lib.path = \"src/x.rs\"\n",
            "[package]\nlib.path = \"src/x.rs\"\n",
            "[target.'cfg(unix)'.lib]\npath = \"src/x.rs\"\n",
            // Key and header syntax the scan does not read exactly.
            "[[test]]\n'path' = \"src/t.rs\"\n",
            "[[test]]\n\"path\" = \"src/t.rs\"\n",
            "[[test]]\npath = \"src/t.rs\" \"x\"\n",
            "[[test]]\npath = \"src\\\\t.rs\"\n",
            "[[test]]\npath = [\n  \"src/t.rs\",\n]\n",
            "[[test]]\npath\n = \"src/t.rs\"\n",
            "[package]\n\"build\" = \"b.rs\"\n",
            "[package]\n'build' = \"b.rs\"\n",
            "[package]\nbuild.path = \"b.rs\"\n",
            "[package]\nbuild = 'b.rs'\n",
            "[package]\nbuild = { path = \"b.rs\" }\n",
            "[package]\nbuild = \"\"\"b.rs\"\"\"\n",
            "[package]\nname = \"k\"\nlib.path = \"x.rs\"\n",
            "[package]\nlib = { path = \"src/x.rs\" }\n",
            "[package]\nbin = [{ path = \"src/x.rs\" }]\n",
            "[lib]\n\"path\" = \"src/x.rs\"\n",
            "[lib]\nlib.path = \"src/x.rs\"\n",
            "[lib]\npath.x = \"src/x.rs\"\n",
            "[lib]\nunknown = true\n",
            "[[test]]\nname.path = \"x\"\n",
            "lib = { path = \"src/x.rs\" }\n",
            "bin = [{ path = \"src/x.rs\" }]\n",
            "[[lib]]\npath = \"src/x.rs\"\n",
            "[bin]\npath = \"src/x.rs\"\n",
            "[[package]]\nname = \"k\"\n",
            "[\"lib\"]\npath = \"src/x.rs\"\n",
            "['lib']\npath = \"src/x.rs\"\n",
            "[lib.extra]\npath = \"src/x.rs\"\n",
            "[target.\"cfg(unix)\".lib]\npath = \"src/x.rs\"\n",
            "[target.cfg(unix).lib]\n",
            "[unknown]\nx = 1\n",
            "[lib\npath = \"src/x.rs\"\n",
            "[lib] trailing\npath = \"src/x.rs\"\n",
            "[lib]\npath = \"unterminated\n",
            "[lib]\nname = 'open\n",
            "[lib]\npath = \"src/x.rs\"]\n",
            "[features]\nf = [\n  \"a\",\n",
            "[features]\nf = \"\"\"\n[[test]]\n\"\"\"\n",
            "[features]\nf = '''\nx\n'''\n",
            "[lib]\nnot a key line\n",
        ] {
            assert!(unresolved(&scan(text)), "{text}");
        }
    }

    #[test]
    fn the_manifest_forms_of_the_real_tree_are_read_without_complaint() {
        let manifest = path("crates/k/Cargo.toml");
        let mut out = Found::default();
        scan_manifest(
            &manifest,
            "# comment\n[package]\nname = \"k\" # trailing\nversion.workspace = true\n\
             edition.workspace = true\ndescription = \"a # not a comment, a [bracket] and 'quotes'\"\n\
             publish = false\nkeywords = [\n  \"a\",\n  \"[[test]]\",\n]\n\n\
             [package.metadata]\ncargo-fuzz = true\n\n\
             [features]\ndefault = []\nx = [\n  \"y\",\n]\n\n\
             [dependencies]\na.workspace = true\nb = { path = \"../b\", features = [\"c\"] }\n\n\
             [dependencies.d]\npath = \"../d\"\n\n\
             [dev-dependencies]\ne = { path = \"../e\" }\n\n\
             [build-dependencies]\nf.workspace = true\n\n\
             [target.'cfg(unix)'.dependencies]\ng = \"1\"\n\n\
             [target.\"cfg(windows)\".dev-dependencies]\nh = \"1\"\n\n\
             [workspace]\nmembers = [\".\"]\n\n\
             [lints.rust]\nunsafe_code = \"forbid\"\n\n\
             [[bin]]\nname = \"b\"\npath = \"src/main.rs\"\ntest = false\ndoc = false\nbench = false\n\n\
             [[bench]]\nname = \"smoke\"\nharness = false\n\n\
             [profile.release]\nlto = true\n",
            &mut out,
        );
        assert_eq!(out.routes, [resolved("crates/k/src/main.rs")]);
    }

    #[test]
    fn a_generated_include_is_judged_on_the_joined_path() {
        for text in [
            "include!(concat!(env!(\"OUT_DIR\"), \"/a.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/sub\", \"/a.rs\",));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/a/./b.rs\"));",
            "include!(concat!(env!(\"OUT_DIR\"), \"/..a\", \"/b.rs\"));",
        ] {
            assert_eq!(routes_of(FILE, text), [], "{text}");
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
        for target in [
            "crates/k/src/kv/ADAPTER/lease.rs",
            "crates/K/src/kv/adapter/Mod.rs",
            "crates/k/SRC/kv/Adapter/deep/x.rs",
        ] {
            assert!(reach(resolved(target), dir_module), "{target}");
        }
        assert!(reach(resolved("crates/k/src/kv/ADAPTER.rs"), file_module));
        assert!(reach(resolved("crates/k/src/kv/Adapter/x.rs"), file_module));
        assert!(!reach(resolved("crates/k/src/kv/ADAPTERS.rs"), file_module));
    }

    #[test]
    fn the_workspace_scan_reads_sources_and_manifests_and_fails_closed() {
        let tree: BTreeMap<String, String> = [
            ("crates/k/src/lib.rs", "#[path = \"x.rs\"] mod x;"),
            ("crates/k/src/x.rs", "pub fn x() {}"),
            ("crates/k/Cargo.toml", "[[test]]\npath = \"src/x.rs\"\n"),
            ("crates/k/README.md", "#[path = \"nothing.rs\"]"),
            ("bench/b/src/main.rs", "include!(\"../a.rs\");"),
            ("bench/b/a.rs", "pub fn a() {}"),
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
        assert_eq!(workspace.files.len(), 7);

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

    #[test]
    fn every_resolved_route_is_followed_whatever_its_suffix() {
        let reaching = |tree: &[(&str, &str)], module: &str| -> (Vec<Route>, bool) {
            let tree: BTreeMap<String, String> = tree
                .iter()
                .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()))
                .collect();
            let workspace = scan_workspace(
                &mut |file| Ok(tree.get(file.as_str()).cloned()),
                &mut |dir| {
                    tree.keys()
                        .filter(|name| name.starts_with(&format!("{dir}/")))
                        .map(|name| RepoPath::parse(name))
                        .collect()
                },
            )
            .expect("scans");
            let reached = reaches(&workspace.routes, &path(module));
            (workspace.routes, reached)
        };
        let module = "crates/k/src/kv/adapter/mod.rs";
        let base = [
            ("crates/k/src/kv/adapter/mod.rs", "mod lease;"),
            ("crates/k/src/kv/adapter/lease.rs", "pub fn l() {}"),
        ];
        let with = |extra: &[(&str, &str)]| {
            let mut tree = base.to_vec();
            tree.extend_from_slice(extra);
            reaching(&tree, module)
        };

        // A second hop through a file with another suffix, in or out of the listed roots.
        for (name, extra) in [
            (
                "an .inc file includes the module",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    ("crates/k/src/a.inc", "include!(\"kv/adapter/lease.rs\");"),
                ],
            ),
            (
                "an .inc file reaches it by path",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    (
                        "crates/k/src/a.inc",
                        "#[path = \"kv/adapter/lease.rs\"] mod lease;",
                    ),
                ],
            ),
            (
                "a chain of three hops",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    ("crates/k/src/a.inc", "include!(\"b.txt\");"),
                    ("crates/k/src/b.txt", "include!(\"kv/adapter/lease.rs\");"),
                ],
            ),
            (
                "a file outside the listed roots",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"../../../docs/a.inc\");"),
                    (
                        "docs/a.inc",
                        "include!(\"../crates/k/src/kv/adapter/lease.rs\");",
                    ),
                ],
            ),
            (
                "a manifest target of another suffix",
                vec![
                    (
                        "crates/k/Cargo.toml",
                        "[[test]]\nname = \"t\"\npath = \"tests/t.inc\"\n",
                    ),
                    (
                        "crates/k/tests/t.inc",
                        "include!(\"../src/kv/adapter/lease.rs\");",
                    ),
                ],
            ),
            (
                "a differently cased spelling",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    ("crates/k/src/a.inc", "include!(\"kv/ADAPTER/Lease.rs\");"),
                    ("crates/k/src/kv/ADAPTER/Lease.rs", "pub fn other() {}"),
                ],
            ),
            (
                "a route to a file that is not committed",
                vec![("crates/k/src/lib.rs", "include!(\"missing.inc\");")],
            ),
            (
                "a path attribute inside an included file",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    ("crates/k/src/a.inc", "#[path = \"harmless.rs\"] mod h;"),
                    ("crates/k/src/harmless.rs", "pub fn h() {}"),
                ],
            ),
        ] {
            let (routes, reached) = with(&extra);
            assert!(reached, "{name}: {routes:?}");
        }

        // Routes that lead only to unrelated committed files, and cycles, leave the module alone.
        for (name, extra) in [
            (
                "an unrelated route with no onward route",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    ("crates/k/src/a.inc", "pub fn a() {}"),
                ],
            ),
            (
                "an unrelated route to a file with an unrelated onward route",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    ("crates/k/src/a.inc", "include!(\"b.inc\");"),
                    ("crates/k/src/b.inc", "pub fn b() {}"),
                ],
            ),
            (
                "a cycle",
                vec![
                    ("crates/k/src/lib.rs", "include!(\"a.inc\");"),
                    ("crates/k/src/a.inc", "include!(\"b.inc\");"),
                    ("crates/k/src/b.inc", "include!(\"a.inc\");"),
                ],
            ),
            (
                "a path attribute in a file that is not included",
                vec![
                    ("crates/k/src/lib.rs", "#[path = \"harmless.rs\"] mod h;"),
                    ("crates/k/src/harmless.rs", "pub fn h() {}"),
                ],
            ),
        ] {
            let (routes, reached) = with(&extra);
            assert!(!reached, "{name}: {routes:?}");
        }

        // The caps fail closed: a chain longer than the hop limit is unresolved.
        let chain: Vec<(String, String)> = (0..=MAX_HOPS + 2)
            .map(|at| {
                (
                    format!("crates/k/src/c{at}.inc"),
                    format!("include!(\"c{}.inc\");", at + 1),
                )
            })
            .chain([
                (
                    "crates/k/src/lib.rs".to_owned(),
                    "include!(\"c0.inc\");".to_owned(),
                ),
                (
                    format!("crates/k/src/c{}.inc", MAX_HOPS + 3),
                    "pub fn end() {}".to_owned(),
                ),
            ])
            .collect();
        let tree: Vec<(&str, &str)> = base
            .iter()
            .copied()
            .chain(
                chain
                    .iter()
                    .map(|(name, text)| (name.as_str(), text.as_str())),
            )
            .collect();
        assert!(reaching(&tree, module).1, "a chain beyond the hop limit");
        let short: Vec<(&str, &str)> = tree
            .iter()
            .copied()
            .filter(|(name, _)| {
                name.strip_prefix("crates/k/src/c")
                    .and_then(|rest| rest.strip_suffix(".inc"))
                    .and_then(|number| number.parse::<usize>().ok())
                    .is_none_or(|number| number < 5)
            })
            .collect();
        let (_, reached) = reaching(&short, module);
        assert!(reached, "the cut chain names a file that is not committed");
    }

    #[test]
    fn out_of_line_module_declarations_are_recorded_with_their_inline_context() {
        let declared = |text: &str| {
            let mut out = Found::default();
            scan_source(&path(FILE), text, &mut out);
            out.modules
                .into_iter()
                .map(|module| (module.name, module.inline.join("/")))
                .collect::<Vec<_>>()
        };
        let pair = |name: &str, inline: &str| (name.to_owned(), inline.to_owned());
        assert_eq!(
            declared(
                "mod a;\npub mod b;\npub(crate) mod c;\n#[cfg(unix)] mod d;\nmod r#e;\n\
                 mod outer { mod f; mod inner { pub mod g; } }\nmod h { fn x() {} }\n"
            ),
            [
                pair("a", ""),
                pair("b", ""),
                pair("c", ""),
                pair("d", ""),
                pair("e", ""),
                pair("f", "outer"),
                pair("g", "outer/inner"),
            ]
        );
        assert_eq!(
            declared(
                "// mod x;\nconst S: &str = \"mod y;\";\nfn f() { let module = 1; }\n\
                 mod inline_only { pub fn z() {} }\n"
            ),
            []
        );
    }

    #[test]
    fn only_the_unconventional_target_files_of_a_manifest_are_alternate_roots() {
        let alternate = |text: &str| {
            let mut out = Found::default();
            scan_manifest(&path("crates/k/Cargo.toml"), text, &mut out);
            out.alternate
        };
        assert_eq!(
            alternate(
                "[package]\nname = \"k\"\nbuild = \"build.rs\"\n[lib]\npath = \"src/lib.rs\"\n\
                 [[bin]]\npath = \"src/main.rs\"\n[[bin]]\npath = \"src/bin/a.rs\"\n\
                 [[bin]]\npath = \"src/bin/b/main.rs\"\n[[test]]\npath = \"tests/t.rs\"\n\
                 [[bench]]\npath = \"benches/b.rs\"\n[[example]]\npath = \"examples/e/main.rs\"\n"
            ),
            []
        );
        assert_eq!(
            alternate(
                "[[test]]\npath = \"src/kv/check.rs\"\n[[bin]]\npath = \"fuzz_targets/p.rs\"\n\
                 [[test]]\npath = \"tests/deep/x.rs\"\n[[bin]]\npath = \"src/other.rs\"\n\
                 [lib]\npath = \"../other/src/lib.rs\"\n"
            ),
            [
                path("crates/k/src/kv/check.rs"),
                path("crates/k/fuzz_targets/p.rs"),
                path("crates/k/tests/deep/x.rs"),
                path("crates/k/src/other.rs"),
                path("crates/other/src/lib.rs"),
            ]
        );
    }

    #[test]
    fn an_alternate_root_resolves_its_ordinary_module_declarations() {
        let reached = |tree: &[(&str, &str)], module: &str| -> bool {
            let tree: BTreeMap<String, String> = tree
                .iter()
                .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()))
                .collect();
            let workspace = scan_workspace(
                &mut |file| Ok(tree.get(file.as_str()).cloned()),
                &mut |dir| {
                    tree.keys()
                        .filter(|name| name.starts_with(&format!("{dir}/")))
                        .map(|name| RepoPath::parse(name))
                        .collect()
                },
            )
            .expect("scans");
            reaches(&workspace.routes, &path(module))
        };
        let gate = "#[cfg(feature = \"backend-rocksdb\")] mod adapter;";
        let test_target = |target: &str| {
            format!("[package]\nname = \"k\"\n[[test]]\nname = \"t\"\npath = \"{target}\"\n")
        };
        let directory_module = [
            ("crates/k/src/lib.rs", "mod kv;"),
            ("crates/k/src/kv/mod.rs", gate),
            ("crates/k/src/kv/adapter/mod.rs", "mod lease;"),
            ("crates/k/src/kv/adapter/lease.rs", "pub fn l() {}"),
            ("crates/k/src/kv/other.rs", "pub fn o() {}"),
            ("crates/k/src/kv/x/deeper.rs", "pub fn d() {}"),
        ];
        let file_module = [
            ("crates/k/src/lib.rs", "mod kv;"),
            ("crates/k/src/kv/mod.rs", gate),
            ("crates/k/src/kv/adapter.rs", "mod lease;"),
            ("crates/k/src/kv/adapter/lease.rs", "pub fn l() {}"),
        ];
        let dir_module = "crates/k/src/kv/adapter/mod.rs";
        let file_style = "crates/k/src/kv/adapter.rs";
        let manifest = test_target("src/kv/check.rs");
        let alternate_manifest = test_target("src/alt.rs");
        let with = |base: &[(&'static str, &'static str)], extra: &[(&str, &str)], module: &str| {
            let mut tree = base.to_vec();
            tree.extend_from_slice(extra);
            let unique: BTreeMap<&str, &str> = tree.into_iter().collect();
            reached(&unique.into_iter().collect::<Vec<_>>(), module)
        };

        assert!(!with(&directory_module, &[], dir_module));
        for (name, base, module, extra) in [
            (
                "a test target declaring the directory module",
                &directory_module[..],
                dir_module,
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod adapter;"),
                ],
            ),
            (
                "a test target declaring the file module",
                &file_module[..],
                file_style,
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "pub mod adapter;"),
                ],
            ),
            (
                "a declaration deeper in the modules of an alternate root",
                &directory_module[..],
                dir_module,
                vec![
                    ("crates/k/Cargo.toml", alternate_manifest.as_str()),
                    ("crates/k/src/alt.rs", "mod kv;"),
                ],
            ),
            (
                "a path attribute to a file that declares the module",
                &directory_module[..],
                dir_module,
                vec![
                    (
                        "crates/k/src/lib.rs",
                        "mod kv;\n#[path = \"kv/check.rs\"] mod check;",
                    ),
                    ("crates/k/src/kv/check.rs", "mod adapter;"),
                ],
            ),
            (
                "a module below a directory named like the alternate root",
                &directory_module[..],
                "crates/k/src/kv/check/adapter.rs",
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod adapter;"),
                    ("crates/k/src/kv/check/adapter.rs", "pub fn a() {}"),
                ],
            ),
            (
                "a differently cased module name on a case-insensitive checkout",
                &directory_module[..],
                dir_module,
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod Adapter;"),
                ],
            ),
            (
                "a module name that matches two committed spellings",
                &directory_module[..],
                dir_module,
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod OTHER;"),
                    ("crates/k/src/kv/Other.rs", "pub fn o() {}"),
                ],
            ),
            (
                "a declaration inside an inline module of an alternate root",
                &directory_module[..],
                "crates/k/src/kv/x/adapter/mod.rs",
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod x { mod adapter; }"),
                    ("crates/k/src/kv/x/adapter/mod.rs", "pub fn a() {}"),
                ],
            ),
        ] {
            assert!(with(base, &extra, module), "{name}");
        }

        for (name, extra) in [
            (
                "a declaration that resolves to an unrelated file",
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod other;"),
                ],
            ),
            (
                "a name that matches no committed file in any case",
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod Adaptor;"),
                ],
            ),
            (
                "a differently cased name of an unrelated module",
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod OTHER;"),
                ],
            ),
            (
                "a declaration that resolves to nothing",
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod missing;"),
                ],
            ),
            (
                "an inline module of the same name",
                vec![
                    ("crates/k/Cargo.toml", manifest.as_str()),
                    ("crates/k/src/kv/check.rs", "mod adapter { pub fn f() {} }"),
                ],
            ),
            (
                "a conventional integration test root",
                vec![("crates/k/tests/it.rs", "mod adapter;\nmod kv;")],
            ),
            (
                "a declaration in a file the library already declares",
                vec![("crates/k/src/kv/x/mod.rs", "mod deeper;")],
            ),
        ] {
            assert!(!with(&directory_module, &extra, dir_module), "{name}");
        }
    }
}
