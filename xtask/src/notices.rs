//! `cargo xtask notices`: the licences and notices of what the shipped programs hold.
//!
//! The crates are those that `cargo tree` says the programs link for the target and features
//! given: normal dependencies only. Build tools and procedural macros run while the programs are
//! built and are not in them; a crate that a macro's output calls is a normal dependency of its
//! own and stays in. Everything is read from the local registry, locked and offline.

pub mod licence;
pub mod native;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

use crate::feature_policy::workspace_root;
use native::{Native, Tables};

const USAGE: &str = "usage: cargo xtask notices check [--features <list>]\n       \
                     cargo xtask notices write <folder> [--features <list>]";

/// The programs a release holds, and the one platform it is built for.
const PROGRAMS: [&str; 2] = ["grax-cli", "grax-server"];
const TARGET: &str = "x86_64-unknown-linux-gnu";

pub(crate) const NOTICES_FILE: &str = "THIRD-PARTY-NOTICES.txt";
pub(crate) const LIBRARY_FILE: &str = "RUST-LIBRARY-COPYRIGHT.html";

pub struct Request<'a> {
    pub programs: &'a [&'a str],
    pub target: &'a str,
    pub features: Option<&'a str>,
}

pub fn run(args: &[OsString]) -> i32 {
    let words: Option<Vec<&str>> = args.iter().map(|arg| arg.to_str()).collect();
    let (folder, features) = match words.as_deref() {
        Some(["check"]) => (None, None),
        Some(["check", "--features", list]) => (None, Some(*list)),
        Some(["write", folder]) => (Some(*folder), None),
        Some(["write", folder, "--features", list]) => (Some(*folder), Some(*list)),
        _ => {
            eprintln!("{USAGE}");
            return 2;
        }
    };
    let request = Request {
        programs: &PROGRAMS,
        target: TARGET,
        features,
    };
    let root = workspace_root();
    let made = generate(&root, &request, &native::TABLES);
    let library = library_notices(&root, TARGET, folder.is_some());
    match (made, library) {
        (Ok(text), Ok(library)) => match folder.map(|folder| write(folder, &text, &library)) {
            Some(Err(error)) => {
                eprintln!("notices: {error}");
                1
            }
            _ => {
                println!("notices: every part of the programs has its licence and notices");
                0
            }
        },
        (made, library) => {
            let problems = made.err().into_iter().flatten().chain(library.err());
            for problem in problems {
                eprintln!("notices: {problem}");
            }
            1
        }
    }
}

fn write(folder: &str, text: &str, library: &Path) -> Result<(), String> {
    let folder = Path::new(folder);
    std::fs::create_dir_all(folder)
        .and_then(|()| std::fs::write(folder.join(NOTICES_FILE), text))
        .and_then(|()| std::fs::copy(library, folder.join(LIBRARY_FILE)).map(drop))
        .map_err(|error| format!("{} is not written: {error}", folder.display()))
}

/// The toolchain's notices for the standard library, having seen that `foldhash`, which they list,
/// is not one of the library's crates.
/// `own` asks for the target's own library, as what is written out must be.
fn library_notices(root: &Path, target: &str, own: bool) -> Result<PathBuf, String> {
    let rustc = |args: &[&str]| -> Result<PathBuf, String> {
        let output = Command::new("rustc")
            .current_dir(root)
            .args(args)
            .output()
            .map_err(|error| format!("rustc does not start: {error}"))?;
        if !output.status.success() {
            let said = String::from_utf8_lossy(&output.stderr);
            return Err(format!("`rustc {}` failed: {said}", args.join(" ")));
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().into())
    };
    let names = |folder: PathBuf| -> Vec<String> {
        let entries = std::fs::read_dir(folder).into_iter().flatten().flatten();
        entries
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect()
    };
    // A check also runs on machines without the target; it then looks at the host's library.
    let mut libraries = names(rustc(&["--print", "target-libdir", "--target", target])?);
    if !own && !libraries.iter().any(|name| name.starts_with("libstd-")) {
        libraries = names(rustc(&["--print", "target-libdir"])?);
    }
    if !libraries.iter().any(|name| name.starts_with("libstd-")) {
        return Err(format!(
            "the toolchain's standard library is not found (`rustup target add {target}`)"
        ));
    }
    if libraries
        .iter()
        .any(|name| name.starts_with("libfoldhash-"))
    {
        return Err(
            "`foldhash` is now part of the standard library; look at its licence".to_owned(),
        );
    }
    let notices = rustc(&["--print", "sysroot"])?.join("share/doc/rust/COPYRIGHT-library.html");
    let text = std::fs::read_to_string(&notices).unwrap_or_default();
    match is_library_notices(&text) {
        true => Ok(notices),
        false => Err(format!(
            "the toolchain has no notices of its library at {}",
            notices.display()
        )),
    }
}

fn is_library_notices(html: &str) -> bool {
    html.contains("<h1>Copyright notices for The Rust Standard Library</h1>")
}

/// A crate of the programs, from somewhere other than this workspace.
struct Crate {
    name: String,
    version: String,
    features: String,
    licence: Option<String>,
    authors: Vec<String>,
    folder: PathBuf,
    /// Named by the manifest, when its licence is a file.
    licence_file: Option<String>,
}

fn cargo(root: &Path, request: &Request, args: &[&str]) -> Result<String, String> {
    let mut cargo = crate::gate::cargo();
    cargo
        .current_dir(root)
        .args(args)
        .args(["--locked", "--offline"]);
    if let Some(features) = request.features {
        cargo.args(["--features", features]);
    }
    let output = cargo
        .output()
        .map_err(|error| format!("cargo does not start: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "`cargo {}` failed (a crate that is not on this machine is fetched with \
             `cargo fetch --locked`): {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The crates linked into the programs, and the version of the first program.
fn crates(root: &Path, request: &Request) -> Result<(Vec<Crate>, String), String> {
    let mut tree = vec![
        "tree",
        "--target",
        request.target,
        "-e",
        "normal,no-proc-macro",
    ];
    tree.extend(["--prefix", "none", "--format", "{p}|{f}"]);
    for program in request.programs {
        tree.extend(["-p", *program]);
    }
    let tree = cargo(root, request, &tree)?;
    let metadata = [
        "metadata",
        "--format-version=1",
        "--filter-platform",
        request.target,
    ];
    let metadata: Value = serde_json::from_str(&cargo(root, request, &metadata)?)
        .map_err(|error| format!("cargo metadata is not JSON: {error}"))?;
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let packages = by_name_and_version(&metadata)?;
    let members: BTreeSet<&str> = metadata["workspace_members"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let mut linked = BTreeMap::new();
    let mut ours = None;
    // A line is `name vVERSION [(where from)]|features`; blank lines part the programs.
    for line in tree.lines().filter(|line| !line.is_empty()) {
        let (package, features) = line.split_once('|').ok_or("cargo tree: no features")?;
        let mut words = package.split_whitespace();
        let (Some(name), Some(version)) = (words.next(), words.next()) else {
            return Err(format!("cargo tree: `{line}` is not a package"));
        };
        let version = version.trim_start_matches('v');
        let package = packages
            .get(&(name.to_owned(), version.to_owned()))
            .ok_or_else(|| format!("cargo metadata does not know {name} {version}"))?;
        if members.contains(package["id"].as_str().unwrap_or_default()) {
            if request.programs.first() == Some(&name) {
                ours = Some(version.to_owned());
            }
            continue;
        }
        let manifest = PathBuf::from(text(&package["manifest_path"]));
        let authors = package["authors"].as_array().into_iter().flatten();
        linked.insert(
            (name.to_owned(), version.to_owned()),
            Crate {
                name: name.to_owned(),
                version: version.to_owned(),
                features: features.trim_end_matches(" (*)").to_owned(),
                licence: package["license"].as_str().map(str::to_owned),
                authors: authors.map(text).filter(|a| !a.trim().is_empty()).collect(),
                folder: manifest.parent().map(Path::to_owned).unwrap_or_default(),
                licence_file: package["license_file"].as_str().map(str::to_owned),
            },
        );
    }
    let ours = ours.ok_or("cargo tree does not name the program")?;
    Ok((linked.into_values().collect(), ours))
}

/// The packages of `cargo metadata`, by name and version, which is all that `cargo tree` and the
/// tables say of a crate.
fn by_name_and_version(metadata: &Value) -> Result<BTreeMap<(String, String), &Value>, String> {
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let mut packages = BTreeMap::new();
    for package in metadata["packages"].as_array().into_iter().flatten() {
        let (name, version) = (text(&package["name"]), text(&package["version"]));
        let twice = format!("two packages are {name} {version}, from different sources");
        if packages.insert((name, version), package).is_some() {
            return Err(format!("{twice}: the notices cannot tell them apart"));
        }
    }
    Ok(packages)
}

/// Every text once, numbered in the order of first use.
#[derive(Default)]
struct Texts(Vec<String>);

impl Texts {
    fn number(&mut self, text: String) -> usize {
        let at = self.0.iter().position(|held| *held == text);
        1 + at.unwrap_or_else(|| {
            self.0.push(text);
            self.0.len() - 1
        })
    }
}

fn read(folder: &Path, file: &str) -> Result<String, String> {
    let path = folder.join(file);
    std::fs::read(&path)
        .map(|bytes| String::from_utf8_lossy(&bytes).replace("\r\n", "\n"))
        .map_err(|error| format!("{} is not read: {error}", path.display()))
}

/// The licence and notice files at the top of a crate, leaving out the text of a licence that was
/// offered and not taken.
fn licence_files(krate: &Crate, taken: &BTreeSet<&str>) -> Vec<String> {
    let entries = std::fs::read_dir(&krate.folder)
        .into_iter()
        .flatten()
        .flatten();
    let mut files: Vec<String> = entries
        .filter(|entry| entry.path().is_file())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| {
            let name = name.to_ascii_uppercase();
            let kinds = [
                "LICENSE",
                "LICENCE",
                "COPYING",
                "COPYRIGHT",
                "NOTICE",
                "UNLICENSE",
            ];
            let not_taken = [
                ("APACHE", "Apache-2.0"),
                ("MIT", "MIT"),
                ("UNLICENSE", "Unlicense"),
            ]
            .iter()
            .any(|(word, licence)| name.contains(word) && !taken.contains(licence));
            kinds.iter().any(|kind| name.starts_with(kind)) && !not_taken
        })
        .collect();
    files.extend(krate.licence_file.clone());
    files.sort();
    files.dedup();
    files
}

/// One crate's lines of the notices, and what is missing for it.
fn crate_notice(
    krate: &Crate,
    all: &[Crate],
    tables: &Tables,
    texts: &mut Texts,
) -> Result<String, String> {
    let who = format!("{} {}", krate.name, krate.version);
    let expression = krate.licence.as_deref().unwrap_or("");
    let taken = licence::choose(expression).ok_or_else(|| {
        format!("{who}: the licence `{expression}` is not met by the allowed list")
    })?;
    let mut files = Vec::new();
    for file in licence_files(krate, &taken) {
        files.push((file.clone(), read(&krate.folder, &file)?));
    }
    let borrowed = tables
        .borrowed
        .iter()
        .find(|entry| entry.name == krate.name && entry.version == krate.version);
    if let Some(entry) = borrowed {
        let source = all
            .iter()
            .find(|c| c.name == entry.from && c.version == entry.from_version)
            .ok_or_else(|| format!("{who}: {} {} is gone", entry.from, entry.from_version))?;
        let name = format!("{} of {} {}", entry.file, entry.from, entry.from_version);
        files.push((name, read(&source.folder, entry.file)?));
    }
    for licence in &taken {
        if !files.iter().any(|(_, text)| licence::holds(text, licence)) {
            return Err(format!("{who}: no file holds the text of {licence}"));
        }
    }
    // The Apache text needs no line of its own; the others are given with one.
    let needs_holder = taken.iter().any(|licence| *licence != "Apache-2.0");
    let unnamed = tables
        .unnamed
        .iter()
        .any(|entry| entry.name == krate.name && entry.version == krate.version);
    let mut holders = files
        .iter()
        .flat_map(|(_, text)| native::copyright_lines(text));
    if needs_holder && holders.next().is_none() && krate.authors.is_empty() && !unnamed {
        return Err(format!("{who}: nothing names the copyright holder"));
    }
    let taken: Vec<&str> = taken.into_iter().collect();
    let mut notice = format!(
        "{who}\n  licence: {expression}; taken: {}\n",
        taken.join(" and ")
    );
    if !krate.authors.is_empty() {
        let authors = krate.authors.join(", ");
        notice += &format!("  authors, from the crate's manifest: {authors}\n");
    }
    for (name, text) in files {
        notice += &format!("  {name}: text {}\n", texts.number(text));
    }
    notice += &source_notices(&krate.folder, texts)?;
    Ok(notice)
}

/// The files under `folder`, at any depth, sorted.
fn files_under(folder: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(folder).into_iter().flatten().flatten();
    let mut files: Vec<PathBuf> = entries
        .flat_map(|entry| match entry.path() {
            path if path.is_dir() => files_under(&path),
            path => vec![path],
        })
        .collect();
    files.sort();
    files
}

/// What the Rust sources of a crate hold of their own: the comments with a licence text, and the
/// copyright lines.
fn source_notices(folder: &Path, texts: &mut Texts) -> Result<String, String> {
    let mut notice = String::new();
    let mut holders = BTreeSet::new();
    for path in files_under(folder) {
        if path.extension().is_none_or(|extension| extension != "rs") {
            continue;
        }
        let file = path.strip_prefix(folder).unwrap_or(&path);
        let file = file.display().to_string();
        let text = read(folder, &file)?;
        for comment in native::comments(&text) {
            if licence::opens_a_text(&comment) {
                notice += &format!("  {file}: text {}\n", texts.number(comment));
            }
        }
        holders.extend(native::copyright_lines(&text));
    }
    if !holders.is_empty() {
        notice += "  copyright lines of its Rust sources:\n";
    }
    for holder in holders {
        notice += &format!("    {holder}\n");
    }
    Ok(notice)
}

fn has_native_files(folder: &Path) -> bool {
    let native = ["c", "cc", "cpp", "cxx", "S", "s", "asm", "a", "o", "lib"];
    files_under(folder).iter().any(|path| {
        path.extension()
            .is_some_and(|extension| native.iter().any(|one| extension == *one))
    })
}

/// The lines for one native entry: its texts, and the copyright lines of what is compiled.
fn native_notice(
    krate: &Crate,
    entry: &Native,
    recorded: &str,
    texts: &mut Texts,
) -> Result<String, String> {
    let who = format!("{} {}", krate.name, krate.version);
    if let native::Build::NotCompiled(feature) = entry.build {
        let on = |feature: &str| krate.features.split(',').any(|one| one == feature);
        return match feature.filter(|feature| on(feature)) {
            Some(feature) => Err(format!(
                "{who}: `{feature}` compiles C that the table omits"
            )),
            None => Ok(String::new()),
        };
    }
    if krate.features != entry.features {
        return Err(format!(
            "{who}: built with features `{}`, and the table was read for `{}`",
            krate.features, entry.features
        ));
    }
    let compiled = native::compiled(entry, &krate.folder)?;
    let reached = native::reached(entry, &krate.folder, &compiled);
    if let Some(file) = reached.iter().find(|file| file.contains("range_tree/")) {
        return Err(format!(
            "{who}: {file} is compiled or included, and the files under range_tree are not allowed"
        ));
    }
    let prefix = format!("{} ", krate.name);
    let held: BTreeSet<String> = recorded
        .lines()
        .filter_map(|line| Some(line.strip_prefix(&prefix)?.to_owned()))
        .collect();
    if compiled != held {
        let added: Vec<_> = compiled.difference(&held).collect();
        let gone: Vec<_> = held.difference(&compiled).collect();
        return Err(format!(
            "{who}: the compiled files differ from the table; new: {added:?}, gone: {gone:?}"
        ));
    }
    let mut notice = format!("Compiled from {who}\n");
    for part in entry.parts {
        let whole = read(&krate.folder, part.file)?;
        let text = match part.take {
            native::Take::Whole(licence) if licence::holds(&whole, licence) => whole,
            native::Take::Whole(licence) => {
                let file = part.file;
                return Err(format!("{who}: {file} does not hold the text of {licence}"));
            }
            native::Take::Comment(marker) => native::comment_with(&whole, marker)
                .ok_or_else(|| format!("{who}: {} has no comment with `{marker}`", part.file))?,
        };
        if matches!(part.take, native::Take::Comment("MIT license")) {
            notice += &format!(
                "  MIT text for {}: text {}\n",
                part.file,
                texts.number(native::MIT.to_owned())
            );
        }
        notice += &format!("  {}: text {}\n", part.file, texts.number(text));
    }
    let mut holders = BTreeSet::new();
    for file in &reached {
        let text = read(&krate.folder, file)?;
        holders.extend(native::copyright_lines(&text));
    }
    notice += "  copyright lines of the compiled files and of the files they include:\n";
    for holder in holders {
        notice += &format!("    {holder}\n");
    }
    Ok(notice)
}

/// The notices of the programs, or everything that is missing for them.
pub fn generate(root: &Path, request: &Request, tables: &Tables) -> Result<String, Vec<String>> {
    let (all, version) = crates(root, request).map_err(|error| vec![error])?;
    let own_licence = read(root, "LICENSE").map_err(|error| vec![error])?;
    if !licence::holds(&own_licence, "Apache-2.0") {
        return Err(vec![
            "LICENSE does not hold the text of Apache-2.0".to_owned()
        ]);
    }
    let mut problems = Vec::new();
    let mut texts = Texts::default();
    let mut rust = String::new();
    let mut compiled = String::new();
    for krate in &all {
        match crate_notice(krate, &all, tables, &mut texts) {
            Ok(notice) => rust += &format!("{notice}\n"),
            Err(problem) => problems.push(problem),
        }
        let entry = tables
            .natives
            .iter()
            .find(|entry| entry.name == krate.name && entry.version == krate.version);
        match entry {
            Some(entry) => match native_notice(krate, entry, tables.sources, &mut texts) {
                Ok(notice) => compiled += &notice,
                Err(problem) => problems.push(problem),
            },
            None if has_native_files(&krate.folder) => problems.push(format!(
                "{} {}: holds C or assembly and is not in the table",
                krate.name, krate.version
            )),
            None => {}
        }
    }
    // An entry for another version of a crate that is here says nothing about this one.
    let entries = tables
        .borrowed
        .iter()
        .map(|entry| (entry.name, entry.version))
        .chain(tables.unnamed.iter().map(|e| (e.name, e.version)))
        .chain(tables.natives.iter().map(|e| (e.name, e.version)));
    for (name, version) in entries {
        if !all.iter().any(|c| c.name == name && c.version == version) {
            problems.push(format!(
                "the table has {name} {version}, which the programs do not hold"
            ));
        }
    }
    if !problems.is_empty() {
        problems.sort();
        problems.dedup();
        return Err(problems);
    }
    let features = request.features.unwrap_or("default");
    let mut notices = format!(
        "Grax {version}\n\nGrax is licensed under the Apache License, Version 2.0:\n\n{own_licence}\n\
         What follows is for the parts of others in the Grax programs built for {}\n\
         (features: {features}). It covers what is linked into them; build tools and procedural\n\
         macros are not in the programs. The notices of the Rust standard library are in\n\
         {LIBRARY_FILE}, beside this file.\n\n== Rust crates\n\n{rust}",
        request.target
    );
    if !compiled.is_empty() {
        notices += &format!("== C and C++ code\n\n{compiled}");
    }
    notices += "\n== Texts\n";
    for (at, text) in texts.0.iter().enumerate() {
        notices += &format!("\n---- text {} ----\n\n{}\n", at + 1, text.trim_end());
    }
    Ok(notices)
}
