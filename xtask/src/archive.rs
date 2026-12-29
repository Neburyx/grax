//! `cargo xtask release archive`: built programs and their notices as one file beside its check
//! sum; `smoke` starts the programs out of it, `floor` checks the symbol versions the code expects.

mod symbols;
mod tar;
#[cfg(all(test, unix))]
mod tests;

use std::ffi::OsString;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use crate::feature_policy::workspace_root;
use crate::notices::{LIBRARY_FILE, NOTICES_FILE};

const USAGE: &str = "usage: cargo xtask release archive --commit <hash> --programs <folder> \
                         --out <folder> --gcc-notice <file>.. --link-map <file>..\n       \
                         cargo xtask release smoke <archive>\n       \
                         cargo xtask release floor <library>..";

const VERSION: &str = env!("CARGO_PKG_VERSION");
const PROGRAMS: [&str; 2] = ["grax", "grax-server"];
const SUMS: &str = "SHA256SUMS";

struct Inputs {
    /// The tree the programs were built from.
    pub root: PathBuf,
    pub programs: PathBuf,
    pub notices: PathBuf,
    pub out: PathBuf,
    pub commit: String,
    /// The texts of GCC's licence and of its runtime exception.
    pub gcc_notices: Vec<PathBuf>,
    /// What the linker wrote when it linked the programs.
    pub link_maps: Vec<PathBuf>,
    pub readelf: PathBuf,
}

/// The archive's name without `.tar.gz`, also that of the one folder in it.
fn name() -> String {
    format!("grax-{VERSION}-linux-x86_64")
}

fn readme() -> String {
    format!(
        "Grax {VERSION} for Linux, x86-64.\n\
         It needs a processor of the x86-64-v2 level that also has `pclmulqdq`, and a system with\n\
         glibc 2.28 and the libstdc++ of GCC 8, or newer, as AlmaLinux 8 and RHEL 8 have them.\n\n\
         Grax is a property-graph database server. `bin/grax-server` starts the server,\n\
         `bin/grax connect <url>` opens a shell on it, and `bin/grax --version` names the build.\n\n\
         LICENSE is the licence of Grax. {NOTICES_FILE}, {LIBRARY_FILE} and\n\
         GCC-RUNTIME-NOTICE.txt are the notices of others' work. BUILD-INFO.txt says what the programs were built from.\n"
    )
}

/// A folder of its own under the system's temporary folder, removed when dropped.
struct Scratch(pub PathBuf);

impl Scratch {
    fn new(label: &str) -> Result<Self, String> {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let name = format!(
            "xtask-{label}-{}-{}-{}",
            std::process::id(),
            MADE.fetch_add(1, Ordering::Relaxed),
            now.map_or(0, |since| since.as_nanos())
        );
        let folder = std::env::temp_dir().join(name);
        std::fs::create_dir(&folder).map_err(|error| failed(&folder, error))?;
        Ok(Self(folder))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn failed(path: &Path, error: std::io::Error) -> String {
    format!("{}: {error}", path.display())
}

fn read(path: &Path) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|error| failed(path, error))
}

fn text(path: &Path) -> Result<String, String> {
    Ok(String::from_utf8_lossy(&read(path)?).into_owned())
}

/// What `command` writes to standard output, once it has ended with exit 0.
fn said(command: &mut Command) -> Result<String, String> {
    let program = command.get_program().to_string_lossy().into_owned();
    let output = command
        .output()
        .map_err(|error| format!("{program} does not start: {error}"))?;
    if !output.status.success() {
        let why = String::from_utf8_lossy(&output.stderr);
        return Err(format!("{program} ended with {}: {why}", output.status));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn git(root: &Path, args: &[&str]) -> Result<String, String> {
    let output = said(Command::new("git").current_dir(root).args(args))?;
    Ok(output.trim().to_owned())
}

/// The time of the commit the programs are said to be of, which the tree has to be at.
fn commit_time(inputs: &Inputs) -> Result<u64, String> {
    let changes = git(&inputs.root, &["status", "--porcelain"])?;
    if !changes.is_empty() {
        return Err(format!("the tree has changes:\n{changes}"));
    }
    let head = git(&inputs.root, &["rev-parse", "HEAD"])?;
    if head != inputs.commit {
        let commit = &inputs.commit;
        return Err(format!("the tree is at {head}, not at {commit}"));
    }
    let time = git(&inputs.root, &["show", "-s", "--format=%ct", "HEAD"])?;
    time.parse()
        .map_err(|_| format!("git gives no time: {time}"))
}

fn sum(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

/// `readelf`, saying what it says in the words the checks look for.
fn readelf(path: &Path) -> Command {
    let mut command = Command::new(path);
    command.env("LC_ALL", "C");
    command
}

/// The record of the build, having seen that the programs are of the commit and run on the oldest
/// system.
fn build_record(inputs: &Inputs, checked: &Path, programs: &[Vec<u8>]) -> Result<String, String> {
    let commit = &inputs.commit;
    let line = said(Command::new(checked.join("grax")).arg("--version"))?;
    let expected = format!("grax {VERSION} (commit {commit})");
    let line = line.trim_end();
    if line != expected {
        return Err(format!("`grax --version` says `{line}`, not `{expected}`"));
    }
    let toolchain = said(Command::new("rustc").current_dir(&inputs.root).arg("-V"))?;
    let mut record = format!(
        "Grax {VERSION}\ncommit: {commit}\ntoolchain: {}\n\n\
         `grax --version` names this commit. The commit of `grax-server` was not checked: it has\n\
         no `--version`.\n",
        toolchain.trim_end()
    );
    for (program, data) in PROGRAMS.iter().zip(programs) {
        let path = checked.join(program);
        let said_of = |what: &str| said(readelf(&inputs.readelf).arg(what).arg(&path));
        let libraries = said_of("-d")?;
        let (header, segments) = (said_of("-h")?, said_of("-l")?);
        let versions = said_of("--version-info")?;
        let wrong = symbols::unfit(&header, &segments, &versions, &libraries);
        if !wrong.is_empty() {
            return Err(format!("{program}: {}", wrong.join(", ")));
        }
        record += &format!(
            "\n{program}\n  sha256: {}\n  needs: {}\n",
            sum(data),
            symbols::needed(&libraries).join(", ")
        );
    }
    let maps: Result<Vec<String>, String> = inputs.link_maps.iter().map(|map| text(map)).collect();
    let maps = maps?;
    if maps.is_empty() || !maps.iter().all(|map| symbols::is_link_map(map)) {
        return Err("no link map, or a file that is not one".to_owned());
    }
    let maps = maps.join("\n");
    let linked = Vec::from_iter(symbols::runtime_linked(&maps)).join(", ");
    let linked = if linked.is_empty() {
        "nothing"
    } else {
        &linked
    };
    record += &format!("\nLinked in from GCC's runtime, by the link maps: {linked}\n");
    Ok(record)
}

fn gcc_notice(files: &[PathBuf]) -> Result<String, String> {
    let texts: Result<Vec<String>, String> = files.iter().map(|file| text(file)).collect();
    let texts = texts?.join("\n\n");
    // Each text's title and its last words, however the lines are wrapped.
    let words = Vec::from_iter(texts.split_whitespace()).join(" ");
    for part in [
        "GNU GENERAL PUBLIC LICENSE",
        "why-not-lgpl.html>.",
        "GCC RUNTIME LIBRARY EXCEPTION",
        "requirements of the license of GCC.",
    ] {
        if !words.contains(part) {
            return Err(format!("no file of GCC's notices holds `{part}`"));
        }
    }
    Ok(format!(
        "Parts of GCC's runtime libraries in the programs are under the GNU General Public\n\
         License, version 3, with the GCC Runtime Library Exception.\n\n{texts}"
    ))
}

fn gzip(data: &[u8], to: &Path) -> Result<(), String> {
    let file = std::fs::File::create(to).map_err(|error| failed(to, error))?;
    // `-n` keeps the time and the name of the input out of the file.
    let mut child = Command::new("gzip")
        .args(["-n", "-9"])
        .env_remove("GZIP")
        .stdin(Stdio::piped())
        .stdout(file)
        .spawn()
        .map_err(|error| format!("gzip does not start: {error}"))?;
    let written = child.stdin.take().map(|mut input| input.write_all(data));
    let status = child.wait().map_err(|error| failed(to, error))?;
    match (written, status.success()) {
        (Some(Ok(())), true) => Ok(()),
        _ => Err(format!("gzip did not write {}", to.display())),
    }
}

/// [`pack`], once no pair of an earlier run is left to be taken for this one's and the notices are
/// written.
fn release(inputs: &Inputs, notices: impl FnOnce() -> bool) -> Result<PathBuf, String> {
    for old in [SUMS.to_owned(), format!("{}.tar.gz", name())] {
        let old = inputs.out.join(old);
        match std::fs::remove_file(&old) {
            Err(error) if error.kind() != ErrorKind::NotFound => return Err(failed(&old, error)),
            _ => {}
        }
    }
    if !notices() {
        return Err("the notices were not written".to_owned());
    }
    pack(inputs)
}

/// Write the archive and its check sum into `inputs.out`, and give the archive's path.
fn pack(inputs: &Inputs) -> Result<PathBuf, String> {
    let name = name();
    let archive = inputs.out.join(format!("{name}.tar.gz"));
    let sums = inputs.out.join(SUMS);
    let time = commit_time(inputs)?;
    // What is checked is what is packed: copies that nothing else writes to.
    let checked = Scratch::new("checked")?;
    let programs: Result<Vec<Vec<u8>>, String> = PROGRAMS
        .iter()
        .map(|program| {
            let copy = checked.0.join(program);
            std::fs::copy(inputs.programs.join(program), &copy)
                .map_err(|error| failed(&inputs.programs.join(program), error))?;
            read(&copy)
        })
        .collect();
    let programs = programs?;
    let entry = |path: &str, data: Option<Vec<u8>>, executable| tar::Entry {
        path: format!("{name}/{path}"),
        data,
        executable,
    };
    let record = build_record(inputs, &checked.0, &programs)?;
    let gcc = gcc_notice(&inputs.gcc_notices)?.into_bytes();
    let mut entries = vec![
        entry("", None, false),
        entry("BUILD-INFO.txt", Some(record.into_bytes()), false),
        entry("README.md", Some(readme().into_bytes()), false),
        entry("LICENSE", Some(read(&inputs.root.join("LICENSE"))?), false),
        entry("GCC-RUNTIME-NOTICE.txt", Some(gcc), false),
        entry("bin/", None, false),
    ];
    for file in [NOTICES_FILE, LIBRARY_FILE] {
        entries.push(entry(file, Some(read(&inputs.notices.join(file))?), false));
    }
    for (program, data) in PROGRAMS.iter().zip(programs) {
        entries.push(entry(&format!("bin/{program}"), Some(data), true));
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    std::fs::create_dir_all(&inputs.out).map_err(|error| failed(&inputs.out, error))?;
    let part = |path: &Path| path.with_extension("part");
    gzip(&tar::write(&entries, time)?, &part(&archive))?;
    let line = format!("{}  {name}.tar.gz\n", sum(&read(&part(&archive))?));
    std::fs::write(part(&sums), line).map_err(|error| failed(&sums, error))?;
    // The sums last: they stand only beside a whole archive.
    for path in [&archive, &sums] {
        std::fs::rename(part(path), path).map_err(|error| failed(path, error))?;
    }
    Ok(archive)
}

/// Unpack `archive`, whose check sum stands beside it, and start the programs in it.
fn smoke(archive: &Path) -> Result<(), String> {
    let file = archive.file_name().and_then(|name| name.to_str());
    let file = file.ok_or("the archive has no name")?;
    let line = format!("{}  {file}", sum(&read(archive)?));
    let sums = text(&archive.with_file_name(SUMS))?;
    if !sums.lines().any(|held| held == line) {
        return Err(format!("{SUMS} does not hold the sum of {file}"));
    }
    let folder = Scratch::new("unpacked")?;
    let mut tar = Command::new("tar");
    said(tar.arg("-xzf").arg(archive).arg("-C").arg(&folder.0))?;
    let bin = folder.0.join(file.trim_end_matches(".tar.gz")).join("bin");
    crate::shipped_programs::check(&bin.join("grax-server"), &bin.join("grax"))
        .map_err(|violation| violation.0)
}

fn floor(libraries: &[OsString]) -> Result<(), String> {
    let mut listings = String::new();
    for library in libraries {
        listings += &said(
            readelf(Path::new("readelf"))
                .arg("--version-info")
                .arg(library),
        )?;
    }
    match symbols::floor_differs(&listings) {
        differs if differs.is_empty() => Ok(()),
        differs => Err(differs.join("\n")),
    }
}

/// The inputs `archive` names, but for the notices, which are written here.
fn inputs(args: &[OsString], notices: &Path) -> Option<Inputs> {
    let mut inputs = Inputs {
        root: workspace_root(),
        programs: PathBuf::new(),
        notices: notices.to_owned(),
        out: PathBuf::new(),
        commit: String::new(),
        gcc_notices: Vec::new(),
        link_maps: Vec::new(),
        readelf: "readelf".into(),
    };
    for pair in args.chunks(2) {
        let [option, value] = pair else { return None };
        match option.to_str()? {
            "--commit" => inputs.commit = value.to_str()?.to_owned(),
            "--programs" => inputs.programs = value.into(),
            "--out" => inputs.out = value.into(),
            "--gcc-notice" => inputs.gcc_notices.push(value.into()),
            "--link-map" => inputs.link_maps.push(value.into()),
            _ => return None,
        }
    }
    let given = !inputs.commit.is_empty()
        && !inputs.programs.as_os_str().is_empty()
        && !inputs.out.as_os_str().is_empty();
    given.then_some(inputs)
}

fn archive(args: &[OsString]) -> Option<Result<(), String>> {
    let notices = match Scratch::new("release-notices") {
        Ok(folder) => folder,
        Err(error) => return Some(Err(error)),
    };
    let inputs = inputs(args, &notices.0)?;
    let folder = notices.0.clone().into_os_string();
    let write = || crate::notices::run(&["write".into(), folder]) == 0;
    let packed = release(&inputs, write);
    Some(packed.map(|archive| println!("release archive: {}", archive.display())))
}

/// `release archive`, `smoke` and `floor`.
pub fn run(args: &[OsString]) -> i32 {
    let done = match args {
        [what, rest @ ..] if what == "archive" => archive(rest),
        [what, file] if what == "smoke" => Some(smoke(Path::new(file))),
        [what, libraries @ ..] if what == "floor" && !libraries.is_empty() => {
            Some(floor(libraries))
        }
        _ => None,
    };
    match done {
        Some(Ok(())) => 0,
        Some(Err(error)) => {
            eprintln!("release: {error}");
            1
        }
        None => {
            eprintln!("{USAGE}");
            2
        }
    }
}
