//! What a program needs of the system it runs on, read from what `readelf` and the linker say.

use std::collections::BTreeSet;

/// The highest version of each family of symbols on the oldest system a release is for,
/// AlmaLinux 8. `release floor` holds these figures to that system's own libraries.
pub const FLOOR: [(&str, &str); 4] = [
    ("GLIBC_", "2.28"),
    ("GLIBCXX_", "3.4.25"),
    ("CXXABI_", "1.3.11"),
    ("GCC_", "7.0.0"),
];

const NAMED: [&str; 2] = ["CXXABI_TM_1", "CXXABI_FLOAT128"];

/// The shared libraries a program may need: every system a release is for has them.
const ALLOWED: [&str; 8] = [
    "libc.so.6",
    "libm.so.6",
    "libstdc++.so.6",
    "libgcc_s.so.1",
    "libpthread.so.0",
    "libdl.so.2",
    "librt.so.1",
    "ld-linux-x86-64.so.2",
];

/// The symbol versions that `readelf --version-info` names.
fn versions(listing: &str) -> impl Iterator<Item = &str> {
    let named = listing.split("Name: ").skip(1);
    named.filter_map(|rest| rest.split_whitespace().next())
}

fn number(version: &str) -> Option<Vec<u32>> {
    version.split('.').map(|part| part.parse().ok()).collect()
}

/// The versions a program needs that the oldest system does not have, or of an unknown family.
pub fn above_floor(listing: &str) -> Vec<String> {
    let above = |name: &&str| {
        let known = FLOOR.iter().find_map(|(family, most)| {
            let version = name.strip_prefix(family)?;
            Some(number(version).is_some_and(|v| Some(v) <= number(most)))
        });
        !NAMED.contains(name) && known != Some(true)
    };
    versions(listing).filter(above).map(str::to_owned).collect()
}

/// Where the highest versions in the oldest system's libraries differ from [`FLOOR`].
pub fn floor_differs(listings: &str) -> Vec<String> {
    let differs = |(family, most): &(&str, &str)| {
        let held = versions(listings).filter_map(|name| number(name.strip_prefix(family)?));
        let found = held.max();
        (found != number(most))
            .then(|| format!("{family}: the libraries have {found:?}, the code says {most}"))
    };
    FLOOR.iter().filter_map(differs).collect()
}

/// The shared libraries that `readelf -d` says a program needs.
pub fn needed(listing: &str) -> Vec<&str> {
    let named = listing.split("Shared library: [").skip(1);
    named
        .filter_map(|rest| Some(rest.split_once(']')?.0))
        .collect()
}

/// What starts a program; a shared library names none.
const INTERPRETER: &str = "interpreter: /lib64/ld-linux-x86-64.so.2]";

/// Why a program is not fit for a release, by what `readelf -h`, `-l`, `--version-info` and `-d`
/// say.
pub fn unfit(header: &str, segments: &str, version_info: &str, dynamic: &str) -> Vec<String> {
    let field = |name: &str| {
        let mut lines = header.lines();
        let found = lines.find_map(|line| line.trim().strip_prefix(name));
        found.unwrap_or_default().trim()
    };
    let mut wrong = Vec::new();
    let kind = field("Type:");
    if field("Class:") != "ELF64"
        || field("Machine:") != "Advanced Micro Devices X86-64"
        || !(kind.starts_with("EXEC") || kind.starts_with("DYN"))
    {
        wrong.push("not an x86-64 program".to_owned());
    }
    if !segments.contains(INTERPRETER) {
        wrong.push("not started by the system's loader".to_owned());
    }
    if !versions(version_info).any(|name| name.starts_with("GLIBC_")) {
        wrong.push("no GLIBC_ version found".to_owned());
    }
    let above = above_floor(version_info);
    wrong.extend(above.iter().map(|name| format!("needs {name}")));
    let others = needed(dynamic).into_iter();
    let others = others.filter(|library| !ALLOWED.contains(library));
    wrong.extend(others.map(|library| format!("needs the library {library}")));
    for path in ["(RPATH)", "(RUNPATH)"] {
        if dynamic.contains(path) {
            wrong.push(format!("has a {path} of its own"));
        }
    }
    wrong
}

/// Whether a file is a link map: of GNU ld, which says what it loads, or of lld, which has a head
/// of columns and names its inputs with their sections.
pub fn is_link_map(text: &str) -> bool {
    let head = text.lines().next().unwrap_or_default().split_whitespace();
    let lld = head.eq("VMA LMA Size Align Out In Symbol".split(' ')) && text.contains(":(");
    lld || text.lines().any(|line| line.starts_with("LOAD "))
}

/// The archives of GCC's runtime of which a link map names members.
pub fn runtime_linked(link_map: &str) -> BTreeSet<&'static str> {
    ["libgcc.a", "libgcc_eh.a", "libstdc++_nonshared.a"]
        .into_iter()
        .filter(|archive| link_map.contains(&format!("{archive}(")))
        .collect()
}
