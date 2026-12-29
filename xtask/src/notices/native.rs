//! The C and C++ code in the programs, one entry for each crate and exact version that brings it,
//! and the two crates that ship no licence text of their own.

use std::collections::BTreeSet;
use std::path::Path;

/// A crate without a licence file, and the file of another crate of the tree that stands for it.
pub struct Borrowed {
    pub name: &'static str,
    pub version: &'static str,
    pub from: &'static str,
    pub from_version: &'static str,
    pub file: &'static str,
}

/// A crate whose text needs a copyright line that neither it nor its manifest gives.
pub struct Unnamed {
    pub name: &'static str,
    pub version: &'static str,
}

/// A text that a native part needs: the whole file, or the comment of it that holds `marker`.
pub struct Part {
    pub file: &'static str,
    pub take: Take,
}

/// The part of a file that is taken as a text.
pub enum Take {
    /// All of it, which has to be the text of this licence.
    Whole(&'static str),
    /// Its first comment that holds these words.
    Comment(&'static str),
}

/// How the files a build script compiles are read without running it.
pub enum Build {
    /// The crate holds C or assembly that no build of ours compiles. It would with this feature.
    NotCompiled(Option<&'static str>),
    /// The list RocksDB's build script includes, and the version file it adds.
    Rocksdb,
    /// The files the build script names one by one.
    Named,
    /// The folders zstd's build script reads for the features given.
    Zstd,
}

pub struct Native {
    pub name: &'static str,
    pub version: &'static str,
    /// The features the entry was read for, as `cargo tree` writes them; a compiled crate only.
    pub features: &'static str,
    pub build: Build,
    pub parts: &'static [Part],
}

pub struct Tables {
    pub borrowed: &'static [Borrowed],
    pub unnamed: &'static [Unnamed],
    pub natives: &'static [Native],
    /// `<crate> <file>` for every compiled file of every native crate.
    pub sources: &'static str,
}

const fn whole(file: &'static str, licence: &'static str) -> Part {
    Part {
        file,
        take: Take::Whole(licence),
    }
}

const fn comment(file: &'static str, marker: &'static str) -> Part {
    Part {
        file,
        take: Take::Comment(marker),
    }
}

const fn not_compiled(
    name: &'static str,
    version: &'static str,
    feature: Option<&'static str>,
) -> Native {
    Native {
        name,
        version,
        features: "",
        build: Build::NotCompiled(feature),
        parts: &[],
    }
}

pub const TABLES: Tables = Tables {
    borrowed: &[
        Borrowed {
            name: "librocksdb-sys",
            version: "0.19.0+11.8.1",
            from: "librocksdb-sys",
            from_version: "0.19.0+11.8.1",
            file: "rocksdb/LICENSE.Apache",
        },
        Borrowed {
            name: "tonic-prost",
            version: "0.14.9",
            from: "tonic",
            from_version: "0.14.9",
            file: "LICENSE",
        },
    ],
    // MIT only, a text with no copyright line, and no authors in the manifest.
    unnamed: &[
        Unnamed {
            name: "winnow",
            version: "0.7.15",
        },
        Unnamed {
            name: "winnow",
            version: "1.0.5",
        },
    ],
    natives: &[
        Native {
            name: "librocksdb-sys",
            version: "0.19.0+11.8.1",
            features: "bindgen-runtime,lz4,lz4-sys,static,zstd,zstd-sys",
            build: Build::Rocksdb,
            // The files under range_tree name the GPL, the AGPL and Apache: the build list leaves
            // them out, no compiled file includes one, and the generator refuses one.
            parts: &[
                whole("rocksdb/LICENSE.Apache", "Apache-2.0"),
                whole("rocksdb/LICENSE.leveldb", "BSD-3-Clause"),
                comment("rocksdb/util/xxhash.h", "BSD 2-Clause License"),
                comment("rocksdb/util/xxph3.h", "BSD 2-Clause License"),
                comment("rocksdb/util/murmurhash.cc", "MIT license"),
                comment("rocksdb/util/crc32c.cc", "Ferry Toth"),
                comment("rocksdb/util/timer_queue.h", "CC0"),
            ],
        },
        Native {
            name: "lz4-sys",
            version: "1.11.1+lz4-1.10.0",
            features: "",
            build: Build::Named,
            parts: &[
                whole("liblz4/lib/LICENSE", "BSD-2-Clause"),
                comment("liblz4/lib/xxhash.h", "BSD 2-Clause License"),
            ],
        },
        Native {
            name: "zstd-sys",
            version: "2.2.0+zstd.1.6.0",
            features: "legacy,zdict_builder",
            build: Build::Zstd,
            parts: &[
                whole("zstd/LICENSE", "BSD-3-Clause"),
                comment("zstd/lib/common/xxhash.h", "Yann Collet"),
                // The decoders of the old formats hold this text; zstd's LICENSE is another one.
                comment("zstd/lib/legacy/zstd_v07.c", "BSD 2-Clause License"),
                comment("zstd/lib/common/threading.c", "Tino Reichardt"),
                comment(
                    "zstd/lib/dictBuilder/divsufsort.c",
                    "Permission is hereby granted",
                ),
            ],
        },
        // A test kernel module.
        not_compiled("nix", "0.30.1", None),
        not_compiled("nix", "0.32.0", None),
        not_compiled("signal-hook", "0.3.18", Some("extended-siginfo-raw")),
    ],
    sources: include_str!("sources.txt"),
};

/// The MIT text for MurmurHash, whose source names the licence and does not hold it.
pub const MIT: &str = include_str!("mit.txt");

/// The files of the crate at `folder` that its build script compiles, by the entry's way of
/// reading them. A call in a trailing or block comment of a build script counts too: a person reads
/// each new version of these crates anyway.
pub fn compiled(native: &Native, folder: &Path) -> Result<BTreeSet<String>, String> {
    let read = |file: &str| {
        std::fs::read_to_string(folder.join(file))
            .map_err(|error| format!("{} {file} is not read: {error}", native.name))
    };
    let mut files = BTreeSet::new();
    match native.build {
        Build::NotCompiled(_) => {}
        Build::Rocksdb => {
            let list = read("rocksdb_lib_sources.txt")?;
            let listed = list.lines().map(str::trim).filter(|line| !line.is_empty());
            // The build script compiles the crate's own version file in place of this one.
            let listed = listed.filter(|line| *line != "util/build_version.cc");
            files.extend(listed.map(|line| format!("rocksdb/{line}")));
            files.insert("build_version.cc".to_owned());
        }
        Build::Named => {
            let script = read("build.rs")?;
            let code = script.lines().filter(|line| {
                let line = line.trim_start();
                !["//", "/*", "*"].iter().any(|sign| line.starts_with(sign))
            });
            let code = code.collect::<Vec<_>>().join("\n");
            let named = code.split(".file(\"").skip(1);
            files.extend(named.filter_map(|rest| Some(rest.split_once('"')?.0.to_owned())));
        }
        Build::Zstd => {
            let mut folders = vec!["common", "compress", "decompress"];
            let has = |feature| native.features.split(',').any(|one| one == feature);
            folders.extend(has("zdict_builder").then_some("dictBuilder"));
            folders.extend(has("legacy").then_some("legacy"));
            for folder_name in folders {
                let relative = format!("zstd/lib/{folder_name}");
                let entries = std::fs::read_dir(folder.join(&relative))
                    .map_err(|error| format!("{relative} is not read: {error}"))?;
                for entry in entries {
                    let name = entry.map_err(|error| error.to_string())?.file_name();
                    let name = name.to_string_lossy();
                    // xxhash is compiled into its users, from the header.
                    if name.ends_with(".c") && !name.contains("xxhash") {
                        files.insert(format!("{relative}/{name}"));
                    }
                }
            }
            files.insert("zstd/lib/decompress/huf_decompress_amd64.S".to_owned());
        }
    }
    Ok(files)
}

/// The comments of `text`: `/* */` blocks and runs of `//` lines, such a run going on over blank
/// lines when a `//` line follows them.
pub fn comments(text: &str) -> Vec<String> {
    let mut blocks = vec![String::new()];
    let mut blank = String::new();
    let (mut open, mut slashes) = (false, false);
    for line in text.lines() {
        let bare = line.trim_start();
        if open || bare.starts_with("/*") || bare.starts_with("//") {
            if !blank.is_empty() && !bare.starts_with("//") {
                blank.clear();
                blocks.push(String::new());
            }
            if let Some(block) = blocks.last_mut() {
                block.push_str(&std::mem::take(&mut blank));
                block.push_str(line);
                block.push('\n');
            }
            slashes = !open && bare.starts_with("//");
            open = (open || bare.starts_with("/*")) && !bare.contains("*/");
        } else if bare.is_empty() && slashes {
            blank.push('\n');
        } else if blocks.last().is_some_and(|block| !block.is_empty()) {
            slashes = false;
            blank.clear();
            blocks.push(String::new());
        }
    }
    blocks.retain(|block| !block.is_empty());
    blocks
}

/// The first comment of `text` that holds `marker`.
pub fn comment_with(text: &str, marker: &str) -> Option<String> {
    comments(text)
        .into_iter()
        .find(|block| block.contains(marker))
}

/// The lines of `text` that name who holds a right, without their comment signs. A line that stops
/// at "All rights" takes the next one along.
pub fn copyright_lines(text: &str) -> Vec<String> {
    let mut lines = text.lines().peekable();
    let mut found = Vec::new();
    while let Some(line) = lines.next() {
        let Some(holder) = copyright_line(line) else {
            continue;
        };
        let next = lines.peek().filter(|_| holder.ends_with("All rights"));
        found.push(match next {
            Some(next) => format!("{holder} {}", uncommented(next)),
            None => holder.to_owned(),
        });
    }
    found
}

fn uncommented(line: &str) -> &str {
    line.trim().trim_start_matches(['/', '*', '#', '!', ' '])
}

fn copyright_line(line: &str) -> Option<&str> {
    let bare = uncommented(line);
    let rest = bare.strip_prefix("Copyright")?.trim_start();
    let dated = rest.starts_with(['(', '©']) || rest.starts_with(|c: char| c.is_ascii_digit());
    let template = bare.contains('<') || bare.contains("[yyyy]") || bare.contains("{yyyy}");
    // Somebody has to be named beside the sign and the years, before any reservation or grant.
    let rest = rest.to_lowercase().replace("(c)", " ");
    let rest = rest.split("all rights").next().unwrap_or_default();
    let rest = rest.split("permission").next().unwrap_or_default();
    let named = rest
        .split(|c: char| !c.is_alphabetic())
        .any(|word| !["", "present"].contains(&word));
    (dated && named && !template).then_some(bare)
}

/// `compiled` and every file of the crate at `folder` that these reach by quoted includes,
/// whatever conditions stand around an include.
pub fn reached(native: &Native, folder: &Path, compiled: &BTreeSet<String>) -> BTreeSet<String> {
    let roots: &[&str] = match native.build {
        Build::Rocksdb => &["rocksdb/include", "rocksdb"],
        Build::Named => &["liblz4/lib"],
        Build::Zstd => &["zstd/lib", "zstd/lib/common"],
        Build::NotCompiled(_) => &[],
    };
    let mut reached = compiled.clone();
    let mut next: Vec<String> = compiled.iter().cloned().collect();
    while let Some(file) = next.pop() {
        let text = std::fs::read(folder.join(&file)).unwrap_or_default();
        let here = file.rsplit_once('/').map_or("", |(parent, _)| parent);
        for name in String::from_utf8_lossy(&text).lines().filter_map(included) {
            let found = std::iter::once(here)
                .chain(roots.iter().copied())
                .filter_map(|root| joined(root, name))
                .find(|path| folder.join(path).is_file());
            if let Some(path) = found {
                if reached.insert(path.clone()) {
                    next.push(path);
                }
            }
        }
    }
    reached
}

fn included(line: &str) -> Option<&str> {
    let directive = line.trim_start().strip_prefix('#')?.trim_start();
    let name = directive.strip_prefix("include")?.trim_start();
    name.strip_prefix('"')?.split('"').next()
}

/// `name` as seen from the folder `root`, or nothing if it leads out of the crate.
fn joined(root: &str, name: &str) -> Option<String> {
    let mut parts: Vec<&str> = root.split('/').filter(|part| !part.is_empty()).collect();
    for part in name.split('/') {
        match part {
            "." => {}
            ".." => {
                parts.pop()?;
            }
            part => parts.push(part),
        }
    }
    Some(parts.join("/"))
}
