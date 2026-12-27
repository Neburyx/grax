//! The allocated blocks a closed store holds, by class of file, adding up to its total. A store
//! that is a directory is classed by file name; a store that is one file is that file. Which of
//! the two a store is follows from the build's engine.

use std::{
    fs::{self, Metadata},
    io,
    os::unix::fs::MetadataExt,
    path::Path,
};

use super::{
    prepared::Listed,
    record::{named, Figure, Figures},
};
use crate::arm;

pub const TOTAL: &str = "space_total_bytes";

/// The classes of a directory store.
const OF_A_DIRECTORY: [&str; 6] = [
    "space_table_bytes",
    "space_write_ahead_log_bytes",
    "space_manifest_bytes",
    "space_information_log_bytes",
    "space_options_and_other_bytes",
    "space_directory_bytes",
];
const TABLE: usize = 0;
const DIRECTORY: usize = 5;
/// The one class of a store that is a single file.
const DATABASE_FILE: &str = "space_database_file_bytes";

type Look<'a> = &'a dyn Fn(&Path) -> io::Result<Metadata>;

fn class(name: &str) -> usize {
    let numbered_log = name
        .strip_suffix(".log")
        .is_some_and(|stem| !stem.is_empty() && stem.bytes().all(|byte| byte.is_ascii_digit()));
    match name {
        _ if name.ends_with(".sst") || name.ends_with(".ldb") => TABLE,
        _ if numbered_log => 1,
        _ if name.starts_with("MANIFEST-") => 2,
        _ if name == "LOG" || name.starts_with("LOG.old.") => 3,
        _ => 4,
    }
}

/// `blocks` counts 512-byte units whatever the filesystem's block size.
fn held(metadata: &Metadata) -> u64 {
    metadata.blocks() * 512
}

/// A file with a second name shares its blocks with whatever holds that name.
fn sole(path: &Path, metadata: &Metadata) -> Result<(), String> {
    match metadata.nlink() {
        1 => Ok(()),
        links => Err(format!("{}: a file with {links} links", path.display())),
    }
}

/// Anything but a file or a directory is refused: a link could hold its bytes outside the store.
/// Each file is listed under `name` from the same look that counts its blocks.
fn add(
    path: &Path,
    name: &str,
    look: Look,
    sizes: &mut [u64; 6],
    files: &mut Vec<Listed>,
) -> Result<(), String> {
    let failed = |error: io::Error| format!("{}: {error}", path.display());
    let metadata = look(path).map_err(failed)?;
    if metadata.is_dir() {
        sizes[DIRECTORY] += held(&metadata);
        for entry in fs::read_dir(path).map_err(failed)? {
            let entry = entry.map_err(failed)?;
            let below = entry.file_name();
            let below = below
                .to_str()
                .ok_or_else(|| format!("{}: a file name that is no text", path.display()))?;
            add(
                &entry.path(),
                &format!("{name}/{below}"),
                look,
                sizes,
                files,
            )?;
        }
    } else if metadata.is_file() {
        sole(path, &metadata)?;
        let own = path.file_name().unwrap_or_default().to_string_lossy();
        sizes[class(&own)] += held(&metadata);
        files.push(Listed {
            name: name.to_owned(),
            bytes: metadata.len(),
        });
    } else {
        return Err(format!(
            "{}: neither a file nor a directory",
            path.display()
        ));
    }
    Ok(())
}

/// A listing shows that a file is gone only where a store cannot be without it: the manifest that
/// `CURRENT` names, the information log, the identity, an options file and at least one table. One
/// table missing among several is not seen. The write-ahead log may be empty or absent.
fn needed_are_there(store: &Path, look: Look) -> Result<(), String> {
    let current = store.join("CURRENT");
    let named =
        fs::read_to_string(&current).map_err(|error| format!("{}: {error}", current.display()))?;
    let named = named.trim_end();
    let there = |name: &str| look(&store.join(name)).is_ok_and(|metadata| metadata.is_file());
    if !named.starts_with("MANIFEST-") || !there(named) {
        return Err(format!("the manifest {named:?} of CURRENT is not there"));
    }
    let failed = |error: io::Error| format!("{}: {error}", store.display());
    let mut names = Vec::new();
    for entry in fs::read_dir(store).map_err(failed)? {
        let name = entry.map_err(failed)?.file_name();
        names.push(name.to_string_lossy().into_owned());
    }
    let any = |wanted: &dyn Fn(&str) -> bool| names.iter().any(|name| wanted(name) && there(name));
    for (found, what) in [
        (there("LOG"), "LOG"),
        (there("IDENTITY"), "IDENTITY"),
        // A `.dbtmp` is an options file still being written.
        (
            any(&|name| name.starts_with("OPTIONS-") && !name.ends_with(".dbtmp")),
            "OPTIONS file",
        ),
        (any(&|name| class(name) == TABLE), "table file"),
    ] {
        if !found {
            return Err(format!("the store has no {what}"));
        }
    }
    Ok(())
}

type Classes = Vec<(&'static str, u64)>;

/// The classes a store has, with what each holds, and its files.
fn taken(store: &Path, engine: &str, look: Look) -> Result<(Classes, Vec<Listed>), String> {
    named(engine)?;
    let failed = |error: io::Error| format!("{}: {error}", store.display());
    let store = &fs::canonicalize(store).map_err(failed)?;
    let metadata = look(store).map_err(failed)?;
    if engine == "redb" {
        if !metadata.is_file() || held(&metadata) == 0 {
            return Err(format!(
                "{}: not a database file with content",
                store.display()
            ));
        }
        sole(store, &metadata)?;
        let file = Listed {
            name: String::new(),
            bytes: metadata.len(),
        };
        return Ok((vec![(DATABASE_FILE, held(&metadata))], vec![file]));
    }
    if !metadata.is_dir() {
        return Err(format!("{}: not a store directory", store.display()));
    }
    let mut sizes = [0; 6];
    let mut files = Vec::new();
    add(store, "", look, &mut sizes, &mut files)?;
    needed_are_there(store, look)?;
    files.sort();
    Ok((OF_A_DIRECTORY.into_iter().zip(sizes).collect(), files))
}

fn figures_by(store: &Path, engine: &str, look: Look) -> (Figures, Vec<Listed>) {
    let names = OF_A_DIRECTORY.into_iter().chain([DATABASE_FILE, TOTAL]);
    let (taken, files) = match taken(store, engine, look) {
        Ok((classes, files)) => (Ok(classes), files),
        Err(reason) => (Err(reason), Vec::new()),
    };
    let figures = names
        .map(|name| {
            let figure = match &taken {
                Err(reason) => Figure::Failed {
                    reason: reason.clone(),
                },
                Ok(classes) if name == TOTAL => Figure::Measured {
                    value: classes.iter().map(|(_, bytes)| bytes).sum(),
                },
                Ok(classes) => match classes.iter().find(|(class, _)| *class == name) {
                    Some(&(_, value)) => Figure::Measured { value },
                    None => Figure::Inapplicable {
                        reason: "a store of this shape has no such files".into(),
                    },
                },
            };
            (name.to_owned(), figure)
        })
        .collect();
    (figures, files)
}

/// Whether a listed file is a table of a directory store.
pub fn is_table(name: &str) -> bool {
    class(name) == TABLE
}

/// Whether `sizes` and `files` are what sizing a store of `engine` gives: every figure and no
/// other, the classes adding up to the total, and the files that such a store cannot be without.
pub fn accounted(sizes: &Figures, files: &[Listed], engine: &str) -> bool {
    let value = |name: &str| match sizes.get(name) {
        Some(&Figure::Measured { value }) => Some(value),
        _ => None,
    };
    let left = |name: &str| matches!(sizes.get(name), Some(Figure::Inapplicable { .. }));
    let total = value(TOTAL).filter(|total| *total > 0);
    if named(engine).is_err() || total.is_none() || sizes.len() != OF_A_DIRECTORY.len() + 2 {
        return false;
    }
    if engine == "redb" {
        return value(DATABASE_FILE) == total
            && OF_A_DIRECTORY.into_iter().all(left)
            && matches!(files, [file] if file.name.is_empty());
    }
    let sum = OF_A_DIRECTORY.into_iter().try_fold(0u64, |sum, name| {
        value(name).and_then(|held| sum.checked_add(held))
    });
    let has = |start: &str| files.iter().any(|file| file.name.starts_with(start));
    let named = |name: &str| files.iter().any(|file| file.name == name);
    sum == total
        && left(DATABASE_FILE)
        && files.windows(2).all(|pair| pair[0].name < pair[1].name)
        && ["/CURRENT", "/LOG", "/IDENTITY"].into_iter().all(named)
        && has("/MANIFEST-")
        && has("/OPTIONS-")
        && files.iter().any(|file| is_table(&file.name))
}

/// The size figures of a closed store. If anything in it cannot be accounted for, every one of
/// them is failed.
#[cfg(test)]
pub fn figures(store: &Path) -> Figures {
    figures_and_files(store).0
}

/// The size figures, and by name and length every file they count. No file is listed where the
/// figures are failed.
pub fn figures_and_files(store: &Path) -> (Figures, Vec<Listed>) {
    figures_by(store, arm::ARM, &|path| fs::symlink_metadata(path))
}

#[cfg(test)]
mod tests {
    use std::{os::unix::fs::PermissionsExt, process::Command};

    use super::{
        super::{exercise, tests::Scratch, Workload},
        *,
    };

    /// Files of a directory store, the class each belongs to and its length in units of 4 KiB.
    const PLANTED: [(&str, usize, usize); 13] = [
        ("000007.sst", 0, 3),
        ("below/000012.sst", 0, 5),
        ("000013.ldb", 0, 7),
        ("000004.log", 1, 9),
        ("MANIFEST-000001", 2, 10),
        ("LOG", 3, 11),
        ("LOG.old.17", 3, 12),
        ("CURRENT", 4, 1),
        ("OPTIONS-000005", 4, 13),
        ("IDENTITY", 4, 2),
        ("LOCK", 4, 0),
        ("notes.log", 4, 4),
        ("000008.sst.tmp", 4, 6),
    ];

    fn blocks(path: &Path) -> u64 {
        fs::symlink_metadata(path).unwrap().blocks() * 512
    }

    fn plant(scratch: &Scratch) -> std::path::PathBuf {
        let store = scratch.0.join("store");
        fs::create_dir_all(store.join("below")).unwrap();
        for (name, _, units) in PLANTED {
            let mut content = vec![b'x'; units * 4096];
            if name == "CURRENT" {
                content = b"MANIFEST-000001\n".to_vec();
            }
            fs::write(store.join(name), content).unwrap();
        }
        store
    }

    /// The figures of a store as the build of each engine takes them.
    fn of(engine: &str, store: &Path) -> Figures {
        figures_by(store, engine, &|path| fs::symlink_metadata(path)).0
    }

    fn assert_unavailable(figures: &Figures, about: &str) {
        assert_eq!(figures.len(), OF_A_DIRECTORY.len() + 2);
        for (name, figure) in figures {
            assert!(
                matches!(figure, Figure::Failed { reason } if reason.contains(about)),
                "{name} for {about}: {figure:?}"
            );
        }
    }

    #[test]
    fn each_class_of_a_directory_store_holds_its_files_and_they_add_up() {
        let scratch = Scratch::new("space-classes");
        let store = plant(&scratch);
        let mut expected = [0; 6];
        for (name, class, _) in PLANTED {
            expected[class] += blocks(&store.join(name));
        }
        expected[DIRECTORY] = blocks(&store) + blocks(&store.join("below"));
        let files = &expected[..DIRECTORY];
        for (at, size) in files.iter().enumerate() {
            assert!(*size > 0 && !files[..at].contains(size), "{expected:?}");
        }

        let figures = of("rocksdb", &store);
        for (name, value) in OF_A_DIRECTORY.into_iter().zip(expected) {
            assert_eq!(figures[name], Figure::Measured { value }, "{name}");
        }
        let value = expected.iter().sum();
        assert_eq!(figures[TOTAL], Figure::Measured { value });
        assert!(matches!(
            figures[DATABASE_FILE],
            Figure::Inapplicable { .. }
        ));
        assert_eq!(figures.len(), 8);
    }

    /// A file that goes away once it has been looked at is in the total, and so it is listed.
    #[test]
    fn what_is_listed_is_what_was_counted() {
        let scratch = Scratch::new("space-one-walk");
        let store = plant(&scratch);
        let total = of("rocksdb", &store)[TOTAL].clone();
        let look = |path: &Path| {
            let metadata = fs::symlink_metadata(path)?;
            if path.ends_with("LOG.old.17") {
                fs::remove_file(path)?;
            }
            Ok(metadata)
        };
        let (figures, files) = figures_by(&store, "rocksdb", &look);
        assert!(!store.join("LOG.old.17").exists());
        assert_eq!(figures[TOTAL], total);
        let mut expected: Vec<_> = PLANTED
            .iter()
            .map(|&(name, _, units)| Listed {
                name: format!("/{name}"),
                bytes: match name {
                    "CURRENT" => 16,
                    _ => units as u64 * 4096,
                },
            })
            .collect();
        expected.sort();
        assert_eq!(files, expected);
    }

    #[test]
    fn a_store_of_one_file_is_that_file_also_through_a_link() {
        let scratch = Scratch::new("space-file");
        let store = scratch.0.join("store");
        fs::write(&store, vec![b'x'; 3 * 4096]).unwrap();
        let link = scratch.0.join("link");
        std::os::unix::fs::symlink(&store, &link).unwrap();
        let value = blocks(&store);
        assert!(value >= 3 * 4096);
        assert_unavailable(&of("other", &store), "no engine of that name");
        for path in [&store, &link] {
            let figures = of("redb", path);
            assert_eq!(figures[DATABASE_FILE], Figure::Measured { value });
            assert_eq!(figures[TOTAL], Figure::Measured { value });
            for name in OF_A_DIRECTORY {
                assert!(
                    matches!(figures[name], Figure::Inapplicable { .. }),
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn a_store_or_a_file_that_is_missing_makes_every_figure_unavailable() {
        let scratch = Scratch::new("space-missing");
        assert_unavailable(&of("rocksdb", &scratch.0.join("store")), "store");
        let store = plant(&scratch);
        fs::remove_file(store.join("MANIFEST-000001")).unwrap();
        assert_unavailable(&of("rocksdb", &store), "MANIFEST-000001");
        // A file that is there but is no manifest.
        for named in ["", "000004.log"] {
            fs::write(store.join("CURRENT"), named).unwrap();
            assert_unavailable(&of("rocksdb", &store), "of CURRENT");
        }
        fs::remove_file(store.join("CURRENT")).unwrap();
        assert_unavailable(&of("rocksdb", &store), "CURRENT");
    }

    #[test]
    fn a_store_without_a_file_it_cannot_be_without_is_unavailable() {
        for (at, (gone, about)) in [
            (&["LOG"][..], "no LOG"),
            (&["IDENTITY"], "no IDENTITY"),
            (&["OPTIONS-000005"], "no OPTIONS file"),
            // A table is left below the root, which does not do.
            (&["000007.sst", "000013.ldb"], "no table file"),
        ]
        .into_iter()
        .enumerate()
        {
            let scratch = Scratch::new(&format!("space-needed-{at}"));
            let store = plant(&scratch);
            for name in gone {
                fs::remove_file(store.join(name)).unwrap();
            }
            fs::write(store.join("OPTIONS-000006.dbtmp"), b"x").unwrap();
            if about != "no OPTIONS file" {
                assert!(store.join("below/000012.sst").is_file());
            } else {
                assert!(!store.join("OPTIONS-000005").exists());
            }
            assert_unavailable(&of("rocksdb", &store), about);
        }
    }

    #[test]
    fn an_empty_or_absent_write_ahead_log_is_a_zero() {
        let scratch = Scratch::new("space-log");
        let store = plant(&scratch);
        let log = store.join("000004.log");
        let zero = Figure::Measured { value: 0 };
        fs::write(&log, []).unwrap();
        assert_eq!(of("rocksdb", &store)["space_write_ahead_log_bytes"], zero);
        fs::remove_file(log).unwrap();
        assert_eq!(of("rocksdb", &store)["space_write_ahead_log_bytes"], zero);
    }

    #[test]
    fn a_file_counts_its_blocks_and_not_its_length() {
        let scratch = Scratch::new("space-sparse");
        let store = plant(&scratch);
        let before = of("rocksdb", &store)[TOTAL].clone();
        let sparse = store.join("000099.sst");
        fs::File::create(&sparse).unwrap().set_len(1 << 24).unwrap();
        assert!(blocks(&sparse) < 1 << 20);
        let Figure::Measured { value } = before else {
            panic!("{before:?}");
        };
        // The new name may also have grown the directory.
        let after = of("rocksdb", &store)[TOTAL].clone();
        assert!(
            matches!(after, Figure::Measured { value: after } if after - value < 1 << 20),
            "{after:?} from {value}"
        );
    }

    #[test]
    fn a_store_of_the_other_shape_or_an_empty_database_file_is_unavailable() {
        let scratch = Scratch::new("space-shape");
        let store = plant(&scratch);
        assert_unavailable(&of("redb", &store), "not a database file");
        let file = scratch.0.join("file");
        fs::write(&file, []).unwrap();
        assert_unavailable(&of("redb", &file), "not a database file");
        fs::write(&file, b"x").unwrap();
        assert_unavailable(&of("rocksdb", &file), "not a store directory");
    }

    #[test]
    fn a_file_with_a_second_name_makes_every_figure_unavailable() {
        let scratch = Scratch::new("space-linked");
        let store = plant(&scratch);
        let file = scratch.0.join("file");
        fs::write(&file, b"x").unwrap();
        fs::hard_link(&file, scratch.0.join("again")).unwrap();
        assert_unavailable(&of("redb", &file), "2 links");
        fs::hard_link(store.join("000007.sst"), scratch.0.join("shared")).unwrap();
        assert_unavailable(&of("rocksdb", &store), "2 links");
    }

    #[test]
    fn an_entry_that_cannot_be_looked_at_makes_every_figure_unavailable() {
        let scratch = Scratch::new("space-looked");
        let store = plant(&scratch);
        for kind in [io::ErrorKind::NotFound, io::ErrorKind::PermissionDenied] {
            for unseen in ["000007.sst", "below/000012.sst", "below"] {
                let look = |path: &Path| match path.ends_with(unseen) {
                    true => Err(io::Error::from(kind)),
                    false => fs::symlink_metadata(path),
                };
                assert_unavailable(&figures_by(&store, "rocksdb", &look).0, unseen);
            }
        }
    }

    #[test]
    fn an_unreadable_directory_or_a_link_inside_makes_every_figure_unavailable() {
        let scratch = Scratch::new("space-unreadable");
        let store = plant(&scratch);
        let below = store.join("below");
        let permit = |mode| fs::set_permissions(&below, fs::Permissions::from_mode(mode)).unwrap();
        permit(0o000);
        let refused = of("rocksdb", &store);
        permit(0o700);
        assert_unavailable(&refused, "below");

        std::os::unix::fs::symlink(store.join("LOG"), store.join("elsewhere")).unwrap();
        assert_unavailable(&of("rocksdb", &store), "neither a file nor a directory");
    }

    #[test]
    fn a_closed_store_of_this_build_adds_up_to_what_the_system_says_it_holds() {
        let scratch = Scratch::new("space-real");
        let store = scratch.0.join("store");
        let workload = Workload {
            store_cache: 16 << 20,
            groups: 1,
            per_group: 2,
            payload_bytes: 3,
        };
        exercise(&store, workload, |_| {}).unwrap();

        let du = Command::new("du").arg("-sk").arg(&store).output().unwrap();
        assert!(du.status.success());
        let kib = String::from_utf8(du.stdout).unwrap();
        let kib: u64 = kib.split_whitespace().next().unwrap().parse().unwrap();

        let figures = figures(&store);
        let value = |name: &str| match figures[name] {
            Figure::Measured { value } => value,
            ref other => panic!("{name}: {other:?}"),
        };
        assert_eq!(value(TOTAL), kib * 1024);
        if arm::ARM == "redb" {
            assert_eq!(value(DATABASE_FILE), value(TOTAL));
            assert!(value(TOTAL) > 0);
            return;
        }
        // The write-ahead log may be empty after `maintain`.
        for name in [
            "space_table_bytes",
            "space_manifest_bytes",
            "space_information_log_bytes",
            "space_options_and_other_bytes",
        ] {
            assert!(value(name) > 0, "{name}");
        }
    }
}
