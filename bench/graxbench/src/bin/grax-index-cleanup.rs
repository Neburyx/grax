//! Runs one index operation at one size over one kind of data, and writes its record to standard
//! output. It refuses unless asked for on purpose, deletes nothing and starts no process.
//!
//! `grax-index-cleanup <backfill|cleanup> <nodes> <unique|shared-100|shared-1> <database>
//! <settings>`

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use graxbench::index_run::{backfill, cleanup, Fixture, Limits, Settings, Values};

const OPT_IN: &str = "GRAXBENCH_INDEX_CLEANUP";

/// One second a step, five minutes an operation, 2 GiB of resident memory, 10 GiB of folder.
const LIMITS: Limits = Limits {
    step_us: 1_000_000,
    operation_us: 5 * 60 * 1_000_000,
    resident_bytes: 2 << 30,
    folder_bytes: 10 << 30,
};

#[derive(Debug)]
struct Run {
    cleanup: bool,
    fixture: Fixture,
    database: PathBuf,
    settings: PathBuf,
}

fn parse(args: &[&str], opt_in: Option<&str>, debug_build: bool) -> Result<Run, String> {
    if opt_in != Some("1") {
        return Err(format!("set {OPT_IN}=1 to run this"));
    }
    if debug_build {
        return Err("this is a build with debug assertions; build it for release".into());
    }
    let &[operation, nodes, values, database, settings] = args else {
        return Err("expected: operation, nodes, values, database, settings".into());
    };
    let cleanup = match operation {
        "backfill" => false,
        "cleanup" => true,
        other => return Err(format!("unknown operation {other}")),
    };
    let nodes = nodes
        .parse()
        .map_err(|_| format!("bad node count {nodes}"))?;
    let values = match values {
        "unique" => Values::Unique,
        "shared-100" => Values::Shared100,
        "shared-1" => Values::Shared1,
        other => return Err(format!("unknown kind of values {other}")),
    };
    // A link that leads nowhere counts as existing too.
    if Path::new(database).symlink_metadata().is_ok() {
        return Err(format!("{database} already exists"));
    }
    Ok(Run {
        cleanup,
        fixture: Fixture { nodes, values },
        database: database.into(),
        settings: settings.into(),
    })
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let opt_in = std::env::var(OPT_IN).ok();
    let run = match parse(&args, opt_in.as_deref(), cfg!(debug_assertions)) {
        Ok(run) => run,
        Err(refusal) => {
            eprintln!("refused: {refusal}");
            return ExitCode::FAILURE;
        }
    };
    let settings = match Settings::read(&run.settings) {
        Ok(settings) => settings,
        Err(refusal) => {
            eprintln!("refused: {refusal}");
            return ExitCode::FAILURE;
        }
    };
    let out = &mut std::io::stdout().lock();
    let done = if run.cleanup {
        cleanup(&run.database, run.fixture, &settings, LIMITS, out, Ok)
    } else {
        backfill(&run.database, run.fixture, &settings, LIMITS, out, Ok)
    };
    match done {
        Ok(_) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use graxbench::index_run::SHAPE_LIST;
    use std::fs;

    #[test]
    fn a_run_is_refused_unless_every_condition_holds() {
        let good = [
            "cleanup",
            "600",
            "shared-100",
            "no-such-database",
            "settings",
        ];
        let run = parse(&good, Some("1"), false).unwrap();
        assert!(run.cleanup && run.fixture.nodes == 600);
        let with = |at: usize, value| {
            let mut args = good;
            args[at] = value;
            args
        };
        let existing = env!("CARGO_MANIFEST_DIR");
        for (args, opt_in, debug_build, reason) in [
            (good, None, false, "set "),
            (good, Some("0"), false, "set "),
            (good, Some("1"), true, "debug assertions"),
            (with(0, "drop"), Some("1"), false, "unknown operation"),
            (with(1, "many"), Some("1"), false, "bad node count"),
            (with(2, "shared"), Some("1"), false, "unknown kind"),
            (with(3, existing), Some("1"), false, "already exists"),
        ] {
            let refusal = parse(&args, opt_in, debug_build).unwrap_err();
            assert!(refusal.contains(reason), "{refusal}");
        }
        assert!(parse(&good[..4], Some("1"), false).is_err());
    }

    /// Adds the files under `folder` that hold either word, leaving out build output and git's own.
    fn naming(folder: &Path, words: [&str; 2], found: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            let (path, kind) = (entry.path(), entry.file_type().unwrap());
            if entry.file_name() == "target" || entry.file_name() == ".git" {
                continue;
            }
            if kind.is_dir() {
                naming(&path, words, found);
            } else if kind.is_file() {
                let bytes = fs::read(&path).unwrap();
                let holds = |word: &str| bytes.windows(word.len()).any(|at| at == word.as_bytes());
                if words.into_iter().any(holds) {
                    found.push(path);
                }
            }
        }
    }

    // Nothing that builds or tests the repository may start a measuring run.
    #[test]
    fn only_this_source_and_the_target_list_name_the_binary() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut found = Vec::new();
        naming(&root, [env!("CARGO_BIN_NAME"), OPT_IN], &mut found);
        found.sort();
        let own = "bench/graxbench/src/bin/grax-index-cleanup.rs";
        let allowed: Vec<_> = [Some(own), SHAPE_LIST].into_iter().flatten().collect();
        assert_eq!(
            found,
            allowed.iter().map(|f| root.join(f)).collect::<Vec<_>>()
        );
    }
}
