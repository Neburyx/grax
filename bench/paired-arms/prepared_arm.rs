//! Which files prove a prepared store of the current tree (RocksDB): its table files. Every open
//! writes a new log, options and manifest file, so those say nothing.

use std::{fs, path::Path};

use super::Listed;
use crate::paired::{quiesce::Verdict, Outcome};

pub const SAYS: &str =
    "the engine's table files by name and size, not by their bytes or levels: a \
     compaction that only moves a file to another level does not show in a copy's files. The proof \
     holds the count of files at each level too, as its preparation saw them";

/// Refuses levels that are not a compacted store's: a file left at the first level, or none below it.
pub fn witness(quiescence: &Verdict) -> Outcome<()> {
    match quiescence {
        Verdict::Quiet { last, .. }
            if last.level_files[0] == 0 && last.level_files.iter().any(|&files| files > 0) =>
        {
            Ok(())
        }
        _ => Err(format!("the engine's levels are not a compacted store's: {quiescence:?}").into()),
    }
}

pub fn files(store: &Path) -> Outcome<Vec<Listed>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(store)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().ok_or("a file name that is no text")?;
        if name.ends_with(".sst") {
            found.push(Listed {
                name: name.to_owned(),
                bytes: entry.metadata()?.len(),
            });
        }
    }
    if found.is_empty() {
        return Err("the store has no table file".into());
    }
    found.sort();
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use grax_storage::{MaintenanceEnd, MaintenanceLimits};

    use super::{
        super::{tests::refused_without_a_proof, Maintained},
        *,
    };
    use crate::paired::{
        fixture::{tests::made, Shape},
        quiesce::EngineWork,
        tests::Scratch,
    };

    #[test]
    fn only_no_file_at_the_first_level_and_some_below_is_a_compacted_store() {
        let quiet = |level_files| Verdict::Quiet {
            samples: 11,
            last: EngineWork {
                level_files,
                ..EngineWork::default()
            },
            window: Duration::ZERO,
        };
        assert!(witness(&quiet([0, 0, 0, 0, 0, 0, 1])).is_ok());
        assert!(witness(&quiet([0, 1, 0, 0, 0, 0, 0])).is_ok());
        assert!(witness(&quiet([1, 0, 0, 0, 0, 0, 1])).is_err());
        assert!(witness(&quiet([0; 7])).is_err());
        assert!(witness(&Verdict::NoBackgroundWork).is_err());
    }

    #[test]
    fn a_maintenance_run_that_really_stopped_leaves_no_proof() {
        let fixture = made(Shape::tiny());
        let stop = |database: &mut grax_storage::Database| -> Outcome<()> {
            let limits = MaintenanceLimits {
                run_limit: Some(Duration::ZERO),
                ..MaintenanceLimits::default()
            };
            let report = database.maintain_with(limits)?;
            assert!(matches!(report.end, MaintenanceEnd::Stopped { .. }));
            Ok(())
        };
        let scratch = Scratch::new("stopped");
        let said = refused_without_a_proof(&scratch, &fixture, &mut |database| {
            stop(database)?;
            Err("maintain stopped".into())
        });
        assert_eq!(said, "maintain stopped");
        // Even reported as a fixed point, the levels show it.
        let scratch = Scratch::new("stopped-claimed");
        let said = refused_without_a_proof(&scratch, &fixture, &mut |database| {
            stop(database)?;
            Ok(vec![Maintained::AlreadyAtFixedPoint])
        });
        assert!(said.starts_with("the engine's levels"), "{said}");
    }

    #[test]
    fn a_table_file_more_less_renamed_or_resized_is_seen_and_no_other_file() {
        let scratch = Scratch::new("table-files");
        let store = &scratch.0;
        assert!(files(store).is_err());
        let put = |name: &str, text: &str| fs::write(store.join(name), text).unwrap();
        put("000002.sst", "ab");
        put("000001.sst", "a");
        put("LOG", "a");
        let listed = files(store).unwrap();
        let written = [("000001.sst", 1), ("000002.sst", 2)].map(|(name, bytes)| Listed {
            name: name.into(),
            bytes,
        });
        assert_eq!(listed, written);
        for name in ["MANIFEST-000009", "OPTIONS-000011", "000003.log"] {
            put(name, "other");
        }
        assert_eq!(files(store).unwrap(), listed);
        put("000003.sst", "");
        assert_ne!(files(store).unwrap(), listed);
        fs::remove_file(store.join("000003.sst")).unwrap();
        put("000002.sst", "abc");
        assert_ne!(files(store).unwrap(), listed);
        put("000002.sst", "ab");
        fs::rename(store.join("000002.sst"), store.join("000004.sst")).unwrap();
        assert_ne!(files(store).unwrap(), listed);
        fs::remove_file(store.join("000004.sst")).unwrap();
        assert_ne!(files(store).unwrap(), listed);
    }
}
