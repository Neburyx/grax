//! What the live table files of a store hold, family by family, as the engine's log records their
//! creation: the codec, the block size and the filter after a flush and after a compaction that
//! rewrites them.

use std::collections::BTreeSet;

use grax_storage::Database;
use grax_testkit::TemporaryDatabaseTarget;

mod engine_options_support;

use engine_options_support::{
    entries_and_filter, field, full_filter, live_file_codecs, overlap, seed, FileCodecs, LARGE,
    LZ4_FILE, RAW_FILE, SCANNED, ZSTD_FILE,
};

/// The families every check below must find files of: the large ones and the degree counts.
fn required() -> impl Iterator<Item = &'static str> {
    LARGE.into_iter().chain(["degree"])
}

/// Holds every live file of at least 1,000 entries to its family's filter: none for a scanned
/// family, none for `nodes` and `edges` when `bottom` (nothing lies deeper, so a lookup would
/// not consult it), a full one otherwise. Each family in `checked` must have such a file.
fn assert_filters(files: &[FileCodecs], bottom: bool, checked: &[&str]) {
    let mut seen = BTreeSet::new();
    for file in files {
        let (entries, filter) = entries_and_filter(&file.event);
        if entries < 1_000 {
            continue;
        }
        let family = file.family.as_str();
        let skipped = SCANNED.contains(&family) || (bottom && POINT_READ.contains(&family));
        let expected = if skipped { 0 } else { full_filter(entries) };
        assert_eq!(filter, expected, "{family} with {entries} entries");
        seen.insert(family);
    }
    for family in checked {
        assert!(seen.contains(family), "no large enough {family} file");
    }
}

/// The families with the larger data blocks.
const POINT_READ: [&str; 2] = ["nodes", "edges"];

/// Holds every live `nodes` and `edges` file of several blocks to blocks of about 16 KiB: the
/// engine ends a block near the configured size before compression, so the rows per block tell
/// it from 4 KiB.
fn assert_point_read_blocks(files: &[FileCodecs]) {
    for family in POINT_READ {
        let mut seen = false;
        for file in files.iter().filter(|file| file.family == family) {
            let number = |name| field(&file.event, name).unwrap().parse::<u64>().unwrap();
            let blocks = number("num_data_blocks");
            if blocks < 8 {
                continue;
            }
            let per_block = (number("raw_key_size") + number("raw_value_size")) / blocks;
            assert!(
                (12 * 1024..20 * 1024).contains(&per_block),
                "{family}: {per_block} bytes of rows in each of {blocks} blocks"
            );
            seen = true;
        }
        assert!(seen, "no {family} file of several blocks");
    }
}

#[test]
fn flushed_and_rewritten_files_hold_the_designed_codecs_and_filters() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-options-tables").unwrap();
    let path = target.path().to_path_buf();
    let db = Database::create_uncompacted_for_test(&path, true).unwrap();
    let rows = seed(&db);
    db.flush_for_test().unwrap();

    let flushed = live_file_codecs(&db, &path);
    for file in &flushed {
        assert_eq!(file.level, 0, "{}", file.family);
        assert!(
            [LZ4_FILE, RAW_FILE].contains(&file.codecs.as_str()),
            "{}: {}",
            file.family,
            file.codecs
        );
    }
    for family in required() {
        assert!(
            flushed
                .iter()
                .any(|file| file.family == family && file.codecs == LZ4_FILE),
            "{family}"
        );
    }
    let checked: Vec<&str> = required().collect();
    assert_filters(&flushed, false, &checked);
    assert_point_read_blocks(&flushed);

    overlap(&db, &rows, 1);
    db.flush_for_test().unwrap();
    db.maintain().unwrap();

    let rewritten = live_file_codecs(&db, &path);
    let before: BTreeSet<u64> = flushed.iter().map(|file| file.number).collect();
    for family in required() {
        let files: Vec<&FileCodecs> = rewritten
            .iter()
            .filter(|file| file.family == family)
            .collect();
        assert!(!files.is_empty(), "{family}");
        for file in files {
            assert_eq!(file.level, 6, "{family}");
            assert!(!before.contains(&file.number), "{family} was not rewritten");
            let codec = if LARGE.contains(&family) {
                ZSTD_FILE
            } else {
                LZ4_FILE
            };
            assert_eq!(file.codecs, codec, "{family}");
        }
    }
    // A small family may be moved down as it was written, or be too small for a codec to shrink.
    for file in &rewritten {
        if !LARGE.contains(&file.family.as_str()) {
            assert!(
                [LZ4_FILE, RAW_FILE].contains(&file.codecs.as_str()),
                "{}: {}",
                file.family,
                file.codecs
            );
        }
    }
    assert_filters(&rewritten, true, &checked);
    assert_point_read_blocks(&rewritten);
    drop(db);
    target.cleanup().unwrap();
}
