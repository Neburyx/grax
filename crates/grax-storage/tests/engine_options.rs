//! The table settings of every column family, read back from the options file the engine writes
//! into a store that `Database::create` made and `Database::open` reopened: the codecs, the block
//! size, the filter and the level shape. The expected values are written out here, family by
//! family. This shows what the engine records, not that each value was set: LZ4 and dynamic level
//! bytes are also recorded by default, and a filter's bits per key are not recorded at all. The
//! adapter's source scan pins those.
//!
//! A test build can also ask one create or open for tables without compression, or with the
//! engine's own codec, block size and filter settings. The same options file shows what each
//! takes, and the engine's log shows the codecs of the table files written under them.

use std::collections::BTreeMap;
use std::path::Path;

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{Database, MemoryConfig, RecoveryConfig, TableSettingsForTest, WriteLimits};
use grax_testkit::TemporaryDatabaseTarget;

mod engine_options_support;

use engine_options_support::{live_file_codecs, FileCodecs};

struct Expected {
    family: &'static str,
    bottommost: &'static str,
    block_size: &'static str,
    filter: &'static str,
    skips_bottom_filters: &'static str,
}

const LZ4: &str = "kLZ4Compression";
const ZSTD: &str = "kZSTD";
const NONE: &str = "kNoCompression";
/// The engine's default for the bottommost codec: none of its own.
const UNSET: &str = "kDisableCompressionOption";
/// The options file records that a family has a Bloom filter, not its bits per key.
const BLOOM: &str = "bloomfilter";
const NO_FILTER: &str = "nullptr";

const fn row(
    family: &'static str,
    bottommost: &'static str,
    block_size: &'static str,
    filter: &'static str,
    skips_bottom_filters: &'static str,
) -> Expected {
    Expected {
        family,
        bottommost,
        block_size,
        filter,
        skips_bottom_filters,
    }
}

const EXPECTED: [Expected; 26] = [
    row("default", LZ4, "4096", NO_FILTER, "false"),
    row("meta", LZ4, "4096", BLOOM, "false"),
    row("nodes", ZSTD, "16384", BLOOM, "true"),
    row("edges", ZSTD, "16384", BLOOM, "true"),
    row("label_fwd", LZ4, "4096", BLOOM, "false"),
    row("label_rev", LZ4, "4096", BLOOM, "false"),
    row("reltype_fwd", LZ4, "4096", BLOOM, "false"),
    row("reltype_rev", LZ4, "4096", BLOOM, "false"),
    row("propkey_fwd", LZ4, "4096", BLOOM, "false"),
    row("propkey_rev", LZ4, "4096", BLOOM, "false"),
    row("out_adj", ZSTD, "4096", NO_FILTER, "false"),
    row("in_adj", ZSTD, "4096", NO_FILTER, "false"),
    row("out_pair", ZSTD, "4096", NO_FILTER, "false"),
    row("label_index", ZSTD, "4096", NO_FILTER, "false"),
    row("degree", LZ4, "4096", BLOOM, "false"),
    row("stat_label_count", LZ4, "4096", BLOOM, "false"),
    row("stat_reltype_count", LZ4, "4096", BLOOM, "false"),
    row("self_loop_degree", LZ4, "4096", BLOOM, "false"),
    row("index_by_definition", LZ4, "4096", BLOOM, "false"),
    row("index_catalog", LZ4, "4096", BLOOM, "false"),
    row("prop_index", ZSTD, "4096", BLOOM, "false"),
    row("index_next_generation", LZ4, "4096", BLOOM, "false"),
    row("stat_index_entry_count", LZ4, "4096", BLOOM, "false"),
    row("stat_index_distinct_count", LZ4, "4096", BLOOM, "false"),
    row("index_jobs", LZ4, "4096", BLOOM, "false"),
    row("stat_index_value_count", ZSTD, "4096", BLOOM, "false"),
];

/// The settings of one section of the options file, by name.
type Section = BTreeMap<String, String>;

/// The number and the sections, keyed by their header, of the newest options file of the store.
fn newest_options(path: &Path) -> (u64, BTreeMap<String, Section>) {
    let number = |name: &str| -> Option<u64> { name.strip_prefix("OPTIONS-")?.parse().ok() };
    let (newest, name) = std::fs::read_dir(path)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            number(&name).map(|number| (number, name))
        })
        .max()
        .expect("an options file");
    let text = std::fs::read_to_string(path.join(name)).unwrap();
    let mut sections = BTreeMap::<String, Section>::new();
    let mut header = String::new();
    for line in text.lines().map(str::trim) {
        if let Some(inner) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            header = inner.to_owned();
            sections.entry(header.clone()).or_default();
        } else if let Some((key, value)) = line.split_once('=') {
            let section = sections.entry(header.clone()).or_default();
            section.insert(key.to_owned(), value.to_owned());
        }
    }
    (newest, sections)
}

fn assert_designed(sections: &BTreeMap<String, Section>) {
    assert_settings(sections, TableSettingsForTest::Designed);
}

fn assert_settings(sections: &BTreeMap<String, Section>, settings: TableSettingsForTest) {
    let listed: Vec<&str> = sections
        .keys()
        .filter_map(|header| header.strip_prefix("CFOptions \"")?.strip_suffix('"'))
        .collect();
    let mut expected: Vec<&str> = EXPECTED.iter().map(|row| row.family).collect();
    expected.sort_unstable();
    assert_eq!(listed, expected);

    for row in &EXPECTED {
        let family = row.family;
        let value = |kind: &str, key: &str| -> &str {
            let header = format!("{kind} \"{family}\"");
            sections
                .get(&header)
                .and_then(|section| section.get(key))
                .unwrap_or_else(|| panic!("{key} is not in [{header}]"))
        };
        let table = "TableOptions/BlockBasedTable";
        let designed = [
            LZ4,
            row.bottommost,
            "true",
            row.skips_bottom_filters,
            row.block_size,
            row.filter,
        ];
        let expected = match settings {
            TableSettingsForTest::Designed => designed,
            TableSettingsForTest::Uncompressed => {
                let [_, _, levels, skips, block, filter] = designed;
                [NONE, NONE, levels, skips, block, filter]
            }
            TableSettingsForTest::Previous => [LZ4, UNSET, "true", "false", "4096", NO_FILTER],
        };
        assert_eq!(
            [
                value("CFOptions", "compression"),
                value("CFOptions", "bottommost_compression"),
                value("CFOptions", "level_compaction_dynamic_level_bytes"),
                value("CFOptions", "optimize_filters_for_hits"),
                value(table, "block_size"),
                value(table, "filter_policy"),
            ],
            expected,
            "{family} {settings:?}"
        );
    }
}

#[test]
fn every_family_is_created_and_reopened_with_its_table_settings() {
    let mut target = TemporaryDatabaseTarget::reserve("engine-options").unwrap();
    let path = target.path().to_path_buf();

    drop(Database::create(&path).unwrap());
    let (created, sections) = newest_options(&path);
    assert_designed(&sections);

    drop(Database::open(&path).unwrap());
    let (reopened, sections) = newest_options(&path);
    assert!(
        reopened > created,
        "the open wrote no options file of its own"
    );
    assert_designed(&sections);
    target.cleanup().unwrap();
}

fn create_with(
    path: &Path,
    settings: TableSettingsForTest,
    automatic_compaction: bool,
) -> Database {
    Database::create_with_table_settings_for_test(
        path,
        settings,
        automatic_compaction,
        WriteLimits::default(),
        MemoryConfig::default(),
        RecoveryConfig::default(),
    )
    .unwrap()
}

fn open_with(path: &Path, settings: TableSettingsForTest, automatic_compaction: bool) -> Database {
    Database::open_with_table_settings_for_test(
        path,
        settings,
        automatic_compaction,
        WriteLimits::default(),
        MemoryConfig::default(),
        RecoveryConfig::default(),
    )
    .unwrap()
}

#[test]
fn a_test_setting_holds_for_the_create_or_open_that_asks_for_it_alone() {
    for settings in [
        TableSettingsForTest::Uncompressed,
        TableSettingsForTest::Previous,
    ] {
        let mut target = TemporaryDatabaseTarget::reserve("engine-options-switch").unwrap();
        let path = target.path().to_path_buf();

        drop(create_with(&path, settings, true));
        let (created, sections) = newest_options(&path);
        assert_settings(&sections, settings);

        drop(open_with(&path, settings, true));
        let (reopened, sections) = newest_options(&path);
        assert!(reopened > created);
        assert_settings(&sections, settings);

        drop(Database::open(&path).unwrap());
        let (ordinary, sections) = newest_options(&path);
        assert!(ordinary > reopened);
        assert_designed(&sections);
        target.cleanup().unwrap();
    }
}

/// Whether every family's section records automatic compaction as `disabled`.
fn assert_automatic_compaction(sections: &BTreeMap<String, Section>, disabled: &str) {
    for row in &EXPECTED {
        let header = format!("CFOptions \"{}\"", row.family);
        assert_eq!(
            sections[&header]["disable_auto_compactions"], disabled,
            "{}",
            row.family
        );
    }
}

#[test]
fn a_test_create_or_open_turns_automatic_compaction_off_only_when_asked() {
    for (automatic_compaction, disabled) in [(false, "true"), (true, "false")] {
        let mut target = TemporaryDatabaseTarget::reserve("engine-options-compaction").unwrap();
        let path = target.path().to_path_buf();
        let settings = TableSettingsForTest::Designed;

        drop(create_with(&path, settings, automatic_compaction));
        let (created, sections) = newest_options(&path);
        assert_automatic_compaction(&sections, disabled);

        // An ordinary open in between, so the open below cannot pass on what the create left.
        drop(Database::open(&path).unwrap());
        let (ordinary, sections) = newest_options(&path);
        assert!(ordinary > created);
        assert_automatic_compaction(&sections, "false");

        drop(open_with(&path, settings, automatic_compaction));
        let (reopened, sections) = newest_options(&path);
        assert!(reopened > ordinary);
        assert_automatic_compaction(&sections, disabled);
        target.cleanup().unwrap();
    }
}

const NODES: u64 = 200;
const KEY: PropKeyId = PropKeyId(1);

/// A value that any codec shrinks, different for each `version`.
fn compressible(version: u64) -> Value {
    Value::Str(format!("version-{version};").repeat(64))
}

fn props(version: u64) -> PropMap {
    PropMap::from([(KEY, compressible(version))])
}

/// Nodes with a label and a long property, each with an edge to the next.
fn seed(db: &Database) -> (Vec<NodeId>, Vec<EdgeId>) {
    let write = db.begin_write().unwrap();
    let nodes: Vec<NodeId> = (0..NODES)
        .map(|_| write.create_node(vec![LabelId(1)], props(0)).unwrap())
        .collect();
    let edges = nodes
        .windows(2)
        .map(|pair| {
            write
                .create_edge(pair[0], pair[1], RelTypeId(1), props(0))
                .unwrap()
        })
        .collect();
    write.commit().unwrap();
    db.flush_for_test().unwrap();
    (nodes, edges)
}

/// Rewrites every node's and edge's property and flushes, so the next table overlaps the last.
fn overwrite(db: &Database, (nodes, edges): &(Vec<NodeId>, Vec<EdgeId>), version: u64) {
    for node in nodes {
        db.set_node_prop(*node, KEY, compressible(version)).unwrap();
    }
    for edge in edges {
        db.set_edge_prop(*edge, KEY, compressible(version)).unwrap();
    }
    db.flush_for_test().unwrap();
}

/// The live files after each of two rounds of overlapping writes and a maintenance run.
fn two_maintained_rounds(path: &Path, settings: TableSettingsForTest) -> [Vec<FileCodecs>; 2] {
    let db = create_with(path, settings, false);
    let rows = seed(&db);
    let mut version = 0;
    [(), ()].map(|()| {
        for _ in 0..2 {
            version += 1;
            overwrite(&db, &rows, version);
        }
        if settings == TableSettingsForTest::Uncompressed {
            assert_no_codec(&live_file_codecs(&db, path));
        }
        db.maintain().unwrap();
        live_file_codecs(&db, path)
    })
}

/// What the log lists for a file written with no codec configured: no compression manager and no
/// codec. A file the designed settings write names its manager even where no block shrank.
const NO_CODEC: &str = ";;";
/// The engine's number for Zstd among a file's codecs.
const ZSTD_USED: &str = "07;";

fn assert_no_codec(files: &[FileCodecs]) {
    assert!(!files.is_empty());
    for file in files {
        assert_eq!(
            file.codecs, NO_CODEC,
            "{} level {}",
            file.family, file.level
        );
    }
}

/// The numbers of the `family` files at the deepest level.
fn bottom_files(files: &[FileCodecs], family: &str) -> Vec<u64> {
    files
        .iter()
        .filter(|file| file.family == family && file.level == 6)
        .map(|file| file.number)
        .collect()
}

#[test]
fn an_uncompressed_run_writes_no_compressed_table_file() {
    for settings in [
        TableSettingsForTest::Uncompressed,
        TableSettingsForTest::Designed,
    ] {
        let mut target = TemporaryDatabaseTarget::reserve("engine-options-codecs").unwrap();
        let rounds = two_maintained_rounds(target.path(), settings);

        if settings == TableSettingsForTest::Uncompressed {
            rounds.iter().for_each(|files| assert_no_codec(files));
        }
        for family in ["nodes", "edges"] {
            let [first, second] = rounds.each_ref().map(|files| bottom_files(files, family));
            assert!(!first.is_empty() && !second.is_empty(), "{family}");
            assert!(
                second.iter().all(|number| !first.contains(number)),
                "{family} was not rewritten: {first:?} {second:?}"
            );
        }
        // The same rows under the designed settings show the log does tell the codecs apart.
        if settings == TableSettingsForTest::Designed {
            for family in ["nodes", "edges"] {
                for file in rounds[1].iter().filter(|file| file.family == family) {
                    assert!(file.codecs.contains(ZSTD_USED), "{family}: {}", file.codecs);
                }
            }
        }
        target.cleanup().unwrap();
    }
}
