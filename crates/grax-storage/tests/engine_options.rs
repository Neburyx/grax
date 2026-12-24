//! The table settings of every column family, read back from the options file the engine writes
//! into a store that `Database::create` made and `Database::open` reopened: the codecs, the block
//! size, the filter and the level shape. The expected values are written out here, family by
//! family. This shows what the engine records, not that each value was set: LZ4 and dynamic level
//! bytes are also recorded by default, and a filter's bits per key are not recorded at all. The
//! adapter's source scan pins those.

use std::collections::BTreeMap;
use std::path::Path;

use grax_storage::Database;
use grax_testkit::TemporaryDatabaseTarget;

struct Expected {
    family: &'static str,
    bottommost: &'static str,
    block_size: &'static str,
    filter: &'static str,
    skips_bottom_filters: &'static str,
}

const LZ4: &str = "kLZ4Compression";
const ZSTD: &str = "kZSTD";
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

const EXPECTED: [Expected; 25] = [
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
        assert_eq!(
            [
                value("CFOptions", "compression"),
                value("CFOptions", "bottommost_compression"),
                value("CFOptions", "level_compaction_dynamic_level_bytes"),
                value("CFOptions", "optimize_filters_for_hits"),
                value(table, "block_size"),
                value(table, "filter_policy"),
            ],
            [
                LZ4,
                row.bottommost,
                "true",
                row.skips_bottom_filters,
                row.block_size,
                row.filter,
            ],
            "{family}"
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
