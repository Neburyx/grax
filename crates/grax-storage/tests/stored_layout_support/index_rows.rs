//! Every expected byte of the index families, so that a change to their layout is made here only.
//!
//! Catalog and job rows are those the last redb build's encoder produced for the same literal
//! inputs. Order keys are copied from the frozen property-index keys. Keys are big-endian fields.

use super::expected::*;

/// The generation planted for the first index, so that an ordinary registration gets a wide one.
pub const GENERATION: u32 = 0x5A5B_5C01;

pub const ORDER_TRUE: &[u8] = &[0x00, 0x01];
pub const ORDER_ONE: &[u8] = &[0x01, 0x03, 0x04, 0x71, 0x80, 0, 0, 0, 0, 0, 0, 0];
pub const ORDER_A_NUL: &[u8] = &[0x02, 0x61, 0x00, 0xFF, 0x00, 0x00];

// `index_catalog` values.
pub const CATALOG_REGISTERED: &str = "000000018198add204";
pub const CATALOG_BACKFILLED_ONE: &str = "000001818e98a8c0e0808101018198add204";
pub const CATALOG_ONLINE: &str = "010001838e98a8c0e0808101018198add204";
pub const CATALOG_DROPPING: &str = "030000018298add204";
pub const CATALOG_CLEANED_ONE: &str = "03000101018298add204";
pub const CATALOG_SECOND_REGISTERED: &str = "000000018398add204";
pub const CATALOG_BACKFILL_FAILED: &str = "02013c6e6f64652037323632333835393739303338323835323a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6501848e98a8c0e0808101018398add204";
pub const CATALOG_REPLACED: &str = "03013c6e6f64652037323632333835393739303338323835323a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6500018498add204";
pub const CATALOG_THIRD_REGISTERED: &str = "000000018598add204";
pub const CATALOG_FAILED_AGAIN: &str = "02013c6e6f64652037323632333835393739303338323835323a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6501848e98a8c0e0808101018598add204";
pub const CATALOG_DROPPING_FAILED: &str = "03013c6e6f64652037323632333835393739303338323835323a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6500018698add204";
pub const CATALOG_FOURTH_REGISTERED: &str = "000000018798add204";
pub const CATALOG_MUTATION_FAILED: &str = "02013c6e6f64652037323632333835393739303338323835333a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6500018798add204";
pub const CATALOG_FIFTH_REGISTERED: &str = "000000018898add204";
pub const CATALOG_DROPPING_WHILE_BUILDING: &str = "030000018998add204";
pub const CATALOG_SET_ONLINE: &str = "01000000";
pub const CATALOG_ONLINE_PAIR: &str = "010001828e98a8c0e0808101018198add204";

// `index_jobs` values.
pub const JOB_REGISTERED_FIRST_GENERATION: &str = "0081f8ecd103008198ac5081d8acd102000000";
pub const JOB_REGISTERED: &str = "0081f8ecd10381b8edd2058198ac5081d8acd102000000";
pub const JOB_BACKFILLED_ONE: &str =
    "0081f8ecd10381b8edd2058198ac5081d8acd102000001818e98a8c0e0808101";
pub const JOB_ONLINE: &str = "0081f8ecd10381b8edd2058198ac5081d8acd102010001838e98a8c0e0808101";
pub const JOB_DROPPING: &str = "0181f8ecd10381b8edd2058198ac5081d8acd102040000";
pub const JOB_CLEANED_ONE: &str = "0181f8ecd10381b8edd2058198ac5081d8acd10204000101";
pub const JOB_REMOVED_TWO: &str = "0181f8ecd10381b8edd2058198ac5081d8acd10205000102";
pub const JOB_SECOND_REGISTERED: &str = "0082f8ecd103008298ac5081d8acd102000000";
pub const JOB_BACKFILL_FAILED: &str = "0082f8ecd103008298ac5081d8acd10202013c6e6f64652037323632333835393739303338323835323a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6501848e98a8c0e0808101";
pub const JOB_REPLACED_CLEANUP: &str = "0182f8ecd103008298ac5081d8acd102040000";
pub const JOB_THIRD_REGISTERED: &str = "0083f8ecd103008298ac5081d8acd102000000";
pub const JOB_FAILED_AGAIN: &str = "0083f8ecd103008298ac5081d8acd10202013c6e6f64652037323632333835393739303338323835323a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6501848e98a8c0e0808101";
pub const JOB_DROPPING_FAILED: &str = "0183f8ecd103008298ac5081d8acd102040000";
pub const JOB_REPLACED_REMOVED: &str = "0182f8ecd103008298ac5081d8acd10205000100";
pub const JOB_FAILED_REMOVED: &str = "0183f8ecd103008298ac5081d8acd10205000100";
pub const JOB_FOURTH_REGISTERED: &str = "0084f8ecd103008398ac5081d8acd102000000";
pub const JOB_MUTATION_FAILED: &str = "0084f8ecd103008398ac5081d8acd10202013c6e6f64652037323632333835393739303338323835333a2076616c7565206f66206b696e64204279746573206973206e6f7420696e64657861626c6500";
pub const JOB_FIFTH_REGISTERED: &str = "0085f8ecd103008498ac5081d8acd102000000";
pub const JOB_CANCELLED: &str = "0085f8ecd103008498ac5081d8acd102030000";
pub const JOB_DROPPING_WHILE_BUILDING: &str = "0185f8ecd103008498ac5081d8acd102040000";
pub const JOB_BUILDING_REMOVED: &str = "0185f8ecd103008498ac5081d8acd10205000100";
pub const JOB_ONLINE_PAIR: &str =
    "0081f8ecd10381b8edd2058198ac5081d8acd102010001828e98a8c0e0808101";
pub const JOB_REMOVED_ONE: &str = "0181f8ecd10381b8edd2058198ac5081d8acd10205000101";

/// Two `u32` fields: a label and property definition, or an index and generation.
fn pair_of_ids(first: u32, second: u32) -> Vec<u8> {
    [first.to_be_bytes(), second.to_be_bytes()].concat()
}

/// `index_by_definition`: the label and property map to an index and generation.
pub fn definition(label: u32, index: u32, generation: u32) -> Row {
    row(
        "index_by_definition",
        pair_of_ids(label, PROPKEY),
        pair_of_ids(index, generation),
    )
}

/// `index_next_generation`: the generation the next registration of `index` gets.
pub fn next_generation(index: u32, generation: u32) -> Row {
    row(
        "index_next_generation",
        index.to_be_bytes(),
        generation.to_be_bytes(),
    )
}

pub fn catalog(index: u32, generation: u32, value: &str) -> Row {
    row("index_catalog", pair_of_ids(index, generation), hex(value))
}

pub fn job(job: u32, value: &str) -> Row {
    row("index_jobs", job.to_be_bytes(), hex(value))
}

/// The `prop_index` entry of `node`: index, generation, order key, node; no value.
pub fn entry(index: u32, generation: u32, order_key: &[u8], node: u64) -> Row {
    let key = [
        &pair_of_ids(index, generation)[..],
        order_key,
        &node.to_be_bytes(),
    ]
    .concat();
    row("prop_index", key, [])
}

/// Sets one indexed value's stored count: index, generation and order key; zero means no row.
pub fn value_count(rows: &mut Rows, index: u32, generation: u32, order_key: &[u8], count: u64) {
    let key = [&pair_of_ids(index, generation)[..], order_key].concat();
    rows.count("stat_index_value_count", &key, count);
}

/// Sets a generation's entry and distinct-value statistics; zero means no row.
pub fn statistics(rows: &mut Rows, index: u32, generation: u32, entries: u64, distinct: u64) {
    let key = pair_of_ids(index, generation);
    rows.count("stat_index_entry_count", &key, entries);
    rows.count("stat_index_distinct_count", &key, distinct);
}

/// What registering index [`INDEX`] on [`LABEL`] adds to a store that never had one.
pub fn index_rows() -> [Row; 4] {
    [
        definition(LABEL, INDEX, 0),
        next_generation(INDEX, 1),
        catalog(INDEX, 0, CATALOG_REGISTERED),
        job(JOB, JOB_REGISTERED_FIRST_GENERATION),
    ]
}
