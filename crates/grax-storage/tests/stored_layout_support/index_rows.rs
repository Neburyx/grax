//! Every expected byte of the index families, so that a change to their layout is made here only.

use super::expected::*;

/// The catalog row of a just-registered index driven by job [`JOB`].
const CATALOG_REGISTERED: &str = "000000018198add204";
/// That job's row: create index [`INDEX`], generation 0, on [`LABEL`] and [`PROPKEY`].
const JOB_REGISTERED: &str = "0081f8ecd103008198ac5081d8acd102000000";

/// Two `u32` fields: a label and property definition, or an index and generation.
fn pair_of_ids(first: u32, second: u32) -> Vec<u8> {
    [first.to_be_bytes(), second.to_be_bytes()].concat()
}

/// What registering index [`INDEX`] on [`LABEL`] and [`PROPKEY`] adds.
pub fn index_rows() -> [Row; 4] {
    [
        row(
            "index_by_definition",
            pair_of_ids(LABEL, PROPKEY),
            pair_of_ids(INDEX, 0),
        ),
        row(
            "index_next_generation",
            INDEX.to_be_bytes(),
            1u32.to_be_bytes(),
        ),
        row(
            "index_catalog",
            pair_of_ids(INDEX, 0),
            hex(CATALOG_REGISTERED),
        ),
        row("index_jobs", JOB.to_be_bytes(), hex(JOB_REGISTERED)),
    ]
}
