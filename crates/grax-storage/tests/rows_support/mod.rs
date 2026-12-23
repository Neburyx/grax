//! What two stores built the same way hold, for tests that compare them.

use grax_storage::Database;

pub type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// Every row of each column family Grax writes (the engine's unused `default` family is not read),
/// less the two `meta` rows that differ between any two stores, and the store's own uuid.
pub fn rows_and_uuid(db: &Database) -> (Rows, Vec<u8>) {
    let mut rows = db.store_rows_for_test().unwrap();
    let (_, meta) = rows.iter_mut().find(|(name, _)| *name == "meta").unwrap();
    let before = meta.len();
    let uuid = meta
        .iter()
        .find(|(key, _)| key == b"uuid")
        .unwrap()
        .1
        .clone();
    meta.retain(|(key, _)| key != b"uuid" && key != b"commit_seq");
    assert_eq!(meta.len(), before - 2);
    (rows, uuid)
}
