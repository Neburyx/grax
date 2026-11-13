use rocksdb_spike_ownership::{open_seeded_db, OWNERSHIP_PROOF_CF};

fn main() {
    // Salted with the process id and a nanosecond timestamp, mirroring the crate's own `TempDb`
    // uniqueness convention: this fixture never runs (`trybuild::compile_fail` only checks that
    // compilation fails, never executing the resulting binary), but a fixed literal path would be
    // a latent collision risk should that ever change.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock must be after the Unix epoch")
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "rocksdb-spike-ownership-fixture-transaction-escape-{}-{nanos}",
        std::process::id()
    ));
    let db = open_seeded_db(&path, &[]).expect("seeded database must open");
    let cf = db
        .cf_handle(OWNERSHIP_PROOF_CF)
        .expect("ownership-proof CF handle must exist");
    let txn = db.transaction();
    txn.put_cf(&cf, b"k", b"v").expect("transactional put must succeed");
    let pinned = txn
        .get_pinned_cf(&cf, b"k")
        .expect("pinned RYOW read must succeed")
        .expect("pending write must be visible to the same transaction");

    // This attempted consume is the escape under proof: `commit(self)` cannot take `txn` by value
    // while `pinned` still borrows it through `DBPinnableSlice`'s elided lifetime.
    txn.commit().expect("commit must succeed");
    let _use_after_commit: &[u8] = &pinned;
}
