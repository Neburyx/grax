use rocksdb_spike_ownership::{build_owned_snapshot, open_seeded_db, OWNERSHIP_PROOF_CF};
use std::sync::Arc;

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
        "rocksdb-spike-ownership-fixture-snapshot-escape-{}-{nanos}",
        std::process::id()
    ));
    let db = open_seeded_db(&path, &[(b"k", b"v")]).expect("seeded database must open");
    // `db` is retained and cloned into the producer, matching the division's requirement that the
    // outer database remain alive when the snapshot producer drops.
    let owned = build_owned_snapshot(Arc::clone(&db));

    // `cf` is obtained from the retained outer `db`, not from `owned`, and is scoped entirely
    // inside the closure, so the only value still borrowing `owned` once `with_snapshot_for_proof`
    // returns is `pinned` itself.
    let pinned = owned.with_snapshot_for_proof(|snapshot| {
        let cf = db
            .cf_handle(OWNERSHIP_PROOF_CF)
            .expect("ownership-proof CF handle must exist");
        snapshot
            .get_pinned_cf(&cf, b"k")
            .expect("point read must succeed")
            .expect("seeded key must be present")
    });

    // This attempted move is the escape under proof: `owned` cannot be dropped while `pinned`
    // still borrows it through `DBPinnableSlice`'s elided lifetime. The outer `db` clone remains
    // alive throughout, isolating this to a snapshot-producer escape rather than a database
    // teardown.
    drop(owned);
    let _use_after_drop: &[u8] = &pinned;
}
