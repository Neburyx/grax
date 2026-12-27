//! A statement outside a transaction keeps the records it has just read; one inside a transaction
//! does not. Both give the same rows.

use grax::{params, Database, ResultCell};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn below(state: &mut u64, n: u64) -> u64 {
    *state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
    (*state >> 32) % n
}

fn change(rng: &mut u64) -> String {
    let (k, j) = (below(rng, 6), below(rng, 6));
    let label = ["A", "B"][below(rng, 2) as usize];
    let ty = ["R", "S"][below(rng, 2) as usize];
    match below(rng, 7) {
        0 => format!("CREATE (:{label} {{k: {k}, j: {j}, name: 'n{j}'}})"),
        1 => format!("CREATE (:{label} {{k: {k}}})-[:{ty} {{w: {j}}}]->(:A:B {{j: {j}}})"),
        2 => format!("CREATE (n:{label} {{k: {k}}})-[:{ty} {{w: {k}}}]->(n)"),
        3 => format!("MATCH (a {{k: {k}}}), (b {{j: {j}}}) CREATE (a)-[:{ty} {{w: {j}}}]->(b)"),
        4 => format!("MATCH (n {{k: {k}}}) SET n.j = {j}, n:{label}"),
        5 => format!("MATCH (n {{k: {k}}}) DETACH DELETE n"),
        _ => format!("MATCH ()-[r:{ty} {{w: {k}}}]->() DELETE r"),
    }
}

/// Queries that use a node or a relationship several times.
const READS: [&str; 6] = [
    "MATCH (n) RETURN n, n.k, n.j, n.name, labels(n), n.absent",
    "MATCH (n:A) WHERE n.k = n.j RETURN n.k, n.j, n",
    "MATCH (a)-[r]->(b) RETURN a.k, a.j, r.w, b.k, b.j, type(r), labels(a), labels(b)",
    "MATCH (a:A)-[r:R]->(b) WHERE r.w = a.k OR r.w = b.j RETURN a, r, b, r.w",
    "MATCH (a)-[r]->(b)-[s]->(c) RETURN a.k, r.w, b.k, s.w, c.k, a.j, b.j, c.j",
    "MATCH (n:B)<-[r]-(m) RETURN n.k, r.w, r, m.k, m, n",
];

fn rows(rows: Vec<Vec<ResultCell>>) -> Vec<String> {
    rows.iter().map(|row| format!("{row:?}")).collect()
}

#[test]
fn a_read_gives_the_rows_an_open_transaction_gives_over_random_graphs() {
    for seed in 0..8 {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("record-reads").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let mut rng = seed;
        // Node and relationship ids both count from the start, so the same numbers name both.
        db.session()
            .run("CREATE (:A {k: 0})-[:R {w: 0}]->(:B {j: 0})", params! {})
            .unwrap();
        for step in 0..60 {
            db.session().run(&change(&mut rng), params! {}).unwrap();
            if step % 10 != 9 {
                continue;
            }
            // A held snapshot still reads what is deleted after it began, over several statements.
            let held = db.begin_read().unwrap();
            let mut tx = db.begin_write().unwrap();
            let before: Vec<_> = READS
                .iter()
                .map(|src| {
                    let expected = rows(tx.run(src, params! {}).unwrap().rows);
                    let got = rows(db.session().run(src, params! {}).unwrap().rows);
                    assert_eq!(got, expected, "seed {seed}: {src}");
                    expected
                })
                .collect();
            tx.rollback();
            for _ in 0..5 {
                db.session().run(&change(&mut rng), params! {}).unwrap();
            }
            for (src, expected) in READS.iter().zip(before) {
                let got = rows(held.run(src, params! {}).unwrap().rows);
                assert_eq!(got, expected, "held, seed {seed}: {src}");
            }
        }
        owned.close().unwrap();
    }
}

/// Scans long enough to be read through an iterator: holes, sparse labels, records too long to
/// keep, and orders that are not the ids'.
const SCANS: [&str; 6] = [
    "MATCH (n) RETURN n.k, n.j, n.s",
    "MATCH (n:F) RETURN n.k, n.j, n.s, n",
    "MATCH (n:G) RETURN n.k, n.j",
    "MATCH (n) WHERE n.j = 1 RETURN n.k, labels(n)",
    "MATCH (n:F) WITH n ORDER BY n.j, n.k DESC RETURN n.k, n.s",
    "MATCH (a:F)-[r]->(b) RETURN a.k, a.j, r.w, b.k, b.j",
];

#[test]
fn a_long_scan_gives_the_rows_an_open_transaction_gives() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("record-scans").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let mut rng = 7;
    let write = |src: &str| db.session().run(src, params! {}).unwrap();
    for i in 0..600 {
        let labels = match i {
            i if i % 50 == 0 => ":F:G",
            i if i % 5 == 0 => ":F",
            _ => "",
        };
        let long = if i % 45 == 0 {
            "x".repeat(3000)
        } else {
            format!("s{i}")
        };
        write(&format!(
            "CREATE ({labels} {{k: {i}, j: {}, s: '{long}'}})",
            below(&mut rng, 4)
        ));
    }
    for _ in 0..60 {
        let (a, b) = (below(&mut rng, 600), below(&mut rng, 600));
        write(&format!(
            "MATCH (a {{k: {a}}}), (b {{k: {b}}}) CREATE (a)-[:R {{w: {a}}}]->(b)"
        ));
        write(&format!(
            "MATCH (n {{k: {}}}) DETACH DELETE n",
            below(&mut rng, 600)
        ));
    }
    let mut tx = db.begin_write().unwrap();
    for src in SCANS {
        let expected = rows(tx.run(src, params! {}).unwrap().rows);
        assert!(!expected.is_empty(), "{src}");
        assert_eq!(
            rows(db.session().run(src, params! {}).unwrap().rows),
            expected,
            "{src}"
        );
    }
    tx.rollback();
    owned.close().unwrap();
}
