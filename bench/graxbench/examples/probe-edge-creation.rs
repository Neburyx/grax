//! Establish, empirically, which query-language forms can create an edge between two ALREADY
//! EXISTING nodes in Grax v1. This decides what a like-for-like "same pattern in both engines" load
//! comparison can even be: if no query-language form can link two existing nodes, then a
//! statement-level edge load has no Grax counterpart and the honest comparison must be drawn at the
//! batch/transaction level instead.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax::params;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use graxbench::{create_db, load_limits, Budget};

fn main() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("graxbench-probe-edge-creation")
            .expect("reserve probe database target"),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, std::convert::Infallible>(create_db(
            &path.to_string_lossy(),
            Budget {
                ceiling_mib: 1024,
                cache_mib: 256,
            },
            load_limits(1_000_000, 256),
        ))
    })
    .expect("create probe database");
    let db = owned.handle();

    // Two existing nodes to link.
    for k in [1u64, 2] {
        db.session()
            .run(&format!("CREATE (:Person {{key: {k}}})"), params! {})
            .expect("seed node");
    }

    let attempts: &[(&str, &str)] = &[
        (
            "comma-separated two-pattern MATCH",
            "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:KNOWS]->(b)",
        ),
        (
            "two MATCH clauses",
            "MATCH (a:Person {key: 1}) MATCH (b:Person {key: 2}) CREATE (a)-[:KNOWS]->(b)",
        ),
        (
            "WITH between two MATCH clauses",
            "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) CREATE (a)-[:KNOWS]->(b)",
        ),
        (
            "single MATCH, CREATE naming an existing key inline",
            "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
        ),
        (
            "connected MATCH of an existing edge then CREATE (control)",
            "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(x:Other {tag: 1})",
        ),
    ];

    for (label, stmt) in attempts {
        let r = db.session().run(stmt, params! {});
        match r {
            Ok(rs) => println!(
                "OK       {label}\n         rows={} :: {stmt}",
                rs.rows.len()
            ),
            Err(e) => println!(
                "REJECTED {label}\n         code={:?} {e}\n         :: {stmt}",
                e.code()
            ),
        }
    }

    // What the graph actually contains afterwards, so an "OK" that created the WRONG thing (a new
    // node instead of a link to the existing one) is visible rather than counted as success.
    for q in [
        "MATCH (n:Person) RETURN count(*) AS n",
        "MATCH (:Person)-[:KNOWS]->(:Person) RETURN count(*) AS n",
        "MATCH (n:Person {key: 2}) RETURN count(*) AS n",
    ] {
        let rs = db.session().run(q, params! {}).expect(q);
        println!("{q} => {:?}", rs.rows);
    }

    // ---------------------------------------------------------------------------------------
    // S0.6 — the form none of the attempts above cover: a CREATE whose BOTH endpoints are
    // already-bound `Reused` variables, reached through one CONNECTED match. Core-P6B R01's scope
    // depends on this already working; no test in the repository covers it.
    // ---------------------------------------------------------------------------------------
    println!("\n=== S0.6: both endpoints already-bound (Reused) ===");

    db.session()
        .run(
            "CREATE (:Hub {key: 10})-[:OLD]->(:Hub {key: 11})",
            params! {},
        )
        .expect("seed connected pair");

    let both_reused: &[(&str, &str)] = &[
        (
            "connected MATCH, both endpoints reused (inline-prop anchors)",
            "MATCH (a:Hub {key: 10})-[:OLD]->(b:Hub {key: 11}) CREATE (a)-[:NEW]->(b)",
        ),
        (
            "connected MATCH, both endpoints reused (bare label anchors)",
            "MATCH (a:Hub)-[:OLD]->(b:Hub) CREATE (a)-[:SECOND]->(b)",
        ),
    ];

    for (label, stmt) in both_reused {
        match db.session().run(stmt, params! {}) {
            Ok(rs) => println!(
                "OK       {label}\n         rows={} :: {stmt}",
                rs.rows.len()
            ),
            Err(e) => println!(
                "REJECTED {label}\n         code={:?} {e}\n         :: {stmt}",
                e.code()
            ),
        }
    }

    // A duplicate-node bug would show as Hub count > 2; a wrong-endpoint bug would show as the new
    // edges not joining the SAME pair the OLD edge joins.
    for q in [
        "MATCH (n:Hub) RETURN count(*) AS n",
        "MATCH (:Hub {key: 10})-[:NEW]->(:Hub {key: 11}) RETURN count(*) AS n",
        "MATCH (:Hub {key: 10})-[:SECOND]->(:Hub {key: 11}) RETURN count(*) AS n",
    ] {
        let rs = db.session().run(q, params! {}).expect(q);
        println!("{q} => {:?}", rs.rows);
    }

    // Durability: R01's gate requires the result to survive reopen, so commit truth is checked
    // across a real close/open cycle rather than only in-process.
    drop(owned);
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, std::convert::Infallible>(graxbench::open_db(
            &path.to_string_lossy(),
            Budget {
                ceiling_mib: 1024,
                cache_mib: 256,
            },
        ))
    })
    .expect("reopen probe database");
    let db = reopened.handle();
    println!("\n=== after reopen ===");
    for q in [
        "MATCH (n:Hub) RETURN count(*) AS n",
        "MATCH (:Hub {key: 10})-[:NEW]->(:Hub {key: 11}) RETURN count(*) AS n",
        "MATCH (:Hub {key: 10})-[:SECOND]->(:Hub {key: 11}) RETURN count(*) AS n",
    ] {
        let rs = db.session().run(q, params! {}).expect(q);
        println!("{q} => {:?}", rs.rows);
    }

    reopened.close().expect("close probe database");
}
