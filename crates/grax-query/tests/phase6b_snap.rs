//! Core-P6B Slice 2, sub-slice 2b gate: the canonical `Diagnostic` snapshot for the unbound-`CREATE`
//! fresh-node warning (Core-P6B-R05). Pins identity/severity/message/span/order by calling
//! `bind_statement` directly -- no execution is needed, since the trigger is a bind-time decision.
//! This crate keeps no shared test-support module across its phase6* files (established per-file
//! convention; see `phase6d_slice1.rs`'s own doc comment), so every helper below is this file's own
//! copy.

use grax_core::{Diagnostic, DiagnosticIdentity, DiagnosticSeverity};
use grax_query::{
    bind_statement, dispatch_parsed_statement, parse_statement, prepare_statement, BindError,
    BoundParsedStatement,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn schema(db: &Database) {
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.intern_reltype("KNOWS").unwrap();
    w.commit().unwrap();
}

fn bind_only(db: &Database, src: &str) -> Result<BoundParsedStatement, BindError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    bind_statement(&parsed, &catalog)
}

fn diagnostic_tuple(
    d: &Diagnostic,
) -> (
    DiagnosticIdentity,
    DiagnosticSeverity,
    &'static str,
    usize,
    usize,
) {
    (
        d.identity(),
        d.severity(),
        d.message(),
        d.span().start,
        d.span().end,
    )
}

mod phase6b_snap {
    use super::*;

    #[test]
    fn unbound_create_diagnostic() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("unbound-create-diagnostic").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        schema(db);

        // Positive: the exact authority statement. One diagnostic, exact identity/severity/message/
        // span (46..64, covering `(b:Person {key:2})`), asserted individually rather than only via
        // `Debug` so a future accidental message/identity string change is caught even if `Debug`'s
        // spelling happens not to change.
        let authority = "MATCH (a:Person {key:1}) CREATE (a)-[:KNOWS]->(b:Person {key:2})";
        let bound = bind_only(db, authority).expect("authority statement must bind");
        assert_eq!(bound.diagnostics.len(), 1);
        let d = &bound.diagnostics[0];
        assert_eq!(d.identity(), DiagnosticIdentity::UnboundCreateNode);
        assert_eq!(d.severity(), DiagnosticSeverity::Warning);
        assert_eq!(
            d.message(),
            DiagnosticIdentity::UnboundCreateNode.public_message()
        );
        assert_eq!((d.span().start, d.span().end), (46, 64));
        assert_eq!(&authority[46..64], "(b:Person {key:2})");

        // Canonical snapshot of the full positive-case diagnostic vector, for drift detection.
        let snapshot_view: Vec<_> = bound.diagnostics.iter().map(diagnostic_tuple).collect();
        insta::assert_debug_snapshot!(snapshot_view);

        // Multiple-occurrence source-order case: two qualifying nodes in one statement produce two
        // diagnostics in ascending span order.
        let bound = bind_only(db, "CREATE (x:Person {key:9})-[:KNOWS]->(y:Person {key:8})")
            .expect("two-qualifying-node statement must bind");
        assert_eq!(bound.diagnostics.len(), 2);
        assert!(bound.diagnostics[0].span().start < bound.diagnostics[1].span().start);

        // Negative 1: already-bound endpoint (a `MATCH`-bound name reused, undecorated, in the
        // `CREATE`) -- Reused, not Fresh, so never a candidate at all.
        let bound = bind_only(
            db,
            "MATCH (a:Person {key:1}) MATCH (b:Person {key:2}) CREATE (a)-[:KNOWS]->(b)",
        )
        .expect("already-bound control must bind");
        assert!(bound.diagnostics.is_empty());

        // Negative 2: anonymous fresh node, decorated -- Fresh, but not named.
        let bound = bind_only(
            db,
            "MATCH (a:Person {key:1}) CREATE (a)-[:KNOWS]->(:Person {key:2})",
        )
        .expect("anonymous fresh control must bind");
        assert!(bound.diagnostics.is_empty());

        // Negative 3: named fresh node, undecorated -- Fresh and named, but `has_shape` is false.
        let bound = bind_only(db, "MATCH (a:Person {key:1}) CREATE (a)-[:KNOWS]->(b)")
            .expect("named undecorated fresh control must bind");
        assert!(bound.diagnostics.is_empty());

        // Negative 4: no qualifying `CREATE` occurrence at all.
        let bound = bind_only(db, "MATCH (a:Person {key:1}) RETURN a")
            .expect("plain MATCH control must bind");
        assert!(bound.diagnostics.is_empty());

        // Positive shape variant (pins that "label and/or property" genuinely means "or"): label
        // with no property still qualifies.
        let bound = bind_only(db, "CREATE (n:Person)").expect("label-only statement must bind");
        assert_eq!(bound.diagnostics.len(), 1);

        // Positive shape variant, the other half of "and/or": property with no label still
        // qualifies.
        let bound =
            bind_only(db, "CREATE (n {key: 1})").expect("property-only statement must bind");
        assert_eq!(bound.diagnostics.len(), 1);

        // Diagnostic count is a bind-time, source-occurrence fact, never a runtime concept:
        // `bind_statement` takes only a `Catalog` (the label/propkey/reltype dictionary), never a
        // graph read product -- it has no way to observe how many rows exist, so its
        // diagnostic count cannot depend on runtime multiplicity by construction. Proven here by
        // binding the identical qualifying statement against two databases with different graph
        // content (this file's own empty `db`, and a second database seeded with real `Person`
        // rows) and observing an identical diagnostic count.
        let seeded_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("unbound-create-diagnostic-seeded").unwrap(),
        );
        let seeded_owned =
            OwnedTemporaryDatabase::create(&seeded_authority, |path| Database::create(path))
                .unwrap();
        let seeded_borrowed = seeded_owned.borrow();
        let seeded_db = seeded_borrowed.handle();
        schema(seeded_db);
        {
            let w = seeded_db.begin_write().unwrap();
            let label = w.intern_label("Person").unwrap();
            let key = w.intern_propkey("key").unwrap();
            let mut props = grax_core::PropMap::new();
            props.insert(key, grax_core::Value::Int(1));
            w.create_node(vec![label], props.clone()).unwrap();
            w.create_node(vec![label], props).unwrap();
            w.commit().unwrap();
        }
        let empty_db_bound =
            bind_only(db, authority).expect("authority must bind against empty db");
        let seeded_db_bound =
            bind_only(seeded_db, authority).expect("authority must bind against seeded db");
        assert_eq!(
            empty_db_bound.diagnostics.len(),
            seeded_db_bound.diagnostics.len(),
            "diagnostic count must not depend on runtime graph content"
        );

        // Cross-type agreement: the same diagnostics reach `PreparedStatement` and
        // `DispatchedStatement::diagnostics()` unchanged.
        let authority_bound = bind_only(db, authority).expect("authority must bind again");
        let parsed = parse_statement(authority).expect("authority must parse");
        let view = db.snapshot_read().unwrap();
        let prepared = prepare_statement(&parsed, &view).expect("authority must prepare");
        assert_eq!(prepared.diagnostics, authority_bound.diagnostics);
        drop(view);

        let dispatched =
            dispatch_parsed_statement(db, parsed.clone()).expect("authority must dispatch");
        assert_eq!(dispatched.diagnostics(), prepared.diagnostics.as_slice());

        drop(dispatched);
        drop(seeded_db_bound);
        drop(seeded_borrowed);
        seeded_owned.close().unwrap();
        drop(borrowed);
        owned.close().unwrap();
    }
}
