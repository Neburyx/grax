mod phase5_sink {
    //! Phase 5 Slice 06 — canonical charged-`RowBatch` contract proofs.
    //!
    //! **Slice 06a** (`rowbatch_owns_transferred_reservation_charge`) proves the post-construction
    //! accounting invariant: `grax_core::RowBatch::from_reserved_rows` accepts a reservation iff its
    //! owner is `MemoryOwner::OutputChannel` and its byte count exactly equals
    //! `RowBatch::accounted_bytes_for(&rows)`; a live batch retains that one charge across a move,
    //! releases it exactly once on drop or `into_rows`, and rejects wrong-owner/undercharge/overcharge
    //! reservations without leaking or straying counters.
    //!
    //! **Slice 06b.3** adds the reserve-before-hydrate proofs over the real
    //! `grax_traverse::{preflight_rows_extra_bytes_product, hydrate_reserved_rows_product}` primitives and the
    //! `MaterializeResults::into_batch` fused loop against a persisted topology:
    //! - `hydration_reserves_before_first_clone_or_allocation`: drives a real
    //!   `MaterializeResults::into_batch` over a **single-row** fixture whose output mixes an entity
    //!   ref and a deliberately large `Value::Str` cell. `into_batch` now grows one `OutputChannel`
    //!   reservation incrementally, cell by cell, in the same fused pull loop that collects the rows,
    //!   and calls `record_row` **after** that cell loop. With the governor capped so the row's fixed
    //!   slot cost plus the entity cell fit but the large `Value` cell's own bytes do not, `into_batch`
    //!   fails via `TraverseError::Resource` at the large cell's `try_grow` — *before* `record_row` — so
    //!   the decisive, fix-only-observable witness is `profile.rows_for(op_id) == 0` (the pre-fix
    //!   two-pass collect recorded the surviving row *before* reserving, so it would read `1`). A
    //!   governor sized above the true total then succeeds and charges exactly
    //!   `accounted_bytes_for(batch.rows())`.
    //! - `hydration_failure_releases_full_reservation`: constructs a deliberately wrong `OutputChannel`
    //!   `Reservation` directly (`governor.try_reserve(OutputChannel, true_total ± 1)`, `true_total`
    //!   computed via the retained `preflight_rows_extra_bytes_product` utility) and hands it to
    //!   `hydrate_reserved_rows_product`, tripping `from_reserved_rows`'s undercharge/overcharge panic; the full
    //!   `OutputChannel` charge is released during unwind (counters return to baseline; no `RowBatch` is
    //!   ever observable).
    //!
    //! 06b.3 does not wire the primitive into `execute.rs` (that is Slice 06c) and does
    //! not exercise any public execution sink. The tests never use `ResultCell::group_eq`/`total_cmp`
    //! as a hydration-payload oracle (entity comparison there is deliberately identity-only and ignores
    //! labels/properties); every nested payload is instead checked by exhaustive structural pattern
    //! matching written in this file.
    //!
    //! **Slice 06c.3** adds `execute_into_sink_is_synchronous_and_borrowed`, the first test to drive the
    //! now-`pub` `grax_query::execute_into_sink` end to end over a real persisted `Database` (inputs
    //! built through the public `prepare_statement`/`PreparedStatement`, as in `phase4_exec.rs`). It
    //! proves two seam properties with mechanical, non-doc evidence: (1) **synchronous, same-thread
    //! delivery** — a test `ExecSink` records the thread `accept_rows` runs on plus a called-flag, both
    //! asserted the instant the call returns, so any spawn/hand-off to another thread would fail the
    //! assertion; and (2) **borrow-free output** — the delivered `RowBatch` is captured out of the sink
    //! and then read (its hydrated `:Person` nodes and its retained `OutputChannel` charge) only *after*
    //! the read transaction/topology/catalog/prepared-plan it was produced from have all been dropped at
    //! the end of an inner scope, which both compiles (the batch keeps no borrow of them) and yields the
    //! right hydrated data (hydration copied every entity into the owned batch). The
    //! `RowBatch: Send + 'static` type-level fact is already proven above (the two
    //! `assert_send_static::<RowBatch>()` blocks) and is deliberately not repeated here — the scope-drop
    //! test is the seam-specific evidence those type assertions cannot give.

    use std::collections::{BTreeMap, HashMap};
    use std::mem::size_of;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use grax_core::{
        CancellationToken, DatabaseId, EdgeId, EdgeSnapshot, ErrorCode, LabelId, MemoryGovernor,
        MemoryOwner, NodeId, NodeSnapshot, PathSnapshot, PropKeyId, PropMap, RelTypeId,
        Reservation, ResultCell, RowBatch, Value,
    };
    use grax_query::{
        execute_chunked_into_sink, execute_into_sink, parse_statement, prepare_statement,
        ChunkSink, ExecError, ExecSink,
    };
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::StoreProductTopology;
    use grax_traverse::{
        hydrate_reserved_rows_product, preflight_rows_extra_bytes_product, Caps, CollectProfile,
        EvalCell, ExecCtx, Frame, MaterializeResults, NoProfile, NodesByIds, OpId, Project,
        TraverseError,
    };
    use std::num::NonZeroUsize;

    // ------------------------------------------------------------------------------------------
    // Fixtures
    // ------------------------------------------------------------------------------------------

    /// Nonempty, recursive owned rows covering every component `accounted_bytes_for` must count:
    /// a bare string, a labeled/propertied node, a propertied edge, a multi-step path, a nested
    /// `Value::List`-in-`ResultCell::Value`, and a `ResultCell::Map` with string keys.
    fn sample_rows() -> Vec<Vec<ResultCell>> {
        let str_cell = ResultCell::Value(Value::Str("hello".to_string()));

        let node = ResultCell::Node(NodeSnapshot {
            db: DatabaseId(7),
            id: NodeId(100),
            labels: vec![LabelId(1), LabelId(2)],
            props: PropMap::from([
                (PropKeyId(1), Value::Int(42)),
                (PropKeyId(2), Value::Str("bob".to_string())),
            ]),
        });

        let edge = ResultCell::Edge(EdgeSnapshot {
            db: DatabaseId(7),
            id: EdgeId(200),
            ty: RelTypeId(3),
            src: NodeId(100),
            dst: NodeId(101),
            props: PropMap::from([(PropKeyId(3), Value::Bytes(vec![1, 2, 3, 4]))]),
        });

        let path = ResultCell::Path(PathSnapshot {
            db: DatabaseId(7),
            nodes: vec![NodeId(100), NodeId(101), NodeId(102)],
            edges: vec![EdgeId(200), EdgeId(201)],
        });

        let list = ResultCell::List(vec![
            ResultCell::Value(Value::Int(1)),
            ResultCell::Value(Value::List(vec![
                Value::Int(2),
                Value::Str("x".to_string()),
            ])),
        ]);

        let map = ResultCell::Map(BTreeMap::from([
            ("key1".to_string(), ResultCell::Value(Value::Bool(true))),
            (
                "key2".to_string(),
                ResultCell::Value(Value::Str("yz".to_string())),
            ),
        ]));

        vec![vec![str_cell, node], vec![edge, path, list, map]]
    }

    // ------------------------------------------------------------------------------------------
    // Independently derived expected accounted-byte model (written from scratch in this test file;
    // production's per-variant helpers in `grax-core` are private and are not called here).
    // ------------------------------------------------------------------------------------------

    fn expected_value_extra_bytes(value: &Value) -> usize {
        match value {
            Value::Null | Value::Bool(_) | Value::Int(_) | Value::Float(_) => 0,
            Value::Str(s) => s.len(),
            Value::Bytes(b) => b.len(),
            Value::List(items) => {
                items.len() * size_of::<Value>()
                    + items.iter().map(expected_value_extra_bytes).sum::<usize>()
            }
            Value::Map(map) => map
                .iter()
                .map(|(k, v)| {
                    size_of::<String>()
                        + k.len()
                        + size_of::<Value>()
                        + expected_value_extra_bytes(v)
                })
                .sum(),
        }
    }

    fn expected_prop_map_extra_bytes(props: &PropMap) -> usize {
        props
            .values()
            .map(|v| size_of::<PropKeyId>() + size_of::<Value>() + expected_value_extra_bytes(v))
            .sum()
    }

    fn expected_cell_extra_bytes(cell: &ResultCell) -> usize {
        match cell {
            ResultCell::Value(v) => expected_value_extra_bytes(v),
            ResultCell::Node(n) => {
                n.labels.len() * size_of::<LabelId>() + expected_prop_map_extra_bytes(&n.props)
            }
            ResultCell::Edge(e) => expected_prop_map_extra_bytes(&e.props),
            ResultCell::Path(p) => {
                p.nodes.len() * size_of::<NodeId>() + p.edges.len() * size_of::<EdgeId>()
            }
            ResultCell::List(items) => {
                items.len() * size_of::<ResultCell>()
                    + items.iter().map(expected_cell_extra_bytes).sum::<usize>()
            }
            ResultCell::Map(map) => map
                .iter()
                .map(|(k, v)| {
                    size_of::<String>()
                        + k.len()
                        + size_of::<ResultCell>()
                        + expected_cell_extra_bytes(v)
                })
                .sum(),
        }
    }

    fn expected_bytes(rows: &[Vec<ResultCell>]) -> usize {
        let mut total = std::mem::size_of_val(rows);
        for row in rows {
            total += row.len() * size_of::<ResultCell>();
            total += row.iter().map(expected_cell_extra_bytes).sum::<usize>();
        }
        total
    }

    // ------------------------------------------------------------------------------------------
    // Structural payload equality — deliberately hand-written pattern matching, never
    // `group_eq`/`total_cmp` (which intentionally ignore hydrated node/edge payload fields).
    // ------------------------------------------------------------------------------------------

    fn values_equal(a: &Value, b: &Value) -> bool {
        match (a, b) {
            (Value::Null, Value::Null) => true,
            (Value::Bool(x), Value::Bool(y)) => x == y,
            (Value::Int(x), Value::Int(y)) => x == y,
            (Value::Float(x), Value::Float(y)) => x.to_bits() == y.to_bits(),
            (Value::Str(x), Value::Str(y)) => x == y,
            (Value::Bytes(x), Value::Bytes(y)) => x == y,
            (Value::List(x), Value::List(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|(a, b)| values_equal(a, b))
            }
            (Value::Map(x), Value::Map(y)) => {
                x.len() == y.len()
                    && x.iter()
                        .zip(y.iter())
                        .all(|((ka, va), (kb, vb))| ka == kb && values_equal(va, vb))
            }
            _ => false,
        }
    }

    fn prop_maps_equal(a: &PropMap, b: &PropMap) -> bool {
        a.len() == b.len()
            && a.iter()
                .zip(b.iter())
                .all(|((ka, va), (kb, vb))| ka == kb && values_equal(va, vb))
    }

    fn nodes_equal(a: &NodeSnapshot, b: &NodeSnapshot) -> bool {
        a.db == b.db && a.id == b.id && a.labels == b.labels && prop_maps_equal(&a.props, &b.props)
    }

    fn edges_equal(a: &EdgeSnapshot, b: &EdgeSnapshot) -> bool {
        a.db == b.db
            && a.id == b.id
            && a.ty == b.ty
            && a.src == b.src
            && a.dst == b.dst
            && prop_maps_equal(&a.props, &b.props)
    }

    fn paths_equal(a: &PathSnapshot, b: &PathSnapshot) -> bool {
        a.db == b.db && a.nodes == b.nodes && a.edges == b.edges
    }

    fn cells_equal(a: &ResultCell, b: &ResultCell) -> bool {
        match (a, b) {
            (ResultCell::Value(x), ResultCell::Value(y)) => values_equal(x, y),
            (ResultCell::Node(x), ResultCell::Node(y)) => nodes_equal(x, y),
            (ResultCell::Edge(x), ResultCell::Edge(y)) => edges_equal(x, y),
            (ResultCell::Path(x), ResultCell::Path(y)) => paths_equal(x, y),
            (ResultCell::List(x), ResultCell::List(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|(a, b)| cells_equal(a, b))
            }
            (ResultCell::Map(x), ResultCell::Map(y)) => {
                x.len() == y.len()
                    && x.iter()
                        .zip(y.iter())
                        .all(|((ka, va), (kb, vb))| ka == kb && cells_equal(va, vb))
            }
            _ => false,
        }
    }

    fn rows_equal(a: &[Vec<ResultCell>], b: &[Vec<ResultCell>]) -> bool {
        a.len() == b.len()
            && a.iter().zip(b.iter()).all(|(ra, rb)| {
                ra.len() == rb.len() && ra.iter().zip(rb.iter()).all(|(x, y)| cells_equal(x, y))
            })
    }

    // ------------------------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------------------------

    /// Moves `batch` across an ordinary function-call boundary and back, unmodified.
    fn move_through_boundary(batch: RowBatch) -> RowBatch {
        fn identity(b: RowBatch) -> RowBatch {
            b
        }
        identity(batch)
    }

    fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
        if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            String::new()
        }
    }

    /// Compile-time positive proof that `RowBatch` is `Send + 'static`.
    const _: fn() = || {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<RowBatch>();
    };

    /// Compile-time proof that the `RowBatch` produced by Slice 06b.3's reserve-before-hydrate path
    /// (`grax_traverse::hydrate_reserved_rows_product` / `MaterializeResults::into_batch`) is that same
    /// `Send + 'static`, borrow-free carrier — it retains no `ReadTxn`/snapshot/topology borrow, so it
    /// can cross the P5 execution channel. (`RowBatch` deriving no `Clone` is proven by the
    /// `compile_fail` doctest in `grax_core`.)
    const _: fn() = || {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<RowBatch>();
    };

    // ------------------------------------------------------------------------------------------
    // The canonical test
    // ------------------------------------------------------------------------------------------

    #[test]
    fn rowbatch_owns_transferred_reservation_charge() {
        let governor = MemoryGovernor::new(1_000_000);
        assert_eq!(governor.in_use(), 0);

        // -- 1: fixture setup + accounted_bytes_for against an independently derived exact value --
        let rows = sample_rows();
        let rows_reference = rows.clone();
        let expected = expected_bytes(&rows);
        assert_ne!(expected, 0, "fixture must be non-vacuous");
        let accounted = RowBatch::accounted_bytes_for(&rows);
        assert_eq!(accounted, expected);

        // -- 2: reserve exactly that amount under OutputChannel, construct, pin exact counters --
        let reservation = governor
            .try_reserve(MemoryOwner::OutputChannel, accounted)
            .unwrap();
        let batch = RowBatch::from_reserved_rows(rows, reservation);
        assert_eq!(governor.in_use(), accounted);
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), accounted);
        assert_eq!(batch.reserved_bytes(), accounted);

        // -- 3: move across an ordinary function boundary; the charge is neither cloned nor released --
        let batch = move_through_boundary(batch);
        assert_eq!(governor.in_use(), accounted);
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), accounted);
        assert_eq!(batch.reserved_bytes(), accounted);
        // Every nested payload, verified by exhaustive structural pattern matching (not group_eq).
        assert!(rows_equal(batch.rows(), &rows_reference));

        // -- 4: while alive, a deterministic reservation exceeding the ceiling is rejected unchanged --
        let before_total = governor.in_use();
        let before_output = governor.in_use_by(MemoryOwner::OutputChannel);
        let over_amount = governor.cap() - governor.in_use() + 1;
        assert!(governor
            .try_reserve(MemoryOwner::OutputChannel, over_amount)
            .is_err());
        assert_eq!(governor.in_use(), before_total);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            before_output
        );

        // -- 5: drop the batch; both counters return exactly to baseline --
        drop(batch);
        assert_eq!(governor.in_use(), 0);
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);

        // -- 6: construct a second batch, call into_rows, prove single release + valid returned rows --
        let rows2 = sample_rows();
        let rows2_reference = rows2.clone();
        let accounted2 = RowBatch::accounted_bytes_for(&rows2);
        let reservation2 = governor
            .try_reserve(MemoryOwner::OutputChannel, accounted2)
            .unwrap();
        let batch2 = RowBatch::from_reserved_rows(rows2, reservation2);
        assert_eq!(governor.in_use(), accounted2);
        let host_rows = batch2.into_rows();
        assert_eq!(governor.in_use(), 0, "into_rows must release exactly once");
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);
        assert!(rows_equal(&host_rows, &rows2_reference));

        // -- 7: catch_unwind rejection controls. Counter restoration proves reservation cleanup;
        // ResultCell exposes no drop sentinel, so ordinary ownership (not observation) accounts for
        // row cleanup here — this test does not claim to observe row destruction during unwind.

        // (a) exact byte count, but under the wrong owner (MemoryOwner::Query).
        let rows_wrong_owner = sample_rows();
        let accounted_wrong_owner = RowBatch::accounted_bytes_for(&rows_wrong_owner);
        let reservation_wrong_owner = governor
            .try_reserve(MemoryOwner::Query, accounted_wrong_owner)
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| {
            RowBatch::from_reserved_rows(rows_wrong_owner, reservation_wrong_owner)
        }));
        let err = match result {
            Ok(_) => panic!("wrong owner must panic before constructing a batch"),
            Err(e) => e,
        };
        assert!(panic_message(err).contains("wrong reservation owner"));
        assert_eq!(governor.in_use(), 0);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);

        // (b) an OutputChannel reservation exactly one byte smaller than required (undercharge).
        let rows_undercharge = sample_rows();
        let accounted_undercharge = RowBatch::accounted_bytes_for(&rows_undercharge);
        assert!(accounted_undercharge > 0);
        let reservation_undercharge = governor
            .try_reserve(MemoryOwner::OutputChannel, accounted_undercharge - 1)
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| {
            RowBatch::from_reserved_rows(rows_undercharge, reservation_undercharge)
        }));
        let err = match result {
            Ok(_) => panic!("undercharge must panic before constructing a batch"),
            Err(e) => e,
        };
        assert!(panic_message(err).contains("undercharges"));
        assert_eq!(governor.in_use(), 0);
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);

        // (c) an OutputChannel reservation exactly one byte larger than required (overcharge).
        let rows_overcharge = sample_rows();
        let accounted_overcharge = RowBatch::accounted_bytes_for(&rows_overcharge);
        let reservation_overcharge = governor
            .try_reserve(MemoryOwner::OutputChannel, accounted_overcharge + 1)
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| {
            RowBatch::from_reserved_rows(rows_overcharge, reservation_overcharge)
        }));
        let err = match result {
            Ok(_) => panic!("overcharge must panic before constructing a batch"),
            Err(e) => e,
        };
        assert!(panic_message(err).contains("overcharges"));
        assert_eq!(governor.in_use(), 0);
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);

        // -- 8: accounted_bytes_for is sensitive to every recursive component, one at a time --

        // string payload length
        let short_str = vec![vec![ResultCell::Value(Value::Str("ab".to_string()))]];
        let long_str = vec![vec![ResultCell::Value(Value::Str("abc".to_string()))]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&long_str) - RowBatch::accounted_bytes_for(&short_str),
            1
        );

        // bytes payload length
        let short_bytes = vec![vec![ResultCell::Value(Value::Bytes(vec![1, 2]))]];
        let long_bytes = vec![vec![ResultCell::Value(Value::Bytes(vec![1, 2, 3, 4]))]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&long_bytes)
                - RowBatch::accounted_bytes_for(&short_bytes),
            2
        );

        // nested Value::List element slot + payload
        let short_vlist = vec![vec![ResultCell::Value(Value::List(vec![Value::Int(1)]))]];
        let long_vlist = vec![vec![ResultCell::Value(Value::List(vec![
            Value::Int(1),
            Value::Str("z".to_string()),
        ]))]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&long_vlist)
                - RowBatch::accounted_bytes_for(&short_vlist),
            size_of::<Value>() + 1
        );

        // nested Value::Map key bytes + element slot + payload
        let short_vmap = vec![vec![ResultCell::Value(Value::Map(BTreeMap::from([(
            "a".to_string(),
            Value::Int(1),
        )])))]];
        let long_vmap = vec![vec![ResultCell::Value(Value::Map(BTreeMap::from([
            ("a".to_string(), Value::Int(1)),
            ("bb".to_string(), Value::Int(2)),
        ])))]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&long_vmap) - RowBatch::accounted_bytes_for(&short_vmap),
            size_of::<String>() + "bb".len() + size_of::<Value>()
        );

        // nested ResultCell::List element slot + payload
        let short_rlist = vec![vec![ResultCell::List(vec![ResultCell::Value(Value::Int(
            1,
        ))])]];
        let long_rlist = vec![vec![ResultCell::List(vec![
            ResultCell::Value(Value::Int(1)),
            ResultCell::Value(Value::Int(2)),
        ])]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&long_rlist)
                - RowBatch::accounted_bytes_for(&short_rlist),
            size_of::<ResultCell>()
        );

        // nested ResultCell::Map key bytes + element slot + payload
        let short_rmap = vec![vec![ResultCell::Map(BTreeMap::from([(
            "a".to_string(),
            ResultCell::Value(Value::Int(1)),
        )]))]];
        let long_rmap = vec![vec![ResultCell::Map(BTreeMap::from([
            ("a".to_string(), ResultCell::Value(Value::Int(1))),
            ("cc".to_string(), ResultCell::Value(Value::Int(2))),
        ]))]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&long_rmap) - RowBatch::accounted_bytes_for(&short_rmap),
            size_of::<String>() + "cc".len() + size_of::<ResultCell>()
        );

        // node label slots
        let node_one_label = vec![vec![ResultCell::Node(NodeSnapshot {
            db: DatabaseId(1),
            id: NodeId(1),
            labels: vec![LabelId(1)],
            props: PropMap::new(),
        })]];
        let node_two_labels = vec![vec![ResultCell::Node(NodeSnapshot {
            db: DatabaseId(1),
            id: NodeId(1),
            labels: vec![LabelId(1), LabelId(2)],
            props: PropMap::new(),
        })]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&node_two_labels)
                - RowBatch::accounted_bytes_for(&node_one_label),
            size_of::<LabelId>()
        );

        // node property key/value slots
        let node_no_props = vec![vec![ResultCell::Node(NodeSnapshot {
            db: DatabaseId(1),
            id: NodeId(1),
            labels: vec![],
            props: PropMap::new(),
        })]];
        let node_one_prop = vec![vec![ResultCell::Node(NodeSnapshot {
            db: DatabaseId(1),
            id: NodeId(1),
            labels: vec![],
            props: PropMap::from([(PropKeyId(1), Value::Int(5))]),
        })]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&node_one_prop)
                - RowBatch::accounted_bytes_for(&node_no_props),
            size_of::<PropKeyId>() + size_of::<Value>()
        );

        // edge property key/value slots
        let edge_no_props = vec![vec![ResultCell::Edge(EdgeSnapshot {
            db: DatabaseId(1),
            id: EdgeId(1),
            ty: RelTypeId(1),
            src: NodeId(1),
            dst: NodeId(2),
            props: PropMap::new(),
        })]];
        let edge_one_prop = vec![vec![ResultCell::Edge(EdgeSnapshot {
            db: DatabaseId(1),
            id: EdgeId(1),
            ty: RelTypeId(1),
            src: NodeId(1),
            dst: NodeId(2),
            props: PropMap::from([(PropKeyId(1), Value::Bytes(vec![9, 9]))]),
        })]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&edge_one_prop)
                - RowBatch::accounted_bytes_for(&edge_no_props),
            size_of::<PropKeyId>() + size_of::<Value>() + 2
        );

        // path node/edge id slots
        let path_short = vec![vec![ResultCell::Path(PathSnapshot {
            db: DatabaseId(1),
            nodes: vec![NodeId(1)],
            edges: vec![],
        })]];
        let path_long = vec![vec![ResultCell::Path(PathSnapshot {
            db: DatabaseId(1),
            nodes: vec![NodeId(1), NodeId(2)],
            edges: vec![EdgeId(1)],
        })]];
        assert_eq!(
            RowBatch::accounted_bytes_for(&path_long) - RowBatch::accounted_bytes_for(&path_short),
            size_of::<NodeId>() + size_of::<EdgeId>()
        );
    }

    // ------------------------------------------------------------------------------------------
    // Slice 06b.3 — reserve-before-hydrate canonical tests (over the real grax-traverse primitives
    // against a persisted topology).
    // ------------------------------------------------------------------------------------------

    /// One mixed row of unhydrated `EvalCell`s against a real persisted snapshot: a labeled/propertied node
    /// ref and an edge ref (so hydration performs real storage fetches that record profiling work), plus
    /// scalar `Value::Str`/`Value::List` cells (so the same hydration pass also covers the value-clone
    /// case). `n`/`e` must be live ids in the fixture snapshot.
    fn mixed_eval_rows(n: NodeId, e: EdgeId) -> Vec<Vec<EvalCell>> {
        vec![vec![
            EvalCell::NodeRef(n),
            EvalCell::EdgeRef(e),
            EvalCell::Value(Value::Str("hello".to_string())),
            EvalCell::Value(Value::List(vec![
                Value::Int(1),
                Value::Str("z".to_string()),
            ])),
        ]]
    }

    /// Populate `db` with one labeled/propertied node `n` and an edge `e` from it.
    fn node_edge_fixture(db: &Database) -> (NodeId, EdgeId) {
        let mut node_props = PropMap::new();
        node_props.insert(PropKeyId(1), Value::Int(7));
        node_props.insert(PropKeyId(2), Value::Str("payload".to_string()));
        let n = db
            .create_node(vec![LabelId(1), LabelId(2)], node_props)
            .unwrap();
        let m = db.create_node(vec![], PropMap::new()).unwrap();
        let mut edge_props = PropMap::new();
        edge_props.insert(PropKeyId(3), Value::Bytes(vec![1, 2, 3, 4]));
        let e = db.create_edge(n, m, RelTypeId(0), edge_props).unwrap();
        (n, e)
    }

    /// The decisive reserve-before-hydrate ordering proof, driving the real
    /// `MaterializeResults::into_batch` fused loop over a **single-row** fixture whose output mixes an
    /// entity ref (slot 0, a `NodeRef`) and a deliberately large `Value::Str` cell (slot 1, whose bytes
    /// dominate the row).
    ///
    /// The witness that distinguishes the fix from the bug is `profile.rows_for(op_id)`, **not** a
    /// work-count: the old two-pass `collect_unhydrated_rows` cloned each surviving row and called
    /// `record_row` *before* any reservation existed, so a capped run would still read `rows_for == 1`
    /// (and, like the fix, would also fail the call, since the old `into_batch` bulk-reserved a total
    /// that likewise exceeds the cap — so "the call fails" and "work-count stayed 0" are TRUE of the
    /// buggy code too and prove nothing). The fixed fused loop instead grows one `OutputChannel`
    /// reservation cell by cell and calls `record_row` **after** the cell loop, so when the large
    /// `Value` cell's own `try_grow` fails — with the governor capped so the row's fixed slot cost plus
    /// the entity cell fit but the large cell's bytes do not — the `?` bails before `record_row` and
    /// `rows_for(op_id) == 0`. That zero is only reachable if the large cell's clone was gated behind a
    /// reservation attempt for *its own* bytes, mid-loop, rather than the batch's precomputed total.
    ///
    /// Then the positive path (a governor sized above the true total) proves exact accounting:
    /// `into_batch` succeeds, charges exactly `accounted_bytes_for(batch.rows())`, and records the one
    /// row plus its one entity fetch.
    #[test]
    fn hydration_reserves_before_first_clone_or_allocation() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("reserve-before-hydrate").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let (n, _e) = node_edge_fixture(db);
        let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
        let db_id = db.database_id();
        let mat_op = OpId(2);

        // A large string whose accounted bytes (== its byte length) clearly dominate the row.
        let big = "x".repeat(100_000);

        // Size the row the way the fused loop will: fixed slots + the node's entity extra + the string.
        let eval_rows = vec![vec![
            EvalCell::NodeRef(n),
            EvalCell::Value(Value::Str(big.clone())),
        ]];
        let full_total =
            preflight_rows_extra_bytes_product(&eval_rows, topo.read(), db_id).unwrap();
        let large_extra = big.len(); // a `Value::Str`'s accounted extra is exactly its byte length
        let before_large = full_total - large_extra; // the fixed slot cost + the node entity extra

        // Build one row: NodesByIds binds the node into slot 0; Project writes the big string into slot 1.
        let build_mat = || {
            let src = NodesByIds::new(OpId(0), vec![n], 0);
            let big_for_closure = big.clone();
            let project: Project<'_, CollectProfile> = Project::new(
                OpId(1),
                Box::new(src),
                vec![(
                    1,
                    Box::new(move |_f: &Frame| {
                        Ok(EvalCell::Value(Value::Str(big_for_closure.clone())))
                    }),
                )],
            );
            let frame = Frame::new(2, 8);
            MaterializeResults::from_product(
                mat_op,
                Box::new(project),
                topo.read(),
                db_id,
                vec![0, 1],
                frame,
            )
        };

        // -- (1) capped so the fixed + entity cost fits but the large cell's own bytes do NOT --
        let cap = before_large + large_extra / 2;
        assert!(
            cap >= before_large && cap < full_total,
            "cap must gate the large cell only"
        );
        let capped = MemoryGovernor::new(cap);
        let capped_profile = CollectProfile::new(3);
        let capped_ctx = ExecCtx::new(&capped_profile, &capped, Caps::default());

        let capped_result = build_mat().into_batch(&capped_ctx);
        match capped_result {
            Err(TraverseError::Resource(_)) => {}
            Err(other) => {
                panic!("expected a Resource error from the capped governor, got {other:?}")
            }
            Ok(_) => panic!("a capped governor must fail, not return a batch"),
        }
        // DECISIVE, fix-only witness: the fused loop bails on the large cell's `try_grow` *before*
        // reaching `record_row`, so the terminal op recorded no row. The buggy two-pass collect would
        // have recorded the surviving row (rows_for == 1) before ever attempting a reservation.
        assert_eq!(
        capped_profile.rows_for(mat_op),
        0,
        "record_row must not run: the large cell's reservation failed before the row was recorded"
    );
        // Supporting witness: hydration (entity fetch) never ran either, since collection bailed first.
        assert_eq!(
            capped_profile.work_for(mat_op),
            0,
            "no entity fetch runs when collection fails mid-loop"
        );
        assert_eq!(
            capped.in_use_by(MemoryOwner::OutputChannel),
            0,
            "the incrementally grown reservation is released in full on the failed grow (RAII)"
        );
        assert_eq!(capped.in_use(), 0);

        // -- (2) sized above the true total: reserve incrementally, hydrate, charge exactly --
        let generous = MemoryGovernor::new(full_total + 1_000_000);
        let generous_profile = CollectProfile::new(3);
        let generous_ctx = ExecCtx::new(&generous_profile, &generous, Caps::default());

        let batch = build_mat()
            .into_batch(&generous_ctx)
            .expect("reservation fits, hydration succeeds");
        assert_eq!(
            generous_profile.rows_for(mat_op),
            1,
            "the one surviving row is recorded"
        );
        assert_eq!(
            generous_profile.work_for(mat_op),
            1,
            "exactly one entity fetch (the node) hydrated after the reservation succeeded"
        );
        assert_eq!(
            generous.in_use_by(MemoryOwner::OutputChannel),
            full_total,
            "OutputChannel holds exactly the accounted total"
        );
        assert_eq!(batch.reserved_bytes(), full_total);
        // The retained charge equals the hydrated rows' own accounted bytes (preflight == accounted).
        assert_eq!(
            batch.reserved_bytes(),
            RowBatch::accounted_bytes_for(batch.rows())
        );
        drop(batch);
        assert_eq!(
            generous.in_use(),
            0,
            "drop releases the OutputChannel charge"
        );

        drop(topo);
        drop(borrowed);
        owned.close().unwrap();
    }

    /// Handing `hydrate_reserved_rows_product` a deliberately wrong `Reservation` — built directly via
    /// `governor.try_reserve(OutputChannel, true_total ± 1)` (mirroring how Slice 06a's canonical test
    /// constructs deliberately-wrong reservations) — trips `RowBatch::from_reserved_rows`'s
    /// undercharge/overcharge panic. This is the honest, reachable way to trigger the internal
    /// accounting mismatch: hydrating an already-preflighted snapshot cannot otherwise fail. `true_total`
    /// is computed through the retained `preflight_rows_extra_bytes_product` utility (keeping it exercised). On
    /// unwind the full `OutputChannel` reservation is released back to baseline (RAII drop of the
    /// stack-owned reservation, moved into the closure), and no `RowBatch` is ever observable.
    #[test]
    fn hydration_failure_releases_full_reservation() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("hydration-failure").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let (n, e) = node_edge_fixture(db);
        let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
        let db_id = db.database_id();
        let rows = mixed_eval_rows(n, e);
        let op_id = OpId(0);

        let true_total = preflight_rows_extra_bytes_product(&rows, topo.read(), db_id).unwrap();
        assert!(true_total > 1, "need room for a -1 undercharge variant");

        // -- undercharge: reservation = true_total - 1 --
        {
            let profile = CollectProfile::new(1);
            let governor = MemoryGovernor::new(1_000_000);
            let ctx = ExecCtx::new(&profile, &governor, Caps::default());

            let wrong = governor
                .try_reserve(MemoryOwner::OutputChannel, true_total - 1)
                .unwrap();
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                true_total - 1
            );

            let rows_uc = rows.clone();
            let result = catch_unwind(AssertUnwindSafe(|| {
                hydrate_reserved_rows_product(rows_uc, wrong, topo.read(), db_id, op_id, &ctx)
            }));
            let err = match result {
                Ok(_) => {
                    panic!("undercharge must panic before constructing a batch, never return Ok")
                }
                Err(e) => e,
            };
            assert!(panic_message(err).contains(
                "RowBatch::from_reserved_rows: reservation undercharges accounted_bytes_for(&rows)"
            ));
            assert_eq!(
                governor.in_use(),
                0,
                "the full reservation is released on unwind"
            );
            assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);
        }

        // -- overcharge: reservation = true_total + 1 --
        {
            let profile = CollectProfile::new(1);
            let governor = MemoryGovernor::new(1_000_000);
            let ctx = ExecCtx::new(&profile, &governor, Caps::default());

            let wrong = governor
                .try_reserve(MemoryOwner::OutputChannel, true_total + 1)
                .unwrap();
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                true_total + 1
            );

            let rows_oc = rows.clone();
            let result = catch_unwind(AssertUnwindSafe(|| {
                hydrate_reserved_rows_product(rows_oc, wrong, topo.read(), db_id, op_id, &ctx)
            }));
            let err = match result {
                Ok(_) => {
                    panic!("overcharge must panic before constructing a batch, never return Ok")
                }
                Err(e) => e,
            };
            assert!(panic_message(err).contains(
                "RowBatch::from_reserved_rows: reservation overcharges accounted_bytes_for(&rows)"
            ));
            assert_eq!(
                governor.in_use(),
                0,
                "the full reservation is released on unwind"
            );
            assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);
        }

        drop(topo);
        drop(borrowed);
        owned.close().unwrap();
    }

    // ------------------------------------------------------------------------------------------
    // Slice 06c.3 — the public `execute_into_sink` seam: synchronous, same-thread delivery of an
    // owned, borrow-free `RowBatch`.
    // ------------------------------------------------------------------------------------------

    /// An [`ExecSink`] that, on delivery, records whether `accept_rows` ran and the id of the thread it
    /// ran on, then stashes the delivered columns + owned [`RowBatch`] so they can be inspected *after*
    /// every borrowed execution input has been dropped.
    #[derive(Default)]
    struct ThreadRecordingSink {
        called: bool,
        thread_id: Option<std::thread::ThreadId>,
        delivered: Option<(Vec<String>, RowBatch)>,
    }

    impl ExecSink for ThreadRecordingSink {
        fn accept_rows(&mut self, columns: Vec<String>, batch: RowBatch) {
            self.called = true;
            self.thread_id = Some(std::thread::current().id());
            self.delivered = Some((columns, batch));
        }
    }

    /// Populate `db` with an interned `:Person` label + `name` propkey and two `:Person` nodes ("Ada",
    /// "Bo"), returning the interned ids the delivered batch's hydrated nodes must carry.
    fn person_fixture(db: &Database) -> (LabelId, PropKeyId) {
        let (person, name) = {
            let w = db.begin_write().unwrap();
            let person = w.intern_label("Person").unwrap();
            let name = w.intern_propkey("name").unwrap();
            w.commit().unwrap();
            (person, name)
        };
        {
            let w = db.begin_write().unwrap();
            w.create_node(
                vec![person],
                PropMap::from([(name, Value::Str("Ada".to_string()))]),
            )
            .unwrap();
            w.create_node(
                vec![person],
                PropMap::from([(name, Value::Str("Bo".to_string()))]),
            )
            .unwrap();
            w.commit().unwrap();
        }
        (person, name)
    }

    /// Slice 06c's fourth canonical test: the public [`execute_into_sink`] seam delivers its sole
    /// [`RowBatch`] **synchronously, on the caller's own thread**, and that batch is an **owned,
    /// borrow-free** carrier that outlives every short-lived borrowed input the call was handed.
    ///
    /// This is provable at all only because Slice 06c made `execute_into_sink` `pub` and [`ExecSink`] a
    /// `pub` trait over publicly-constructible inputs: the `&PhysicalParsedStatement`/scopes are built
    /// through the public `prepare_statement`/`PreparedStatement` over one real persisted
    /// [`grax_storage::SnapshotRead`],
    /// exactly as `phase4_exec.rs`'s fixtures do.
    ///
    /// The `RowBatch: Send + 'static` *type-level* fact is already proven twice above (the two
    /// `assert_send_static::<RowBatch>()` blocks) and is intentionally **not** repeated here — it would
    /// add nothing specific to `execute_into_sink`. The seam-specific evidence those type assertions
    /// cannot give is what this test supplies: the batch `execute_into_sink` actually *delivers* is
    /// (a) handed over synchronously on the caller's thread and (b) retains no borrow of the read
    /// transaction/topology/catalog/prepared-plan it was produced from — shown mechanically by reading
    /// its hydrated contents and its retained memory charge *after* every one of those inputs is dropped.
    #[test]
    fn execute_into_sink_is_synchronous_and_borrowed() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("execute-into-sink-sync-borrowed").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let (person, name) = person_fixture(db);

        // `RETURN a` returns the bare node, so the delivered batch carries fully hydrated
        // `ResultCell::Node`s (owned labels + properties, snapshot-detached) — the strongest borrow-free
        // witness, since reading them after the snapshot is released would be impossible had hydration
        // kept any borrow of it.
        let parsed = parse_statement("MATCH (a:Person) RETURN a").expect("must parse");

        // The test's own thread id, captured up front — the synchronous-delivery oracle.
        let test_thread = std::thread::current().id();

        // The governor deliberately outlives the inner scope, so that *after* every borrowed input is
        // gone we can still observe the escaped batch holding its own `OutputChannel` charge (owned, not
        // borrowed) and releasing it exactly once on `into_rows`. Its `Reservation` keeps its own
        // `Arc`-backed handle to the governor, so this is sound even though the governor could itself be
        // dropped first.
        let governor = MemoryGovernor::new(1 << 20);
        assert_eq!(governor.in_use(), 0);

        // Everything `execute_into_sink` borrows that is snapshot- or plan-bound — the snapshot product/
        // topology (the read transaction), the catalog, the owned prepared plan/scopes, the params, and
        // the profiling sink — is confined to this inner block and dropped at its end. The block's value
        // is the delivered `(columns, RowBatch)`, which is the *only* thing that escapes: the assignment
        // below only compiles because that owned tuple borrows none of the block's locals (were the batch
        // a `RowBatch<'t>`, this would be `error: cannot return value referencing local variable`).
        let (columns, batch) = {
            // Preparation borrows a read view only for the bind+plan call; the temporary view drops at
            // the end of this `let`, leaving an owned, view-free `PreparedStatement`.
            let prepared =
                prepare_statement(&parsed, &db.snapshot_read().unwrap()).expect("must prepare");
            // A second read snapshot backs execution; `topo` owns it, so dropping `topo` at block end
            // releases the underlying read transaction.
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let params: HashMap<String, Value> = HashMap::new();
            let profile = NoProfile;
            let mut sink = ThreadRecordingSink::default();

            execute_into_sink(
                &prepared.physical,
                &prepared.scopes,
                &topo,
                &catalog,
                &params,
                db.database_id(),
                &governor,
                Caps::default(),
                None,
                None,
                &profile,
                false,
                &mut sink,
            )
            .expect("read execution succeeds");

            // -- SYNCHRONOUS: `accept_rows` has already run, on THIS thread, before the call returned.
            // A seam that spawned or handed off to another thread would leave the flag unset here (a
            // background thread is not guaranteed to have run yet) or record a different thread id. --
            assert!(
                sink.called,
                "accept_rows must have already fired by the time execute_into_sink returns"
            );
            assert_eq!(
            sink.thread_id,
            Some(test_thread),
            "accept_rows must run synchronously on the caller's own thread, never a spawned one"
        );

            // The block evaluates to the sole delivered batch; `prepared`, `topo` (owning the exec
            // `SnapshotRead` / read snapshot), `catalog`, `params`, `profile`, and `sink` all drop here as
            // the block ends, releasing both snapshots, while the owned tuple is moved out.
            sink.delivered
                .take()
                .expect("a successful drive delivers exactly one batch")
        };

        // -- BORROWED: the read transaction/topology/catalog/prepared plan are all gone now. The lines
        // below run *correctly* only because hydration copied every entity into the owned batch instead
        // of leaving a snapshot reference behind (the compile-time borrow-freedom was proven by the
        // escaping assignment above). --
        assert_eq!(
            columns,
            vec!["a".to_string()],
            "one column, named for the bare returned variable `a`"
        );

        // The escaped batch still holds exactly its own `OutputChannel` charge, wholly independent of the
        // dropped snapshot inputs — additional mechanical proof it owns, rather than borrows, its state.
        assert!(
            batch.reserved_bytes() > 0,
            "a two-node batch is non-vacuous"
        );
        assert_eq!(
        governor.in_use_by(MemoryOwner::OutputChannel),
        batch.reserved_bytes(),
        "the escaped batch retains exactly its own charge after every borrowed input is dropped"
    );

        // Read the hydrated payload *after* the snapshot is gone: two `:Person` nodes, names de-interned.
        let rows = batch.rows();
        assert_eq!(rows.len(), 2, "two Person nodes");
        let mut names: Vec<String> = Vec::new();
        for row in rows {
            assert_eq!(row.len(), 1, "the single RETURN item `a`");
            match &row[0] {
                ResultCell::Node(node) => {
                    assert!(
                        node.labels.contains(&person),
                        "hydrated node retains its :Person label with no live snapshot"
                    );
                    match node.props.get(&name) {
                        Some(Value::Str(s)) => names.push(s.clone()),
                        other => panic!("expected a hydrated name property, got {other:?}"),
                    }
                }
                other => panic!("expected a hydrated node, got {other:?}"),
            }
        }
        names.sort();
        assert_eq!(names, vec!["Ada".to_string(), "Bo".to_string()]);

        // `into_rows` releases the retained charge exactly once; the owned rows remain valid afterward.
        let host_rows = batch.into_rows();
        assert_eq!(
            governor.in_use(),
            0,
            "into_rows releases the batch's OutputChannel charge exactly once"
        );
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);
        assert_eq!(
            host_rows.len(),
            2,
            "the owned rows survive the charge release"
        );

        drop(borrowed);
        owned.close().unwrap();
    }

    // ------------------------------------------------------------------------------------------
    // Slice 08a — the public `execute_chunked_into_sink` seam: bounded, cancellable, multi-batch
    // delivery over the SAME reserve-before-hydrate core as the one-shot `execute_into_sink`.
    // ------------------------------------------------------------------------------------------

    /// A minimal one-shot [`ExecSink`] that captures the delivered columns + owned rows (draining the
    /// batch via `into_rows`, which releases its charge). The oracle the chunked drive must match.
    #[derive(Default)]
    struct OneShotCollector {
        columns: Option<Vec<String>>,
        rows: Vec<Vec<ResultCell>>,
    }

    impl ExecSink for OneShotCollector {
        fn accept_rows(&mut self, columns: Vec<String>, batch: RowBatch) {
            self.columns = Some(columns);
            self.rows = batch.into_rows();
        }
    }

    /// A [`ChunkSink`] collector: records how many times `columns` fires, the per-batch row counts, and
    /// the flattened owned rows (each batch drained via `into_rows`, releasing its charge as a real
    /// streaming consumer would).
    #[derive(Default)]
    struct ChunkCollector {
        columns_calls: usize,
        columns: Option<Vec<String>>,
        batch_sizes: Vec<usize>,
        rows: Vec<Vec<ResultCell>>,
    }

    impl ChunkSink for ChunkCollector {
        fn columns(&mut self, columns: Vec<String>) {
            self.columns_calls += 1;
            self.columns = Some(columns);
        }
        fn batch(&mut self, batch: RowBatch) {
            self.batch_sizes.push(batch.rows().len());
            self.rows.extend(batch.into_rows());
        }
    }

    /// Populate `db` with an interned `:Person` label + `name` propkey and `n` `:Person` nodes named
    /// `p0..p{n-1}`, returning the interned ids.
    fn people_fixture(db: &Database, n: usize) -> (LabelId, PropKeyId) {
        let (person, name) = {
            let w = db.begin_write().unwrap();
            let person = w.intern_label("Person").unwrap();
            let name = w.intern_propkey("name").unwrap();
            w.commit().unwrap();
            (person, name)
        };
        {
            let w = db.begin_write().unwrap();
            for i in 0..n {
                w.create_node(
                    vec![person],
                    PropMap::from([(name, Value::Str(format!("p{i}")))]),
                )
                .unwrap();
            }
            w.commit().unwrap();
        }
        (person, name)
    }

    /// Extract and sort the `name` property from single-column `RETURN a` node rows.
    fn sorted_names(rows: &[Vec<ResultCell>], name: PropKeyId) -> Vec<String> {
        let mut names: Vec<String> = rows
            .iter()
            .map(|row| match &row[0] {
                ResultCell::Node(node) => match node.props.get(&name) {
                    Some(Value::Str(s)) => s.clone(),
                    other => panic!("expected a hydrated name property, got {other:?}"),
                },
                other => panic!("expected a hydrated node, got {other:?}"),
            })
            .collect();
        names.sort();
        names
    }

    /// The chunked seam produces exactly the rows the one-shot `execute_into_sink` produces (same
    /// prepared statement, same committed data), and delivers `columns` exactly once, identical to the
    /// one-shot columns — proof they are one engine, differing only in delivery shape.
    #[test]
    fn execute_chunked_matches_one_shot_rows() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("chunked-matches-one-shot").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let (_person, name) = people_fixture(db, 5);
        let parsed = parse_statement("MATCH (a:Person) RETURN a").expect("must parse");
        let prepared =
            prepare_statement(&parsed, &db.snapshot_read().unwrap()).expect("must prepare");
        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let profile = NoProfile;

        // -- one-shot oracle --
        let (one_columns, one_names) = {
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let mut sink = OneShotCollector::default();
            execute_into_sink(
                &prepared.physical,
                &prepared.scopes,
                &topo,
                &catalog,
                &params,
                db.database_id(),
                &governor,
                Caps::default(),
                None,
                None,
                &profile,
                false,
                &mut sink,
            )
            .expect("one-shot read succeeds");
            assert_eq!(sink.rows.len(), 5);
            (
                sink.columns.clone().expect("one-shot delivered columns"),
                sorted_names(&sink.rows, name),
            )
        };
        assert_eq!(governor.in_use(), 0, "the one-shot batch was drained");

        // -- chunked, same prepared statement --
        let (chunk_columns_calls, chunk_columns, chunk_len, chunk_names) = {
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let mut sink = ChunkCollector::default();
            execute_chunked_into_sink(
                &prepared.physical,
                &prepared.scopes,
                &topo,
                &catalog,
                &params,
                db.database_id(),
                &governor,
                Caps::default(),
                None,
                NonZeroUsize::new(2).unwrap(),
                &profile,
                &mut sink,
            )
            .expect("chunked read succeeds");
            (
                sink.columns_calls,
                sink.columns.clone().expect("chunked delivered columns"),
                sink.rows.len(),
                sorted_names(&sink.rows, name),
            )
        };
        assert_eq!(governor.in_use(), 0, "every chunked batch was drained");

        assert_eq!(chunk_columns_calls, 1, "columns fires exactly once");
        assert_eq!(
            chunk_columns, one_columns,
            "same columns as the one-shot path"
        );
        assert_eq!(chunk_columns, vec!["a".to_string()]);
        assert_eq!(chunk_len, 5, "same row count as the one-shot path");
        assert_eq!(chunk_names, one_names, "identical row content either way");

        drop(borrowed);
        owned.close().unwrap();
    }

    /// A result larger than `batch_rows` is delivered as multiple bounded batches (sizes 2,2,1 for 5 rows
    /// at `batch_rows = 2`), `columns` fires exactly once, and the governor returns to baseline after all
    /// batches are drained.
    #[test]
    fn execute_chunked_over_batch_size_yields_multiple_batches() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("chunked-multiple-batches").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let (_person, _name) = people_fixture(db, 5);
        let parsed = parse_statement("MATCH (a:Person) RETURN a").expect("must parse");
        let prepared =
            prepare_statement(&parsed, &db.snapshot_read().unwrap()).expect("must prepare");
        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let profile = NoProfile;

        {
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let mut sink = ChunkCollector::default();
            execute_chunked_into_sink(
                &prepared.physical,
                &prepared.scopes,
                &topo,
                &catalog,
                &params,
                db.database_id(),
                &governor,
                Caps::default(),
                None,
                NonZeroUsize::new(2).unwrap(),
                &profile,
                &mut sink,
            )
            .expect("chunked read succeeds");

            assert_eq!(
                sink.columns_calls, 1,
                "columns fires exactly once, before any batch"
            );
            assert_eq!(
                sink.batch_sizes,
                vec![2, 2, 1],
                "5 rows at batch_rows=2 → three bounded batches"
            );
            assert_eq!(sink.rows.len(), 5);
        }
        // Every batch was drained (into_rows) inside the sink, so the engine-owned charge is fully back.
        assert_eq!(
            governor.in_use(),
            0,
            "governor returns to baseline after all batches are drained"
        );
        assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), 0);

        drop(borrowed);
        owned.close().unwrap();
    }

    /// Cancelling the chunked seam surfaces an [`ExecError`] whose `code()` is [`ErrorCode::Cancelled`]
    /// (the traverse-layer `TraverseError::Cancelled` riding through `ExecError::Traverse`), while
    /// `columns` was still delivered once and zero batches were produced.
    #[test]
    fn execute_chunked_cancellation_surfaces_cancelled_code() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("chunked-cancel").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let (_person, _name) = people_fixture(db, 5);
        let parsed = parse_statement("MATCH (a:Person) RETURN a").expect("must parse");
        let prepared =
            prepare_statement(&parsed, &db.snapshot_read().unwrap()).expect("must prepare");
        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let profile = NoProfile;

        {
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let mut sink = ChunkCollector::default();

            // Pre-cancelled token: the drive must stop at its first chunk-boundary check, before any batch.
            let token = CancellationToken::new();
            token.cancel();

            let result = execute_chunked_into_sink(
                &prepared.physical,
                &prepared.scopes,
                &topo,
                &catalog,
                &params,
                db.database_id(),
                &governor,
                Caps::default(),
                Some(token),
                NonZeroUsize::new(2).unwrap(),
                &profile,
                &mut sink,
            );
            let err = match result {
                Err(e) => e,
                Ok(()) => panic!("a pre-cancelled token must make the chunked drive fail"),
            };
            assert_eq!(
                err.code(),
                ErrorCode::Cancelled,
                "cancellation classifies as ErrorCode::Cancelled through ExecError::Traverse"
            );
            // Columns are delivered before the drive loop begins, so they fire once even on cancel; the
            // loop then stops before producing a single batch.
            assert_eq!(sink.columns_calls, 1, "columns still delivered once");
            assert!(
                sink.batch_sizes.is_empty(),
                "a pre-cancelled drive delivers zero batches"
            );
        }
        assert_eq!(
            governor.in_use(),
            0,
            "no charge outlives the cancelled drive"
        );

        drop(borrowed);
        owned.close().unwrap();
    }

    /// The chunked seam is strictly read-only (BINDING #2): a write clause routed through it takes
    /// the same typed deflection the read-only `execute` gives because
    /// `execute_chunked_into_sink` compiles with `write: None` and never threads a `WriteTxn`. Nothing is
    /// mutated (the deflection happens in `compile_query`, before the sink is ever handed columns).
    #[test]
    fn execute_chunked_is_read_only_write_deflects_to_unsupported() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("chunked-read-only").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let (_person, _name) = people_fixture(db, 2);
        // A write clause through the read-only chunked seam.
        let parsed = parse_statement("CREATE (n:Person)").expect("must parse");
        let prepared =
            prepare_statement(&parsed, &db.snapshot_read().unwrap()).expect("must prepare");
        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let profile = NoProfile;

        {
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let mut sink = ChunkCollector::default();
            let result = execute_chunked_into_sink(
                &prepared.physical,
                &prepared.scopes,
                &topo,
                &catalog,
                &params,
                db.database_id(),
                &governor,
                Caps::default(),
                None,
                NonZeroUsize::new(2).unwrap(),
                &profile,
                &mut sink,
            );
            match result {
            Err(ExecError::Unsupported(_)) => {}
            other => panic!(
                "a write clause through the read-only chunked seam must be Unsupported, got {other:?}"
            ),
        }
            assert_eq!(
                sink.columns_calls, 0,
                "a deflected write never reaches the sink"
            );
        }

        drop(borrowed);
        owned.close().unwrap();
    }

    /// `Reservation::shrink`'s `drop_by = bytes.min(self.bytes)` clamp: an over-shrink (an argument
    /// larger than what's actually held) must saturate both the governor's total and per-owner
    /// counters, and the reservation's own `bytes()`, to exactly zero -- never underflow the
    /// underlying `AtomicUsize`s. Dropping the now-empty reservation afterward must not double-release
    /// (`Drop`'s `if self.bytes > 0` guard).
    #[test]
    fn reservation_overshrink_saturates_to_zero_without_double_release() {
        let known_bytes = 4096usize;
        let g = MemoryGovernor::new(known_bytes * 4);
        let mut r: Reservation = g.try_reserve(MemoryOwner::Query, known_bytes).unwrap();

        assert_eq!(r.bytes(), known_bytes);
        assert_eq!(g.in_use(), known_bytes);
        assert_eq!(g.in_use_by(MemoryOwner::Query), known_bytes);

        // Shrink by strictly more than what's held.
        r.shrink(known_bytes + 1000);

        assert_eq!(
            r.bytes(),
            0,
            "an over-shrink clamps the reservation's own counter to exactly zero, not negative"
        );
        assert_eq!(
            g.in_use(),
            0,
            "an over-shrink clamps the governor's total to exactly zero"
        );
        assert_eq!(
            g.in_use_by(MemoryOwner::Query),
            0,
            "an over-shrink clamps the per-owner counter to exactly zero"
        );

        // Dropping an already-fully-shrunk reservation must not decrement further.
        drop(r);
        assert_eq!(
            g.in_use(),
            0,
            "dropping an over-shrunk (already-zero) reservation must not double-release"
        );
        assert_eq!(
            g.in_use_by(MemoryOwner::Query),
            0,
            "dropping an over-shrunk (already-zero) reservation must not double-release"
        );
    }
}
