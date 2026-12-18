//! Criterion 1 (story T-2): every consumer call shape that cannot be type-checked in its own crate
//! until `grax-traverse` / `grax-wire` exist, plus the closed-inventory source-text self-checks.
//!
//! Each block cites the consumer it mirrors. Engine-named search strings are built by concatenation
//! so this file obeys the crate-wide engine-token ban it checks.

mod support;

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::path::Path;

use grax_core::{
    Direction, EdgeId, EdgeRef, ErrorCode, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId,
    ResourceLimit,
};
use grax_storage::{
    Catalog, QueryReadProduct, RefCatalog, SnapshotRead, StorageError, TopologyReadProduct,
};
use grax_topology::{Neighbors, StoreProductTopology, Topology, TopologyError, TopologyImpl};
use support::TempDb;

// ---- fake topology (crates/grax-testkit/src/fakes.rs:91-124) ----------------------------------

#[derive(Default)]
struct FakeTopology {
    out: Vec<(u64, u64, u64, u32)>,
    fault: bool,
}

impl FakeTopology {
    fn collect(&self, n: NodeId, d: Direction) -> Vec<Result<EdgeRef, TopologyError>> {
        let mut items: Vec<Result<EdgeRef, TopologyError>> = Vec::new();
        if matches!(d, Direction::Outgoing | Direction::Both) {
            for &(e, src, dst, ty) in &self.out {
                if src == n.get() {
                    items.push(Ok(EdgeRef {
                        edge: EdgeId(e),
                        other: NodeId(dst),
                        ty: RelTypeId(ty),
                        dir: Direction::Outgoing,
                    }));
                }
            }
        }
        if self.fault {
            items.push(Err(TopologyError::Storage(StorageError::Io(
                "injected mid-iteration fault".into(),
            ))));
        }
        items
    }
}

impl Topology for FakeTopology {
    type Neighbors<'read> = Neighbors<'read>;

    fn neighbors(
        &self,
        n: NodeId,
        d: Direction,
        _t: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        Ok(Neighbors::owned(self.collect(n, d)))
    }

    fn degree(&self, n: NodeId, d: Direction, _t: Option<RelTypeId>) -> Result<u64, TopologyError> {
        Ok(self.collect(n, d).iter().filter(|r| r.is_ok()).count() as u64)
    }

    fn edges_between(
        &self,
        from: NodeId,
        into: NodeId,
        d: Direction,
        _t: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        let items = self
            .collect(from, d)
            .into_iter()
            .filter(|r| match r {
                Ok(er) => er.other == into,
                Err(_) => true,
            })
            .collect();
        Ok(Neighbors::owned(items))
    }
}

/// `crates/grax-testkit/tests/phase0c_gate.rs:141-146`.
fn neighbor_count<T: Topology>(t: &T, n: u64) -> usize {
    t.neighbors(NodeId(n), Direction::Both, None)
        .unwrap()
        .filter(|r| r.is_ok())
        .count()
}

#[test]
fn fake_topology_shape() {
    let mut fake = FakeTopology::default();
    fake.out.push((1, 1, 2, 0));
    assert_eq!(neighbor_count(&fake, 1), 1);
    assert_eq!(fake.degree(NodeId(1), Direction::Both, None).unwrap(), 1);
    assert_eq!(
        fake.edges_between(NodeId(1), NodeId(2), Direction::Outgoing, None)
            .unwrap()
            .count(),
        1
    );
    fake.fault = true;
    let items: Vec<_> = fake
        .neighbors(NodeId(1), Direction::Both, None)
        .unwrap()
        .collect();
    assert!(matches!(
        items.last(),
        Some(Err(TopologyError::Storage(StorageError::Io(_))))
    ));
}

// ---- product / selector shapes ------------------------------------------------------------------

/// `crates/grax-query/src/execute.rs:639-662`: `&'t StoreProductTopology<R>` yields `&'t R` and is
/// passed on as a generic `T: Topology + ?Sized`.
fn execute_like<'t, R>(topology: &'t StoreProductTopology<R>) -> u64
where
    R: QueryReadProduct + TopologyReadProduct,
{
    let read: &'t R = topology.read();
    execute_product_like(read, topology)
}

/// `crates/grax-query/src/execute.rs:665-685`.
fn execute_product_like<'t, R, T>(read: &'t R, topology: &'t T) -> u64
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    let catalog = RefCatalog::new(read);
    let _: &dyn Catalog = &catalog;
    topology.degree(NodeId(1), Direction::Both, None).unwrap()
}

#[test]
fn selector_and_product_shapes() {
    let tmp = TempDb::new("contract-selector");
    let db = tmp.db();

    // `crates/grax-query/src/dispatch.rs:321-327`, `crates/grax/src/db.rs:252,731,1145,1161`.
    let topo = TopologyImpl::store(db.snapshot_read().unwrap());
    let catalog = RefCatalog::new(topo.read());
    let _: &dyn Catalog = &catalog;
    assert_eq!(execute_product_like(topo.read(), &topo), 0);
    drop(topo);

    // `crates/grax-testkit/tests/phase0c_gate.rs:129-137`.
    fn accepts_production_enum(_: &TopologyImpl<SnapshotRead>) {}
    let production = TopologyImpl::Store(StoreProductTopology::new(db.snapshot_read().unwrap()));
    accepts_production_enum(&production);
    assert_eq!(
        production.degree(NodeId(1), Direction::Both, None).unwrap(),
        0
    );
    assert_ne!(
        std::any::type_name::<FakeTopology>(),
        std::any::type_name::<TopologyImpl<SnapshotRead>>()
    );
    drop(production);

    // `From<StoreProductTopology<R>>`, `store_with_governor`, and the product path.
    let product = StoreProductTopology::new(db.snapshot_read().unwrap());
    assert_eq!(execute_like(&product), 0);
    let selected: TopologyImpl<SnapshotRead> = product.into();
    assert_eq!(
        selected.degree(NodeId(1), Direction::Both, None).unwrap(),
        0
    );
    drop(selected);
    let governed = TopologyImpl::store_with_governor(
        db.snapshot_read().unwrap(),
        MemoryGovernor::new(1 << 20),
    );
    assert_eq!(execute_product_like(governed.read(), &governed), 0);
}

#[test]
fn local_read_shapes() {
    let tmp = TempDb::new("contract-local");
    let db = tmp.db();
    let write = db.begin_write().unwrap();
    {
        // `crates/grax-query/src/execute.rs:884-892,1222-1231`.
        let topo = StoreProductTopology::new(write.local_read());
        let catalog = RefCatalog::new(topo.read());
        let _: &dyn Catalog = &catalog;
        assert_eq!(execute_product_like(topo.read(), &topo), 0);
        assert_eq!(execute_like(&topo), 0);
    }
    {
        // `crates/grax/src/db.rs:1470-1480,1777,1895,1937`.
        let local = write.local_read();
        let topo = TopologyImpl::store(local);
        let catalog = RefCatalog::new(topo.read());
        let _: &dyn Catalog = &catalog;
        assert_eq!(execute_product_like(topo.read(), &topo), 0);
    }
    drop(write);
}

// ---- Send + 'static and type-position shapes ----------------------------------------------------

/// Stand-in for `grax_traverse::Plan<'e, P, T>` (`crates/grax/src/fluent.rs:76`).
struct Plan<'e, P, T: Topology + ?Sized> {
    topology: &'e T,
    _profile: PhantomData<P>,
}

struct NoProfile;

fn fluent_like<F>(topology: &TopologyImpl<SnapshotRead>, build: F) -> u64
where
    F: for<'e> FnOnce(
        Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
    ) -> Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
{
    let plan = build(Plan {
        topology,
        _profile: PhantomData,
    });
    plan.topology
        .degree(NodeId(1), Direction::Both, None)
        .unwrap()
}

#[test]
fn snapshot_selector_is_send_static() {
    // `crates/grax/src/db.rs:952-961`: `ReadTxn` owns a `TopologyImpl<SnapshotRead>`.
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<TopologyImpl<SnapshotRead>>();
    assert_send_static::<StoreProductTopology<SnapshotRead>>();

    let tmp = TempDb::new("contract-send");
    let topo = TopologyImpl::store(tmp.db().snapshot_read().unwrap());
    assert_eq!(fluent_like(&topo, |plan| plan), 0);
    let degree = std::thread::spawn(move || topo.degree(NodeId(1), Direction::Both, None).unwrap())
        .join()
        .unwrap();
    assert_eq!(degree, 0);
}

// ---- generic iteration shapes -------------------------------------------------------------------

/// `crates/grax-storage/tests/prop_oracle.rs:164`.
fn te<T>(r: Result<T, grax_topology::TopologyError>) -> Result<T, String> {
    r.map_err(|e| format!("topology: {e}"))
}

/// `crates/grax-storage/tests/prop_oracle.rs:369-392`.
fn collect_neighbors(topo: &impl Topology, n: u64) -> Result<Vec<(u64, u64, u32, u8)>, String> {
    let mut v = Vec::new();
    for item in te(topo.neighbors(NodeId(n), Direction::Both, None))? {
        let er = te(item)?;
        let tag = match er.dir {
            Direction::Outgoing => 0,
            Direction::Incoming => 1,
            Direction::Both => return Err("neighbor dir must be primitive".into()),
        };
        v.push((er.edge.get(), er.other.get(), er.ty.get(), tag));
    }
    v.sort_unstable();
    Ok(v)
}

#[test]
fn generic_iteration_shapes() {
    let tmp = TempDb::new("contract-iter");
    let db = tmp.db();
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    let b = db.create_node(vec![], PropMap::new()).unwrap();
    let e = db.create_edge(a, b, RelTypeId(3), PropMap::new()).unwrap();

    let product = StoreProductTopology::new(db.snapshot_read().unwrap());
    let selected = TopologyImpl::store(db.snapshot_read().unwrap());
    let want = vec![(e.get(), b.get(), 3, 0)];
    assert_eq!(collect_neighbors(&product, a.get()).unwrap(), want);
    assert_eq!(collect_neighbors(&selected, a.get()).unwrap(), want);

    // `crates/grax-storage/tests/alloc_ops.rs:59-63`.
    let mut n = 0u64;
    for item in product.neighbors(a, Direction::Outgoing, None).unwrap() {
        std::hint::black_box(item.unwrap());
        n += 1;
    }
    assert_eq!(n, 1);
}

// ---- error surface (crates/grax-query/tests/phase5_error.rs, phase5_statement.rs) ---------------

const MISSING_NODE_CODE: ErrorCode = TopologyError::MissingNode(NodeId(7)).code();
const STORAGE_CODE: ErrorCode = TopologyError::Storage(StorageError::Cancelled).code();

/// `crates/grax/src/lib.rs:119`.
#[derive(Debug, thiserror::Error)]
enum FacadeError {
    #[error(transparent)]
    Topology(#[from] grax_topology::TopologyError),
}

/// Stand-in for `TraverseError::Topology` (the two-hop route in `phase5_error.rs:199-221`).
#[derive(Debug, thiserror::Error)]
enum WrappingError {
    #[error("traverse topology error: {0}")]
    Topology(#[from] TopologyError),
}

fn facade_route() -> Result<(), FacadeError> {
    Err(TopologyError::from(StorageError::Cancelled))?;
    Ok(())
}

#[test]
fn error_surface() {
    assert_eq!(MISSING_NODE_CODE, ErrorCode::NodeNotFound);
    assert_eq!(STORAGE_CODE, ErrorCode::Cancelled);

    const SECRET: &str = "SECRET-topology-contract-71c3";
    let resource = ResourceLimit {
        owner: MemoryOwner::Query,
        requested: 4096,
        in_use: 0,
        cap: 1024,
    };
    let cases = [
        StorageError::Busy {
            reason: SECRET.to_string(),
        },
        StorageError::Corrupt(SECRET.to_string()),
        StorageError::Io(SECRET.to_string()),
        StorageError::Resource(resource.clone()),
        StorageError::Cancelled,
    ];
    for storage in cases {
        let expected_code = storage.code();
        let carries_secret = storage.to_string().contains(SECRET);
        let err: TopologyError = storage.into();
        assert_eq!(err.code(), expected_code);
        if carries_secret {
            assert!(err.to_string().contains(SECRET), "raw Display: {err}");
        }
        let source = std::error::Error::source(&err).expect("one-hop source");
        let inner = source
            .downcast_ref::<StorageError>()
            .expect("source downcasts to StorageError");
        assert_eq!(inner.code(), expected_code);

        let wrapped = WrappingError::from(err);
        let hop1 = std::error::Error::source(&wrapped)
            .and_then(|s| s.downcast_ref::<TopologyError>())
            .expect("first hop is TopologyError");
        let hop2 = std::error::Error::source(hop1)
            .and_then(|s| s.downcast_ref::<StorageError>())
            .expect("second hop is StorageError");
        assert_eq!(hop2.code(), expected_code);
    }

    // Matching the typed payload (`phase5_error.rs:303-312`).
    let resource_err: TopologyError = StorageError::Resource(resource.clone()).into();
    match &resource_err {
        TopologyError::Storage(StorageError::Resource(r)) => assert_eq!(r, &resource),
        other => panic!("expected Storage(Resource), got {other:?}"),
    }

    // `crates/grax-query/tests/phase5_statement.rs:1411-1425`.
    const TOPO_NODE_ID: NodeId = NodeId(864_213_579);
    let missing = TopologyError::MissingNode(TOPO_NODE_ID);
    assert_eq!(missing.code(), ErrorCode::NodeNotFound);
    assert!(missing.to_string().contains(&TOPO_NODE_ID.0.to_string()));

    // `crates/grax/src/lib.rs:119`: `#[from]` conversion through `?`.
    let facade = facade_route().unwrap_err();
    assert!(matches!(
        facade,
        FacadeError::Topology(TopologyError::Storage(StorageError::Cancelled))
    ));
    let direct: FacadeError = missing.into();
    assert!(direct.to_string().contains("864213579"));
}

// ---- governor threading -------------------------------------------------------------------------

#[test]
fn governor_threads_into_cursor_opens() {
    const CURSOR_BYTES: usize = 4096;
    let tmp = TempDb::new("contract-governor");
    let db = tmp.db();
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    let b = db.create_node(vec![], PropMap::new()).unwrap();
    db.create_edge(a, b, RelTypeId(0), PropMap::new()).unwrap();

    let governor = MemoryGovernor::new(1 << 20);
    let charged = || governor.in_use_by(MemoryOwner::Query);

    let product =
        StoreProductTopology::with_governor(db.snapshot_read().unwrap(), governor.clone());
    assert_eq!(charged(), 0);
    let both = product.neighbors(a, Direction::Both, None).unwrap();
    // Both direction cursors are open (and charged) before the first item is pulled.
    assert_eq!(charged(), 2 * CURSOR_BYTES);
    drop(both);
    assert_eq!(charged(), 0);
    let out = product.neighbors(a, Direction::Outgoing, None).unwrap();
    assert_eq!(charged(), CURSOR_BYTES);
    drop(out);
    assert_eq!(charged(), 0);

    let selected = TopologyImpl::store_with_governor(db.snapshot_read().unwrap(), governor.clone());
    let inc = selected.neighbors(b, Direction::Incoming, None).unwrap();
    assert_eq!(charged(), CURSOR_BYTES);
    drop(inc);
    assert_eq!(charged(), 0);
}

// ---- closed-inventory source-text contract ------------------------------------------------------

const LIB_SOURCE: &str = include_str!("../src/lib.rs");

/// Source literals this crate's `lib.rs` must contain.
const REQUIRED_LITERALS: &[&str] = &[
    "pub struct StoreCursor<'t, C = grax_storage::AdjCursor>",
    "Store(Box<StoreCursor<'t, C>>)",
    "Neighbors::Store(cur) => cur.next()",
    "Ok(Neighbors::Store(Box::new(StoreCursor {",
    "pub struct StoreProductTopology<R: grax_storage::TopologyReadProduct>",
    "impl<R: grax_storage::TopologyReadProduct> Topology for StoreProductTopology<R>",
    "Store(StoreProductTopology<R>)",
    "pub fn store(read: R) -> Self",
    "pub fn store_with_governor(",
    "Self::Store(StoreProductTopology::new(read))",
    "Self::Store(topology) => topology.read()",
    "Self::Store(topology) => topology.neighbors(n, d, t)",
];

fn engine_tokens() -> [String; 6] {
    [
        ["re", "db"].concat(),
        ["Re", "db"].concat(),
        ["RE", "DB"].concat(),
        ["rocks", "db"].concat(),
        ["Rocks", "DB"].concat(),
        ["ROCKS", "DB"].concat(),
    ]
}

/// The manifest lines that may name an engine: the features that forward the backend selection to
/// `grax-storage`. Nothing else in the crate may.
fn allowed_manifest_lines() -> [String; 3] {
    let feature = ["backend-", "re", "db"].concat();
    let second = ["backend-", "rocks", "db"].concat();
    [
        format!("default = [\"{feature}\"]"),
        format!("{feature} = [\"grax-storage/{feature}\"]"),
        format!("{second} = [\"grax-storage/{second}\"]"),
    ]
}

/// The engine tokens in one of the crate's files. Only a `Cargo.toml` is read without the allowed
/// forwarding lines.
fn engine_token_hits(file: &Path, text: &str) -> Vec<String> {
    let mut text = text.to_owned();
    if file.file_name().is_some_and(|name| name == "Cargo.toml") {
        let allowed = allowed_manifest_lines();
        text = text
            .lines()
            .filter(|line| !allowed.iter().any(|allowed| allowed == line.trim()))
            .collect::<Vec<_>>()
            .join("\n");
    }
    engine_tokens()
        .into_iter()
        .filter(|token| text.contains(token.as_str()))
        .collect()
}

fn crate_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            crate_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

#[test]
fn source_text_contract() {
    for literal in REQUIRED_LITERALS {
        assert!(LIB_SOURCE.contains(literal), "missing literal: {literal}");
    }
    assert!(LIB_SOURCE.contains("#![forbid(unsafe_code)]"));
    assert!(!LIB_SOURCE.contains(&["fn ", "re", "db"].concat()));

    let mut files = Vec::new();
    crate_files(Path::new(env!("CARGO_MANIFEST_DIR")), &mut files);
    assert!(files.len() >= 5, "scan found too few files: {files:?}");
    for file in files {
        let text = String::from_utf8_lossy(&std::fs::read(&file).unwrap()).into_owned();
        assert_eq!(
            engine_token_hits(&file, &text),
            Vec::<String>::new(),
            "engine-named token in {}",
            file.display()
        );
    }
}

#[test]
fn engine_token_scan_rejects_a_planted_spelling() {
    let source = Path::new("src/lib.rs");
    let manifest = Path::new("Cargo.toml");
    for token in engine_tokens() {
        let planted = format!("fn open_{token}() {{}}\n");
        assert_eq!(engine_token_hits(source, &planted), [token.as_str()]);
    }

    let allowed = allowed_manifest_lines().join("\n");
    assert_eq!(engine_token_hits(manifest, &allowed), Vec::<String>::new());
    for engine in [["re", "db"].concat(), ["rocks", "db"].concat()] {
        let planted = format!("{allowed}\n{engine} = \"1\"\n");
        assert_eq!(engine_token_hits(manifest, &planted), [engine.as_str()]);
    }
    // The same lines in any other file are still hits.
    assert!(!engine_token_hits(source, &allowed).is_empty());
}

// ---- macro allowlist and module graph -----------------------------------------------------------

/// The macro invocations this crate's sources are allowed to contain.
const KNOWN_MACRO_INVOCATIONS: &[&str] = &[
    "all_wire_error_codes_exhaustive",
    "apply",
    "assert",
    "assert_eq",
    "assert_ne",
    "assert_not_impl",
    "assert_ranges",
    "borrowed",
    "cfg",
    "concat",
    "debug",
    "debug_assert",
    "debug_assert_eq",
    "env",
    "eprint",
    "eprintln",
    "event",
    "fixed8",
    "format",
    "format_args",
    "id_newtype",
    "include",
    "include_bytes",
    "include_str",
    "info",
    "info_span",
    "insert",
    "insert_fixture",
    "join",
    "json",
    "matches",
    "open",
    "open_extended",
    "panic",
    "params",
    "pin",
    "prior",
    "prop_oneof",
    "proptest",
    "scalar",
    "schema_registry",
    "select",
    "stored_bytes",
    "thread_local",
    "unimplemented",
    "unreachable",
    "utf8",
    "vec",
    "warn",
    "write",
    "writeln",
];

/// Replace comments and string / char literals with spaces; lifetimes stay as code.
fn strip_comments_and_literals(src: &str) -> String {
    let s: Vec<char> = src.chars().collect();
    let at = |i: usize| s.get(i).copied();
    let is_ident = |c: Option<char>| c.is_some_and(|c| c.is_alphanumeric() || c == '_');
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < s.len() {
        let c = s[i];
        if c == '/' && at(i + 1) == Some('/') {
            while i < s.len() && s[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if c == '/' && at(i + 1) == Some('*') {
            let mut depth = 0usize;
            while i < s.len() {
                if s[i] == '/' && at(i + 1) == Some('*') {
                    depth += 1;
                    i += 2;
                } else if s[i] == '*' && at(i + 1) == Some('/') {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        let prev_ident = i > 0 && is_ident(at(i - 1));
        let raw_start = match (c, at(i + 1)) {
            ('r', Some('"' | '#')) if !prev_ident => Some(i + 1),
            ('b', Some('r')) if !prev_ident && matches!(at(i + 2), Some('"' | '#')) => Some(i + 2),
            _ => None,
        };
        if let Some(mut j) = raw_start {
            let mut hashes = 0;
            while at(j) == Some('#') {
                hashes += 1;
                j += 1;
            }
            if at(j) == Some('"') {
                j += 1;
                'scan: while j < s.len() {
                    if s[j] == '"' && (1..=hashes).all(|k| at(j + k) == Some('#')) {
                        j += 1 + hashes;
                        break 'scan;
                    }
                    j += 1;
                }
                i = j;
                out.push(' ');
                continue;
            }
        }
        if c == '"' {
            i += 1;
            while i < s.len() {
                match s[i] {
                    '\\' => i += 2,
                    '"' => {
                        i += 1;
                        break;
                    }
                    _ => i += 1,
                }
            }
            out.push(' ');
            continue;
        }
        if c == '\'' {
            if at(i + 1) == Some('\\') {
                // Skip the quote, the backslash and the escaped character, then up to the close.
                i += 3;
                while i < s.len() && s[i] != '\'' {
                    i += 1;
                }
                i += 1;
                out.push(' ');
                continue;
            }
            if at(i + 2) == Some('\'') {
                i += 3;
                out.push(' ');
                continue;
            }
        }
        out.push(c);
        i += 1;
    }
    out
}

/// Every `name!` followed by a delimiter, keyed on the path's last segment.
fn macro_invocations(src: &str) -> BTreeSet<String> {
    let code: Vec<char> = strip_comments_and_literals(src).chars().collect();
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    let mut found = BTreeSet::new();
    let mut i = 0;
    while i < code.len() {
        if is_ident(code[i]) && (i == 0 || !is_ident(code[i - 1])) {
            let start = i;
            while i < code.len() && is_ident(code[i]) {
                i += 1;
            }
            let name: String = code[start..i].iter().collect();
            let mut j = i;
            while j < code.len() && code[j].is_whitespace() {
                j += 1;
            }
            if code.get(j) == Some(&'!') {
                j += 1;
                while j < code.len() && code[j].is_whitespace() {
                    j += 1;
                }
                if matches!(code.get(j), Some('(' | '[' | '{')) {
                    found.insert(name);
                }
            }
        } else {
            i += 1;
        }
    }
    found
}

#[test]
fn macro_scanner_self_test() {
    let fixture = concat!(
        "fn f<'t>(x: &'t str) {\n",
        "    std::println!(\"{x}\");\n",
        "    let s = \"dbg!(1) todo!()\";\n",
        "    let r = r#\"print!(\"x\")\"#;\n",
        "    // todo!()\n",
        "    /* print!() /* nested */ eprint!() */\n",
        "    let c = '!';\n",
        "    let q = '\\'';\n",
        "    if 1 != 2 {}\n",
        "    dbg! (x);\n",
        "    let v = vec![1];\n",
        "}\n",
    );
    let found = macro_invocations(fixture);
    let want: BTreeSet<String> = ["println", "dbg", "vec"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(found, want);
}

#[test]
fn macro_allowlist_and_module_graph() {
    let unknown: Vec<String> = macro_invocations(LIB_SOURCE)
        .into_iter()
        .filter(|name| !KNOWN_MACRO_INVOCATIONS.contains(&name.as_str()))
        .collect();
    assert!(
        unknown.is_empty(),
        "macros outside the allowlist: {unknown:?}"
    );

    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let entries: Vec<String> = std::fs::read_dir(src)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        // Dotfiles (e.g. macOS `.DS_Store`) are filesystem noise, not modules; anything else fails.
        .filter(|name| !name.starts_with('.'))
        .collect();
    assert_eq!(entries, vec!["lib.rs".to_string()]);
}
