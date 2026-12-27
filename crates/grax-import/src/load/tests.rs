use std::io::{self, Read};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{BulkLoad, Database, DictKind};

use super::nodes::load_within;
use super::rows::Limits;
use super::*;
use crate::{GroupKind, Options, Reason, Source, SpaceId, Spaces};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("grax-load-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct Collect {
    ids: Vec<(u32, String, u64)>,
    labels: Vec<(u32, u64)>,
    keys: Vec<Vec<u8>>,
    fail_keys: bool,
    /// The node at which the sink fails, and whether by a panic.
    fail_at: Option<(u64, bool)>,
}

impl NodeSink for Collect {
    fn id(&mut self, space: SpaceId, id: &str, node: NodeId) -> Result<(), SinkError> {
        if let Some((at, panics)) = self.fail_at {
            if node.get() == at {
                assert!(!panics, "a sink that panics");
                return Err("the sink is full".into());
            }
        }
        self.ids.push((space.0, id.to_owned(), node.get()));
        Ok(())
    }

    fn label(&mut self, label: LabelId, node: NodeId) -> Result<(), SinkError> {
        self.labels.push((label.get(), node.get()));
        Ok(())
    }

    fn index_key(&mut self, key: &[u8]) -> Result<(), SinkError> {
        if self.fail_keys {
            return Err("no room for keys".into());
        }
        self.keys.push(key.to_vec());
        Ok(())
    }
}

/// The groups of an import, each with its labels and its files.
type Groups = Vec<(Vec<String>, Vec<String>)>;

/// What a reader does at the end of its text.
#[derive(Clone, Copy, PartialEq)]
enum End {
    Stop,
    Fail,
    Panic,
}

struct Text(io::Cursor<Vec<u8>>, End);

impl Read for Text {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.0.read(buf)? {
            0 if self.1 == End::Fail => Err(io::Error::other("the disk went away")),
            0 if self.1 == End::Panic => panic!("a reader that panics"),
            read => Ok(read),
        }
    }
}

fn sources(groups: &Groups, piece_bytes: usize, end: End) -> Vec<Source<Text>> {
    let mut spaces = Spaces::default();
    let options = Options {
        piece_bytes,
        ..Options::default()
    };
    let source = |(at, (labels, files)): (usize, &(Vec<String>, Vec<String>))| {
        let files = files.iter().enumerate().map(|(file, text)| {
            let name: Arc<Path> = Path::new(&format!("g{at}f{file}")).into();
            let text = io::Cursor::new(text.clone().into_bytes());
            (name, Text(text, end))
        });
        let kind = GroupKind::Nodes {
            labels: labels.clone(),
        };
        Source::new(files.collect(), kind, options, &mut spaces).unwrap()
    };
    groups.iter().enumerate().map(source).collect()
}

fn work(threads: usize, pieces: usize) -> Work<Collect> {
    Work {
        pieces,
        sinks: (0..threads).map(|_| Collect::default()).collect(),
        cancel: Default::default(),
        rows: Default::default(),
    }
}

fn group(labels: &[&str], files: &[&str]) -> (Vec<String>, Vec<String>) {
    let owned = |items: &[&str]| items.iter().map(|&i| i.to_owned()).collect();
    (owned(labels), owned(files))
}

fn graph() -> Groups {
    let mut first = String::from("name:ID,:LABEL,age:int,tags:string[]\n");
    for n in 0..40 {
        let label = ["", "B", "A;B;A"][n % 3];
        let age = if n % 4 == 0 {
            String::new()
        } else {
            n.to_string()
        };
        first.push_str(&format!("n{n},{label},{age},t{n};u\n"));
    }
    vec![
        group(&["Person"], &[&first, "n40,C,1,x\nn41,,2,\n"]),
        group(&[], &["key:ID(K),late,age:int\nn0,z,7\nk1,,\n", "k2,w,\n"]),
        group(&["A"], &["plain\np\nq\n"]),
    ]
}

/// A node's label ids and its values by property key id.
type Record = (Vec<u32>, Vec<(u32, String)>);

/// The loaded database and what the sinks took, with every id as it was given.
#[derive(Debug, Clone, PartialEq)]
struct Loaded {
    label_names: Vec<String>,
    prop_names: Vec<String>,
    /// By node id; values are compared as they print.
    nodes: Vec<Record>,
    ids: Vec<(u32, String, u64)>,
    labels: Vec<(u32, u64)>,
    /// The label and property of each index, and the keys of all, sorted.
    indexes: Vec<(u32, u32)>,
    keys: Vec<Vec<u8>>,
}

fn load(groups: &Groups, piece_bytes: usize, threads: usize, pieces: usize) -> Loaded {
    load_indexed(groups, &[], piece_bytes, threads, pieces)
}

fn indexes(names: &[(&str, &str)]) -> Vec<IndexName> {
    let owned = |&(label, property): &(&str, &str)| IndexName {
        label: label.to_owned(),
        property: property.to_owned(),
    };
    names.iter().map(owned).collect()
}

/// Loads node files with no relationships, and publishes the database.
fn load_indexed(
    groups: &Groups,
    asked: &[IndexName],
    piece_bytes: usize,
    threads: usize,
    pieces: usize,
) -> Loaded {
    let scratch = Scratch::new();
    let path = scratch.0.join("db");
    let load = BulkLoad::begin(&path).unwrap();
    let sources = sources(groups, piece_bytes, End::Stop);
    let mut nodes = load_nodes(&load, sources, asked, work(threads, pieces)).unwrap();
    let none = Work {
        pieces: 1,
        sinks: vec![Edges::default()],
        cancel: Default::default(),
        rows: Default::default(),
    };
    let mut relationships = load_relationships(&nodes, Vec::<Source<Text>>::new(), none).unwrap();
    let named = name_indexes(&mut nodes, &mut relationships).unwrap();
    let mut keys: Vec<_> = nodes.sinks.iter().flat_map(|s| s.keys.clone()).collect();
    keys.sort_unstable();
    let mut ids: Vec<_> = nodes.sinks.iter().flat_map(|s| s.ids.clone()).collect();
    ids.sort_unstable_by_key(|id| id.2);
    let mut labels: Vec<_> = nodes.sinks.iter().flat_map(|s| s.labels.clone()).collect();
    labels.sort_unstable();
    let label_names: Vec<&str> = nodes.labels.iter().collect();
    let prop_names: Vec<&str> = relationships.prop_keys.iter().collect();
    let mut stretches = nodes.stretches;
    let rows = load.rows().unwrap();
    stretches.push(rows.names(DictKind::Label, &label_names).unwrap());
    stretches.push(rows.names(DictKind::PropKey, &prop_names).unwrap());
    let mut index = rows.label_index().unwrap();
    for &(label, node) in &labels {
        index.push(LabelId(label), NodeId(node)).unwrap();
    }
    stretches.push(index.finish().unwrap());
    let mut index = rows.index_entries().unwrap();
    for key in &keys {
        index.push(key).unwrap();
    }
    stretches.push(index.finish().unwrap());
    let count = nodes.places.count();
    load.finish_rows(stretches, &named, &Default::default())
        .unwrap();

    let database = Database::open(&path).unwrap();
    let read = |id| {
        let node = database.node(NodeId(id)).unwrap().unwrap();
        let prop = |(k, v): (&PropKeyId, &Value)| (k.get(), format!("{v:?}"));
        (
            node.labels.iter().map(|l| l.get()).collect(),
            node.props.iter().map(prop).collect(),
        )
    };
    let found = (0..count).map(read).collect();
    assert!(database.node(NodeId(count)).unwrap().is_none());
    let owned = |names: Vec<&str>| names.into_iter().map(str::to_owned).collect();
    Loaded {
        label_names: owned(label_names),
        prop_names: owned(prop_names),
        nodes: found,
        ids,
        labels,
        indexes: named.iter().map(|(l, p)| (l.get(), p.get())).collect(),
        keys,
    }
}

#[test]
fn nodes_and_names_follow_the_files_whatever_the_threads() {
    let loaded = load(&graph(), 1 << 20, 1, 1);
    assert_eq!(loaded.nodes.len(), 47);
    // Names take their ids in the order of first use, the group's labels first.
    assert_eq!(loaded.label_names, ["Person", "B", "A", "C"]);
    assert_eq!(
        loaded.prop_names,
        ["name", "tags", "age", "key", "late", "plain"]
    );
    let shown = |value: Value| format!("{value:?}");
    let text = |s: &str| Value::Str(s.to_owned());
    assert_eq!(loaded.nodes[2].0, [0, 1, 2]);
    let tags = Value::List(vec![text("t1"), text("u")]);
    assert_eq!(
        loaded.nodes[1].1,
        [
            (0, shown(text("n1"))),
            (1, shown(tags)),
            (2, shown(Value::Int(1)))
        ]
    );
    assert_eq!(loaded.nodes[45], (vec![2], vec![(5, shown(text("p")))]));
    assert_eq!(loaded.ids.len(), 45);
    assert_eq!(loaded.ids[0], (0, "n0".to_owned(), 0));
    assert_eq!(loaded.ids[42], (1, "n0".to_owned(), 42));
    for (piece_bytes, threads, pieces) in [(1, 4, 6), (30, 3, 1), (100, 8, 2), (1, 2, 40)] {
        let again = load(&graph(), piece_bytes, threads, pieces);
        assert_eq!(again, loaded, "{piece_bytes} {threads} {pieces}");
    }
}

/// A group's labels and those of a row, repeated in either, are each stored once.
#[test]
fn a_label_given_more_than_once_is_stored_once() {
    let many: Vec<String> = (0..2_000).map(|n| format!("L{}", n % 500)).collect();
    let file = format!("n:int,:LABEL\n1,B;A;B;C;A\n2,{}\n3,C\n", many.join(";"));
    let loaded = load(&vec![group(&["A", "A"], &[&file])], 1 << 20, 2, 2);
    assert_eq!(loaded.nodes[0].0, [0, 1, 2]);
    assert_eq!(loaded.nodes[1].0.len(), 501);
    assert_eq!(loaded.nodes[2].0, [0, 2]);
}

/// The usual limits, with `names` bytes for the names.
fn room(names: usize) -> Limits {
    Limits {
        names,
        ..Limits::default()
    }
}

/// What the node stage refuses `groups` with; the load is then given up.
fn refused(
    groups: &Groups,
    piece_bytes: usize,
    end: End,
    work: Work<Collect>,
    limits: Limits,
) -> LoadError {
    refused_indexed(groups, &[], piece_bytes, end, work, limits)
}

fn refused_indexed(
    groups: &Groups,
    asked: &[IndexName],
    piece_bytes: usize,
    end: End,
    work: Work<Collect>,
    limits: Limits,
) -> LoadError {
    let scratch = Scratch::new();
    let path = scratch.0.join("db");
    let load = BulkLoad::begin(&path).unwrap();
    let sources = sources(groups, piece_bytes, end);
    let Err(error) = load_within(&load, sources, asked, work, limits) else {
        panic!("loaded");
    };
    // Every thread has ended and let its handle go unfinished: nothing can be published.
    let given_up = load
        .finish_rows(Vec::new(), &[], &Default::default())
        .unwrap_err()
        .to_string();
    assert!(given_up.contains("given up"), "{given_up}");
    assert!(!path.exists());
    error
}

fn refusal(error: LoadError) -> (String, u64, Reason) {
    let LoadError::Refused(error) = error else {
        panic!("{error}");
    };
    (error.file.display().to_string(), error.line, error.reason)
}

#[test]
fn the_earliest_bad_row_is_reported_whatever_the_threads() {
    let mut rows = String::from("n:int\n");
    for n in 0..60 {
        let bad = [23, 24, 41, 59].contains(&n);
        rows.push_str(if bad { "x\n" } else { "1\n" });
    }
    let groups = vec![
        group(&[], &["n:int\n1\n", &rows[6..]]),
        group(&[], &["m:int\ny\n"]),
    ];
    for round in 0..40 {
        let error = refused(&groups, 1 + round % 7, End::Stop, work(4, 5), room(100));
        let (file, line, reason) = refusal(error);
        assert_eq!((file.as_str(), line), ("g0f1", 24), "{round}");
        assert!(matches!(reason, Reason::Value { .. }), "{reason}");
    }
}

#[test]
fn names_beyond_their_room_are_refused_at_the_row_that_brings_them() {
    // `ab` and `cd` take four bytes; the label of the third row is one too many.
    let groups = vec![group(&[], &["ab:ID,:LABEL\n1,cd\n2,cd\n3,e\n"])];
    for piece_bytes in [1, 100] {
        let (_, line, reason) = refusal(refused(
            &groups,
            piece_bytes,
            End::Stop,
            work(3, 3),
            room(4),
        ));
        assert_eq!(line, 4);
        assert!(matches!(reason, Reason::TooManyNames), "{reason}");
    }
}

#[test]
fn a_node_over_one_mebibyte_is_refused_as_stored_or_as_answered() {
    // Control characters take one byte stored and six in an answer.
    let answered = format!("s\nsmall\n\"{}\"\n", "\u{1}".repeat(200_000));
    // A float takes nine bytes stored and four in an answer.
    let floats = vec!["1"; 130_000].join(";");
    let stored = format!("f:float[]\n1\n{floats}\n");
    // Long, but below both limits.
    let fits = format!("s\n{}\n", "y".repeat(400_000));
    for groups in [answered, stored] {
        let groups = vec![group(&[], &[&groups])];
        let (_, line, reason) = refusal(refused(&groups, 4, End::Stop, work(2, 2), room(100)));
        assert_eq!(line, 3);
        assert!(matches!(reason, Reason::NodeTooLarge), "{reason}");
    }
    let loaded = load(&vec![group(&[], &[&fits])], 4, 2, 2);
    assert_eq!(loaded.nodes.len(), 1);
}

#[test]
fn a_sink_that_fails_or_panics_stops_the_import() {
    let mut rows = String::from("k:ID\n");
    for n in 0..200 {
        rows.push_str(&format!("{n}\n"));
    }
    let groups = vec![group(&[], &[&rows])];
    for panics in [false, true] {
        for (threads, pieces) in [(1, 1), (4, 2), (4, 8)] {
            let mut work = work(threads, pieces);
            for sink in &mut work.sinks {
                sink.fail_at = Some((37, panics));
            }
            let error = refused(&groups, 8, End::Stop, work, room(100));
            match error {
                LoadError::Panicked => assert!(panics),
                LoadError::Sink(error) => {
                    assert!(!panics && error.to_string() == "the sink is full")
                }
                error => panic!("{error}"),
            }
        }
    }
}

#[test]
fn a_read_that_fails_stops_the_import() {
    let groups = vec![group(&[], &["a\n1\n2\n3\n"])];
    let (_, _, reason) = refusal(refused(&groups, 2, End::Fail, work(2, 2), room(100)));
    assert!(matches!(reason, Reason::Io(_)), "{reason}");
}

#[test]
fn an_import_without_a_thread_or_a_piece_is_refused() {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    for work in [work(0, 1), work(1, 0)] {
        let sources = sources(&graph(), 100, End::Stop);
        assert!(load_nodes(&load, sources, &[], work).is_err());
    }
}

/// Limits under which a small row is too large, for tests that read one many times.
fn small(names: usize) -> Limits {
    Limits {
        names,
        record: 2_000,
    }
}

#[test]
fn the_first_refusal_in_a_file_wins_whatever_the_pieces() {
    // Too large as stored, small as answered.
    let large = vec!["1"; 300].join(";");
    let answer = "\u{1}".repeat(400);
    let header = "f:float[],s,:LABEL\n";
    let fine = "1,,a\n";
    let large = format!("{large},,a\n");
    let answer = format!(",\"{answer}\",a\n");
    let bad = "x,,a\n";
    // Two bytes of names are used by `f` and `a`; `bbb` does not fit in three.
    let unnamed = "1,,bbb\n";
    let cases: [(&[&str], u64, &str); 8] = [
        (&[fine, &large, bad], 3, "node"),
        (&[fine, &answer, bad], 3, "node"),
        (&[fine, unnamed, bad], 3, "names"),
        (&[fine, &large, unnamed], 3, "node"),
        (&[fine, unnamed, &large], 3, "names"),
        (&[fine, bad, &large, unnamed], 3, "value"),
        (&[&large, unnamed, bad], 2, "node"),
        (&[unnamed, &large, bad], 2, "names"),
    ];
    for (rows, line, kind) in cases {
        let text = format!("{header}{}", rows.concat());
        let groups = vec![group(&[], &[&text])];
        for piece_bytes in [1, 64, 1 << 10, 1 << 22] {
            let error = refused(&groups, piece_bytes, End::Stop, work(3, 3), small(3));
            let (_, found, reason) = refusal(error);
            let found_kind = match reason {
                Reason::NodeTooLarge => "node",
                Reason::TooManyNames => "names",
                Reason::Value { .. } => "value",
                _ => "other",
            };
            assert_eq!((found, found_kind), (line, kind), "{piece_bytes}: {reason}");
        }
    }
}

#[test]
fn a_reader_that_panics_leaves_a_load_that_can_only_be_given_up() {
    let mut rows = String::from("n:int\n");
    rows.push_str(&"1\n".repeat(50));
    for (threads, pieces) in [(1, 1), (4, 8)] {
        let scratch = Scratch::new();
        let path = scratch.0.join("db");
        let load = BulkLoad::begin(&path).unwrap();
        let sources = sources(&vec![group(&[], &[&rows])], 8, End::Panic);
        let caught = std::panic::catch_unwind(AssertUnwindSafe(|| {
            load_nodes(&load, sources, &[], work(threads, pieces)).map(|_| ())
        }));
        assert!(caught.is_err());
        // The threads have ended: no handle is held, and none was finished.
        let given_up = load
            .finish_rows(Vec::new(), &[], &Default::default())
            .unwrap_err()
            .to_string();
        assert!(given_up.contains("given up"), "{given_up}");
    }
}

#[derive(Default)]
struct Edges {
    /// Edge, type and properties, as they print.
    rows: Vec<(u64, u32, String)>,
    starts: Vec<(u32, String, u64)>,
    ends: Vec<(u32, String, u64)>,
    /// The calls in the order they came, kept also when the load fails.
    events: Events,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Event {
    Row(u64),
    Start(u64),
    End(u64),
    Done,
}

type Events = Arc<Mutex<Vec<Event>>>;

impl Edges {
    fn event(&self, event: Event) {
        self.events.lock().unwrap().push(event);
    }
}

/// The edges of each piece a sink took, and whether the piece was ended. Each row has to come
/// with its two ends, the edges of a piece without a gap and the pieces in file order.
fn pieces(events: &[Event]) -> Vec<(Vec<u64>, bool)> {
    let mut pieces = Vec::new();
    let mut open: Vec<u64> = Vec::new();
    let mut events = events.iter();
    let mut next = 0;
    while let Some(&event) = events.next() {
        match event {
            Event::Row(edge) => {
                assert!(open.last().is_none_or(|last| last + 1 == edge), "{edge}");
                assert!(edge >= next, "{edge} after {next}");
                next = edge + 1;
                assert_eq!(events.next(), Some(&Event::Start(edge)));
                assert_eq!(events.next(), Some(&Event::End(edge)));
                open.push(edge);
            }
            Event::Done => pieces.push((std::mem::take(&mut open), true)),
            event => panic!("{event:?} without its row"),
        }
    }
    if !open.is_empty() {
        pieces.push((open, false));
    }
    pieces
}

impl RelationshipSink for Edges {
    fn relationship(
        &mut self,
        edge: EdgeId,
        ty: RelTypeId,
        props: &PropMap,
    ) -> Result<(), SinkError> {
        let props: Vec<_> = props.iter().map(|(k, v)| (k.get(), v)).collect();
        self.rows.push((edge.get(), ty.get(), format!("{props:?}")));
        self.event(Event::Row(edge.get()));
        Ok(())
    }

    fn start(&mut self, space: SpaceId, id: &str, edge: EdgeId) -> Result<(), SinkError> {
        self.starts.push((space.0, id.to_owned(), edge.get()));
        self.event(Event::Start(edge.get()));
        Ok(())
    }

    fn end(&mut self, space: SpaceId, id: &str, edge: EdgeId) -> Result<(), SinkError> {
        self.ends.push((space.0, id.to_owned(), edge.get()));
        self.event(Event::End(edge.get()));
        Ok(())
    }

    fn piece_done(&mut self) -> Result<(), SinkError> {
        self.event(Event::Done);
        Ok(())
    }
}

/// Loads one node, `name:ID` being its only property, and then the relationship files.
fn relationships(
    files: &[&str],
    piece_bytes: usize,
    threads: usize,
    limits: Limits,
    events: &[Events],
) -> Result<(Vec<String>, Vec<String>, Edges), LoadError> {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    let node = vec![group(&[], &["name:ID\na\n"])];
    let source = sources(&node, 100, End::Stop);
    let nodes = load_within(&load, source, &[], work(1, 1), limits)?;
    let options = Options {
        piece_bytes,
        ..Options::default()
    };
    let files = files.iter().enumerate().map(|(at, text)| {
        let name: Arc<Path> = Path::new(&format!("r{at}")).into();
        let text = io::Cursor::new(text.as_bytes().to_vec());
        (name, Text(text, End::Stop))
    });
    let kind = GroupKind::Relationships { rel_type: None };
    let source = Source::new(files.collect(), kind, options, &mut Spaces::default()).unwrap();
    let work = Work {
        pieces: threads + 1,
        sinks: events[..threads]
            .iter()
            .map(|events| Edges {
                events: Arc::clone(events),
                ..Edges::default()
            })
            .collect(),
        cancel: Default::default(),
        rows: Default::default(),
    };
    let loaded = load_relationships(&nodes, vec![source], work)?;
    let mut all = Edges::default();
    for sink in loaded.sinks {
        all.rows.extend(sink.rows);
        all.starts.extend(sink.starts);
        all.ends.extend(sink.ends);
    }
    all.rows.sort_unstable();
    all.starts.sort_unstable_by_key(|end| end.2);
    all.ends.sort_unstable_by_key(|end| end.2);
    let owned = |names: &Names| names.iter().map(str::to_owned).collect();
    assert_eq!(loaded.places.count(), all.rows.len() as u64);
    Ok((owned(&loaded.types), owned(&loaded.prop_keys), all))
}

#[test]
fn relationships_get_ids_and_names_in_file_order_whatever_the_threads() {
    let files = [
        ":START_ID,:END_ID,:TYPE,w:int,name\na,b,R,1,\nb,c,S,,x\n",
        "c,a,R,2,y\n",
    ];
    for (piece_bytes, threads) in [(1 << 20, 1), (1, 4), (12, 3)] {
        let events: Vec<Events> = (0..threads).map(|_| Events::default()).collect();
        let loaded = relationships(&files, piece_bytes, threads, room(100), &events);
        let (types, keys, edges) = loaded.unwrap();
        assert_eq!(types, ["R", "S"]);
        // The nodes' keys come first.
        assert_eq!(keys, ["name", "w"]);
        let values: Vec<_> = edges.rows.iter().map(|row| (row.0, row.1)).collect();
        assert_eq!(values, [(0, 0), (1, 1), (2, 0)]);
        assert_eq!(edges.rows[2].2, "[(0, Str(\"y\")), (1, Int(2))]");
        let ids = |ends: &[(u32, String, u64)]| {
            let ids: Vec<_> = ends.iter().map(|end| end.1.clone()).collect();
            ids.concat()
        };
        assert_eq!(
            (ids(&edges.starts), ids(&edges.ends)),
            ("abc".into(), "bca".into())
        );
        let mut taken = Vec::new();
        for events in &events {
            for (edges, done) in pieces(&events.lock().unwrap()) {
                assert!(done && !edges.is_empty());
                taken.extend(edges);
            }
        }
        taken.sort_unstable();
        assert_eq!(taken, [0, 1, 2]);
    }
}

#[test]
fn a_relationship_that_is_refused_is_the_first_in_the_files() {
    let answered = "\u{1}".repeat(400);
    let stored = vec!["1"; 300].join(";");
    let header = ":START_ID,:END_ID,:TYPE,f:float[],s\n";
    let fine = "a,a,R,,\n";
    let large = format!("a,a,R,{stored},\n");
    let answer = format!("a,a,R,,\"{answered}\"\n");
    let bad = "a,a,R,x,\n";
    // Five bytes, where one is left after the node's names, `R`, `f` and `s`.
    let unnamed = "a,a,Other,,\n";
    let cases: [(&[&str], u64, &str); 6] = [
        (&[bad, fine], 2, "other"),
        (&[fine, &large, bad], 3, "size"),
        (&[fine, &answer, bad], 3, "size"),
        (&[fine, unnamed, bad], 3, "names"),
        (&[fine, &large, unnamed], 3, "size"),
        (&[fine, unnamed, &large], 3, "names"),
    ];
    for (rows, line, kind) in cases {
        let text = format!("{header}{}", rows.concat());
        for piece_bytes in [1, 1 << 22] {
            // One thread: nothing after the refused piece reaches the sink.
            let events = [Events::default()];
            let error = relationships(&[&text], piece_bytes, 1, small(8), &events)
                .err()
                .unwrap();
            // The rows before the refused one; their piece is ended only if it is not the
            // refused one.
            let before: Vec<_> = (0..line - 2).collect();
            let expected = match (before.is_empty(), piece_bytes) {
                (true, _) => Vec::new(),
                (false, 1) => vec![(before, true)],
                (false, _) => vec![(before, false)],
            };
            assert_eq!(
                pieces(&events[0].lock().unwrap()),
                expected,
                "{piece_bytes} {text}"
            );
            let (file, found, reason) = refusal(error);
            let found_kind = match reason {
                Reason::RelationshipTooLarge => "size",
                Reason::TooManyNames => "names",
                _ => "other",
            };
            assert_eq!(
                (file.as_str(), found, found_kind),
                ("r0", line, kind),
                "{reason}"
            );
        }
    }
}

#[test]
fn indexes_get_a_key_for_each_node_that_has_both_names() {
    let asked = indexes(&[
        ("B", "age"),
        ("Person", "name"),
        ("Zed", "nothing"),
        ("A", "plain"),
        ("Person", "age"),
        ("B", "name"),
    ]);
    let loaded = load_indexed(&graph(), &asked, 1 << 20, 1, 1);
    // What only an index names comes after all that the files name.
    assert_eq!(loaded.label_names, ["Person", "B", "A", "C", "Zed"]);
    assert_eq!(loaded.prop_names.last().unwrap(), "nothing");
    assert_eq!(
        loaded.indexes,
        [(1, 2), (0, 0), (4, 6), (2, 5), (0, 2), (1, 0)]
    );
    let mut expected = 0;
    for (number, &(label, prop)) in (0_u32..).zip(&loaded.indexes) {
        let has = |node: &&Record| node.0.contains(&label) && node.1.iter().any(|p| p.0 == prop);
        let nodes = loaded.nodes.iter().filter(has).count();
        let of = |key: &&Vec<u8>| key.starts_with(&number.to_be_bytes());
        assert_eq!(loaded.keys.iter().filter(of).count(), nodes, "{number}");
        assert_eq!(nodes == 0, number == 2, "{number}");
        expected += nodes;
    }
    assert_eq!(loaded.keys.len(), expected);
    for (piece_bytes, threads, pieces) in [(1, 4, 6), (30, 3, 1), (100, 8, 2)] {
        let again = load_indexed(&graph(), &asked, piece_bytes, threads, pieces);
        assert_eq!(again, loaded, "{piece_bytes} {threads} {pieces}");
    }
}

#[test]
fn a_value_no_index_can_hold_is_refused_at_its_column() {
    let long = "x".repeat(3000);
    // A node without the label keeps what no index could hold.
    let free = "1,a;b,,f,\n";
    let fine = "2,,s,k,L\n";
    let list = "3,a;b,,t,L\n";
    let text = format!("4,,{long},t,L\n");
    let id = format!("5,,,{long},L\n");
    let asked = indexes(&[("L", "tags"), ("L", "s"), ("L", "key")]);
    let cases = [
        (list.to_owned(), "tags:string[]", "not indexable"),
        (text, "s", "exceeds"),
        (id, "key:ID", "exceeds"),
    ];
    for (row, column, what) in cases {
        let first = format!("n:int,tags:string[],s,key:ID,:LABEL\n{free}{fine}");
        let second = format!("{row}x,,,,\n");
        let groups = vec![group(&[], &[&first, &second])];
        for (piece_bytes, threads) in [(1, 1), (1, 3), (64, 3), (1 << 22, 1), (1 << 22, 3)] {
            let error = refused_indexed(
                &groups,
                &asked,
                piece_bytes,
                End::Stop,
                work(threads, 3),
                room(100),
            );
            let LoadError::Refused(error) = error else {
                panic!("{error}");
            };
            assert_eq!(error.file, Path::new("g0f1").into());
            assert_eq!((error.file_index, error.line), (1, 1));
            assert_eq!(error.column.as_deref(), Some(column));
            let reason = error.reason.to_string();
            assert!(
                reason.contains("cannot be indexed") && reason.contains(what),
                "{reason}"
            );
        }
    }
}

#[test]
fn an_index_that_cannot_be_is_refused_before_anything_is_loaded() {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    for (asked, what) in [
        (indexes(&[("L", "order")]), "order"),
        (indexes(&[("a b", "p")]), "a b"),
        (
            indexes(&[("L", "p"), ("M", "p"), ("L", "p")]),
            ":L(p): asked for twice",
        ),
    ] {
        let sources = sources(&graph(), 100, End::Stop);
        let Err(error) = load_nodes(&load, sources, &asked, work(1, 1)) else {
            panic!("loaded");
        };
        assert!(matches!(error, LoadError::Index { .. }), "{error}");
        assert!(error.to_string().contains(what), "{error}");
    }
    // Nothing was begun, so the load can still be used.
    load.finish_rows(Vec::new(), &[], &Default::default())
        .unwrap();
}

#[test]
fn names_only_an_index_uses_come_after_those_of_the_relationships() {
    // `name`, `R`, `w`, `Zed` and `only` take 13 of the 16 bytes.
    for (last, fits) in [("abc", true), ("abcd", false)] {
        let scratch = Scratch::new();
        let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
        let node = vec![group(&[], &["name:ID\na\n"])];
        let asked = indexes(&[("Zed", "only"), ("Zed", "w"), ("Zed", last)]);
        let loaded = load_within(
            &load,
            sources(&node, 100, End::Stop),
            &asked,
            work(1, 1),
            room(16),
        );
        let mut nodes = loaded.unwrap();
        let text = ":START_ID,:END_ID,:TYPE,w:int\na,a,R,1\n";
        let file = (
            Path::new("r").into(),
            Text(io::Cursor::new(text.into()), End::Stop),
        );
        let kind = GroupKind::Relationships { rel_type: None };
        let options = Options::default();
        let source = Source::new(vec![file], kind, options, &mut Spaces::default()).unwrap();
        let edges = Work {
            pieces: 1,
            sinks: vec![Edges::default()],
            cancel: Default::default(),
            rows: Default::default(),
        };
        let mut relationships = load_relationships(&nodes, vec![source], edges).unwrap();
        let named = name_indexes(&mut nodes, &mut relationships);
        if !fits {
            let error = named.unwrap_err().to_string();
            assert!(error.contains("64 MiB"), "{error}");
            continue;
        }
        let ids = [2, 1, 3].map(|prop| (LabelId(0), PropKeyId(prop)));
        assert_eq!(named.unwrap(), ids);
        let keys: Vec<_> = relationships.prop_keys.iter().collect();
        assert_eq!(keys, ["name", "w", "only", "abc"]);
    }
}

#[test]
fn a_sink_that_cannot_take_a_key_stops_the_import() {
    let mut work = work(2, 2);
    for sink in &mut work.sinks {
        sink.fail_keys = true;
    }
    let asked = indexes(&[("Person", "name")]);
    let error = refused_indexed(&graph(), &asked, 8, End::Stop, work, room(100));
    let LoadError::Sink(error) = error else {
        panic!("{error}");
    };
    assert_eq!(error.to_string(), "no room for keys");
}
