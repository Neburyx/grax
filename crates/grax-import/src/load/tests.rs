use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_storage::{BulkLoad, Database, DictKind};

use super::nodes::load_within;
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
}

/// The groups of an import, each with its labels and its files.
type Groups = Vec<(Vec<String>, Vec<String>)>;

struct Text(io::Cursor<Vec<u8>>, bool);

impl Read for Text {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.0.read(buf)? {
            0 if self.1 => Err(io::Error::other("the disk went away")),
            read => Ok(read),
        }
    }
}

fn sources(groups: &Groups, piece_bytes: usize, breaks: bool) -> Vec<Source<Text>> {
    let mut spaces = Spaces::default();
    let options = Options {
        piece_bytes,
        ..Options::default()
    };
    let source = |(at, (labels, files)): (usize, &(Vec<String>, Vec<String>))| {
        let files = files.iter().enumerate().map(|(file, text)| {
            let name: Arc<Path> = Path::new(&format!("g{at}f{file}")).into();
            let text = io::Cursor::new(text.clone().into_bytes());
            (name, Text(text, breaks))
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

/// Every node of the loaded database, and what the sinks took, in node order.
type Loaded = (
    Vec<(Vec<String>, Vec<(String, String)>)>,
    Vec<(u32, String, u64)>,
);

fn load(groups: &Groups, piece_bytes: usize, threads: usize, pieces: usize) -> Loaded {
    let scratch = Scratch::new();
    let path = scratch.0.join("db");
    let load = BulkLoad::begin(&path).unwrap();
    let sources = sources(groups, piece_bytes, false);
    let nodes = load_nodes(&load, sources, work(threads, pieces)).unwrap();
    let mut ids: Vec<_> = nodes.sinks.iter().flat_map(|s| s.ids.clone()).collect();
    ids.sort_unstable_by_key(|id| id.2);
    let mut labels: Vec<_> = nodes.sinks.iter().flat_map(|s| s.labels.clone()).collect();
    labels.sort_unstable();
    let label_names: Vec<&str> = nodes.labels.iter().collect();
    let prop_names: Vec<&str> = nodes.prop_keys.iter().collect();
    let mut stretches = nodes.stretches;
    let rows = load.rows().unwrap();
    stretches.push(rows.names(DictKind::Label, &label_names).unwrap());
    stretches.push(rows.names(DictKind::PropKey, &prop_names).unwrap());
    let mut index = rows.label_index().unwrap();
    for (label, node) in labels {
        index.push(LabelId(label), NodeId(node)).unwrap();
    }
    stretches.push(index.finish().unwrap());
    let count = nodes.places.count();
    load.finish_rows(stretches, &[]).unwrap();

    let database = Database::open(&path).unwrap();
    let read = |id| {
        let node = database.node(NodeId(id)).unwrap().unwrap();
        let label = |l: &LabelId| label_names[l.get() as usize].to_owned();
        // Values are compared as they print.
        let prop = |(k, v): (&PropKeyId, &Value)| {
            (prop_names[k.get() as usize].to_owned(), format!("{v:?}"))
        };
        (
            node.labels.iter().map(label).collect(),
            node.props.iter().map(prop).collect(),
        )
    };
    let found = (0..count).map(read).collect();
    assert!(database.node(NodeId(count)).unwrap().is_none());
    (found, ids)
}

#[test]
fn nodes_and_names_follow_the_files_whatever_the_threads() {
    let (nodes, ids) = load(&graph(), 1 << 20, 1, 1);
    assert_eq!(nodes.len(), 47);
    let shown = |value: Value| format!("{value:?}");
    let text = |s: &str| Value::Str(s.to_owned());
    // Names take their ids in the order of first use, so does the order within a node.
    assert_eq!(nodes[2].0, ["Person", "B", "A"]);
    assert_eq!(
        nodes[1].1,
        [
            ("name".to_owned(), shown(text("n1"))),
            (
                "tags".to_owned(),
                shown(Value::List(vec![text("t1"), text("u")]))
            ),
            ("age".to_owned(), shown(Value::Int(1))),
        ]
    );
    let plain = vec![("plain".to_owned(), shown(text("p")))];
    assert_eq!(nodes[45], (vec!["A".to_owned()], plain));
    assert_eq!(ids.len(), 45);
    assert_eq!(ids[0], (0, "n0".to_owned(), 0));
    assert_eq!(ids[42], (1, "n0".to_owned(), 42));
    for (piece_bytes, threads, pieces) in [(1, 4, 6), (30, 3, 1), (100, 8, 2), (1, 2, 40)] {
        let again = load(&graph(), piece_bytes, threads, pieces);
        assert_eq!(
            again,
            (nodes.clone(), ids.clone()),
            "{piece_bytes} {threads} {pieces}"
        );
    }
}

/// What the node stage refuses `groups` with; the load is then given up.
fn refused(
    groups: &Groups,
    piece_bytes: usize,
    breaks: bool,
    work: Work<Collect>,
    name_room: usize,
) -> LoadError {
    let scratch = Scratch::new();
    let path = scratch.0.join("db");
    let load = BulkLoad::begin(&path).unwrap();
    let sources = sources(groups, piece_bytes, breaks);
    let Err(error) = load_within(&load, sources, work, name_room) else {
        panic!("loaded");
    };
    // Every thread has ended and let its handle go unfinished: nothing can be published.
    let given_up = load.finish_rows(Vec::new(), &[]).unwrap_err().to_string();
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
        let error = refused(&groups, 1 + round % 7, false, work(4, 5), 100);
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
        let (_, line, reason) = refusal(refused(&groups, piece_bytes, false, work(3, 3), 4));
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
        let (_, line, reason) = refusal(refused(&groups, 4, false, work(2, 2), 100));
        assert_eq!(line, 3);
        assert!(matches!(reason, Reason::NodeTooLarge), "{reason}");
    }
    assert_eq!(load(&vec![group(&[], &[&fits])], 4, 2, 2).0.len(), 1);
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
            let error = refused(&groups, 8, false, work, 100);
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
    let (_, _, reason) = refusal(refused(&groups, 2, true, work(2, 2), 100));
    assert!(matches!(reason, Reason::Io(_)), "{reason}");
}

#[test]
fn an_import_without_a_thread_or_a_piece_is_refused() {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    for work in [work(0, 1), work(1, 0)] {
        let sources = sources(&graph(), 100, false);
        assert!(load_nodes(&load, sources, work).is_err());
    }
}
