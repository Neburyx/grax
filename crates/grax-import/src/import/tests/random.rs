//! Graphs drawn from a seed. An import's database holds, row for row, what the ordinary writes
//! make of the same graph, however it was cut and on however many threads, and goes on as that
//! one does. `GRAX_SEED=n` runs the graph of one seed alone.

use std::fmt::Debug;

use super::*;

/// Each family's name and its rows in key order.
type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// The most of each, so that a range of edge ids, a piece and a sort file are all crossed.
#[derive(Clone, Copy)]
struct Size {
    nodes: u64,
    edges: u64,
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit.max(1)
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len() as u64) as usize]
    }

    fn list(&mut self, item: fn(&mut Self) -> Value) -> Value {
        // Now and then more than one record of a sort holds.
        let length = match self.one_in(400) {
            true => 9_000 + self.below(4_000),
            false => 1 + self.below(4),
        };
        Value::List((0..length).map(|_| item(self)).collect())
    }

    /// A value of the column's type, often one that others have too.
    fn value(&mut self, column: &str) -> Value {
        let int = |limit: i64| {
            move |random: &mut Self| {
                let drawn = random.below(2 * limit as u64) as i64;
                Value::Int(drawn - limit)
            }
        };
        match column {
            "k" => {
                let extremes = [i32::MIN.into(), i32::MAX.into()];
                Value::Int(self.pick(&[0, 1, 2, 3, -1, extremes[0], extremes[1]]))
            }
            "s" => Value::Str(self.text()),
            "f" => Value::Float(self.pick(&[0.0, -0.0, 1.0, 2.5, -1e300])),
            "b" => Value::Bool(self.one_in(2)),
            "tiny" => int(128)(self),
            "sh" => int(32_768)(self),
            "c" => Value::Str(self.pick(&["a", ",", "\"", " ", "é"]).to_owned()),
            "l" => Value::Int(self.next() as i64),
            "d" => Value::Float(self.below(1 << 20) as f64 / 64.0),
            "ints" => self.list(|random| Value::Int(random.below(100) as i64)),
            "strs" => self.list(|random| Value::Str(format!("i {}", random.below(9)))),
            "flags" => self.list(|random| Value::Bool(random.one_in(2))),
            "reals" | "floats" => self.list(|random| Value::Float(random.below(8) as f64 / 4.0)),
            "bytes" => self.list(|random| Value::Int(random.below(128) as i64)),
            "shorts" | "longs" => self.list(|random| Value::Int(-(random.below(999) as i64))),
            "chars" => self.list(|random| Value::Str(random.pick(&["x", ",", "é"]).to_owned())),
            other => panic!("no column {other}"),
        }
    }

    fn text(&mut self) -> String {
        match self.below(8) {
            0 => String::new(),
            1 => "a,b \"c\" ".to_owned(),
            2 => "é".repeat(self.below(100) as usize),
            3 => format!("own {}", self.next()),
            _ => format!("v{}", self.below(5)),
        }
    }

    /// `often` says, for each column, in how many rows of eight it has a value.
    fn props(&mut self, often: &[u64]) -> Props {
        let columns = COLUMNS.iter().zip(often);
        columns
            .filter_map(|(&(name, _), &often)| match self.below(8) < often {
                true => Some((name, self.value(name))),
                false => None,
            })
            .collect()
    }

    fn labels(&mut self) -> Vec<&'static str> {
        let mut labels: Vec<_> = LABELS.into_iter().filter(|_| self.one_in(3)).collect();
        if self.one_in(2) {
            labels.reverse();
        }
        labels
    }

    fn graph(&mut self, size: Size) -> Graph {
        let often: Vec<_> = COLUMNS
            .iter()
            .map(|_| self.pick(&[0, 0, 1, 4, 8]))
            .collect();
        let count = 1 + self.below(size.nodes);
        let nodes: Vec<_> = (0..count)
            .map(|_| (self.labels(), self.props(&often)))
            .collect();
        let hub = self.below(count);
        let edges = match self.one_in(8) {
            true => 0,
            false => 1 + self.below(size.edges),
        };
        let edges = (0..edges)
            .map(|_| {
                let (from, to) = (self.below(count), self.below(count));
                let (from, to) = match self.below(8) {
                    0 => (hub, to),
                    1 => (from, hub),
                    2 => (from, from),
                    // Many edges between the same two.
                    3 => (hub, count - 1),
                    _ => (from, to),
                };
                (from, to, self.pick(&TYPES), self.props(&often))
            })
            .collect();
        Graph { nodes, edges }
    }

    fn indexes(&mut self) -> Vec<(&'static str, &'static str)> {
        let mut indexes: Vec<_> = INDEXES.into_iter().filter(|_| self.one_in(2)).collect();
        if self.one_in(2) {
            indexes.reverse();
        }
        indexes
    }
}

/// Every row of a closed database but its own identity and the number of its commits, which
/// the ordinary writes make many of.
pub(super) fn rows(path: &Path) -> Rows {
    let mut rows = Database::closed_store_rows_for_test(path).unwrap();
    for (family, rows) in &mut rows {
        if *family == "meta" {
            rows.retain(|(key, _)| key != b"uuid" && key != b"commit_seq");
        }
    }
    rows
}

/// Names the first row that differs, not the whole of two databases.
pub(super) fn assert_rows(found: &Rows, expected: &Rows, case: &str) {
    for ((family, found), (other, expected)) in found.iter().zip(expected) {
        assert_eq!(family, other, "{case}");
        for (found, expected) in found.iter().zip(expected) {
            assert_eq!(found, expected, "{case}: {family}");
        }
        assert_eq!(found.len(), expected.len(), "{case}: {family}");
    }
    assert_eq!(found.len(), expected.len(), "{case}");
}

/// The same writes to both databases, drawn from `random`: each has to answer them alike.
fn live(random: &mut Random, databases: [&Database; 2], graph: &Graph) {
    let both = |act: &dyn Fn(&Database) -> String| {
        let [first, second] = databases.map(act);
        assert_eq!(first, second);
    };
    fn said<T: Debug, E: Debug>(done: Result<T, E>) -> String {
        format!("{done:?}")
    }
    let names = databases.map(|database| {
        let txn = database.begin_write().unwrap();
        let labels = LABELS.map(|name| txn.intern_label(name).unwrap());
        let types = TYPES.map(|name| txn.intern_reltype(name).unwrap());
        let keys = COLUMNS.map(|(name, _)| txn.intern_propkey(name).unwrap());
        let unused = txn.intern_propkey("unused").unwrap();
        txn.commit().unwrap();
        (labels, types, keys, unused)
    });
    assert_eq!(names[0], names[1]);
    let (labels, types, keys, _) = names[0];
    let mut nodes = graph.nodes.len() as u64;
    let mut edges = graph.edges.len() as u64;
    for _ in 0..80 {
        // One past the last, so that writes to nothing are answered too.
        let node = NodeId(random.below(nodes + 1));
        let edge = EdgeId(random.below(edges + 1));
        let column = random.below(COLUMNS.len() as u64) as usize;
        let (key, value) = (keys[column], random.value(COLUMNS[column].0));
        let label = random.pick(&labels);
        match random.below(9) {
            0 => {
                let props = PropMap::from([(key, value)]);
                both(&|db| said(db.create_node(vec![label], props.clone())));
                nodes += 1;
            }
            1 => {
                let to = NodeId(random.below(nodes));
                let ty = random.pick(&types);
                let props = PropMap::from([(key, value)]);
                both(&|db| said(db.create_edge(node, to, ty, props.clone())));
                edges += 1;
            }
            2 => both(&|db| said(db.set_node_prop(node, key, value.clone()))),
            3 => both(&|db| said(db.remove_node_prop(node, key))),
            4 => both(&|db| said(db.set_edge_prop(edge, key, value.clone()))),
            5 => both(&|db| said(db.add_label(node, label))),
            6 => both(&|db| said(db.remove_label(node, label))),
            7 => both(&|db| said(db.delete_edge(edge))),
            _ => both(&|db| said(db.detach_delete(node))),
        }
    }
    let segment = 1 + random.below(300);
    let run = |database: &Database, job| {
        while database.run_index_job_segment(job, segment).unwrap() == SegmentOutcome::Progressed {}
    };
    for _ in 0..4 {
        let (label, property) = random.pick(&INDEXES);
        let label = labels[LABELS.iter().position(|&l| l == label).unwrap()];
        let column = COLUMNS.iter().position(|&(name, _)| name == property);
        let prop = column.map_or(names[0].3, |column| keys[column]);
        let drop = random.one_in(2);
        both(&|database| {
            let job = match drop {
                true => database.drop_index(label, prop),
                false => database.create_index(label, prop),
            };
            if let Ok(job) = job {
                run(database, job);
            }
            said(job)
        });
    }
    for database in databases {
        database.maintain().unwrap();
        database.verify_consistency_for_test().unwrap();
    }
}

/// Says which seed to give by hand, if the test fails on it.
struct Seed(u64);

impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("failed with seed {0}: run again with GRAX_SEED={0}", self.0);
        }
    }
}

/// Lines of relationships that no import can take, for a file of `graph`, and how they are to
/// be listed. Each has the type and properties of an edge above it, so that no name is new.
fn bad_rows(random: &mut Random, graph: &Graph) -> (Vec<(usize, String)>, Vec<String>) {
    let edges = graph.edges.len();
    let mut at = Vec::new();
    for _ in 0..random.below(12) {
        if edges > 0 {
            at.push(1 + random.below(edges as u64) as usize);
        }
    }
    // Now and then so many together that a whole range of edges has none left.
    if edges > 0 && random.one_in(3) {
        let together = 1 + random.below(edges as u64) as usize;
        at.extend(std::iter::repeat_n(together, 2_100));
    }
    at.sort_unstable();
    let mut listed = Vec::new();
    let lines = at.iter().enumerate().map(|(before, &at)| {
        let (from, to, ty, props) = &graph.edges[random.below(at as u64) as usize];
        let (mut from, mut to) = (format!("n{from}"), format!("n{to}"));
        let gone = format!("n{}", graph.nodes.len() as u64 + random.below(3));
        let kind = match random.below(3) {
            0 => {
                from = gone.clone();
                format!("missing-start\t\t{gone}")
            }
            1 => {
                to = gone.clone();
                format!("missing-end\t\t{gone}")
            }
            _ => {
                (from, to) = (gone.clone(), "nobody".to_owned());
                format!("missing-both\t\t{gone}\t\tnobody")
            }
        };
        // Below the header, the edges and the bad rows before it.
        listed.push(format!("{}\t{kind}", 2 + at + before));
        (at, format!("{from},{to},{ty},{}", cells(props)))
    });
    (lines.collect(), listed)
}

/// Lines of nodes whose id an earlier line has, for a file of `graph`, and how they are to be
/// listed. Each has the labels and properties of a node above it, so that no name is new.
fn twice_rows(random: &mut Random, graph: &Graph) -> (Vec<(usize, String)>, Vec<String>) {
    let nodes = graph.nodes.len();
    let mut at = Vec::new();
    for _ in 0..random.below(8) {
        if nodes > 0 {
            at.push(1 + random.below(nodes as u64) as usize);
        }
    }
    // Now and then so many together that whole pieces have no node left.
    if nodes > 0 && random.one_in(3) {
        let together = 1 + random.below(nodes as u64) as usize;
        at.extend(std::iter::repeat_n(together, 1_500));
    }
    at.sort_unstable();
    let mut listed = Vec::new();
    let lines = at.iter().enumerate().map(|(before, &ahead)| {
        let first = random.below(ahead as u64) as usize;
        let (labels, props) = &graph.nodes[random.below(ahead as u64) as usize];
        // Below the header and the lines before them.
        let line = 2 + ahead + before;
        let first_line = 2 + first + at.partition_point(|&a| a <= first);
        listed.push(format!("{line}\tduplicate-node\t\tn{first}\t{first_line}"));
        let mut labels = labels.clone();
        // One that no other row has: it must not reach the database.
        if random.one_in(4) {
            labels.push("OfTheDuplicate");
        }
        let line = format!("n{first},{},{}", labels.join(";"), cells(props));
        (ahead, line)
    });
    (lines.collect(), listed)
}

fn check(seed: u64, size: Size, least: usize) {
    let _seed = Seed(seed);
    let mut random = Random(seed);
    let graph = random.graph(size);
    let indexes = random.indexes();
    let scratch = Scratch::new();
    let normal = scratch.0.join("normal");
    drop(written_normally(&normal, &graph, &indexes));
    let expected = rows(&normal);
    let cancel = CancellationToken::new();
    let cut = (
        random.pick(&[4 << 10, 64 << 10]),
        random.pick(&[64, 1 << 10]),
    );
    let (bad, listed) = bad_rows(&mut random, &graph);
    let (twice, listed_twice) = twice_rows(&mut random, &graph);
    let tolerance = (bad.len() + twice.len()) as u64;
    let one_skips = random.one_in(2);
    for (case, threads, memory, skipping) in [
        ("one", 1, 1600 << 20, one_skips),
        ("several", 5, 1600 << 20, true),
        // The list of what is left out, and the joins its part of that.
        (
            "least",
            5,
            least + 16 * (bad.len() + twice.len()) + (2 << 20),
            true,
        ),
    ] {
        let report = scratch.0.join(format!("{case}.report"));
        let skip = skipping.then(|| Skip {
            duplicate_nodes: true,
            bad_relationships: true,
            tolerance,
            report: report.clone(),
        });
        let settings = ImportSettings {
            skip: skip.as_ref(),
            ..settings(memory, threads, &cancel, &|_| {})
        };
        let extra: (&[_], &[_]) = match skipping {
            true => (&twice, &bad),
            false => (&[], &[]),
        };
        let imported = scratch.import_cut(&graph, extra, case, &indexes, &settings, cut);
        let imported = imported.unwrap_or_else(|error| panic!("{case}: {error}"));
        assert_eq!(imported.relationships, graph.edges.len() as u64, "{case}");
        assert_rows(&rows(&scratch.0.join(case)), &expected, case);
        if skipping {
            let mut lines = fs::read_to_string(&report).unwrap();
            for file in ["nodes", "edges"] {
                let file = scratch.0.join(format!("{case}-{file}.csv"));
                lines = lines.replace(&format!("{}\t", file.display()), "");
            }
            let found: Vec<_> = lines.lines().collect();
            let expected: Vec<_> = listed_twice.iter().chain(&listed).collect();
            assert_eq!(found, expected, "{case}");
            let skipped = imported.skipped.unwrap();
            assert_eq!(skipped.duplicate_nodes, twice.len() as u64, "{case}");
            assert_eq!(skipped.relationships, bad.len() as u64, "{case}");
            assert_eq!(imported.nodes, graph.nodes.len() as u64, "{case}");
        }
    }

    let loaded = scratch.0.join("least");
    // A backup is not written through a link, which a temporary folder can be.
    let copy = fs::canonicalize(&scratch.0).unwrap().join("copy");
    {
        let [normal, loaded] = [&normal, &loaded].map(|path| Database::open(path).unwrap());
        live(&mut random, [&normal, &loaded], &graph);
        loaded.backup(&copy).unwrap();
    }
    let expected = rows(&normal);
    assert_rows(&rows(&loaded), &expected, "after life");
    assert_rows(&rows(&copy), &expected, "the copy");
    let copy = Database::open(&copy).unwrap();
    copy.verify_consistency_for_test().unwrap();
}

fn check_each(seeds: std::ops::Range<u64>, size: Size) {
    let given = std::env::var("GRAX_SEED").ok();
    let given = given.map(|seed| seed.parse().expect("GRAX_SEED is a number"));
    let seeds = given.map_or(seeds, |seed| seed..seed + 1);
    let least = least_memory(&Scratch::new());
    seeds.for_each(|seed| check(seed, size, least));
}

#[test]
fn random_graphs_are_imported_as_they_are_written_normally() {
    let size = Size {
        nodes: 400,
        edges: 4_000,
    };
    check_each(0..6, size);
}

#[test]
#[ignore = "many and larger graphs"]
fn many_random_graphs_are_imported_as_they_are_written_normally() {
    let size = Size {
        nodes: 3_000,
        edges: 30_000,
    };
    check_each(100..108, size);
}
