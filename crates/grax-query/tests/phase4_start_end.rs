//! Which end of a one-relationship pattern the scan starts from, when a filter is on the end with
//! more nodes.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use grax_core::{LabelId, MemoryGovernor, NodeId, PropMap, RowBatch, Value};
use grax_query::{execute_chunked_into_sink, parse_statement, prepare_statement, Caps, ChunkSink};
use grax_storage::{Database, IndexReadProduct, QueryReadProduct, RefCatalog, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::NoProfile;

const GENRE: &str = "MATCH (t:Title)-[:OF]->(g:Genre)";

#[derive(Default)]
struct Rows(Vec<String>);

impl ChunkSink for Rows {
    fn columns(&mut self, _: Vec<String>) {}

    fn batch(&mut self, batch: RowBatch) {
        self.0
            .extend(batch.rows().iter().map(|row| format!("{row:?}")));
    }
}

/// A database made by `fill`, given to `check`.
fn with_graph(name: &str, fill: impl FnOnce(&WriteTxn<'_>), check: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    fill(&write);
    write.commit().unwrap();
    check(db);
    owned.close().unwrap();
}

fn nodes(write: &WriteTxn<'_>, label: &str, count: i64) -> Vec<NodeId> {
    let label = write.intern_label(label).unwrap();
    let year = write.intern_propkey("year").unwrap();
    let kind = write.intern_propkey("kind").unwrap();
    (0..count)
        .map(|i| {
            let name = if i % 10 == 0 { "movie" } else { "short" };
            let props = PropMap::from([
                (year, Value::Int(1990 + i % 30)),
                (kind, Value::Str(name.into())),
            ]);
            write.create_node(vec![label], props).unwrap()
        })
        .collect()
}

fn connect(write: &WriteTxn<'_>, from: NodeId, to: NodeId) {
    let ty = write.intern_reltype("OF").unwrap();
    write.create_edge(from, to, ty, PropMap::new()).unwrap();
}

/// Three genres and 100 titles, each title in two.
fn titles_and_genres(write: &WriteTxn<'_>) {
    let genres = nodes(write, "Genre", 3);
    for (i, title) in nodes(write, "Title", 100).into_iter().enumerate() {
        connect(write, title, genres[i % 3]);
        connect(write, title, genres[(i + 1) % 3]);
    }
}

/// The label the plan of `src` scans first.
fn start<R: QueryReadProduct>(view: &R, src: &str) -> String {
    let prepared = prepare_statement(&parse_statement(src).unwrap(), view).unwrap();
    let plan = format!("{:?}", prepared.physical);
    let scan = &plan[plan.find("LabelScan").expect("a label scan")..];
    let id = &scan[scan.find("LabelId(").unwrap() + "LabelId(".len()..];
    let id = LabelId(id[..id.find(')').unwrap()].parse().unwrap());
    let catalog = RefCatalog::new(view);
    grax_storage::Catalog::label_name(&catalog, id)
        .unwrap()
        .unwrap()
}

fn answer(db: &Database, src: &str) -> Vec<String> {
    let view = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parse_statement(src).unwrap(), &view).unwrap();
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let governor = MemoryGovernor::new(1 << 24);
    let params = HashMap::from([("kind".to_owned(), Value::Str("movie".into()))]);
    let mut rows = Rows::default();
    execute_chunked_into_sink(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &RefCatalog::new(&view),
        &params,
        db.database_id(),
        &governor,
        Caps::default(),
        None,
        NonZeroUsize::MIN,
        &NoProfile,
        &mut rows,
    )
    .unwrap();
    rows.0.sort();
    rows.0
}

#[test]
fn a_filter_that_keeps_few_moves_the_start_and_keeps_the_answer() {
    with_graph("start-end-moves", titles_and_genres, |db| {
        let view = db.snapshot_read().unwrap();
        for filter in [
            "WHERE t.kind = 'movie'",
            "WHERE t.kind = $kind AND t.year >= 2000",
            "WHERE 'movie' = t.kind AND t.year IS NOT NULL",
        ] {
            let src = format!("{GENRE} {filter} RETURN t.year, g.year");
            // `<>` may not be moved, and no title is of this kind.
            let stays = format!("{GENRE} {filter} AND t.kind <> 'none' RETURN t.year, g.year");
            assert_eq!(start(&view, &src), "Title", "{src}");
            assert_eq!(start(&view, &stays), "Genre", "{stays}");
            let rows = answer(db, &src);
            assert!(!rows.is_empty(), "{src}");
            assert_eq!(rows, answer(db, &stays), "{src}");
        }
        for src in [
            "MATCH (t:Title {kind: 'movie'})-[:OF]->(g:Genre) RETURN g.year",
            "MATCH (g:Genre)<-[:OF]-(t:Title) WHERE t.kind = 'movie' RETURN g.year",
            "MATCH (t:Title)-[:OF]-(g:Genre) WHERE t.kind = 'movie' RETURN g.year",
            "MATCH (t:Title)-[]->(g:Genre) WHERE t.kind = 'movie' RETURN g.year",
        ] {
            assert_eq!(start(&view, src), "Title", "{src}");
            assert_eq!(answer(db, src).len(), 20, "{src}");
        }
    });
}

#[test]
fn the_start_stays_without_a_filter_that_pays() {
    with_graph("start-end-stays", titles_and_genres, |db| {
        let view = db.snapshot_read().unwrap();
        for filter in [
            "",
            "WHERE t.year >= 2000",
            "WHERE t.year IS NOT NULL",
            "WHERE t.kind IS NULL",
            "WHERE t.kind <> 'movie'",
            "WHERE t.kind = 'movie' AND t.year + 0 >= 2000",
            "WHERE t.kind = 'movie' AND g.year + 0 >= 2000",
        ] {
            let src = format!("{GENRE} {filter} RETURN g.year");
            assert_eq!(start(&view, &src), "Genre", "{src}");
        }
        for src in [
            "MATCH (t:Title)-[:OF*1..2]->(g:Genre) WHERE t.kind = 'movie' RETURN g.year",
            "MATCH (t:Title)-[:OF]->(g:Genre)<-[:OF]-(u:Title) WHERE t.kind = 'movie' \
             RETURN g.year",
        ] {
            assert_eq!(start(&view, src), "Genre", "{src}");
        }
    });
}

#[test]
fn a_limit_that_ends_the_pattern_early_keeps_the_start() {
    with_graph("start-end-limit", titles_and_genres, |db| {
        let view = db.snapshot_read().unwrap();
        let matched = format!("{GENRE} WHERE t.kind = 'movie'");
        for tail in [
            "RETURN g.year LIMIT 3",
            "RETURN g.year SKIP 1 LIMIT 3",
            "WITH g LIMIT 3 RETURN count(*)",
            "WITH g RETURN g.year LIMIT 3",
            "RETURN DISTINCT g.year LIMIT 1",
            "WITH DISTINCT g RETURN g.year LIMIT 1",
        ] {
            let src = format!("{matched} {tail}");
            assert_eq!(start(&view, &src), "Genre", "{src}");
        }
        for tail in [
            "RETURN g.year ORDER BY g.year LIMIT 3",
            "RETURN g.year, count(*) LIMIT 3",
            "SET t.year = t.year RETURN g.year LIMIT 1",
            "REMOVE t.year RETURN g.year LIMIT 1",
            "DETACH DELETE t RETURN g.year LIMIT 1",
            "WITH count(*) AS c RETURN c LIMIT 3",
            "RETURN g.year SKIP 3",
        ] {
            let src = format!("{matched} {tail}");
            assert_eq!(start(&view, &src), "Title", "{src}");
        }
    });
}

#[test]
fn of_several_labels_the_one_that_is_scanned_is_priced() {
    let fill = |write: &WriteTxn<'_>| {
        // `Common` is interned first, so it is the label a scan of both reads.
        let common = write.intern_label("Common").unwrap();
        let rare = write.intern_label("Rare").unwrap();
        let ends = nodes(write, "Common", 2000);
        let mut both = Vec::new();
        for _ in 0..10 {
            both.push(
                write
                    .create_node(vec![common, rare], PropMap::new())
                    .unwrap(),
            );
        }
        for (i, start) in nodes(write, "Item", 3).into_iter().enumerate() {
            for end in ends.iter().chain(&both).skip(i).step_by(30) {
                connect(write, start, *end);
            }
        }
    };
    with_graph("start-end-labels", fill, |db| {
        let view = db.snapshot_read().unwrap();
        let src = "MATCH (i:Item)-[:OF]->(c:Common:Rare) WHERE c.kind = 'movie' RETURN i.year";
        assert_eq!(start(&view, src), "Item");
    });
}

#[test]
fn a_small_label_with_few_of_the_relationships_stays() {
    let fill = |write: &WriteTxn<'_>| {
        titles_and_genres(write);
        let title = write.intern_label("Title").unwrap();
        let movie = write.create_node(vec![title], PropMap::new()).unwrap();
        for hand in nodes(write, "Hand", 5) {
            connect(write, movie, hand);
        }
    };
    with_graph("start-end-few", fill, |db| {
        let view = db.snapshot_read().unwrap();
        let src = "MATCH (t:Title)-[:OF]->(h:Hand) WHERE t.kind = 'movie' RETURN h.year";
        assert_eq!(start(&view, src), "Hand");
    });
}

#[test]
fn above_the_sample_the_count_is_scaled_and_read_from_places_over_the_label() {
    // 2,000 groups and 2,100 items; `linked` says which groups hold relationships. The sample
    // reads 100 groups from each 200th on.
    for (linked, expected) in [
        (0..2000, "Item"),
        // Only the first thousand: half of the sample finds relationships, enough to move.
        (0..1000, "Item"),
        (100..200, "Group"),
    ] {
        let fill = |write: &WriteTxn<'_>| {
            let groups = nodes(write, "Group", 2000);
            let items = nodes(write, "Item", 2100);
            for i in 0..6000 {
                let group = linked.start + i % linked.len();
                connect(write, items[i % 2100], groups[group]);
            }
        };
        with_graph("start-end-cap", fill, |db| {
            let view = db.snapshot_read().unwrap();
            let src = "MATCH (i:Item)-[:OF]->(g:Group) WHERE i.kind = 'movie' RETURN g.year";
            assert_eq!(start(&view, src), expected, "{linked:?}");
        });
    }
}

/// As the popular movies of a film database: 28 genres, and a filter of an equality and two
/// inequalities on the titles.
#[test]
fn popular_movies_start_from_the_titles() {
    let fill = |write: &WriteTxn<'_>| {
        let genres = nodes(write, "Genre", 28);
        let votes = write.intern_propkey("votes").unwrap();
        for (i, title) in nodes(write, "Title", 1000).into_iter().enumerate() {
            let count = Value::Int(i as i64 * 37);
            write.set_node_prop(title, votes, count).unwrap();
            connect(write, title, genres[i % 28]);
            connect(write, title, genres[(i + 5) % 28]);
        }
    };
    with_graph("start-end-popular", fill, |db| {
        let view = db.snapshot_read().unwrap();
        let filter = "WHERE t.kind = 'movie' AND t.year >= 2000 AND t.votes > 10000";
        let tail = "RETURN g.year, count(*), avg(t.year) ORDER BY g.year";
        let src = format!("{GENRE} {filter} {tail}");
        let stays = format!("{GENRE} {filter} AND t.kind <> 'none' {tail}");
        assert_eq!(start(&view, &src), "Title");
        assert_eq!(start(&view, &stays), "Genre");
        let rows = answer(db, &src);
        assert!(!rows.is_empty());
        assert_eq!(rows, answer(db, &stays));
    });
}

#[test]
fn a_write_transaction_counts_its_own_relationships() {
    let fill = |write: &WriteTxn<'_>| {
        nodes(write, "Genre", 3);
        nodes(write, "Title", 100);
        write.intern_reltype("OF").unwrap();
    };
    with_graph("start-end-own", fill, |db| {
        let src = format!("{GENRE} WHERE t.kind = 'movie' RETURN g.year");
        let write = db.begin_write().unwrap();
        let scan = |label: &str| {
            let label = write.intern_label(label).unwrap();
            let read = write.local_read();
            let cursor = read.label_cursor(label.get(), None).unwrap();
            cursor.map(|node| NodeId(node.unwrap())).collect::<Vec<_>>()
        };
        let (genres, titles) = (scan("Genre"), scan("Title"));
        assert_eq!(start(&write.local_read(), &src), "Genre");
        for title in titles {
            connect(&write, title, genres[0]);
            connect(&write, title, genres[1]);
        }
        assert_eq!(start(&write.local_read(), &src), "Title");
    });
}
