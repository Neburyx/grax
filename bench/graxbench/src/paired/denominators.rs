//! What an input makes of each family of a store, held against what each arm shows of it. The
//! derived figures come from the input alone; the observed ones from the dumps of the two stores
//! and from the flushes the run's record tells of. It opens no store and adds nothing to a record.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

use super::{
    drive::{expect, runs, Phase, Source, WritePath},
    engine_records::Flushed,
    gate::Run,
    parity::{
        derived, for_arm, held_edges, hold, hold_record, interns_names, read, Rows, Store, UUID,
    },
    record::Record,
    second::{Base, Stream},
    Outcome,
};

/// What the engine holds beside each key of a table, which it counts as part of the raw key.
const ENGINE_KEY_BYTES: u64 = 8;

/// Rows, and the bytes of their keys and of their values as stored.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Size {
    rows: u64,
    key_bytes: u64,
    value_bytes: u64,
}

fn size(family: &str, rows: &Rows) -> Size {
    let mut size = Size::default();
    for (key, value) in rows {
        // The derived rows leave a store's own identifier empty; a store's is 16 bytes.
        let value = if family == "meta" && key == UUID {
            16
        } else {
            value.len()
        };
        size.rows += 1;
        size.key_bytes += key.len() as u64;
        size.value_bytes += value as u64;
    }
    size
}

/// The rows of `end` that `base` lacks or holds with another value: the keys that were written
/// between the two, each with the value it was left with. The input only adds, so no key goes.
fn written(base: &Store, end: &Store) -> Store {
    end.iter()
        .map(|(&family, rows)| {
            let before = base.get(family);
            let changed = rows
                .iter()
                .filter(|(key, value)| before.and_then(|rows| rows.get(*key)) != Some(value))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            (family, changed)
        })
        .collect()
}

/// The counter of commits, which a commit puts once.
const COMMIT_SEQ: &[u8] = b"commit_seq";

/// The counters of `meta` that the creation of an edge puts once each, on either write path. An
/// arm whose engine lacks one of them has no such row to change.
const EDGE_COUNTERS: [&[u8]; 3] = [b"next_edge_id", b"stat_edge_count", b"stat_edges_created"];

/// What the commits of the run's phases write, worked out from the input.
struct Writes {
    commits: u64,
    /// By family, how often a commit writes a key of it: a key is counted once for each commit
    /// that writes it, however often that commit puts it.
    commit_keys: BTreeMap<&'static str, u64>,
    /// By family and write path, the puts the store is asked for, in `rows`, and the bytes of
    /// their keys and values.
    puts: BTreeMap<(&'static str, &'static str), Size>,
}

impl Writes {
    /// The puts of one family on every path together.
    fn all_puts(&self, family: &str) -> Size {
        let mut all = Size::default();
        for (_, puts) in self.puts.iter().filter(|((name, _), _)| *name == family) {
            all.rows += puts.rows;
            all.key_bytes += puts.key_bytes;
            all.value_bytes += puts.value_bytes;
        }
        all
    }
}

/// `count` puts of keys and values as wide as the first of `rows`: every row of a family of
/// adjacencies or of counters is as wide as every other.
fn fixed(rows: &Rows, count: u64) -> Outcome<Size> {
    let (key, value) = rows.iter().next().ok_or("a put into a family unwritten")?;
    Ok(Size {
        rows: count,
        key_bytes: count * key.len() as u64,
        value_bytes: count * value.len() as u64,
    })
}

/// The puts of `meta` by one commit of `edges` edges: of each row of `meta` that the run changes.
fn meta_puts(changed: &Rows, edges: u64) -> Outcome<Size> {
    let mut puts = Size::default();
    for (key, value) in changed {
        let often = match key.as_slice() {
            COMMIT_SEQ => 1,
            counter if EDGE_COUNTERS.contains(&counter) => edges,
            _ => return Err("the run changed a row of meta that no put is known for".into()),
        };
        puts.rows += often;
        puts.key_bytes += often * key.len() as u64;
        puts.value_bytes += often * value.len() as u64;
    }
    Ok(puts)
}

/// `written` is what the run left changed. An edge record, its three adjacencies and a loop's
/// count are put once for each edge, and each counter of `meta` once an edge and `commit_seq` once
/// a commit, on both paths. The degree of each end and the count of the type are put for each edge
/// by the ordinary path, and once for each distinct key of a commit by the ingest path.
fn writes(stream: &Stream, loaded: u64, phases: &[Phase], written: &Store) -> Outcome<Writes> {
    let (mut commits, mut from) = (0, loaded);
    let mut commit_keys: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut puts: BTreeMap<(&'static str, &'static str), Size> = BTreeMap::new();
    // The bytes of the edge records written, in the order of their ids, which is the stream's.
    let records: Vec<u64> = written["edges"]
        .values()
        .map(|record| record.len() as u64)
        .collect();
    for phase in phases {
        let Phase::Apply {
            write_path,
            edges_per_commit,
            end,
        } = *phase
        else {
            continue;
        };
        for commit in runs(from..end, edges_per_commit) {
            let mut degrees = BTreeSet::new();
            let mut loops = BTreeSet::new();
            let mut types = BTreeSet::new();
            let mut looped = 0;
            let edges = commit.end - commit.start;
            let at: Range<usize> =
                usize::try_from(commit.start - loaded)?..usize::try_from(commit.end - loaded)?;
            for id in commit {
                let edge = stream.edge(id).ok_or("more edges than the stream has")?;
                degrees.insert((edge.src, 0, edge.relation));
                degrees.insert((edge.dst, 1, edge.relation));
                if edge.src == edge.dst {
                    loops.insert((edge.src, edge.relation));
                    looped += 1;
                }
                types.insert(edge.relation);
            }
            commits += 1;
            for (family, keys) in [
                ("edges", edges),
                ("out_adj", edges),
                ("in_adj", edges),
                ("out_pair", edges),
                ("degree", degrees.len() as u64),
                ("self_loop_degree", loops.len() as u64),
                ("stat_reltype_count", types.len() as u64),
                ("meta", written["meta"].len() as u64),
            ] {
                *commit_keys.entry(family).or_default() += keys;
            }

            let (path, degree_puts, type_puts) = match write_path {
                WritePath::Ordinary => ("ordinary", 2 * edges, edges),
                WritePath::Ingest => ("ingest", degrees.len() as u64, types.len() as u64),
            };
            let records = records.get(at).ok_or("fewer edge records than edges")?;
            let edge_records = Size {
                rows: edges,
                value_bytes: records.iter().sum(),
                ..fixed(&written["edges"], edges)?
            };
            let mut made = vec![("edges", edge_records)];
            for (family, count) in [
                ("out_adj", edges),
                ("in_adj", edges),
                ("out_pair", edges),
                ("degree", degree_puts),
                ("self_loop_degree", looped),
                ("stat_reltype_count", type_puts),
            ] {
                if count != 0 {
                    made.push((family, fixed(&written[family], count)?));
                }
            }
            made.push(("meta", meta_puts(&written["meta"], edges)?));
            for (family, size) in made {
                let all = puts.entry((family, path)).or_default();
                all.rows += size.rows;
                all.key_bytes += size.key_bytes;
                all.value_bytes += size.value_bytes;
            }
        }
        from = end;
    }
    Ok(Writes {
        commits,
        commit_keys,
        puts,
    })
}

/// What the flushes of the run told of one family, all causes together.
#[derive(Default)]
struct Told {
    tables: u64,
    entries: u64,
    key_bytes: u64,
    value_bytes: u64,
}

fn told(flushed: &[Flushed]) -> Outcome<BTreeMap<&str, Told>> {
    let mut families: BTreeMap<&str, Told> = BTreeMap::new();
    for one in flushed {
        let keys = one
            .entries
            .checked_mul(ENGINE_KEY_BYTES)
            .and_then(|engine| one.raw_key_bytes.checked_sub(engine))
            .ok_or_else(|| format!("{} has keys shorter than the engine's own", one.family))?;
        let family = families.entry(&one.family).or_default();
        family.tables += one.tables;
        family.entries += one.entries;
        family.key_bytes += keys;
        family.value_bytes += one.raw_value_bytes;
    }
    Ok(families)
}

/// The row of `meta` that an open of this arm's engine writes and flushes by itself before the
/// run's first commit: the schema's, with the value it holds. No input asks for it.
fn open_record(base: &Store) -> Rows {
    let row = base["meta"].get_key_value(b"schema_version".as_slice());
    row.map(|(key, value)| (key.clone(), value.clone()))
        .into_iter()
        .collect()
}

/// Refuses flushes that are not of the rows written, by the input's commits or by the open's own
/// record in `opened`, which `meta` holds beside them. A family flushed once, `meta` once more for
/// that record, holds each written key once, with its last value, so its entries and bytes are
/// those of the written rows. One flushed more often may hold a key in several tables, but no
/// more often than it was written, and its bytes are not held. Returns a line for each family.
fn hold_flushed(
    written: &Store,
    opened: &Rows,
    writes: &Writes,
    flushed: &[Flushed],
) -> Outcome<String> {
    let told = told(flushed)?;
    if let Some(family) = told.keys().find(|family| !written.contains_key(**family)) {
        return Err(format!("{family} was flushed and is no family of the input").into());
    }
    let mut report = String::new();
    for (&family, rows) in written {
        let mut size = size(family, rows);
        let mut often = writes.commit_keys.get(family).copied().unwrap_or(0);
        let mut once = 1;
        if family == "meta" {
            // Its key is none that a commit writes.
            let own = self::size(family, opened);
            size.rows += own.rows;
            size.key_bytes += own.key_bytes;
            size.value_bytes += own.value_bytes;
            often += own.rows;
            once += own.rows;
        }
        let Some(told) = told.get(family) else {
            if size.rows != 0 {
                return Err(format!("{family} was written and never flushed").into());
            }
            continue;
        };
        let held = match told.tables {
            _ if size.rows == 0 => false,
            tables if tables == once => {
                (told.entries, told.key_bytes, told.value_bytes)
                    == (size.rows, size.key_bytes, size.value_bytes)
            }
            _ => size.rows <= told.entries && told.entries <= often,
        };
        if !held {
            return Err(format!(
                "{family}: {} entries of {} and {} bytes in {} tables, for {} keys of {} and {} \
                 bytes written {often} times",
                told.entries,
                told.key_bytes,
                told.value_bytes,
                told.tables,
                size.rows,
                size.key_bytes,
                size.value_bytes,
            )
            .into());
        }
        let bytes = if told.tables == once {
            "bytes held"
        } else {
            "entries held within bounds, bytes not held"
        };
        report += &format!(
            "observed rocksdb {family} run flushed entries {} key_bytes {} value_bytes {} tables \
             {} ({bytes})\n",
            told.entries, told.key_bytes, told.value_bytes, told.tables
        );
    }
    Ok(report)
}

fn line(kind: &str, arm: &str, family: &str, point: &str, size: Size) -> String {
    format!(
        "{kind} {arm} {family} {point} rows {} key_bytes {} value_bytes {}\n",
        size.rows, size.key_bytes, size.value_bytes
    )
}

/// Refuses unless one arm's stores hold at the base and at the end of the run the rows of the
/// input, and, on the arm whose engine records its flushes, the run's flushes are of the rows the
/// run wrote. The arm is the record's. Returns a line for each figure, marked derived or observed.
pub fn denominators(run: &Run, record: &str, base: &str, end: &str) -> Outcome<String> {
    let Source::Stream(input) = &run.cell.input else {
        return Err("a fixture run has no derived writes".into());
    };
    let phases = &run.cell.phases;
    let expected = expect(&run.cell.input, phases)?;
    let parsed = Record::read(record)?;
    let arm = parsed.build.engine.as_str();
    hold_record(record, arm, run, &expected)?;
    let stream = input.stream()?;
    let named = interns_names(input);
    let commits = |base: Base| base.commits + input.own_commits();
    let last = expected
        .after
        .last()
        .map_or(expected.base()?, |point| point.at);
    let at = |edges, commits| -> Outcome<Store> {
        Ok(for_arm(
            &derived(&stream, edges, commits, named)?,
            arm,
            edges,
        ))
    };
    let held = held_edges(input, phases);
    let states = [
        ("base", at(input.loaded, commits(expected.base()?))?, base),
        ("end", at(held, commits(last))?, end),
    ];
    let written = written(&states[0].1, &states[1].1);
    let writes = writes(&stream, input.loaded, phases, &written)?;
    if writes.commits != last.commits - expected.base()?.commits {
        return Err("the commits of the phases are not those the input expects".into());
    }

    let paths: BTreeSet<_> = writes.puts.keys().map(|&(_, path)| path).collect();
    let paths: Vec<_> = paths.into_iter().collect();
    let mut report = format!(
        "derived {arm} run write_paths {} commits {}\n\
         derived {arm} run commit keys and puts are worked out from the input and none is \
         observed; a flush observed is of the whole run, not of a write path\n",
        paths.join(","),
        writes.commits
    );
    for (point, expected, dump) in &states {
        let found = read(dump, arm).map_err(|why| format!("{arm} {point}: {why}"))?;
        hold(&found, expected).map_err(|why| format!("{arm} {point}: {why}"))?;
        for (&family, rows) in expected {
            report += &line("derived", arm, family, point, size(family, rows));
            report += &line("observed", arm, family, point, size(family, &found[family]));
        }
    }
    for (&family, rows) in &written {
        let size = size(family, rows);
        let commit_keys = writes.commit_keys.get(family).copied().unwrap_or(0);
        let puts = writes.all_puts(family);
        if size.rows == 0 && puts.rows == 0 {
            continue;
        }
        report += &format!(
            "derived {arm} {family} run keys {} key_bytes {} value_bytes {} commit_keys \
             {commit_keys} puts {} put_key_bytes {} put_value_bytes {} overwrites {}\n",
            size.rows,
            size.key_bytes,
            size.value_bytes,
            puts.rows,
            puts.key_bytes,
            puts.value_bytes,
            puts.rows.saturating_sub(size.rows)
        );
        for (&(_, path), puts) in writes.puts.iter().filter(|((name, _), _)| *name == family) {
            report += &format!(
                "derived {arm} {family} puts write_path {path} puts {} key_bytes {} value_bytes \
                 {}\n",
                puts.rows, puts.key_bytes, puts.value_bytes
            );
        }
    }
    match parsed.engine_records {
        Some(records) if arm == "rocksdb" => {
            let opened = open_record(&states[0].1);
            let own = size("meta", &opened);
            report += &line("derived", arm, "meta", "open_record", own);
            report += &hold_flushed(&written, &opened, &writes, &records.flushed)?;
        }
        None if arm == "redb" => {
            report += "redb run: no operation is observed, only the rows left\n";
        }
        _ => {
            return Err(format!("the {arm} record's flushes are not what its engine keeps").into())
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use std::{
        fs, io,
        path::Path,
        process::Command,
        time::{Duration, SystemTime},
    };

    use crate::arm;

    use super::super::{
        drive::{
            drive,
            tests::{apply, asked_at, cell, loaded},
            verify, Context, Input, WritePath,
        },
        gate::{Cell, Mode},
        identity::sha256_hex,
        observe::Sources,
        prefix,
        second::{Edge, Payload},
        tests::{pause, Scratch},
    };
    use super::*;

    /// Four edges over three nodes in two commits: the second edge repeats the first edge's source
    /// and type, the third is a loop, the fourth has another type.
    fn by_hand(phases: &[Phase]) -> (Store, Rows, Writes) {
        let edge = |id, src, dst, relation| Edge {
            id,
            src,
            dst,
            relation,
            properties: Vec::new(),
        };
        let edges = vec![
            edge(0, 0, 1, 0),
            edge(1, 0, 2, 0),
            edge(2, 1, 1, 0),
            edge(3, 0, 1, 1),
        ];
        let stream = Stream::held(3, edges.leak());
        let at = |edges, commits| {
            for_arm(
                &derived(&stream, edges, commits, false).unwrap(),
                "rocksdb",
                edges,
            )
        };
        let base = at(0, 0);
        let opened = open_record(&base);
        let written = written(&base, &at(4, 2));
        let writes = writes(&stream, 0, phases, &written).unwrap();
        (written, opened, writes)
    }

    fn ordinary() -> [Phase; 1] {
        [apply(WritePath::Ordinary, 2, 4)]
    }

    #[test]
    fn keys_and_how_often_commits_wrote_them_are_those_counted_by_hand() {
        let (written, opened, writes) = by_hand(&ordinary());
        assert_eq!(writes.commits, 2);
        let own = Size {
            rows: 1,
            key_bytes: 14,
            value_bytes: 8,
        };
        assert_eq!(size("meta", &opened), own);
        // Keys, and the commits that wrote each: the second commit writes node 1's arriving count
        // again, both commits write type 0's count and the four counters of `meta`.
        for (family, keys, commit_keys) in [
            ("edges", 4, 4),
            ("out_adj", 4, 4),
            ("in_adj", 4, 4),
            ("out_pair", 4, 4),
            ("degree", 6, 7),
            ("self_loop_degree", 1, 1),
            ("stat_reltype_count", 2, 3),
            ("meta", 4, 8),
            ("nodes", 0, 0),
        ] {
            let found = (
                written[family].len(),
                writes.commit_keys.get(family).copied().unwrap_or(0),
            );
            assert_eq!(found, (keys, commit_keys), "{family}");
        }
        assert_eq!(
            size("degree", &written["degree"]),
            Size {
                rows: 6,
                key_bytes: 6 * 13,
                value_bytes: 6 * 8
            }
        );
    }

    /// The ordinary path puts two degrees and a type count for each edge; the ingest path puts
    /// each of those once for each of its keys in a commit. Both put the three edge counters of
    /// `meta` for each edge and `commit_seq` for each commit.
    #[test]
    fn puts_of_each_write_path_are_those_counted_by_hand() {
        let size = |rows, key_bytes, value_bytes| Size {
            rows,
            key_bytes,
            value_bytes,
        };
        // Four of each of three counters, with names of 12, 15 and 18 bytes, and two of
        // `commit_seq`, with 10.
        let meta = size(14, 4 * (12 + 15 + 18) + 2 * 10, 14 * 8);
        for (path, phases, degrees, types) in [
            ("ordinary", ordinary(), 8, 4),
            ("ingest", [apply(WritePath::Ingest, 2, 4)], 7, 3),
        ] {
            let (written, _, writes) = by_hand(&phases);
            for (family, puts) in [
                ("degree", size(degrees, degrees * 13, degrees * 8)),
                ("stat_reltype_count", size(types, types * 4, types * 8)),
                ("self_loop_degree", size(1, 12, 8)),
                ("meta", meta),
                ("out_adj", size(4, 4 * 20, 4 * 8)),
                ("in_adj", size(4, 4 * 20, 4 * 8)),
                ("out_pair", size(4, 4 * 28, 0)),
                ("edges", self::size("edges", &written["edges"])),
            ] {
                assert_eq!(writes.puts[&(family, path)], puts, "{path} {family}");
                assert_eq!(writes.all_puts(family), puts, "{path} {family}");
            }
        }

        // A run of one commit by each path: each half is counted by its own path's rule.
        let phases = [
            apply(WritePath::Ordinary, 2, 2),
            apply(WritePath::Ingest, 2, 4),
        ];
        let (written, _, writes) = by_hand(&phases);
        let half = size(7, 2 * (12 + 15 + 18) + 10, 7 * 8);
        for (family, path, puts) in [
            ("degree", "ordinary", size(4, 4 * 13, 4 * 8)),
            ("degree", "ingest", size(4, 4 * 13, 4 * 8)),
            ("stat_reltype_count", "ordinary", size(2, 8, 16)),
            ("stat_reltype_count", "ingest", size(2, 8, 16)),
            ("meta", "ordinary", half),
            ("meta", "ingest", half),
        ] {
            assert_eq!(writes.puts[&(family, path)], puts, "{path} {family}");
        }
        assert!(!writes.puts.contains_key(&("self_loop_degree", "ordinary")));
        let records = writes.all_puts("edges");
        assert_eq!(records, self::size("edges", &written["edges"]));
    }

    /// Flushes that hold each written key once, in one table of each family and, for `meta`, one
    /// more of the open's record.
    fn once(written: &Store, opened: &Rows) -> Vec<Flushed> {
        written
            .iter()
            .filter(|(_, rows)| !rows.is_empty())
            .map(|(&family, rows)| {
                let mut size = size(family, rows);
                let mut tables = 1;
                if family == "meta" {
                    let own = self::size(family, opened);
                    size.rows += own.rows;
                    size.key_bytes += own.key_bytes;
                    size.value_bytes += own.value_bytes;
                    tables += 1;
                }
                Flushed {
                    family: family.into(),
                    cause: super::super::engine_records::Cause::Close,
                    reason: "Manual Flush".into(),
                    tables,
                    entries: size.rows,
                    raw_key_bytes: size.key_bytes + 8 * size.rows,
                    raw_value_bytes: size.value_bytes,
                }
            })
            .collect()
    }

    #[test]
    fn flushes_that_are_not_of_the_rows_written_are_refused() {
        let (written, opened, writes) = by_hand(&ordinary());
        let exact = once(&written, &opened);
        let report = hold_flushed(&written, &opened, &writes, &exact).unwrap();
        assert_eq!(report.lines().count(), exact.len());
        let degree = exact.iter().position(|one| one.family == "degree").unwrap();
        type Break = fn(&mut Flushed);
        let breaks: [Break; 5] = [
            |one| one.entries += 1,
            |one| one.raw_key_bytes -= 8 * one.entries,
            |one| one.raw_key_bytes += 1,
            |one| one.raw_value_bytes += 1,
            |one| one.family = "label_index".into(),
        ];
        for (at, change) in breaks.iter().enumerate() {
            let mut altered = exact.clone();
            change(&mut altered[degree]);
            assert!(
                hold_flushed(&written, &opened, &writes, &altered).is_err(),
                "{at}"
            );
        }
        let mut missing = exact.clone();
        missing.remove(degree);
        assert!(hold_flushed(&written, &opened, &writes, &missing).is_err());
        let mut unknown = exact.clone();
        unknown.push(Flushed {
            family: "another".into(),
            ..exact[degree].clone()
        });
        assert!(hold_flushed(&written, &opened, &writes, &unknown).is_err());

        // Without the open's record, `meta` is one table more than asked for: its bytes are not
        // held, and the report says so.
        let report = hold_flushed(&written, &Rows::new(), &writes, &exact).unwrap();
        assert_eq!(report.matches("bytes not held").count(), 1, "{report}");

        // In two tables a key may be in both, as often as the commits wrote it: 6 keys, 7 writes.
        for (entries, held) in [(5, false), (6, true), (7, true), (8, false)] {
            let mut twice = exact.clone();
            twice[degree].tables = 2;
            twice[degree].entries = entries;
            twice[degree].raw_key_bytes = 21 * entries;
            let told = hold_flushed(&written, &opened, &writes, &twice);
            assert_eq!(told.is_ok(), held, "{entries}");
            if let Ok(report) = told {
                assert!(report.contains("bytes not held"), "{report}");
            }
        }
    }

    fn render(store: &Store, arm: &str) -> String {
        let hex = |bytes: &[u8]| match bytes {
            [] => "-".to_owned(),
            _ => bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
        };
        let mut store = store.clone();
        let uuid = store.get_mut("meta").unwrap();
        uuid.insert(UUID.into(), (0..16).collect());
        let mut out = format!("grax-store-rows 1\nstorage_engine {arm}\n");
        let families: Vec<_> = super::super::parity::FAMILIES
            .into_iter()
            .filter(|name| store.contains_key(name))
            .collect();
        for name in &families {
            out += &format!("family {name}\n");
            let mut preimage = Vec::new();
            for (key, value) in &store[name] {
                out += &format!("{} {}\n", hex(key), hex(value));
                for field in [key, value] {
                    preimage.extend((field.len() as u64).to_be_bytes());
                    preimage.extend_from_slice(field);
                }
            }
            out += &format!(
                "end {name} {} {}\n",
                store[name].len(),
                sha256_hex(&preimage)
            );
        }
        out + &format!("complete {}\n", families.len())
    }

    /// A run of `cell`, the record it left, and the dumps of the derived rows at its base and end.
    fn ran(name: &str, input: &Input, cell: &Cell) -> (Run, String, String, String) {
        let scratch = Scratch::new(name);
        let path = loaded(&scratch, cell);
        let run = asked_at(&path, cell);
        let expected = expect(&cell.input, &cell.phases).unwrap();
        let base_check = verify(&path, &run, &expected).unwrap();
        let sources = Sources {
            clock: &mut || Duration::ZERO,
            wall: &mut SystemTime::now,
            pause: &mut pause,
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        let context = Context {
            base_check: Some(base_check),
            ..Context::default()
        };
        let ended = &mut || Ok(());
        let record = drive(
            &path,
            &run,
            &expected,
            &Mode::Check,
            context,
            sources,
            ended,
        );
        let record = record.unwrap().write().unwrap();

        let stream = input.stream().unwrap();
        let named = interns_names(input);
        let own = input.own_commits();
        let dump = |edges, commits: u64| {
            let common = derived(&stream, edges, commits + own, named).unwrap();
            render(&for_arm(&common, arm::ARM, edges), arm::ARM)
        };
        let base = dump(input.loaded, expected.base().unwrap().commits);
        let end = dump(input.edges, expected.after[0].at.commits);
        (run, record, base, end)
    }

    /// The report reads what `denominators` prints with constants of its own: widths, keys and
    /// counts that it cannot take from here. It is given this build's report of tiny runs, of the
    /// generated inputs it knows and without the `maintain` phase that it refuses.
    #[test]
    fn the_benchmark_report_reads_what_the_denominators_print() {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/check_write_derived.py");
        if !script.exists() {
            // The copy of the harness in the redb tree carries no script of the report.
            assert_eq!(arm::ARM, "redb", "{} is missing", script.display());
            eprintln!("skipped: the report's scripts are not in this tree");
            return;
        }
        let input = |profile: &str, payload| Input {
            profile: profile.into(),
            payload,
            // Divides into another number of nodes under each profile's mean degree, or one near it.
            edges: 420,
            nodes_per_commit: 10,
            edges_per_commit: 20,
            loaded: 133,
        };
        let tuning = input("tuning", Payload::OneProperty);
        let holdout = input("holdout", Payload::ThreeProperty);
        for (name, input, write_path, per_commit) in [
            ("read-ordinary", &tuning, WritePath::Ordinary, 7),
            ("read-ingest", &tuning, WritePath::Ingest, 30),
            ("read-single", &holdout, WritePath::Ordinary, 1),
            ("read-bulk", &holdout, WritePath::Ingest, 100),
        ] {
            let cell = Cell {
                input: input.clone().into(),
                phases: vec![apply(write_path, per_commit, input.edges)],
                ..cell(false)
            };
            let (run, record, base, end) = ran(name, input, &cell);
            let report = denominators(&run, &record, &base, &end).unwrap();
            let scratch = Scratch::new(&format!("{name}-report"));
            let [record_file, report_file] =
                ["record.json", "report.txt"].map(|file| scratch.0.join(file));
            fs::write(&record_file, record).unwrap();
            fs::write(&report_file, report).unwrap();
            let read = Command::new("python3")
                .arg("-B")
                .args([&script, &record_file, &report_file])
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&read.stderr);
            // The script's own line, printed once the reader has returned.
            let reached = read.stdout.starts_with(b"read\n");
            assert!(read.status.success() && reached, "{name}: {said}");
        }
    }

    /// A run of each write path on each input, by this build's arm: the flushes its record tells
    /// of, on the arm that has them, are those of the rows the input has the run write. The dumps
    /// are of the derived rows.
    #[test]
    fn a_run_s_flushes_are_those_of_the_rows_its_input_writes() {
        let generated = Input {
            profile: "tuning".into(),
            payload: Payload::OneProperty,
            edges: 400,
            nodes_per_commit: 10,
            edges_per_commit: 20,
            loaded: 133,
        };
        let held = Input {
            profile: prefix::PROFILE.into(),
            payload: Payload::ThreeProperty,
            edges: 1_001,
            nodes_per_commit: 10_000,
            edges_per_commit: 32,
            loaded: 500,
        };
        for (name, input, write_path, per_commit, maintain) in [
            ("ordinary", &generated, WritePath::Ordinary, 7, false),
            ("ingest", &generated, WritePath::Ingest, 30, true),
            ("prefix-ordinary", &held, WritePath::Ordinary, 8, true),
            ("prefix-ingest", &held, WritePath::Ingest, 100, false),
        ] {
            let mut phases = vec![apply(write_path, per_commit, input.edges)];
            if maintain {
                phases.push(Phase::Maintain {});
            }
            let cell = Cell {
                input: input.clone().into(),
                phases,
                ..cell(false)
            };
            let (run, record, base, end) = ran(name, input, &cell);
            let report = denominators(&run, &record, &base, &end).unwrap();

            let observed: Vec<_> = report
                .lines()
                .filter(|line| line.starts_with("observed") && line.contains(" run "))
                .collect();
            if arm::HAS_ENGINE_LOG {
                // edges, three adjacency families, degree, type counts and `meta` at least.
                assert!(observed.len() >= 7, "{name}: {report}");
                assert!(
                    observed.iter().all(|line| line.contains("(bytes held)")),
                    "{name}: {report}"
                );
            } else {
                assert!(observed.is_empty(), "{name}: {report}");
                assert!(report.contains("no operation is observed"), "{report}");
            }
            // Another store's dump at the end is refused.
            assert!(denominators(&run, &record, &base, &base).is_err(), "{name}");
        }
    }
}
