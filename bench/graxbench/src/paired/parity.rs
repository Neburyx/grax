//! Holds both engines' stores to the rows the input must leave behind. The rows are derived here
//! from the input alone; a store's own rows come as the text its read-back program wrote after it
//! was closed. It opens no store, and names no storage type.

use std::collections::BTreeMap;

use super::{
    drive::{expect, Expected, Input, Phase, Source},
    gate::Run,
    identity::sha256_hex,
    prefix,
    record::{named, BaseCheck, Record},
    second::{Base, Edge, Property, Stream, RELATION_TYPES},
    Outcome,
};

/// The two arms, in the order their files are given in.
pub(super) const ARMS: [&str; 2] = ["redb", "rocksdb"];
/// Every family of the current tree, in the order a dump lists them. The other arm's store has all
/// but the last.
pub(super) const FAMILIES: [&str; 25] = [
    "meta",
    "nodes",
    "edges",
    "label_fwd",
    "label_rev",
    "reltype_fwd",
    "reltype_rev",
    "propkey_fwd",
    "propkey_rev",
    "out_adj",
    "in_adj",
    "out_pair",
    "label_index",
    "degree",
    "stat_label_count",
    "stat_reltype_count",
    "self_loop_degree",
    "index_by_definition",
    "index_catalog",
    "prop_index",
    "index_next_generation",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "index_jobs",
    "stat_index_value_count",
];
/// The property keys in the order the driver interns them: a key's id is its place here.
const PROPERTY_KEYS: [&str; 4] = ["weight", "category", "ordering", "characters"];

pub(super) type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
pub(super) type Store = BTreeMap<&'static str, Rows>;

/// A row every arm holds, whose value differs: a database's own random identifier, 16 bytes.
pub(super) const UUID: &[u8] = b"uuid";

/// What the rows of one arm are, given those of the input: every stated difference between the two
/// stores is here and nowhere else.
pub(super) fn for_arm(common: &Store, arm: &str, edges: u64) -> Store {
    let mut store = common.clone();
    let meta = store.get_mut("meta").expect("every store has meta");
    let mut set = |key: &str, value: Vec<u8>| meta.insert(key.into(), value);
    set("storage_engine", arm.into());
    if arm == "redb" {
        set("schema_version", big(3));
        set("stat_max_degree_upper_bound", big(0));
        store.remove("stat_index_value_count");
    } else {
        set("schema_version", big(5));
        set("stat_edges_created", big(edges));
    }
    store
}

fn big(value: u64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

fn small(value: u32) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

/// An unsigned integer as the stored records hold it: seven bits to a byte, the low ones first.
fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// The stored record of an edge: its ends, its type and its properties by ascending key id. A
/// whole number is tag 2 and zigzag, text is tag 4, its length and its bytes.
fn edge_record(edge: &Edge) -> Outcome<Vec<u8>> {
    let mut properties = Vec::with_capacity(edge.properties.len());
    for (name, value) in &edge.properties {
        let key = PROPERTY_KEYS.iter().position(|known| known == name);
        properties.push((key.ok_or("a property the driver does not know")?, value));
    }
    properties.sort_by_key(|(key, _)| *key);
    let mut out = Vec::new();
    for word in [edge.src, edge.dst, edge.relation, properties.len() as u64] {
        varint(&mut out, word);
    }
    for (key, value) in properties {
        varint(&mut out, key as u64);
        match value {
            Property::Int(value) => {
                varint(&mut out, 2);
                varint(&mut out, ((value << 1) ^ (value >> 63)) as u64);
            }
            Property::Text(value) => {
                varint(&mut out, 4);
                varint(&mut out, value.len() as u64);
                out.extend_from_slice(value.as_bytes());
            }
        }
    }
    Ok(out)
}

/// Whether the input's store holds interned names. The remapped prefix's does not: its replay
/// writes relationship types and property keys as raw ids.
pub(super) fn interns_names(input: &Input) -> bool {
    input.profile != prefix::PROFILE
}

/// The rows both arms hold once the first `edges` edges of `stream` are in, after `commits`
/// commits of the store, with the driver's names in the dictionaries if `named`. The uuid is left
/// empty.
pub(super) fn derived(stream: &Stream, edges: u64, commits: u64, named: bool) -> Outcome<Store> {
    let mut store: Store = FAMILIES
        .into_iter()
        .map(|name| (name, Rows::new()))
        .collect();
    let relations = if named { RELATION_TYPES } else { 0 };
    let keys: &[&str] = if named { &PROPERTY_KEYS } else { &[] };
    let mut put = |family: &str, key: Vec<u8>, value: Vec<u8>| {
        store
            .get_mut(family)
            .expect("a listed family")
            .insert(key, value);
    };
    for (key, value) in [
        ("commit_seq", commits),
        ("next_edge_id", edges),
        ("next_index_id", 0),
        ("next_index_job_id", 0),
        ("next_label_id", 0),
        ("next_node_id", stream.nodes()),
        ("next_propkey_id", keys.len() as u64),
        ("next_reltype_id", relations),
        ("stat_edge_count", edges),
        ("stat_node_count", stream.nodes()),
    ] {
        put("meta", key.into(), big(value));
    }
    put("meta", UUID.into(), Vec::new());
    for relation in 0..relations {
        let name = format!("relation-{relation}").into_bytes();
        put("reltype_fwd", name.clone(), small(relation.try_into()?));
        put("reltype_rev", small(relation.try_into()?), name);
    }
    for (id, &name) in (0..).zip(keys) {
        put("propkey_fwd", name.into(), small(id));
        put("propkey_rev", small(id), name.into());
    }
    for node in 0..stream.nodes() {
        // No label and no property.
        put("nodes", big(node), vec![0, 0]);
    }
    // By node, direction (0 leaving, 1 arriving) and type; by node and type; by type.
    let mut degrees: BTreeMap<(u64, u8, u32), u64> = BTreeMap::new();
    let mut loops: BTreeMap<(u64, u32), u64> = BTreeMap::new();
    let mut types: BTreeMap<u32, u64> = BTreeMap::new();
    for id in 0..edges {
        let edge = stream.edge(id).ok_or("more edges than the stream has")?;
        let (src, dst) = (edge.src, edge.dst);
        let ty: u32 = edge.relation.try_into()?;
        let end = |node: u64| [big(node), small(ty), big(id)].concat();
        put("edges", big(id), edge_record(&edge)?);
        put("out_adj", end(src), big(dst));
        put("in_adj", end(dst), big(src));
        put(
            "out_pair",
            [big(src), big(dst), small(ty), big(id)].concat(),
            Vec::new(),
        );
        *degrees.entry((src, 0, ty)).or_default() += 1;
        *degrees.entry((dst, 1, ty)).or_default() += 1;
        if src == dst {
            *loops.entry((src, ty)).or_default() += 1;
        }
        *types.entry(ty).or_default() += 1;
    }
    for ((node, direction, ty), count) in degrees {
        put(
            "degree",
            [big(node), vec![direction], small(ty)].concat(),
            big(count),
        );
    }
    for ((node, ty), count) in loops {
        put(
            "self_loop_degree",
            [big(node), small(ty)].concat(),
            big(count),
        );
    }
    for (ty, count) in types {
        put("stat_reltype_count", small(ty), big(count));
    }
    Ok(store)
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if text == "-" {
        return Some(Vec::new());
    }
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    if pairs.is_empty() || !rest.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|&[high, low]| Some(digit(high)? << 4 | digit(low)?))
        .collect()
}

/// A read-back program's text, whole and unaltered, of a store of `arm`: its families in order,
/// each with the count and digest the rows give.
pub(super) fn read(text: &str, arm: &str) -> Outcome<Store> {
    named(arm)?;
    let families = &FAMILIES[..FAMILIES.len() - usize::from(arm == "redb")];
    let mut lines = text
        .strip_suffix('\n')
        .ok_or("a dump that is cut off")?
        .split('\n');
    let mut next = || lines.next().ok_or("a dump that is cut off");
    if next()? != "grax-store-rows 1" || next()? != format!("storage_engine {arm}") {
        return Err(format!("not a dump of a {arm} store").into());
    }
    let mut store = Store::new();
    for &name in families {
        if next()? != format!("family {name}") {
            return Err(format!("the dump does not list {name} where it belongs").into());
        }
        let (mut rows, mut preimage) = (Rows::new(), Vec::new());
        let end = loop {
            let line = next()?;
            if line.starts_with("end ") {
                break line;
            }
            let row = line
                .split_once(' ')
                .and_then(|(key, value)| Some((unhex(key)?, unhex(value)?)));
            let (key, value) = row.ok_or_else(|| format!("an unreadable row of {name}"))?;
            for field in [&key, &value] {
                preimage.extend((field.len() as u64).to_be_bytes());
                preimage.extend_from_slice(field);
            }
            if rows.insert(key, value).is_some() {
                return Err(format!("a key of {name} is there twice").into());
            }
        };
        if end != format!("end {name} {} {}", rows.len(), sha256_hex(&preimage)) {
            return Err(format!("the rows of {name} are not those its end line tells of").into());
        }
        store.insert(name, rows);
    }
    if next()? != format!("complete {}", families.len()) || lines.next().is_some() {
        return Err("the dump does not end where its families do".into());
    }
    Ok(store)
}

/// Refuses a store that holds another row than the expected ones, or lacks one.
pub(super) fn hold(found: &Store, expected: &Store) -> Result<(), String> {
    let hex = |key: &[u8]| {
        key.iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    for (name, rows) in expected {
        let found = found
            .get(name)
            .ok_or_else(|| format!("{name} is missing"))?;
        for (key, value) in rows {
            let held = found
                .get(key)
                .ok_or_else(|| format!("{name} lacks the row {}", hex(key)))?;
            let right = if *name == "meta" && key == UUID {
                held.len() == 16
            } else {
                held == value
            };
            if !right {
                return Err(format!("{name} holds another value at {}", hex(key)));
            }
        }
        if let Some(key) = found.keys().find(|key| !rows.contains_key(*key)) {
            return Err(format!("{name} has a row too many: {}", hex(key)));
        }
    }
    Ok(())
}

/// The record of one arm: of this run and arm, from the input's base to its end through the
/// input's groups of commits.
pub(super) fn hold_record(text: &str, arm: &str, run: &Run, expected: &Expected) -> Outcome<()> {
    let record = Record::read(text)?;
    if record.build.engine != arm {
        return Err(format!("not a record of the {arm} build").into());
    }
    if record.cell != serde_json::to_value(&run.cell)? {
        return Err(format!("the {arm} record is of another cell").into());
    }
    if record.scope != run.scope || record.repetition != run.repetition {
        return Err(format!("the {arm} record is of another scope or repetition").into());
    }
    // Each arm's store is its own, so its mark is not held here: the run held it.
    let mut wanted = BaseCheck::of(run, expected, arm)?;
    wanted.store = record
        .base_check
        .as_ref()
        .and_then(|check| check.store.clone());
    if record.base_check != Some(wanted) {
        return Err(
            format!("the {arm} record's base was not checked for this run and input").into(),
        );
    }
    let base = expected.base()?;
    let last: Base = expected.after.last().map_or(base, |point| point.at);
    if record.base_commits != base.commits || record.end != Some(last) {
        return Err(
            format!("the {arm} record does not go from the input's base to its end").into(),
        );
    }
    let groupings = record
        .phases
        .iter()
        .filter(|phase| phase.kind == "apply")
        .map(|phase| phase.details["grouping"].as_str());
    let wanted: Vec<_> = expected
        .after
        .iter()
        .map(|point| format!("{:016x}", point.grouping))
        .collect();
    if !groupings.eq(wanted.iter().map(|grouping| Some(grouping.as_str()))) {
        return Err(format!("the {arm} record's commits are not grouped as the input's").into());
    }
    Ok(())
}

/// The files of one comparison, each pair in the order of the arms: the dumps of the base stores,
/// the dumps of the stores the run left, and the records of the run.
pub struct Files<'a> {
    pub base: [&'a str; 2],
    pub end: [&'a str; 2],
    pub records: [&'a str; 2],
}

pub(super) fn held_edges(input: &Input, phases: &[Phase]) -> u64 {
    phases.iter().fold(input.loaded, |held, phase| match phase {
        Phase::Apply { end, .. } => *end,
        _ => held,
    })
}

/// Refuses unless both arms' stores hold, at the base and at the end of the run, exactly the rows
/// of the input apart from the stated differences, and both records tell of that run. Returns the
/// rows compared, by point.
pub fn parity(run: &Run, files: &Files<'_>) -> Outcome<String> {
    let Source::Stream(input) = &run.cell.input else {
        return Err("a fixture run is not compared by rows".into());
    };
    let phases = &run.cell.phases;
    let expected = expect(&run.cell.input, phases)?;
    let stream = input.stream()?;
    let commits = |base: Base| base.commits + input.own_commits();
    let last = expected
        .after
        .last()
        .map_or(expected.base()?, |point| point.at);
    let mut report = String::new();
    let mut uuids = Vec::new();
    for (point, dumps, edges, commits) in [
        ("base", files.base, input.loaded, commits(expected.base()?)),
        ("end", files.end, held_edges(input, phases), commits(last)),
    ] {
        let common = derived(&stream, edges, commits, interns_names(input))?;
        for (arm, dump) in ARMS.into_iter().zip(dumps) {
            let found = read(dump, arm).map_err(|why| format!("{arm} {point}: {why}"))?;
            hold(&found, &for_arm(&common, arm, edges))
                .map_err(|why| format!("{arm} {point}: {why}"))?;
            uuids.push(found["meta"][UUID].clone());
            let rows: usize = found.values().map(Rows::len).sum();
            report += &format!("{arm} {point} rows {rows} edges {edges}\n");
        }
    }
    // In the order read: both arms at the base, then both at the end.
    if uuids[0] != uuids[2] || uuids[1] != uuids[3] {
        return Err("a base and an end are not of one store".into());
    }
    if uuids[0] == uuids[1] {
        return Err("both arms' dumps are of one store".into());
    }
    for (arm, record) in ARMS.into_iter().zip(files.records) {
        hold_record(record, arm, run, &expected)?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use crate::arm;

    use super::super::record::StoreSeen;
    use super::super::{
        drive::{tests::recorded, WritePath},
        second::Payload,
    };
    use super::*;

    /// What the arm's read-back program would write of these rows.
    fn render(store: &Store, arm: &str) -> String {
        let hex = |bytes: &[u8]| match bytes {
            [] => "-".to_owned(),
            _ => bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
        };
        let mut out = format!("grax-store-rows 1\nstorage_engine {arm}\n");
        let mut families = 0;
        for name in FAMILIES {
            let Some(rows) = store.get(name) else {
                continue;
            };
            families += 1;
            out += &format!("family {name}\n");
            let mut preimage = Vec::new();
            for (key, value) in rows {
                out += &format!("{} {}\n", hex(key), hex(value));
                for field in [key, value] {
                    preimage.extend((field.len() as u64).to_be_bytes());
                    preimage.extend_from_slice(field);
                }
            }
            out += &format!("end {name} {} {}\n", rows.len(), sha256_hex(&preimage));
        }
        out + &format!("complete {families}\n")
    }

    fn stream(profile: &str, payload: Payload, edges: u64) -> Stream {
        let input = Input {
            profile: profile.into(),
            payload,
            edges,
            nodes_per_commit: 1,
            edges_per_commit: 1,
            loaded: 0,
        };
        input.stream().unwrap()
    }

    fn some_arm(arm: &str) -> Store {
        let stream = stream("tuning", Payload::ThreeProperty, 9);
        let mut store = for_arm(&derived(&stream, 9, 7, true).unwrap(), arm, 9);
        store
            .get_mut("meta")
            .unwrap()
            .insert(UUID.into(), (0..16).collect());
        store
    }

    /// The hashes are of dumps written by a separate implementation of the stream and the rows.
    #[test]
    fn the_derived_rows_are_those_of_a_second_implementation() {
        for (profile, payload, arm, hash) in [
            (
                "tuning",
                Payload::ThreeProperty,
                "redb",
                "4e1cfe52436f937004ea89cd0dae021f641ce5b21a3ba8d4f9997804e534e3f2",
            ),
            (
                "tuning",
                Payload::ThreeProperty,
                "rocksdb",
                "92076e5c5b12ade61a0a1350d2db8f2c09b7447f2dd7bcb2f1ba266e2cdf691d",
            ),
            (
                "holdout",
                Payload::OneProperty,
                "redb",
                "1b45455355b9080031494447e114d9eaa47663ba6e408f23e7329ad47f18b402",
            ),
            (
                "holdout",
                Payload::OneProperty,
                "rocksdb",
                "902af17543cecaf0a2d00ef05e750eaecd76b8925431f8ad784b443c6816d21d",
            ),
        ] {
            // Long enough for numbers that take two bytes in a record.
            let stream = stream(profile, payload, 200);
            let mut store = for_arm(&derived(&stream, 200, 7, true).unwrap(), arm, 200);
            store
                .get_mut("meta")
                .unwrap()
                .insert(UUID.into(), (0..16).collect());
            assert_eq!(
                sha256_hex(render(&store, arm).as_bytes()),
                hash,
                "{profile} {arm}"
            );
        }
    }

    /// Numbers past one byte, which only a store far larger than these tests' holds.
    #[test]
    fn a_number_of_more_bytes_keeps_each_continuation() {
        for (value, bytes) in [
            (127, &[0x7f][..]),
            (128, &[0x80, 0x01]),
            (300, &[0xac, 0x02]),
            (16_384, &[0x80, 0x80, 0x01]),
        ] {
            let mut out = Vec::new();
            varint(&mut out, value);
            assert_eq!(out, bytes, "{value}");
        }
    }

    #[test]
    fn a_dump_gives_back_the_rows_it_was_written_from() {
        for arm in ARMS {
            let store = some_arm(arm);
            assert_eq!(read(&render(&store, arm), arm).unwrap(), store);
        }
    }

    #[test]
    fn a_dump_that_is_not_whole_and_unaltered_is_refused() {
        let text = render(&some_arm("rocksdb"), "rocksdb");
        let value = "6e6578745f656467655f6964 0000000000000009";
        for altered in [
            text[..text.len() - 1].to_owned(),
            text.replace("complete 25\n", ""),
            text.replace("complete 25", "complete 24"),
            text.clone() + "more\n",
            text.replace(value, "6e6578745f656467655f6964 000000000000000a"),
            text.replace(value, "6e6578745f656467655f6964 0"),
            text.replace("family out_adj", "family in_adj"),
            text.replace("grax-store-rows 1", "grax-store-rows 2"),
        ] {
            assert_ne!(altered, text);
            assert!(read(&altered, "rocksdb").is_err(), "{altered}");
        }
        assert!(read(&text, "redb").is_err());
        let text = render(&some_arm("rocksdb"), "other");
        let refused = read(&text, "other").unwrap_err().to_string();
        assert_eq!(refused, "no engine of that name");
    }

    #[test]
    fn a_key_that_is_there_twice_is_refused() {
        let store = some_arm("rocksdb");
        let text = render(&store, "rocksdb");
        let rows: Vec<_> = store["in_adj"].iter().collect();
        let hex = |bytes: &[u8]| {
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        let line = |(key, value): (&[u8], &[u8])| format!("{} {}\n", hex(key), hex(value));
        let (key, value) = rows[0];
        let other = big(99);
        for again in [value, &other] {
            // The end line's count and digest are of every line, the second copy too.
            let listed = [(key, value), (key, again)];
            let listed = listed.into_iter().chain(rows[1..].iter().copied());
            let (mut lines, mut preimage, mut count) = (String::new(), Vec::new(), 0);
            for (key, value) in listed {
                lines += &line((key.as_slice(), value.as_slice()));
                count += 1;
                for field in [key, value] {
                    preimage.extend((field.len() as u64).to_be_bytes());
                    preimage.extend_from_slice(field);
                }
            }
            let start = text.find("family in_adj\n").unwrap() + "family in_adj\n".len();
            let stop = start + text[start..].find("family ").unwrap();
            let end = format!("end in_adj {count} {}\n", sha256_hex(&preimage));
            let altered = format!("{}{lines}{end}{}", &text[..start], &text[stop..]);
            let why = read(&altered, "rocksdb").unwrap_err().to_string();
            assert!(why.contains("is there twice"), "{why}");
        }
    }

    #[test]
    fn a_row_altered_missing_or_added_is_refused() {
        let expected = some_arm("rocksdb");
        hold(&expected, &expected).unwrap();
        let mut altered = 0;
        for (&name, rows) in &expected {
            let Some((key, value)) = rows.iter().next() else {
                continue;
            };
            altered += 1;
            let mut other = value.clone();
            other.push(1);
            let mut added = key.clone();
            added.push(1);
            for change in [
                (key, Some(other)),
                (key, None),
                (&added, Some(value.clone())),
            ] {
                let mut found = expected.clone();
                let rows = found.get_mut(name).unwrap();
                match change {
                    (key, Some(value)) => rows.insert(key.clone(), value),
                    (key, None) => rows.remove(key),
                };
                let why = hold(&found, &expected).unwrap_err();
                assert!(why.starts_with(name), "{why}");
            }
        }
        assert_eq!(altered, 13, "the families with rows");
        let mut found = expected.clone();
        found.remove("stat_index_value_count");
        assert!(hold(&found, &expected).is_err());
    }

    #[test]
    fn the_two_arms_differ_only_as_stated() {
        let (redb, rocks) = (some_arm("redb"), some_arm("rocksdb"));
        assert!(hold(&redb, &rocks).is_err());
        let with = |store: &Store, key: &str, value: Option<Vec<u8>>| {
            let mut store = store.clone();
            let meta = store.get_mut("meta").unwrap();
            match value {
                Some(value) => meta.insert(key.into(), value),
                None => meta.remove(key.as_bytes()),
            };
            store
        };
        hold(&with(&redb, "uuid", Some(vec![7; 16])), &redb).unwrap();
        for (store, key, value) in [
            (&redb, "uuid", Some(vec![7; 15])),
            (&redb, "schema_version", Some(big(5))),
            (&rocks, "schema_version", Some(big(3))),
            (&rocks, "storage_engine", Some(b"redb".to_vec())),
            (&redb, "stat_edges_created", Some(big(9))),
            (&rocks, "stat_edges_created", None),
            (&redb, "stat_max_degree_upper_bound", Some(big(1))),
            (&rocks, "stat_max_degree_upper_bound", Some(big(0))),
        ] {
            assert!(hold(&with(store, key, value), store).is_err(), "{key}");
        }
        assert!(!redb.contains_key("stat_index_value_count"));
        let mut counted = rocks.clone();
        let counts = counted.get_mut("stat_index_value_count").unwrap();
        counts.insert(vec![0], vec![0]);
        assert!(hold(&counted, &rocks).is_err());
    }

    /// The run a record of this build's arm was made by, and what its input expects.
    fn a_run() -> (Run, Expected, Value) {
        let record = serde_json::to_value(recorded(false, false)).unwrap();
        let run = json!({
            "scope": "test",
            "cell": record["cell"],
            "repetition": 0,
            "session": "s",
            "binary_sha256": "0".repeat(64),
            "supplied": {},
        });
        let run: Run = serde_json::from_value(run).unwrap();
        let expected = expect(&run.cell.input, &run.cell.phases).unwrap();
        (run, expected, record)
    }

    const PREFIX_PAYLOADS: [Payload; 2] = [Payload::ThreeProperty, Payload::OneProperty];

    /// The hashes are of dumps a separate implementation of the rows wrote from the prefix's edges,
    /// which the replay's pinned digests hold to the workload crate's.
    #[test]
    fn the_prefix_s_derived_rows_are_those_of_a_second_implementation() {
        const HASHES: [[&str; 2]; 2] = [
            [
                "858ef5b9b36b3bbc86d4c091523d2ae86c604420e31063560fb0d95d78a5b6b6",
                "de875241b299d31e9fb3f088ffa25d042c6a79cfece042898d45f5731925eef9",
            ],
            [
                "a8ee4b7aa6cf2ad2f143008e752e27a8de620db3198993210da88047cedfd8a1",
                "0517236a8d8338681c9102c74c18bd03c1e15a21d29ca0869e208c852c029900",
            ],
        ];
        for (payload, hashes) in PREFIX_PAYLOADS.into_iter().zip(HASHES) {
            let (run, ..) = a_prefix_run(payload);
            let stream = run.cell.input.of_stream().unwrap().stream().unwrap();
            for (arm, hash) in ARMS.into_iter().zip(hashes) {
                let mut store = for_arm(&derived(&stream, 1_001, 7, false).unwrap(), arm, 1_001);
                store
                    .get_mut("meta")
                    .unwrap()
                    .insert(UUID.into(), (0..16).collect());
                assert_eq!(sha256_hex(render(&store, arm).as_bytes()), hash, "{arm}");
            }
        }
    }

    /// A run on the remapped prefix: the base by the replay's writes, then an interval by each
    /// write path. The record is a run's of this build, told of this cell.
    fn a_prefix_run(payload: Payload) -> (Run, Expected, Value) {
        let (run, _, mut record) = a_run();
        let mut run = run;
        run.cell.input = Input {
            profile: prefix::PROFILE.into(),
            payload,
            edges: 1_001,
            nodes_per_commit: 10_000,
            edges_per_commit: 32,
            loaded: 500,
        }
        .into();
        let apply = |write_path, edges_per_commit, end| Phase::Apply {
            write_path,
            edges_per_commit,
            end,
        };
        run.cell.phases = vec![
            apply(WritePath::Ordinary, 8, 750),
            apply(WritePath::Ingest, 100, 1_001),
        ];
        let expected = expect(&run.cell.input, &run.cell.phases).unwrap();
        record["cell"] = serde_json::to_value(&run.cell).unwrap();
        record["base_commits"] = json!(expected.base().unwrap().commits);
        record["end"] = serde_json::to_value(expected.after[1].at).unwrap();
        // The record's run also looked up and maintained; this cell only applies.
        let applied = record["phases"].as_array_mut().unwrap();
        applied.retain(|phase| phase["kind"] == "apply");
        assert_eq!(applied.len(), 2);
        for ((phase, point), told) in applied
            .iter_mut()
            .zip(&expected.after)
            .zip(&run.cell.phases)
        {
            let told = serde_json::to_value(told).unwrap();
            for name in ["write_path", "edges_per_commit", "end"] {
                phase["details"][name] = told[name].clone();
            }
            phase["details"]["grouping"] = json!(format!("{:016x}", point.grouping));
        }
        (run, expected, record)
    }

    #[test]
    fn both_arms_of_the_prefix_are_held_to_it_and_planted_drift_is_refused() {
        for payload in PREFIX_PAYLOADS {
            let (run, expected, record) = a_prefix_run(payload);
            let stream = run.cell.input.of_stream().unwrap().stream().unwrap();
            let base = expected.base().unwrap().commits;
            let last = expected.after[1].at.commits;
            let rows = |arm: &str, uuid: u8, edges: u64, commits: u64, named: bool| {
                let common = derived(&stream, edges, commits, named).unwrap();
                let mut store = for_arm(&common, arm, edges);
                store
                    .get_mut("meta")
                    .unwrap()
                    .insert(UUID.into(), vec![uuid; 16]);
                store
            };
            let dump =
                |arm, uuid, edges, commits| render(&rows(arm, uuid, edges, commits, false), arm);
            let bases = [dump("redb", 1, 500, base), dump("rocksdb", 2, 500, base)];
            let ends = [
                dump("redb", 1, 1_001, last),
                dump("rocksdb", 2, 1_001, last),
            ];
            let records = ARMS.map(|arm| {
                let mut record: Record = serde_json::from_value(record.clone()).unwrap();
                crate::paired::record::tests::as_engine(&mut record, arm);
                let mut check = BaseCheck::of(&run, &expected, arm).unwrap();
                // Each arm has a store of its own.
                let own = u8::from(arm == "redb");
                check.store = Some(StoreSeen {
                    root: own.into(),
                    mark: own.to_string().repeat(64),
                });
                record.base_check = Some(check);
                serde_json::to_string(&record).unwrap()
            });
            let compare = |end: [&str; 2], records: [&str; 2]| {
                let [redb, rocksdb] = &bases;
                let files = Files {
                    base: [redb, rocksdb],
                    end,
                    records,
                };
                parity(&run, &files).map_err(|why| why.to_string())
            };
            let held = [records[0].as_str(), records[1].as_str()];
            let [redb, rocksdb] = [ends[0].as_str(), ends[1].as_str()];
            let report = compare([redb, rocksdb], held).unwrap();
            assert_eq!(report.lines().count(), 4);

            for (at, arm) in ARMS.into_iter().enumerate() {
                let right = rows(arm, at as u8 + 1, 1_001, last, false);
                let refused = |altered: String| {
                    let mut end = [redb, rocksdb];
                    end[at] = &altered;
                    compare(end, held).unwrap_err()
                };
                // Wrong state, in each write path's interval.
                for edge in [600, 900] {
                    let mut store = right.clone();
                    let row = store.get_mut("edges").unwrap().get_mut(&big(edge)).unwrap();
                    *row.last_mut().unwrap() ^= 1;
                    let why = refused(render(&store, arm));
                    assert!(why.contains("end: edges holds another value"), "{why}");
                    // An arriving row that names the edge's ends the wrong way round.
                    let held = stream.edge(edge).unwrap();
                    let key = |node: u64| {
                        [
                            big(node),
                            small(held.relation.try_into().unwrap()),
                            big(edge),
                        ]
                        .concat()
                    };
                    assert_ne!(held.src, held.dst);
                    let mut store = right.clone();
                    let arriving = store.get_mut("in_adj").unwrap();
                    assert!(arriving.remove(&key(held.dst)).is_some());
                    arriving.insert(key(held.src), big(held.dst));
                    let why = refused(render(&store, arm));
                    assert!(why.contains("end: in_adj "), "{why}");
                }
                // A row listed twice.
                let text = render(&right, arm);
                let start = text.find("family out_adj\n").unwrap() + "family out_adj\n".len();
                let line = &text[start..start + text[start..].find('\n').unwrap() + 1];
                let why = refused(text.replacen(line, &line.repeat(2), 1));
                assert!(why.contains("is there twice"), "{why}");
                // The commits of another grouping, and the names of a generated input.
                for other in [
                    rows(arm, at as u8 + 1, 1_001, last + 1, false),
                    rows(arm, at as u8 + 1, 1_001, last, true),
                ] {
                    let why = refused(render(&other, arm));
                    assert!(why.contains("end: "), "{why}");
                }
                // A record of another grouping, or of another input's digests.
                let apply = "/phases/1/details/grouping";
                for (path, value, told) in [
                    (apply, json!("0000000000000000"), "grouped"),
                    ("/end/state/rows", json!(1), "end"),
                    ("/base_commits", json!(base + 1), "base"),
                ] {
                    let mut altered: Value = serde_json::from_str(held[at]).unwrap();
                    let slot = altered.pointer_mut(path).unwrap();
                    assert_ne!(*slot, value);
                    *slot = value;
                    let altered = altered.to_string();
                    let mut records = held;
                    records[at] = &altered;
                    let why = compare([redb, rocksdb], records).unwrap_err();
                    assert!(why.contains(told), "{why}");
                }
            }
        }
    }

    #[test]
    fn a_record_of_another_run_arm_or_grouping_is_refused() {
        let (run, expected, record) = a_run();
        let held = |record: &Value, arm: &str| {
            hold_record(&record.to_string(), arm, &run, &expected).map_err(|why| why.to_string())
        };
        held(&record, arm::ARM).unwrap();
        let other = ARMS.into_iter().find(|other| *other != arm::ARM).unwrap();
        assert!(held(&record, other).unwrap_err().contains("build"));
        let apply = record["phases"]
            .as_array()
            .unwrap()
            .iter()
            .position(|phase| phase["kind"] == "apply")
            .unwrap();
        for (change, told) in [
            (("/cell/name", json!("another")), "another cell"),
            (("/scope", json!("another")), "scope"),
            (("/repetition", json!(1)), "for this run"),
            (
                ("/base_commits", json!(expected.base().unwrap().commits + 1)),
                "base",
            ),
            (
                ("/base_check/expected_sha256", json!("1".repeat(64))),
                "not checked for this run and input",
            ),
            (
                ("/base_check/session", json!("another")),
                "not checked for this run and input",
            ),
            (
                (
                    "/end/commits",
                    json!(record["end"]["commits"].as_u64().unwrap() + 1),
                ),
                "end",
            ),
            (
                (
                    &format!("/phases/{apply}/details/grouping") as &str,
                    json!("0000000000000000"),
                ),
                "grouped",
            ),
        ] {
            let mut altered = record.clone();
            *altered.pointer_mut(change.0).unwrap() = change.1;
            let why = held(&altered, arm::ARM).unwrap_err();
            assert!(why.contains(told), "{why}");
        }
        // A record without one of its cell's phases is no record at all.
        let mut fewer = record.clone();
        fewer["phases"].as_array_mut().unwrap().remove(apply);
        assert!(held(&fewer, arm::ARM).is_err());
    }

    #[test]
    fn both_arms_at_both_points_are_held_to_the_input() {
        let (run, expected, record) = a_run();
        let (input, phases) = (run.cell.input.of_stream().unwrap(), &run.cell.phases);
        let stream = input.stream().unwrap();
        let last = expected.after.last().unwrap().at;
        let dump = |arm: &str, uuid: u8, edges: u64, commits: u64| {
            let mut store = for_arm(&derived(&stream, edges, commits, true).unwrap(), arm, edges);
            store
                .get_mut("meta")
                .unwrap()
                .insert(UUID.into(), vec![uuid; 16]);
            render(&store, arm)
        };
        // The driver's own commit is in the store's count and not in the stream's.
        let at_base = |arm, uuid| {
            dump(
                arm,
                uuid,
                input.loaded,
                expected.base().unwrap().commits + 1,
            )
        };
        let at_end = |arm, uuid| dump(arm, uuid, held_edges(input, phases), last.commits + 1);
        let base = [at_base("redb", 1), at_base("rocksdb", 2)];
        let end = [at_end("redb", 1), at_end("rocksdb", 2)];
        assert!(held_edges(input, phases) > input.loaded);
        let records = ARMS.map(|arm| {
            let mut record: Record = serde_json::from_value(record.clone()).unwrap();
            crate::paired::record::tests::as_engine(&mut record, arm);
            serde_json::to_string(&record).unwrap()
        });
        let ends = |end: [&str; 2], base: [&str; 2]| {
            let [redb, rocksdb] = &records;
            let files = Files {
                base,
                end,
                records: [redb, rocksdb],
            };
            parity(&run, &files).map_err(|why| why.to_string())
        };
        let [b0, b1] = &base;
        let [e0, e1] = &end;
        let report = ends([e0, e1], [b0, b1]).unwrap();
        assert_eq!(report.lines().count(), 4);
        for (end, base, at) in [
            ([b0, e1], [b0, b1], "redb end"),
            ([e0, b1], [b0, b1], "rocksdb end"),
            ([e0, e1], [e0, b1], "redb base"),
            ([e0, e1], [b0, e1], "rocksdb base"),
        ] {
            let why = ends(end.map(String::as_str), base.map(String::as_str)).unwrap_err();
            assert!(why.starts_with(at), "{why}");
        }
        for uuid in [2, 3] {
            let other = at_end("redb", uuid);
            let why = ends([&other, e1], [b0, b1]).unwrap_err();
            assert!(why.contains("not of one store"), "{why}");
        }
        let other = at_end("rocksdb", 3);
        let why = ends([e0, &other], [b0, b1]).unwrap_err();
        assert!(why.contains("not of one store"), "{why}");
        let (base, end) = (at_base("rocksdb", 1), at_end("rocksdb", 1));
        let why = ends([e0, &end], [b0, &base]).unwrap_err();
        assert!(why.contains("both arms"), "{why}");
    }
}
