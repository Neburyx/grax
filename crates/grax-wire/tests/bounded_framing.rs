//! Criterion 2 (as amended): bounded encoders, the response size checks, `BufferedRowsWriter` and
//! the `MIN_RESPONSE_BYTES` commit-truth floor.

use grax_core::{
    DatabaseId, EdgeId, EdgeSnapshot, LabelId, NodeId, NodeSnapshot, PathSnapshot, PropKeyId,
    PropMap, RelTypeId, ResultCell, Value,
};
use grax_wire::{
    convert_value, encode_buffered_json, encode_buffered_json_value, encode_ndjson_record,
    encode_ndjson_record_capped, to_json, BufferedRowsWriter, EntityNameResolver, WireCell,
    WireEffectiveDeadline, WireError, WireIndexJobState, WireNdjsonHeader, WireNdjsonRecord,
    WireNdjsonRow, WireNode, WirePath, WirePlanDocument, WirePlanNode, WireQueryHandle,
    WireResponse, WireResponseBody, WireStats, WireTerminalBody, WireTerminalEnvelope,
    WireTerminalStats, WireValue, WireVersion, MAX_VALUE_BYTES, MIN_RESPONSE_BYTES,
};
use proptest::prelude::*;

const DB: DatabaseId = DatabaseId(0x1234);
const OVERFLOW: WireError = WireError::ResponseBufferOverflow;

fn handle() -> WireQueryHandle {
    WireQueryHandle::from_bytes([7; 16])
}

fn deadline() -> WireEffectiveDeadline {
    WireEffectiveDeadline {
        timeout_ms: 30_000,
        clamped: false,
    }
}

fn columns(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// Resolves label 7, relationship type 8 and property key 9; every other id is a miss.
struct Names;

impl EntityNameResolver for Names {
    fn label(&self, id: LabelId) -> Result<&str, WireError> {
        match id {
            LabelId(7) => Ok("Person"),
            _ => Err(WireError::UnresolvedName {
                kind: "label",
                id: id.get(),
            }),
        }
    }

    fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
        match id {
            RelTypeId(8) => Ok("KNOWS"),
            _ => Err(WireError::UnresolvedName {
                kind: "relationship type",
                id: id.get(),
            }),
        }
    }

    fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
        match id {
            PropKeyId(9) => Ok("name"),
            _ => Err(WireError::UnresolvedName {
                kind: "property key",
                id: id.get(),
            }),
        }
    }
}

fn str_cell(len: usize) -> WireCell {
    WireCell::Str("s".repeat(len))
}

/// A string cell whose canonical encoding is exactly `len` bytes (`len >= 2`).
fn cell_of_len(len: usize) -> WireCell {
    str_cell(len - 2)
}

fn wire_node() -> WireCell {
    WireCell::Node(WireNode {
        db: DB,
        id: NodeId(3),
        labels: vec!["Person".to_owned()],
        props: [("name".to_owned(), WireCell::Str("Ada".to_owned()))]
            .into_iter()
            .collect(),
    })
}

/// Cells covering the native, tagged, escaped and entity encodings.
fn sample_cells() -> Vec<WireCell> {
    vec![
        WireCell::Str("plain".to_owned()),
        WireCell::Int(1 << 60),
        WireCell::Bytes(vec![0, 1, 2, 255]),
        WireCell::Float(f64::NAN),
        WireCell::Map(
            [("$grax".to_owned(), WireCell::Bool(true))]
                .into_iter()
                .collect(),
        ),
        wire_node(),
    ]
}

fn nested(depth: usize, inner: WireCell) -> WireCell {
    (0..depth).fold(inner, |cell, _| WireCell::List(vec![cell]))
}

fn bad_path() -> WireCell {
    WireCell::Path(WirePath {
        db: DB,
        nodes: vec![],
        edges: vec![],
    })
}

fn plan_chain(depth: usize) -> WirePlanDocument {
    let node = |id: u64, children| WirePlanNode {
        id,
        name: "Op".to_owned(),
        args: vec![],
        children,
        profile: None,
    };
    let mut root = node(depth as u64, vec![]);
    for id in (0..depth as u64).rev() {
        root = node(id, vec![root]);
    }
    WirePlanDocument {
        segments: vec![root],
    }
}

fn response(body: WireResponseBody) -> WireResponse {
    WireResponse {
        format_version: WireVersion::CURRENT,
        handle: Some(handle()),
        effective_deadline: Some(deadline()),
        body,
    }
}

fn rows_body(rows: Vec<Vec<WireCell>>) -> WireResponseBody {
    WireResponseBody::Rows {
        columns: columns(&["a", "b"]),
        stats: WireStats {
            rows_returned: rows.len() as u64,
        },
        rows,
    }
}

fn terminal() -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: Some(handle()),
        effective_deadline: Some(deadline()),
        body: WireTerminalBody::Clean {
            stats: WireTerminalStats { rows_returned: 3 },
        },
    }
}

fn responses() -> Vec<WireResponse> {
    vec![
        response(rows_body(vec![sample_cells(), vec![WireCell::Null]])),
        response(WireResponseBody::Write {
            columns: columns(&["n"]),
            rows: vec![vec![wire_node()]],
            stats: WireStats { rows_returned: 1 },
        }),
        response(WireResponseBody::Ddl {
            job_id: 4,
            index_id: 5,
            generation: 6,
            state: WireIndexJobState::Building,
        }),
        response(WireResponseBody::Plan {
            plan: plan_chain(3),
        }),
        response(WireResponseBody::Committed),
    ]
}

fn records() -> Vec<WireNdjsonRecord> {
    vec![
        WireNdjsonRecord::Header(WireNdjsonHeader {
            format_version: WireVersion::CURRENT,
            columns: columns(&["a", "b"]),
        }),
        WireNdjsonRecord::Row(WireNdjsonRow {
            values: sample_cells(),
        }),
        WireNdjsonRecord::Terminal(terminal()),
    ]
}

/// One encodable document of every framed kind.
enum Sample {
    Response(WireResponse),
    Terminal(WireTerminalEnvelope),
    Record(WireNdjsonRecord),
}

impl Sample {
    fn json(&self) -> String {
        match self {
            Sample::Response(r) => to_json(r),
            Sample::Terminal(t) => to_json(t),
            Sample::Record(r) => to_json(r),
        }
        .expect("sample encodes")
    }

    /// `encode_buffered_json` for a response (checked equal to the `_value` form), else `_value`.
    fn buffered(&self, cap: usize) -> Result<Vec<u8>, WireError> {
        match self {
            Sample::Response(r) => {
                let specific = encode_buffered_json(r, cap);
                assert_eq!(specific, encode_buffered_json_value(r, cap));
                specific
            }
            Sample::Terminal(t) => encode_buffered_json_value(t, cap),
            Sample::Record(r) => encode_buffered_json_value(r, cap),
        }
    }

    fn ndjson(&self, cap: usize) -> Result<String, WireError> {
        match self {
            Sample::Response(r) => encode_ndjson_record_capped(r, cap),
            Sample::Terminal(t) => encode_ndjson_record_capped(t, cap),
            Sample::Record(r) => encode_ndjson_record_capped(r, cap),
        }
    }

    fn uncapped(&self) -> Result<String, WireError> {
        match self {
            Sample::Response(r) => encode_ndjson_record(r),
            Sample::Terminal(t) => encode_ndjson_record(t),
            Sample::Record(r) => encode_ndjson_record(r),
        }
    }
}

fn samples() -> Vec<Sample> {
    let mut all: Vec<Sample> = responses().into_iter().map(Sample::Response).collect();
    all.push(Sample::Terminal(terminal()));
    all.extend(records().into_iter().map(Sample::Record));
    all
}

#[test]
fn buffered_encoders_fit_exactly_at_the_encoded_length() {
    for sample in samples() {
        let json = sample.json();
        let len = json.len();
        assert_eq!(
            sample.buffered(len),
            Ok(json.clone().into_bytes()),
            "{json}"
        );
        assert_eq!(sample.buffered(len - 1), Err(OVERFLOW), "{json}");
        assert_eq!(sample.buffered(0), Err(OVERFLOW), "{json}");
    }
}

#[test]
fn ndjson_cap_counts_the_newline() {
    for sample in samples() {
        let json = sample.json();
        let len = json.len();
        assert_eq!(sample.ndjson(len + 1), Ok(format!("{json}\n")), "{json}");
        assert_eq!(sample.ndjson(len), Err(OVERFLOW), "{json}");
    }
}

proptest! {
    #[test]
    fn capped_output_never_exceeds_the_cap(index in 0usize..9, seed in any::<usize>()) {
        let all = samples();
        let sample = &all[index % all.len()];
        let len = sample.json().len();
        let cap = seed % (len + 3);
        match sample.buffered(cap) {
            Ok(bytes) => {
                prop_assert!(cap >= len);
                prop_assert!(bytes.len() <= cap);
            }
            Err(e) => {
                prop_assert!(cap < len);
                prop_assert_eq!(e, OVERFLOW);
            }
        }
        match sample.ndjson(cap) {
            Ok(line) => {
                prop_assert!(cap > len);
                prop_assert!(line.len() <= cap);
            }
            Err(e) => {
                prop_assert!(cap <= len);
                prop_assert_eq!(e, OVERFLOW);
            }
        }
    }
}

#[test]
fn uncapped_ndjson_is_json_plus_newline() {
    for sample in samples() {
        assert_eq!(sample.uncapped(), Ok(format!("{}\n", sample.json())));
    }
    // embedded_backend.rs:1278-1284, built as presentation.rs:398-425 does.
    let mut out = encode_ndjson_record(&WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: vec![],
    }))
    .unwrap();
    out.push_str(
        &encode_ndjson_record(&WireNdjsonRecord::Row(WireNdjsonRow { values: vec![] })).unwrap(),
    );
    out.push_str(
        &encode_ndjson_record(&WireNdjsonRecord::Terminal(WireTerminalEnvelope {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: WireTerminalBody::Clean {
                stats: WireTerminalStats { rows_returned: 1 },
            },
        }))
        .unwrap(),
    );
    assert_eq!(
        out,
        "{\"kind\":\"header\",\"format_version\":2,\"columns\":[]}\n\
         {\"kind\":\"row\",\"values\":[]}\n\
         {\"kind\":\"terminal\",\"format_version\":2,\"handle\":null,\"effective_deadline\":null,\
         \"body\":{\"kind\":\"clean\",\"stats\":{\"rows_returned\":1}}}\n"
    );
}

#[test]
fn encoder_errors_keep_their_types() {
    let ample = 4 * MAX_VALUE_BYTES;
    let deep_plan = response(WireResponseBody::Plan {
        plan: plan_chain(65),
    });
    let large_cell = response(rows_body(vec![vec![cell_of_len(MAX_VALUE_BYTES + 1)]]));
    let large_row = WireNdjsonRecord::Row(WireNdjsonRow {
        values: vec![cell_of_len(MAX_VALUE_BYTES + 1)],
    });
    for (doc, expected) in [
        (&deep_plan, WireError::NestingTooDeep),
        (&large_cell, WireError::ValueTooLarge),
    ] {
        assert_eq!(encode_buffered_json(doc, ample), Err(expected.clone()));
        assert_eq!(
            encode_buffered_json_value(doc, ample),
            Err(expected.clone())
        );
        assert_eq!(encode_ndjson_record_capped(doc, ample), Err(expected));
    }
    // U-33: with no preflight, a capped encode of an over-size cell stays `ValueTooLarge`.
    assert_eq!(
        encode_ndjson_record_capped(&large_row, ample),
        Err(WireError::ValueTooLarge)
    );
    let non_native = WireValue::Int(i64::MAX);
    assert_eq!(
        encode_buffered_json_value(&non_native, ample),
        Err(WireError::UnsupportedValue)
    );
    assert_eq!(
        encode_ndjson_record_capped(&non_native, ample),
        Err(WireError::UnsupportedValue)
    );
}

#[test]
fn cell_size_check_is_exact_at_the_canonical_length() {
    for cell in sample_cells()
        .into_iter()
        .chain([WireCell::Null, cell_of_len(2)])
    {
        let len = to_json(&cell).unwrap().len();
        assert_eq!(cell.validate_response_size(len), Ok(()), "{cell:?}");
        assert_eq!(
            cell.validate_response_size(len - 1),
            Err(OVERFLOW),
            "{cell:?}"
        );
    }
    // The limit is min(n, MAX_VALUE_BYTES), reported as the response-direction error (U-33).
    assert_eq!(
        cell_of_len(MAX_VALUE_BYTES).validate_response_size(usize::MAX),
        Ok(())
    );
    assert_eq!(
        cell_of_len(MAX_VALUE_BYTES + 1).validate_response_size(usize::MAX),
        Err(OVERFLOW)
    );
    assert_eq!(
        cell_of_len(MAX_VALUE_BYTES + 1).validate_response_size(MAX_VALUE_BYTES + 1),
        Err(OVERFLOW)
    );
}

#[test]
fn cell_size_check_validates_first() {
    assert_eq!(
        nested(64, WireCell::Null).validate_response_size(usize::MAX),
        Ok(())
    );
    let deep = nested(65, WireCell::Null);
    assert_eq!(
        deep.validate_response_size(0),
        Err(WireError::NestingTooDeep)
    );
    assert_eq!(
        deep.validate_response_size(usize::MAX),
        Err(WireError::NestingTooDeep)
    );
    let deep_and_large = nested(65, cell_of_len(MAX_VALUE_BYTES + 1));
    assert_eq!(
        deep_and_large.validate_response_size(0),
        Err(WireError::NestingTooDeep)
    );
    assert_eq!(
        bad_path().validate_response_size(0),
        Err(WireError::InvalidEntity)
    );
    assert_eq!(
        WireCell::List(vec![bad_path()]).validate_response_size(usize::MAX),
        Err(WireError::InvalidEntity)
    );
}

#[test]
fn response_size_check_covers_rows_and_write_cells() {
    let small = cell_of_len(10);
    let big = cell_of_len(20);
    for make in [
        rows_body as fn(Vec<Vec<WireCell>>) -> WireResponseBody,
        |rows: Vec<Vec<WireCell>>| WireResponseBody::Write {
            columns: columns(&["a"]),
            stats: WireStats {
                rows_returned: rows.len() as u64,
            },
            rows,
        },
    ] {
        let passing = response(make(vec![
            vec![small.clone()],
            vec![small.clone(), small.clone()],
        ]));
        assert_eq!(passing.validate_response_sizes(10), Ok(()));
        let failing = response(make(vec![
            vec![small.clone()],
            vec![small.clone(), big.clone()],
        ]));
        assert_eq!(failing.validate_response_sizes(19), Err(OVERFLOW));
        assert_eq!(failing.validate_response_sizes(20), Ok(()));
        let invalid = response(make(vec![vec![big.clone(), bad_path()]]));
        assert_eq!(invalid.validate_response_sizes(0), Err(OVERFLOW));
        assert_eq!(
            invalid.validate_response_sizes(20),
            Err(WireError::InvalidEntity)
        );
        assert_eq!(response(make(vec![])).validate_response_sizes(0), Ok(()));
    }
    for body in [
        WireResponseBody::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state: WireIndexJobState::Online,
        },
        WireResponseBody::Plan {
            plan: plan_chain(2),
        },
        WireResponseBody::Committed,
    ] {
        assert_eq!(response(body).validate_response_sizes(0), Ok(()));
    }
}

/// Every capped encoder over `caps`: any failure must be the cap, never a per-cell error.
fn assert_only_overflow(response: &WireResponse, record: &WireNdjsonRecord, caps: &[usize]) {
    for &cap in caps {
        for result in [
            encode_buffered_json(response, cap).map(drop),
            encode_buffered_json_value(response, cap).map(drop),
            encode_ndjson_record_capped(response, cap).map(drop),
            encode_buffered_json_value(record, cap).map(drop),
            encode_ndjson_record_capped(record, cap).map(drop),
        ] {
            assert!(
                matches!(result, Ok(()) | Err(OVERFLOW)),
                "cap {cap}: {result:?}"
            );
        }
    }
}

#[test]
fn passing_cells_fail_capped_encoders_only_by_overflow() {
    let cells = sample_cells();
    let n = cells
        .iter()
        .map(|c| to_json(c).unwrap().len())
        .max()
        .unwrap();
    assert!(cells.iter().all(|c| c.validate_response_size(n).is_ok()));
    let rows = response(rows_body(vec![cells.clone()]));
    let record = WireNdjsonRecord::Row(WireNdjsonRow { values: cells });
    let len = to_json(&rows).unwrap().len();
    assert_only_overflow(&rows, &record, &(0..=len + 1).collect::<Vec<_>>());

    let max = cell_of_len(MAX_VALUE_BYTES);
    assert_eq!(max.validate_response_size(MAX_VALUE_BYTES), Ok(()));
    let rows = response(rows_body(vec![vec![max.clone()]]));
    let record = WireNdjsonRecord::Row(WireNdjsonRow { values: vec![max] });
    let len = to_json(&rows).unwrap().len();
    let caps = [
        0,
        1,
        100,
        MAX_VALUE_BYTES - 1,
        MAX_VALUE_BYTES,
        len - 1,
        len,
        len + 1,
    ];
    assert_only_overflow(&rows, &record, &caps);
}

fn core_node(label: u32) -> ResultCell {
    ResultCell::Node(NodeSnapshot {
        db: DB,
        id: NodeId(1),
        labels: vec![LabelId(label)],
        props: [(PropKeyId(9), Value::Str("Ada".to_owned()))]
            .into_iter()
            .collect::<PropMap>(),
    })
}

fn core_row(i: i64) -> Vec<ResultCell> {
    vec![
        ResultCell::Value(Value::Int(i)),
        core_node(7),
        ResultCell::Edge(EdgeSnapshot {
            db: DB,
            id: EdgeId(2),
            ty: RelTypeId(8),
            src: NodeId(1),
            dst: NodeId(3),
            props: PropMap::new(),
        }),
        ResultCell::Path(PathSnapshot {
            db: DB,
            nodes: vec![NodeId(1), NodeId(3)],
            edges: vec![EdgeId(2)],
        }),
    ]
}

fn str_row(len: usize) -> Vec<ResultCell> {
    vec![ResultCell::Value(Value::Str("s".repeat(len - 2)))]
}

/// `to_json` of the `WireResponse` the writer must reproduce.
fn identity(
    handle: Option<WireQueryHandle>,
    effective_deadline: Option<WireEffectiveDeadline>,
    columns: &[String],
    rows: &[Vec<ResultCell>],
) -> Vec<u8> {
    let rows: Vec<Vec<WireCell>> = rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|c| convert_value(c, &Names).unwrap())
                .collect()
        })
        .collect();
    let body = WireResponseBody::Rows {
        columns: columns.to_vec(),
        stats: WireStats {
            rows_returned: rows.len() as u64,
        },
        rows,
    };
    to_json(&WireResponse {
        format_version: WireVersion::CURRENT,
        handle,
        effective_deadline,
        body,
    })
    .unwrap()
    .into_bytes()
}

fn writer(max_response: usize, max_cell: usize, cols: &[String]) -> BufferedRowsWriter {
    BufferedRowsWriter::start_with_cell_cap(
        max_response,
        max_cell,
        WireVersion::CURRENT,
        Some(handle()),
        Some(deadline()),
        cols,
    )
    .expect("prefix fits")
}

#[test]
fn rows_writer_matches_to_json() {
    let handles = [Some(handle()), None];
    let deadlines = [Some(deadline()), None];
    for cols in [columns(&[]), columns(&["i", "n", "r", "p"])] {
        for count in [0, 1, 1025] {
            let rows: Vec<_> = (0..count).map(|i| core_row(i as i64)).collect();
            for h in &handles {
                for d in &deadlines {
                    let mut w = BufferedRowsWriter::start_with_cell_cap(
                        usize::MAX,
                        MAX_VALUE_BYTES,
                        WireVersion(1),
                        h.clone(),
                        *d,
                        &cols,
                    )
                    .unwrap();
                    for row in &rows {
                        w.write_result_row(row, &Names).unwrap();
                    }
                    let out = w.finish().unwrap();
                    assert_eq!(out, identity(h.clone(), *d, &cols, &rows));
                    assert!(out.starts_with(b"{\"format_version\":2,"));
                }
            }
        }
    }
}

#[test]
fn rows_writer_refuses_a_cap_below_the_floor() {
    let start = |cap, cols: &[String]| {
        BufferedRowsWriter::start_with_cell_cap(cap, 64, WireVersion::CURRENT, None, None, cols)
            .map(|w| w.finish())
    };
    assert_eq!(start(MIN_RESPONSE_BYTES - 1, &[]).err(), Some(OVERFLOW));
    assert_eq!(start(0, &[]).err(), Some(OVERFLOW));
    assert_eq!(
        start(MIN_RESPONSE_BYTES, &[]).unwrap(),
        Ok(identity(None, None, &[], &[]))
    );
    let long = vec!["c".repeat(MIN_RESPONSE_BYTES)];
    assert_eq!(start(MIN_RESPONSE_BYTES, &long).err(), Some(OVERFLOW));
}

#[test]
fn rows_writer_rejects_an_overflowing_row_whole() {
    let cols = columns(&["x"]);
    let accepted: Vec<_> = (0..3).map(core_row).collect();
    let full = identity(Some(handle()), Some(deadline()), &cols, &accepted);
    // Room for the three rows and the suffix: part of a fourth row would fit, but not all of it.
    let mut w = writer(full.len(), MAX_VALUE_BYTES, &cols);
    for row in &accepted {
        w.write_result_row(row, &Names).unwrap();
    }
    assert_eq!(w.write_result_row(&core_row(3), &Names), Err(OVERFLOW));
    assert_eq!(w.write_result_row(&core_row(4), &Names), Err(OVERFLOW));
    assert_eq!(w.finish(), Ok(full.clone()));

    // A cap that holds the rows but not the whole suffix fails at `finish`.
    let mut w = writer(full.len() - 1, MAX_VALUE_BYTES, &cols);
    for row in &accepted {
        w.write_result_row(row, &Names).unwrap();
    }
    assert_eq!(w.finish(), Err(OVERFLOW));
}

#[test]
fn cell_cap_rejection_adds_no_bytes_and_no_count() {
    let cols = columns(&["s"]);
    let mut w = writer(usize::MAX, 10, &cols);
    w.write_result_row(&str_row(10), &Names).unwrap();
    w.write_result_row(&str_row(4), &Names).unwrap();
    let rejected = [str_row(4), str_row(11)].concat();
    assert_eq!(w.write_result_row(&rejected, &Names), Err(OVERFLOW));
    w.write_result_row(&str_row(3), &Names).unwrap();
    let out = w.finish().unwrap();
    assert_eq!(
        out,
        identity(
            Some(handle()),
            Some(deadline()),
            &cols,
            &[str_row(10), str_row(4), str_row(3)]
        )
    );
    assert!(String::from_utf8(out)
        .unwrap()
        .ends_with("\"rows_returned\":3}}}"));
}

#[test]
fn writer_cell_cap_agrees_with_the_size_check() {
    let cols = columns(&["c"]);
    let rows: Vec<Vec<ResultCell>> = vec![
        str_row(2),
        str_row(40),
        vec![core_node(7)],
        core_row(1 << 60),
        vec![ResultCell::List(vec![core_node(7), core_node(7)])],
    ];
    for row in &rows {
        let cells: Vec<WireCell> = row
            .iter()
            .map(|c| convert_value(c, &Names).unwrap())
            .collect();
        let longest = cells
            .iter()
            .map(|c| to_json(c).unwrap().len())
            .max()
            .unwrap();
        for max_cell in longest - 1..=longest + 1 {
            let expected = cells
                .iter()
                .try_for_each(|c| c.validate_response_size(max_cell));
            let mut w = writer(usize::MAX, max_cell, &cols);
            assert_eq!(
                w.write_result_row(row, &Names),
                expected,
                "max_cell {max_cell}"
            );
            let accepted: Vec<_> = expected.iter().map(|()| row.clone()).collect();
            assert_eq!(
                w.finish(),
                Ok(identity(Some(handle()), Some(deadline()), &cols, &accepted))
            );
        }
    }
}

#[test]
fn resolver_miss_is_not_counted() {
    let cols = columns(&["n"]);
    let mut w = writer(usize::MAX, MAX_VALUE_BYTES, &cols);
    w.write_result_row(&[core_node(7)], &Names).unwrap();
    assert_eq!(
        w.write_result_row(&[ResultCell::Value(Value::Int(1)), core_node(99)], &Names),
        Err(WireError::UnresolvedName {
            kind: "label",
            id: 99
        })
    );
    assert_eq!(
        w.finish(),
        Ok(identity(
            Some(handle()),
            Some(deadline()),
            &cols,
            &[vec![core_node(7)]]
        ))
    );
}

proptest! {
    #[test]
    fn rows_writer_output_never_exceeds_the_cap(
        cap in MIN_RESPONSE_BYTES..1200,
        lens in proptest::collection::vec(2usize..120, 0..12),
    ) {
        let cols = columns(&["s"]);
        let mut accepted = Vec::new();
        let Ok(mut w) = BufferedRowsWriter::start_with_cell_cap(
            cap, 64, WireVersion::CURRENT, Some(handle()), Some(deadline()), &cols,
        ) else {
            return Err(TestCaseError::fail("the floor-sized prefix must fit"));
        };
        for len in lens {
            match w.write_result_row(&str_row(len), &Names) {
                Ok(()) => accepted.push(str_row(len)),
                Err(e) => prop_assert_eq!(e, OVERFLOW),
            }
        }
        let expected = identity(Some(handle()), Some(deadline()), &cols, &accepted);
        match w.finish() {
            Ok(out) => {
                prop_assert!(out.len() <= cap);
                prop_assert_eq!(out, expected);
            }
            Err(e) => {
                prop_assert_eq!(e, OVERFLOW);
                prop_assert!(expected.len() > cap);
            }
        }
    }
}

#[test]
fn largest_committed_envelope_fits_the_floor() {
    let largest = |version| WireResponse {
        format_version: version,
        handle: Some(handle()),
        effective_deadline: Some(WireEffectiveDeadline {
            timeout_ms: u64::MAX,
            clamped: false,
        }),
        body: WireResponseBody::Committed,
    };
    for version in [WireVersion::CURRENT, WireVersion(u32::MAX)] {
        let committed = largest(version);
        let buffered = encode_buffered_json(&committed, MIN_RESPONSE_BYTES).expect("fits");
        let line = encode_ndjson_record_capped(&committed, MIN_RESPONSE_BYTES).expect("fits");
        assert!(buffered.len() <= MIN_RESPONSE_BYTES);
        assert!(line.len() <= MIN_RESPONSE_BYTES);
        assert_eq!(line.len(), buffered.len() + 1);
        assert_eq!(
            buffered,
            to_json(&largest(WireVersion::CURRENT))
                .unwrap()
                .into_bytes()
        );
    }
    let smaller = [
        (None, None),
        (Some(handle()), None),
        (
            None,
            Some(WireEffectiveDeadline {
                timeout_ms: u64::MAX,
                clamped: true,
            }),
        ),
    ];
    for (handle, effective_deadline) in smaller {
        let committed = WireResponse {
            format_version: WireVersion::CURRENT,
            handle,
            effective_deadline,
            body: WireResponseBody::Committed,
        };
        assert!(encode_buffered_json(&committed, MIN_RESPONSE_BYTES).is_ok());
        assert!(encode_ndjson_record_capped(&committed, MIN_RESPONSE_BYTES).is_ok());
    }
}
