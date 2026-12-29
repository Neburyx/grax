//! The bound on what decoding a request body takes, against what a counting allocator sees it take.
//!
//! The allocator needs `unsafe`, which the crates forbid and this test binary does not. It counts
//! per thread, so tests running beside each other do not see each other's memory.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use grax_wire::proto::{
    proto_request_memory_bound, run_request_values, AdminRequest, CancelRequest, ProtoRequest,
    RunRequest,
};
use grax_wire::{
    decode_backup_request, decode_cancel_request, decode_compaction_request,
    decode_index_ddl_request, decode_memory_bound, decode_query_request, WireError,
    WireQueryHandle, WIRE_VERSION,
};
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use prost::Message as _;

thread_local! {
    /// Bytes this thread has asked for and not given back, and the most that has been.
    static HELD: Cell<(isize, isize)> = const { Cell::new((0, 0)) };
}

fn count(bytes: isize) {
    // A thread on its way out has no counter left, and nothing here measures it.
    let _ = HELD.try_with(|held| {
        let (now, most) = held.get();
        held.set((now + bytes, most.max(now + bytes)));
    });
}

struct Counting;

// Delegates every call to `System`.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // Both blocks may be held while one is copied to the other.
        count(new_size as isize);
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        count(-(layout.size() as isize));
        moved
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The most that `decode` held beside the body, its result included.
fn peak<T>(decode: impl FnOnce() -> T) -> usize {
    let before = HELD.get().0;
    HELD.set((before, before));
    let decoded = decode();
    let most = HELD.get().1;
    drop(decoded);
    usize::try_from(most - before).unwrap_or(0)
}

/// Asserts that no decoder of requests holds more than the bound, and gives the bound over the
/// peak of the query decoder.
fn margin(shape: &str, body: &[u8]) -> f64 {
    let bound = decode_memory_bound(body);
    let peaks = [
        peak(|| decode_query_request(body)),
        peak(|| decode_cancel_request(body)),
        peak(|| decode_index_ddl_request(body)),
        peak(|| decode_compaction_request(body)),
        peak(|| decode_backup_request(body)),
    ];
    for held in peaks {
        assert!(held <= bound, "{shape}: bound {bound}, held {held}");
    }
    bound as f64 / peaks[0].max(1) as f64
}

fn request_with(statement: &str, params: &str) -> Vec<u8> {
    format!(
        "{{\"format_version\":{},\"query_handle\":\"{}\",\"statement\":\"{statement}\",\
         \"mode\":\"read\",\"framing\":\"json\",\"params\":{params}}}",
        WIRE_VERSION.0,
        WireQueryHandle::from_bytes([1; 16]).as_str(),
    )
    .into_bytes()
}

fn request(params: &str) -> Vec<u8> {
    request_with("RETURN $p", params)
}

fn joined(count: usize, item: impl Fn(usize) -> String) -> String {
    (0..count).map(item).collect::<Vec<_>>().join(",")
}

/// `count` of `item` as the list that is the one parameter.
fn list(count: usize, item: &str) -> String {
    format!("{{\"p\":[{}]}}", joined(count, |_| item.to_owned()))
}

const DB: &str = "\"000000000000000000000000000000ff\"";

#[test]
fn the_shapes_that_cost_most_stay_within_the_bound() {
    let chain = format!("{}1{}", "{\"a\":".repeat(60), "}".repeat(60));
    let ids = joined(20_000, |_| "\"1\"".to_owned());
    let labels = joined(20_000, |_| "\"\"".to_owned());
    let mut shapes = vec![
        ("maps of one member", list(20_000, "{\"\":0}")),
        ("chains of maps", list(500, &chain)),
        ("maps of one empty map", list(10_000, "{\"\":{}}")),
        ("maps of twelve", {
            let map = format!("{{{}}}", joined(12, |i| format!("\"{i}\":0")));
            list(3_000, &map)
        }),
        (
            "one wide map",
            format!("{{\"p\":{{{}}}}}", joined(40_000, |i| format!("\"{i}\":0"))),
        ),
        (
            "many parameters",
            format!("{{{}}}", joined(40_000, |i| format!("\"{i}\":0"))),
        ),
        (
            "escaped maps",
            list(5_000, "{\"$grax\":\"map\",\"v\":{\"$graxa\":0}}"),
        ),
        ("empty lists", list(50_000, "[]")),
        ("lists of one", list(30_000, "[0]")),
        ("empty maps", list(50_000, "{}")),
        ("numbers", list(100_000, "0")),
        ("long numbers", list(20, &format!("0.{}", "1".repeat(50_000)))),
        ("short texts", list(50_000, "\"a\"")),
        ("escapes", list(2_000, &format!("\"{}\"", "\\n".repeat(100)))),
        ("unicode escapes", list(2_000, &format!("\"{}\"", "\\u00e9".repeat(50)))),
        ("long texts", list(3, &format!("\"{}\"", "x".repeat(1_000_000)))),
        (
            "bytes",
            list(3, &format!("{{\"$grax\":\"bytes\",\"v\":\"{}\"}}", "A".repeat(1_000_000))),
        ),
        (
            "a path",
            format!("{{\"p\":{{\"$grax\":\"path\",\"v\":{{\"db\":{DB},\"nodes\":[{ids},\"1\"],\"edges\":[{ids}]}}}}}}"),
        ),
        (
            "a node of many labels",
            format!("{{\"p\":{{\"$grax\":\"node\",\"v\":{{\"db\":{DB},\"id\":\"1\",\"labels\":[{labels}],\"props\":{{}}}}}}}}"),
        ),
    ]
    .into_iter()
    .map(|(shape, params)| (shape, request(&params)))
    .collect::<Vec<_>>();
    shapes.push((
        "a long statement",
        request_with(&"\\t".repeat(500_000), "{}"),
    ));
    let members = joined(30_000, |i| format!("\"{i}\":0"));
    shapes.push((
        "many unknown members",
        format!("{{\"format_version\":{},{members}}}", WIRE_VERSION.0).into_bytes(),
    ));
    let deep = format!(
        "{{\"format_version\":{},\"more\":{}{}}}",
        WIRE_VERSION.0,
        "[".repeat(100_000),
        "]".repeat(100_000)
    )
    .into_bytes();
    // Refused only after all of it has been read.
    assert_eq!(
        decode_compaction_request(&deep).unwrap_err(),
        WireError::Codec("unknown operator document member".into())
    );
    shapes.push(("deep ignored text", deep));
    for (shape, body) in &shapes {
        margin(shape, body);
    }
}

#[test]
fn requests_that_fail_late_stay_within_the_bound() {
    let maps = joined(5_000, |_| "{\"a\":1}".to_owned());
    let mut bodies = vec![
        (
            "a duplicate name",
            request(&format!("{{\"a\":[{maps}],\"b\":1,\"b\":2}}")),
        ),
        (
            "a number out of range",
            request(&format!("{{\"a\":[{maps}],\"b\":1e400}}")),
        ),
        (
            "an entity",
            request(&format!(
                "{{\"a\":[{maps}],\"b\":{{\"$grax\":\"path\",\"v\":1}}}}"
            )),
        ),
        (
            "a lone surrogate",
            request(&format!("{{\"a\":[{maps},{{\"\\ud800\":1}}]}}")),
        ),
        ("params that are a list", request(&format!("[{maps}]"))),
        (
            "params that are numbers",
            request(&format!("[{}]", joined(100_000, |_| "0".to_owned()))),
        ),
    ];
    let whole = request(&format!("{{\"a\":[{maps}]}}"));
    bodies.push(("cut short", whole[..whole.len() - 1].to_vec()));
    let mut not_utf8 = whole.clone();
    *not_utf8.last_mut().unwrap() = 0xff;
    bodies.push(("not UTF-8", not_utf8));
    let mut other_version = whole;
    let at = other_version.iter().position(|b| *b == b':').unwrap() + 1;
    other_version[at] = b'9';
    bodies.push(("another version", other_version));
    for (shape, body) in &bodies {
        margin(shape, body);
    }
}

#[test]
fn generated_requests_stay_within_the_bound() {
    let leaf = proptest::sample::select(vec![
        "null",
        "0",
        "-1.5",
        "\"\"",
        "\"a\\n\"",
        "[]",
        "{}",
        "1e400",
        "{\"$grax\":\"f64\",\"v\":\"nan\"}",
        "{\"$grax\":\"bytes\",\"v\":\"AQI=\"}",
    ])
    .prop_map(str::to_owned);
    let value = leaf.prop_recursive(5, 200, 14, |inner| {
        let key = proptest::sample::select(vec!["a", "b", "c", "d", "e", "f", "$graxk", ""]);
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..14)
                .prop_map(|items| format!("[{}]", items.join(","))),
            proptest::collection::vec((key, inner), 0..14).prop_map(|members| {
                let members: Vec<_> = members
                    .into_iter()
                    .map(|(key, value)| format!("\"{key}\":{value}"))
                    .collect();
                format!("{{{}}}", members.join(","))
            }),
        ]
    });
    let mut runner = TestRunner::deterministic();
    for _ in 0..3_000 {
        let value = value.new_tree(&mut runner).unwrap().current();
        margin("generated", &request(&format!("{{\"p\":{value}}}")));
    }
}

#[test]
fn white_space_that_a_decoder_copies_is_counted() {
    let pad = " ".repeat(1 << 20);
    let handle = WireQueryHandle::from_bytes([1; 16]);
    let cancel = format!(
        ",\"handle\":\"{}\",\"control\":{{{pad}\"reserved\":{{}}}}",
        handle.as_str()
    );
    let body = [
        cancel.as_str(),
        ",\"label\":\"a\",\"property\":\"b\"",
        ",\"label\":\"a\"",
        "",
    ]
    .map(|members| format!("{{\"format_version\":{}{pad}{members}}}", WIRE_VERSION.0));
    let [cancel, index, backup, compaction] = body.map(String::into_bytes);
    let query = [request("{}"), pad.into_bytes()].concat();
    assert!(decode_cancel_request(&cancel).is_ok());
    assert!(decode_index_ddl_request(&index).is_ok());
    assert!(decode_backup_request(&backup).is_ok());
    assert!(decode_compaction_request(&compaction).is_ok());
    assert!(decode_query_request(&query).is_ok());
    for body in [cancel, index, backup, compaction, query] {
        margin("white space", &body);
    }
}

#[test]
fn errors_repeat_no_long_string() {
    let refused = WireError::Codec("a string longer than 256 bytes was not expected here".into());
    let query = String::from_utf8(request("{}")).unwrap();
    let version = |text: &str| format!("{{\"format_version\":\"{text}\"}}");
    let mode = |text: &str| query.replace("\"read\"", &format!("\"{text}\""));
    let deadline = |text: &str| {
        let member = format!("{{\"requested_deadline\":{{\"{text}\":1}},");
        query.replacen('{', &member, 1)
    };
    let timeout = |text: &str| deadline("timeout_ms").replace(":1}", &format!(":\"{text}\"}}"));
    let shapes: [&dyn Fn(&str) -> String; 4] = [&version, &mode, &deadline, &timeout];
    // Characters that an error shows escaped; each string below is 256 bytes once decoded.
    for (character, count) in [
        ("\u{7f}", 256),
        ("\u{200b}", 85),
        ("\\u0001", 256),
        ("x", 256),
    ] {
        for body in shapes {
            let most = body(&character.repeat(count)).into_bytes();
            assert_ne!(decode_query_request(&most).err().unwrap(), refused);
            margin("a string in an error", &most);
            let long = body(&character.repeat(300_000)).into_bytes();
            assert_eq!(decode_query_request(&long).err().unwrap(), refused);
            margin("a long string", &long);
        }
    }
    // A fault further on does not bring the long text back.
    let cut = &version(&"x".repeat(1_000_000)).into_bytes()[..1_000_000];
    assert_eq!(
        decode_cancel_request(&[cut, b"\""].concat()).unwrap_err(),
        refused
    );
}

// The bound against the most that is really held while decoding, not against the body's size. How
// far above that it is depends on the sizes of the decoded types.
#[cfg(target_pointer_width = "64")]
#[test]
fn ordinary_requests_are_not_bounded_far_above_what_they_take() {
    let five = "{\"id\":12345,\"name\":\"alice\",\"age\":30,\"city\":\"Oslo\",\"ok\":true}";
    for (shape, body, most) in [
        (
            "a small request",
            request("{\"id\":1,\"name\":\"alice\"}"),
            8.0,
        ),
        ("100,000 integers", request(&list(100_000, "123456")), 4.0),
        ("10,000 maps of five", request(&list(10_000, five)), 8.0),
    ] {
        let margin = margin(shape, &body);
        println!(
            "{shape}: {} bytes, bound {}, {margin:.1} times the peak",
            body.len(),
            decode_memory_bound(&body)
        );
        assert!(margin <= most, "{shape}: {margin}");
    }
}

/// A protobuf field: its number, its wire type and what follows the tag.
fn field(number: u64, wire_type: u64, rest: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    prost::encoding::encode_varint(number << 3 | wire_type, &mut out);
    if wire_type == 2 {
        prost::encoding::encode_varint(rest.len() as u64, &mut out);
    }
    out.extend_from_slice(rest);
    out
}

/// A length-delimited field.
fn nested(number: u64, content: &[u8]) -> Vec<u8> {
    field(number, 2, content)
}

/// A request with one parameter, whose `Value` message is `value`.
fn run_with(value: &[u8]) -> Vec<u8> {
    let parameter = [nested(1, b"p"), nested(2, value)].concat();
    [field(1, 0, &[1]), nested(3, &parameter)].concat()
}

/// Asserts that decoding the message and converting its parameters holds no more than the bound,
/// and gives the bound over that peak.
fn proto_margin(shape: &str, message: &[u8]) -> f64 {
    let bound = proto_request_memory_bound(ProtoRequest::Run, message);
    let held = peak(|| {
        RunRequest::decode(message).map(|mut request| {
            let parameters = std::mem::take(&mut request.parameters);
            (request, run_request_values(parameters))
        })
    });
    assert!(held <= bound, "{shape}: bound {bound}, held {held}");
    let cancel = peak(|| CancelRequest::decode(message));
    let cancel_bound = proto_request_memory_bound(ProtoRequest::Cancel, message);
    assert!(
        cancel <= cancel_bound,
        "{shape}: cancel, {cancel_bound}, held {cancel}"
    );
    let admin = peak(|| AdminRequest::decode(message));
    let admin_bound = proto_request_memory_bound(ProtoRequest::Admin, message);
    assert!(
        admin <= admin_bound,
        "{shape}: admin, {admin_bound}, held {admin}"
    );
    bound as f64 / held.max(1) as f64
}

#[test]
fn every_protobuf_shape_is_held_within_its_bound() {
    let int = field(3, 0, &[7]);
    let text = nested(5, b"a");
    // A `Value` holding the list of `count` copies of one `Value`.
    let list = |item: &[u8], count: usize| nested(7, &nested(1, item).repeat(count));
    let entry = |key: &str, value: &[u8]| [nested(1, key.as_bytes()), nested(2, value)].concat();
    let map = |entries: usize, value: &[u8]| {
        let entries: Vec<u8> = (0..entries)
            .flat_map(|key| nested(1, &entry(&format!("k{key}"), value)))
            .collect();
        nested(8, &entries)
    };
    let mut shapes: Vec<(String, Vec<u8>)> = Vec::new();
    for count in [1, 2, 4, 5, 9, 100, 1_025, 20_000] {
        for (name, item) in [("int", &int), ("text", &text), ("empty", &Vec::new())] {
            shapes.push((format!("{count} {name}"), run_with(&list(item, count))));
        }
        let one = list(&int, 1);
        shapes.push((
            format!("{count} lists of one"),
            run_with(&list(&one, count)),
        ));
        shapes.push((
            format!("{count} empty lists"),
            run_with(&list(&nested(7, &[]), count)),
        ));
        shapes.push((
            format!("{count} maps of one"),
            run_with(&list(&map(1, &int), count)),
        ));
        shapes.push((format!("a map of {count}"), run_with(&map(count, &int))));
        let parameters: Vec<u8> = (0..count)
            .flat_map(|name| nested(3, &entry(&format!("p{name}"), &int)))
            .collect();
        shapes.push((format!("{count} parameters"), parameters));
        shapes.push((
            format!("{count} empty parameters"),
            nested(3, &[]).repeat(count),
        ));
        let labels = nested(3, b"l").repeat(count);
        let properties = nested(4, &entry("k", &int)).repeat(count);
        let node = nested(9, &[nested(1, &[0; 16]), labels, properties].concat());
        shapes.push((format!("a node of {count}"), run_with(&node)));
        let edge = nested(10, &nested(6, &entry("k", &int)).repeat(count));
        shapes.push((format!("an edge of {count}"), run_with(&edge)));
        let packed = [nested(2, &vec![1; count]), nested(3, &vec![1; count])].concat();
        shapes.push((
            format!("a packed path of {count}"),
            run_with(&nested(11, &packed)),
        ));
        let unpacked = field(2, 0, &[1]).repeat(count);
        shapes.push((
            format!("a path of {count}"),
            run_with(&nested(11, &unpacked)),
        ));
        let reserved = nested(1, &[]).repeat(count);
        shapes.push((format!("{count} reserved"), nested(3, &reserved)));
        // One value written again and again is merged, so its lists are appended to each other.
        let again = nested(2, &list(&int, 1)).repeat(count);
        shapes.push((format!("{count} times one value"), nested(3, &again)));
    }
    let mut deep = int.clone();
    for _ in 0..200 {
        deep = list(&deep, 1);
        shapes.push(("deep".into(), run_with(&deep)));
    }
    let long = "x".repeat(1 << 20);
    shapes.push(("a long text".into(), run_with(&nested(5, long.as_bytes()))));
    shapes.push(("long bytes".into(), run_with(&nested(6, long.as_bytes()))));
    shapes.push(("a long statement".into(), nested(2, long.as_bytes())));
    shapes.push((
        "a long key".into(),
        run_with(&nested(8, &nested(1, &entry(&long, &int)))),
    ));
    let mut worst: f64 = f64::MAX;
    for (name, message) in &shapes {
        worst = worst.min(proto_margin(name, message));
        // Cut short, and with bytes that are no field.
        proto_margin(name, &message[..message.len() * 2 / 3]);
        proto_margin(name, &[message.as_slice(), &[0xff; 12]].concat());
    }
    println!("the closest a bound comes to its peak: {worst:.2} times");
}

// The decoder reads a field to its end before it refuses one that reaches past the message around it.
#[test]
fn a_field_past_the_end_of_the_message_around_it_is_bounded() {
    let text = nested(5, &[b'x'; 100_000]);
    let list = nested(7, &nested(1, b"").repeat(10_000));
    // Each is a parameter whose declared length ends at the value's tag, and the last a path that
    // ends at its numbers' tag.
    let mut short = vec![0x1a, 0x01, 0x12];
    for (name, value) in [("a list", list), ("a text", text)] {
        prost::encoding::encode_varint(value.len() as u64, &mut short);
        short.extend(value);
        proto_margin(name, &short);
        short.truncate(3);
    }
    let mut path = vec![0x5a, 0x01, 0x12];
    prost::encoding::encode_varint(100_000, &mut path);
    path.extend([1; 100_000]);
    proto_margin("packed numbers", &run_with(&path));
}

// The decoder skips what a group holds, whatever it looks like, and reads on behind it.
#[test]
fn what_follows_a_group_is_bounded() {
    // Field 7 as a group, holding a one-byte field 3 whose byte is no tag of any request.
    let group = [0x3b, 0x1a, 0x01, 0x0e, 0x3c];
    let nested_group = [&[0x3b][..], &group, &[0x3c]].concat();
    let parameters = [0x1a, 0x00].repeat(10_000);
    for start in [&group[..], &nested_group] {
        proto_margin("after a group", &[start, &parameters].concat());
    }
}

#[test]
fn the_protobuf_scan_passes_what_it_does_not_know_and_stops_where_it_cannot_read() {
    let bound = |message: &[u8]| proto_request_memory_bound(ProtoRequest::Run, message);
    let text = nested(2, b"s");
    // A field of no request, in each wire type.
    for (wire_type, rest) in [(0, 1), (1, 8), (4, 0), (5, 4)] {
        let other = field(9, wire_type, &vec![1; rest]);
        assert_eq!(bound(&[&other[..], &text].concat()), bound(&text));
    }
    // A group of no request, with nothing in it.
    let group = [field(9, 3, &[]), field(9, 4, &[])].concat();
    assert_eq!(bound(&[&group[..], &text].concat()), bound(&text));
    // No tag, no number, no length, too little for the length, and no such wire type.
    for end in [&[0x80][..], &[0x08], &[0x12], &[0x12, 9], &[0x0e, 0]] {
        assert_eq!(bound(&[&text[..], end].concat()), bound(&text));
    }
    // A group with no end, or with no number, too little or no such wire type inside it.
    for end in [&[0x3b][..], &[0x3b, 8], &[0x3b, 0x12, 9], &[0x3b, 0x0e]] {
        assert_eq!(bound(&[&text[..], end].concat()), bound(&text));
    }
}

#[cfg(target_pointer_width = "64")]
#[test]
fn ordinary_protobuf_requests_are_not_bounded_far_above_what_they_take() {
    use grax_wire::proto::{wire_cell_to_value, ExecutionMode, Parameter};
    use grax_wire::WireCell;
    let request = |value: WireCell| {
        RunRequest {
            format_version: 1,
            statement: "MATCH (n:Person) WHERE n.id = $p RETURN n".into(),
            parameters: vec![Parameter {
                name: "p".into(),
                value: Some(wire_cell_to_value(&value)),
            }],
            mode: ExecutionMode::Read as i32,
            query_handle: None,
            requested_deadline: None,
        }
        .encode_to_vec()
    };
    let five = WireCell::Map(
        [
            ("id", WireCell::Int(12_345)),
            ("name", WireCell::Str("alice".into())),
            ("age", WireCell::Int(30)),
            ("city", WireCell::Str("Oslo".into())),
            ("ok", WireCell::Bool(true)),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect(),
    );
    for (shape, message, most) in [
        (
            "a small request",
            request(WireCell::Str("alice".into())),
            8.0,
        ),
        (
            "100,000 integers",
            request(WireCell::List(vec![WireCell::Int(123_456); 100_000])),
            6.0,
        ),
        (
            "10,000 maps of five",
            request(WireCell::List(vec![five; 10_000])),
            8.0,
        ),
    ] {
        let margin = proto_margin(shape, &message);
        println!(
            "{shape}: {} bytes, bound {}, {margin:.1} times the peak",
            message.len(),
            proto_request_memory_bound(ProtoRequest::Run, &message)
        );
        assert!(margin <= most, "{shape}: {margin}");
    }
}
