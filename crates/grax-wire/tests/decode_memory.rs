//! The bound on what decoding a request body takes, against what a counting allocator sees it take.
//!
//! The allocator needs `unsafe`, which the crates forbid and this test binary does not. It counts
//! per thread, so tests running beside each other do not see each other's memory.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use grax_wire::{
    decode_backup_request, decode_cancel_request, decode_compaction_request,
    decode_index_ddl_request, decode_memory_bound, decode_query_request, WireError,
    WireQueryHandle, WIRE_VERSION,
};
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;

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
    let shapes: [&dyn Fn(&str) -> String; 3] = [&version, &mode, &deadline];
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
