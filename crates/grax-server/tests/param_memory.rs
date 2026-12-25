//! The estimate of what request parameters hold, against what a counting allocator sees them hold.
//!
//! The estimate is private to the server, so its source is compiled into this binary. The
//! allocator needs `unsafe`, which the crates forbid and this test binary does not. It counts per
//! thread, so tests running beside each other do not see each other's memory.

#[path = "../src/param_bytes.rs"]
mod param_bytes;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};

use grax_core::Value;
use grax_wire::{convert_wire_params, WireCell};
use param_bytes::param_bytes;

thread_local! {
    /// Bytes this thread has asked for and not given back.
    static HELD: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    // A thread on its way out has no counter left, and nothing here measures it.
    let _ = HELD.try_with(|held| held.set(held.get() + bytes));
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
        count(new_size as isize - layout.size() as isize);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The parameters built from `wire` as the server builds them, and the bytes they hold.
fn counted(wire: &BTreeMap<String, WireCell>) -> (HashMap<String, Value>, usize) {
    let before = HELD.get();
    let params = convert_wire_params(wire).expect("parameters");
    let held = usize::try_from(HELD.get() - before).expect("more is held than before");
    (params, held)
}

fn check(shape: &str, wire: &BTreeMap<String, WireCell>) {
    let (params, held) = counted(wire);
    let estimate = param_bytes(&params);
    assert!(
        (held..=2 * held).contains(&estimate),
        "{shape}: estimated {estimate}, held {held}"
    );
}

/// `cell` as the one parameter of a request.
fn one(cell: WireCell) -> BTreeMap<String, WireCell> {
    BTreeMap::from([("p".to_owned(), cell)])
}

fn map(entries: usize) -> WireCell {
    WireCell::Map(
        (0..entries)
            .map(|i| (format!("k{i:05}"), WireCell::Int(1)))
            .collect(),
    )
}

fn list(item: WireCell, len: usize) -> WireCell {
    WireCell::List(vec![item; len])
}

#[test]
fn the_estimate_is_at_least_what_is_held_and_at_most_twice_it() {
    let one_entry = WireCell::Map(BTreeMap::from([("a".to_owned(), WireCell::Int(1))]));
    let nested = (0..8).fold(WireCell::Int(1), |cell, _| list(cell, 1));
    check("one one-entry map", &one(one_entry.clone()));
    check("one-entry maps", &one(list(one_entry, 1000)));
    check("nested one-element lists", &one(list(nested, 1000)));
    check(
        "short strings",
        &one(list(WireCell::Str("ab".into()), 1000)),
    );
    check("bytes", &one(list(WireCell::Bytes(vec![1; 3]), 1000)));
    check("integers", &one(list(WireCell::Int(1), 1025)));
    check("empty maps", &one(list(map(0), 1000)));
    let maps_in_a_map = (0..100).map(|i| (format!("k{i:05}"), map(1))).collect();
    check("maps inside a map", &one(WireCell::Map(maps_in_a_map)));
    // Either side of where a map takes another node.
    for entries in [11, 12, 23, 24, 143, 144, 100_000] {
        check(&format!("a map of {entries}"), &one(map(entries)));
    }
    // Either side of where the table of names grows.
    for names in [3, 4, 7, 8, 28, 29, 1000] {
        let wire = (0..names)
            .map(|i| (format!("p{i}"), WireCell::Int(1)))
            .collect();
        check(&format!("{names} parameters"), &wire);
    }
}

#[test]
fn a_list_parameter_is_built_without_spare_capacity() {
    let (params, _) = counted(&one(list(WireCell::Int(1), 1025)));
    let Value::List(items) = &params["p"] else {
        panic!("a list")
    };
    assert_eq!(items.capacity(), 1025);
}
