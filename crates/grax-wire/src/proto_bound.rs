//! An upper bound on what decoding a protobuf request takes, from its bytes alone.
//!
//! The scan walks the message as its schema reads it, without recursion and without allocating, and
//! adds a cost for each thing the decoder and the conversion of the parameters build.

/// A list, with the room its first element is given.
const LIST: usize = 384;
/// A map, with the room its first entry is given and the first node of the tree made from it.
const MAP: usize = 1_200;
/// An element of a list.
const ELEMENT: usize = 384;
/// An entry of a map, and of the other repeated pairs.
const MEMBER: usize = 480;
/// A named parameter.
const PARAMETER: usize = 640;
/// A text or byte string, beside its length.
const STRING: usize = 96;
/// A byte of a text or byte string.
const TEXT: usize = 3;
/// A byte of packed numbers, each of which takes at least one.
const PACKED: usize = 32;
/// A number of a repeated field sent on its own.
const NUMBER: usize = 32;
/// What a decoder holds for any message, its error included.
const FIXED: usize = 1_024;
/// The decoder gives up on a message nested deeper than this.
const DEPTH: usize = 128;

/// Which request a message is read as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtoRequest {
    /// `RunRequest`.
    Run,
    /// `CancelRequest`.
    Cancel,
    /// `AdminRequest`, which holds no text and no message.
    Admin,
}

#[derive(Clone, Copy)]
enum Shape {
    Run,
    Parameter,
    Value,
    List,
    Map,
    Entry,
    Node,
    Edge,
    Path,
    Cancel,
    Control,
    ControlEntry,
    Handle,
    Admin,
}

enum Field {
    Text,
    Packed,
    Number,
    Message(Shape, usize),
    Other,
}

/// The fields of the request messages that take memory, by number and wire type.
fn field(shape: Shape, number: u64, wire_type: u64) -> Field {
    use Field::{Message, Number, Other, Packed, Text};
    if wire_type == 0 {
        return match (shape, number) {
            (Shape::Path, 2 | 3) => Number,
            _ => Other,
        };
    }
    if wire_type != 2 {
        return Other;
    }
    match (shape, number) {
        (Shape::Run, 2)
        | (Shape::Parameter | Shape::Entry | Shape::Handle, 1)
        | (Shape::Value, 5 | 6)
        | (Shape::Node, 1 | 3)
        | (Shape::Edge, 1 | 3)
        | (Shape::Path, 1)
        | (Shape::ControlEntry, 1 | 2) => Text,
        (Shape::Path, 2 | 3) => Packed,
        (Shape::Run, 3) => Message(Shape::Parameter, PARAMETER),
        (Shape::Run, 5) | (Shape::Cancel, 2) => Message(Shape::Handle, 0),
        (Shape::Parameter | Shape::Entry, 2) => Message(Shape::Value, 0),
        (Shape::Value, 7) => Message(Shape::List, LIST),
        (Shape::Value, 8) => Message(Shape::Map, MAP),
        (Shape::Value, 9) => Message(Shape::Node, MAP),
        (Shape::Value, 10) => Message(Shape::Edge, MAP),
        (Shape::Value, 11) => Message(Shape::Path, LIST),
        (Shape::List, 1) => Message(Shape::Value, ELEMENT),
        (Shape::Map, 1) | (Shape::Node, 4) | (Shape::Edge, 6) => Message(Shape::Entry, MEMBER),
        (Shape::Cancel, 3) => Message(Shape::Control, LIST),
        (Shape::Control, 1) => Message(Shape::ControlEntry, MEMBER),
        _ => Other,
    }
}

/// The variable-length number at `at`, which is moved past it.
fn varint(bytes: &[u8], at: &mut usize) -> Option<u64> {
    let mut number = 0;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*at)?;
        *at += 1;
        number |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(number);
        }
    }
    None
}

/// Moves `at` past the group that starts there as the decoder skips one, by wire types alone: nothing
/// in it is read as a field of the request.
fn skip_group(message: &[u8], at: &mut usize) -> Option<()> {
    let mut open = 1_usize;
    while open > 0 {
        let length = match varint(message, at)? & 7 {
            0 => varint(message, at).map(|_| 0)?,
            1 => 8,
            2 => varint(message, at)?,
            3 => {
                open += 1;
                0
            }
            4 => {
                open -= 1;
                0
            }
            5 => 4,
            _ => return None,
        };
        let fits = |&length: &usize| length <= message.len() - *at;
        *at += usize::try_from(length).ok().filter(fits)?;
    }
    Some(())
}

/// A bound on what decoding `message` and converting its parameters holds beside the message.
///
/// The scan reads as the decoder does: a length or a number is held to the end of the whole message,
/// so a field may reach past the message around it, which the decoder reads before it refuses that.
pub fn proto_request_memory_bound(request: ProtoRequest, message: &[u8]) -> usize {
    let root = match request {
        ProtoRequest::Run => Shape::Run,
        ProtoRequest::Cancel => Shape::Cancel,
        ProtoRequest::Admin => Shape::Admin,
    };
    let mut bound = FIXED;
    // The messages around the one being read, each with the place it ends.
    let mut around = [(0, Shape::Admin); DEPTH];
    let mut depth = 0;
    let (mut end, mut shape) = (message.len(), root);
    let mut at = 0;
    loop {
        while at >= end {
            if depth == 0 {
                return bound;
            }
            depth -= 1;
            (end, shape) = around[depth];
        }
        let Some(tag) = varint(message, &mut at) else {
            return bound;
        };
        let (number, wire_type) = (tag >> 3, tag & 7);
        let length = match wire_type {
            0 => match varint(message, &mut at) {
                Some(_) => 0,
                None => return bound,
            },
            1 => 8,
            2 => match varint(message, &mut at) {
                Some(length) => length,
                None => return bound,
            },
            5 => 4,
            3 => match skip_group(message, &mut at) {
                Some(()) => 0,
                None => return bound,
            },
            // The decoder gives up at a group's end that nothing started; reading on only raises the bound.
            4 => 0,
            _ => return bound,
        };
        let Some(length) = usize::try_from(length)
            .ok()
            .filter(|&n| n <= message.len() - at)
        else {
            return bound;
        };
        let cost = match field(shape, number, wire_type) {
            Field::Text => TEXT.saturating_mul(length).saturating_add(STRING),
            Field::Packed => PACKED.saturating_mul(length),
            Field::Number => NUMBER,
            Field::Other => 0,
            Field::Message(child, cost) => {
                if depth == DEPTH {
                    return bound;
                }
                around[depth] = (end, shape);
                depth += 1;
                bound = bound.saturating_add(cost);
                (end, shape) = (at + length, child);
                continue;
            }
        };
        bound = bound.saturating_add(cost);
        at += length;
    }
}
