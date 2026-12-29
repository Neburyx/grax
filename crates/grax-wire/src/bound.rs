//! An upper bound on the memory that decoding a request body takes, read off its bytes before
//! anything is decoded, so that the room for it can be had first.
//!
//! It is what the request decoders may hold at once beside the body itself, their result
//! included. The scan allocates nothing, and a body that is not well formed is counted as it
//! stands: a decoder that stops at a fault has read no more than was counted.

use crate::codec::LONG_STRING;

/// What any request may take, however short it is.
const FIXED: usize = 1024;
/// A list or object, empty or not: its place in the index, or the room of a short list.
const BRACKET: usize = 64;
/// An object that holds something, on top of that: a map node is allocated whole.
const OBJECT: usize = 700;
/// A member: its name, and its entry in the maps and lists that hold it while it is decoded.
const MEMBER: usize = 340;
/// An element of a list: its value, or its entries in the lists that stand for it meanwhile.
const ELEMENT: usize = 96;
/// A byte of a string: the text is held in up to this many copies at once.
const TEXT: usize = 3;
/// A byte of the longest number: one number at a time is copied to be read.
const NUMBER: usize = 4;

/// A byte of a string that an error may show escaped, at several times its length. Errors show no
/// string longer than [`LONG_STRING`].
const ESCAPED: usize = 24;

/// An upper bound on the bytes that decoding `body` holds at once, the body not counted.
pub fn decode_memory_bound(body: &[u8]) -> usize {
    let (mut brackets, mut objects, mut members) = (0usize, 0usize, 0usize);
    let (mut elements, mut text, mut high) = (0usize, 0usize, 0usize);
    let (mut run, mut longest) = (0usize, 0usize);
    let (mut in_string, mut escaped, mut object_opened) = (false, false, false);
    for &byte in body {
        if in_string {
            text += 1;
            high += usize::from(byte >= 0x7f);
            in_string = escaped || byte != b'"';
            escaped = !escaped && byte == b'\\';
            continue;
        }
        if matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
            run = 0;
            continue;
        }
        if object_opened && byte != b'}' {
            objects += 1;
        }
        object_opened = byte == b'{';
        run = if matches!(byte, b'"' | b'{' | b'}' | b'[' | b']' | b':' | b',') {
            0
        } else {
            run + 1
        };
        longest = longest.max(run);
        match byte {
            b'"' => {
                in_string = true;
                text += 1;
            }
            b'{' => brackets += 1,
            b'[' => {
                brackets += 1;
                elements += 1;
            }
            b':' => members += 1,
            b',' => elements += 1,
            _ => {}
        }
    }
    [
        (brackets, BRACKET),
        (objects, OBJECT),
        (members, MEMBER),
        (elements, ELEMENT),
        (text, TEXT),
        (longest, NUMBER),
        (high.min(LONG_STRING), ESCAPED),
    ]
    .iter()
    // A span of the body, white space included, may be copied as it stands.
    .fold(FIXED.saturating_add(body.len()), |bound, &(count, each)| {
        bound.saturating_add(count.saturating_mul(each))
    })
}
