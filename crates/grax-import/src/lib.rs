//! Reads CSV files in the header format of `neo4j-admin database import` into typed node and
//! relationship rows.
//!
//! A [`Source`] is one group of files under one header. One thread calls [`Source::next_piece`];
//! each [`Piece`] holds whole lines and can be parsed on any thread with its own [`Parser`].
//! A parser stops at the first bad row of its piece. With several threads the error to report
//! is the one with the lowest [`Error::position`]; which of several groups comes first is the
//! caller's to know.
//!
//! What Grax does where the Neo4j manual says otherwise or does not say:
//!
//! - A line break inside a field is refused, quoted or not.
//! - A `boolean` is `true` or `false`; any other text is refused.
//! - An empty `:ID` is refused.
//! - `float` is read as a 64-bit float.
//! - An empty element of an array or of `:LABEL` is refused.
//! - Options in braces after a header type are refused.
//! - A node header has at most one `:ID` column.
//! - `point`, temporal and `vector` types are refused.
//! - A `char` must be exactly one character.
//! - In a column that is not a string, `""` is refused.
//! - A quote inside an unquoted field and text after a closing quote are refused.
//! - A blank line is refused.
//! - Surrounding spaces are never trimmed.
//! - A `:TYPE` cell wins over the type given for the file group, which fills empty cells.
//! - Labels given for the file group are added to those of `:LABEL`.
//! - Property names, labels and types must be names a query can write. Queries have no way to
//!   quote a name, so data under a reserved word such as `order` could not be asked for.
//! - A line is at most 8 MiB, the header line 1 MiB and an id 4 KiB.
#![forbid(unsafe_code)]

mod error;
mod fields;
mod header;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the sorts are not wired in yet")
)]
mod join;
pub mod load;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the join of ids is not written yet")
)]
mod lowest;
#[cfg_attr(not(test), expect(dead_code, reason = "the loader is not written yet"))]
mod places;
#[cfg_attr(not(test), expect(dead_code, reason = "the loader is not written yet"))]
mod queue;
#[cfg_attr(not(test), expect(dead_code, reason = "the loader is not written yet"))]
mod resolve;
mod row;
#[cfg_attr(not(test), expect(dead_code, reason = "the loader is not written yet"))]
mod runs;
pub mod sort;
mod source;
mod threads;
mod value;
#[cfg_attr(not(test), expect(dead_code, reason = "the loader is not written yet"))]
mod write;

pub use error::{Error, Reason};
pub use header::{GroupKind, Header, SpaceId, Spaces};
pub use places::Place;
pub use row::{NodeRow, Parser, RelationshipRow, Row, Rows};
pub use source::{FileReader, Piece, Source};

pub const MAX_LINE_BYTES: usize = 8 << 20;
pub const MAX_HEADER_BYTES: usize = 1 << 20;
pub const MAX_ID_BYTES: usize = 4 << 10;

/// The three marks are distinct ASCII characters other than CR and LF.
#[derive(Debug, Clone, Copy)]
pub struct Options {
    pub delimiter: u8,
    pub array_delimiter: u8,
    pub quote: u8,
    /// How much text a piece holds before it is cut at a line end; not zero.
    pub piece_bytes: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            delimiter: b',',
            array_delimiter: b';',
            quote: b'"',
            piece_bytes: 4 << 20,
        }
    }
}

impl Options {
    fn check(&self) -> Result<(), Reason> {
        let marks = [self.delimiter, self.array_delimiter, self.quote];
        let usable = marks
            .iter()
            .all(|&m| m.is_ascii() && m != b'\r' && m != b'\n');
        let distinct = marks[0] != marks[1] && marks[0] != marks[2] && marks[1] != marks[2];
        if !usable || !distinct {
            Err(Reason::Marks)
        } else if self.piece_bytes == 0 {
            Err(Reason::PieceSize)
        } else {
            Ok(())
        }
    }
}
