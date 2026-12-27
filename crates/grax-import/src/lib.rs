//! Reads CSV files in the header format of `neo4j-admin database import` into typed node and
//! relationship rows.
//!
//! [`import()`] loads them into a database that does not exist yet. A [`Source`] is one group of
//! files under one header; the groups of one import share its [`Spaces`].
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

mod duplicates;
mod error;
mod fields;
mod header;
mod import;
mod join;
mod load;
mod lowest;
mod places;
mod queue;
mod resolve;
mod row;
mod runs;
mod skip;
mod sort;
mod source;
mod space;
mod threads;
mod value;
mod write;

pub use duplicates::check_read_twice;
pub use error::{Error, Reason};
pub use header::{GroupKind, Spaces};
pub use import::{import, ImportCounts, ImportReport, ImportSettings, ImportStep, Skip, Skipped};
pub use load::{IndexName, LoadError, SinkError};
pub use places::Place;
pub use source::{FileReader, Source};
#[doc(hidden)]
pub use space::same_volume;
pub use space::{StepRoom, VolumeRoom};

pub(crate) use header::{Header, SpaceId};
pub(crate) use row::{Parser, Row};
pub(crate) use source::Piece;

#[cfg(test)]
mod reading_tests;

const MAX_LINE_BYTES: usize = 8 << 20;
const MAX_HEADER_BYTES: usize = 1 << 20;
const MAX_ID_BYTES: usize = 4 << 10;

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
