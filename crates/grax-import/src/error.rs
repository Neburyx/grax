use std::fmt;
use std::path::Path;
use std::sync::Arc;

use crate::Place;

/// A refusal, with the place it was found.
#[derive(Debug)]
pub struct Error {
    pub file: Arc<Path>,
    /// Index of the file in its group.
    pub file_index: usize,
    /// Counted from 1. For a read error, the first line that was not handed out: reading
    /// failed at or after it, and the line itself may be good.
    pub line: u64,
    /// The header cell of the column, shortened.
    pub column: Option<String>,
    pub reason: Reason,
}

impl Error {
    /// Orders the errors of one group as their places are ordered in the files.
    pub fn position(&self) -> (usize, u64) {
        (self.file_index, self.line)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.file.display(), self.line)?;
        if let Some(column) = &self.column {
            write!(f, ": column `{column}`")?;
        }
        write!(f, ": {}", self.reason)
    }
}

impl std::error::Error for Error {}

/// Why something was refused. Text taken from a file is already shortened and escaped.
#[derive(Debug, thiserror::Error)]
pub enum Reason {
    #[error("reading failed at or after this line: {0}")]
    Io(#[from] std::io::Error),
    #[error("delimiter, array delimiter and quote must be three different ASCII characters")]
    Marks,
    #[error("the file has no header line")]
    NoHeader,
    #[error("the line is longer than 8 MiB")]
    LineTooLong,
    #[error("the row's lists have more elements than 1 MiB holds")]
    ListsTooLong,
    #[error("the header line is longer than 1 MiB")]
    HeaderTooLong,
    #[error("the piece size is zero")]
    PieceSize,
    #[error("the line is not valid UTF-8")]
    Utf8,
    #[error("blank line")]
    BlankLine,
    #[error("a quoted field runs over the end of the line, which is not supported")]
    UnclosedQuote,
    #[error("a line break inside a field is not supported")]
    LineBreak,
    #[error("a quote inside a field that does not start with one")]
    StrayQuote,
    #[error("text after the closing quote")]
    TextAfterQuote,
    #[error("the row has {found} fields, the header has {expected}")]
    FieldCount { found: usize, expected: usize },
    #[error("the row has more than {expected} fields")]
    TooManyFields { expected: usize },
    #[error("options in braces are not supported: `{0}`")]
    HeaderOptions(String),
    #[error("Grax has no `{0}` type; write `string` to keep the text")]
    UnsupportedType(String),
    #[error("unknown column type `{0}`")]
    UnknownType(String),
    #[error("`{0}` is not allowed in this kind of file")]
    WrongKind(String),
    #[error("a second `{0}` column or name")]
    Duplicate(String),
    #[error("asked for twice")]
    IndexTwice,
    #[error("more than {0} indexes are asked for")]
    TooManyIndexes(usize),
    #[error("a property column needs a name")]
    NoName,
    #[error("an ID space needs a name")]
    EmptySpace,
    #[error("the header has no `{0}` column")]
    Missing(&'static str),
    #[error("`{0}` is not a name a query can write")]
    Name(String),
    #[error("empty id")]
    EmptyId,
    #[error("the id is longer than 4 KiB")]
    IdTooLong,
    #[error("no relationship type")]
    NoType,
    #[error("duplicate id `{}`{}; first at {first}", clip(.id), in_space(.space))]
    DuplicateId {
        id: Box<str>,
        space: Option<Box<str>>,
        first: Place,
    },
    #[error("no node has the id `{}`{}", clip(.id), in_space(.space))]
    MissingNode {
        id: Box<str>,
        space: Option<Box<str>>,
    },
    #[error("the value cannot be indexed: {0}")]
    NotIndexable(String),
    #[error("the node is over 1 MiB, stored or as an answer")]
    NodeTooLarge,
    /// The ids of the ends are not known when a relationship is measured, so they count as
    /// long as an id can be written.
    #[error("the relationship is over 1 MiB, stored or as an answer with the longest ends")]
    RelationshipTooLarge,
    #[error("the labels, types and property names are over 64 MiB together")]
    TooManyNames,
    #[error("empty element")]
    EmptyElement,
    #[error("`{value}` is not {expected}")]
    Value {
        value: String,
        expected: &'static str,
    },
    #[error("`{value}` is out of range for {expected}")]
    Range {
        value: String,
        expected: &'static str,
    },
}

fn in_space(space: &Option<Box<str>>) -> String {
    let space = space.as_ref();
    space.map_or_else(String::new, |name| format!(" in ID space `{}`", clip(name)))
}

/// Text from a file, fit for a message.
pub(crate) fn clip(text: &str) -> String {
    const CHARS: usize = 40;
    let mut out: String = text
        .chars()
        .take(CHARS)
        .flat_map(char::escape_debug)
        .collect();
    if text.chars().nth(CHARS).is_some() {
        out.push_str("...");
    }
    out
}
