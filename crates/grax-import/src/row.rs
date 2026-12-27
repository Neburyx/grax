//! The rows of a piece.

use std::path::Path;

use grax_core::Value;

use crate::fields::Fields;
use crate::header::{check_name, Kind};
use crate::{
    Error, GroupKind, Header, Options, Piece, Reason, SpaceId, MAX_ID_BYTES, MAX_LINE_BYTES,
};

/// No node or relationship holds more list elements than this: each takes two bytes at least,
/// stored or in an answer.
pub(crate) const MAX_ELEMENTS: usize = grax_wire::MAX_VALUE_BYTES / 2;

pub enum Row<'a> {
    Node(NodeRow<'a>),
    Relationship(RelationshipRow<'a>),
}

pub struct NodeRow<'a> {
    pub line: u64,
    pub id: Option<(SpaceId, &'a str)>,
    /// Present values as (index into [`Header::properties`], value), in column order.
    /// The caller may take them.
    pub properties: &'a mut Vec<(usize, Value)>,
    header: &'a Header,
    fields: &'a Fields,
    text: &'a str,
    array_delimiter: u8,
}

impl<'a> NodeRow<'a> {
    #[cfg(test)]
    /// The group's labels, then the column's; a label may come more than once.
    pub fn labels(&self) -> impl Iterator<Item = &'a str> + use<'a> {
        let given = self.header.group_labels().iter().map(String::as_str);
        given.chain(self.own_labels())
    }

    /// Those of the column alone.
    pub(crate) fn own_labels(&self) -> impl Iterator<Item = &'a str> + use<'a> {
        let (header, fields, text) = (self.header, self.fields, self.text);
        let delimiter = char::from(self.array_delimiter);
        let columns = header.columns.iter().enumerate();
        columns
            .filter(|(_, column)| matches!(column.kind, Kind::Label))
            .map(move |(index, _)| fields.get(text, index).0)
            .filter(|cell| !cell.is_empty())
            .flat_map(move |cell| cell.split(delimiter))
    }
}

pub struct RelationshipRow<'a> {
    pub line: u64,
    pub start: (SpaceId, &'a str),
    pub end: (SpaceId, &'a str),
    pub rel_type: &'a str,
    /// As in [`NodeRow::properties`].
    pub properties: &'a mut Vec<(usize, Value)>,
}

/// The working memory of one parsing thread.
#[derive(Default)]
pub struct Parser {
    fields: Fields,
    properties: Vec<(usize, Value)>,
    names: CheckedNames,
}

/// Labels and types already checked, so that most rows check none.
#[derive(Default)]
struct CheckedNames(Vec<String>);

impl CheckedNames {
    fn check(&mut self, name: &str) -> Result<(), Reason> {
        const KEPT: usize = 32;
        const KEPT_BYTES: usize = 128;
        if self.0.iter().any(|known| known == name) {
            return Ok(());
        }
        check_name(name)?;
        if self.0.len() < KEPT && name.len() <= KEPT_BYTES {
            self.0.push(name.to_owned());
        }
        Ok(())
    }
}

impl Parser {
    pub fn rows<'a>(
        &'a mut self,
        header: &'a Header,
        options: Options,
        piece: &'a Piece,
    ) -> Rows<'a> {
        Rows {
            parser: self,
            header,
            options,
            piece,
            at: 0,
            line: piece.first_line,
        }
    }
}

pub struct Rows<'a> {
    parser: &'a mut Parser,
    header: &'a Header,
    options: Options,
    piece: &'a Piece,
    at: usize,
    line: u64,
}

impl Rows<'_> {
    /// The next row of the piece. Stop at the first error.
    #[allow(clippy::should_implement_trait)] // A row borrows the parser's buffers.
    pub fn next(&mut self) -> Option<Result<Row<'_>, Error>> {
        let rest = &self.piece.buf[self.at..];
        if rest.is_empty() {
            return None;
        }
        let newline = rest.iter().position(|&b| b == b'\n');
        let line = &rest[..newline.unwrap_or(rest.len())];
        // A CR is part of the line ending only before an LF.
        let line = match newline {
            Some(_) => line.strip_suffix(b"\r").unwrap_or(line),
            None => line,
        };
        self.at += newline.map_or(rest.len(), |n| n + 1);
        let number = self.line;
        self.line += 1;
        let file = &self.piece.file;
        let file_index = self.piece.file_index;
        let row = read(self.parser, self.header, &self.options, line, number);
        Some(row.map_err(|(column, reason)| Error {
            file: file.clone().unwrap_or_else(|| Path::new("").into()),
            file_index,
            line: number,
            column: column.and_then(|i| self.header.columns.get(i).map(|c| c.title.clone())),
            reason,
        }))
    }
}

fn read<'a>(
    parser: &'a mut Parser,
    header: &'a Header,
    options: &Options,
    line: &'a [u8],
    number: u64,
) -> Result<Row<'a>, (Option<usize>, Reason)> {
    if line.len() > MAX_LINE_BYTES {
        return Err((None, Reason::LineTooLong));
    }
    let text = std::str::from_utf8(line).map_err(|_| (None, Reason::Utf8))?;
    if text.is_empty() {
        return Err((None, Reason::BlankLine));
    }
    let expected = header.columns.len();
    parser
        .fields
        .split(text, options.delimiter, options.quote, expected)
        .map_err(|(field, reason)| (Some(field), reason))?;
    let found = parser.fields.len();
    if found != expected {
        return Err((None, Reason::FieldCount { found, expected }));
    }

    parser.properties.clear();
    let mut id = None;
    let mut start = None;
    let mut end = None;
    let mut rel_type = None;
    let mut room = MAX_ELEMENTS;
    for (index, column) in header.columns.iter().enumerate() {
        let at = |reason| (Some(index), reason);
        let (cell, quoted) = parser.fields.get(text, index);
        let present = quoted || !cell.is_empty();
        match column.kind {
            Kind::Id { space, property } => {
                check_id(cell).map_err(at)?;
                id = Some((space, index));
                if let Some(property) = property {
                    let value = Value::Str(cell.to_owned());
                    parser.properties.push((property, value));
                }
            }
            Kind::Start(space) => {
                check_id(cell).map_err(at)?;
                start = Some((space, index));
            }
            Kind::End(space) => {
                check_id(cell).map_err(at)?;
                end = Some((space, index));
            }
            Kind::Label if present => {
                for label in cell.split(char::from(options.array_delimiter)) {
                    if label.is_empty() {
                        return Err(at(Reason::EmptyElement));
                    }
                    parser.names.check(label).map_err(at)?;
                }
            }
            Kind::Type if present => rel_type = Some(index),
            Kind::Property {
                property,
                scalar,
                array,
            } if present => {
                let value = if array {
                    scalar.parse_array(cell, options.array_delimiter, room)
                } else {
                    scalar.parse(cell)
                };
                let value = value.map_err(at)?;
                if let Value::List(items) = &value {
                    room -= items.len();
                }
                parser.properties.push((property, value));
            }
            _ => {}
        }
    }

    if let GroupKind::Nodes { .. } = header.group {
        let fields = &parser.fields;
        return Ok(Row::Node(NodeRow {
            line: number,
            id: id.map(|(space, index)| (space, fields.get(text, index).0)),
            properties: &mut parser.properties,
            header,
            fields,
            text,
            array_delimiter: options.array_delimiter,
        }));
    }
    let given = match &header.group {
        GroupKind::Relationships { rel_type } => rel_type.as_deref(),
        GroupKind::Nodes { .. } => None,
    };
    if let Some(index) = rel_type {
        let name = parser.fields.get(text, index).0;
        parser
            .names
            .check(name)
            .map_err(|reason| (Some(index), reason))?;
    }
    let fields = &parser.fields;
    let cell = |index| fields.get(text, index).0;
    let (Some(start), Some(end)) = (start, end) else {
        return Err((None, Reason::Missing(":START_ID")));
    };
    let Some(rel_type) = rel_type.map(cell).or(given) else {
        return Err((None, Reason::NoType));
    };
    Ok(Row::Relationship(RelationshipRow {
        line: number,
        start: (start.0, cell(start.1)),
        end: (end.0, cell(end.1)),
        rel_type,
        properties: &mut parser.properties,
    }))
}

fn check_id(id: &str) -> Result<(), Reason> {
    if id.is_empty() {
        Err(Reason::EmptyId)
    } else if id.len() > MAX_ID_BYTES {
        Err(Reason::IdTooLong)
    } else {
        Ok(())
    }
}
