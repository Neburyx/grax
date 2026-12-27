//! Ids in file order, and the way back from an id to its file and line.
//!
//! Every line after the header is a row, so a row's line follows from its place among the ids of
//! its file, and no record has to carry it.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use crate::header::Kind;
use crate::{Error, Header, Piece, Reason};

/// A line of a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub file: Arc<Path>,
    pub line: u64,
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.file.display(), self.line)
    }
}

/// The column an error found after parsing is about.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Role {
    Id,
    Start,
    End,
}

/// The ids of all node rows, or of all relationship rows.
#[derive(Default)]
pub(crate) struct Places {
    next: u64,
    /// One for each file that has a row, by its first id.
    files: Vec<FileStart>,
}

struct FileStart {
    first_id: u64,
    first_line: u64,
    /// The number of its group, and its index there.
    index: (usize, usize),
    file: Arc<Path>,
    header: Arc<Header>,
}

impl Places {
    /// The id of the first row of `piece`, the next of group number `group`. The pieces of a
    /// group come in the order its source gives them, and the groups one after another.
    pub(crate) fn take(&mut self, group: usize, header: &Arc<Header>, piece: &Piece) -> u64 {
        let first_id = self.next;
        let index = (group, piece.file_index);
        if let Some(path) = piece.path() {
            if self.files.last().is_none_or(|file| file.index != index) {
                self.files.push(FileStart {
                    first_id,
                    first_line: piece.first_line,
                    index,
                    file: Arc::clone(path),
                    header: Arc::clone(header),
                });
            }
        }
        self.next += piece.rows();
        first_id
    }

    /// How many ids are taken.
    pub(crate) fn count(&self) -> u64 {
        self.next
    }

    fn file(&self, id: u64) -> Option<&FileStart> {
        if id >= self.next {
            return None;
        }
        let after = self.files.partition_point(|file| file.first_id <= id);
        self.files.get(after.checked_sub(1)?)
    }

    pub(crate) fn place(&self, id: u64) -> Option<Place> {
        let file = self.file(id)?;
        Some(Place {
            file: Arc::clone(&file.file),
            line: file.first_line + (id - file.first_id),
        })
    }

    /// The refusal of the row with `id`; `None` if the id was never taken.
    pub(crate) fn refuse(&self, id: u64, role: Role, reason: Reason) -> Option<Error> {
        let file = self.file(id)?;
        let column = file.header.columns.iter().find(|column| {
            matches!(
                (role, &column.kind),
                (Role::Id, Kind::Id { .. })
                    | (Role::Start, Kind::Start(_))
                    | (Role::End, Kind::End(_))
            )
        });
        Some(Error {
            file: Arc::clone(&file.file),
            file_index: file.index.1,
            line: file.first_line + (id - file.first_id),
            column: column.map(|column| column.title.clone()),
            reason,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{GroupKind, Options, Parser, Row, Source, Spaces};

    fn group(kind: GroupKind, files: &[(&str, &str)], piece_bytes: usize) -> Source<&'static [u8]> {
        let files = files.iter().map(|&(name, text)| {
            let text: &'static [u8] = text.to_owned().leak().as_bytes();
            (Arc::from(Path::new(name)), text)
        });
        let options = Options {
            piece_bytes,
            ..Options::default()
        };
        Source::new(files.collect(), kind, options, &mut Spaces::default()).unwrap()
    }

    fn nodes() -> GroupKind {
        GroupKind::Nodes { labels: Vec::new() }
    }

    /// Takes every piece of `source` and gives each row's id the line the parser read it on.
    fn lines(places: &mut Places, number: usize, mut source: Source<&[u8]>) -> Vec<(u64, Place)> {
        let header = Arc::clone(source.header());
        let (mut piece, mut parser) = (Piece::default(), Parser::default());
        let mut found = Vec::new();
        while source.next_piece(&mut piece).unwrap() {
            let mut id = places.take(number, &header, &piece);
            let file = Arc::clone(piece.path().unwrap());
            let mut rows = parser.rows(&header, source.options(), &piece);
            while let Some(row) = rows.next() {
                let line = match row.unwrap() {
                    Row::Node(node) => node.line,
                    Row::Relationship(rel) => rel.line,
                };
                let file = Arc::clone(&file);
                found.push((id, Place { file, line }));
                id += 1;
            }
            assert_eq!(id, places.count());
        }
        found
    }

    #[test]
    fn an_id_leads_back_to_the_line_the_parser_read() {
        let files = [
            ("header", "name:ID\n"),
            ("a", "a1\r\na2\na3\na4\na5"),
            ("empty", ""),
            ("b", "\u{feff}b1\nb2\n"),
        ];
        for piece_bytes in [1, 4, 7, 100] {
            let mut places = Places::default();
            let mut found = lines(&mut places, 0, group(nodes(), &files, piece_bytes));
            let second = [("c", "name:ID\nc1\n"), ("d", "d1\n")];
            found.extend(lines(&mut places, 1, group(nodes(), &second, piece_bytes)));
            assert_eq!(found.len(), 9, "{piece_bytes}");
            for (at, (id, place)) in found.iter().enumerate() {
                assert_eq!(*id, at as u64);
                assert_eq!(places.place(*id).as_ref(), Some(place), "{piece_bytes}");
            }
            assert_eq!(places.place(0).unwrap().to_string(), "a:1");
            assert_eq!(places.place(7).unwrap().to_string(), "c:2");
            assert_eq!(places.place(9), None);
        }
    }

    #[test]
    fn a_file_given_twice_is_two_files() {
        let mut places = Places::default();
        let files = [("a", "name:ID\n1\n"), ("a", "2\n3\n"), ("a", "4\n")];
        lines(&mut places, 0, group(nodes(), &files, 100));
        let at = |id| {
            let error = places.refuse(id, Role::Id, Reason::EmptyId).unwrap();
            (error.file_index, error.line)
        };
        let found: Vec<_> = (0..4).map(at).collect();
        assert_eq!(found, [(0, 2), (1, 1), (1, 2), (2, 1)]);
    }

    #[test]
    fn a_refusal_shows_ids_and_spaces_escaped_and_short() {
        let long = "x".repeat(4096);
        let missing = Reason::MissingNode {
            id: format!("a\tb{long}").into(),
            space: Some("s\u{7}".into()),
        };
        let shown = missing.to_string();
        assert!(shown.starts_with("no node has the id `a\\tbxxx"), "{shown}");
        assert!(shown.ends_with("...` in ID space `s\\u{7}`"), "{shown}");
        let duplicate = Reason::DuplicateId {
            id: "\n".into(),
            space: None,
            first: Place {
                file: Arc::from(Path::new("a")),
                line: 3,
            },
        };
        assert_eq!(duplicate.to_string(), "duplicate id `\\n`; first at a:3");
    }

    #[test]
    fn a_refusal_names_the_column_of_the_id_s_own_header() {
        let mut places = Places::default();
        assert!(places.refuse(0, Role::Id, Reason::EmptyId).is_none());
        let first = [("r", ":START_ID,:END_ID\n1,2\n")];
        let second = [("s", "from:START_ID(P),:TYPE,to:END_ID(P)\n1,T,2\n")];
        let kind = |rel_type: &str| GroupKind::Relationships {
            rel_type: Some(rel_type.to_owned()),
        };
        lines(&mut places, 0, group(kind("A"), &first, 100));
        lines(&mut places, 1, group(kind("B"), &second, 100));
        let refused = |id, role| {
            places
                .refuse(id, role, Reason::EmptyId)
                .unwrap()
                .to_string()
        };
        assert_eq!(refused(0, Role::End), "r:2: column `:END_ID`: empty id");
        assert_eq!(
            refused(1, Role::Start),
            "s:2: column `from:START_ID(P)`: empty id"
        );
        assert_eq!(refused(1, Role::Id), "s:2: empty id");
    }
}
