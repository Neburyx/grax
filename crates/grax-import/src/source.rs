//! The files of a group as one stream of pieces that end at line ends.

use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::{Error, GroupKind, Header, Options, Reason, Spaces, MAX_HEADER_BYTES, MAX_LINE_BYTES};

const BOM: &[u8] = b"\xef\xbb\xbf";

/// A file that is opened when first read.
pub struct FileReader {
    path: Arc<Path>,
    file: Option<File>,
}

impl Read for FileReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let file = match &mut self.file {
            Some(file) => file,
            empty => empty.insert(File::open(&self.path)?),
        };
        file.read(buf)
    }
}

/// Whole lines of one file. Reusing a piece reuses its buffer.
#[derive(Default)]
pub struct Piece {
    pub(crate) buf: Vec<u8>,
    pub(crate) file: Option<Arc<Path>>,
    pub(crate) file_index: usize,
    pub(crate) first_line: u64,
    rows: u64,
}

impl Piece {
    /// The number of rows, unless one of them is refused.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The index in its group of the file the lines are from.
    pub fn file_index(&self) -> usize {
        self.file_index
    }

    /// `None` until the piece has been filled.
    pub fn path(&self) -> Option<&Arc<Path>> {
        self.file.as_ref()
    }
}

/// One group of files: the first line of the first file is the header of them all.
pub struct Source<R = FileReader> {
    files: std::vec::IntoIter<(Arc<Path>, R)>,
    current: Option<(Arc<Path>, R)>,
    file_index: usize,
    /// The number of the line `carry` starts with.
    line: u64,
    /// Read but not yet handed out.
    carry: Vec<u8>,
    at_end: bool,
    /// A read that failed after whole lines; it is reported once they are handed out.
    failed: Option<io::Error>,
    header: Arc<Header>,
    options: Options,
}

impl Source<FileReader> {
    pub fn open(
        paths: Vec<PathBuf>,
        kind: GroupKind,
        options: Options,
        spaces: &mut Spaces,
    ) -> Result<Self, Error> {
        let files = paths.into_iter().map(|path| {
            let path: Arc<Path> = path.into();
            let reader = FileReader {
                path: Arc::clone(&path),
                file: None,
            };
            (path, reader)
        });
        Self::new(files.collect(), kind, options, spaces)
    }
}

impl<R: Read> Source<R> {
    /// Like [`Source::open`] for readers; each path only names its reader in errors.
    pub fn new(
        files: Vec<(Arc<Path>, R)>,
        kind: GroupKind,
        options: Options,
        spaces: &mut Spaces,
    ) -> Result<Self, Error> {
        let mut files = files.into_iter();
        let current = files.next();
        let path = match &current {
            Some((path, _)) => Arc::clone(path),
            None => Path::new("").into(),
        };
        let fail = |column, reason| Error {
            file: Arc::clone(&path),
            file_index: 0,
            line: 1,
            column,
            reason,
        };
        options.check().map_err(|reason| fail(None, reason))?;
        let Some((_, mut reader)) = current else {
            return Err(fail(None, Reason::NoHeader));
        };

        let mut buf = Vec::new();
        let mut failed = None;
        let mut read = |buf: &mut Vec<u8>, want| match read_more(&mut reader, buf, want) {
            Err(error) if buf.contains(&b'\n') => {
                failed = Some(error);
                Ok(false)
            }
            read => read.map_err(|error| fail(None, error.into())),
        };
        let mut at_end = read(&mut buf, options.piece_bytes.max(BOM.len()))?;
        if buf.starts_with(BOM) {
            buf.drain(..BOM.len());
        }
        let mut searched = 0;
        let newline = loop {
            let newline = buf[searched..].iter().position(|&b| b == b'\n');
            if newline.is_some() || at_end || buf.len() > MAX_HEADER_BYTES + 1 {
                break newline.map(|n| searched + n);
            }
            searched = buf.len();
            at_end = read(&mut buf, options.piece_bytes)?;
        };
        let end = newline.unwrap_or(buf.len());
        let line = match newline {
            Some(_) => buf[..end].strip_suffix(b"\r").unwrap_or(&buf[..end]),
            None => &buf[..end],
        };
        if line.len() > MAX_HEADER_BYTES {
            return Err(fail(None, Reason::HeaderTooLong));
        }
        let line = std::str::from_utf8(line).map_err(|_| fail(None, Reason::Utf8))?;
        let header = Header::parse(line, kind, &options, spaces)
            .map_err(|(column, reason)| fail(column, reason))?;
        buf.drain(..newline.map_or(end, |n| n + 1));

        Ok(Self {
            files,
            current: Some((path, reader)),
            file_index: 0,
            line: 2,
            carry: buf,
            at_end,
            failed,
            header: Arc::new(header),
            options,
        })
    }

    pub fn header(&self) -> &Arc<Header> {
        &self.header
    }

    pub fn options(&self) -> Options {
        self.options
    }

    /// Fills `piece` with the next lines; `false` when the files are used up.
    pub fn next_piece(&mut self, piece: &mut Piece) -> Result<bool, Error> {
        let size = self.options.piece_bytes;
        loop {
            piece.buf.clear();
            // A long line may have grown the buffer.
            piece.buf.shrink_to(size.saturating_mul(2));
            let Some((path, reader)) = &mut self.current else {
                return Ok(false);
            };
            piece.buf.append(&mut self.carry);
            self.carry.shrink_to(size.saturating_mul(2));

            // Only the header's file has been read before its first piece.
            let mut file_start = self.line == 1;
            let mut want = if file_start { size.max(BOM.len()) } else { 0 };
            let mut searched = 0;
            let cut = loop {
                if want > 0 {
                    let read = match self.failed.take() {
                        Some(error) => Err(error),
                        None => read_more(reader, &mut piece.buf, want),
                    };
                    if std::mem::take(&mut file_start) && piece.buf.starts_with(BOM) {
                        piece.buf.drain(..BOM.len());
                    }
                    match read {
                        Ok(at_end) => self.at_end = at_end,
                        // The whole lines go first, so that what is refused in them is the
                        // same whatever the piece size.
                        Err(error) => match piece.buf.iter().rposition(|&b| b == b'\n') {
                            Some(at) => {
                                self.failed = Some(error);
                                break at + 1;
                            }
                            None => {
                                let line = self.line;
                                return Err(self.fail(line, error.into()));
                            }
                        },
                    }
                }
                let newline = piece.buf[searched..].iter().rposition(|&b| b == b'\n');
                if let Some(at) = newline {
                    if piece.buf.len() >= size || self.at_end {
                        break searched + at + 1;
                    }
                }
                if self.at_end {
                    break piece.buf.len();
                }
                if newline.is_none() {
                    // Refuses a long line before all of it is held.
                    if piece.buf.len() > MAX_LINE_BYTES + 1 {
                        let line = self.line;
                        return Err(self.fail(line, Reason::LineTooLong));
                    }
                    searched = piece.buf.len();
                }
                want = match size.saturating_sub(piece.buf.len()) {
                    0 => size,
                    short => short,
                };
            };
            // At the end of a file the last line may have no line ending.
            if !self.at_end {
                self.carry.extend_from_slice(&piece.buf[cut..]);
                piece.buf.truncate(cut);
            }

            if !piece.buf.is_empty() {
                let newlines = piece.buf.iter().filter(|&&b| b == b'\n').count() as u64;
                piece.rows = newlines + u64::from(piece.buf.last() != Some(&b'\n'));
                piece.file = Some(Arc::clone(path));
                piece.file_index = self.file_index;
                piece.first_line = self.line;
                self.line += piece.rows;
                if self.at_end {
                    self.next_file();
                }
                return Ok(true);
            }
            self.next_file();
        }
    }

    fn next_file(&mut self) {
        self.current = self.files.next();
        self.file_index += 1;
        self.line = 1;
        self.at_end = false;
    }

    /// A refusal ends the source.
    fn fail(&mut self, line: u64, reason: Reason) -> Error {
        let file = match self.current.take() {
            Some((path, _)) => path,
            None => Path::new("").into(),
        };
        Error {
            file,
            file_index: self.file_index,
            line,
            column: None,
            reason,
        }
    }
}

/// Appends up to `want` bytes; true at the end of the input.
fn read_more(reader: &mut impl Read, buf: &mut Vec<u8>, want: usize) -> io::Result<bool> {
    buf.reserve(want);
    let read = reader.take(want as u64).read_to_end(buf)?;
    Ok(read < want)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Gives its text, then fails once; a read after that is a fault of the source.
    struct Failing(io::Cursor<Vec<u8>>, bool);

    impl Read for Failing {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.0.read(buf)? {
                0 => {
                    assert!(
                        !std::mem::replace(&mut self.1, true),
                        "read after a failure"
                    );
                    Err(io::Error::other("gone"))
                }
                read => Ok(read),
            }
        }
    }

    #[test]
    fn a_failed_read_is_reported_after_the_whole_lines_before_it() {
        for text in ["\u{feff}h\n1\n2\n3", "\u{feff}h\n1\n2\n", "h\n"] {
            let whole = &text[..=text.rfind('\n').unwrap()];
            let rows = whole
                .trim_start_matches('\u{feff}')
                .split_once('\n')
                .unwrap()
                .1;
            for piece_bytes in 1..12 {
                let reader = Failing(io::Cursor::new(text.as_bytes().to_vec()), false);
                let options = Options {
                    piece_bytes,
                    ..Options::default()
                };
                let files = vec![(Path::new("f").into(), reader)];
                let kind = GroupKind::Nodes { labels: Vec::new() };
                let mut source = Source::new(files, kind, options, &mut Spaces::default()).unwrap();
                let mut piece = Piece::default();
                let mut given = Vec::new();
                let error = loop {
                    match source.next_piece(&mut piece) {
                        Ok(more) => assert!(more, "the end without the failure"),
                        Err(error) => break error,
                    }
                    given.extend_from_slice(&piece.buf);
                };
                assert_eq!(given, rows.as_bytes(), "{text:?} {piece_bytes}");
                assert_eq!(error.line, 2 + rows.lines().count() as u64);
                assert!(matches!(error.reason, Reason::Io(_)), "{}", error.reason);
                assert!(!source.next_piece(&mut piece).unwrap());
            }
        }
    }

    #[test]
    fn buffers_shrink_after_a_long_line() {
        let long = "x".repeat(1 << 20);
        let text = format!("a\n{long}\nb\n");
        let options = Options {
            piece_bytes: 64,
            ..Options::default()
        };
        let mut source = Source::new(
            vec![(Path::new("f").into(), text.as_bytes())],
            GroupKind::Nodes { labels: Vec::new() },
            options,
            &mut Spaces::default(),
        )
        .unwrap();
        let mut piece = Piece::default();
        assert!(source.next_piece(&mut piece).unwrap());
        assert!(piece.buf.capacity() > long.len());
        while source.next_piece(&mut piece).unwrap() {}
        assert!(piece.buf.capacity() <= 128);
        assert!(source.carry.capacity() <= 128);
    }
}
