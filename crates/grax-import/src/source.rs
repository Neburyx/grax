//! The files of a group as one stream of pieces that end at line ends.

use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use crate::{Error, GroupKind, Header, Options, Reason, Spaces, MAX_HEADER_BYTES, MAX_LINE_BYTES};

const BOM: &[u8] = b"\xef\xbb\xbf";

/// The most a source reads, and then holds, before its first piece is asked for.
pub(crate) const HEAD_BYTES: usize = 64 << 10;

/// The bytes that the parsed rows of a piece may take, as a multiple of the piece size.
const PARSED_WEIGHT: usize = 8;
/// What parsing keeps, at most, for a line, a field and an array element, beside their text.
pub(crate) const ROW_BYTES: usize = 144;
pub(crate) const CELL_BYTES: usize = 64;
const ELEMENT_BYTES: usize = 112;

/// The most the parsed rows of one piece take, unless a single line takes more: a piece ends
/// before its lines would. What one line can decode to is bounded by what a record may hold.
pub(crate) fn parsed_bytes(piece_bytes: usize) -> usize {
    PARSED_WEIGHT.saturating_mul(piece_bytes.max(1 << 16))
}

/// A file that is opened when first read.
pub struct FileReader {
    path: Arc<Path>,
    file: Option<File>,
    seen: Arc<Seen>,
}

/// What tells one state of a file from another: which file it is, its length and when it was
/// written.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Stamp {
    file: (u64, u64),
    length: u64,
    written: Option<std::time::SystemTime>,
}

impl Stamp {
    fn of(file: &File) -> io::Result<Self> {
        let data = file.metadata()?;
        #[cfg(unix)]
        let file = {
            use std::os::unix::fs::MetadataExt as _;
            (data.dev(), data.ino())
        };
        #[cfg(not(unix))]
        let file = (0, 0);
        Ok(Self {
            file,
            length: data.len(),
            written: data.modified().ok(),
        })
    }
}

/// The state of the file a reader has open, as it was opened and as it was at its end.
#[derive(Default)]
pub(crate) struct Seen {
    pub(crate) opened: OnceLock<Stamp>,
    pub(crate) ended: OnceLock<Stamp>,
}

impl Read for FileReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let file = match &mut self.file {
            Some(file) => file,
            empty => {
                let file = empty.insert(File::open(&self.path)?);
                let _ = self.seen.opened.set(Stamp::of(file)?);
                file
            }
        };
        let read = file.read(buf)?;
        if read == 0 && !buf.is_empty() {
            let _ = self.seen.ended.set(Stamp::of(file)?);
        }
        Ok(read)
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
    /// No less than the fields and array elements after the first of each line.
    cells: usize,
}

impl Piece {
    /// The number of rows, unless one of them is refused.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub(crate) fn cells(&self) -> usize {
        self.cells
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
    /// Read from the current file; handed out up to `at`.
    carry: Vec<u8>,
    at: usize,
    /// The bytes moved from one buffer to another.
    #[cfg(test)]
    copied: usize,
    at_end: bool,
    /// A read that failed after whole lines; it is reported once they are handed out.
    failed: Option<io::Error>,
    header: Arc<Header>,
    options: Options,
    /// The files and how each is opened, where they can be read again.
    reopen: Option<Reopen<R>>,
    /// Of each file, what its reader has seen.
    seen: Vec<Arc<Seen>>,
}

type Reopen<R> = (Vec<Arc<Path>>, fn(Arc<Path>, Arc<Seen>) -> R);

fn open_later(path: Arc<Path>, seen: Arc<Seen>) -> FileReader {
    FileReader {
        path,
        file: None,
        seen,
    }
}

type Readers<R> = (Vec<(Arc<Path>, R)>, Vec<Arc<Seen>>);

/// The readers of `paths`, and what each will see.
fn readers<R>((paths, open): &Reopen<R>) -> Readers<R> {
    let seen: Vec<Arc<Seen>> = paths.iter().map(|_| Arc::default()).collect();
    let files = paths.iter().zip(&seen);
    let files = files.map(|(p, seen)| (Arc::clone(p), open(Arc::clone(p), Arc::clone(seen))));
    (files.collect(), seen)
}

impl Source<FileReader> {
    pub fn open(
        paths: Vec<PathBuf>,
        kind: GroupKind,
        options: Options,
        spaces: &mut Spaces,
    ) -> Result<Self, Error> {
        let paths: Vec<Arc<Path>> = paths.into_iter().map(Into::into).collect();
        let reopen: Reopen<FileReader> = (paths, open_later);
        let (files, seen) = readers(&reopen);
        let mut source = Self::new(files, kind, options, spaces)?;
        (source.reopen, source.seen) = (Some(reopen), seen);
        Ok(source)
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
        Self::begin(files, options, |line| {
            Header::parse(line, kind, &options, spaces).map(Arc::new)
        })
    }

    /// The files this reads, if it can be read again.
    pub(crate) fn paths(&self) -> Option<&[Arc<Path>]> {
        self.reopen.as_ref().map(|(paths, _)| &paths[..])
    }

    /// The same files from their beginning, with the header already read; `None` if they
    /// cannot be.
    pub(crate) fn again(&self) -> Option<Result<Self, Error>> {
        let reopen = self.reopen.as_ref()?;
        let (files, seen) = readers(reopen);
        let header = Arc::clone(&self.header);
        let again = Self::begin(files, self.options, |_| Ok(header));
        Some(again.map(|mut again| {
            (again.reopen, again.seen) = (self.reopen.clone(), seen);
            again
        }))
    }

    pub(crate) fn seen(&self) -> &[Arc<Seen>] {
        &self.seen
    }

    /// Reads up to the end of the header line, which `parse` is given.
    fn begin(
        files: Vec<(Arc<Path>, R)>,
        options: Options,
        parse: impl FnOnce(&str) -> Result<Arc<Header>, (Option<String>, Reason)>,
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
        let want = options.piece_bytes.min(HEAD_BYTES).max(BOM.len());
        let mut at_end = read(&mut buf, want)?;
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
            at_end = read(&mut buf, want)?;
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
        let header = parse(line).map_err(|(column, reason)| fail(column, reason))?;
        buf.drain(..newline.map_or(end, |n| n + 1));
        buf.shrink_to_fit();

        Ok(Self {
            files,
            current: Some((path, reader)),
            file_index: 0,
            line: 2,
            carry: buf,
            at: 0,
            #[cfg(test)]
            copied: 0,
            at_end,
            failed,
            header,
            options,
            reopen: None,
            seen: Vec::new(),
        })
    }

    pub(crate) fn header(&self) -> &Arc<Header> {
        &self.header
    }

    pub(crate) fn options(&self) -> Options {
        self.options
    }

    /// Fills `piece` with the next lines; `false` when the files are used up.
    pub(crate) fn next_piece(&mut self, piece: &mut Piece) -> Result<bool, Error> {
        let size = self.options.piece_bytes;
        loop {
            piece.buf.clear();
            // A long line may have grown the buffer.
            piece.buf.shrink_to(size.saturating_mul(2));
            let Some((path, reader)) = &mut self.current else {
                return Ok(false);
            };
            // Only the header's file has been read before its first piece.
            let mut file_start = self.line == 1;
            let mut want = if file_start { size.max(BOM.len()) } else { 0 };
            let mut searched = 0;
            let cut = loop {
                if want > 0 {
                    // Less than a piece is left of what was read: it moves to the front.
                    if self.at > 0 {
                        #[cfg(test)]
                        {
                            self.copied += self.carry.len() - self.at;
                        }
                        self.carry.drain(..std::mem::take(&mut self.at));
                    }
                    let read = match self.failed.take() {
                        Some(error) => Err(error),
                        None => read_more(reader, &mut self.carry, want),
                    };
                    if std::mem::take(&mut file_start) && self.carry.starts_with(BOM) {
                        self.carry.drain(..BOM.len());
                    }
                    match read {
                        Ok(at_end) => self.at_end = at_end,
                        // The whole lines go first, so that what is refused in them is the
                        // same whatever the piece size.
                        Err(error) => match self.carry.iter().rposition(|&b| b == b'\n') {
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
                let text = &self.carry[self.at..];
                let newline = text[searched..].iter().rposition(|&b| b == b'\n');
                if let Some(at) = newline {
                    let end = searched + at + 1;
                    // Also when the lines held are already more than a piece takes.
                    if text.len() >= size
                        || self.at_end
                        || within(&text[..end], &self.options).0 < end
                    {
                        break end;
                    }
                }
                if self.at_end {
                    break text.len();
                }
                if newline.is_none() {
                    // Refuses a long line before all of it is held.
                    if text.len() > MAX_LINE_BYTES + 1 {
                        let line = self.line;
                        return Err(self.fail(line, Reason::LineTooLong));
                    }
                    searched = text.len();
                }
                want = match size.saturating_sub(text.len()) {
                    0 => size,
                    short => short,
                };
            };
            // At the end of a file the last line may have no line ending.
            let left = self.carry.len() - self.at;
            let whole = if self.at_end { left } else { cut };
            let (keep, cells) = within(&self.carry[self.at..][..whole], &self.options);
            let ended = self.at_end && keep == left;
            // Whichever is smaller is copied: what the piece takes or what stays.
            let swapped = self.at == 0 && left - keep < keep;
            if swapped {
                std::mem::swap(&mut piece.buf, &mut self.carry);
                self.carry.extend_from_slice(&piece.buf[keep..]);
                piece.buf.truncate(keep);
            } else {
                piece.buf.extend_from_slice(&self.carry[self.at..][..keep]);
                self.at += keep;
            }
            #[cfg(test)]
            {
                self.copied += if swapped { left - keep } else { keep };
            }
            if self.at == self.carry.len() {
                self.carry.clear();
                self.at = 0;
                self.carry.shrink_to(size.saturating_mul(2));
            }

            if !piece.buf.is_empty() {
                let newlines = piece.buf.iter().filter(|&&b| b == b'\n').count() as u64;
                piece.rows = newlines + u64::from(piece.buf.last() != Some(&b'\n'));
                piece.file = Some(Arc::clone(path));
                piece.file_index = self.file_index;
                piece.cells = cells;
                piece.first_line = self.line;
                self.line += piece.rows;
                if ended {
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

/// How much of `text`, which is whole lines, one piece takes: the longest run of its first
/// lines whose parsed rows fit, or the first line alone. With it, the cells of those lines.
fn within(text: &[u8], options: &Options) -> (usize, usize) {
    const STEP: usize = 4 << 10;
    let limit = parsed_bytes(options.piece_bytes);
    let count = |text: &[u8], byte: u8| text.iter().filter(|&&b| b == byte).count();
    let (mut at, mut bytes, mut cells) = (0, 0, 0);
    // Whole steps that fit are counted at once.
    for step in text.chunks(STEP) {
        let fields = count(step, options.delimiter);
        let elements = count(step, options.array_delimiter);
        let lines = count(step, b'\n');
        let more = step.len() + lines * ROW_BYTES + fields * CELL_BYTES + elements * ELEMENT_BYTES;
        if bytes + more > limit {
            break;
        }
        (at, bytes, cells) = (at + step.len(), bytes + more, cells + fields + elements);
    }
    if at == text.len() {
        return (at, cells);
    }
    let mut kept = text[..at]
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |n| n + 1);
    // The cells of the part of a line that the steps have counted and that is not kept.
    let tail = &text[kept..at];
    let mut kept_cells =
        cells - count(tail, options.delimiter) - count(tail, options.array_delimiter);
    for (index, &byte) in text.iter().enumerate().skip(at) {
        bytes += 1;
        if byte == options.delimiter {
            (bytes, cells) = (bytes + CELL_BYTES, cells + 1);
        } else if byte == options.array_delimiter {
            (bytes, cells) = (bytes + ELEMENT_BYTES, cells + 1);
        } else if byte == b'\n' {
            bytes += ROW_BYTES;
        }
        if bytes > limit && kept > 0 {
            break;
        }
        if byte == b'\n' {
            (kept, kept_cells) = (index + 1, cells);
            if bytes > limit {
                break;
            }
        }
    }
    // Everything fits, or the only line does not.
    if bytes <= limit || kept == 0 {
        return (text.len(), cells);
    }
    (kept, kept_cells)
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

    #[test]
    fn a_header_longer_than_what_is_read_ahead_is_read_on() {
        let names: Vec<String> = (0..10_000).map(|n| format!("property{n}")).collect();
        let header = names.join(",");
        assert!(header.len() > HEAD_BYTES);
        let text = format!("{header}\n{}\n", vec!["1"; names.len()].join(","));
        let files = vec![(Path::new("f").into(), text.as_bytes())];
        let kind = GroupKind::Nodes { labels: Vec::new() };
        let options = Options::default();
        let mut source = Source::new(files, kind, options, &mut Spaces::default()).unwrap();
        assert_eq!(source.header().properties(), names);
        assert!(source.carry.capacity() <= HEAD_BYTES);
        let mut piece = Piece::default();
        assert!(source.next_piece(&mut piece).unwrap());
        assert_eq!((piece.rows(), piece.cells()), (1, names.len() - 1));
        assert!(!source.next_piece(&mut piece).unwrap());
    }

    #[test]
    fn short_rows_are_not_copied_again_for_every_piece() {
        let rows = 4 << 20;
        let text = format!("n\n{}", "1\n".repeat(rows));
        let files = vec![(Path::new("f").into(), text.as_bytes())];
        let kind = GroupKind::Nodes { labels: Vec::new() };
        let options = Options::default();
        let mut source = Source::new(files, kind, options, &mut Spaces::default()).unwrap();
        let mut piece = Piece::default();
        let (mut read, mut pieces) = (0, 0);
        while source.next_piece(&mut piece).unwrap() {
            read += piece.rows();
            pieces += 1;
        }
        assert_eq!(read, rows as u64);
        assert!(pieces > 10, "{pieces}");
        assert!(source.copied <= 2 * text.len(), "{}", source.copied);
    }
}
