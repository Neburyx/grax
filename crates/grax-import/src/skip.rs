//! The rows an import leaves out instead of stopping at them, and the file they are listed in:
//! a line a row, in the order of the files, with the file, the line, what is wrong with it,
//! and each id space and id in question, between tabs.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use grax_core::CancellationToken;
use grax_storage::bulk_work_folder;

use crate::duplicates::Duplicates;
use crate::error::Reason;
use crate::join::Side;
use crate::load::{LoadError, SinkError};
use crate::lowest::REPORTED_JOIN_ERRORS;
use crate::places::{Places, Role};
use crate::runs::SortedEnds;
use crate::{Error, Skip, SpaceId, Spaces};

/// Lists the rows that are left out, the duplicate nodes before the relationships with an end
/// that no node has, and returns the rows of the latter, rising. Refused if they are together
/// more than `skip` lets through; then the first of them are listed all the same.
pub(crate) fn report(
    skip: &Skip,
    spaces: &Spaces,
    duplicates: Option<&Duplicates>,
    relationships: Option<(&SortedEnds, &Places)>,
    cancel: &CancellationToken,
    made: &AtomicBool,
) -> Result<Vec<u64>, LoadError> {
    let path = resolved(&skip.report).unwrap_or_else(|| skip.report.clone());
    made_by_this_run(&path, made, |out| {
        let mut list = List {
            out,
            spaces,
            cancel,
            allowed: skip.tolerance,
            rows: Vec::new(),
            total: 0,
            shown: Vec::new(),
        };
        if let Some(duplicates) = duplicates {
            list.duplicates(duplicates).map_err(LoadError::Sink)?;
        }
        if let Some((ends, places)) = relationships {
            list.relationships(ends, places).map_err(LoadError::Sink)?;
        }
        if list.total > list.allowed {
            return Err(LoadError::Tolerance {
                first: list.shown,
                total: list.total,
                allowed: list.allowed,
                report: skip.report.clone(),
            });
        }
        Ok(list.rows)
    })
}

/// A file whose errors name it.
struct Named {
    file: File,
    path: PathBuf,
}

impl Named {
    fn named(&self, error: io::Error) -> io::Error {
        io::Error::new(error.kind(), format!("{}: {error}", self.path.display()))
    }
}

impl Write for Named {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.file.write(bytes).map_err(|error| self.named(error))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush().map_err(|error| self.named(error))
    }
}

/// Makes the file at `path` and has `write` fill it. It stays if it is complete, as it also is
/// when `write` refuses the number of rows; after any other error it is removed. `made` is set
/// while it is there.
fn made_by_this_run<T>(
    path: &Path,
    made: &AtomicBool,
    write: impl FnOnce(&mut BufWriter<Named>) -> Result<T, LoadError>,
) -> Result<T, LoadError> {
    let failed = |error: io::Error| LoadError::Sink(error.into());
    let named = |error| io::Error::other(format!("{}: {error}", path.display()));
    let file = File::create_new(path).map_err(|error| failed(named(error)))?;
    made.store(true, Ordering::SeqCst);
    let mut out = BufWriter::new(Named {
        file,
        path: path.to_owned(),
    });
    let written = write(&mut out);
    let complete = match written {
        Ok(_) | Err(LoadError::Tolerance { .. }) => out.flush().and_then(|()| {
            let out = out.get_ref();
            out.file.sync_all().map_err(|error| out.named(error))
        }),
        Err(_) => Ok(()),
    };
    let written = match complete {
        Ok(()) => written,
        Err(error) => Err(failed(error)),
    };
    if !matches!(written, Ok(_) | Err(LoadError::Tolerance { .. })) {
        // What cannot be removed is named with what else is left.
        if std::fs::remove_file(path).is_ok() {
            made.store(false, Ordering::SeqCst);
        }
    }
    written
}

struct Missing {
    row: u64,
    /// The space and text of the id at each end that no node has.
    start: Option<(u32, String)>,
    end: Option<(u32, String)>,
}

fn id_of(key: &[u8]) -> Result<(u32, String), SinkError> {
    let (space, id) = key.split_first_chunk().ok_or("a missing id is cut short")?;
    Ok((
        u32::from_be_bytes(*space),
        std::str::from_utf8(id)?.to_owned(),
    ))
}

struct List<'a> {
    out: &'a mut BufWriter<Named>,
    spaces: &'a Spaces,
    cancel: &'a CancellationToken,
    allowed: u64,
    /// The relationship rows.
    rows: Vec<u64>,
    total: u64,
    /// The first ones, for the message if they are too many.
    shown: Vec<Error>,
}

const SHOWN: u64 = REPORTED_JOIN_ERRORS as u64;

impl List<'_> {
    /// Beyond these the rows are only counted.
    fn listed(&self) -> u64 {
        self.allowed.saturating_add(SHOWN)
    }

    fn cancelled(&self) -> Result<(), SinkError> {
        match self.cancel.is_cancelled() {
            true => Err("cancelled".into()),
            false => Ok(()),
        }
    }

    fn duplicates(&mut self, found: &Duplicates) -> Result<(), SinkError> {
        let places = &found.places;
        let listed = self.listed();
        found.twice.each(listed, &mut |row, first, space, id| {
            self.cancelled()?;
            self.total += 1;
            let place = places.place(row).ok_or("a duplicate of no row")?;
            let first = places.place(first).ok_or("a duplicate of no row")?;
            let space = self.spaces.name(SpaceId(space));
            let file = place.file.to_string_lossy();
            writeln!(
                self.out,
                "{}\t{}\tduplicate-node\t{}\t{}\t{}\t{}",
                Field(&file),
                place.line,
                Field(space.unwrap_or_default()),
                Field(id),
                Field(&first.file.to_string_lossy()),
                first.line,
            )?;
            if self.total <= SHOWN {
                let reason = Reason::DuplicateId {
                    space: space.map(Box::from),
                    id: id.into(),
                    first,
                };
                self.shown.extend(places.refuse(row, Role::Id, reason));
            }
            Ok(())
        })?;
        // Those past the list count all the same.
        self.total = found.total;
        Ok(())
    }

    fn relationships(&mut self, ends: &SortedEnds, places: &Places) -> Result<(), SinkError> {
        // As many as can be left out, at once, so that it never takes more than was set aside.
        let room = self.allowed.saturating_sub(self.total);
        self.rows.reserve_exact(room.min(places.count()) as usize);
        // The one whose second end may still come.
        let mut row: Option<Missing> = None;
        ends.missing(&mut |edge, side, key| {
            let id = id_of(key)?;
            let at: &mut Missing = match &mut row {
                Some(at) if at.row == edge => at,
                at => {
                    if let Some(done) = at.take() {
                        self.add(done, places)?;
                    }
                    at.insert(Missing {
                        row: edge,
                        start: None,
                        end: None,
                    })
                }
            };
            match side {
                Side::Start => at.start = Some(id),
                Side::End => at.end = Some(id),
            }
            Ok(())
        })?;
        match row {
            Some(last) => self.add(last, places),
            None => Ok(()),
        }
    }

    fn add(&mut self, missing: Missing, places: &Places) -> Result<(), SinkError> {
        self.cancelled()?;
        self.total += 1;
        if self.total <= self.allowed {
            self.rows.push(missing.row);
        }
        if self.total > self.listed() {
            return Ok(());
        }
        let place = places.place(missing.row);
        let place = place.ok_or("a missing end of no row")?;
        let kind = match (&missing.start, &missing.end) {
            (Some(_), Some(_)) => "missing-both",
            (Some(_), None) => "missing-start",
            _ => "missing-end",
        };
        let file = place.file.to_string_lossy();
        write!(self.out, "{}\t{}\t{kind}", Field(&file), place.line)?;
        for (space, id) in [&missing.start, &missing.end].into_iter().flatten() {
            let space = self.spaces.name(SpaceId(*space)).unwrap_or_default();
            write!(self.out, "\t{}\t{}", Field(space), Field(id))?;
        }
        writeln!(self.out)?;
        if self.total <= SHOWN {
            let (role, (space, id)) = match (missing.start, missing.end) {
                (Some(start), _) => (Role::Start, start),
                (None, Some(end)) => (Role::End, end),
                (None, None) => return Err("a row without a missing end".into()),
            };
            let reason = Reason::MissingNode {
                space: self.spaces.name(SpaceId(space)).map(Box::from),
                id: id.into(),
            };
            self.shown.extend(places.refuse(missing.row, role, reason));
        }
        Ok(())
    }
}

/// A text of one field of one line: tabs, line ends and backslashes are escaped.
struct Field<'a>(&'a str);

impl std::fmt::Display for Field<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use std::fmt::Write as _;
        for c in self.0.chars() {
            match c {
                '\t' => f.write_str("\\t")?,
                '\n' => f.write_str("\\n")?,
                '\r' => f.write_str("\\r")?,
                '\\' => f.write_str("\\\\")?,
                c => f.write_char(c)?,
            }
        }
        Ok(())
    }
}

/// Refuses a report that cannot be made, before anything else is: one over a file that is
/// there, such as an input, at a path the import makes something at, or where no file can be
/// made.
pub(crate) fn check(skip: &Skip, database: &Path, sorts: Option<&Path>) -> Result<(), LoadError> {
    let refused = |what: String| Err(LoadError::Sink(what.into()));
    if skip.tolerance > Skip::MOST {
        return refused(format!("at most {} rows can be left out", Skip::MOST));
    }
    let report = skip.report.display();
    let Some(path) = resolved(&skip.report) else {
        return refused(format!("{report}: there is no folder to make it in"));
    };
    let work = bulk_work_folder(database);
    let mut own = [Some(database), Some(&work), sorts].into_iter().flatten();
    if own.any(|own| resolved(own).as_ref() == Some(&path)) {
        return refused(format!("{report} is a path the import itself makes"));
    }
    match path.symlink_metadata() {
        Ok(_) => return refused(format!("{report} already exists")),
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            return refused(format!("{report}: {error}"));
        }
        Err(_) => {}
    }
    // Made and removed at once: what cannot be written is known before the work, not after.
    let tried = File::create_new(&path).and_then(|_| std::fs::remove_file(&path));
    match tried {
        Ok(()) => Ok(()),
        Err(error) => refused(format!("{report}: {error}")),
    }
}

/// `path` with the folder it is in resolved; `None` without such a folder or a last name.
fn resolved(path: &Path) -> Option<PathBuf> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    let parent = std::fs::canonicalize(parent.unwrap_or(Path::new("."))).ok()?;
    Some(parent.join(path.file_name()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_stays_only_when_it_is_complete() {
        let dir = std::env::temp_dir().join(format!("grax-list-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("list");
        let made = AtomicBool::new(false);
        for error in [LoadError::Cancelled, LoadError::Panicked] {
            let written: Result<(), _> = made_by_this_run(&path, &made, |out| {
                writeln!(out, "half").unwrap();
                Err(error)
            });
            assert!(written.is_err() && !path.exists() && !made.load(Ordering::SeqCst));
        }
        let over: Result<(), _> = made_by_this_run(&path, &made, |out| {
            writeln!(out, "all").unwrap();
            Err(LoadError::Tolerance {
                first: Vec::new(),
                total: 1,
                allowed: 0,
                report: path.clone(),
            })
        });
        assert!(matches!(over, Err(LoadError::Tolerance { .. })));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "all\n");
        assert!(made.load(Ordering::SeqCst));
        // Another's file is neither written over nor removed.
        let again = made_by_this_run(&path, &made, |_| Ok(()));
        assert!(again.unwrap_err().to_string().contains("list"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "all\n");
        std::fs::remove_dir_all(dir).unwrap();
    }
}
