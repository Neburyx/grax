//! The rows an import leaves out instead of stopping at them, and the file they are listed in:
//! a line a row, in the order of the files, with the file, the line, what is wrong with it,
//! and each id space and id in question, between tabs.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use grax_storage::bulk_work_folder;

use crate::error::Reason;
use crate::join::Side;
use crate::load::{LoadError, SinkError};
use crate::lowest::REPORTED_JOIN_ERRORS;
use crate::places::{Places, Role};
use crate::runs::SortedEnds;
use crate::{Error, Skip, SpaceId, Spaces};

/// Lists the relationships with an end that no node has, and returns their rows, rising. Refused
/// if they are more than `skip` lets through; then the first of them are listed all the same.
pub(crate) fn relationships(
    ends: &SortedEnds,
    places: &Places,
    spaces: &Spaces,
    skip: &Skip,
) -> Result<Vec<u64>, LoadError> {
    let failed =
        |error: io::Error| LoadError::Sink(format!("{}: {error}", skip.report.display()).into());
    let file = File::create_new(&skip.report).map_err(failed)?;
    let mut list = List {
        out: BufWriter::new(file),
        places,
        spaces,
        allowed: skip.tolerance,
        // As many as can be left out, at once, so that it never takes more than was set aside.
        rows: Vec::with_capacity(skip.tolerance.min(places.count()) as usize),
        total: 0,
        shown: Vec::new(),
    };
    // The one whose second end may still come.
    let mut row: Option<Missing> = None;
    ends.missing(&mut |edge, side, key| {
        let id = id_of(key)?;
        let at: &mut Missing = match &mut row {
            Some(at) if at.row == edge => at,
            at => {
                if let Some(done) = at.take() {
                    list.add(done)?;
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
    })
    .map_err(LoadError::Sink)?;
    if let Some(last) = row {
        list.add(last).map_err(LoadError::Sink)?;
    }
    list.out.flush().map_err(failed)?;
    if list.total > list.allowed {
        return Err(LoadError::Tolerance {
            first: list.shown,
            total: list.total,
            allowed: list.allowed,
            report: skip.report.clone(),
        });
    }
    Ok(list.rows)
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
    out: BufWriter<File>,
    places: &'a Places,
    spaces: &'a Spaces,
    allowed: u64,
    rows: Vec<u64>,
    total: u64,
    /// The first ones, for the message if they are too many.
    shown: Vec<Error>,
}

impl List<'_> {
    fn add(&mut self, missing: Missing) -> Result<(), SinkError> {
        self.total += 1;
        if self.total <= self.allowed {
            self.rows.push(missing.row);
        }
        let reported = REPORTED_JOIN_ERRORS as u64;
        // Beyond these the rows are only counted.
        if self.total > self.allowed.saturating_add(reported) {
            return Ok(());
        }
        let place = self.places.place(missing.row);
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
        if self.total <= reported {
            let (role, (space, id)) = match (missing.start, missing.end) {
                (Some(start), _) => (Role::Start, start),
                (None, Some(end)) => (Role::End, end),
                (None, None) => return Err("a row without a missing end".into()),
            };
            let reason = Reason::MissingNode {
                space: self.spaces.name(SpaceId(space)).map(Box::from),
                id: id.into(),
            };
            let refusal = self.places.refuse(missing.row, role, reason);
            self.shown.extend(refusal);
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
/// there, such as an input, or at a path the import makes something at.
pub(crate) fn check(skip: &Skip, database: &Path, sorts: Option<&Path>) -> Result<(), LoadError> {
    let refused = |what: String| Err(LoadError::Sink(what.into()));
    if skip.tolerance > Skip::MOST {
        return refused(format!("at most {} rows can be left out", Skip::MOST));
    }
    let report = skip.report.display();
    let Some(resolved) = resolved(&skip.report) else {
        return refused(format!("{report}: there is no folder to make it in"));
    };
    let work = bulk_work_folder(database);
    let mut own = [Some(database), Some(&work), sorts].into_iter().flatten();
    if own.any(|path| self::resolved(path).as_ref() == Some(&resolved)) {
        return refused(format!("{report} is a path the import itself makes"));
    }
    if skip.report.symlink_metadata().is_ok() {
        return refused(format!("{report} already exists"));
    }
    Ok(())
}

/// `path` with the folder it is in resolved; `None` without such a folder or a last name.
fn resolved(path: &Path) -> Option<PathBuf> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    let parent = std::fs::canonicalize(parent.unwrap_or(Path::new("."))).ok()?;
    Some(parent.join(path.file_name()?))
}
