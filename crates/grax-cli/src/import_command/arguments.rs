//! The arguments of `grax import`, parsed by hand as those of the other subcommands are.

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt as _;
use std::path::PathBuf;

use grax_import::{IndexName, Options, Skip};

pub(super) const USAGE: &str = "\
Usage: grax import <new-db> --nodes[=Label:Label]=<file>,... [options]
  --nodes[=L1:L2]=files          node files; the first one holds the header
  --relationships[=TYPE]=files   relationship files; the first one holds the header
  --index ':Label(property)'     an index to build
  --delimiter c  --array-delimiter c  --quote c      the marks of the files: , ; \"
  --threads n  --memory n[K|M|G]                     all cores, half of the memory
  --temp folder                  where the sort files go
  --no-space-check               go on where the estimate says there is no room
  --skip-duplicate-nodes         leave out nodes whose id an earlier node has
  --skip-bad-relationships       leave out relationships with an end that no node has
  --bad-tolerance n              the most rows left out before the import fails: 1000
  --report-file path             where they are listed: <new-db>.import-report
A file whose name holds a comma cannot be given.
";

/// One `--nodes` or `--relationships`.
#[derive(Debug, PartialEq)]
pub(super) struct Group {
    /// The labels, or the one type.
    pub(super) names: Vec<String>,
    pub(super) files: Vec<PathBuf>,
}

#[derive(Debug)]
pub(super) struct Command {
    pub(super) database: PathBuf,
    pub(super) nodes: Vec<Group>,
    pub(super) relationships: Vec<Group>,
    pub(super) indexes: Vec<IndexName>,
    pub(super) marks: Options,
    pub(super) threads: Option<usize>,
    pub(super) memory: Option<usize>,
    pub(super) temp: Option<PathBuf>,
    pub(super) space_check: bool,
    pub(super) skip: Option<Skip>,
}

pub(super) fn parse(args: Vec<OsString>) -> Result<Command, String> {
    let mut database = None;
    let (mut nodes, mut relationships, mut indexes) = (Vec::new(), Vec::new(), Vec::new());
    let mut marks = Options::default();
    let (mut threads, mut memory, mut temp) = (None, None, None);
    let mut space_check = true;
    let (mut duplicate_nodes, mut bad_relationships) = (false, false);
    let (mut tolerance, mut report) = (None, None);
    let mut given = Vec::new();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let bytes = arg.as_bytes();
        if !bytes.starts_with(b"-") {
            if database.replace(PathBuf::from(&arg)).is_some() {
                return Err("more than one database is named".to_owned());
            }
            continue;
        }
        let (name, joined) = match bytes.iter().position(|&b| b == b'=') {
            Some(at) => (&bytes[..at], Some(OsStr::from_bytes(&bytes[at + 1..]))),
            None => (bytes, None),
        };
        let name = String::from_utf8_lossy(name).into_owned();
        let flag = match &*name {
            "--no-space-check" => Some(&mut space_check),
            "--skip-duplicate-nodes" => Some(&mut duplicate_nodes),
            "--skip-bad-relationships" => Some(&mut bad_relationships),
            _ => None,
        };
        if let Some(flag) = flag.filter(|_| joined.is_none()) {
            // Each is off until given, but the check for room, which is on.
            *flag = name != "--no-space-check";
            continue;
        }
        let repeats = matches!(&*name, "--nodes" | "--relationships" | "--index");
        let single = matches!(
            &*name,
            "--delimiter"
                | "--array-delimiter"
                | "--quote"
                | "--threads"
                | "--memory"
                | "--temp"
                | "--bad-tolerance"
                | "--report-file"
        );
        if !repeats && !single {
            return Err(format!("unknown option {}", arg.to_string_lossy()));
        }
        if single && given.contains(&name) {
            return Err(format!("{name} is given twice"));
        }
        let value = joined.map(OsStr::to_owned).or_else(|| args.next());
        let value = value.ok_or_else(|| format!("{name} needs a value"))?;
        // Most likely the option that was meant to follow.
        if joined.is_none() && value.as_bytes().starts_with(b"--") {
            return Err(format!(
                "{name} needs a value; one that begins with -- is written {name}=value"
            ));
        }
        match &*name {
            "--nodes" => nodes.push(group(&name, &value)?),
            "--relationships" => {
                let group = group(&name, &value)?;
                if group.names.len() > 1 {
                    return Err(format!("{name} takes one type"));
                }
                relationships.push(group);
            }
            "--index" => indexes.push(index(text(&name, &value)?)?),
            "--delimiter" => marks.delimiter = mark(&name, &value)?,
            "--array-delimiter" => marks.array_delimiter = mark(&name, &value)?,
            "--quote" => marks.quote = mark(&name, &value)?,
            "--threads" => {
                let number = text(&name, &value)?.parse().ok().filter(|&n| n > 0);
                threads = Some(number.ok_or("--threads is a number above 0")?);
            }
            "--memory" => memory = Some(size(text(&name, &value)?)?),
            "--bad-tolerance" => tolerance = Some(rows(text(&name, &value)?)?),
            _ if value.is_empty() => return Err(format!("{name} needs a value")),
            "--report-file" => report = Some(PathBuf::from(value)),
            _ => temp = Some(PathBuf::from(value)),
        }
        given.push(name);
    }
    let database = database.filter(|path| !path.as_os_str().is_empty());
    let database = database.ok_or("no database is named")?;
    // `db/` is `db`: what is added to the name must go to its last part.
    let database: PathBuf = database.components().collect();
    if database.file_name().is_none() {
        return Err("the database path has no name".to_owned());
    }
    if nodes.is_empty() {
        return Err("no --nodes is given".to_owned());
    }
    let marks_used = [marks.delimiter, marks.array_delimiter, marks.quote];
    if (0..3).any(|at| marks_used[at] == marks_used[(at + 1) % 3]) {
        return Err("the delimiter, the array delimiter and the quote must differ".to_owned());
    }
    let skip = if duplicate_nodes || bad_relationships {
        let report = report.unwrap_or_else(|| {
            let mut name = database.clone().into_os_string();
            name.push(".import-report");
            name.into()
        });
        Some(Skip {
            duplicate_nodes,
            bad_relationships,
            tolerance: tolerance.unwrap_or(Skip::DEFAULT_TOLERANCE),
            report,
        })
    } else {
        // Given alone, either would seem to do something.
        let alone = match (tolerance, report) {
            (Some(_), _) => Some("--bad-tolerance"),
            (None, Some(_)) => Some("--report-file"),
            (None, None) => None,
        };
        if let Some(name) = alone {
            return Err(format!(
                "{name} is about rows that are left out: give --skip-bad-relationships or \
                 --skip-duplicate-nodes with it"
            ));
        }
        None
    };
    Ok(Command {
        database,
        nodes,
        relationships,
        indexes,
        marks,
        threads,
        memory,
        temp,
        space_check,
        skip,
    })
}

/// A number of rows that may be left out.
fn rows(value: &str) -> Result<u64, String> {
    let number = value.parse().ok().filter(|&n| n <= Skip::MOST);
    number.ok_or_else(|| {
        format!(
            "--bad-tolerance is a number from 0 to {}, not '{value}'",
            Skip::MOST
        )
    })
}

fn text<'a>(name: &str, value: &'a OsStr) -> Result<&'a str, String> {
    value
        .to_str()
        .ok_or_else(|| format!("the value of {name} is not valid UTF-8"))
}

/// `[names=]file,file`: the names are the text up to the first `=`, so a file whose name holds
/// one is given behind an empty one, as `==a=b.csv`.
fn group(name: &str, value: &OsStr) -> Result<Group, String> {
    let bytes = value.as_bytes();
    let (names, files) = match bytes.iter().position(|&b| b == b'=') {
        Some(at) => (&bytes[..at], &bytes[at + 1..]),
        None => (&bytes[..0], bytes),
    };
    let names = text(name, OsStr::from_bytes(names))?;
    let names: Vec<String> = match names.is_empty() {
        true => Vec::new(),
        false => names.split(':').map(str::to_owned).collect(),
    };
    if names.iter().any(String::is_empty) {
        return Err(format!("{name} has an empty name"));
    }
    let files = files.split(|&b| b == b',');
    let files: Vec<_> = files
        .map(|file| PathBuf::from(OsStr::from_bytes(file)))
        .collect();
    if files.iter().any(|file| file.as_os_str().is_empty()) {
        return Err(format!("{name} has an empty file name"));
    }
    Ok(Group { names, files })
}

/// `:Label(property)`.
fn index(value: &str) -> Result<IndexName, String> {
    let parts = value.strip_prefix(':').and_then(|rest| {
        let (label, rest) = rest.split_once('(')?;
        let property = rest.strip_suffix(')')?;
        (!label.is_empty() && !property.is_empty()).then_some((label, property))
    });
    let (label, property) =
        parts.ok_or_else(|| format!("--index is ':Label(property)', not '{value}'"))?;
    Ok(IndexName {
        label: label.to_owned(),
        property: property.to_owned(),
    })
}

/// One ASCII character other than a line end; `\t` for a tab.
fn mark(name: &str, value: &OsStr) -> Result<u8, String> {
    match value.as_bytes() {
        b"\\t" => Ok(b'\t'),
        &[mark] if mark.is_ascii() && mark != b'\r' && mark != b'\n' => Ok(mark),
        _ => Err(format!("{name} is one ASCII character")),
    }
}

/// A number of bytes, or of KiB, MiB or GiB.
fn size(value: &str) -> Result<usize, String> {
    let (number, shift) = match value.as_bytes().last() {
        Some(b'K' | b'k') => (&value[..value.len() - 1], 10),
        Some(b'M' | b'm') => (&value[..value.len() - 1], 20),
        Some(b'G' | b'g') => (&value[..value.len() - 1], 30),
        _ => (value, 0),
    };
    let bytes = number.parse::<usize>().ok().filter(|&n| n > 0);
    let bytes = bytes.and_then(|number| number.checked_mul(1 << shift));
    bytes.ok_or_else(|| format!("--memory is a number above 0 with K, M or G, not '{value}'"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(args: &[&str]) -> Result<Command, String> {
        parse(args.iter().map(OsString::from).collect())
    }

    #[test]
    fn options_are_read_in_both_forms_and_groups_keep_their_order() {
        let command = parsed(&[
            "--nodes=Person:Human=h.csv,p1.csv",
            "db",
            "--nodes",
            "titles.csv",
            "--nodes==a=b.csv",
            "--relationships=ACTED_IN=acted.csv",
            "--index",
            ":Title(tconst)",
            "--delimiter=\\t",
            "--array-delimiter",
            "|",
            "--memory=2G",
            "--threads",
            "3",
            "--no-space-check",
        ])
        .unwrap();
        let group = |names: &[&str], files: &[&str]| Group {
            names: names.iter().map(|&n| n.to_owned()).collect(),
            files: files.iter().map(PathBuf::from).collect(),
        };
        assert_eq!(
            command.nodes,
            [
                group(&["Person", "Human"], &["h.csv", "p1.csv"]),
                group(&[], &["titles.csv"]),
                group(&[], &["a=b.csv"]),
            ]
        );
        assert_eq!(
            command.relationships,
            [group(&["ACTED_IN"], &["acted.csv"])]
        );
        assert_eq!(command.indexes[0].property, "tconst");
        assert_eq!(command.database, PathBuf::from("db"));
        assert_eq!(command.marks.delimiter, b'\t');
        assert_eq!(command.marks.array_delimiter, b'|');
        assert_eq!((command.memory, command.threads), (Some(2 << 30), Some(3)));
        assert!(!command.space_check && command.temp.is_none() && command.skip.is_none());
    }

    #[test]
    fn what_may_be_left_out_has_limits_and_is_asked_for() {
        let with = |options: &[&str]| parsed(&[&["db", "--nodes=n.csv"], options].concat());
        let skip = with(&["--skip-duplicate-nodes"]).unwrap().skip.unwrap();
        let found = (skip.duplicate_nodes, skip.bad_relationships, skip.tolerance);
        assert_eq!(found, (true, false, 1000));
        assert_eq!(skip.report, PathBuf::from("db.import-report"));
        let all = [
            "--skip-bad-relationships",
            "--bad-tolerance=0",
            "--report-file",
            "r",
        ];
        let skip = with(&all).unwrap().skip.unwrap();
        assert_eq!((skip.bad_relationships, skip.tolerance), (true, 0));
        assert_eq!(skip.report, PathBuf::from("r"));
        for alone in ["--bad-tolerance=5", "--report-file=r"] {
            let refused = with(&[alone]).unwrap_err();
            assert!(refused.contains("--skip-bad-relationships"), "{refused}");
        }
        for wrong in ["10000001", "-1", "many"] {
            let option = format!("--bad-tolerance={wrong}");
            let refused = with(&["--skip-bad-relationships", &option]).unwrap_err();
            assert!(refused.contains("from 0 to 10000000"), "{refused}");
        }
    }
}
