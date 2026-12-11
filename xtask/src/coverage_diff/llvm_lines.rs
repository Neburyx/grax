//! S15: per-line coverage of an llvm-cov JSON export, computed from each file's `segments` the way
//! llvm's `LineCoverageIterator` / `LineCoverageStats` do (the definition behind lcov `DA`
//! records). The per-file `summary` is not used: it sums per-function line counts.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::Value;

use super::path_identity::RepoPath;

/// `[line, col, count, has_count, is_region_entry, is_gap_region]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Segment {
    pub line: u32,
    pub col: u32,
    pub count: u64,
    pub has_count: bool,
    pub is_region_entry: bool,
    pub is_gap_region: bool,
}

impl Segment {
    fn starts_region(&self) -> bool {
        !self.is_gap_region && self.has_count && self.is_region_entry
    }

    fn parse(value: &Value) -> Result<Self, String> {
        let malformed = || format!("malformed segment {value}");
        let fields = value.as_array().ok_or_else(malformed)?;
        if fields.len() < 6 {
            return Err(malformed());
        }
        let number = |at: usize| fields[at].as_u64().ok_or_else(malformed);
        let flag = |at: usize| fields[at].as_bool().ok_or_else(malformed);
        Ok(Self {
            line: u32::try_from(number(0)?).map_err(|_| malformed())?,
            col: u32::try_from(number(1)?).map_err(|_| malformed())?,
            count: number(2)?,
            has_count: flag(3)?,
            is_region_entry: flag(4)?,
            is_gap_region: flag(5)?,
        })
    }
}

/// Every mapped line and its execution count; unmapped lines (comments, blank lines, skipped
/// regions) are absent.
pub fn line_counts(segments: &[Segment]) -> BTreeMap<u32, u64> {
    let mut counts = BTreeMap::new();
    let Some(first) = segments.first() else {
        return counts;
    };
    let mut next = 0;
    let mut line = first.line;
    let mut wrapped: Option<&Segment> = None;
    let mut on_line: Vec<&Segment> = Vec::new();
    while next < segments.len() {
        if let Some(last) = on_line.last() {
            wrapped = Some(last);
        }
        on_line.clear();
        while next < segments.len() && segments[next].line == line {
            on_line.push(&segments[next]);
            next += 1;
        }
        let starts = on_line.iter().filter(|s| s.starts_region()).count();
        let skipped = on_line
            .first()
            .is_some_and(|s| !s.has_count && s.is_region_entry);
        let mapped = !skipped && (wrapped.is_some_and(|w| w.has_count) || starts > 0)
            // llvm 20: any region entry with a count on the line maps it, gaps and skips aside.
            || on_line.iter().any(|s| s.is_region_entry && s.has_count);
        if mapped {
            let mut count = wrapped.map_or(0, |w| w.count);
            for segment in on_line.iter().filter(|s| s.starts_region()) {
                count = count.max(segment.count);
            }
            counts.insert(line, count);
        }
        line += 1;
    }
    counts
}

/// The line counts of every export file under `root`, by repository path. Files outside the root
/// (dependencies, the standard library) are skipped.
pub fn export_lines(
    export: &Value,
    root: &Path,
) -> Result<BTreeMap<RepoPath, BTreeMap<u32, u64>>, String> {
    let files = match export
        .get("data")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
    {
        Some([only]) => only
            .get("files")
            .and_then(Value::as_array)
            .ok_or("export `data[0].files` is not an array")?,
        _ => return Err("export `data` is not a one-element array".to_owned()),
    };
    let mut out = BTreeMap::new();
    for file in files {
        let name = file
            .get("filename")
            .and_then(Value::as_str)
            .ok_or("an export file has no `filename`")?;
        let Some(path) = RepoPath::from_export(name, root) else {
            continue;
        };
        let raw = file
            .get("segments")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("`{name}` has no `segments` array (a summary-only export?)"))?;
        let segments = raw
            .iter()
            .map(Segment::parse)
            .collect::<Result<Vec<_>, _>>()?;
        if segments
            .windows(2)
            .any(|pair| (pair[0].line, pair[0].col) > (pair[1].line, pair[1].col))
        {
            return Err(format!("`{name}` has unsorted segments"));
        }
        if out.insert(path, line_counts(&segments)).is_some() {
            return Err(format!("`{name}` appears twice in the export"));
        }
    }
    Ok(out)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub(crate) fn seg(line: u32, col: u32, count: u64, flags: (bool, bool, bool)) -> Value {
        json!([line, col, count, flags.0, flags.1, flags.2])
    }

    /// A region entry with a count.
    pub(crate) const ENTRY: (bool, bool, bool) = (true, true, false);
    /// The end of a region: no count, not an entry.
    pub(crate) const END: (bool, bool, bool) = (false, false, false);
    const GAP: (bool, bool, bool) = (true, true, true);
    const SKIPPED: (bool, bool, bool) = (false, true, false);

    fn counts(segments: &[Value]) -> Vec<(u32, u64)> {
        let parsed: Vec<Segment> = segments
            .iter()
            .map(|s| Segment::parse(s).expect("segment"))
            .collect();
        line_counts(&parsed).into_iter().collect()
    }

    #[test]
    fn line_counts_follow_llvm() {
        // fn body lines 1-4 executed 5 times; an inner region on line 3 executed twice.
        let body = [
            seg(1, 1, 5, ENTRY),
            seg(3, 5, 2, ENTRY),
            seg(3, 9, 5, (true, false, false)),
            seg(4, 2, 0, END),
        ];
        assert_eq!(counts(&body), [(1, 5), (2, 5), (3, 5), (4, 5)]);
        // Two regions starting on one line take the maximum; the wrapped count is the floor.
        let two = [
            seg(1, 1, 0, ENTRY),
            seg(2, 1, 3, ENTRY),
            seg(2, 8, 7, ENTRY),
            seg(2, 12, 0, END),
        ];
        assert_eq!(counts(&two), [(1, 0), (2, 7)]);
        // A gap region does not start a region; a line inside the gap inherits the wrapped count.
        let gap = [seg(1, 1, 4, ENTRY), seg(1, 10, 0, GAP), seg(3, 1, 0, END)];
        assert_eq!(counts(&gap), [(1, 4), (2, 0), (3, 0)]);
        // A skipped region (no count, region entry) leaves its first line unmapped, and the
        // following lines wrap a segment without a count.
        let skipped = [
            seg(1, 1, 0, SKIPPED),
            seg(3, 1, 0, END),
            seg(5, 1, 1, ENTRY),
            seg(5, 4, 0, END),
        ];
        assert_eq!(counts(&skipped), [(5, 1)]);
        // A skipped region and a counted region starting on one line: the counted entry maps it.
        let both = [
            seg(2, 1, 0, SKIPPED),
            seg(2, 5, 3, ENTRY),
            seg(2, 9, 0, END),
        ];
        assert_eq!(counts(&both), [(2, 3)]);
        // A counted gap entry maps its line at the wrapped count (no count wrapped: 0).
        let gap_entry = [seg(1, 1, 0, END), seg(2, 1, 7, GAP), seg(2, 9, 0, END)];
        assert_eq!(counts(&gap_entry), [(2, 0)]);
        assert_eq!(counts(&[]), []);
    }

    fn export(files: Vec<Value>) -> Value {
        json!({ "data": [ { "files": files } ] })
    }

    fn file(name: &str, segments: Vec<Value>) -> Value {
        json!({ "filename": name, "segments": segments })
    }

    #[test]
    fn export_lines_fail_closed() {
        let root = Path::new("/work/repo");
        let good = export(vec![
            file(
                "/work/repo/crates/grax/src/lib.rs",
                vec![seg(1, 1, 1, ENTRY), seg(2, 1, 0, END)],
            ),
            file(
                "/home/u/.cargo/registry/src/x/lib.rs",
                vec![json!("ignored")],
            ),
        ]);
        let lines = export_lines(&good, root).expect("lines");
        assert_eq!(lines.len(), 1);
        assert_eq!(
            lines[&RepoPath::parse("crates/grax/src/lib.rs").expect("path")]
                .iter()
                .map(|(l, c)| (*l, *c))
                .collect::<Vec<_>>(),
            [(1, 1), (2, 1)]
        );
        let name = "/work/repo/crates/grax/src/lib.rs";
        for (bad, why) in [
            (json!({ "data": [] }), "one-element"),
            (json!({ "data": [ {}, {} ] }), "one-element"),
            (json!({ "data": [ { "files": {} } ] }), "not an array"),
            (export(vec![json!({ "segments": [] })]), "no `filename`"),
            (export(vec![json!({ "filename": name })]), "no `segments`"),
            (
                export(vec![file(name, vec![json!([1, 1, 1, true, true])])]),
                "malformed segment",
            ),
            (
                export(vec![file(name, vec![json!([1, 1, -1, true, true, false])])]),
                "malformed segment",
            ),
            (
                export(vec![file(
                    name,
                    vec![seg(2, 1, 1, ENTRY), seg(1, 1, 0, END)],
                )]),
                "unsorted",
            ),
            (
                export(vec![file(name, vec![]), file(name, vec![])]),
                "twice",
            ),
        ] {
            let error = export_lines(&bad, root).expect_err(why);
            assert!(error.contains(why), "{why}: {error}");
        }
    }
}
