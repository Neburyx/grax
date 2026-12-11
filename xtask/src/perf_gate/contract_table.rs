//! Contract ingress: the hard-floor rows of `spec/perf-contract.md` §1.
//!
//! The section is the one whose heading is exactly `## 1.` followed by a space (so `## 1.1` or `## 10.`
//! never match), and it ends at the next `#` or `##` heading. Inside it, a table row is a line starting
//! with `|`; a row whose first cell is a hard-floor id (`HF-1` .. `HF-6`) is a contract row. Its second
//! cell is the property and its third the floor expression, which the per-kind parsers read. Rows
//! anywhere else in the document are ignored. A duplicated contract row is ambiguous and rejected;
//! a requested floor with no row is rejected.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

use super::args::HardFloor;

/// One contract row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractRow {
    pub floor: HardFloor,
    pub property: String,
    /// The floor cell as written, emphasis included.
    pub floor_text: String,
}

/// The contract rows of §1, keyed by floor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractTable {
    rows: BTreeMap<HardFloor, ContractRow>,
}

impl ContractTable {
    pub fn row(&self, floor: HardFloor) -> Option<&ContractRow> {
        self.rows.get(&floor)
    }
}

/// Why the contract cannot be read for the requested floors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContractError {
    Unreadable { path: String, why: String },
    MissingSection,
    MalformedRow(String),
    DuplicateRow(HardFloor),
    MissingRow(HardFloor),
}

impl fmt::Display for ContractError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ContractError::Unreadable { path, why } => {
                write!(f, "cannot read the contract {path:?}: {why:?}")
            }
            ContractError::MissingSection => {
                write!(f, "the contract has no `## 1.` hard-floor section")
            }
            ContractError::MalformedRow(line) => {
                write!(f, "malformed hard-floor row in the contract: {line:?}")
            }
            ContractError::DuplicateRow(floor) => {
                write!(f, "the contract lists {floor} more than once")
            }
            ContractError::MissingRow(floor) => write!(f, "the contract has no {floor} row"),
        }
    }
}

fn is_section_heading(line: &str) -> bool {
    line == "## 1." || line.starts_with("## 1. ")
}

fn ends_section(line: &str) -> bool {
    line.starts_with("# ") || line.starts_with("## ")
}

/// The trimmed cells of a `|`-delimited table row.
fn cells(line: &str) -> Vec<&str> {
    let inner = line.trim().trim_start_matches('|');
    let inner = inner.strip_suffix('|').unwrap_or(inner);
    inner.split('|').map(str::trim).collect()
}

/// Parse §1 and require a row for every requested floor.
pub fn parse(text: &str, requested: &[HardFloor]) -> Result<ContractTable, ContractError> {
    let mut lines = text.lines();
    if !lines.by_ref().any(is_section_heading) {
        return Err(ContractError::MissingSection);
    }
    let mut rows = BTreeMap::new();
    for line in lines.take_while(|line| !ends_section(line)) {
        if !line.trim_start().starts_with('|') {
            continue;
        }
        let cells = cells(line);
        let Some(floor) = HardFloor::ALL
            .into_iter()
            .find(|floor| cells.first() == Some(&floor.id()))
        else {
            continue;
        };
        let (Some(property), Some(floor_text)) = (cells.get(1), cells.get(2)) else {
            return Err(ContractError::MalformedRow(line.to_owned()));
        };
        if property.is_empty() || floor_text.is_empty() {
            return Err(ContractError::MalformedRow(line.to_owned()));
        }
        let row = ContractRow {
            floor,
            property: (*property).to_owned(),
            floor_text: (*floor_text).to_owned(),
        };
        if rows.insert(floor, row).is_some() {
            return Err(ContractError::DuplicateRow(floor));
        }
    }
    for floor in requested {
        if !rows.contains_key(floor) {
            return Err(ContractError::MissingRow(*floor));
        }
    }
    Ok(ContractTable { rows })
}

/// Read the contract at `root.join(path)` and parse it.
pub fn load(
    root: &Path,
    path: &str,
    requested: &[HardFloor],
) -> Result<ContractTable, ContractError> {
    let text =
        std::fs::read_to_string(root.join(path)).map_err(|error| ContractError::Unreadable {
            path: path.to_owned(),
            why: error.to_string(),
        })?;
    parse(&text, requested)
}

/// Strip markdown emphasis (`*` and `_`) from a floor cell before an expression parser reads it.
pub fn strip_emphasis(text: &str) -> String {
    text.chars().filter(|c| !matches!(c, '*' | '_')).collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::feature_policy::workspace_root;

    pub(crate) const SPEC: &str = "spec/perf-contract.md";

    pub(crate) fn table(rows: &str) -> String {
        format!(
            "# Contract\n\n## 1. Hard floors\n\n| # | Workload | Hard floor | Notes |\n|---|---|---|---|\n{rows}\n## 2. Next\n"
        )
    }

    #[test]
    fn the_real_spec_has_every_hard_floor_row() {
        let table = load(&workspace_root(), SPEC, &HardFloor::ALL).expect("the real spec parses");
        let hf1 = table.row(HardFloor::Hf1).expect("HF-1");
        assert_eq!(hf1.property, "Point lookup by index, hot");
        assert!(
            hf1.floor_text.starts_with("**p99 < 1 ms**"),
            "{}",
            hf1.floor_text
        );
        assert!(table
            .row(HardFloor::Hf3)
            .expect("HF-3")
            .floor_text
            .starts_with("**≥ 50,000 edges/sec**"));
        for floor in HardFloor::ALL {
            assert!(table.row(floor).is_some(), "{floor}");
        }
    }

    #[test]
    fn only_the_exact_section_one_counts() {
        let rows = "| HF-1 | lookup | **p99 < 1 ms** | n |\n";
        assert_eq!(
            parse(&format!("## 1.1 Sub\n{rows}"), &[HardFloor::Hf1]),
            Err(ContractError::MissingSection)
        );
        assert_eq!(
            parse(&format!("## 10. Later\n{rows}"), &[HardFloor::Hf1]),
            Err(ContractError::MissingSection)
        );
        assert_eq!(
            parse("no headings", &[]),
            Err(ContractError::MissingSection)
        );
        // A row after the section ends does not count.
        assert_eq!(
            parse(
                &format!("## 1. Floors\n\n## 2. Other\n{rows}"),
                &[HardFloor::Hf1]
            ),
            Err(ContractError::MissingRow(HardFloor::Hf1))
        );
        // A `###` subsection stays inside §1.
        assert!(parse(
            &format!("## 1. Floors\n### Detail\n{rows}"),
            &[HardFloor::Hf1]
        )
        .is_ok());
        assert!(parse(&format!("## 1.\n{rows}"), &[HardFloor::Hf1]).is_ok());
    }

    #[test]
    fn a_missing_requested_row_a_duplicate_and_a_malformed_row_are_rejected() {
        let one = table("| HF-1 | lookup | **p99 < 1 ms** | n |");
        assert_eq!(
            parse(&one, &[HardFloor::Hf1, HardFloor::Hf2]),
            Err(ContractError::MissingRow(HardFloor::Hf2))
        );
        assert!(parse(&one, &[HardFloor::Hf1]).is_ok());
        let duplicate =
            table("| HF-1 | a | **p99 < 1 ms** | n |\n| HF-1 | b | **p99 < 2 ms** | n |");
        assert_eq!(
            parse(&duplicate, &[HardFloor::Hf1]),
            Err(ContractError::DuplicateRow(HardFloor::Hf1))
        );
        for row in [
            "| HF-2 | only a property |",
            "| HF-2 |  | **p99 < 2 ms** |",
            "| HF-2 | p |  | n |",
        ] {
            assert_eq!(
                parse(&table(row), &[]),
                Err(ContractError::MalformedRow(row.to_owned())),
                "{row}"
            );
        }
        // Lines that are not hard-floor rows are ignored.
        assert!(parse(
            &table("| HF-7 | x | y | z |\nprose HF-1\n| hf-1 | x | y |"),
            &[]
        )
        .is_ok());
    }

    #[test]
    fn an_unreadable_contract_is_reported() {
        let error = load(&workspace_root(), "spec/absent-contract.md", &[]).expect_err("absent");
        assert!(matches!(error, ContractError::Unreadable { .. }));
        assert!(!error.to_string().contains('\n'));
    }

    #[test]
    fn emphasis_is_stripped() {
        assert_eq!(strip_emphasis("**p99 < 1 ms** (x)"), "p99 < 1 ms (x)");
        assert_eq!(strip_emphasis("_≥ 5 edges/sec_"), "≥ 5 edges/sec");
    }
}
