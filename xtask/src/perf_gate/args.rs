//! `perf-gate` arguments: both invocation forms, parsed before any I/O.
//!
//! Form A, the hard-floor gate:
//! `perf-gate --baseline <name> --contract <path> --hard-floors <HF-1,...> --on-miss require-adr-amendment`.
//! Form B, the R-10 comparison: `perf-gate --r10 --before <dir> --after <dir>`.
//!
//! The first argument chooses the form: `--r10` selects form B, anything else is read as form A.
//! Every flag takes its value as the next argument; a flag given twice, a flag without a value, an
//! empty value or an unknown argument is a usage error. Paths are kept as given; they are resolved
//! against the repository root later, so nothing here touches the filesystem.

use std::fmt;

use super::evidence::EvidenceSubject;

/// The only baseline name the producer publishes durable evidence under. Accepting only it is a
/// reconstruction (M6 division §3): no historical rule text survives.
pub const BASELINE_NAME: &str = "p5";

/// The only `--on-miss` policy.
pub const ON_MISS_POLICY: &str = "require-adr-amendment";

/// One of the six hard floors of `spec/perf-contract.md` §1, in contract order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HardFloor {
    Hf1,
    Hf2,
    Hf3,
    Hf4,
    Hf5,
    Hf6,
}

impl HardFloor {
    pub const ALL: [HardFloor; 6] = [
        HardFloor::Hf1,
        HardFloor::Hf2,
        HardFloor::Hf3,
        HardFloor::Hf4,
        HardFloor::Hf5,
        HardFloor::Hf6,
    ];

    /// The contract identifier, `HF-1` .. `HF-6`.
    pub fn id(self) -> &'static str {
        match self {
            HardFloor::Hf1 => "HF-1",
            HardFloor::Hf2 => "HF-2",
            HardFloor::Hf3 => "HF-3",
            HardFloor::Hf4 => "HF-4",
            HardFloor::Hf5 => "HF-5",
            HardFloor::Hf6 => "HF-6",
        }
    }

    /// The evidence subject the producer records this floor's witness under.
    pub fn subject(self) -> EvidenceSubject {
        match self {
            HardFloor::Hf1 => EvidenceSubject::Hf1IndexedPointLookup,
            HardFloor::Hf2 => EvidenceSubject::Hf2OneHopExpansion,
            HardFloor::Hf3 => EvidenceSubject::Hf3BatchedIngestThroughput,
            HardFloor::Hf4 => EvidenceSubject::Hf4ImmediateCommitLatency,
            HardFloor::Hf5 => EvidenceSubject::Hf5EngineRssCeiling,
            HardFloor::Hf6 => EvidenceSubject::Hf6LargerThanCache,
        }
    }

    /// The hard floor a subject witnesses; `None` for the two canonical protocol subjects.
    pub fn of_subject(subject: EvidenceSubject) -> Option<HardFloor> {
        HardFloor::ALL
            .into_iter()
            .find(|floor| floor.subject() == subject)
    }

    fn parse(token: &str) -> Option<HardFloor> {
        HardFloor::ALL.into_iter().find(|floor| floor.id() == token)
    }
}

impl fmt::Display for HardFloor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.id())
    }
}

/// Form A's arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HardFloorArgs {
    /// The baseline name; always [`BASELINE_NAME`] once parsed.
    pub baseline: String,
    /// The contract path as given, resolved against the repository root later.
    pub contract: String,
    /// The requested floors, duplicate-free, in contract order.
    pub hard_floors: Vec<HardFloor>,
}

/// Form B's arguments: the two report directories as given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct R10Args {
    pub before: String,
    pub after: String,
}

/// One parsed invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Invocation {
    HardFloors(HardFloorArgs),
    R10(R10Args),
}

/// Why the arguments are not a valid invocation; every one exits 2 before any I/O.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsageError {
    MissingFlag(&'static str),
    MissingValue(&'static str),
    EmptyValue(&'static str),
    DuplicateFlag(&'static str),
    UnknownArgument(String),
    UnknownHardFloor(String),
    DuplicateHardFloor(HardFloor),
    BaselineNotAPlainName(String),
    UnsupportedBaseline(String),
    UnknownOnMissPolicy(String),
}

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UsageError::MissingFlag(flag) => write!(f, "missing required flag {flag}"),
            UsageError::MissingValue(flag) => write!(f, "{flag} needs a value"),
            UsageError::EmptyValue(flag) => write!(f, "{flag} has an empty value"),
            UsageError::DuplicateFlag(flag) => write!(f, "{flag} given more than once"),
            UsageError::UnknownArgument(arg) => write!(f, "unknown argument {arg:?}"),
            UsageError::UnknownHardFloor(token) => {
                write!(f, "unknown hard floor {token:?} (expected HF-1 .. HF-6)")
            }
            UsageError::DuplicateHardFloor(floor) => write!(f, "{floor} requested twice"),
            UsageError::BaselineNotAPlainName(name) => {
                write!(f, "--baseline {name:?} is not a single plain path component")
            }
            UsageError::UnsupportedBaseline(name) => write!(
                f,
                "--baseline {name:?} is not supported (only `{BASELINE_NAME}` carries durable evidence)"
            ),
            UsageError::UnknownOnMissPolicy(policy) => write!(
                f,
                "--on-miss {policy:?} is not supported (only `{ON_MISS_POLICY}`)"
            ),
        }
    }
}

/// Collect `--flag value` pairs for the named flags, in any order, each at most once.
fn flag_values<const N: usize>(
    args: &[String],
    flags: [&'static str; N],
) -> Result<[Option<String>; N], UsageError> {
    let mut values: [Option<String>; N] = std::array::from_fn(|_| None);
    let mut at = 0;
    while at < args.len() {
        let arg = &args[at];
        let Some(slot) = flags.iter().position(|flag| flag == arg) else {
            return Err(UsageError::UnknownArgument(arg.clone()));
        };
        let flag = flags[slot];
        let value = match args.get(at + 1) {
            Some(value) if !value.starts_with("--") => value,
            _ => return Err(UsageError::MissingValue(flag)),
        };
        if values[slot].is_some() {
            return Err(UsageError::DuplicateFlag(flag));
        }
        if value.is_empty() {
            return Err(UsageError::EmptyValue(flag));
        }
        values[slot] = Some(value.clone());
        at += 2;
    }
    Ok(values)
}

fn required(value: Option<String>, flag: &'static str) -> Result<String, UsageError> {
    value.ok_or(UsageError::MissingFlag(flag))
}

fn parse_hard_floors(value: &str) -> Result<Vec<HardFloor>, UsageError> {
    let mut floors = Vec::new();
    for token in value.split(',') {
        let floor = HardFloor::parse(token)
            .ok_or_else(|| UsageError::UnknownHardFloor(token.to_owned()))?;
        if floors.contains(&floor) {
            return Err(UsageError::DuplicateHardFloor(floor));
        }
        floors.push(floor);
    }
    floors.sort();
    Ok(floors)
}

fn parse_baseline(name: String) -> Result<String, UsageError> {
    let plain =
        !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', '\0']);
    if !plain {
        return Err(UsageError::BaselineNotAPlainName(name));
    }
    if name != BASELINE_NAME {
        return Err(UsageError::UnsupportedBaseline(name));
    }
    Ok(name)
}

/// Parse the arguments after `perf-gate`.
pub fn parse(args: &[String]) -> Result<Invocation, UsageError> {
    if args.first().is_some_and(|first| first == "--r10") {
        let [before, after] = flag_values(&args[1..], ["--before", "--after"])?;
        return Ok(Invocation::R10(R10Args {
            before: required(before, "--before")?,
            after: required(after, "--after")?,
        }));
    }
    let [baseline, contract, hard_floors, on_miss] = flag_values(
        args,
        ["--baseline", "--contract", "--hard-floors", "--on-miss"],
    )?;
    let baseline = parse_baseline(required(baseline, "--baseline")?)?;
    let contract = required(contract, "--contract")?;
    let hard_floors = parse_hard_floors(&required(hard_floors, "--hard-floors")?)?;
    let on_miss = required(on_miss, "--on-miss")?;
    if on_miss != ON_MISS_POLICY {
        return Err(UsageError::UnknownOnMissPolicy(on_miss));
    }
    Ok(Invocation::HardFloors(HardFloorArgs {
        baseline,
        contract,
        hard_floors,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    fn form_a() -> Vec<String> {
        args(&[
            "--baseline",
            "p5",
            "--contract",
            "spec/perf-contract.md",
            "--hard-floors",
            "HF-1,HF-2,HF-3,HF-4,HF-5,HF-6",
            "--on-miss",
            "require-adr-amendment",
        ])
    }

    /// `form_a` with the value of `flag` replaced, or the pair removed when `value` is `None`.
    fn form_a_with(flag: &str, value: Option<&str>) -> Vec<String> {
        let mut items = form_a();
        let at = items.iter().position(|item| item == flag).expect("flag");
        match value {
            Some(value) => items[at + 1] = value.to_owned(),
            None => {
                items.drain(at..at + 2);
            }
        }
        items
    }

    #[test]
    fn form_a_parses_in_any_flag_order_and_sorts_the_floors() {
        let expected = Invocation::HardFloors(HardFloorArgs {
            baseline: "p5".to_owned(),
            contract: "spec/perf-contract.md".to_owned(),
            hard_floors: HardFloor::ALL.to_vec(),
        });
        assert_eq!(parse(&form_a()), Ok(expected));
        let reordered = args(&[
            "--on-miss",
            "require-adr-amendment",
            "--hard-floors",
            "HF-5,HF-2",
            "--contract",
            "c.md",
            "--baseline",
            "p5",
        ]);
        let Ok(Invocation::HardFloors(parsed)) = parse(&reordered) else {
            panic!("reordered flags parse");
        };
        assert_eq!(parsed.hard_floors, [HardFloor::Hf2, HardFloor::Hf5]);
        assert_eq!(parsed.contract, "c.md");
    }

    #[test]
    fn form_a_rejects_each_missing_empty_duplicated_or_unknown_flag() {
        for flag in ["--baseline", "--contract", "--hard-floors", "--on-miss"] {
            let flag_static = ["--baseline", "--contract", "--hard-floors", "--on-miss"]
                .into_iter()
                .find(|candidate| *candidate == flag)
                .expect("known flag");
            assert_eq!(
                parse(&form_a_with(flag, None)),
                Err(UsageError::MissingFlag(flag_static)),
                "{flag} missing"
            );
            assert_eq!(
                parse(&form_a_with(flag, Some(""))),
                Err(UsageError::EmptyValue(flag_static)),
                "{flag} empty"
            );
            let mut duplicated = form_a();
            duplicated.extend(args(&[flag, "x"]));
            assert_eq!(
                parse(&duplicated),
                Err(UsageError::DuplicateFlag(flag_static)),
                "{flag} duplicated"
            );
            let mut trailing = form_a_with(flag, None);
            trailing.push(flag.to_owned());
            assert_eq!(
                parse(&trailing),
                Err(UsageError::MissingValue(flag_static)),
                "{flag} without a value"
            );
        }
        let mut unknown = form_a();
        unknown.push("--verbose".to_owned());
        assert_eq!(
            parse(&unknown),
            Err(UsageError::UnknownArgument("--verbose".to_owned()))
        );
        let mut positional = form_a();
        positional.insert(0, "extra".to_owned());
        assert_eq!(
            parse(&positional),
            Err(UsageError::UnknownArgument("extra".to_owned()))
        );
        // A flag's value may not be another flag.
        assert_eq!(
            parse(&form_a_with("--baseline", Some("--contract"))),
            Err(UsageError::MissingValue("--baseline"))
        );
        assert_eq!(parse(&[]), Err(UsageError::MissingFlag("--baseline")));
        // `--r10` is only a form selector in first position.
        let mut late_r10 = form_a();
        late_r10.push("--r10".to_owned());
        assert_eq!(
            parse(&late_r10),
            Err(UsageError::UnknownArgument("--r10".to_owned()))
        );
    }

    #[test]
    fn hard_floors_reject_an_empty_token_a_duplicate_and_an_unknown_id() {
        for (value, expected) in [
            ("HF-1,", UsageError::UnknownHardFloor(String::new())),
            (",HF-1", UsageError::UnknownHardFloor(String::new())),
            ("HF-1,,HF-2", UsageError::UnknownHardFloor(String::new())),
            ("HF-1,HF-1", UsageError::DuplicateHardFloor(HardFloor::Hf1)),
            ("HF-7", UsageError::UnknownHardFloor("HF-7".to_owned())),
            ("hf-1", UsageError::UnknownHardFloor("hf-1".to_owned())),
            ("HF-1 ", UsageError::UnknownHardFloor("HF-1 ".to_owned())),
        ] {
            assert_eq!(
                parse(&form_a_with("--hard-floors", Some(value))),
                Err(expected),
                "{value:?}"
            );
        }
    }

    #[test]
    fn baseline_must_be_the_plain_name_p5() {
        for name in [
            ".", "..", "../p5", "p5/..", "a/p5", "a\\p5", "/p5", "p\u{0}5",
        ] {
            assert_eq!(
                parse(&form_a_with("--baseline", Some(name))),
                Err(UsageError::BaselineNotAPlainName(name.to_owned())),
                "{name:?}"
            );
        }
        for name in ["p4", "P5", "p5.json", "main"] {
            assert_eq!(
                parse(&form_a_with("--baseline", Some(name))),
                Err(UsageError::UnsupportedBaseline(name.to_owned())),
                "{name:?}"
            );
        }
    }

    #[test]
    fn user_text_with_a_line_break_still_renders_one_diagnostic_line() {
        for (flag, value) in [
            ("--baseline", "a\nb"),
            ("--hard-floors", "HF-1\nHF-2"),
            ("--on-miss", "warn\n"),
        ] {
            let error = parse(&form_a_with(flag, Some(value))).expect_err(value);
            let text = error.to_string();
            assert!(!text.contains('\n'), "{flag}: {text}");
        }
    }

    #[test]
    fn on_miss_accepts_only_the_amendment_policy() {
        for policy in ["warn", "require-adr-amendment ", "REQUIRE-ADR-AMENDMENT"] {
            assert_eq!(
                parse(&form_a_with("--on-miss", Some(policy))),
                Err(UsageError::UnknownOnMissPolicy(policy.to_owned())),
                "{policy:?}"
            );
        }
    }

    #[test]
    fn form_b_parses_and_rejects_missing_duplicate_and_foreign_flags() {
        let parsed = parse(&args(&["--r10", "--before", "b", "--after", "a"]));
        assert_eq!(
            parsed,
            Ok(Invocation::R10(R10Args {
                before: "b".to_owned(),
                after: "a".to_owned(),
            }))
        );
        let reordered = parse(&args(&["--r10", "--after", "a", "--before", "b"]));
        assert_eq!(reordered, parsed);
        assert_eq!(
            parse(&args(&["--r10", "--after", "a"])),
            Err(UsageError::MissingFlag("--before"))
        );
        assert_eq!(
            parse(&args(&["--r10", "--before", "b"])),
            Err(UsageError::MissingFlag("--after"))
        );
        assert_eq!(
            parse(&args(&["--r10"])),
            Err(UsageError::MissingFlag("--before"))
        );
        assert_eq!(
            parse(&args(&[
                "--r10", "--before", "b", "--before", "c", "--after", "a"
            ])),
            Err(UsageError::DuplicateFlag("--before"))
        );
        assert_eq!(
            parse(&args(&["--r10", "--before", "", "--after", "a"])),
            Err(UsageError::EmptyValue("--before"))
        );
        assert_eq!(
            parse(&args(&["--r10", "--before", "b", "--after"])),
            Err(UsageError::MissingValue("--after"))
        );
        assert_eq!(
            parse(&args(&[
                "--r10",
                "--before",
                "b",
                "--after",
                "a",
                "--baseline",
                "p5"
            ])),
            Err(UsageError::UnknownArgument("--baseline".to_owned()))
        );
        assert_eq!(
            parse(&args(&["--r10", "--r10", "--before", "b", "--after", "a"])),
            Err(UsageError::UnknownArgument("--r10".to_owned()))
        );
    }

    #[test]
    fn hard_floor_subjects_round_trip_and_canonical_subjects_have_none() {
        for floor in HardFloor::ALL {
            assert_eq!(HardFloor::of_subject(floor.subject()), Some(floor));
            assert_eq!(floor.to_string(), floor.id());
        }
        assert_eq!(
            HardFloor::of_subject(EvidenceSubject::ProtocolOverhead),
            None
        );
        assert_eq!(
            HardFloor::of_subject(EvidenceSubject::ReadExecutorScaling),
            None
        );
    }

    #[test]
    fn every_usage_error_renders_one_line() {
        let errors = [
            UsageError::MissingFlag("--baseline"),
            UsageError::MissingValue("--baseline"),
            UsageError::EmptyValue("--baseline"),
            UsageError::DuplicateFlag("--baseline"),
            UsageError::UnknownArgument("x".to_owned()),
            UsageError::UnknownHardFloor("HF-7".to_owned()),
            UsageError::DuplicateHardFloor(HardFloor::Hf1),
            UsageError::BaselineNotAPlainName("..".to_owned()),
            UsageError::UnsupportedBaseline("p4".to_owned()),
            UsageError::UnknownOnMissPolicy("warn".to_owned()),
            UsageError::UnknownArgument("a\nb".to_owned()),
            UsageError::UnknownHardFloor("HF-1\r\nHF-2".to_owned()),
            UsageError::BaselineNotAPlainName("a/\nb".to_owned()),
            UsageError::UnsupportedBaseline("a\nb".to_owned()),
            UsageError::UnknownOnMissPolicy("warn\n".to_owned()),
        ];
        for error in errors {
            let text = error.to_string();
            assert!(
                !text.is_empty() && !text.contains(['\n', '\r']),
                "{error:?}: {text}"
            );
        }
    }
}
