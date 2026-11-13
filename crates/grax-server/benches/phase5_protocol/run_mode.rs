//! The Phase 5 Slice 21c run-provenance classifier.
//!
//! Classifies a benchmark invocation as an ordinary developer smoke run or a named-baseline run,
//! without ever deciding a performance floor's pass/fail state (that is 21e/21h's job). A default
//! invocation (no arguments), a missing Cargo `--bench` marker, any of [`OVERRIDE_FLAGS`], or a
//! positional Criterion `FILTER` is always non-authoritative, regardless of any other argument present
//! — see [`RunMode::DeveloperSmoke`] and
//! [`RunMode::is_p5_dedicated_host_candidate`].

/// The one explicit environment-variable acknowledgment a dedicated-host `p5` run must carry. Matches
/// this crate's `GRAX_`-prefixed environment-variable convention (`grax-storage`/`grax`'s crash-recovery
/// tests). Must be the EXACT string `"1"` — never an ambient/loosely-matched truthy spelling — per
/// ADR-070's "never auto-grab...as a default" posture.
pub(crate) const DEDICATED_HOST_ENV_VAR: &str = "GRAX_BENCH_DEDICATED_HOST";

/// Every Criterion flag whose presence means no genuine, analyzed, saved measurement can occur, or
/// whose disqualification is required by this sub-slice's own acceptance text — so `classify_run_mode`
/// treats each identically: an unconditional override to [`RunMode::DeveloperSmoke`], regardless of any
/// `--save-baseline` also present. None of these conflict with `--save-baseline` at the Criterion CLI
/// level (confirmed against `criterion-0.5.1/src/lib.rs`'s own `clap` argument definitions), so a real
/// invocation combining any of them with `--save-baseline p5` is possible and must still classify as
/// non-authoritative:
///
/// - `--test` (`Mode::Test`): runs each benchmark once for correctness, explicitly does no analysis.
/// - `--quick`: still a REAL, analyzed, saved measurement (`Mode::Benchmark` with `quick_mode = true`)
///   — disqualified anyway because the sub-slice's own acceptance text names "quick" explicitly as
///   never-authoritative, independent of whether Criterion's own mode classification would otherwise
///   permit it.
/// - `--list` (`Mode::List`): only enumerates benchmark names; never reaches the measurement/save path.
/// - `--profile-time` (`Mode::Profile`, also accepted as the attached `--profile-time=<seconds>` form —
///   `classify_run_mode` matches either): iterates "doing no analysis and without storing the results"
///   (Criterion's own `clap` help text) — explicitly a non-measuring mode.
/// - `--ignored`: installs `BenchmarkFilter::RejectAll`, so every benchmark is skipped regardless of
///   mode — structurally measures nothing.
pub(crate) const OVERRIDE_FLAGS: [&str; 5] =
    ["--test", "--quick", "--list", "--profile-time", "--ignored"];

/// Whether `arg` is (or attaches a value to) one of [`OVERRIDE_FLAGS`]. `clap` (Criterion's CLI parser)
/// accepts a value-taking flag as either `--flag value` (a separate following argument, already handled
/// by the plain equality check) or `--flag=value` (one attached argument) — `--profile-time` is the one
/// `OVERRIDE_FLAGS` entry that takes a value, so this must also recognize `--profile-time=5`.
fn is_override_flag(arg: &str) -> bool {
    OVERRIDE_FLAGS
        .iter()
        .any(|flag| arg == *flag || (arg.starts_with(flag) && arg[flag.len()..].starts_with('=')))
}

/// The prefix of `args` `clap` would actually parse as options/flags. Criterion defines a positional
/// `FILTER` argument (`Arg::new("FILTER").index(1)`), and `clap`'s standard convention treats a bare
/// `--` as the end-of-options marker: every token AT OR AFTER the first `--` is positional filter text,
/// never a flag or a flag's value. A flag placed after `--` (e.g. `--save-baseline p5 -- --bench`)
/// is therefore NEVER seen by Criterion as that flag — it is only literal text handed to `FILTER` — so
/// every flag/option check in this module must be scoped to this prefix, or such a placement could be
/// misclassified as flag-present when Criterion itself would parse it as absent.
fn option_prefix(args: &[String]) -> &[String] {
    match args.iter().position(|a| a == "--") {
        Some(end_of_options) => &args[..end_of_options],
        None => args,
    }
}

/// Every Criterion LONG option that consumes a separate following argument as its value.
///
/// Transcribed from `criterion-0.5.1/src/lib.rs`'s own `clap` definitions: every `Arg::new(..)` in its
/// CLI block that does NOT declare `num_args(0)` (the value-less flags), excluding the positional
/// `FILTER`, and including `--colour`, the hidden `.alias("colour")` on `--color` (round-1 review
/// finding — omitting an alias makes a legitimate unfiltered run's option VALUE look like a filter).
///
/// Needed by [`has_filter`] to tell a POSITIONAL argument from a flag's VALUE. Without it,
/// `--measurement-time 30` would look like a flag followed by the "filter" `30`, and every legitimate
/// tuned `p5` run would be wrongly disqualified.
pub(crate) const LONG_VALUE_TAKING_OPTIONS: [&str; 17] = [
    "--color",
    "--colour",
    "--save-baseline",
    "--baseline",
    "--baseline-lenient",
    "--format",
    "--profile-time",
    "--load-baseline",
    "--sample-size",
    "--warm-up-time",
    "--measurement-time",
    "--nresamples",
    "--noise-threshold",
    "--confidence-level",
    "--significance-level",
    "--plotting-backend",
    "--output-format",
];

/// Every Criterion SHORT option that takes a value: `-c` (`--color`), `-s` (`--save-baseline`), and
/// `-b` (`--baseline`). Held as bare characters, not `-x` tokens, because `clap` permits short options
/// to be GROUPED into a single argument (round-1 review finding): in `-vc never`, `-v` is a value-less
/// flag and `-c` still consumes `never`, so an exact whole-token lookup would miss it.
const SHORT_VALUE_TAKING_OPTIONS: [char; 3] = ['c', 's', 'b'];

/// Whether a SHORT-option token (`-v`, `-vc`, `-cnever`, ...) consumes the NEXT argument as a value.
///
/// `clap` walks the grouped shorts left to right; the first value-taking one takes the REST of the
/// token as its value if any characters remain (`-cnever`), and otherwise consumes the following
/// argument (`-vc never`). A group containing no value-taking short consumes nothing.
fn short_group_consumes_next_argument(arg: &str) -> bool {
    let mut shorts = arg.chars().skip(1).peekable();
    while let Some(short) = shorts.next() {
        if SHORT_VALUE_TAKING_OPTIONS.contains(&short) {
            // Characters remain, so they ARE the value; nothing following is consumed.
            return shorts.peek().is_none();
        }
    }
    false
}

/// Whether this invocation supplies Criterion's positional `FILTER`, which restricts the run to the
/// benchmarks whose IDs match it.
///
/// A filtered run cannot be authoritative: Criterion's official measurement group then runs for only
/// SOME benchmarks, while every producer still executes and would still durably publish, making a
/// partial run's evidence indistinguishable from a complete run's (21c-S34).
///
/// Two ways a filter arrives:
///
/// - **After a bare `--`.** `clap`'s end-of-options convention makes every token from there on
///   positional — see [`option_prefix`], which this module already relies on for the inverse purpose.
/// - **As a positional inside the option prefix.** Found by walking the arguments the way `clap` does:
///   a long option (with its separate or attached value), a short-option group (with its grouped or
///   following value), or a lone `-`. Whatever is not one of those is positional, i.e. the filter.
///
/// A lone `-` is POSITIONAL, not a flag (round-1 review finding): `clap` falls through to positional
/// handling when a short-option parse yields no argument ("Is a single dash `-`, try positional." in
/// `clap_builder`'s own parser), so `cargo bench -- --save-baseline p5 -` really does filter.
///
/// **Fail-closed on ambiguity.** An unrecognised LONG token is treated as a value-less flag, never a
/// positional, so a future Criterion flag this module does not know about cannot wrongly disqualify a
/// genuine run. The converse residue — an unrecognised VALUE-taking option, whose value would be
/// counted as a positional — can only ever yield [`RunMode::DeveloperSmoke`], an under-recognised
/// candidate, never a false one. That is the same deliberate asymmetry this module already documents
/// for its narrowed short-option handling: wrong in the safe direction only.
fn has_filter(args: &[String]) -> bool {
    // Anything at or after the end-of-options marker is `FILTER` text by definition.
    if let Some(end_of_options) = args.iter().position(|a| a == "--") {
        if args.len() > end_of_options + 1 {
            return true;
        }
    }

    let options = option_prefix(args);
    let mut index = 0;
    while index < options.len() {
        let arg = options[index].as_str();
        if arg == "-" {
            // `clap` parses a lone dash as a positional, so this IS the filter.
            return true;
        }
        if let Some(long) = arg.strip_prefix("--") {
            // An attached `--flag=value` carries its own value and consumes nothing after it.
            index += if !long.contains('=') && LONG_VALUE_TAKING_OPTIONS.contains(&arg) {
                2
            } else {
                1
            };
            continue;
        }
        if arg.starts_with('-') {
            index += if short_group_consumes_next_argument(arg) {
                2
            } else {
                1
            };
            continue;
        }
        // Neither an option nor a consumed value: a positional, i.e. the filter.
        return true;
    }
    false
}

/// How this specific benchmark invocation was launched.
#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum RunMode {
    /// The Cargo `--bench` marker was absent, OR any of [`OVERRIDE_FLAGS`] was passed, OR a positional
    /// Criterion `FILTER` was supplied (see [`has_filter`] — a filtered run measures only SOME
    /// benchmarks, so its evidence can never be authoritative), OR no
    /// `--save-baseline` argument was passed at all — the first two checked only within [`option_prefix`], the
    /// portion of `argv` before any `--` end-of-options marker. Never a dedicated-host candidate — a
    /// missing `--bench` marker or an override flag always wins even if `--save-baseline` is also
    /// present, so neither a malformed/scripted invocation, a non-`cargo-bench`-driven process, a
    /// non-measuring mode, nor a genuinely reduced-fidelity developer run can accidentally claim
    /// authority.
    DeveloperSmoke,
    /// The Cargo `--bench` marker was present, `--save-baseline <name>` was passed, and no
    /// [`OVERRIDE_FLAGS`] entry was — all within [`option_prefix`]. Only a `p5`-named baseline run with
    /// an explicit dedicated-host acknowledgment is ever a genuine candidate — see
    /// [`RunMode::is_p5_dedicated_host_candidate`].
    NamedBaseline {
        baseline: String,
        dedicated_host_acknowledged: bool,
    },
}

impl RunMode {
    /// Whether this run could ever be treated as the Phase 5 dedicated-host `p5` candidate. Provenance
    /// qualification only — never a decision about whether any hard floor passed.
    pub(crate) fn is_p5_dedicated_host_candidate(&self) -> bool {
        matches!(
            self,
            RunMode::NamedBaseline {
                baseline,
                dedicated_host_acknowledged: true
            } if baseline == "p5"
        )
    }
}

/// Classify a run from its own OPTION-ONLY `argv` — the caller must already have excluded any leading
/// executable-path element (`argv[0]`), matching `clap`'s own convention of never treating the program
/// name as an option (see [`classify_current_run_mode`], which does this for the real process).
/// Injectable (never reads `std::env` directly) so tests can supply synthetic input deterministically.
pub(crate) fn classify_run_mode(args: &[String], dedicated_host_ack: Option<&str>) -> RunMode {
    // Scoped to the pre-`--` prefix (`option_prefix`) throughout — a flag placed after a bare `--` is
    // Criterion's positional `FILTER` text, never a real flag (see `option_prefix`'s doc comment).
    let options = option_prefix(args);

    // Criterion's own mode selection forces `Mode::Test` whenever Cargo's `--bench` marker is absent
    // (`test_mode = match (bench, test) { (false, _) => true, .. }` in `criterion-0.5.1/src/lib.rs`) —
    // this is how `cargo test --benches` gets correctness-only behavior from a compiled bench binary
    // without passing `--test` itself. A real `cargo bench` invocation always includes `--bench` (Cargo
    // passes it automatically); its absence means this is not a genuine `cargo bench`-driven
    // measurement, so treat it identically to an override flag.
    let bench_marker_present = options.iter().any(|a| a == "--bench");
    // A positional `FILTER` is disqualifying for the same reason an override flag is: the run does not
    // produce a complete, analyzed measurement across every benchmark, so its evidence must never be
    // published as authoritative (21c-S34). Checked HERE, alongside the other unconditional
    // disqualifications, so a filter beats any `--save-baseline` also present.
    if !bench_marker_present || options.iter().any(|a| is_override_flag(a)) || has_filter(args) {
        return RunMode::DeveloperSmoke;
    }
    // `--save-baseline` is a value-taking `clap` argument, so — like `--profile-time` above — it
    // accepts both the separate-token form (`--save-baseline p5`) and the attached `=` form
    // (`--save-baseline=p5`). Its short alias `-s` is deliberately NOT recognized: modeling clap's full
    // short-option grammar (bundled flags, `-sVALUE` attachment) is disproportionate to this
    // classifier's narrow scope, and missing `-s` only makes a genuine candidate under-recognized
    // (`DeveloperSmoke` instead of `NamedBaseline`) — never the reverse (never a false candidate), so it
    // does not weaken the acceptance criterion this story exists to satisfy.
    let baseline = options.iter().enumerate().find_map(|(i, a)| {
        a.strip_prefix("--save-baseline=")
            .map(str::to_owned)
            .or_else(|| {
                (a == "--save-baseline")
                    .then(|| options.get(i + 1).cloned())
                    .flatten()
            })
    });
    match baseline {
        None => RunMode::DeveloperSmoke,
        Some(baseline) => RunMode::NamedBaseline {
            baseline,
            dedicated_host_acknowledged: dedicated_host_ack == Some("1"),
        },
    }
}

/// Classify the CURRENT process's real `argv`/environment. The one real-I/O entry point; everything
/// else in this module is pure and injectable. `argv[0]` (the executable's own path) is always excluded
/// before delegating to [`classify_run_mode`] — `clap` never treats the program name as an option
/// (confirmed: `Command::get_matches()` always consumes the first `args_os()` element as the binary
/// name before parsing), so a binary invoked under a crafted name (e.g. `--bench` via a symlink or
/// `exec -a`) must not let that name be mistaken for a real flag either. Cargo automatically supplies a
/// real `--bench` marker as a SEPARATE argument for a real `cargo bench` invocation, so an ordinary
/// caller needs no special setup for that check to behave correctly.
///
/// `std::env::args()` documents a panic only for a non-Unicode argument — a case never exercised by a
/// real `cargo bench`/`cargo test`-launched process (which always supplies valid UTF-8 argv in
/// practice); this is dev/bench-only code, not a production guarantee.
pub(crate) fn classify_current_run_mode() -> RunMode {
    let args = without_executable_path(std::env::args().collect());
    let ack = std::env::var(DEDICATED_HOST_ENV_VAR).ok();
    classify_run_mode(&args, ack.as_deref())
}

/// Drop `argv[0]` (the executable's own path) from a full real-process `argv`. `pub(crate)` (unlike
/// this module's other private helpers) specifically so it has a direct test: `std::env::args()` itself
/// cannot be faked in a unit test, so this is the one exclusion rule that needs its own synthetic-input
/// coverage rather than being exercised only indirectly through `classify_run_mode`.
pub(crate) fn without_executable_path(mut full_argv: Vec<String>) -> Vec<String> {
    if !full_argv.is_empty() {
        full_argv.remove(0);
    }
    full_argv
}
