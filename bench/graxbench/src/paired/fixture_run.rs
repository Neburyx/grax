//! A run on the fixture: its input, what it must find, and reads of a full copy of a prepared store,
//! which is compared with the proof of that store and left as it was.

use std::{path::Path, time::Duration};

use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    drive::{expect_from, grouped, runs, Expected, Phase, Source, WritePath},
    fixture::{Fixture, Order, Shape, SEED},
    fixture_store,
    gate::{Cell, Mode, Run},
    identity::sha256_hex,
    observe::Opened,
    prepared::{self, Base, Kind, Proof},
    read_phase::{self, Done, Observation, Planned},
    reads,
    record::{ApplyDetails, Figure, Figures, PhaseRecord, Record, RunMode, GAP_FIGURE},
    Outcome,
};

/// What each read phase of a measuring run must have.
pub const READ_FIGURE: &str = "read_p99_nanos";

/// A measuring burst is written this way, so many edges to a commit.
const BURST: (WritePath, u64) = (WritePath::Ingest, 10_000);
const OTHER_BURST: &str = "a measuring burst is ingest, 10000 edges to a commit";

const WHOLE_BURST: &str = "a measuring run on the burst base writes the whole burst, in one phase";

/// Whether a measuring run's applies, by where each ends, are the ones its base takes: a part of
/// the burst, or the burst in parts, would be read and judged as the whole.
fn whole_burst(fixture: &Fixture, base: Order, ends: &[u64]) -> bool {
    base != Order::Burst || ends == [fixture.edges(Order::Burst)]
}

/// The fixtures a run can name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Named {
    FiveMillion,
    TenMillion,
    Tiny,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixtureInput {
    pub fixture: Named,
    /// Which base the store holds.
    pub base: Order,
    /// How many edges the base holds.
    pub loaded: u64,
    pub edges_per_commit: u64,
}

impl FixtureInput {
    pub fn fixture(&self) -> Outcome<Fixture> {
        let shape = match self.fixture {
            Named::FiveMillion => Shape::five_million(),
            Named::TenMillion => Shape::ten_million(),
            Named::Tiny => Shape::tiny(),
        };
        let fixture = Fixture::new(shape, SEED)?;
        if self.loaded != fixture.base_edges(self.base) {
            return Err("loaded is not the number of edges of that base".into());
        }
        Ok(fixture)
    }
}

fn cell_named(fixture: &Fixture, name: &str) -> Outcome<reads::Cell> {
    let mut cells = reads::cells(fixture).into_iter();
    let cell = cells.find(|cell| cell.name == name);
    Ok(cell.ok_or_else(|| format!("the fixture has no cell {name}"))?)
}

/// Refuses an observation of another base than the input's.
fn of_base(observation: Observation, base: Order) -> Result<(), &'static str> {
    match (observation, base) {
        (Observation::CompactedBase, Order::Complete) => Ok(()),
        (Observation::CompactedBase, Order::Burst) => Err("the compacted base is the complete one"),
        (Observation::PostBurst, Order::Burst) => Ok(()),
        (Observation::PostBurst, Order::Complete) => Err("a burst is written to the burst base"),
    }
}

/// What a run must find: of each read phase its answers, and of each burst its grouping. A burst's
/// commits are numbered from the base's, which only the base's proof holds.
type Plan = (Vec<Planned>, Vec<u64>);

/// Opens no store.
pub fn plan(
    input: &FixtureInput,
    phases: &[Phase],
    mut base_commits: Option<u64>,
) -> Outcome<Plan> {
    let fixture = input.fixture()?;
    let mut done = Done::default();
    let mut planned = Vec::new();
    let mut bursts = Vec::new();
    let mut held = input.loaded;
    for phase in phases {
        match phase {
            Phase::Read {
                cell,
                observation,
                seed,
                count,
            } => {
                of_base(*observation, input.base)?;
                let mut cell = cell_named(&fixture, cell)?;
                cell.count = *count;
                done.read(cell.read, *observation)?;
                planned.push(read_phase::plan(&fixture, input.base, held, &cell, *seed)?);
            }
            Phase::Quiesce {} => done.quiesce(),
            Phase::Apply {
                edges_per_commit,
                end,
                ..
            } => {
                if input.base != Order::Burst {
                    return Err("a burst is written to the burst base".into());
                }
                let past = *end > fixture.edges(Order::Burst);
                if *edges_per_commit == 0 || *end < held || past {
                    return Err("not a burst of this fixture".into());
                }
                let commits = base_commits.as_mut();
                let commits = commits.ok_or("a burst is expected from its base's proof")?;
                let grouping = runs(held..*end, *edges_per_commit).fold(0, |digest, ids| {
                    *commits += 1;
                    grouped(digest, *commits, ids.start, ids.end - ids.start)
                });
                bursts.push(grouping);
                done.apply(*end > held);
                held = *end;
            }
            Phase::Maintain {} => return Err("a fixture run does not maintain".into()),
            Phase::Lookup { .. } => return Err("a lookup is of a stream".into()),
        }
    }
    Ok((planned, bursts))
}

const WARMED_FIRST: &str = "the first read after an open has no warmed form";
const ONE_COMPACTED: &str = "a measuring run reads one cell of a compacted base";

const WARMED_BURST: &str = "a read right after a burst has no warmed form";

/// Why a warmed run cannot hold the cell's reads, where it cannot.
fn not_warmed(cell: &Cell) -> Option<&'static str> {
    cell.phases.iter().find_map(|phase| match phase {
        Phase::Read { cell: name, .. } if cell.warm && name == "first-read" => Some(WARMED_FIRST),
        Phase::Read { observation, .. } if cell.warm && *observation == Observation::PostBurst => {
            Some(WARMED_BURST)
        }
        _ => None,
    })
}

/// The expectations of a run, refused also for what only its cell shows. A burst's are counted
/// from the proof the run names.
pub fn expect_cell(run: &Run) -> Outcome<Expected> {
    let cell = &run.cell;
    if let Some(why) = not_warmed(cell) {
        return Err(why.into());
    }
    let writes = |phase: &Phase| matches!(phase, Phase::Apply { .. });
    let commits = match &cell.input {
        Source::Fixture(input) if cell.phases.iter().any(writes) => {
            Some(proof_of(run, input)?.commits)
        }
        _ => None,
    };
    expect_from(&cell.input, &cell.phases, commits)
}

/// The proof the run names, of a base of the input's size and kind.
fn proof_of(run: &Run, input: &FixtureInput) -> Outcome<Proof> {
    let at = run.supplied.base_proof.as_deref();
    let proof = Proof::read(Path::new(at.ok_or("no proof of the store's base")?))?;
    proof.is_of(input.loaded, Kind::of(input.base))?;
    Ok(proof)
}

/// Makes the prepared store a run file's input names, at `store`, and puts its proof at `proof`.
pub fn prepare(
    store: &Path,
    run: &Run,
    proof: &Path,
    clock: &mut dyn FnMut() -> Duration,
    pause: &mut dyn FnMut(Duration),
) -> Outcome<()> {
    let Source::Fixture(input) = &run.cell.input else {
        return Err("only a fixture has a prepared store".into());
    };
    let fixture = input.fixture()?;
    let base = Base {
        store,
        requested: &run.cell.settings,
        fixture: &fixture,
        proof,
        order: input.base,
    };
    prepared::prepare(base, input.edges_per_commit, clock, pause)?;
    Ok(())
}

/// What the runner says of the copy it made for a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Restore {
    pub bytes: u64,
    pub nanos: u64,
    /// Whether the page cache was dropped after the copy, which this program cannot see.
    #[serde(default)]
    pub cache_dropped: bool,
}

/// Copies a prepared store and says what the copy took.
pub fn restore(from: &Path, to: &Path, clock: &mut dyn FnMut() -> Duration) -> Outcome<String> {
    let start = clock();
    let bytes = prepared::copy(from, to)?;
    let taken = clock()
        .checked_sub(start)
        .ok_or("the clock went backwards")?;
    let nanos = u64::try_from(taken.as_nanos())?;
    Ok(format!("{{\"bytes\":{bytes},\"nanos\":{nanos}}}\n"))
}

/// What of the store's rows was compared after the reopen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Checked {
    Rows,
    Counts,
}

/// What a reopen found of a fixture run's store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixtureEnd {
    pub edges: u64,
    pub nodes: u64,
    pub commits: u64,
    pub checked: Checked,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WarmUpReads {
    pub seed: u64,
    pub count: u64,
}

/// A read phase of a record.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadDetails {
    pub cell: String,
    pub observation: Observation,
    pub seed: u64,
    pub count: u64,
    /// Of the starts, in order.
    pub starts: String,
    pub rows: u64,
    pub digest: String,
    /// The cell's own warm-up reads, beside the run's.
    pub warm_up: Option<WarmUpReads>,
}

/// A run's fixture and proof, held to each other and to the copy it is to read.
pub struct Admitted {
    pub input: FixtureInput,
    pub fixture: Fixture,
    pub proof: Proof,
}

/// Everything that can refuse the run before its store is opened.
pub fn admit(path: &Path, run: &Run, input: &FixtureInput, mode: &Mode) -> Outcome<Admitted> {
    let fixture = input.fixture()?;
    let proof = proof_of(run, input)?;
    if let Some(why) = not_warmed(&run.cell) {
        return Err(why.into());
    }
    let measuring = matches!(mode, Mode::Measure(_));
    let reads = |phase: &&Phase| matches!(phase, Phase::Read { .. });
    let read_once = run.cell.phases.iter().filter(reads).count() == 1;
    if measuring && input.base == Order::Complete && !read_once {
        return Err(ONE_COMPACTED.into());
    }
    let ends = run.cell.phases.iter().filter_map(|phase| match phase {
        Phase::Apply { end, .. } => Some(*end),
        _ => None,
    });
    let ends: Vec<u64> = ends.collect();
    if measuring && !whole_burst(&fixture, input.base, &ends) {
        return Err(WHOLE_BURST.into());
    }
    for phase in &run.cell.phases {
        if let Phase::Apply {
            write_path,
            edges_per_commit,
            ..
        } = phase
        {
            if measuring && (*write_path, *edges_per_commit) != BURST {
                return Err(OTHER_BURST.into());
            }
        }
        if let Phase::Read { cell, count, .. } = phase {
            if measuring && cell_named(&fixture, cell)?.count != *count {
                return Err("a measuring run reads as many as the table says".into());
            }
        }
    }
    if measuring {
        let restore = run.supplied.restore.ok_or("no word of the store's copy")?;
        if !run.cell.warm && !restore.cache_dropped {
            return Err("an unwarmed run's page cache was not dropped".into());
        }
        proof.copied(restore.bytes)?;
    }
    proof.compare_files(path)?;
    Ok(Admitted {
        input: input.clone(),
        fixture,
        proof,
    })
}

impl Admitted {
    /// Makes each cell's own warm-up reads.
    pub(super) fn warm(&self, opened: &mut Opened, planned: &[Planned]) -> Outcome<()> {
        for planned in planned {
            opened.warm_cell(cell_named(&self.fixture, &planned.cell)?.read, planned)?;
        }
        Ok(())
    }

    /// Runs one read phase and returns its record.
    pub(super) fn read(
        &self,
        database: &Database,
        phase: &Phase,
        planned: &Planned,
        warm: bool,
        clock: Option<&mut dyn FnMut() -> Duration>,
    ) -> Outcome<PhaseRecord> {
        let Phase::Read {
            cell,
            observation,
            seed,
            count,
        } = phase
        else {
            return Err("not a read phase".into());
        };
        let read = cell_named(&self.fixture, cell)?.read;
        let p99 = read_phase::run(database, read, planned, clock)?;
        let details = ReadDetails {
            cell: cell.clone(),
            observation: *observation,
            seed: *seed,
            count: *count,
            starts: sha256_hex(serde_json::to_string(&planned.starts)?.as_bytes()),
            rows: planned.expected.rows,
            digest: format!("{:016x}", planned.expected.digest),
            warm_up: (warm && !planned.warm_up.is_empty()).then_some(WarmUpReads {
                seed: super::observe::WARM_UP_SEED,
                count: planned.warm_up.len() as u64,
            }),
        };
        let figures: Figures = p99
            .map(|p99| {
                let nanos = u64::try_from(p99.as_nanos())
                    .map_err(|_| "longer than 64 bits of nanoseconds".to_owned());
                (READ_FIGURE.to_owned(), Figure::from(nanos))
            })
            .into_iter()
            .collect();
        Ok(PhaseRecord::new("read", &details, figures)?)
    }

    /// Holds the reopened store to the proof and to what the run wrote, and checking also every
    /// row to the fixture.
    pub(super) fn end(
        &self,
        database: &Database,
        mode: RunMode,
        held: u64,
        commits: u64,
    ) -> Outcome<FixtureEnd> {
        let wanted = Proof {
            edges: held,
            commits,
            ..self.proof.clone()
        };
        wanted.compare_counts(database)?;
        let nodes = database.node_count()?;
        if nodes != self.fixture.nodes() {
            return Err("the store does not hold the fixture's nodes".into());
        }
        let checked = match mode {
            RunMode::Check => {
                fixture_store::check(database, &self.fixture, self.input.base, held)?;
                Checked::Rows
            }
            RunMode::Measure => Checked::Counts,
        };
        Ok(FixtureEnd {
            edges: database.edge_count()?,
            nodes,
            commits: database.commit_seq()?,
            checked,
        })
    }
}

/// The rules of a record that depend on what kind of input its cell has.
pub fn check_record(record: &Record) -> Result<(), String> {
    let input = &record.cell["input"];
    if input.get("fixture").is_none() {
        let of_a_fixture = record.fixture_end.is_some()
            || record.base_proof.is_some()
            || record.restore.is_some()
            || record.cap_lifted;
        return match record.end.is_some() && !of_a_fixture {
            true => Ok(()),
            false => Err("a stream's record ends in the stream's state".into()),
        };
    }
    let input = FixtureInput::deserialize(input).map_err(|error| error.to_string())?;
    let fixture = input.fixture().map_err(|error| error.to_string())?;
    let (Some(end), Some(proof), None) = (&record.fixture_end, &record.base_proof, &record.end)
    else {
        return Err("a fixture's record ends in the fixture's counts and holds the proof".into());
    };
    proof
        .is_of(input.loaded, Kind::of(input.base))
        .map_err(|error| error.to_string())?;
    if proof.engine != record.build.engine {
        return Err("a proof of another engine's store".into());
    }
    let measuring = record.mode == RunMode::Measure;
    let checked = match measuring {
        true => Checked::Counts,
        false => Checked::Rows,
    };
    // The base's edges and commits and each burst's.
    let (mut edges, mut commits) = (proof.edges, proof.commits);
    let ends = record.phases.iter().filter(|phase| phase.kind == "apply");
    let ends: Vec<u64> = ends
        .filter_map(|phase| phase.details["end"].as_u64())
        .collect();
    if measuring && !whole_burst(&fixture, input.base, &ends) {
        return Err(WHOLE_BURST.into());
    }
    for phase in record.phases.iter().filter(|phase| phase.kind == "apply") {
        let done = ApplyDetails::deserialize(&phase.details).map_err(|e| e.to_string())?;
        if input.base != Order::Burst || done.end < edges || done.edges_per_commit == 0 {
            return Err("not a burst of this base".into());
        }
        if measuring && (done.write_path, done.edges_per_commit) != BURST {
            return Err(OTHER_BURST.into());
        }
        commits += (done.end - edges).div_ceil(done.edges_per_commit);
        edges = done.end;
        if done.commits != commits {
            return Err("a burst of another number of commits than its edges make".into());
        }
    }
    if (end.edges, end.commits, end.nodes) != (edges, commits, fixture.nodes())
        || record.base_commits != proof.commits
    {
        return Err("the store did not end as its base and bursts".into());
    }
    if end.checked != checked {
        return Err("another comparison of the rows than the mode's".into());
    }
    let warm = record.cell["warm"].as_bool() == Some(true);
    let restored = record
        .restore
        .is_some_and(|restore| warm || restore.cache_dropped);
    if measuring && !restored {
        return Err("no word of a copy with its cache dropped".into());
    }
    if let (true, Some(restore)) = (measuring, record.restore) {
        let copied = proof.copied(restore.bytes);
        copied.map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// Refuses read phases in an order a run could not have made them in.
pub fn check_reads(record: &Record) -> Result<(), String> {
    if record.cell["input"].get("fixture").is_none() {
        let read = record.phases.iter().any(|phase| phase.kind == "read");
        return match read {
            true => Err("a read is of a fixture".into()),
            false => Ok(()),
        };
    }
    let failed = |error: Box<dyn std::error::Error>| error.to_string();
    let input = FixtureInput::deserialize(&record.cell["input"]).map_err(|e| e.to_string())?;
    let fixture = input.fixture().map_err(failed)?;
    let warm = record.cell["warm"].as_bool() == Some(true);
    let measuring = record.mode == RunMode::Measure;
    let reading = record.phases.iter().filter(|phase| phase.kind == "read");
    if measuring && input.base == Order::Complete && reading.count() != 1 {
        return Err(ONE_COMPACTED.into());
    }
    let mut done = Done::default();
    let mut held = input.loaded;
    for phase in &record.phases {
        match phase.kind.as_str() {
            "apply" => {
                let end = phase.details["end"].as_u64().unwrap_or(held);
                done.apply(end > held);
                held = end;
            }
            "maintain" => done.maintain(),
            "quiesce" => done.quiesce(),
            "read" if phase.version == 1 => {
                let details = ReadDetails::deserialize(&phase.details)
                    .map_err(|error| format!("a read phase: {error}"))?;
                of_base(details.observation, input.base)?;
                let cell = cell_named(&fixture, &details.cell).map_err(failed)?;
                done.read(cell.read, details.observation)?;
                if warm && matches!(cell.read, reads::Read::First { .. }) {
                    return Err(WARMED_FIRST.into());
                }
                let own = warm && read_phase::warms_itself(cell.read);
                let wanted = own.then_some(WarmUpReads {
                    seed: super::observe::WARM_UP_SEED,
                    count: details.count,
                });
                let after_write = details.observation == Observation::PostBurst;
                if warm && after_write {
                    return Err(WARMED_BURST.into());
                }
                let gap = match phase.figures.get(GAP_FIGURE) {
                    Some(figure) => after_write && matches!(figure, Figure::Measured { .. }),
                    None => !(after_write && measuring),
                };
                if !gap {
                    return Err(
                        "a measured gap goes with a read after a burst, and no other".into(),
                    );
                }
                if details.warm_up != wanted {
                    return Err("other warm-up reads than the cell has".into());
                }
                if measuring && details.count != cell.count {
                    return Err("a measuring run reads as many as the table says".into());
                }
                if measuring
                    && !matches!(
                        phase.figures.get(READ_FIGURE),
                        Some(Figure::Measured { .. })
                    )
                {
                    return Err("a measured read has no p99".into());
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{fs, path::PathBuf};

    use serde_json::json;

    use super::{
        super::{
            drive::{
                load,
                tests::{
                    asked as asked_of, check_run, input as stream_input, keep_beside, measure_run,
                    recorded,
                },
            },
            identity::{identify, pair},
            memory::tests::host_answers,
            parity::{parity, Files},
            prepared::tests::misplace_edge,
            prepared::Maintained,
            quiesce::{EngineWork, Verdict},
            record::tests::as_engine,
            settings::Requested,
            tests::{pause, Scratch},
        },
        *,
    };
    use crate::arm;

    fn fixture_input() -> FixtureInput {
        FixtureInput {
            fixture: Named::Tiny,
            base: Order::Complete,
            loaded: 90,
            edges_per_commit: 16,
        }
    }

    fn read(cell: &str, count: u64) -> Phase {
        Phase::Read {
            cell: cell.into(),
            observation: Observation::CompactedBase,
            seed: 7,
            count,
        }
    }

    fn cell(warm: bool, phases: Vec<Phase>) -> Cell {
        Cell {
            name: "f".into(),
            warm,
            disk_waits: true,
            settings: Requested::defaults(32 << 20),
            input: Source::Fixture(fixture_input()),
            phases,
        }
    }

    /// Every cell of the tiny fixture, the first read first, a dozen reads to a cell.
    fn every_cell(warm: bool) -> Cell {
        let fixture = fixture_input().fixture().unwrap();
        let mut cells = reads::cells(&fixture);
        cells.sort_by_key(|cell| cell.name != "first-read");
        let phases = cells
            .iter()
            .filter(|cell| !(warm && cell.name == "first-read"))
            .map(|cell| read(&cell.name, cell.count.min(12)))
            .collect();
        cell(warm, phases)
    }

    /// A prepared store and its proof, made once for a test.
    struct Prepared {
        scratch: Scratch,
        store: PathBuf,
        proof: PathBuf,
    }

    impl Prepared {
        fn new(name: &str) -> Self {
            Self::of(name, cell(false, Vec::new()))
        }

        /// The base the cell's input names.
        fn of(name: &str, cell: Cell) -> Self {
            let scratch = Scratch::new(name);
            let (store, proof) = (scratch.0.join("base"), scratch.0.join("proof"));
            let run = asked(&cell, &proof);
            prepare(&store, &run, &proof, &mut || Duration::ZERO, &mut pause).unwrap();
            Prepared {
                scratch,
                store,
                proof,
            }
        }

        fn copy(&self, name: &str) -> PathBuf {
            let to = self.scratch.0.join(name);
            restore(&self.store, &to, &mut || Duration::ZERO).unwrap();
            to
        }
    }

    fn asked(cell: &Cell, proof: &Path) -> Run {
        let mut run = asked_of(cell);
        run.supplied.base_proof = Some(proof.to_str().unwrap().into());
        run
    }

    fn check(store: &Path, run: &Run, ended: &mut dyn FnMut() -> Outcome<()>) -> Outcome<Record> {
        let expected = expect_cell(run)?;
        // As the process that runs is handed it.
        let expected = serde_json::from_str(&serde_json::to_string(&expected)?)?;
        check_run(store, run, &expected, ended)
    }

    fn check_ok(store: &Path, run: &Run) -> Record {
        check(store, run, &mut || Ok(())).unwrap()
    }

    fn refused(store: &Path, run: &Run) -> String {
        check(store, run, &mut || Ok(())).unwrap_err().to_string()
    }

    /// What a measuring run must be told of its copy.
    fn measuring(run: &mut Run) {
        let at = run.supplied.base_proof.as_deref().unwrap();
        let proof = Proof::read(Path::new(at)).unwrap();
        run.supplied.restore = Some(Restore {
            bytes: proof.files.iter().map(|file| file.bytes).sum(),
            nanos: 1,
            cache_dropped: true,
        });
    }

    fn measure(store: &Path, run: &Run, ended: &mut dyn FnMut() -> Outcome<()>) -> Outcome<Record> {
        let mut run = run.clone();
        keep_beside(&mut run, store);
        let mut now = Duration::ZERO;
        let mut clock = || {
            now += Duration::from_nanos(1);
            now
        };
        let expected = expect_cell(&run)?;
        measure_run(store, &run, &expected, &mut clock, &host_answers, ended)
    }

    /// Of a check's record, the one the other engine's build would have made.
    fn of_engine(record: &Record, engine: &str) -> Record {
        let mut record = record.clone();
        as_engine(&mut record, engine);
        record.host = Some(identify(&|_| Ok("m".into()), "s").unwrap());
        let proof = record.base_proof.as_mut().unwrap();
        proof.engine = engine.into();
        proof.quiescence = match engine {
            "redb" => Verdict::NoBackgroundWork,
            _ => Verdict::Quiet {
                samples: 11,
                last: EngineWork {
                    level_files: [0, 0, 0, 0, 0, 0, 1],
                    ..EngineWork::default()
                },
                window: Duration::ZERO,
            },
        };
        record
    }

    #[test]
    fn every_cell_is_read_from_a_copy_warmed_and_not_and_twice_over() {
        let base = Prepared::new("run-cells");
        let cells = reads::cells(&fixture_input().fixture().unwrap()).len();
        for (name, warm) in [("first", false), ("second", false), ("warmed", true)] {
            let asked = asked(&every_cell(warm), &base.proof);
            let record = check_ok(&base.copy(name), &asked);
            assert_eq!(record.phases.len(), cells - usize::from(warm), "{name}");
            let end = record.fixture_end.as_ref().unwrap();
            assert_eq!((end.edges, end.nodes, end.checked), (90, 60, Checked::Rows));
            assert_eq!(record.end, None);
            for phase in &record.phases {
                assert!(phase.figures.is_empty());
                let details = ReadDetails::deserialize(&phase.details).unwrap();
                let own = !details.cell.starts_with("out-") && details.cell != "first-read";
                assert_eq!(details.warm_up.is_some(), warm && own, "{}", details.cell);
                assert!(details.rows > 0 || details.cell == "point-miss");
            }
            let text = record.write().unwrap();
            assert_eq!(Record::read(&text).unwrap(), record);
            // Each cell's warm-up reads, taken from it or given to it, are not the run's.
            for at in 0..record.phases.len() {
                let mut other = record.clone();
                let held = &mut other.phases[at].details["warm_up"];
                *held = match held.is_null() {
                    true => json!({"seed": 1, "count": 1}),
                    false => json!(null),
                };
                assert_eq!(
                    other.check().unwrap_err(),
                    "other warm-up reads than the cell has"
                );
            }
            if warm {
                // A first read said to have been made after a warm-up.
                let mut first = record.clone();
                first.cell["phases"][0]["cell"] = json!("first-read");
                first.phases[0].details["cell"] = json!("first-read");
                first.phases[0].details["warm_up"] = json!(null);
                assert_eq!(first.check().unwrap_err(), WARMED_FIRST);
            } else {
                // Another order than a run could have read in.
                let mut swapped = record.clone();
                swapped.phases.swap(0, 1);
                swapped.cell["phases"].as_array_mut().unwrap().swap(0, 1);
                assert_eq!(
                    swapped.check().unwrap_err(),
                    "the first read after an open is not the first of the run"
                );
            }
        }
    }

    #[test]
    fn a_record_of_each_engine_is_read_by_this_build_and_the_two_are_a_pair() {
        let base = Prepared::new("run-engines");
        let run = asked(&cell(false, vec![read("full-scan", 1)]), &base.proof);
        let record = check_ok(&base.copy("one"), &run);
        let [one, other] = ["rocksdb", "redb"].map(|engine| of_engine(&record, engine));
        let text = |record: &Record| record.write().unwrap();
        for record in [&one, &other] {
            assert_eq!(Record::read(&text(record)).unwrap(), *record);
        }
        pair(&text(&one), &text(&other)).unwrap();

        for (record, theirs) in [(&one, &other), (&other, &one)] {
            let mut mixed = record.clone();
            mixed.base_proof = theirs.base_proof.clone();
            assert_eq!(
                mixed.check().unwrap_err(),
                "a proof of another engine's store"
            );
        }
        let mut uncompacted = one.clone();
        let proof = uncompacted.base_proof.as_mut().unwrap();
        if let Verdict::Quiet { last, .. } = &mut proof.quiescence {
            last.level_files[0] = 1;
        }
        let refused = uncompacted.check().unwrap_err();
        assert!(refused.starts_with("not the levels"), "{refused}");
    }

    #[test]
    fn a_measuring_run_times_its_reads_and_compares_counts_only() {
        let base = Prepared::new("run-measured");
        let fixture = fixture_input().fixture().unwrap();
        let tabled = |name: &str| read(name, cell_named(&fixture, name).unwrap().count);
        let cell = cell(false, vec![tabled("label-scan")]);
        let mut run = asked(&cell, &base.proof);
        measuring(&mut run);
        let record = measure(&base.copy("good"), &run, &mut || Ok(())).unwrap();
        assert_eq!(
            record.fixture_end.as_ref().unwrap().checked,
            Checked::Counts
        );
        assert_eq!(record.restore, run.supplied.restore);
        assert_eq!(record.base_proof, Some(Proof::read(&base.proof).unwrap()));
        for phase in &record.phases {
            assert!(phase.figures.contains_key(READ_FIGURE));
        }
        assert_eq!(Record::read(&record.write().unwrap()).unwrap(), record);

        type Break = fn(&mut Record);
        let breaks: [Break; 16] = [
            |r| r.fixture_end = None,
            |r| r.base_proof = None,
            |r| r.restore = None,
            |r| r.restore.as_mut().unwrap().cache_dropped = false,
            |r| r.fixture_end.as_mut().unwrap().edges += 1,
            |r| r.fixture_end.as_mut().unwrap().nodes += 1,
            |r| r.fixture_end.as_mut().unwrap().commits += 1,
            |r| r.fixture_end.as_mut().unwrap().checked = Checked::Rows,
            |r| r.base_proof.as_mut().unwrap().kind = Kind::Loaded,
            |r| r.base_proof.as_mut().unwrap().maintained.clear(),
            |r| r.phases[0].figures.clear(),
            |r| r.phases[0].details["rows"] = json!("many"),
            // A second read.
            |r| {
                r.phases.push(PhaseRecord {
                    details: r.phases[0].details.clone(),
                    figures: r.phases[0].figures.clone(),
                    kind: "read".into(),
                    version: 1,
                    pressure: None,
                });
                let cell = r.cell["phases"][0].clone();
                r.cell["phases"].as_array_mut().unwrap().push(cell);
            },
            // A gap on a read that no burst came before.
            |r| {
                let gap = r.phases[0].figures[READ_FIGURE].clone();
                r.phases[0].figures.insert(GAP_FIGURE.into(), gap);
            },
            // Fewer than the table says, in the cell and in what was done.
            |r| {
                r.phases[0].details["count"] = json!(2);
                r.cell["phases"][0]["count"] = json!(2);
            },
            // Warm-up reads in a run that was not warmed.
            |r| r.phases[0].details["warm_up"] = json!({"seed": 1, "count": 1}),
        ];
        for (at, break_it) in breaks.iter().enumerate() {
            let mut broken = record.clone();
            // The levels of the proof are this build's engine's.
            as_engine(&mut broken, arm::ARM);
            break_it(&mut broken);
            assert!(broken.check().is_err(), "{at}");
        }

        // A stream's record holds none of a fixture's parts, and a fixture's no stream's state.
        let stream = recorded(false, false);
        assert!(stream.check().is_ok());
        let mut mixed = record.clone();
        mixed.end = stream.end;
        assert!(mixed.check().is_err());
        type Part = fn(&mut Record, &Record);
        let parts: [Part; 3] = [
            |to, from| to.fixture_end = from.fixture_end.clone(),
            |to, from| to.base_proof = from.base_proof.clone(),
            |to, from| to.restore = from.restore,
        ];
        for part in parts {
            let mut mixed = stream.clone();
            part(&mut mixed, &record);
            assert!(mixed.check().is_err());
        }
        let mut reading = stream.clone();
        reading.cell["phases"] = json!([record.cell["phases"][0]]);
        reading.phases = vec![record.phases[0].clone()];
        reading.phases[0].figures.clear();
        assert_eq!(reading.check().unwrap_err(), "a read is of a fixture");

        let refused = |name: &str, change: &dyn Fn(&mut Run), said: &str| {
            let mut run = run.clone();
            change(&mut run);
            // At its start: the record of a finished run would be refused for the same.
            let ended = &mut || panic!("{name}: the run was not refused at its start");
            let error = measure(&base.copy(name), &run, ended).unwrap_err();
            assert_eq!(error.to_string(), said, "{name}");
        };
        refused(
            "no-copy",
            &|run| run.supplied.restore = None,
            "no word of the store's copy",
        );
        refused(
            "cached",
            &|run| run.supplied.restore.as_mut().unwrap().cache_dropped = false,
            "an unwarmed run's page cache was not dropped",
        );
        refused(
            "fewer",
            &|run| run.cell.phases = vec![read("label-scan", 2)],
            "a measuring run reads as many as the table says",
        );
        refused(
            "none",
            &|run| run.cell.phases.clear(),
            "a measuring run reads one cell of a compacted base",
        );
        refused(
            "two",
            &|run| run.cell.phases.push(run.cell.phases[0].clone()),
            "a measuring run reads one cell of a compacted base",
        );
        // Only redb's one file says how many bytes a copy holds.
        if arm::ARM == "redb" {
            refused(
                "short-copy",
                &|run| run.supplied.restore.as_mut().unwrap().bytes += 1,
                "the bytes copied are not those of the store's file",
            );
        }
        let mut short = record.clone();
        short.restore.as_mut().unwrap().bytes += 1;
        assert_eq!(short.check().is_err(), arm::ARM == "redb");
        let mut theirs = of_engine(&record, "redb");
        theirs.mode = RunMode::Check;
        let proof = theirs.base_proof.as_mut().unwrap();
        assert!(proof.copied(u64::MAX).is_err());
        let listed = proof.files.iter().map(|file| file.bytes).sum();
        assert!(proof.copied(listed).is_ok());
    }

    #[test]
    fn a_run_is_refused_without_the_proof_of_its_own_store() {
        let base = Prepared::new("run-proof");
        let good = asked(&cell(false, vec![read("full-scan", 1)]), &base.proof);
        check_ok(&base.copy("good"), &good);
        let mut none = good.clone();
        none.supplied.base_proof = None;
        assert_eq!(
            refused(&base.copy("none"), &none),
            "no proof of the store's base"
        );

        let proof = Proof::read(&base.proof).unwrap();
        // Each refused before a phase ran, so that the run never ends.
        let with = |name: &str, proof: Proof| {
            let at = base.scratch.0.join(format!("{name}.proof"));
            fs::write(&at, serde_json::to_string(&proof).unwrap()).unwrap();
            let mut run = good.clone();
            run.supplied.base_proof = Some(at.to_str().unwrap().into());
            let ended = &mut || panic!("{name}: the run was not refused at its start");
            let said = check(&base.copy(name), &run, ended);
            said.unwrap_err().to_string()
        };
        let mut files = proof.clone();
        files.files[0].bytes += 1;
        assert_eq!(
            with("files", files),
            "the store's files are not those of the proof"
        );
        let commits = Proof {
            commits: proof.commits + 1,
            ..proof.clone()
        };
        assert_eq!(
            with("commits", commits),
            "the store does not hold what the proof says"
        );
        let edges = Proof {
            edges: proof.edges + 1,
            ..proof.clone()
        };
        assert_eq!(with("edges", edges), "a proof of another base");
        let loaded = Proof {
            kind: Kind::Loaded,
            maintained: Vec::new(),
            ..proof.clone()
        };
        assert_eq!(with("loaded", loaded), "a proof of another kind of base");
    }

    #[test]
    fn a_store_changed_before_the_reopen_or_wrong_in_a_row_is_refused_when_checked() {
        let base = Prepared::new("run-end");
        let run = asked(&cell(false, vec![read("full-scan", 1)]), &base.proof);
        let store = base.copy("changed");
        let said = check(&store, &run, &mut || {
            let database = arm::open(&store, &run.cell.settings)?;
            database.delete_edge(grax_core::EdgeId(0))?;
            arm::close(database, arm::CLOSE_LIMIT)?;
            Ok(())
        });
        assert_eq!(
            said.unwrap_err().to_string(),
            "the store does not hold what the proof says"
        );

        // One edge for another, and a proof of that store: only the rows show it, which a full
        // scan of the nodes does not read.
        let store = base.copy("wrong");
        let database = arm::open(&store, &run.cell.settings).unwrap();
        misplace_edge(&database, &fixture_input().fixture().unwrap());
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let at = base.scratch.0.join("wrong.proof");
        let proof = Proof::read(&base.proof).unwrap().remade(&store).unwrap();
        fs::write(&at, serde_json::to_string(&proof).unwrap()).unwrap();
        let mut run = run.clone();
        run.supplied.base_proof = Some(at.to_str().unwrap().into());
        let copy = base.scratch.0.join("wrong-copy");
        restore(&store, &copy, &mut || Duration::ZERO).unwrap();
        let said = refused(&copy, &run);
        assert!(
            said.starts_with("node ") && said.contains(": another "),
            "{said}"
        );
    }

    #[test]
    fn a_store_with_an_index_job_due_is_refused_once_opened() {
        let base = Prepared::new("run-due");
        let run = asked(&cell(false, vec![read("full-scan", 1)]), &base.proof);
        let store = base.copy("due");
        let database = arm::open(&store, &run.cell.settings).unwrap();
        database
            .create_index(grax_core::LabelId(0), grax_core::PropKeyId(0))
            .unwrap();
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let at = base.scratch.0.join("due.proof");
        let proof = Proof::read(&base.proof).unwrap().remade(&store).unwrap();
        fs::write(&at, serde_json::to_string(&proof).unwrap()).unwrap();
        let mut run = run.clone();
        run.supplied.base_proof = Some(at.to_str().unwrap().into());
        let copy = base.scratch.0.join("due-copy");
        restore(&store, &copy, &mut || Duration::ZERO).unwrap();
        assert_eq!(refused(&copy, &run), "an index job is due");
    }

    #[test]
    fn a_phase_list_a_fixture_run_cannot_hold_is_refused_before_any_store() {
        let planned = |phases: Vec<Phase>| {
            let refused = plan(&fixture_input(), &phases, None).unwrap_err();
            refused.to_string()
        };
        assert_eq!(
            planned(vec![read("none", 1)]),
            "the fixture has no cell none"
        );
        assert_eq!(
            planned(vec![read("out-1", 1), read("first-read", 1)]),
            "the first read after an open is not the first of the run"
        );
        let apply = Phase::Apply {
            write_path: super::super::drive::WritePath::Ingest,
            edges_per_commit: 10_000,
            end: 90,
        };
        assert_eq!(planned(vec![apply]), "a burst is written to the burst base");
        assert_eq!(
            planned(vec![Phase::Maintain {}]),
            "a fixture run does not maintain"
        );
        let lookup = Phase::Lookup {
            observation: super::super::lookup::Observation::PostBurst,
            seed: 1,
            count: 1,
        };
        assert_eq!(planned(vec![lookup]), "a lookup is of a stream");
        let mut after = read("out-1", 1);
        if let Phase::Read { observation, .. } = &mut after {
            *observation = Observation::PostBurst;
        }
        assert_eq!(planned(vec![after]), "a burst is written to the burst base");
        assert!(plan(
            &fixture_input(),
            &[Phase::Quiesce {}, read("first-read", 1)],
            None
        )
        .is_ok());

        let of = |change: fn(&mut FixtureInput)| {
            let mut input = fixture_input();
            change(&mut input);
            plan(&input, &[read("out-1", 1)], None)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            of(|input| input.loaded = 89),
            "loaded is not the number of edges of that base"
        );
        assert_eq!(
            of(|input| input.base = Order::Burst),
            "loaded is not the number of edges of that base"
        );
        let burst = fixture_input().fixture().unwrap().base_edges(Order::Burst);
        let input = FixtureInput {
            base: Order::Burst,
            loaded: burst,
            ..fixture_input()
        };
        assert_eq!(
            plan(&input, &[read("out-1", 1)], None)
                .unwrap_err()
                .to_string(),
            "the compacted base is the complete one"
        );

        let warmed = cell(true, vec![read("first-read", 1)]);
        assert_eq!(
            expect_cell(&asked(&warmed, Path::new("none")))
                .unwrap_err()
                .to_string(),
            "the first read after an open has no warmed form"
        );
        // And by the run, with expectations made of the unwarmed cell.
        let base = Prepared::new("run-warmed-first");
        let mut run = asked(&cell(false, vec![read("first-read", 1)]), &base.proof);
        let expected = expect_cell(&run).unwrap();
        run.cell.warm = true;
        let ended = &mut || panic!("the run was not refused at its start");
        let said = check_run(&base.copy("copy"), &run, &expected, ended);
        assert_eq!(
            said.unwrap_err().to_string(),
            "the first read after an open has no warmed form"
        );
        let mut stream = cell(false, vec![read("out-1", 1)]);
        stream.input = Source::Stream(stream_input());
        assert_eq!(
            expect_cell(&asked(&stream, Path::new("none")))
                .unwrap_err()
                .to_string(),
            "a read is of a fixture"
        );
    }

    #[test]
    fn inputs_read_as_what_they_are_and_only_a_fixture_is_prepared_or_left_unheld() {
        let fixture = json!({"fixture": "tiny", "base": "complete", "loaded": 90,
            "edges_per_commit": 16});
        let read: Source = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(read, Source::Fixture(fixture_input()));
        assert_eq!(serde_json::to_value(&read).unwrap(), fixture);
        let stream = serde_json::to_value(stream_input()).unwrap();
        let read: Source = serde_json::from_value(stream.clone()).unwrap();
        assert_eq!(read, Source::Stream(stream_input()));
        assert_eq!(serde_json::to_value(&read).unwrap(), stream);

        let scratch = Scratch::new("run-unprepared");
        let (store, proof) = (scratch.0.join("base"), scratch.0.join("proof"));
        let prepare_of = |input: Source| {
            let mut cell = cell(false, Vec::new());
            cell.input = input;
            let run = asked(&cell, &proof);
            let made = prepare(&store, &run, &proof, &mut || Duration::ZERO, &mut pause);
            made.unwrap_err().to_string()
        };
        assert_eq!(
            prepare_of(Source::Stream(stream_input())),
            "only a fixture has a prepared store"
        );
        assert!(!store.exists() && !proof.exists());

        // Nor is it loaded, checked or compared as a stream's store is.
        let cell = cell(false, Vec::new());
        let said = load(&store, &cell.settings, &cell.input).unwrap_err();
        assert_eq!(
            said.to_string(),
            "a fixture's store is prepared, not loaded"
        );
        let files = Files {
            base: ["", ""],
            end: ["", ""],
            records: ["", ""],
        };
        let said = parity(&asked(&cell, &proof), &files).unwrap_err();
        assert_eq!(said.to_string(), "a fixture run is not compared by rows");
        assert!(!store.exists());
    }

    fn burst_input() -> FixtureInput {
        FixtureInput {
            base: Order::Burst,
            loaded: 63,
            ..fixture_input()
        }
    }

    fn burst(phases: Vec<Phase>) -> Cell {
        Cell {
            input: Source::Fixture(burst_input()),
            ..cell(false, phases)
        }
    }

    fn apply(write_path: WritePath, edges_per_commit: u64, end: u64) -> Phase {
        Phase::Apply {
            write_path,
            edges_per_commit,
            end,
        }
    }

    fn after(cell: &str, count: u64) -> Phase {
        Phase::Read {
            cell: cell.into(),
            observation: Observation::PostBurst,
            seed: 7,
            count,
        }
    }

    #[test]
    fn a_burst_is_written_to_a_copy_of_the_loaded_base_and_read_after() {
        let base = Prepared::of("burst", burst(Vec::new()));
        let proof = Proof::read(&base.proof).unwrap();
        assert_eq!((proof.kind, proof.edges), (Kind::Loaded, 63));
        assert!(proof.maintained.is_empty());
        let phases = vec![
            apply(WritePath::Ordinary, 8, 83),
            apply(WritePath::Ingest, 10_000, 103),
            after("out-1", 12),
            after("label-scan", 1),
            after("full-scan", 1),
        ];
        let mut run = asked(&burst(phases), &base.proof);
        run.supplied.cap_lifted = true;
        let record = check_ok(&base.copy("run"), &run);
        let end = record.fixture_end.as_ref().unwrap();
        assert_eq!((end.edges, end.commits), (103, proof.commits + 4));
        assert_eq!(end.checked, Checked::Rows);
        assert!(record.cap_lifted);
        assert_eq!(Record::read(&record.write().unwrap()).unwrap(), record);

        type Break = fn(&mut Record);
        let breaks: [Break; 5] = [
            |r| r.fixture_end.as_mut().unwrap().edges -= 1,
            |r| r.fixture_end.as_mut().unwrap().commits -= 1,
            |r| r.phases[0].details["commits"] = json!(1),
            |r| r.base_proof.as_mut().unwrap().kind = Kind::Compacted,
            |r| {
                let proof = r.base_proof.as_mut().unwrap();
                proof.maintained.push(Maintained::AlreadyAtFixedPoint);
            },
        ];
        for (at, break_it) in breaks.iter().enumerate() {
            let mut broken = record.clone();
            break_it(&mut broken);
            assert!(broken.check().is_err(), "{at}");
        }
        let mut stream = recorded(false, false);
        stream.cap_lifted = true;
        assert!(stream.check().is_err());
        let mut lifted = asked_of(&cell(false, Vec::new()));
        lifted.cell.input = Source::Stream(stream_input());
        lifted.cell.phases.clear();
        lifted.supplied.cap_lifted = true;
        let expected = expect_cell(&lifted).unwrap();
        let said = check_run(&base.copy("lifted"), &lifted, &expected, &mut || Ok(()));
        assert_eq!(
            said.unwrap_err().to_string(),
            "only a fixture run has the memory cap lifted"
        );
        let mut warmed = record.clone();
        warmed.cell["warm"] = json!(true);
        warmed.warm_up = recorded(true, false).warm_up;
        assert_eq!(warmed.check().unwrap_err(), WARMED_BURST);

        // One edge of the burst gone before the reopen.
        let store = base.copy("changed");
        let said = check(&store, &run, &mut || {
            let database = arm::open(&store, &run.cell.settings)?;
            database.delete_edge(grax_core::EdgeId(102))?;
            arm::close(database, arm::CLOSE_LIMIT)?;
            Ok(())
        });
        assert_eq!(
            said.unwrap_err().to_string(),
            "the store does not hold what the proof says"
        );

        // A base whose next edge would not have the id the fixture gives it.
        let store = base.copy("renumbered");
        let database = arm::open(&store, &run.cell.settings).unwrap();
        misplace_edge(&database, &burst_input().fixture().unwrap());
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let at = base.scratch.0.join("renumbered.proof");
        let proof = proof.remade(&store).unwrap();
        fs::write(&at, serde_json::to_string(&proof).unwrap()).unwrap();
        run.supplied.base_proof = Some(at.to_str().unwrap().into());
        let copy = base.scratch.0.join("renumbered-copy");
        restore(&store, &copy, &mut || Duration::ZERO).unwrap();
        assert_eq!(refused(&copy, &run), "the store gave an edge another id");
    }

    #[test]
    fn a_measuring_burst_is_ingest_and_its_reads_say_how_long_after_it_they_began() {
        let base = Prepared::of("burst-measured", burst(Vec::new()));
        let fixture = burst_input().fixture().unwrap();
        let tabled = |name: &str| after(name, cell_named(&fixture, name).unwrap().count);
        let written = apply(WritePath::Ingest, 10_000, 103);
        let phases = vec![written, tabled("out-1"), tabled("label-scan")];
        let mut run = asked(&burst(phases), &base.proof);
        measuring(&mut run);
        let record = measure(&base.copy("good"), &run, &mut || Ok(())).unwrap();
        assert_eq!(
            record.fixture_end.as_ref().unwrap().checked,
            Checked::Counts
        );
        for phase in &record.phases[1..] {
            assert!(phase.figures.contains_key(GAP_FIGURE));
        }
        assert_eq!(Record::read(&record.write().unwrap()).unwrap(), record);
        let mut ungapped = record.clone();
        ungapped.phases[2].figures.remove(GAP_FIGURE);
        assert!(ungapped.check().is_err());
        let mut ordinary = record.clone();
        for of in [
            &mut ordinary.phases[0].details,
            &mut ordinary.cell["phases"][0],
        ] {
            of["write_path"] = json!("ordinary");
        }
        assert_eq!(ordinary.check().unwrap_err(), OTHER_BURST);

        // A part of the burst, and the burst in two parts.
        let to = |record: &mut Record, at: usize, end: u64| {
            record.phases[at].details["end"] = json!(end);
            record.cell["phases"][at]["end"] = json!(end);
        };
        let mut part = record.clone();
        to(&mut part, 0, 93);
        assert_eq!(part.check().unwrap_err(), WHOLE_BURST);
        let mut split = record.clone();
        let mut first = PhaseRecord::new("apply", &json!({}), Figures::new()).unwrap();
        first.details = record.phases[0].details.clone();
        split.phases.insert(0, first);
        let asked = record.cell["phases"][0].clone();
        split.cell["phases"]
            .as_array_mut()
            .unwrap()
            .insert(0, asked);
        to(&mut split, 0, 93);
        assert_eq!(split.check().unwrap_err(), WHOLE_BURST);

        let parts = |phases: Vec<Phase>| {
            let mut run = run.clone();
            run.cell.phases = phases;
            run
        };
        for (name, run) in [
            (
                "part",
                parts(vec![
                    apply(WritePath::Ingest, 10_000, 93),
                    tabled("label-scan"),
                ]),
            ),
            (
                "split",
                parts(vec![
                    apply(WritePath::Ingest, 10_000, 93),
                    Phase::Quiesce {},
                    apply(WritePath::Ingest, 10_000, 103),
                    tabled("out-1"),
                ]),
            ),
            ("none", parts(Vec::new())),
        ] {
            let ended = &mut || panic!("{name}: the run was not refused at its start");
            let said = measure(&base.copy(name), &run, ended).unwrap_err();
            assert_eq!(said.to_string(), WHOLE_BURST, "{name}");
        }

        for (name, other) in [
            ("ordinary", apply(WritePath::Ordinary, 10_000, 103)),
            ("small", apply(WritePath::Ingest, 8, 103)),
        ] {
            let mut run = run.clone();
            run.cell.phases[0] = other;
            let ended = &mut || panic!("{name}: the run was not refused at its start");
            let said = measure(&base.copy(name), &run, ended).unwrap_err();
            assert_eq!(said.to_string(), OTHER_BURST);
        }
    }

    #[test]
    fn a_burst_that_the_base_or_the_fixture_cannot_take_is_refused() {
        let input = burst_input();
        let planned = |phases: &[Phase], commits| {
            let refused = plan(&input, phases, commits).unwrap_err();
            refused.to_string()
        };
        let written = |per, end| apply(WritePath::Ingest, per, end);
        for phases in [
            vec![written(10_000, 104)],
            vec![written(10_000, 62)],
            vec![written(0, 103)],
            vec![written(8, 83), written(8, 82)],
        ] {
            assert_eq!(
                planned(&phases, Some(1)),
                "not a burst of this fixture",
                "{phases:?}"
            );
        }
        assert_eq!(
            planned(&[written(8, 83)], None),
            "a burst is expected from its base's proof"
        );
        assert_eq!(
            planned(&[after("out-1", 1)], Some(1)),
            "no burst to read after"
        );
        assert_eq!(
            planned(&[written(8, 63), after("out-1", 1)], Some(1)),
            "no burst to read after"
        );
        assert_eq!(
            planned(&[read("out-1", 1)], Some(1)),
            "the compacted base is the complete one"
        );
        // The planted nodes have their degrees only once the whole burst is written.
        let early = planned(&[written(8, 83), after("out-1", 1)], Some(1));
        assert!(early.contains("edges here"), "{early}");
        let mut warmed = burst(vec![written(8, 83), after("label-scan", 1)]);
        warmed.warm = true;
        let said = expect_cell(&asked(&warmed, Path::new("none"))).unwrap_err();
        assert_eq!(said.to_string(), WARMED_BURST);
    }

    #[test]
    fn a_restore_says_the_bytes_and_the_time_of_its_copy() {
        let scratch = Scratch::new("run-restore");
        let (from, to) = (scratch.0.join("from"), scratch.0.join("to"));
        fs::write(&from, "abc").unwrap();
        let mut readings = [5, 12].into_iter().map(Duration::from_nanos);
        let said = restore(&from, &to, &mut || readings.next().unwrap()).unwrap();
        assert_eq!(said, "{\"bytes\":3,\"nanos\":7}\n");
        assert_eq!(fs::read_to_string(&to).unwrap(), "abc");
    }
}
