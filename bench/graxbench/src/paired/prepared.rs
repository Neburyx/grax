//! A prepared store: the fixture loaded, maintained and waited for, the proof of what it then held,
//! and the full copy of it that a run reads.

use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::Path,
    time::Duration,
};

use grax_storage::{Database, MaintenanceOutcome};
use serde::{Deserialize, Serialize};

use super::{
    fixture::{Fixture, Order},
    fixture_store,
    quiesce::{self, Verdict, RULE},
    record::{publish, publishable},
    settings::Requested,
    Outcome,
};
use crate::arm;

/// What differs between the two builds: which files prove a store.
#[path = "../../../paired-arms/prepared_arm.rs"]
mod prepared_arm;

/// How much of a file is held while it is copied.
const PIECE: usize = 1 << 20;

/// How many calls of `maintain` a preparation may take to reach a fixed point.
pub(super) const CALLS: usize = 4;

/// What one call of `maintain` reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Maintained {
    WorkPerformed,
    AlreadyAtFixedPoint,
}

/// One file of a store, by its name within it and its size.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listed {
    pub name: String,
    pub bytes: u64,
}

/// What a prepared store was left as before it was closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Loaded and maintained.
    Compacted,
    /// Loaded only.
    Loaded,
}

/// What a prepared store held once it was checked and closed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proof {
    pub engine: String,
    pub kind: Kind,
    pub commits: u64,
    pub edges: u64,
    /// The edges to a commit of the load, and the settings the store was made and loaded with.
    pub edges_per_commit: u64,
    pub settings: Requested,
    /// What each call of `maintain` reported, in order.
    pub maintained: Vec<Maintained>,
    /// How the wait after `maintain` ended.
    pub quiescence: Verdict,
    pub files: Vec<Listed>,
    /// What the files show, and what they do not.
    pub files_say: String,
}

/// What a preparation makes, and from what.
#[derive(Clone, Copy)]
pub struct Base<'a> {
    /// Where the store is made. It must not exist.
    pub store: &'a Path,
    pub requested: &'a Requested,
    pub fixture: &'a Fixture,
    /// Where its proof is put.
    pub proof: &'a Path,
    /// Which base: the complete one is maintained, the burst's is only loaded, so that a burst
    /// meets the engine as a load leaves it.
    pub order: Order,
}

impl Kind {
    /// What a base of `order` is prepared as.
    pub fn of(order: Order) -> Self {
        match order {
            Order::Complete => Kind::Compacted,
            Order::Burst => Kind::Loaded,
        }
    }
}

/// Makes the base and puts its proof in place. The store is not to be opened again: every run reads
/// or writes a copy of it.
pub fn prepare(
    base: Base,
    per_commit: u64,
    clock: &mut dyn FnMut() -> Duration,
    pause: &mut dyn FnMut(Duration),
) -> Outcome<Proof> {
    prepare_with(base, per_commit, &mut maintain, clock, pause)
}

/// The preparation, with whatever maintains the store.
fn prepare_with(
    base: Base,
    per_commit: u64,
    maintain: &mut dyn FnMut(&mut Database) -> Outcome<Vec<Maintained>>,
    clock: &mut dyn FnMut() -> Duration,
    pause: &mut dyn FnMut(Duration),
) -> Outcome<Proof> {
    let mut database = arm::create(base.store, base.requested)?;
    // Before the work, which a place that cannot be written would waste.
    publishable(base.store, base.proof)?;
    fixture_store::load(&database, base.fixture, base.order, per_commit)?;
    let maintained = match Kind::of(base.order) {
        Kind::Compacted => maintain(&mut database)?,
        Kind::Loaded => Vec::new(),
    };
    let quiet = quiesce::await_quiescence(&database, &RULE, clock, pause)?;
    arm::close(database, arm::CLOSE_LIMIT)?;
    seal(base, per_commit, maintained, quiet.verdict)
}

/// Calls `maintain` until it reports a fixed point.
pub(super) fn maintain(database: &mut Database) -> Outcome<Vec<Maintained>> {
    until_fixed(&mut || {
        Ok(match database.maintain()? {
            MaintenanceOutcome::WorkPerformed => Maintained::WorkPerformed,
            MaintenanceOutcome::AlreadyAtFixedPoint => Maintained::AlreadyAtFixedPoint,
        })
    })
}

fn until_fixed(call: &mut dyn FnMut() -> Outcome<Maintained>) -> Outcome<Vec<Maintained>> {
    let mut reported = Vec::new();
    while reported.len() < CALLS {
        reported.push(call()?);
        if reported.last() == Some(&Maintained::AlreadyAtFixedPoint) {
            return Ok(reported);
        }
    }
    Err(format!("maintain reached no fixed point in {CALLS} calls").into())
}

/// Refuses what does not show a store left as its kind says: maintained to a fixed point, or not
/// maintained at all.
fn settled(
    engine: &str,
    kind: Kind,
    maintained: &[Maintained],
    quiescence: &Verdict,
) -> Outcome<()> {
    match kind {
        Kind::Compacted if maintained.last() != Some(&Maintained::AlreadyAtFixedPoint) => {
            Err("the store was not maintained to a fixed point".into())
        }
        Kind::Loaded if !maintained.is_empty() => Err("a loaded store was maintained".into()),
        _ => witness(engine, kind, quiescence),
    }
}

/// Refuses what the wait before the close saw, where it is not of a store of `engine` and `kind`.
/// Both builds judge both engines' proofs, so this goes by the proof's engine and not the build's.
fn witness(engine: &str, kind: Kind, quiescence: &Verdict) -> Outcome<()> {
    let shown = match (engine, quiescence) {
        // Compacted: no file left at the first level, and some below it.
        ("rocksdb", Verdict::Quiet { last, .. }) => {
            kind == Kind::Loaded
                || last.level_files[0] == 0 && last.level_files.iter().any(|&files| files > 0)
        }
        // redb has no levels to look at: the outcomes of `maintain` are all there is.
        ("redb", Verdict::NoBackgroundWork) => true,
        _ => false,
    };
    match shown {
        true => Ok(()),
        false => Err(format!("not the levels of a {kind:?} {engine} store: {quiescence:?}").into()),
    }
}

/// Opens the closed store, checks every row, closes it and puts its proof in place.
fn seal(
    base: Base,
    per_commit: u64,
    maintained: Vec<Maintained>,
    quiescence: Verdict,
) -> Outcome<Proof> {
    let Base {
        store,
        requested,
        fixture,
        proof,
        order,
    } = base;
    let kind = Kind::of(order);
    settled(arm::ARM, kind, &maintained, &quiescence)?;
    // The check opens the store, which changes its files, so they are listed after it.
    let database = arm::open(store, requested)?;
    let edges = fixture.base_edges(order);
    fixture_store::check(&database, fixture, order, edges)?;
    let commits = database.commit_seq()?;
    arm::close(database, arm::CLOSE_LIMIT)?;

    let made = Proof {
        engine: arm::ARM.into(),
        kind,
        commits,
        edges,
        edges_per_commit: per_commit,
        settings: *requested,
        maintained,
        quiescence,
        files: prepared_arm::files(store)?,
        files_say: prepared_arm::SAYS.into(),
    };
    publish(&serde_json::to_string(&made)?, proof, &mut |_| {})?;
    Ok(made)
}

/// The files that prove the store at `store`, as this build's engine lists them.
pub fn files_of(store: &Path) -> Outcome<Vec<Listed>> {
    prepared_arm::files(store)
}

impl Proof {
    pub fn read(at: &Path) -> Outcome<Self> {
        let proof: Self = serde_json::from_str(&fs::read_to_string(at)?)?;
        proof.settled()?;
        Ok(proof)
    }

    /// Refuses the proof of a base of another size or kind than the run's.
    pub fn is_of(&self, edges: u64, kind: Kind) -> Outcome<()> {
        if self.edges != edges {
            return Err("a proof of another base".into());
        }
        if self.kind != kind {
            return Err("a proof of another kind of base".into());
        }
        self.settled()
    }

    /// Refuses the proof of a base loaded at another grouping or with other settings than the
    /// run's: the run's record states both as fact of the store it read.
    pub fn is_loaded_as(&self, edges_per_commit: u64, settings: &Requested) -> Outcome<()> {
        if self.edges_per_commit != edges_per_commit {
            return Err("the base was loaded at another number of edges to a commit".into());
        }
        if self.settings != *settings {
            return Err("the base was loaded with other settings than the run's".into());
        }
        Ok(())
    }

    fn settled(&self) -> Outcome<()> {
        settled(&self.engine, self.kind, &self.maintained, &self.quiescence)
    }

    /// Refuses a count of copied bytes that is not the size of a redb store's one file. A RocksDB
    /// copy holds more than the files its proof lists, so its count cannot be held to them.
    pub fn copied(&self, bytes: u64) -> Outcome<()> {
        let listed: u64 = self.files.iter().map(|file| file.bytes).sum();
        if self.engine == "redb" && bytes != listed {
            return Err("the bytes copied are not those of the store's file".into());
        }
        Ok(())
    }

    /// This proof with the files and counts of another store, for a test that plants a fault no
    /// preparation would let pass.
    #[cfg(test)]
    pub fn remade(mut self, store: &Path) -> Outcome<Self> {
        let database = arm::open(store, &Requested::defaults(32 << 20))?;
        (self.commits, self.edges) = (database.commit_seq()?, database.edge_count()?);
        arm::close(database, arm::CLOSE_LIMIT)?;
        self.files = prepared_arm::files(store)?;
        Ok(self)
    }

    /// Refuses, before it is opened, a copy that is not of the store this proof was made of.
    pub fn compare_files(&self, copy: &Path) -> Outcome<()> {
        if self.engine != arm::ARM {
            return Err(format!("a proof of a {} store", self.engine).into());
        }
        self.settled()?;
        let found = prepared_arm::files(copy)?;
        if found != self.files {
            return Err("the store's files are not those of the proof".into());
        }
        Ok(())
    }

    /// Refuses an opened copy that holds another number of commits or edges.
    pub fn compare_counts(&self, database: &Database) -> Outcome<()> {
        if database.commit_seq()? != self.commits || database.edge_count()? != self.edges {
            return Err("the store does not hold what the proof says".into());
        }
        Ok(())
    }
}

/// Copies the store at `from` to `to`, which must not exist, byte by byte: no link, and no copy
/// within the file system, which may share the bytes instead of writing them. Each file is flushed
/// to disk, so that dropping the cache afterwards drops it. Returns the bytes written.
pub fn copy(from: &Path, to: &Path) -> Outcome<u64> {
    let held = fs::symlink_metadata(from)?;
    if held.is_dir() {
        fs::create_dir(to)?;
        let mut bytes = 0;
        for entry in fs::read_dir(from)? {
            let name = entry?.file_name();
            bytes += copy(&from.join(&name), &to.join(&name))?;
        }
        File::open(to)?.sync_all()?;
        Ok(bytes)
    } else if held.is_file() {
        let mut file = File::create_new(to)?;
        write_all_of(&mut File::open(from)?, &mut file, held.len())?;
        file.sync_all()?;
        Ok(held.len())
    } else {
        Err(format!("{}: neither a file nor a directory", from.display()).into())
    }
}

/// Writes what `from` gives, which must be `bytes` long.
fn write_all_of(from: &mut dyn Read, to: &mut dyn Write, bytes: u64) -> io::Result<()> {
    let mut piece = vec![0; PIECE];
    let mut written = 0;
    loop {
        let read = match from.read(&mut piece) {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        to.write_all(&piece[..read])?;
        written += read as u64;
    }
    if written != bytes {
        return Err(io::Error::other(format!(
            "{written} bytes copied of a file of {bytes}"
        )));
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use std::os::unix::fs::MetadataExt;

    use grax_core::{NodeId, PropMap, RelTypeId};

    use super::{
        super::{
            fixture::{tests::made, Shape},
            quiesce::EngineWork,
            tests::{pause, Scratch},
        },
        *,
    };

    /// One edge for another, to a node it did not lead to: every count stays.
    pub(in crate::paired) fn misplace_edge(database: &Database, fixture: &Fixture) {
        let edge = fixture.edge(Order::Complete, 0).unwrap();
        let src = NodeId(edge.src);
        let (held, _, _) = database.out_neighbors(src).unwrap()[0];
        database.delete_edge(held).unwrap();
        database
            .create_edge(src, src, RelTypeId(0), PropMap::new())
            .unwrap();
    }

    #[test]
    fn each_engine_s_compacted_store_is_told_by_its_own_wait() {
        let quiet = |level_files| Verdict::Quiet {
            samples: 11,
            last: EngineWork {
                level_files,
                ..EngineWork::default()
            },
            window: Duration::ZERO,
        };
        let held = |engine, wait: &Verdict| witness(engine, Kind::Compacted, wait).is_ok();
        // A loaded store may have files at any level, and was waited for all the same.
        let loaded = |wait: &Verdict| settled("rocksdb", Kind::Loaded, &[], wait).is_ok();
        assert!(loaded(&quiet([1, 0, 0, 0, 0, 0, 0])));
        assert!(!loaded(&Verdict::NoBackgroundWork));
        let maintained = [Maintained::AlreadyAtFixedPoint];
        let wait = quiet([0, 1, 0, 0, 0, 0, 0]);
        assert!(settled("rocksdb", Kind::Loaded, &maintained, &wait).is_err());
        assert!(held("rocksdb", &quiet([0, 0, 0, 0, 0, 0, 1])));
        assert!(held("rocksdb", &quiet([0, 1, 0, 0, 0, 0, 0])));
        assert!(!held("rocksdb", &quiet([1, 0, 0, 0, 0, 0, 1])));
        assert!(!held("rocksdb", &quiet([0; 7])));
        assert!(!held("rocksdb", &Verdict::NoBackgroundWork));
        assert!(held("redb", &Verdict::NoBackgroundWork));
        assert!(!held("redb", &quiet([0, 0, 0, 0, 0, 0, 1])));
        assert!(!held("other", &Verdict::NoBackgroundWork));
    }

    fn settings() -> Requested {
        Requested::defaults(32 << 20)
    }

    fn prepared(scratch: &Scratch, fixture: &Fixture) -> (std::path::PathBuf, Proof) {
        let store = scratch.0.join("base");
        let proof = scratch.0.join("proof");
        let requested = settings();
        let base = Base {
            store: &store,
            requested: &requested,
            fixture,
            proof: &proof,
            order: Order::Complete,
        };
        let made = prepare(base, 16, &mut || Duration::ZERO, &mut pause).unwrap();
        assert_eq!(Proof::read(&proof).unwrap(), made);
        (store, made)
    }

    fn inodes(path: &Path) -> Vec<u64> {
        let held = fs::symlink_metadata(path).unwrap();
        let mut found = vec![held.ino()];
        if held.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                found.extend(inodes(&entry.unwrap().path()));
            }
        }
        found
    }

    #[test]
    fn two_copies_of_a_prepared_store_match_its_proof_and_hold_its_rows() {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new("prepared");
        let (store, proof) = prepared(&scratch, &fixture);
        assert_eq!(proof.engine, arm::ARM);
        assert_eq!(proof.edges, 90);
        assert!(!proof.files.is_empty());
        let held = inodes(&store);
        for name in ["first", "second"] {
            let copied = scratch.0.join(name);
            assert!(copy(&store, &copied).unwrap() > 0);
            assert!(copy(&store, &copied).is_err());
            // No link to the prepared store. A clone would pass this too.
            assert!(inodes(&copied).iter().all(|inode| !held.contains(inode)));
            proof.compare_files(&copied).unwrap();
            let database = arm::open(&copied, &settings()).unwrap();
            proof.compare_counts(&database).unwrap();
            fixture_store::check(&database, &fixture, Order::Complete, 90).unwrap();
            for wrong in [
                Proof {
                    commits: proof.commits + 1,
                    ..proof.clone()
                },
                Proof {
                    edges: proof.edges + 1,
                    ..proof.clone()
                },
            ] {
                assert!(wrong.compare_counts(&database).is_err());
            }
            arm::close(database, arm::CLOSE_LIMIT).unwrap();
        }
        // Reading a copy left the prepared store as its proof has it.
        proof.compare_files(&store).unwrap();
        let other = Proof {
            engine: "other".into(),
            ..proof.clone()
        };
        assert!(other.compare_files(&store).is_err());
    }

    #[test]
    fn a_store_that_was_not_compacted_is_told_from_the_prepared_one_by_its_files() {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new("uncompacted");
        let (_, proof) = prepared(&scratch, &fixture);
        let store = scratch.0.join("loaded");
        let database = arm::create(&store, &settings()).unwrap();
        // The same writes in the same order, closed once in between so that the engine holds them
        // in parts. A store closed once, with a single table file to a family, has the files of a
        // compacted one: compacting it only moves them.
        fixture_store::load_rows(&database, &fixture, Order::Complete, 16).unwrap();
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let database = arm::open(&store, &settings()).unwrap();
        fixture_store::build_index(&database, 1_024).unwrap();
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        // Checked as the prepared one was, so that only `maintain` and the wait differ.
        let database = arm::open(&store, &settings()).unwrap();
        fixture_store::check(&database, &fixture, Order::Complete, 90).unwrap();
        proof.compare_counts(&database).unwrap();
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let said = proof.compare_files(&store).unwrap_err().to_string();
        assert_eq!(said, "the store's files are not those of the proof");
    }

    #[test]
    fn maintain_is_called_until_a_fixed_point_and_at_most_four_times() {
        use Maintained::{AlreadyAtFixedPoint as Fixed, WorkPerformed as Work};
        let run = |answers: &[Maintained]| {
            let mut calls = 0;
            let reported = until_fixed(&mut || {
                calls += 1;
                Ok(answers[calls - 1])
            });
            (reported.ok(), calls)
        };
        assert_eq!(run(&[Fixed, Work]), (Some(vec![Fixed]), 1));
        assert_eq!(
            run(&[Work, Work, Work, Fixed]),
            (Some(vec![Work, Work, Work, Fixed]), 4)
        );
        assert_eq!(run(&[Work, Work, Work, Work, Fixed]), (None, 4));
        assert!(until_fixed(&mut || Err("no".into())).is_err());
    }

    #[test]
    fn a_preparation_that_did_not_maintain_to_a_fixed_point_leaves_no_proof() {
        type Step = fn(&mut Database) -> Outcome<Vec<Maintained>>;
        let fixture = made(Shape::tiny());
        let steps: [(&str, Step); 3] = [
            ("skipped", |_| Ok(Vec::new())),
            ("failed", |_| Err("maintain failed".into())),
            ("unfinished", |database| {
                maintain(database)?;
                Ok(vec![Maintained::WorkPerformed])
            }),
        ];
        for (name, mut step) in steps {
            let scratch = Scratch::new(name);
            refused_without_a_proof(&scratch, &fixture, &mut step);
        }
    }

    pub(super) fn refused_without_a_proof(
        scratch: &Scratch,
        fixture: &Fixture,
        step: &mut dyn FnMut(&mut Database) -> Outcome<Vec<Maintained>>,
    ) -> String {
        let base = Base {
            store: &scratch.0.join("base"),
            requested: &settings(),
            fixture,
            proof: &scratch.0.join("proof"),
            order: Order::Complete,
        };
        let said = prepare_with(base, 16, step, &mut || Duration::ZERO, &mut pause).unwrap_err();
        let left: Vec<_> = fs::read_dir(&scratch.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, ["base"]);
        said.to_string()
    }

    #[test]
    fn a_proof_that_shows_no_fixed_point_is_refused_when_read_and_compared() {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new("unsettled");
        let (store, proof) = prepared(&scratch, &fixture);
        assert_eq!(
            proof.maintained.last(),
            Some(&Maintained::AlreadyAtFixedPoint)
        );
        for maintained in [Vec::new(), vec![Maintained::WorkPerformed]] {
            let wrong = Proof {
                maintained,
                ..proof.clone()
            };
            assert!(wrong.compare_files(&store).is_err());
            let at = scratch.0.join("wrong");
            fs::write(&at, serde_json::to_string(&wrong).unwrap()).unwrap();
            assert!(Proof::read(&at).is_err());
        }
    }

    #[test]
    fn a_store_with_a_wrong_edge_and_equal_counts_leaves_no_proof() {
        let fixture = made(Shape::tiny());
        let scratch = Scratch::new("wrong-edge");
        let (_, good) = prepared(&scratch, &fixture);
        let store = scratch.0.join("wrong");
        let database = arm::create(&store, &settings()).unwrap();
        fixture_store::load(&database, &fixture, Order::Complete, 16).unwrap();
        misplace_edge(&database, &fixture);
        assert_eq!(database.edge_count().unwrap(), good.edges);
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let requested = settings();
        let proof = scratch.0.join("wrong-proof");
        let base = Base {
            store: &store,
            requested: &requested,
            fixture: &fixture,
            proof: &proof,
            order: Order::Complete,
        };
        // What the good preparation saw, so that only the rows differ.
        assert!(seal(base, 16, good.maintained, good.quiescence).is_err());
        assert!(!proof.exists());
    }

    #[test]
    fn a_copy_that_comes_short_or_long_is_refused_and_so_is_a_link() {
        let mut to = Vec::new();
        write_all_of(&mut &b"abc"[..], &mut to, 3).unwrap();
        assert_eq!(to, b"abc");
        for bytes in [2, 4] {
            assert!(write_all_of(&mut &b"abc"[..], &mut Vec::new(), bytes).is_err());
        }
        let scratch = Scratch::new("linked");
        let from = scratch.0.join("from");
        fs::create_dir(&from).unwrap();
        // To a file that is there: following it would copy.
        fs::write(scratch.0.join("real"), "x").unwrap();
        std::os::unix::fs::symlink("../real", from.join("link")).unwrap();
        assert!(copy(&from, &scratch.0.join("to")).is_err());
    }
}
