//! A fixed sample of one-hop adjacency lookups: which nodes it reads, what it must find, computed
//! from the stream alone, and reading it from a store, timed when measuring.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use grax_core::NodeId;
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    latency,
    observe::WARM_UP_SEED,
    second::{each_list, mix::mix, Stream, HELD},
    Outcome,
};

/// The longest sample. Its latencies are held in memory.
const MAX_SAMPLE: u64 = 1_000_000;

/// The point of a run a lookup phase is taken at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Observation {
    /// After the last write, with nothing between.
    PostBurst,
    /// After the engine was seen quiet, with no `maintain` since the last write.
    NaturallyQuiescent,
    /// After `maintain` and then after the engine was seen quiet.
    AfterCompaction,
}

/// What has been done to a store, as far as an observation asks. A run's phases are told to it in
/// order, when its expectations are made and again when its record is checked.
#[derive(Clone, Copy, Debug, Default)]
pub struct Since {
    burst: bool,
    compacted: bool,
    quiet: bool,
}

impl Since {
    pub fn apply(&mut self, wrote: bool) {
        self.burst = wrote;
        if wrote {
            (self.compacted, self.quiet) = (false, false);
        }
    }

    pub fn maintain(&mut self) {
        (self.burst, self.compacted, self.quiet) = (false, true, false);
    }

    pub fn quiesce(&mut self) {
        (self.burst, self.quiet) = (false, true);
    }

    /// Whether the phases so far make `observation`. A lookup ends the burst.
    pub fn lookup(&mut self, observation: Observation) -> bool {
        let made = match observation {
            Observation::PostBurst => self.burst,
            Observation::NaturallyQuiescent => self.quiet && !self.compacted,
            Observation::AfterCompaction => self.quiet && self.compacted,
        };
        self.burst = false;
        made
    }
}

/// What the lookups of one sample returned: how many edges, and a digest of each answer in turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answers {
    pub found: Found,
    /// How many different nodes the sample reads.
    pub distinct: u64,
}

/// What a sample of lookups returned.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Found {
    pub edges: u64,
    pub digest: u64,
}

impl Found {
    /// Adds the answer for `node`: `(edge, relationship type, destination)` by edge id.
    fn add(&mut self, node: u64, out: &[(u64, u64, u64)]) {
        self.edges += out.len() as u64;
        let edges = out.iter().flat_map(|&(edge, ty, to)| [edge, ty, to]);
        self.digest = [node, out.len() as u64]
            .into_iter()
            .chain(edges)
            .fold(self.digest, |digest, word| mix(digest ^ word));
    }
}

/// Refuses a sample that is empty, too long or drawn with the warm-up's seed.
pub fn check_sample(seed: u64, count: u64) -> Outcome<()> {
    if count == 0 || count > MAX_SAMPLE || seed == WARM_UP_SEED {
        return Err("not a lookup sample: its count or its seed".into());
    }
    Ok(())
}

/// The node each lookup starts from, the same in both builds. Node ids are dense. The seed is mixed
/// before the position is added, so that neighbouring seeds draw unrelated samples.
fn sample_nodes(seed: u64, count: u64, nodes: u64) -> impl Iterator<Item = u64> {
    let start = mix(seed);
    (0..count).map(move |read| mix(start.wrapping_add(read)) % nodes)
}

fn distinct_nodes(seed: u64, count: u64, nodes: u64) -> u64 {
    sample_nodes(seed, count, nodes)
        .collect::<BTreeSet<_>>()
        .len() as u64
}

/// What the sample must find in a store holding the first `edges` edges of `stream`.
pub fn expected_answers(stream: &Stream, edges: u64, seed: u64, count: u64) -> Answers {
    answers_within(stream, edges, seed, count, HELD)
}

/// [`expected_answers`], with [`each_list`] holding at most `limit` entries.
fn answers_within(stream: &Stream, edges: u64, seed: u64, count: u64, limit: u64) -> Answers {
    let held = || (0..edges).filter_map(|id| stream.edge(id));
    let mut leaving: BTreeMap<u64, u64> = sample_nodes(seed, count, stream.nodes())
        .map(|node| (node, 0))
        .collect();
    for edge in held() {
        if let Some(leaving) = leaving.get_mut(&edge.src) {
            *leaving += 1;
        }
    }
    let mut found = Found::default();
    each_list(
        sample_nodes(seed, count, stream.nodes()),
        |node| leaving[&node],
        held,
        limit,
        |node, out| {
            found.add(node, out);
            Ok(())
        },
    )
    .expect("nothing is refused");
    Answers {
        found,
        distinct: distinct_nodes(seed, count, stream.nodes()),
    }
}

/// The nearest-rank 99th percentile.
fn p99(mut latencies: Vec<Duration>) -> Option<Duration> {
    latencies.sort_unstable();
    let rank = (latencies.len() * 99).div_ceil(100);
    latencies.get(rank.checked_sub(1)?).copied()
}

/// Reads the sample. With a clock, each lookup is timed on its own and the p99 returned; without
/// one, no time is read.
pub fn read_sample(
    database: &Database,
    nodes: u64,
    seed: u64,
    count: u64,
    mut clock: Option<&mut dyn FnMut() -> Duration>,
) -> Outcome<(Found, Option<Duration>)> {
    let mut latencies = Vec::with_capacity(if clock.is_some() { count as usize } else { 0 });
    let mut answers = Found::default();
    for node in sample_nodes(seed, count, nodes) {
        let timer = clock
            .as_mut()
            .map(|clock| &mut **clock as &mut dyn FnMut() -> Duration);
        let (found, span) = latency::timed(timer, || {
            let found = database.out_neighbors(NodeId(node));
            latency::note("looked up");
            found
        })?;
        if let Some((start, end)) = span {
            latencies.push(end.checked_sub(start).ok_or("the clock went backwards")?);
        }
        let mut out: Vec<_> = found
            .into_iter()
            .map(|(edge, other, ty)| (edge.0, u64::from(ty.0), other.0))
            .collect();
        out.sort_unstable();
        answers.add(node, &out);
    }
    Ok((answers, p99(latencies)))
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            observe::warm_up_nodes,
            second::{Payload, TUNING},
        },
        *,
    };

    /// The draws, from a separate computation of the written rule.
    #[test]
    fn the_sample_is_the_written_out_one() {
        assert_eq!(
            sample_nodes(1, 5, 1000).collect::<Vec<_>>(),
            [158, 915, 227, 575, 435]
        );
        assert_eq!(
            sample_nodes(1, 4, 1000).collect::<Vec<_>>(),
            sample_nodes(1, 9, 1000).take(4).collect::<Vec<_>>()
        );
        assert_eq!(distinct_nodes(1, 12, 10), 7);
    }

    #[test]
    fn neighbouring_seeds_share_few_nodes() {
        // So many nodes that two unrelated samples hardly ever meet.
        const NODES: u64 = 1 << 40;
        let shared = |first: Vec<u64>, second: Vec<u64>| {
            let first: BTreeSet<_> = first.into_iter().collect();
            second.iter().filter(|node| first.contains(node)).count()
        };
        let sample = |seed| sample_nodes(seed, 10_000, NODES).collect();
        for seed in [1, 7, WARM_UP_SEED - 1] {
            let met = shared(sample(seed), sample(seed + 1));
            assert!(met <= 5, "{seed}: {met}");
        }
        let warm_up: Vec<_> = warm_up_nodes(NODES).collect();
        let met = shared(warm_up, sample(WARM_UP_SEED + 1));
        assert!(met <= 5, "{met}");
    }

    #[test]
    fn expected_answers_are_the_stream_s_edges_of_each_sampled_node() {
        let stream = Stream::new(TUNING, 30, Payload::OneProperty).unwrap();
        let mut by_hand = Found::default();
        for node in sample_nodes(7, 6, stream.nodes()) {
            let out: Vec<_> = (0..20)
                .filter_map(|id| stream.edge(id))
                .filter(|edge| edge.src == node)
                .map(|edge| (edge.id, edge.relation, edge.dst))
                .collect();
            by_hand.add(node, &out);
        }
        let expected = expected_answers(&stream, 20, 7, 6);
        assert_eq!(expected.found, by_hand);
        let sampled: BTreeSet<_> = sample_nodes(7, 6, stream.nodes()).collect();
        assert_eq!(expected.distinct, sampled.len() as u64);
        assert!(by_hand.edges > 0);
        // A block at a time, with repeats of a node in and across blocks.
        for limit in [1, 9] {
            let long = answers_within(&stream, 20, 7, 60, limit);
            assert_eq!(long, expected_answers(&stream, 20, 7, 60));
        }
        // Another prefix, another seed and another count each answer otherwise.
        assert_ne!(expected_answers(&stream, 30, 7, 6).found, by_hand);
        assert_ne!(expected_answers(&stream, 20, 8, 6).found, by_hand);
        assert_ne!(expected_answers(&stream, 20, 7, 5).found, by_hand);
    }

    #[test]
    fn each_word_of_an_answer_counts() {
        let answer = |node, out: &[(u64, u64, u64)]| {
            let mut answers = Found::default();
            answers.add(node, out);
            answers
        };
        let right = answer(1, &[(2, 3, 4)]);
        for wrong in [
            answer(9, &[(2, 3, 4)]),
            answer(1, &[(9, 3, 4)]),
            answer(1, &[(2, 9, 4)]),
            answer(1, &[(2, 3, 9)]),
            answer(1, &[]),
        ] {
            assert_ne!(wrong, right);
        }
    }

    #[test]
    fn a_sample_with_no_count_too_long_or_the_warm_up_s_seed_is_refused() {
        assert!(check_sample(1, 1).is_ok());
        assert!(check_sample(1, 1_000_000).is_ok());
        assert!(check_sample(1, 0).is_err());
        assert!(check_sample(1, 1_000_001).is_err());
        assert!(check_sample(WARM_UP_SEED, 1).is_err());
    }

    #[test]
    fn p99_is_the_nearest_rank() {
        let of = |count: u64| {
            // Largest first, so that the order of arrival does not do the sorting.
            let latencies = (1..=count).rev().map(Duration::from_nanos).collect();
            p99(latencies).map(|latency| latency.as_nanos())
        };
        assert_eq!(of(0), None);
        assert_eq!(of(1), Some(1));
        assert_eq!(of(100), Some(99));
        assert_eq!(of(101), Some(100));
        assert_eq!(of(200), Some(198));
    }
}
