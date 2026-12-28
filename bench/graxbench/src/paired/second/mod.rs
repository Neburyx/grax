//! A second, seeded workload for tuning and holdout runs, with the state it must leave behind
//! computed from the input alone. It names no storage type, so both builds of the paired comparison
//! can use the same source.

use serde::{Deserialize, Serialize};

mod expected;
mod interval;
#[path = "../mix.rs"]
pub(super) mod mix;

#[cfg(test)]
pub use expected::expected_state;
pub use expected::{each_list, State, StateBuilder, HELD};
pub use interval::{Base, Grouping, Interval, Loaded};
use mix::mix;

/// Where edges point.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Endpoints {
    Uniform,
    /// Towards low node ids: the square of a uniform position.
    Skewed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Profile {
    pub name: &'static str,
    pub seed: u64,
    pub mean_degree: u64,
    pub destinations: Endpoints,
}

pub const TUNING: Profile = Profile {
    name: "tuning",
    seed: 0x5455_4E49_4E47_0001,
    mean_degree: 8,
    destinations: Endpoints::Uniform,
};

pub const HOLDOUT: Profile = Profile {
    name: "holdout",
    seed: 0x484F_4C44_4F55_5402,
    mean_degree: 20,
    destinations: Endpoints::Skewed,
};

/// Every edge has one of this many relationship types, numbered from 0 and drawn uniformly. Nodes
/// have no label and no property.
pub const RELATION_TYPES: u64 = 8;

/// The longest stream. The expected state is held in memory, and this bounds it.
pub const MAX_EDGES: u64 = 100_000_000;

/// The two edge property shapes of the frozen workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Payload {
    OneProperty,
    ThreeProperty,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Property {
    Int(i64),
    Text(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub id: u64,
    pub src: u64,
    pub dst: u64,
    pub relation: u64,
    pub properties: Vec<(&'static str, Property)>,
}

/// An input that no stream, state or interval can be made from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Invalid(pub &'static str);

impl std::fmt::Display for Invalid {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(self.0)
    }
}

impl std::error::Error for Invalid {}

const SOURCE: u64 = 1;
const DESTINATION: u64 = 2;
const PAYLOAD: u64 = 3;
const RELATION: u64 = 4;

const CATEGORIES: [&str; 8] = [
    "actor",
    "actress",
    "director",
    "writer",
    "producer",
    "composer",
    "cinematographer",
    "editor",
];

/// The nodes `0..nodes` and then the edges `0..edges`. Each edge is a function of its id alone.
#[derive(Clone, Copy, Debug)]
pub struct Stream {
    source: Source,
    edges: u64,
    nodes: u64,
}

#[derive(Clone, Copy, Debug)]
enum Source {
    /// Each edge is drawn when asked for.
    Drawn(Profile, Payload),
    /// Edges made elsewhere, each at the place of its id.
    Held(&'static [Edge]),
    /// Edges made elsewhere when asked for.
    Made(fn(u64, Payload) -> Option<Edge>, Payload),
}

impl Stream {
    pub fn new(profile: Profile, edges: u64, payload: Payload) -> Result<Self, Invalid> {
        if edges == 0 || profile.mean_degree == 0 {
            return Err(Invalid("a stream needs edges and a mean degree"));
        }
        if edges > MAX_EDGES {
            return Err(Invalid("a stream longer than the stated maximum"));
        }
        Ok(Stream {
            source: Source::Drawn(profile, payload),
            edges,
            nodes: edges.div_ceil(profile.mean_degree).max(2),
        })
    }

    /// A stream of `edges`, made elsewhere, over the nodes `0..nodes`.
    pub fn held(nodes: u64, edges: &'static [Edge]) -> Self {
        Stream {
            source: Source::Held(edges),
            edges: edges.len() as u64,
            nodes,
        }
    }

    /// A stream of the edges `0..edges` that `made` gives, over the nodes `0..nodes`.
    pub fn made(
        nodes: u64,
        edges: u64,
        payload: Payload,
        made: fn(u64, Payload) -> Option<Edge>,
    ) -> Self {
        Stream {
            source: Source::Made(made, payload),
            edges,
            nodes,
        }
    }

    pub fn nodes(&self) -> u64 {
        self.nodes
    }

    pub fn edges(&self) -> u64 {
        self.edges
    }

    /// Edge `id`, or `None` past the end of the stream.
    pub fn edge(&self, id: u64) -> Option<Edge> {
        if id >= self.edges {
            return None;
        }
        let (profile, payload) = match self.source {
            Source::Drawn(profile, payload) => (profile, payload),
            Source::Held(edges) => return edges.get(usize::try_from(id).ok()?).cloned(),
            Source::Made(made, payload) => return made(id, payload),
        };
        let draw = |domain| mix(mix(profile.seed ^ domain).wrapping_add(id));
        let drawn = draw(DESTINATION);
        let dst = match profile.destinations {
            Endpoints::Uniform => drawn % self.nodes,
            Endpoints::Skewed => {
                let nodes = u128::from(self.nodes);
                let position = (u128::from(drawn) * nodes) >> 64;
                // Below `nodes`, since the position is.
                (position * position / nodes) as u64
            }
        };
        let seed = draw(PAYLOAD);
        let properties = match payload {
            Payload::OneProperty => vec![("weight", Property::Int(1 + (seed % 100) as i64))],
            Payload::ThreeProperty => vec![
                (
                    "category",
                    Property::Text(CATEGORIES[(seed % 8) as usize].to_owned()),
                ),
                ("ordering", Property::Int(((seed >> 8) % 10) as i64)),
                (
                    "characters",
                    Property::Text(format!("[\"character-{}\"]", (seed >> 16) % 100_000)),
                ),
            ],
        };
        Some(Edge {
            id,
            src: draw(SOURCE) % self.nodes,
            dst,
            relation: draw(RELATION) % RELATION_TYPES,
            properties,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ends(profile: Profile, edges: u64) -> Vec<(u64, u64)> {
        let stream = Stream::new(profile, edges, Payload::OneProperty).unwrap();
        (0..edges)
            .map(|id| stream.edge(id).unwrap())
            .map(|edge| (edge.src, edge.dst))
            .collect()
    }

    #[test]
    fn the_two_profiles_differ_in_seed_degree_and_distribution() {
        const FROZEN_SEED: u64 = 0xC0FF_EE00_1234_5678;
        assert_ne!(TUNING.seed, HOLDOUT.seed);
        for seed in [TUNING.seed, HOLDOUT.seed] {
            assert_ne!(seed, FROZEN_SEED);
        }

        let nodes = |profile| {
            Stream::new(profile, 40_000, Payload::OneProperty)
                .unwrap()
                .nodes()
        };
        assert_eq!((nodes(TUNING), nodes(HOLDOUT)), (5_000, 2_000));

        // A quarter of uniform destinations fall in the low quarter; a half of squared ones.
        let low = |profile| {
            let limit = nodes(profile) / 4;
            ends(profile, 40_000)
                .iter()
                .filter(|(_, dst)| *dst < limit)
                .count()
        };
        assert!((9_500..=10_500).contains(&low(TUNING)), "{}", low(TUNING));
        assert!(
            (19_500..=20_500).contains(&low(HOLDOUT)),
            "{}",
            low(HOLDOUT)
        );
    }

    #[test]
    fn the_mixing_step_is_splitmix64() {
        // The first two outputs of the published generator from seed 0.
        assert_eq!(mix(0), 0xE220_A839_7B1D_CDAF);
        assert_eq!(mix(0x9E37_79B9_7F4A_7C15), 0x6E78_9E6A_A1B9_65F4);
    }

    #[test]
    fn a_stream_ends_and_refuses_no_edges() {
        let stream = Stream::new(TUNING, 3, Payload::OneProperty).unwrap();
        assert_eq!(stream.nodes(), 2);
        assert!(stream.edge(2).is_some());
        assert_eq!(stream.edge(3), None);
        assert!(Stream::new(TUNING, 0, Payload::OneProperty).is_err());

        let longest = Stream::new(TUNING, 100_000_000, Payload::OneProperty).unwrap();
        assert_eq!(longest.nodes(), 12_500_000);
        for edges in [100_000_001, u64::MAX] {
            assert!(Stream::new(TUNING, edges, Payload::OneProperty).is_err());
        }
    }
}
