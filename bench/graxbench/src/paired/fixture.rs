//! A graph with planted degrees, for the reads of chosen nodes. Every row is a function of one seed
//! and an id, so what a store must return is computed without one.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{
    second::{mix::mix, Edge, Endpoints, Payload, Profile, Stream},
    Outcome,
};

/// How the in side of a degree is made.
#[derive(Clone, Copy, Debug)]
pub enum InSide {
    /// As many other nodes, each taking that many of the out-nodes' edges.
    Paired,
    /// The out-nodes themselves: they point at each other.
    Among,
    /// This many other nodes with edges of their own.
    Apart(u64),
}

#[derive(Clone, Copy, Debug)]
pub struct Group {
    pub degree: u64,
    /// How many of each node's edges only the complete base and the burst hold.
    pub appended: u64,
    pub out_nodes: u64,
    pub in_side: InSide,
}

#[derive(Clone, Debug)]
pub struct Shape {
    /// The edges of the complete base.
    pub edges: u64,
    pub nodes: u64,
    /// The edges one burst writes.
    pub burst: u64,
    /// Every this many ids, one node has the label and the indexed property.
    pub label_every: u64,
    /// How many labelled nodes hold each value of the property.
    pub per_value: u64,
    pub groups: Vec<Group>,
}

impl Shape {
    pub fn five_million() -> Self {
        Self::sized(5_000_000, 1_700_000, 5_000, (30, 1), 1)
    }

    pub fn ten_million() -> Self {
        Self::sized(10_000_000, 3_400_000, 10_000, (100, 100), 3)
    }

    /// The shape of a run on tiny inputs, with one of each kind of in side. Planted:
    /// 3 + 15 + 16 + 6 × 3 + 8 × 3 = 76 edges on 6 + 5 + 8 + 3 + 3 = 25 nodes. Completing:
    /// 3 + 5 + 4 + 2 × 3 + 3 × 3 = 27.
    pub fn tiny() -> Self {
        let group = |degree, appended, out_nodes, in_side| Group {
            degree,
            appended,
            out_nodes,
            in_side,
        };
        Self {
            edges: 90,
            nodes: 60,
            burst: 40,
            label_every: 7,
            per_value: 3,
            groups: vec![
                group(1, 1, 3, InSide::Paired),
                group(3, 1, 5, InSide::Among),
                group(4, 1, 4, InSide::Paired),
                group(6, 2, 2, InSide::Apart(1)),
                group(8, 3, 1, InSide::Apart(2)),
            ],
        }
    }

    fn sized(
        edges: u64,
        nodes: u64,
        hundreds: u64,
        (large, large_in): (u64, u64),
        largest_in: u64,
    ) -> Self {
        let group = |degree, appended, out_nodes, in_side| Group {
            degree,
            appended,
            out_nodes,
            in_side,
        };
        Shape {
            edges,
            nodes,
            burst: 1_000_000,
            label_every: 100,
            per_value: 100,
            groups: vec![
                group(1, 1, 10_000, InSide::Paired),
                group(10, 1, 10_000, InSide::Among),
                group(100, 1, hundreds, InSide::Paired),
                group(10_000, 100, large, InSide::Apart(large_in)),
                group(1_000_000, 10_000, 3, InSide::Apart(largest_in)),
            ],
        }
    }
}

/// The order edges are written in, and so which id each has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Order {
    /// The core, then the completing edges.
    Complete,
    /// The core, which is the burst's base, then what the burst writes: edges between unplanted
    /// nodes and, last, the completing edges.
    Burst,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Out,
    In,
}

/// Where the other end of a planted node's edges is. Numbers are slots, not node ids.
#[derive(Clone, Copy, Debug)]
enum Ends {
    /// Out to a ring of as many nodes, starting at this slot.
    Ring(u64),
    /// Out to the next ones of the node's own group.
    Among,
    OutToUnplanted,
    InFromUnplanted,
}

/// The planted edges of one run of slots, `degree` to a node.
#[derive(Clone, Copy, Debug)]
struct Fan {
    first: u64,
    nodes: u64,
    degree: u64,
    appended: u64,
    ends: Ends,
}

/// One degree's measured nodes.
#[derive(Clone, Copy, Debug)]
struct Planted {
    degree: u64,
    /// The first slot and how many, out and in.
    out: (u64, u64),
    in_: (u64, u64),
}

/// The edges of one node, `(edge, relationship type, other end)` by edge id.
pub type Rows = BTreeMap<u64, Vec<(u64, u64, u64)>>;

#[derive(Debug, PartialEq, Eq)]
pub struct Node {
    /// The indexed property, which only a labelled node has.
    pub value: Option<i64>,
}

pub struct Fixture {
    shape: Shape,
    seed: u64,
    /// Gives each edge its relationship type and properties.
    rows: Stream,
    planted: Vec<Planted>,
    fans: Vec<Fan>,
    /// Slots below this are planted.
    planted_slots: u64,
    /// The edges every base holds, planted and not.
    core_planted: u64,
    core: u64,
    completing: u64,
}

/// The seed of the measured fixture.
pub const SEED: u64 = 0x4649_5854_5552_4531;

// What each use of the seed is told apart by. Apart in the high bits, so that no round of one
// permutation, and no draw of the row stream, has another's key.
const NODES: u64 = 0x4E4F_4445_5300_0000;
const CORE: u64 = 0x434F_5245_0000_0000;
const COMPLETING: u64 = 0x454E_4453_0000_0000;
const NEIGHBOURS: u64 = 0x4E45_4947_0000_0000;

/// A seeded bijection of `0..n`: four Feistel rounds over the next power of four, walked until it
/// lands below `n`.
pub(super) fn permute(seed: u64, n: u64, value: u64) -> u64 {
    let half = (u64::BITS - n.saturating_sub(1).leading_zeros())
        .div_ceil(2)
        .max(1);
    let mask = (1 << half) - 1;
    let mut value = value;
    loop {
        let (mut left, mut right) = (value >> half, value & mask);
        for round in 0..4 {
            let turned = mix(mix(seed ^ round).wrapping_add(right)) & mask;
            (left, right) = (right, left ^ turned);
        }
        value = (left << half) | right;
        if value < n {
            return value;
        }
    }
}

impl Fixture {
    pub fn new(shape: Shape, seed: u64) -> Outcome<Self> {
        let mut planted = Vec::new();
        let mut fans = Vec::new();
        let mut slot = 0_u64;
        let mut take = |count: u64| -> Outcome<(u64, u64)> {
            let first = slot;
            slot = slot.checked_add(count).ok_or("too many planted nodes")?;
            Ok((first, count))
        };
        let mut degrees = BTreeSet::new();
        for group in &shape.groups {
            let Group {
                degree,
                appended,
                out_nodes,
                in_side,
            } = *group;
            if degree == 0
                || out_nodes == 0
                || matches!(in_side, InSide::Apart(0))
                || appended > degree
                || !degrees.insert(degree)
            {
                return Err("not a planting: a degree or its counts".into());
            }
            let fan = |(first, nodes), ends| Fan {
                first,
                nodes,
                degree,
                appended,
                ends,
            };
            let out = take(out_nodes)?;
            let in_ = match in_side {
                InSide::Paired => {
                    if out_nodes < degree {
                        return Err("too few in-nodes for distinct neighbours".into());
                    }
                    let in_ = take(out_nodes)?;
                    fans.push(fan(out, Ends::Ring(in_.0)));
                    in_
                }
                InSide::Among => {
                    if out_nodes <= degree {
                        return Err("too few nodes to point at each other".into());
                    }
                    fans.push(fan(out, Ends::Among));
                    out
                }
                InSide::Apart(count) => {
                    let in_ = take(count)?;
                    fans.push(fan(out, Ends::OutToUnplanted));
                    fans.push(fan(in_, Ends::InFromUnplanted));
                    in_
                }
            };
            planted.push(Planted { degree, out, in_ });
        }
        let planted_slots = slot;
        let unplanted = shape
            .nodes
            .checked_sub(planted_slots)
            .ok_or("more planted nodes than nodes")?;

        let (mut core_planted, mut completing, mut all) = (0_u64, 0_u64, 0_u64);
        for fan in &fans {
            let large = matches!(fan.ends, Ends::OutToUnplanted | Ends::InFromUnplanted);
            if large && fan.degree > unplanted {
                return Err("too few unplanted nodes for a large degree".into());
            }
            all = fan
                .nodes
                .checked_mul(fan.degree)
                .and_then(|edges| all.checked_add(edges))
                .ok_or("too many planted edges")?;
            core_planted += fan.nodes * (fan.degree - fan.appended);
            completing += fan.nodes * fan.appended;
        }
        let filler = shape
            .edges
            .checked_sub(all)
            .ok_or("the planting exceeds its base")?;
        let extra = shape
            .burst
            .checked_sub(completing)
            .ok_or("the completing edges exceed the burst")?;
        // Each unplanted edge is another ordered pair of two different nodes.
        let pairs = u128::from(unplanted) * u128::from(unplanted.saturating_sub(1));
        if u128::from(filler) + u128::from(extra) > pairs {
            return Err("too few unplanted nodes for the unplanted edges".into());
        }
        if shape.label_every == 0 || shape.per_value == 0 {
            return Err("not a label spacing or a number of matches".into());
        }

        let profile = Profile {
            name: "fixture",
            seed,
            mean_degree: 1,
            destinations: Endpoints::Uniform,
        };
        let longest = shape.edges.saturating_add(extra);
        Ok(Fixture {
            rows: Stream::new(profile, longest, Payload::ThreeProperty)?,
            core: shape.edges - completing,
            shape,
            seed,
            planted,
            fans,
            planted_slots,
            core_planted,
            completing,
        })
    }

    pub fn nodes(&self) -> u64 {
        self.shape.nodes
    }

    /// The edges only the complete base and the burst hold.
    #[cfg(test)]
    pub fn completing(&self) -> u64 {
        self.completing
    }

    /// How many edges a base holds when loaded.
    pub fn base_edges(&self, order: Order) -> u64 {
        match order {
            Order::Complete => self.shape.edges,
            Order::Burst => self.core,
        }
    }

    /// How many edges the order has, the burst's included.
    pub fn edges(&self, order: Order) -> u64 {
        match order {
            Order::Complete => self.shape.edges,
            Order::Burst => self.core + self.shape.burst,
        }
    }

    fn id_of(&self, slot: u64) -> u64 {
        permute(self.seed ^ NODES, self.shape.nodes, slot)
    }

    /// The measured nodes of one degree, or none for a degree that is not planted.
    pub fn planted(&self, degree: u64, direction: Direction) -> impl Iterator<Item = u64> + '_ {
        let (first, count) = self
            .planted
            .iter()
            .find(|planted| planted.degree == degree)
            .map_or((0, 0), |planted| match direction {
                Direction::Out => planted.out,
                Direction::In => planted.in_,
            });
        (first..first + count).map(|slot| self.id_of(slot))
    }

    pub fn groups(&self) -> &[Group] {
        &self.shape.groups
    }

    /// How many labelled nodes hold each value.
    pub fn per_value(&self) -> u64 {
        self.shape.per_value
    }

    /// How many values the indexed property takes, from 0.
    pub fn values(&self) -> u64 {
        let labelled = self.shape.nodes.div_ceil(self.shape.label_every);
        (labelled / self.shape.per_value).max(1)
    }

    pub fn node(&self, id: u64) -> Option<Node> {
        if id >= self.shape.nodes {
            return None;
        }
        let every = self.shape.label_every;
        let values = self.values();
        let value = id
            .is_multiple_of(every)
            .then(|| (id / every % values) as i64);
        Some(Node { value })
    }

    /// The two slots of planted edge `at`, among the core ones or the completing ones.
    fn planted_edge(&self, mut at: u64, completing: bool) -> (u64, u64) {
        for fan in &self.fans {
            let (before, held) = if completing {
                (fan.degree - fan.appended, fan.appended)
            } else {
                (0, fan.degree - fan.appended)
            };
            if at >= fan.nodes * held {
                at -= fan.nodes * held;
                continue;
            }
            let (node, edge) = (at / held, before + at % held);
            let slot = fan.first + node;
            let unplanted = self.shape.nodes - self.planted_slots;
            // Where this node's run of unplanted neighbours begins.
            let other = || {
                let start = mix(mix(self.seed ^ NEIGHBOURS).wrapping_add(slot)) % unplanted;
                self.planted_slots + (start + edge) % unplanted
            };
            return match fan.ends {
                Ends::Ring(first) => (slot, first + (node + edge) % fan.nodes),
                Ends::Among => (slot, fan.first + (node + 1 + edge) % fan.nodes),
                Ends::OutToUnplanted => (slot, other()),
                Ends::InFromUnplanted => (other(), slot),
            };
        }
        unreachable!("a planted edge past the last");
    }

    /// The two slots of unplanted edge `at`: the base's first, then the burst's.
    fn unplanted_edge(&self, at: u64) -> (u64, u64) {
        let unplanted = self.shape.nodes - self.planted_slots;
        let source = at % unplanted;
        let destination = (source + 1 + at / unplanted) % unplanted;
        (
            self.planted_slots + source,
            self.planted_slots + destination,
        )
    }

    fn core_edge(&self, at: u64) -> (u64, u64) {
        let at = permute(self.seed ^ CORE, self.core, at);
        match at.checked_sub(self.core_planted) {
            None => self.planted_edge(at, false),
            Some(filler) => self.unplanted_edge(filler),
        }
    }

    /// Edge `id` of an order, or `None` past its end.
    pub fn edge(&self, order: Order, id: u64) -> Option<Edge> {
        let end = self.edges(order);
        if id >= end {
            return None;
        }
        let (source, destination) = if id < self.core {
            self.core_edge(id)
        } else if id >= end - self.completing {
            let at = id - (end - self.completing);
            let at = permute(self.seed ^ COMPLETING, self.completing, at);
            self.planted_edge(at, true)
        } else {
            // Past the base's own unplanted edges.
            self.unplanted_edge(self.core - self.core_planted + (id - self.core))
        };
        let mut edge = self.rows.edge(id)?;
        edge.src = self.id_of(source);
        edge.dst = self.id_of(destination);
        Some(edge)
    }

    /// What the chosen nodes have in a store holding the first `held` edges of an order. A node
    /// with no edge that way has no entry. An order holding fewer edges than asked is refused.
    pub fn adjacency(
        &self,
        order: Order,
        held: u64,
        direction: Direction,
        nodes: &BTreeSet<u64>,
    ) -> Outcome<Rows> {
        if held > self.edges(order) {
            return Err("more edges than the order has".into());
        }
        let mut rows = Rows::new();
        for edge in (0..held).filter_map(|id| self.edge(order, id)) {
            let (node, other) = match direction {
                Direction::Out => (edge.src, edge.dst),
                Direction::In => (edge.dst, edge.src),
            };
            if nodes.contains(&node) {
                rows.entry(node)
                    .or_default()
                    .push((edge.id, edge.relation, other));
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::{super::second::Property, *};

    pub fn made(shape: Shape) -> Fixture {
        Fixture::new(shape, SEED).unwrap()
    }

    fn ends(fixture: &Fixture, order: Order) -> Vec<(u64, u64)> {
        (0..fixture.edges(order))
            .map(|id| fixture.edge(order, id).unwrap())
            .map(|edge| (edge.src, edge.dst))
            .collect()
    }

    #[test]
    fn the_real_shapes_hold_the_written_out_counts() {
        // Planted edges, completing edges, nodes, values of the property.
        let five = (Shape::five_million(), 4_920_000, 68_100, 1_700_000, 170);
        let ten = (Shape::ten_million(), 9_110_000, 110_000, 3_400_000, 340);
        for (shape, planted, completing, nodes, values) in [five, ten] {
            let edges = shape.edges;
            let fixture = made(shape);
            let all: u64 = fixture.fans.iter().map(|fan| fan.nodes * fan.degree).sum();
            assert_eq!(all, planted);
            assert_eq!(fixture.completing(), completing);
            assert_eq!(fixture.nodes(), nodes);
            assert_eq!(fixture.base_edges(Order::Complete), edges);
            assert_eq!(fixture.base_edges(Order::Burst), edges - completing);
            assert_eq!(fixture.edges(Order::Burst), edges - completing + 1_000_000);
            assert_eq!(fixture.edges(Order::Complete), edges);
            assert!(nodes - fixture.planted_slots >= 1_000_000);
            // Each value is held by 100 of the labelled nodes.
            assert_eq!(nodes / 100, values * 100);
            let value = |id| fixture.node(id).unwrap().value;
            assert_eq!(value((values - 1) * 100), Some(values as i64 - 1));
            assert_eq!(value(values * 100), Some(0));
        }
    }

    #[test]
    fn the_real_shapes_plant_the_table_s_nodes() {
        // Degree, then out-nodes and in-nodes of each size.
        let table = [
            (1, (10_000, 10_000), (10_000, 10_000)),
            (10, (10_000, 10_000), (10_000, 10_000)),
            (100, (5_000, 5_000), (10_000, 10_000)),
            (10_000, (30, 1), (100, 100)),
            (1_000_000, (3, 1), (3, 3)),
        ];
        let (five, ten) = (made(Shape::five_million()), made(Shape::ten_million()));
        for (degree, at_five, at_ten) in table {
            for (fixture, (out, in_)) in [(&five, at_five), (&ten, at_ten)] {
                assert_eq!(fixture.planted(degree, Direction::Out).count(), out);
                assert_eq!(fixture.planted(degree, Direction::In).count(), in_);
            }
        }
        assert_eq!(five.planted(2, Direction::Out).count(), 0);
        for shape in [Shape::five_million(), Shape::ten_million()] {
            let appended: Vec<_> = shape
                .groups
                .iter()
                .map(|group| (group.degree, group.appended))
                .collect();
            assert_eq!(
                appended,
                [
                    (1, 1),
                    (10, 1),
                    (100, 1),
                    (10_000, 100),
                    (1_000_000, 10_000)
                ]
            );
        }
    }

    #[test]
    fn each_planted_node_has_its_degree_before_and_after_the_completing_edges() {
        let fixture = made(Shape::tiny());
        assert_eq!(fixture.completing(), 27);
        assert_eq!(fixture.base_edges(Order::Complete), 90);
        assert_eq!(fixture.base_edges(Order::Burst), 63);
        assert_eq!(fixture.edges(Order::Burst), 103);
        let all: BTreeSet<u64> = Shape::tiny()
            .groups
            .iter()
            .flat_map(|group| {
                let both = [Direction::Out, Direction::In];
                both.map(|way| fixture.planted(group.degree, way).collect::<Vec<_>>())
            })
            .flatten()
            .collect();
        assert_eq!(all.len(), 25);

        // Degree, appended, out-nodes, in-nodes.
        let planting = [(1, 1, 3, 3), (3, 1, 5, 5), (4, 1, 4, 4), (6, 2, 2, 1)];
        for order in [Order::Complete, Order::Burst] {
            let edges = ends(&fixture, order);
            let distinct: BTreeSet<_> = edges.iter().collect();
            assert_eq!(distinct.len(), edges.len(), "{order:?}: a parallel edge");
            assert!(edges.iter().all(|&(from, to)| from != to));
            for (degree, appended, outs, ins) in planting.into_iter().chain([(8, 3, 1, 2)]) {
                for (way, count) in [(Direction::Out, outs), (Direction::In, ins)] {
                    let nodes: Vec<_> = fixture.planted(degree, way).collect();
                    assert_eq!(nodes.len(), count);
                    for node in nodes {
                        let of = |edges: &[(u64, u64)]| {
                            edges
                                .iter()
                                .filter(|&&(from, to)| match way {
                                    Direction::Out => from == node,
                                    Direction::In => to == node,
                                })
                                .count() as u64
                        };
                        let without = edges.len() - 27;
                        assert_eq!(of(&edges), degree, "{order:?} {way:?} {degree}");
                        assert_eq!(of(&edges[..without]), degree - appended);
                    }
                }
            }
        }

        // The base of a burst is the start of both orders, and what the burst writes before the
        // completing edges touches no planted node.
        let (complete, burst) = (
            ends(&fixture, Order::Complete),
            ends(&fixture, Order::Burst),
        );
        assert_eq!(complete[..63], burst[..63]);
        assert_eq!(complete[63..], burst[76..]);
        assert!(burst[63..76]
            .iter()
            .all(|(from, to)| !all.contains(from) && !all.contains(to)));
        assert_eq!(fixture.edge(Order::Burst, 103), None);
        assert_eq!(fixture.edge(Order::Complete, 90), None);
    }

    /// The values are from a separate computation of the written rule.
    #[test]
    fn the_seed_fixes_the_ids() {
        let of = |seed, n| (0..n).map(|at| permute(seed, n, at)).collect::<Vec<_>>();
        assert_eq!(of(7, 10), [4, 1, 9, 5, 8, 7, 2, 3, 0, 6]);
        assert_eq!(of(7, 1000)[..5], [69, 463, 314, 251, 249]);
        for n in [1, 2, 5, 64, 65, 1000] {
            assert_eq!(
                of(7, n).into_iter().collect::<BTreeSet<_>>(),
                (0..n).collect()
            );
        }
        let fixture = made(Shape::tiny());
        assert_eq!(
            ends(&fixture, Order::Complete),
            ends(&made(Shape::tiny()), Order::Complete)
        );
        let other = Fixture::new(Shape::tiny(), SEED + 1).unwrap();
        assert_ne!(
            ends(&fixture, Order::Complete),
            ends(&other, Order::Complete)
        );
    }

    /// From a separate computation of the written rule, so that a permutation left out of the
    /// node ids, the core or the completing edges is seen.
    #[test]
    fn the_tiny_fixture_has_the_written_out_nodes_and_edges() {
        let fixture = made(Shape::tiny());
        let planted = |degree, way| fixture.planted(degree, way).collect::<Vec<_>>();
        // Degree, out-nodes and in-nodes.
        let nodes: [(u64, &[u64], &[u64]); 5] = [
            (1, &[53, 48, 34], &[9, 23, 39]),
            (3, &[15, 8, 29, 16, 4], &[15, 8, 29, 16, 4]),
            (4, &[42, 13, 10, 54], &[37, 7, 11, 28]),
            (6, &[50, 22], &[19]),
            (8, &[14], &[56, 47]),
        ];
        for (degree, out, in_) in nodes {
            assert_eq!(planted(degree, Direction::Out), out);
            assert_eq!(planted(degree, Direction::In), in_);
        }

        let edge = |order, id| fixture.edge(order, id).unwrap();
        // The core, the burst's unplanted edges and the completing edges of both orders.
        for (order, id, ends) in [
            (Order::Complete, 0, (5, 43)),
            (Order::Complete, 1, (14, 36)),
            (Order::Complete, 2, (25, 47)),
            (Order::Complete, 3, (20, 17)),
            (Order::Burst, 0, (5, 43)),
            (Order::Burst, 63, (27, 38)),
            (Order::Burst, 64, (38, 51)),
            (Order::Burst, 75, (3, 12)),
            (Order::Complete, 63, (13, 37)),
            (Order::Complete, 64, (48, 23)),
            (Order::Complete, 89, (53, 9)),
            (Order::Burst, 76, (13, 37)),
            (Order::Burst, 102, (53, 9)),
        ] {
            let edge = edge(order, id);
            assert_eq!((edge.src, edge.dst), ends, "{order:?} {id}");
        }

        for (id, relation, category, ordering, characters) in [
            (0, 3, "cinematographer", 7, "[\"character-57925\"]"),
            (63, 1, "actress", 6, "[\"character-40839\"]"),
        ] {
            let edge = edge(Order::Burst, id);
            assert_eq!(edge.relation, relation);
            assert_eq!(
                edge.properties,
                [
                    ("category", Property::Text(category.into())),
                    ("ordering", Property::Int(ordering)),
                    ("characters", Property::Text(characters.into())),
                ]
            );
        }
    }

    #[test]
    fn a_node_at_the_label_spacing_has_a_value() {
        let fixture = made(Shape::tiny());
        // 9 of the 60 nodes are labelled, 3 to each of 3 values.
        let valued: Vec<_> = (0..60)
            .filter_map(|id| fixture.node(id).unwrap().value.map(|value| (id, value)))
            .collect();
        assert_eq!(
            valued,
            [
                (0, 0),
                (7, 1),
                (14, 2),
                (21, 0),
                (28, 1),
                (35, 2),
                (42, 0),
                (49, 1),
                (56, 2)
            ]
        );
        assert_eq!(fixture.node(60), None);
    }

    #[test]
    fn rows_have_three_properties_and_adjacency_is_the_edges_of_the_chosen_nodes() {
        let fixture = made(Shape::tiny());
        for id in 0..103 {
            let edge = fixture.edge(Order::Burst, id).unwrap();
            assert_eq!(edge.id, id);
            assert!(edge.relation < 8);
            assert!(matches!(
                edge.properties.as_slice(),
                [
                    ("category", Property::Text(_)),
                    ("ordering", Property::Int(_)),
                    ("characters", Property::Text(_))
                ]
            ));
        }
        let hubs: BTreeSet<u64> = fixture.planted(8, Direction::Out).collect();
        let hub = *hubs.first().unwrap();
        for held in [63, 103] {
            let by_hand: Vec<_> = (0..held)
                .map(|id| fixture.edge(Order::Burst, id).unwrap())
                .filter(|edge| edge.src == hub)
                .map(|edge| (edge.id, edge.relation, edge.dst))
                .collect();
            assert_eq!(by_hand.len(), if held == 63 { 5 } else { 8 });
            let rows = fixture.adjacency(Order::Burst, held, Direction::Out, &hubs);
            let rows = rows.unwrap();
            assert_eq!(rows, Rows::from([(hub, by_hand)]));
        }
        let into: BTreeSet<u64> = fixture.planted(8, Direction::In).collect();
        let rows = fixture.adjacency(Order::Complete, 90, Direction::In, &into);
        let rows = rows.unwrap();
        assert_eq!(rows.keys().copied().collect::<BTreeSet<_>>(), into);
        for (node, rows) in rows {
            assert_eq!(rows.len(), 8);
            for (id, relation, from) in rows {
                let edge = fixture.edge(Order::Complete, id).unwrap();
                assert_eq!((edge.dst, edge.relation, edge.src), (node, relation, from));
            }
        }
        for (order, end) in [(Order::Complete, 90), (Order::Burst, 103)] {
            let held = |held| fixture.adjacency(order, held, Direction::Out, &hubs);
            assert!(held(end).is_ok());
            assert!(held(end + 1).is_err());
        }
    }

    #[test]
    fn a_shape_that_cannot_be_planted_is_refused() {
        let refused = |change: &dyn Fn(&mut Shape)| {
            let mut shape = Shape::tiny();
            change(&mut shape);
            Fixture::new(shape, SEED)
                .err()
                .map(|error| error.to_string())
        };
        let is = |change: &dyn Fn(&mut Shape), text: &str| {
            assert_eq!(refused(change).as_deref(), Some(text));
        };
        let fits = |change: &dyn Fn(&mut Shape)| assert_eq!(refused(change), None);

        fits(&|shape| shape.edges = 76);
        is(&|shape| shape.edges = 75, "the planting exceeds its base");
        fits(&|shape| shape.burst = 27);
        is(
            &|shape| shape.burst = 26,
            "the completing edges exceed the burst",
        );
        // 25 nodes are planted and the largest degree is 8.
        fits(&|shape| shape.nodes = 33);
        is(
            &|shape| shape.nodes = 32,
            "too few unplanted nodes for a large degree",
        );
        is(&|shape| shape.nodes = 24, "more planted nodes than nodes");
        // 8 unplanted nodes make 56 ordered pairs: 14 edges of the base and 42 of the burst.
        fits(&|shape| (shape.nodes, shape.burst) = (33, 69));
        is(
            &|shape| (shape.nodes, shape.burst) = (33, 70),
            "too few unplanted nodes for the unplanted edges",
        );
        let planting = "not a planting: a degree or its counts";
        is(&|shape| shape.groups[1].degree = 1, planting);
        is(&|shape| shape.groups[0].degree = 0, planting);
        is(&|shape| shape.groups[0].out_nodes = 0, planting);
        is(&|shape| shape.groups[0].appended = 2, planting);
        is(
            &|shape| shape.groups[3].in_side = InSide::Apart(0),
            planting,
        );
        is(
            &|shape| shape.groups[2].out_nodes = 3,
            "too few in-nodes for distinct neighbours",
        );
        is(
            &|shape| shape.groups[1].out_nodes = 3,
            "too few nodes to point at each other",
        );
        let spacing = "not a label spacing or a number of matches";
        is(&|shape| shape.label_every = 0, spacing);
        is(&|shape| shape.per_value = 0, spacing);
    }
}
