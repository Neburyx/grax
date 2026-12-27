//! A part `start..end` of a stream's edges: what a restored base must hold, the commits that lead
//! from it to the end, and what the end must hold.

use std::ops::Range;

use serde::{Deserialize, Serialize};

use super::{
    expected::{Accumulator, Component, State},
    Invalid, Stream,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Grouping {
    pub nodes_per_commit: u64,
    pub edges_per_commit: u64,
}

/// A state and the number of commits that led to it, not counting a driver's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Base {
    pub state: State,
    pub commits: u64,
}

impl Base {
    /// Refuses a store that holds something else than this.
    pub fn check(&self, observed: Base) -> Result<(), Refused> {
        if let Some(component) = self.state.difference(&observed.state) {
            return Err(Refused::State(component));
        }
        if observed.commits != self.commits {
            return Err(Refused::Commits {
                expected: self.commits,
                observed: observed.commits,
            });
        }
        Ok(())
    }
}

/// Why a restored base cannot be continued from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    State(Component),
    Commits { expected: u64, observed: u64 },
}

impl std::fmt::Display for Refused {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "the restored base does not match the input: {self:?}")
    }
}

impl std::error::Error for Refused {}

/// A store's history: the edges it holds and the commits that put them there. It comes only from a
/// load in one go or from the end of an interval, never from what a store reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loaded {
    edges: u64,
    commits: u64,
}

impl Loaded {
    /// Every node commit and then the commits of the first `edges` edges.
    pub fn new(stream: &Stream, grouping: Grouping, edges: u64) -> Result<Self, Invalid> {
        if grouping.nodes_per_commit == 0 || grouping.edges_per_commit == 0 {
            return Err(Invalid("a commit needs at least one row"));
        }
        if edges > stream.edges() {
            return Err(Invalid("a prefix longer than the stream"));
        }
        Ok(Loaded {
            edges,
            commits: stream.nodes().div_ceil(grouping.nodes_per_commit)
                + edges.div_ceil(grouping.edges_per_commit),
        })
    }
}

#[derive(Debug)]
pub struct Interval {
    edges: Range<u64>,
    edges_per_commit: u64,
    pub base: Base,
    pub end: Base,
}

impl Interval {
    /// The edges from where `from` stops to `end`, in commits of `edges_per_commit` counted from
    /// that start. The grouping need not be the one `from` was built with.
    pub fn new(
        stream: &Stream,
        from: Loaded,
        edges_per_commit: u64,
        end: u64,
    ) -> Result<Self, Invalid> {
        if edges_per_commit == 0 {
            return Err(Invalid("a commit needs at least one row"));
        }
        let edges = from.edges..end;
        if edges.start > edges.end || edges.end > stream.edges() {
            return Err(Invalid("not an interval of the stream"));
        }
        let mut graph = Accumulator::new(stream.nodes())?;
        let to = |end| (0..end).filter_map(|id| stream.edge(id));
        for edge in to(edges.start) {
            graph.add(&edge)?;
        }
        let base = Base {
            state: graph.state(|| to(edges.start))?,
            commits: from.commits,
        };
        for edge in edges.clone().filter_map(|id| stream.edge(id)) {
            graph.add(&edge)?;
        }
        let end = Base {
            state: graph.state(|| to(edges.end))?,
            commits: base.commits + (edges.end - edges.start).div_ceil(edges_per_commit),
        };
        Ok(Interval {
            edges,
            edges_per_commit,
            base,
            end,
        })
    }

    /// The history of a store that has run this interval.
    pub fn after(&self) -> Loaded {
        Loaded {
            edges: self.edges.end,
            commits: self.end.commits,
        }
    }

    /// Each commit of the interval: its number, continuing the base's, and the edges it creates.
    pub fn commits(&self) -> impl Iterator<Item = (u64, Range<u64>)> + '_ {
        let count = self.end.commits - self.base.commits;
        (0..count).map(|index| {
            let from = self.edges.start + index * self.edges_per_commit;
            let to = self
                .edges
                .end
                .min(from.saturating_add(self.edges_per_commit));
            (self.base.commits + index + 1, from..to)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::{expected_state, Payload, TUNING};
    use super::*;

    fn stream() -> Stream {
        // 20 edges over 3 nodes.
        Stream::new(TUNING, 20, Payload::ThreeProperty).unwrap()
    }

    const GROUPING: Grouping = Grouping {
        nodes_per_commit: 2,
        edges_per_commit: 3,
    };

    fn loaded(edges: u64) -> Loaded {
        Loaded::new(&stream(), GROUPING, edges).unwrap()
    }

    fn interval(start: u64, end: u64) -> Interval {
        Interval::new(&stream(), loaded(start), 3, end).unwrap()
    }

    /// Commits of a load of `edges` edges in one go: 2 for the 3 nodes, then threes.
    fn one_go(edges: u64) -> u64 {
        2 + [
            0, 1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 5, 6, 6, 6, 7, 7,
        ][edges as usize]
    }

    #[test]
    fn every_interval_has_prefix_expectations_and_continues_the_commits() {
        let stream = stream();
        for start in 0..=20 {
            for end in start..=20 {
                let interval = interval(start, end);
                assert_eq!(interval.base.state, expected_state(&stream, start).unwrap());
                assert_eq!(interval.end.state, expected_state(&stream, end).unwrap());
                assert_eq!(interval.base.commits, one_go(start));

                let (mut next, mut number) = (start, interval.base.commits);
                for (commit, edges) in interval.commits() {
                    number += 1;
                    assert_eq!((commit, edges.start), (number, next));
                    assert!(edges.end - edges.start == 3 || edges.end == end);
                    assert!(edges.end > edges.start && edges.end <= end);
                    next = edges.end;
                }
                assert_eq!((next, number), (end, interval.end.commits));
                if start % 3 == 0 {
                    assert_eq!(interval.end.commits, one_go(end));
                }
            }
        }
        // Off the grid the path differs: 1..6 adds two commits to the base's three, one go has four.
        let off = interval(1, 6);
        assert_eq!((off.base.commits, off.end.commits, one_go(6)), (3, 5, 4));
        assert_eq!(off.commits().collect::<Vec<_>>(), [(4, 1..4), (5, 4..6)]);
    }

    #[test]
    fn a_base_that_does_not_match_is_refused() {
        let interval = interval(6, 12);
        assert_eq!(interval.base.check(interval.base), Ok(()));

        let shorter = self::interval(5, 12).base;
        assert_eq!(
            interval.base.check(shorter),
            Err(Refused::State(Component::Edges))
        );
        let other = Stream::new(TUNING, 20, Payload::OneProperty).unwrap();
        let other = Interval::new(&other, loaded(6), 3, 12).unwrap().base;
        assert_eq!(
            interval.base.check(other),
            Err(Refused::State(Component::Rows))
        );
        let regrouped = Base {
            commits: interval.base.commits + 1,
            ..interval.base
        };
        assert_eq!(
            interval.base.check(regrouped),
            Err(Refused::Commits {
                expected: 4,
                observed: 5
            })
        );
    }

    #[test]
    fn a_base_loaded_in_one_grouping_is_continued_in_others() {
        let stream = stream();
        // Two node commits and threes to 7 edges: 5 commits. Then one edge each to 10.
        let first = Interval::new(&stream, loaded(7), 1, 10).unwrap();
        assert_eq!((first.base.commits, first.end.commits), (5, 8));
        assert_eq!(
            first.commits().collect::<Vec<_>>(),
            [(6, 7..8), (7, 8..9), (8, 9..10)]
        );
        // And fours from there, on no grid of either earlier grouping.
        let second = Interval::new(&stream, first.after(), 4, 17).unwrap();
        assert_eq!(second.base, first.end);
        assert_eq!(second.base.check(first.end), Ok(()));
        assert_eq!(
            second.commits().collect::<Vec<_>>(),
            [(9, 10..14), (10, 14..17)]
        );
        assert_eq!(second.end.state, expected_state(&stream, 17).unwrap());
        assert_eq!(second.end.commits, 10);
    }

    #[test]
    fn what_is_no_interval_is_refused() {
        let stream = stream();
        assert!(Interval::new(&stream, loaded(4), 3, 3).is_err());
        assert!(Interval::new(&stream, loaded(0), 3, 21).is_err());
        assert!(Interval::new(&stream, loaded(0), 0, 1).is_err());
        assert!(Loaded::new(&stream, GROUPING, 21).is_err());
        assert!(expected_state(&stream, 21).is_err());
        for grouping in [
            Grouping {
                nodes_per_commit: 0,
                ..GROUPING
            },
            Grouping {
                edges_per_commit: 0,
                ..GROUPING
            },
        ] {
            assert!(Loaded::new(&stream, grouping, 1).is_err());
        }
    }
}
