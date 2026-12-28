//! Bounded, synthetic case vocabulary for the Phase 6b `UNWIND` sequence differential; see
//! `cap.a4.unwind.differential_parity`.

use std::collections::BTreeMap;

use grax_core::Value;
use proptest::prelude::*;

pub const MAX_ALIAS_DEPTH: u8 = 2;
pub const MAX_SYNTHETIC_COLLECTION_LEN: usize = 4;
pub const MAX_SYNTHETIC_VALUE_DEPTH: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnwindSource {
    Parameter,
    NestedMapField,
}

impl UnwindSource {
    pub const ALL: [Self; 2] = [Self::Parameter, Self::NestedMapField];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ClausePosition {
    Leading,
    AfterWith,
}

impl ClausePosition {
    pub const ALL: [Self; 2] = [Self::Leading, Self::AfterWith];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnwindValueShape {
    Null,
    EmptyList,
    HomogeneousList,
    Scalar,
    Bytes,
    Map,
    HeterogeneousList,
    NestedList,
    MissingField,
    NonMapFieldBase,
}

impl UnwindValueShape {
    pub const ALL: [Self; 10] = [
        Self::Null,
        Self::EmptyList,
        Self::HomogeneousList,
        Self::Scalar,
        Self::Bytes,
        Self::Map,
        Self::HeterogeneousList,
        Self::NestedList,
        Self::MissingField,
        Self::NonMapFieldBase,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnwindScope {
    Direct,
    AliasChain(u8),
    /// A source read from a computed `WITH` item. The arithmetic on the carried map gives `NULL`
    /// where the statement only reads, so no row, and fails a statement that writes.
    ComputedAlias,
    AggregateSource,
    ShadowAttempt,
}

impl UnwindScope {
    pub const COVERAGE: [Self; 6] = [
        Self::Direct,
        Self::AliasChain(1),
        Self::AliasChain(MAX_ALIAS_DEPTH),
        Self::ComputedAlias,
        Self::AggregateSource,
        Self::ShadowAttempt,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnwindConsumer {
    Return,
    With,
    MatchInline,
    MatchWhere,
    CreateNodeProperty,
    CreateRelationshipProperty,
    SetPropertyValue,
    DeleteTarget,
    DetachDeleteTarget,
    SetTargetProperty,
    SetTargetReplace,
    SetTargetMerge,
    SetTargetEmptyMerge,
    SetTargetLabel,
    RemoveTargetProperty,
    RemoveTargetLabel,
}

impl UnwindConsumer {
    pub const ALL: [Self; 16] = [
        Self::Return,
        Self::With,
        Self::MatchInline,
        Self::MatchWhere,
        Self::CreateNodeProperty,
        Self::CreateRelationshipProperty,
        Self::SetPropertyValue,
        Self::DeleteTarget,
        Self::DetachDeleteTarget,
        Self::SetTargetProperty,
        Self::SetTargetReplace,
        Self::SetTargetMerge,
        Self::SetTargetEmptyMerge,
        Self::SetTargetLabel,
        Self::RemoveTargetProperty,
        Self::RemoveTargetLabel,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnwindBoundary {
    Below,
    Exact,
    OnePast,
}

impl UnwindBoundary {
    pub const ALL: [Self; 3] = [Self::Below, Self::Exact, Self::OnePast];

    pub const fn cap(self) -> u64 {
        2
    }

    pub const fn cardinality(self) -> usize {
        match self {
            Self::Below => 1,
            Self::Exact => 2,
            Self::OnePast => 3,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnwindCase {
    pub source: UnwindSource,
    pub position: ClausePosition,
    pub value_shape: UnwindValueShape,
    pub scope: UnwindScope,
    pub consumer: UnwindConsumer,
    pub boundary: UnwindBoundary,
    pub payload: u8,
}

impl UnwindCase {
    pub const MAX_PAYLOAD: u8 = 7;

    pub fn coverage_cases() -> Vec<Self> {
        Self::legal_cases()
    }

    fn legal_cases() -> Vec<Self> {
        let mut cases = Vec::new();
        for source in UnwindSource::ALL {
            for position in ClausePosition::ALL {
                for value_shape in UnwindValueShape::ALL {
                    for scope in UnwindScope::COVERAGE {
                        for consumer in UnwindConsumer::ALL {
                            for boundary in UnwindBoundary::ALL {
                                let legal = match source {
                                    UnwindSource::Parameter => {
                                        scope == UnwindScope::Direct
                                            && !matches!(
                                                value_shape,
                                                UnwindValueShape::MissingField
                                                    | UnwindValueShape::NonMapFieldBase
                                            )
                                    }
                                    UnwindSource::NestedMapField => {
                                        position == ClausePosition::AfterWith
                                    }
                                };
                                if legal {
                                    cases.push(Self {
                                        source,
                                        position,
                                        value_shape,
                                        scope,
                                        consumer,
                                        boundary,
                                        payload: 1,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
        cases
    }

    pub fn is_legal(&self) -> bool {
        match self.source {
            UnwindSource::Parameter => {
                self.scope == UnwindScope::Direct
                    && !matches!(
                        self.value_shape,
                        UnwindValueShape::MissingField | UnwindValueShape::NonMapFieldBase
                    )
            }
            UnwindSource::NestedMapField => self.position == ClausePosition::AfterWith,
        }
    }

    pub fn source_parameter_value(&self) -> Value {
        if self.source == UnwindSource::Parameter {
            return self.direct_source_value();
        }
        match self.value_shape {
            UnwindValueShape::NonMapFieldBase => Value::List(vec![Value::Int(17)]),
            UnwindValueShape::MissingField => Value::List(vec![Value::Map(BTreeMap::new())]),
            _ => {
                let mut outer = BTreeMap::new();
                outer.insert("items".to_owned(), self.direct_source_value());
                Value::List(vec![Value::Map(outer)])
            }
        }
    }

    pub fn emitted_values(&self) -> Vec<Value> {
        if self.scope == UnwindScope::ComputedAlias {
            return Vec::new();
        }
        let source = if self.source == UnwindSource::NestedMapField {
            match self.value_shape {
                UnwindValueShape::MissingField | UnwindValueShape::NonMapFieldBase => Value::Null,
                _ => self.direct_source_value(),
            }
        } else {
            self.direct_source_value()
        };
        match source {
            Value::Null => Vec::new(),
            Value::List(values) => values,
            other => vec![other],
        }
    }

    pub fn complexity(&self) -> u32 {
        u32::from(self.payload)
            + self.boundary.cardinality() as u32
            + match self.scope {
                UnwindScope::AliasChain(depth) => u32::from(depth),
                UnwindScope::Direct => 0,
                UnwindScope::ComputedAlias
                | UnwindScope::AggregateSource
                | UnwindScope::ShadowAttempt => 1,
            }
    }

    fn direct_source_value(&self) -> Value {
        let n = i64::from(self.payload);
        match self.value_shape {
            UnwindValueShape::Null => Value::Null,
            UnwindValueShape::EmptyList => Value::List(Vec::new()),
            UnwindValueShape::HomogeneousList => Value::List(
                (0..self.boundary.cardinality())
                    .map(|offset| Value::Int(n + offset as i64))
                    .collect(),
            ),
            UnwindValueShape::Scalar => Value::Int(n),
            UnwindValueShape::Bytes => {
                Value::Bytes(vec![self.payload, self.payload.saturating_add(1)])
            }
            UnwindValueShape::Map => {
                let mut map = BTreeMap::new();
                map.insert("k".to_owned(), Value::Int(n));
                Value::Map(map)
            }
            UnwindValueShape::HeterogeneousList => Value::List(vec![
                Value::Int(n),
                Value::Str(format!("s{}", self.payload)),
                Value::Null,
                Value::Bytes(vec![self.payload]),
            ]),
            UnwindValueShape::NestedList => Value::List(vec![
                Value::List(vec![Value::Int(n)]),
                Value::List(vec![Value::Str(format!("n{}", self.payload))]),
            ]),
            UnwindValueShape::MissingField => Value::Map(BTreeMap::new()),
            UnwindValueShape::NonMapFieldBase => Value::Int(n),
        }
    }
}

pub fn arb_unwind_case() -> impl Strategy<Value = UnwindCase> {
    (
        prop::sample::select(UnwindSource::ALL.to_vec()),
        prop::sample::select(ClausePosition::ALL.to_vec()),
        prop::sample::select(UnwindValueShape::ALL.to_vec()),
        prop::sample::select(UnwindScope::COVERAGE.to_vec()),
        prop::sample::select(UnwindConsumer::ALL.to_vec()),
        prop::sample::select(UnwindBoundary::ALL.to_vec()),
        0..=UnwindCase::MAX_PAYLOAD,
    )
        .prop_map(
            |(mut source, mut position, value_shape, scope, consumer, boundary, payload)| {
                if scope != UnwindScope::Direct
                    || matches!(
                        value_shape,
                        UnwindValueShape::MissingField | UnwindValueShape::NonMapFieldBase
                    )
                {
                    source = UnwindSource::NestedMapField;
                }
                if source == UnwindSource::NestedMapField {
                    position = ClausePosition::AfterWith;
                }
                UnwindCase {
                    source,
                    position,
                    value_shape,
                    scope,
                    consumer,
                    boundary,
                    payload,
                }
            },
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
    use std::collections::BTreeSet;

    fn runner(seed: [u8; 32]) -> TestRunner {
        TestRunner::new_with_rng(
            Config::default(),
            TestRng::from_seed(RngAlgorithm::ChaCha, &seed),
        )
    }

    fn sample(seed: [u8; 32], count: usize) -> Vec<UnwindCase> {
        let strategy = arb_unwind_case();
        let mut runner = runner(seed);
        (0..count)
            .map(|_| strategy.new_tree(&mut runner).unwrap().current())
            .collect()
    }

    fn value_shape(value: &Value) -> (usize, usize) {
        match value {
            Value::List(values) => {
                values
                    .iter()
                    .fold((1, values.len()), |(depth, count), value| {
                        let (child_depth, child_count) = value_shape(value);
                        (depth.max(child_depth + 1), count.max(child_count))
                    })
            }
            Value::Map(values) => {
                values
                    .values()
                    .fold((1, values.len()), |(depth, count), value| {
                        let (child_depth, child_count) = value_shape(value);
                        (depth.max(child_depth + 1), count.max(child_count))
                    })
            }
            Value::Bytes(bytes) => (0, bytes.len()),
            Value::Str(value) => (0, value.len()),
            _ => (0, 0),
        }
    }

    #[test]
    fn unwind_cases_are_seed_reproducible_bounded_and_synthetic() {
        let seed = [0x4d; 32];
        assert_eq!(sample(seed, 64), sample(seed, 64));
        for case in sample(seed, 64) {
            assert!(case.is_legal());
            assert!(case.payload <= UnwindCase::MAX_PAYLOAD);
            if let UnwindScope::AliasChain(depth) = case.scope {
                assert!(depth <= MAX_ALIAS_DEPTH);
            }
            let (depth, width) = value_shape(&case.source_parameter_value());
            assert!(depth <= MAX_SYNTHETIC_VALUE_DEPTH);
            assert!(width <= MAX_SYNTHETIC_COLLECTION_LEN);
            let replay = format!("{case:?}");
            for forbidden in ["password", "credential", "token=", "/Users/"] {
                assert!(!replay.contains(forbidden));
            }
        }
    }

    #[test]
    fn coverage_inventory_reaches_every_axis_variant() {
        let cases = UnwindCase::coverage_cases();
        assert_eq!(cases.len(), 3_648);
        assert_eq!(cases.iter().collect::<BTreeSet<_>>().len(), cases.len());
        assert!(cases.iter().all(UnwindCase::is_legal));
        let mut expected = BTreeSet::new();
        for source in UnwindSource::ALL {
            for position in ClausePosition::ALL {
                for value_shape in UnwindValueShape::ALL {
                    for scope in UnwindScope::COVERAGE {
                        for consumer in UnwindConsumer::ALL {
                            for boundary in UnwindBoundary::ALL {
                                let case = UnwindCase {
                                    source,
                                    position,
                                    value_shape,
                                    scope,
                                    consumer,
                                    boundary,
                                    payload: 1,
                                };
                                if case.is_legal() {
                                    expected.insert(case);
                                }
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(cases.iter().cloned().collect::<BTreeSet<_>>(), expected);
        assert_eq!(
            cases
                .iter()
                .map(|case| case.source)
                .collect::<BTreeSet<_>>(),
            UnwindSource::ALL.into_iter().collect()
        );
        assert_eq!(
            cases
                .iter()
                .map(|case| case.position)
                .collect::<BTreeSet<_>>(),
            ClausePosition::ALL.into_iter().collect()
        );
        assert_eq!(
            cases
                .iter()
                .map(|case| case.value_shape)
                .collect::<BTreeSet<_>>(),
            UnwindValueShape::ALL.into_iter().collect()
        );
        assert_eq!(
            cases.iter().map(|case| case.scope).collect::<BTreeSet<_>>(),
            UnwindScope::COVERAGE.into_iter().collect()
        );
        assert_eq!(
            cases
                .iter()
                .map(|case| case.consumer)
                .collect::<BTreeSet<_>>(),
            UnwindConsumer::ALL.into_iter().collect()
        );
        assert_eq!(
            cases
                .iter()
                .map(|case| case.boundary)
                .collect::<BTreeSet<_>>(),
            UnwindBoundary::ALL.into_iter().collect()
        );
    }

    #[test]
    fn unwind_strategy_has_a_genuine_smaller_counterexample_path() {
        let strategy = arb_unwind_case();
        let mut runner = runner([0xa4; 32]);
        let mut tree = (0..256)
            .find_map(|_| {
                let tree = strategy.new_tree(&mut runner).unwrap();
                (tree.current().complexity() > 1).then_some(tree)
            })
            .expect("seeded strategy produces a non-minimal case");
        let original = tree.current().complexity();
        let mut smaller = None;
        while tree.simplify() {
            let current = tree.current().complexity();
            if current < original {
                smaller = Some(current);
                break;
            }
        }
        assert!(smaller.is_some_and(|value| value < original));
    }
}
