//! P0C property/vector gate: the `grax-core` regimes must match the committed P0A vectors, and
//! the total-order/grouping laws must hold under random inputs.

use grax_core::cmp::{self, Trilean};
use grax_core::resultcell::NodeSnapshot;
use grax_core::{DatabaseId, NodeId, ResultCell};
use grax_testkit::{gen, vectors};
use proptest::prelude::*;
use std::cmp::Ordering;

#[test]
fn regimes_match_vectors() {
    vectors::check_value_regimes(); // eq.json + order.json + group.json
}

#[test]
fn entity_semantics_match_vectors() {
    vectors::check_entity_semantics(); // entity.json (eq/order/groups/normalize)
}

fn node(db: u128, id: u64) -> ResultCell {
    ResultCell::Node(NodeSnapshot {
        db: DatabaseId(db),
        id: NodeId(id),
        labels: vec![],
        props: Default::default(),
    })
}

proptest! {
    /// Total order is antisymmetric, transitive, and grouping-equal ⇔ total `Eq`.
    #[test]
    fn total_order_laws(a in gen::arb_value(), b in gen::arb_value(), c in gen::arb_value()) {
        let ab = cmp::total_cmp(&a, &b);
        prop_assert_eq!(ab, cmp::total_cmp(&b, &a).reverse());          // antisymmetry
        prop_assert_eq!(cmp::group_eq(&a, &b), ab == Ordering::Equal);  // grouping ⇔ Eq
        let bc = cmp::total_cmp(&b, &c);
        if ab != Ordering::Greater && bc != Ordering::Greater {
            prop_assert_ne!(cmp::total_cmp(&a, &c), Ordering::Greater);  // transitivity
        }
    }

    /// Grouping-equal values share a hash.
    #[test]
    fn group_hash_consistent(a in gen::arb_value(), b in gen::arb_value()) {
        if cmp::group_eq(&a, &b) {
            prop_assert_eq!(cmp::group_hash_u64(&a), cmp::group_hash_u64(&b));
        }
    }

    /// Entity equality and ordering both include the UUID: equal ⇔ order `Eq`, and different-UUID
    /// entities never sort as equal.
    #[test]
    fn entity_identity_uuid_consistent(d1 in any::<u128>(), i1 in any::<u64>(), d2 in any::<u128>(), i2 in any::<u64>()) {
        let (a, b) = (node(d1, i1), node(d2, i2));
        let eq = matches!(a.pred_eq(&b), Trilean::True);
        let ord = a.total_cmp(&b);
        prop_assert_eq!(eq, ord == Ordering::Equal);
        if d1 != d2 {
            prop_assert_ne!(ord, Ordering::Equal);
        }
    }
}
