//! Statements that once showed a defect.

use crate::*;

#[test]
fn a_relationship_is_used_once_in_each_match_clause() {
    let store = Store::new(&[], &Graph::default());
    store.run("CREATE ()-[:R {eid: 7}]->()").unwrap();
    let got = store.run("MATCH (a)-[r:R]->() MATCH (a)-[s:R]->() RETURN r.eid, s.eid");
    assert_eq!(got, Ok(vec![vec![V::Int(7), V::Int(7)]]));
    store.close();
}
