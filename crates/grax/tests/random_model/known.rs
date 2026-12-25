//! Known defects, each with the statement that shows it. A mark goes with its fix. With the last
//! one goes the exclusion of its statements from the random run (`compare.rs`).

use crate::*;

#[test]
#[ignore = "known defect: a relationship used by one MATCH clause cannot be used by the next"]
fn a_relationship_is_used_once_in_each_match_clause() {
    let store = Store::new(&[], &Graph::default());
    store.run("CREATE ()-[:R {eid: 7}]->()").unwrap();
    let got = store.run("MATCH (a)-[r:R]->() MATCH (a)-[s:R]->() RETURN r.eid, s.eid");
    assert_eq!(got, Ok(vec![vec![V::Int(7), V::Int(7)]]));
    store.close();
}
