//! Degree and self-loop degree through a write transaction's `local_read()`.

use grax_core::{PropMap, RelTypeId};
use grax_storage::{Database, TopologyReadProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const OUT: u8 = 0;
const IN: u8 = 1;

#[test]
fn local_read_degree_sums_across_types_and_self_loops_are_counted() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("local-degree").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let (t0, t1) = (RelTypeId(0), RelTypeId(1));

    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![], PropMap::new()).unwrap();
    let b = w.create_node(vec![], PropMap::new()).unwrap();
    // a: out t0 -> b, out t1 -> b, two t0 self loops, one t1 self loop.
    w.create_edge(a, b, t0, PropMap::new()).unwrap();
    w.create_edge(a, b, t1, PropMap::new()).unwrap();
    w.create_edge(a, a, t0, PropMap::new()).unwrap();
    w.create_edge(a, a, t0, PropMap::new()).unwrap();
    w.create_edge(a, a, t1, PropMap::new()).unwrap();

    {
        let read = w.local_read();
        let (a, b) = (a.get(), b.get());

        assert_eq!(read.degree(a, OUT, Some(0)).unwrap(), 3);
        assert_eq!(read.degree(a, OUT, Some(1)).unwrap(), 2);
        assert_eq!(read.degree(a, OUT, None).unwrap(), 5);
        assert_eq!(read.degree(a, IN, Some(0)).unwrap(), 2);
        assert_eq!(read.degree(a, IN, Some(1)).unwrap(), 1);
        assert_eq!(read.degree(a, IN, None).unwrap(), 3);

        assert_eq!(read.degree(b, OUT, None).unwrap(), 0);
        assert_eq!(read.degree(b, IN, Some(0)).unwrap(), 1);
        assert_eq!(read.degree(b, IN, Some(1)).unwrap(), 1);
        assert_eq!(read.degree(b, IN, None).unwrap(), 2);

        assert_eq!(read.self_loop_degree(a, Some(0)).unwrap(), 2);
        assert_eq!(read.self_loop_degree(a, Some(1)).unwrap(), 1);
        assert_eq!(read.self_loop_degree(a, None).unwrap(), 3);
        assert_eq!(read.self_loop_degree(b, None).unwrap(), 0);
        assert_eq!(read.self_loop_degree(b, Some(0)).unwrap(), 0);
    }
    w.commit().unwrap();
    owned.close().unwrap();
}
