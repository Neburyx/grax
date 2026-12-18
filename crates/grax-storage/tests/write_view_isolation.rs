//! A write transaction's pending state, and a cursor it leaves unfinished, are private to its
//! thread: a snapshot reader on another thread finishes while the write is still open, shows the
//! state from before the write, and keeps showing it after the commit.

use std::{
    sync::mpsc::{channel, RecvTimeoutError},
    thread,
    time::Duration,
};

use grax_core::{LabelId, NodeId, PropMap, RelTypeId};
use grax_storage::{
    Batch, Database, LocalRead, SnapshotRead, TopologyReadProduct, TraversalScanProduct, WriteTxn,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const DEADLINE: Duration = Duration::from_secs(20);

macro_rules! assert_not_impl {
    ($ty:ty: $bound:path) => {{
        trait AmbiguousIfImpl<A> {
            fn witness() {}
        }
        impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
        impl<T: ?Sized + $bound> AmbiguousIfImpl<u8> for T {}
        let _ = <$ty as AmbiguousIfImpl<_>>::witness;
    }};
}

/// The ordered scans and counters of one read: nodes, label members, the out edges of node 0
/// as `(edge, other end, type)`, and the node and edge counts.
#[derive(Debug, PartialEq)]
struct View {
    nodes: Vec<u64>,
    label: Vec<u64>,
    out_of_first: Vec<(u64, u64, u32)>,
    counts: (u64, u64),
}

fn view<R: TraversalScanProduct + TopologyReadProduct>(read: &R, counts: (u64, u64)) -> View {
    fn rows<T, E: std::fmt::Debug>(cursor: impl Iterator<Item = Result<T, E>>) -> Vec<T> {
        cursor.map(|item| item.unwrap()).collect()
    }
    View {
        nodes: rows(read.all_nodes_cursor(None).unwrap()),
        label: rows(read.label_cursor(1, None).unwrap()),
        out_of_first: rows(read.out_cursor(0, None, None).unwrap()),
        counts,
    }
}

fn snapshot_view(read: &SnapshotRead) -> View {
    view(
        read,
        (read.node_count().unwrap(), read.edge_count().unwrap()),
    )
}

#[test]
fn a_snapshot_reader_on_another_thread_shows_the_old_state_while_a_write_holds_a_live_cursor() {
    assert_not_impl!(LocalRead<'static>: Send);
    assert_not_impl!(LocalRead<'static>: Sync);
    assert_not_impl!(Batch<'static, 'static>: Send);
    assert_not_impl!(Batch<'static, 'static>: Sync);
    assert_not_impl!(WriteTxn<'static>: Sync);

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-view-isolation").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let seed = db.begin_write().unwrap();
    for _ in 0..3 {
        seed.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    }
    seed.create_edge(NodeId(0), NodeId(1), RelTypeId(5), PropMap::new())
        .unwrap();
    seed.commit().unwrap();

    let old = owned.retain(|db| db.snapshot_read().unwrap());
    let before = View {
        nodes: vec![0, 1, 2],
        label: vec![0, 1, 2],
        out_of_first: vec![(0, 1, 5)],
        counts: (3, 1),
    };

    let txn = db.begin_write().unwrap();
    txn.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    txn.delete_node(NodeId(2)).unwrap();
    txn.detach_delete(NodeId(0)).unwrap();
    let local = txn.local_read();
    let mut pending = local.all_nodes_cursor(None).unwrap();
    assert_eq!(
        pending.next().unwrap().unwrap(),
        1,
        "the cursor reads pending state"
    );

    let (viewed, views) = channel();
    let (go, wait) = channel::<()>();
    let reader = thread::spawn(move || {
        viewed.send(snapshot_view(old.get())).unwrap();
        wait.recv().unwrap();
        viewed.send(snapshot_view(old.get())).unwrap();
    });
    let first = match views.recv_timeout(DEADLINE) {
        Ok(view) => view,
        Err(RecvTimeoutError::Timeout) => panic!("the reader was blocked by the open write"),
        Err(error) => panic!("{error:?}"),
    };
    assert_eq!(first, before);

    drop(pending);
    txn.commit().unwrap();
    go.send(()).unwrap();
    assert_eq!(views.recv_timeout(DEADLINE).unwrap(), before);
    reader.join().unwrap();

    let after = View {
        nodes: vec![1, 3],
        label: vec![1, 3],
        out_of_first: vec![],
        counts: (2, 0),
    };
    assert_eq!(snapshot_view(&db.snapshot_read().unwrap()), after);
    owned.close().unwrap();
}
