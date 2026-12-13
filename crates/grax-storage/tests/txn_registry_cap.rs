//! `TxnRegistry` read-slot cap and bookkeeping.

use grax_storage::{StorageError, TxnKind, TxnRegistry};

#[test]
fn read_cap_returns_busy_and_counters_track_register_and_unregister() {
    let registry = TxnRegistry::new(2);
    assert_eq!(registry.open_read_count(), 0);
    assert!(registry.oldest_read_age().is_none());

    let first = registry.register(TxnKind::Read, 1).unwrap();
    assert!(registry.oldest_read_age().is_some());
    let second = registry.register(TxnKind::Read, 1).unwrap();
    assert_eq!(registry.open_read_count(), 2);

    match registry.register(TxnKind::Read, 1) {
        Err(StorageError::Busy { reason }) => {
            assert!(reason.contains("max_open_read_txns"), "{reason}");
            assert!(reason.contains("(2)"), "{reason}");
        }
        other => panic!("expected Busy at the cap, got {other:?}"),
    }
    assert_eq!(
        registry.open_read_count(),
        2,
        "a refused register takes no slot"
    );

    registry.unregister(first);
    assert_eq!(registry.open_read_count(), 1);
    assert!(registry.oldest_read_age().is_some());

    let third = registry.register(TxnKind::Read, 2).unwrap();
    assert_eq!(registry.open_read_count(), 2);

    registry.unregister(second);
    registry.unregister(third);
    assert_eq!(registry.open_read_count(), 0);
    assert!(registry.oldest_read_age().is_none());
}
