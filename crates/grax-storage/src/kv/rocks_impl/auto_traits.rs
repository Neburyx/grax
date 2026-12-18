//! Write-side views are transaction-local: none of them may be sent to or shared with another
//! thread, whatever the native transaction underneath would allow. `Send` of the write session
//! itself is deliberately not pinned.

use super::{
    batch::RocksMutationBatch, fixtures::assert_not_impl, read::RocksLocalRead,
    write::RocksWriteSession,
};

#[test]
fn write_side_views_are_neither_send_nor_shared() {
    assert_not_impl!(RocksMutationBatch<'static>: Send);
    assert_not_impl!(RocksMutationBatch<'static>: Sync);
    assert_not_impl!(RocksLocalRead<'static>: Sync);
    assert_not_impl!(RocksWriteSession<'static>: Sync);
}
