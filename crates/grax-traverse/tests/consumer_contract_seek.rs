//! The applied-seek surface (inventory §1e, the `ApplySeek` and `AppliedSeekFn` rows).
//!
//! `execute.rs:42` imports both names. The consumer types each seek closure as `AppliedSeekFn<'t,
//! P>` in the form `move |frame, ctx: &ExecCtx<'_, P>| ...`, returning `Ok(Box::new(iter) as
//! Box<dyn Iterator<Item = _>>)` (`execute.rs:3331-3335`), and boxes `ApplySeek::new(id, child,
//! to_slot, seek, residual)` under `maybe_timed` (`execute.rs:3001-3018`).
//!
//! A missing member, bound or signature is a compile error here; behaviour is proven by the
//! operator's own tests.

use grax_core::{MemoryGovernor, NodeId};
use grax_traverse::{
    AppliedSeekFn, ApplySeek, Caps, CollectProfile, ExecCtx, Frame, OpId, Operator, Predicate,
    ProfileSink, SingleRow, Timed, TraverseError,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `execute.rs:3331-3335`: a seek closure in the consumer's form, passing `Some(ctx.governor)`.
fn seek<'t, P: ProfileSink + 't>(ids: &'t [u64]) -> AppliedSeekFn<'t, P> {
    Box::new(move |_frame, ctx: &ExecCtx<'_, P>| {
        let _governor: Option<&MemoryGovernor> = Some(ctx.governor);
        let iter = ids.iter().map(|&id| Ok::<_, TraverseError>(NodeId(id)));
        Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
    })
}

/// `execute.rs:3001-3018`: `ApplySeek::new` boxed, optionally under `Timed`.
fn apply_seek<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    seek: AppliedSeekFn<'t, P>,
    residual: Option<Predicate<'t>>,
) -> BoxedOp<'t, P> {
    let op: BoxedOp<'t, P> = Box::new(ApplySeek::new(id, child, 1, seek, residual));
    if timed {
        Box::new(Timed::new(id, op))
    } else {
        op
    }
}

#[test]
fn applied_seek_shapes() {
    let ids = [7, 8];
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let keep_eight: Predicate<'_> = Box::new(|frame| Ok(frame.node_at(1)? == NodeId(8)));
        for (residual, want) in [(None, vec![7, 8]), (Some(keep_eight), vec![8])] {
            let child: BoxedOp<'_, _> = Box::new(SingleRow::new(OpId(0)));
            let mut op = apply_seek(timed, OpId(1), child, seek(&ids), residual);
            let mut frame = Frame::new(2, 0);
            let mut got = Vec::new();
            while op.next(&mut frame, &ctx).expect("row") {
                got.push(frame.node_at(1).expect("applied").0);
            }
            assert_eq!(got, want);
        }
        assert_eq!(profile.rows_for(OpId(1)), 3);
        assert_eq!(gov.in_use(), 0);
    }
}
