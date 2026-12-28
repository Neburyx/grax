//! Stored records + the postcard codec (P0B Q2). Properties are inline; no graph entities in a
//! stored record (only `grax_core::Value`).

use grax_core::{LabelId, NodeId, PropKeyId, RelTypeId, Value};
use serde::de::{self, DeserializeSeed, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::mem::size_of;

/// A stored node: labels + inline properties.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeRecord {
    pub labels: Vec<LabelId>,
    pub props: BTreeMap<PropKeyId, Value>,
}

/// A stored edge: endpoints + type + inline properties.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EdgeRecord {
    pub src: NodeId,
    pub dst: NodeId,
    pub ty: RelTypeId,
    pub props: BTreeMap<PropKeyId, Value>,
}

/// Encode a record with postcard (~4× smaller than bincode on typical records, P0B).
pub fn encode<T: Serialize>(rec: &T) -> Result<Vec<u8>, super::StorageError> {
    postcard::to_stdvec(rec).map_err(|e| super::StorageError::Codec(e.to_string()))
}

/// Decode a postcard record.
pub fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, super::StorageError> {
    postcard::from_bytes(bytes).map_err(|e| super::StorageError::Codec(e.to_string()))
}

/// The bytes of [`encode`], onto the end of `bytes`.
pub fn encode_onto<T: Serialize>(rec: &T, bytes: Vec<u8>) -> Result<Vec<u8>, super::StorageError> {
    postcard::to_extend(rec, bytes).map_err(|e| super::StorageError::Codec(e.to_string()))
}

/// [`decode`] of bytes that hold one record and nothing after it.
pub fn decode_whole<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, super::StorageError> {
    match postcard::take_from_bytes(bytes) {
        Ok((record, [])) => Ok(record),
        Ok(_) => Err(super::StorageError::Codec(
            "bytes after a record".to_owned(),
        )),
        Err(e) => Err(super::StorageError::Codec(e.to_string())),
    }
}

// --------------------------------------------------------------------------------------------
// Nonallocating record sizing (Phase 5 Slice 06b.1).
//
// `RowBatch::accounted_bytes_for` (grax-core `resultcell.rs`) is the one authoritative
// accounted-byte formula. Hydrating a stored record into a `NodeSnapshot`/`EdgeSnapshot` (via
// `read_node_snap`/`read_edge_snap`) decodes the whole postcard payload — allocating every
// `String`, `Vec`, and `BTreeMap` — before any memory charge exists. Slice 06b must instead learn
// the *exact* "extra bytes" a hydrated snapshot would contribute (labels + props for a node, props
// only for an edge) **before** allocating, so it can reserve first and hydrate second.
//
// These helpers run postcard's real, versioned wire-format `Deserializer` against a family of
// **size-only shadow probes**: hand-written `Deserialize` impls whose visitors only ever read
// lengths — never materializing an owned `String`/`Vec`/`BTreeMap`. Postcard is not
// self-describing, so each probe's `deserialize_*` call sequence must mirror the derived shape of
// `NodeRecord`/`EdgeRecord`/`Value`/`PropMap` field-for-field. In particular `Value`'s 8-variant
// enum is dispatched explicitly on the postcard variant-index varint
// (`Null=0, Bool=1, Int=2, Float=3, Str=4, Bytes=5, List=6, Map=7`, confirmed against
// `grax_core::Value`), consuming each payload with the correct width: `Bool` = 1 byte, `Int` =
// zigzag varint, `Float` = **fixed 8 bytes** (not a varint), `Str`/`Bytes` = length-prefixed
// (borrowed, cost = the length), `List`/`Map` = recurse.
//
// The returned numbers are byte-identical to `resultcell.rs`'s owned-value formula
// (`value_extra_bytes`/`prop_map_extra_bytes`/`result_cell_extra_bytes`), including the `f3786c9`
// map key-slot correction (a string-keyed map entry charges `size_of::<String>()` + the key's
// logical length + a value slot + the value's recursive payload). A per-`Value`-variant regression
// test cross-checks the two formulas so they cannot silently drift.

/// The extra bytes a hydrated [`grax_core::resultcell::NodeSnapshot`] would contribute under
/// `RowBatch::accounted_bytes_for`: label-slot costs plus recursive property key/value costs.
///
/// Parses `bytes` (a postcard-encoded [`NodeRecord`]) via a size-only shadow that never
/// materializes an owned `String`/`Vec`/`BTreeMap`. Runs through postcard's own wire-format logic,
/// so it cannot drift from the on-disk format if the codec version changes.
pub fn node_record_extra_bytes(bytes: &[u8]) -> Result<usize, super::StorageError> {
    let probe: NodeExtra =
        postcard::from_bytes(bytes).map_err(|e| super::StorageError::Codec(e.to_string()))?;
    probe.0.finish()
}

/// The extra bytes a hydrated [`grax_core::resultcell::EdgeSnapshot`] would contribute under
/// `RowBatch::accounted_bytes_for`: recursive property key/value costs only (no label slots; the
/// inline `src`/`dst`/`ty` scalars carry no extra bytes).
///
/// Parses `bytes` (a postcard-encoded [`EdgeRecord`]) via the same size-only shadow path as
/// [`node_record_extra_bytes`].
pub fn edge_record_extra_bytes(bytes: &[u8]) -> Result<usize, super::StorageError> {
    let probe: EdgeExtra =
        postcard::from_bytes(bytes).map_err(|e| super::StorageError::Codec(e.to_string()))?;
    probe.0.finish()
}

/// What a record's property map says of itself, for a check of stored records that builds none.
#[derive(Clone, Copy, Default)]
pub(crate) struct PropFacts {
    /// Every map's keys ascend, so none is repeated.
    pub(crate) ordered: bool,
    /// A property, not an element of one, is null.
    pub(crate) null: bool,
    pub(crate) max_key: Option<PropKeyId>,
}

/// Reads a node record as the size probe does, handing each of its labels to `label`.
pub(crate) fn probe_node(
    bytes: &[u8],
    label: impl FnMut(LabelId),
) -> Result<PropFacts, super::StorageError> {
    walk_node(
        &mut postcard::Deserializer::from_bytes(bytes),
        label,
        PhantomData::<PropsExtra>,
    )
    .map(|props| props.facts())
    .map_err(|e| super::StorageError::Codec(e.to_string()))
}

/// An edge record's ends and type, read as the size probe does.
pub(crate) fn probe_edge(
    bytes: &[u8],
) -> Result<(NodeId, NodeId, RelTypeId, PropFacts), super::StorageError> {
    walk_edge(
        &mut postcard::Deserializer::from_bytes(bytes),
        PhantomData::<PropsExtra>,
    )
    .map(|(src, dst, ty, props)| (src, dst, ty, props.facts()))
    .map_err(|e| super::StorageError::Codec(e.to_string()))
}

/// Hands `take` the properties of a node record that `wanted` names.
pub(crate) fn node_record_picked(
    bytes: &[u8],
    wanted: impl Fn(PropKeyId) -> bool,
    take: impl FnMut(PropKeyId, Value),
) -> Result<(), super::StorageError> {
    walk_node(
        &mut postcard::Deserializer::from_bytes(bytes),
        |_| {},
        PickProps(wanted, take),
    )
    .map_err(|e| super::StorageError::Codec(e.to_string()))
}

/// A size-probe result: the accounted extra bytes a parsed subtree contributes, plus whether a
/// **duplicate or out-of-order map key** was seen anywhere within it — a repeated `PropKeyId` (or one
/// that is not strictly greater than the key immediately before it) in a record property map, or the
/// same pattern for a string key in a `Value::Map`.
///
/// Postcard 1.1.3 collapses *every* `serde::de::Error::custom(msg)` to its single `SerdeDeCustom`
/// variant, whose `Display` is the fixed string `"Serde Deserialization Error"` — the `msg` is
/// discarded (confirmed against the pinned crate source). So a violation detected mid-`Deserialize`
/// cannot carry a "duplicate"-specific message out through `postcard::from_bytes`. Instead of
/// erroring inside the visitor, each probe records the violation in this flag and lets it bubble up
/// (OR-ed at every level); the public [`node_record_extra_bytes`]/[`edge_record_extra_bytes`] then
/// [`finish`](Probe::finish) it into a descriptive [`super::StorageError::Codec`] whose message
/// *does* name the duplicate.
#[derive(Clone, Copy, Default)]
struct Probe {
    bytes: usize,
    dup: bool,
}

impl Probe {
    /// A leaf contribution of `bytes` with no duplicate seen.
    fn leaf(bytes: usize) -> Self {
        Probe { bytes, dup: false }
    }
    /// Sum two subtrees' bytes (saturating) and OR their duplicate flags.
    fn merge(self, other: Probe) -> Self {
        Probe {
            bytes: self.bytes.saturating_add(other.bytes),
            dup: self.dup || other.dup,
        }
    }
    /// Add fixed slot `bytes`, preserving the duplicate flag.
    fn plus(self, bytes: usize) -> Self {
        Probe {
            bytes: self.bytes.saturating_add(bytes),
            dup: self.dup,
        }
    }
    /// Mark that a duplicate or out-of-order map key was seen at this level.
    fn mark_dup(self) -> Self {
        Probe { dup: true, ..self }
    }
    /// Translate into the public sizing result: a duplicate becomes a descriptive codec error
    /// (postcard could not carry the message itself), otherwise the accounted byte total.
    fn finish(self) -> Result<usize, super::StorageError> {
        if self.dup {
            Err(super::StorageError::Codec(
                "duplicate or non-ascending map key in encoded record (repeated PropKeyId or \
                 repeated Value::Map string key, or a key out of ascending order); a BTreeMap-backed \
                 record can only ever encode keys in strictly ascending order"
                    .to_string(),
            ))
        } else {
            Ok(self.bytes)
        }
    }
}

/// Reads a [`NodeRecord`]'s fields in wire order, handing each label to `label` and the property
/// map to `props`. Every read of a record that builds none goes through here.
fn walk_node<'de, D: Deserializer<'de>, P: DeserializeSeed<'de>>(
    d: D,
    label: impl FnMut(LabelId),
    props: P,
) -> Result<P::Value, D::Error> {
    struct V<L, P>(L, P);
    impl<'de, L: FnMut(LabelId), P: DeserializeSeed<'de>> Visitor<'de> for V<L, P> {
        type Value = P::Value;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a NodeRecord (labels, props)")
        }
        fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<P::Value, A::Error> {
            const WHAT: &str = "a NodeRecord (labels, props)";
            seq.next_element_seed(LabelsSeed(&mut self.0))?
                .ok_or_else(|| de::Error::invalid_length(0, &WHAT))?;
            seq.next_element_seed(self.1)?
                .ok_or_else(|| de::Error::invalid_length(1, &WHAT))
        }
    }
    d.deserialize_struct("NodeRecord", &["labels", "props"], V(label, props))
}

/// As [`walk_node`], for an [`EdgeRecord`]: its ends, its type and what `props` makes of the map.
fn walk_edge<'de, D: Deserializer<'de>, P: DeserializeSeed<'de>>(
    d: D,
    props: P,
) -> Result<(NodeId, NodeId, RelTypeId, P::Value), D::Error> {
    struct V<P>(P);
    impl<'de, P: DeserializeSeed<'de>> Visitor<'de> for V<P> {
        type Value = (NodeId, NodeId, RelTypeId, P::Value);
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an EdgeRecord (src, dst, ty, props)")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            const WHAT: &str = "an EdgeRecord (src, dst, ty, props)";
            // The scalars are read with their real (Copy, non-allocating) types.
            let src: NodeId = seq
                .next_element()?
                .ok_or_else(|| de::Error::invalid_length(0, &WHAT))?;
            let dst: NodeId = seq
                .next_element()?
                .ok_or_else(|| de::Error::invalid_length(1, &WHAT))?;
            let ty: RelTypeId = seq
                .next_element()?
                .ok_or_else(|| de::Error::invalid_length(2, &WHAT))?;
            let props = seq
                .next_element_seed(self.0)?
                .ok_or_else(|| de::Error::invalid_length(3, &WHAT))?;
            Ok((src, dst, ty, props))
        }
    }
    d.deserialize_struct("EdgeRecord", &["src", "dst", "ty", "props"], V(props))
}

// What a damaged record still reports on the reads that build little or nothing:
//
// - A full decode, the size probe and the bulk load's check report every fault, as before.
// - A read of one property walks the whole map. It reports a record that is cut off, an unknown
//   kind of value and a damaged value it hands on. It does not check that the text of a value or
//   map key it passes over is UTF-8 ([`Skipped`]).
// - A label test reads the labels and nothing after them ([`node_record_has_label`]), so it
//   reports nothing about the properties.
//
// Damage not reported here is reported by the first read that needs those bytes. The engine's
// block checksums cover the stored bytes all along.

/// Hands on the properties the first function names and passes over every other value without
/// allocating. The whole map is read, and a repeated key is handed on each time.
struct PickProps<W, F>(W, F);

impl<'de, W: Fn(PropKeyId) -> bool, F: FnMut(PropKeyId, Value)> DeserializeSeed<'de>
    for PickProps<W, F>
{
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        struct V<W, F>(W, F);
        impl<'de, W: Fn(PropKeyId) -> bool, F: FnMut(PropKeyId, Value)> Visitor<'de> for V<W, F> {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of PropKeyId to Value")
            }
            fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
                while let Some(key) = map.next_key::<PropKeyId>()? {
                    if (self.0)(key) {
                        (self.1)(key, map.next_value()?);
                    } else {
                        map.next_value::<Skipped>()?;
                    }
                }
                Ok(())
            }
        }
        d.deserialize_map(V(self.0, self.1))
    }
}

/// Stands for the property map where a read has no use for it: it takes no bytes.
struct Unread;

impl<'de> DeserializeSeed<'de> for Unread {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, _: D) -> Result<(), D::Error> {
        Ok(())
    }
}

/// Whether a postcard-encoded [`NodeRecord`] has `label`. Only the labels are read.
pub fn node_record_has_label(bytes: &[u8], label: LabelId) -> Result<bool, super::StorageError> {
    let mut found = false;
    walk_node(
        &mut postcard::Deserializer::from_bytes(bytes),
        |at| found |= at == label,
        Unread,
    )
    .map_err(|e| super::StorageError::Codec(e.to_string()))?;
    Ok(found)
}

/// One property of a postcard-encoded [`NodeRecord`], `None` when the node does not have it.
pub fn node_record_property(
    bytes: &[u8],
    key: PropKeyId,
) -> Result<Option<Value>, super::StorageError> {
    // The last of a repeated key wins, as it does in the decoded `BTreeMap`.
    let mut found = None;
    node_record_picked(bytes, |at| at == key, |_, value| found = Some(value))?;
    Ok(found)
}

/// One property of a postcard-encoded [`EdgeRecord`], `None` when it does not have it.
pub fn edge_record_property(
    bytes: &[u8],
    key: PropKeyId,
) -> Result<Option<Value>, super::StorageError> {
    let mut found = None;
    walk_edge(
        &mut postcard::Deserializer::from_bytes(bytes),
        PickProps(|at| at == key, |_, value| found = Some(value)),
    )
    .map_err(|e| super::StorageError::Codec(e.to_string()))?;
    Ok(found)
}

/// Shadow of [`NodeRecord`]: `labels` slot cost + `props` recursive cost. Holds only the running
/// [`Probe`] (accounted bytes + duplicate-key flag); no field payload is retained.
struct NodeExtra(Probe);

impl<'de> Deserialize<'de> for NodeExtra {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let mut labels = 0usize;
        let count = |_| labels = labels.saturating_add(size_of::<LabelId>());
        let props = walk_node(d, count, PhantomData::<PropsExtra>)?;
        Ok(NodeExtra(Probe::leaf(labels).merge(props.0)))
    }
}

/// Shadow of [`EdgeRecord`]: keeps only the `props` recursive [`Probe`]; the inline scalars carry
/// no extra bytes.
struct EdgeExtra(Probe);

impl<'de> Deserialize<'de> for EdgeExtra {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(EdgeExtra(walk_edge(d, PhantomData::<PropsExtra>)?.3 .0))
    }
}

/// Reads a `Vec<LabelId>`, handing on each with its real type (a `Copy` u32 newtype).
struct LabelsSeed<'a, F>(&'a mut F);

impl<'de, F: FnMut(LabelId)> DeserializeSeed<'de> for LabelsSeed<'_, F> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        struct V<'a, F>(&'a mut F);
        impl<'de, F: FnMut(LabelId)> Visitor<'de> for V<'_, F> {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a sequence of LabelId")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while let Some(label) = seq.next_element::<LabelId>()? {
                    (self.0)(label);
                }
                Ok(())
            }
        }
        d.deserialize_seq(V(self.0))
    }
}

/// Shadow of `BTreeMap<PropKeyId, Value>` (a [`crate::record::NodeRecord`]/[`EdgeRecord`] prop
/// map): sums `size_of::<PropKeyId>() + size_of::<Value>() + value_extra_bytes(value)` per entry,
/// matching `resultcell.rs`'s `prop_map_extra_bytes` exactly.
///
/// **Duplicate/out-of-order key detection:** real hydration decodes into an actual
/// `BTreeMap<PropKeyId, Value>`, which cannot hold two entries with the same key and always iterates
/// its entries in strictly ascending key order — so an honestly-encoded wire sequence is always
/// strictly ascending, and a wire-level duplicate silently collapses to one entry during decode. Such
/// a duplicate is reachable only via corrupted/tampered on-disk bytes (postcard's derived `Serialize`
/// for `BTreeMap` can never emit one), but if it ever occurs, this shadow must not silently overcount
/// relative to what actually hydrates — that would surface many hops downstream as
/// `RowBatch::from_reserved_rows`'s misleading "overcharge" accounting panic instead of what it
/// actually is: corrupted data. So this tracks only the single immediately-preceding key, in a
/// stack-resident `Option<PropKeyId>` (`PropKeyId` is `Copy + Ord`, confirmed against its
/// `id_newtype!`-derived definition in `grax-core/src/ids.rs`) — genuinely zero heap allocation,
/// unlike a `BTreeSet` of every key seen so far — and flags a violation the moment the current key is
/// less-than-or-equal-to the previous one. Because a strictly ascending sequence can never repeat a
/// key, this single adjacent `<=` check is guaranteed to catch every duplicate anywhere in the
/// sequence, not just adjacent ones; it additionally (and deliberately) rejects a corrupted map whose
/// keys are merely out of order with no repeated value. Either violation is recorded in the returned
/// [`Probe`]'s flag — which [`node_record_extra_bytes`]/[`edge_record_extra_bytes`] turn into a
/// descriptive codec error. The flag is used instead of an inline `de::Error::custom` because
/// postcard discards custom deserialization messages.
struct PropsExtra(Probe, bool, Option<PropKeyId>);

impl PropsExtra {
    fn facts(&self) -> PropFacts {
        PropFacts {
            ordered: !self.0.dup,
            null: self.1,
            max_key: self.2,
        }
    }
}

impl<'de> Deserialize<'de> for PropsExtra {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = PropsExtra;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of PropKeyId to Value")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<PropsExtra, A::Error> {
                let mut probe = Probe::default();
                let mut prev: Option<PropKeyId> = None;
                let (mut null, mut max) = (false, None);
                // The key is an interned id (a `Copy` u32 newtype), not a string, so it charges only
                // its slot cost — no key length, unlike a string-keyed `Value::Map`.
                while let Some(key) = map.next_key::<PropKeyId>()? {
                    // Always consume the paired value first so the byte stream stays aligned, even
                    // for an out-of-order entry we will end up flagging.
                    let val: ValueExtra = map.next_value()?;
                    let out_of_order = prev.is_some_and(|p| key <= p);
                    probe = probe
                        .plus(size_of::<PropKeyId>())
                        .plus(size_of::<Value>())
                        .merge(val.0);
                    if out_of_order {
                        probe = probe.mark_dup();
                    }
                    prev = Some(key);
                    null |= val.1;
                    max = max.max(Some(key));
                }
                Ok(PropsExtra(probe, null, max))
            }
        }
        d.deserialize_map(V)
    }
}

/// Shadow of [`grax_core::Value`]: its recursive `value_extra_bytes` contribution, carried in a
/// [`Probe`] so a duplicate key in any nested `Value::Map` bubbles up. Scalars
/// (`Null`/`Bool`/`Int`/`Float`) cost `0`; `Str`/`Bytes` cost their logical length; `List`/`Map`
/// recurse.
struct ValueExtra(Probe, bool);

/// Postcard variant discriminant captured from the enum's leading varint.
struct VariantIdx(u32);

impl<'de> Deserialize<'de> for VariantIdx {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = VariantIdx;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a Value variant index")
            }
            fn visit_u8<E: de::Error>(self, v: u8) -> Result<VariantIdx, E> {
                Ok(VariantIdx(u32::from(v)))
            }
            fn visit_u16<E: de::Error>(self, v: u16) -> Result<VariantIdx, E> {
                Ok(VariantIdx(u32::from(v)))
            }
            fn visit_u32<E: de::Error>(self, v: u32) -> Result<VariantIdx, E> {
                Ok(VariantIdx(v))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<VariantIdx, E> {
                Ok(VariantIdx(v as u32))
            }
        }
        // Postcard's `EnumAccess::variant_seed` reads the discriminant varint and hands this seed a
        // `U32Deserializer`, so `deserialize_u32` is the reliable entry point (postcard's own
        // `deserialize_identifier` returns `WontImplement`).
        d.deserialize_u32(V)
    }
}

impl<'de> Deserialize<'de> for ValueExtra {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ValueExtra;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a Value")
            }
            fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<ValueExtra, A::Error> {
                let (idx, variant): (VariantIdx, _) = data.variant()?;
                match idx.0 {
                    // Null: unit variant, no payload, no extra bytes.
                    0 => {
                        variant.unit_variant()?;
                        Ok(ValueExtra(Probe::default(), true))
                    }
                    // Bool: 1 payload byte, no extra bytes.
                    1 => {
                        variant.newtype_variant::<ConsumeBool>()?;
                        Ok(ValueExtra(Probe::default(), false))
                    }
                    // Int: zigzag varint payload, no extra bytes.
                    2 => {
                        variant.newtype_variant::<ConsumeI64>()?;
                        Ok(ValueExtra(Probe::default(), false))
                    }
                    // Float: fixed 8-byte payload (NOT a varint), no extra bytes.
                    3 => {
                        variant.newtype_variant::<ConsumeF64>()?;
                        Ok(ValueExtra(Probe::default(), false))
                    }
                    // Str: length-prefixed; extra = the logical byte length.
                    4 => {
                        let len: StrLen = variant.newtype_variant()?;
                        Ok(ValueExtra(Probe::leaf(len.0), false))
                    }
                    // Bytes: length-prefixed; extra = the logical byte length.
                    5 => {
                        let len: BytesLen = variant.newtype_variant()?;
                        Ok(ValueExtra(Probe::leaf(len.0), false))
                    }
                    // List: recurse.
                    6 => {
                        let inner: ListExtra = variant.newtype_variant()?;
                        Ok(ValueExtra(inner.0, false))
                    }
                    // Map: recurse.
                    7 => {
                        let inner: ValueMapExtra = variant.newtype_variant()?;
                        Ok(ValueExtra(inner.0, false))
                    }
                    other => Err(de::Error::custom(format!(
                        "unknown Value variant index {other}"
                    ))),
                }
            }
        }
        d.deserialize_enum(
            "Value",
            &[
                "Null", "Bool", "Int", "Float", "Str", "Bytes", "List", "Map",
            ],
            V,
        )
    }
}

/// Passes over one [`Value`]: its kind and lengths are read as a decode reads them, and its text
/// is taken as bytes, so it is not checked to be UTF-8.
struct Skipped;

impl<'de> Deserialize<'de> for Skipped {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Skipped;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a Value")
            }
            fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<Skipped, A::Error> {
                let (idx, variant): (VariantIdx, _) = data.variant()?;
                match idx.0 {
                    0 => variant.unit_variant()?,
                    1 => {
                        variant.newtype_variant::<ConsumeBool>()?;
                    }
                    2 => {
                        variant.newtype_variant::<ConsumeI64>()?;
                    }
                    3 => {
                        variant.newtype_variant::<ConsumeF64>()?;
                    }
                    // Str and Bytes are stored alike.
                    4 | 5 => {
                        variant.newtype_variant::<BytesLen>()?;
                    }
                    6 => {
                        variant.newtype_variant::<SkippedList>()?;
                    }
                    7 => {
                        variant.newtype_variant::<SkippedMap>()?;
                    }
                    other => {
                        return Err(de::Error::custom(format!(
                            "unknown Value variant index {other}"
                        )))
                    }
                }
                Ok(Skipped)
            }
        }
        d.deserialize_enum(
            "Value",
            &[
                "Null", "Bool", "Int", "Float", "Str", "Bytes", "List", "Map",
            ],
            V,
        )
    }
}

/// [`Skipped`] for the elements of a `Value::List`.
struct SkippedList;

impl<'de> Deserialize<'de> for SkippedList {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = SkippedList;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a list of Value")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<SkippedList, A::Error> {
                while seq.next_element::<Skipped>()?.is_some() {}
                Ok(SkippedList)
            }
        }
        d.deserialize_seq(V)
    }
}

/// [`Skipped`] for the entries of a `Value::Map`.
struct SkippedMap;

impl<'de> Deserialize<'de> for SkippedMap {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = SkippedMap;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of String to Value")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<SkippedMap, A::Error> {
                while map.next_key::<BytesLen>()?.is_some() {
                    map.next_value::<Skipped>()?;
                }
                Ok(SkippedMap)
            }
        }
        d.deserialize_map(V)
    }
}

/// Consumes a postcard `bool` payload (1 byte) without retaining it.
struct ConsumeBool;
impl<'de> Deserialize<'de> for ConsumeBool {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ConsumeBool;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a bool")
            }
            fn visit_bool<E: de::Error>(self, _v: bool) -> Result<ConsumeBool, E> {
                Ok(ConsumeBool)
            }
        }
        d.deserialize_bool(V)
    }
}

/// Consumes a postcard `i64` payload (zigzag varint) without retaining it.
struct ConsumeI64;
impl<'de> Deserialize<'de> for ConsumeI64 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ConsumeI64;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an i64")
            }
            fn visit_i64<E: de::Error>(self, _v: i64) -> Result<ConsumeI64, E> {
                Ok(ConsumeI64)
            }
        }
        d.deserialize_i64(V)
    }
}

/// Consumes a postcard `f64` payload (fixed 8 bytes) without retaining it.
struct ConsumeF64;
impl<'de> Deserialize<'de> for ConsumeF64 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ConsumeF64;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an f64")
            }
            fn visit_f64<E: de::Error>(self, _v: f64) -> Result<ConsumeF64, E> {
                Ok(ConsumeF64)
            }
        }
        d.deserialize_f64(V)
    }
}

/// Reads a postcard string's logical byte length without allocating an owned `String`. Postcard
/// serves `deserialize_str` via `visit_borrowed_str` (zero-copy over the input slice); the
/// `visit_str` arm is a defensive fallback that still only reads `.len()` off a borrowed `&str`.
struct StrLen(usize);
impl<'de> Deserialize<'de> for StrLen {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = StrLen;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<StrLen, E> {
                Ok(StrLen(v.len()))
            }
            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<StrLen, E> {
                Ok(StrLen(v.len()))
            }
        }
        d.deserialize_str(V)
    }
}

/// Reads a postcard byte-string's logical length without allocating an owned `Vec<u8>`. Served via
/// `visit_borrowed_bytes` (zero-copy); `visit_bytes` is a defensive, still-borrowing fallback.
struct BytesLen(usize);
impl<'de> Deserialize<'de> for BytesLen {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = BytesLen;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a byte string")
            }
            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<BytesLen, E> {
                Ok(BytesLen(v.len()))
            }
            fn visit_borrowed_bytes<E: de::Error>(self, v: &'de [u8]) -> Result<BytesLen, E> {
                Ok(BytesLen(v.len()))
            }
        }
        d.deserialize_bytes(V)
    }
}

/// Shadow of `Vec<Value>` (a `Value::List` payload): `items.len() * size_of::<Value>()` plus each
/// element's recursive extra bytes — matching `value_extra_bytes`'s `List` arm. A duplicate key in
/// any nested `Value::Map` element bubbles up through the carried [`Probe`].
struct ListExtra(Probe);
impl<'de> Deserialize<'de> for ListExtra {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ListExtra;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a list of Value")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<ListExtra, A::Error> {
                let mut count = 0usize;
                let mut probe = Probe::default();
                while let Some(elem) = seq.next_element::<ValueExtra>()? {
                    count = count.saturating_add(1);
                    probe = probe.merge(elem.0);
                }
                Ok(ListExtra(
                    probe.plus(count.saturating_mul(size_of::<Value>())),
                ))
            }
        }
        d.deserialize_seq(V)
    }
}

/// A zero-copy borrowed map key, distinct from [`StrLen`] (which discards the string content and
/// keeps only its length — fine for `Value::Str`/`Value::Bytes` payloads, but useless for detecting a
/// wire-level duplicate or out-of-order key, which requires comparing key *content*, not just
/// length). Retains the actual borrowed `&'de str` so [`ValueMapExtra::visit_map`] can order-check it
/// against the immediately preceding key, without ever allocating an owned `String` for the key. This
/// type is narrowly scoped to that one purpose — `StrLen` itself is left unmodified and keeps serving
/// `Value::Str`/`Value::Bytes`.
struct BorrowedKey<'de>(&'de str);
impl<'de> Deserialize<'de> for BorrowedKey<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = BorrowedKey<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a borrowed string")
            }
            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<BorrowedKey<'de>, E> {
                Ok(BorrowedKey(v))
            }
            // Postcard's slice-backed `from_bytes` deserializer always calls `visit_borrowed_str`
            // for a borrow-capable visitor (confirmed against the pinned postcard 1.1.3, same as
            // `StrLen`'s), so this arm is not expected to be reachable in practice. It is not, however,
            // a case we can silently treat as "shorter" or ignore: an owned, transient `&str` here
            // cannot be turned into a `&'de str` (there is nothing with lifetime `'de` to borrow from),
            // so the only sound response is a defensive decode error, never a panic or a fabricated
            // borrow.
            fn visit_str<E: de::Error>(self, _v: &str) -> Result<BorrowedKey<'de>, E> {
                Err(de::Error::custom(
                    "map key deserialized as an owned string, not a borrowed one; cannot dedup-check it",
                ))
            }
        }
        d.deserialize_str(V)
    }
}

/// Shadow of `BTreeMap<String, Value>` (a `Value::Map` payload): per entry charges
/// `size_of::<String>() + key.len() + size_of::<Value>() + value_extra_bytes(value)`, matching
/// `value_extra_bytes`'s `Map` arm (including the `f3786c9` string-key-slot correction). Distinct
/// from [`PropsExtra`], whose keys are interned `PropKeyId`s, not strings.
///
/// **Duplicate/out-of-order key detection:** the same corrupted-input concern as [`PropsExtra`]
/// applies here too — a real `BTreeMap<String, Value>` cannot hold two entries with the same key and
/// always iterates in strictly ascending key order, so a wire-level duplicate or reordering can only
/// come from corrupted/tampered bytes. Keys are read via [`BorrowedKey`] (not [`StrLen`], which
/// discards the content needed to compare keys), and only the single immediately-preceding key is
/// kept, in a stack-resident `Option<&'de str>` — genuinely zero heap allocation, unlike a `BTreeSet`
/// of every key seen so far, and still zero-copy (no owned-string allocation for the key content
/// itself). A violation is flagged the moment the current key is less-than-or-equal-to the previous
/// one: since a strictly ascending sequence can never repeat a key, this adjacent `<=` check catches
/// every duplicate anywhere in the sequence, not just adjacent ones, and additionally (deliberately)
/// rejects a corrupted map whose distinct keys are merely out of order. Either case is recorded in the
/// returned [`Probe`]'s flag (bubbled up rather than raised as an inline `de::Error::custom`, which
/// postcard would strip of its message).
struct ValueMapExtra(Probe);
impl<'de> Deserialize<'de> for ValueMapExtra {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ValueMapExtra;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of String to Value")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<ValueMapExtra, A::Error> {
                let mut probe = Probe::default();
                let mut prev: Option<&'de str> = None;
                while let Some(key) = map.next_key::<BorrowedKey<'de>>()? {
                    // Always consume the paired value first so the byte stream stays aligned, even
                    // for an out-of-order entry we will end up flagging.
                    let val: ValueExtra = map.next_value()?;
                    let out_of_order = prev.is_some_and(|p| key.0 <= p);
                    probe = probe
                        .plus(size_of::<String>())
                        .plus(key.0.len())
                        .plus(size_of::<Value>())
                        .merge(val.0);
                    if out_of_order {
                        probe = probe.mark_dup();
                    }
                    prev = Some(key.0);
                }
                Ok(ValueMapExtra(probe))
            }
        }
        d.deserialize_map(V)
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use grax_core::resultcell::{EdgeSnapshot, NodeSnapshot};
    use grax_core::{DatabaseId, EdgeId, PropMap, ResultCell, RowBatch};

    // -----------------------------------------------------------------------------------------
    // Independently re-derived oracle (06a-test style: a private second copy of the formula, not a
    // call into production `value_extra_bytes`/`prop_map_extra_bytes`, which are private to
    // grax-core anyway). The `accounted_bytes_for` cross-check below then independently pins these
    // same numbers against the *real* production formula.
    // -----------------------------------------------------------------------------------------

    fn oracle_value_extra(v: &Value) -> usize {
        match v {
            Value::Null | Value::Bool(_) | Value::Int(_) | Value::Float(_) => 0,
            Value::Str(s) => s.len(),
            Value::Bytes(b) => b.len(),
            Value::List(items) => {
                items.len() * size_of::<Value>()
                    + items.iter().map(oracle_value_extra).sum::<usize>()
            }
            Value::Map(m) => m
                .iter()
                .map(|(k, val)| {
                    size_of::<String>() + k.len() + size_of::<Value>() + oracle_value_extra(val)
                })
                .sum(),
        }
    }

    fn oracle_prop_map_extra(props: &PropMap) -> usize {
        props
            .values()
            .map(|v| size_of::<PropKeyId>() + size_of::<Value>() + oracle_value_extra(v))
            .sum()
    }

    fn oracle_node_extra(labels: &[LabelId], props: &PropMap) -> usize {
        labels.len().saturating_mul(size_of::<LabelId>()) + oracle_prop_map_extra(props)
    }

    /// The extra bytes a one-row/one-cell `RowBatch` would attribute to `cell`, isolated from the
    /// batch's fixed row-slot/cell-slot overhead — i.e. the real production `result_cell_extra_bytes`
    /// value, reached through the only public seam (`accounted_bytes_for`).
    fn production_cell_extra(cell: ResultCell) -> usize {
        let rows = vec![vec![cell]];
        let total = RowBatch::accounted_bytes_for(&rows);
        total - size_of::<Vec<ResultCell>>() - size_of::<ResultCell>()
    }

    fn props_of(pairs: &[(u32, Value)]) -> PropMap {
        pairs
            .iter()
            .map(|(k, v)| (PropKeyId(*k), v.clone()))
            .collect()
    }

    /// One node fixture: assert `node_record_extra_bytes(encoded)` equals both the re-derived oracle
    /// and the real production formula (via a hydrated `NodeSnapshot`).
    fn check_node(labels: Vec<LabelId>, props: PropMap) {
        let rec = NodeRecord {
            labels: labels.clone(),
            props: props.clone(),
        };
        let bytes = encode(&rec).unwrap();

        let peeked = node_record_extra_bytes(&bytes).unwrap();

        // Independent re-derived oracle.
        assert_eq!(
            peeked,
            oracle_node_extra(&labels, &props),
            "peek != re-derived oracle for node labels={labels:?}"
        );

        // Cross-check against the real production formula through a hydrated snapshot: decoding here
        // (owned) is allowed inside a test; the point is that the nonallocating peek on the *encoded*
        // bytes produces the identical number.
        let decoded: NodeRecord = decode(&bytes).unwrap();
        let snap = NodeSnapshot {
            db: DatabaseId(0),
            id: NodeId(1),
            labels: decoded.labels,
            props: decoded.props,
        };
        assert_eq!(
            peeked,
            production_cell_extra(ResultCell::Node(snap)),
            "peek != production accounted_bytes_for for node"
        );
    }

    /// One edge fixture: same two-way cross-check, edge side (props only, no labels).
    fn check_edge(props: PropMap) {
        let rec = EdgeRecord {
            src: NodeId(3),
            dst: NodeId(4),
            ty: RelTypeId(5),
            props: props.clone(),
        };
        let bytes = encode(&rec).unwrap();

        let peeked = edge_record_extra_bytes(&bytes).unwrap();

        assert_eq!(
            peeked,
            oracle_prop_map_extra(&props),
            "peek != re-derived oracle for edge"
        );

        let decoded: EdgeRecord = decode(&bytes).unwrap();
        let snap = EdgeSnapshot {
            db: DatabaseId(0),
            id: EdgeId(1),
            ty: decoded.ty,
            src: decoded.src,
            dst: decoded.dst,
            props: decoded.props,
        };
        assert_eq!(
            peeked,
            production_cell_extra(ResultCell::Edge(snap)),
            "peek != production accounted_bytes_for for edge"
        );
    }

    #[test]
    fn every_value_variant_node_and_edge() {
        let nested_list = Value::List(vec![
            Value::Int(1),
            Value::Str("abc".into()),
            Value::List(vec![Value::Bytes(vec![9, 9, 9]), Value::Bool(true)]),
        ]);
        let mut inner_map = BTreeMap::new();
        inner_map.insert("k1".to_string(), Value::Int(7));
        inner_map.insert("nested".to_string(), Value::Str("deep".into()));
        let nested_map = Value::Map({
            let mut m = BTreeMap::new();
            m.insert("outer".to_string(), Value::Map(inner_map));
            m.insert("list".to_string(), Value::List(vec![Value::Float(1.5)]));
            m
        });

        // Each fixture exercises one (or a combination of) Value variant, plus the empty-container
        // and empty-string/bytes edge cases, plus a Float specifically (fixed-width vs varint).
        let variants: Vec<Value> = vec![
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Int(0),
            Value::Int(-1),
            Value::Int(i64::MIN),
            Value::Int(i64::MAX),
            Value::Float(0.0),
            Value::Float(-2.5),
            Value::Float(f64::MAX),
            Value::Float(f64::MIN_POSITIVE),
            Value::Str(String::new()), // empty string
            Value::Str("hello world".into()),
            Value::Bytes(Vec::new()), // empty bytes
            Value::Bytes(vec![0u8, 255u8, 7u8, 42u8]),
            Value::List(Vec::new()), // empty list
            Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
            nested_list.clone(),
            Value::Map(BTreeMap::new()), // empty map
            nested_map.clone(),
        ];

        // Node with no labels / no props.
        check_node(vec![], PropMap::new());
        // Node with several labels, no props.
        check_node(vec![LabelId(1), LabelId(2), LabelId(300)], PropMap::new());

        // One prop per variant, on both node and edge records.
        for (i, v) in variants.iter().enumerate() {
            let props = props_of(&[(i as u32, v.clone())]);
            check_node(vec![LabelId(10)], props.clone());
            check_edge(props);
        }

        // Several props of mixed variants together, node and edge.
        let mixed = props_of(&[
            (1, Value::Null),
            (2, Value::Float(3.25)),
            (3, Value::Str("mixed".into())),
            (4, nested_list),
            (5, nested_map),
            (6, Value::Bytes(vec![1, 2, 3])),
        ]);
        check_node(vec![LabelId(1), LabelId(2)], mixed.clone());
        check_edge(mixed);

        // Edge with no props.
        check_edge(PropMap::new());
    }

    #[test]
    fn float_is_fixed_eight_bytes_not_varint() {
        // A regression guard for the single most likely shadow-dispatch mistake: treating Float as a
        // varint. If the shadow consumed the wrong width for the f64 payload, a record whose Float is
        // followed by another prop would misalign and either error or miscount. Two props, Float
        // first, then a Str whose length must still be read correctly afterward.
        let props = props_of(&[(1, Value::Float(1234.5678)), (2, Value::Str("tail".into()))]);
        let rec = NodeRecord {
            labels: vec![],
            props: props.clone(),
        };
        let bytes = encode(&rec).unwrap();
        let peeked = node_record_extra_bytes(&bytes).unwrap();
        // Float contributes 0 extra; "tail" contributes 4; plus two (PropKeyId + Value) slots.
        let expected = 2 * (size_of::<PropKeyId>() + size_of::<Value>()) + "tail".len();
        assert_eq!(peeked, oracle_prop_map_extra(&props));
        assert_eq!(peeked, expected);
    }

    #[test]
    fn malformed_bytes_error_not_panic() {
        // Truncated / garbage input must surface as a Codec error, never a panic or silent wrong
        // number.
        assert!(node_record_extra_bytes(&[]).is_err());
        assert!(edge_record_extra_bytes(&[0xff, 0xff, 0xff]).is_err());
    }

    // -----------------------------------------------------------------------------------------
    // Duplicate-key detection (corrupted-record guard). The real BTreeMap-backed
    // NodeRecord/EdgeRecord/Value::Map can never *encode* a duplicate key, so to craft the
    // corrupted wire we use Vec-backed mirror structs. Each mirror is serialized via
    // `serialize_map`, and is proven byte-identical to the real BTreeMap-backed record on
    // unique keys before any duplicate is crafted (`vec_backed_props_serialize_identically`).
    // -----------------------------------------------------------------------------------------

    use serde::ser::SerializeMap;
    use serde::Serializer;

    /// A record prop map as an ordered `Vec` of pairs, serialized as a postcard map — byte-identical
    /// to `BTreeMap<PropKeyId, Value>` on unique keys, but able to encode a duplicate `PropKeyId`.
    struct PropVec(Vec<(PropKeyId, Value)>);
    impl Serialize for PropVec {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let mut m = s.serialize_map(Some(self.0.len()))?;
            for (k, v) in &self.0 {
                m.serialize_entry(k, v)?;
            }
            m.end()
        }
    }

    #[derive(Serialize)]
    struct NodeRecordVec {
        labels: Vec<LabelId>,
        props: PropVec,
    }

    #[derive(Serialize)]
    struct EdgeRecordVec {
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        props: PropVec,
    }

    /// A stand-in for `Value::Map` that serializes with the same postcard wire form (enum variant
    /// index 7, then a length-prefixed map) but from a `Vec` of pairs, so a duplicate *string* key
    /// can be crafted — impossible with a real `BTreeMap<String, Value>`-backed `Value::Map`.
    struct ValueMapVec(Vec<(String, Value)>);
    impl Serialize for ValueMapVec {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            // `Value::Map` is variant index 7 of the `Value` enum (Null=0 .. Map=7).
            s.serialize_newtype_variant("Value", 7, "Map", &InnerStrMap(&self.0))
        }
    }
    struct InnerStrMap<'a>(&'a [(String, Value)]);
    impl Serialize for InnerStrMap<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let mut m = s.serialize_map(Some(self.0.len()))?;
            for (k, v) in self.0 {
                m.serialize_entry(k, v)?;
            }
            m.end()
        }
    }

    /// A record prop map whose values are [`ValueMapVec`] stand-ins (so the record's single property
    /// is a `Value::Map` we can give a duplicate string key).
    struct PropVecMapVal(Vec<(PropKeyId, ValueMapVec)>);
    impl Serialize for PropVecMapVal {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let mut m = s.serialize_map(Some(self.0.len()))?;
            for (k, v) in &self.0 {
                m.serialize_entry(k, v)?;
            }
            m.end()
        }
    }
    #[derive(Serialize)]
    struct NodeRecordMapVal {
        labels: Vec<LabelId>,
        props: PropVecMapVal,
    }

    #[test]
    fn vec_backed_props_serialize_identically() {
        // Unique, ascending-key props: the Vec-backed mirrors must produce byte-identical wire to the
        // real BTreeMap-backed records, so crafting a duplicate with a mirror is a faithful probe of
        // what a corrupted record's bytes would look like.
        let pairs = vec![
            (PropKeyId(1), Value::Int(5)),
            (PropKeyId(2), Value::Str("x".into())),
            (PropKeyId(7), Value::Bytes(vec![9, 9])),
        ];

        let node = NodeRecord {
            labels: vec![LabelId(9), LabelId(4)],
            props: pairs.iter().cloned().collect(),
        };
        let node_vec = NodeRecordVec {
            labels: vec![LabelId(9), LabelId(4)],
            props: PropVec(pairs.clone()),
        };
        assert_eq!(encode(&node).unwrap(), encode(&node_vec).unwrap());

        let edge = EdgeRecord {
            src: NodeId(3),
            dst: NodeId(4),
            ty: RelTypeId(5),
            props: pairs.iter().cloned().collect(),
        };
        let edge_vec = EdgeRecordVec {
            src: NodeId(3),
            dst: NodeId(4),
            ty: RelTypeId(5),
            props: PropVec(pairs.clone()),
        };
        assert_eq!(encode(&edge).unwrap(), encode(&edge_vec).unwrap());

        // The `Value::Map` stand-in matches a real `Value::Map` on unique keys, too.
        let real_map = Value::Map(BTreeMap::from([
            ("a".to_string(), Value::Int(1)),
            ("b".to_string(), Value::Str("z".into())),
        ]));
        let node_real = NodeRecord {
            labels: vec![],
            props: [(PropKeyId(1), real_map)].into_iter().collect(),
        };
        let node_stub = NodeRecordMapVal {
            labels: vec![],
            props: PropVecMapVal(vec![(
                PropKeyId(1),
                ValueMapVec(vec![
                    ("a".to_string(), Value::Int(1)),
                    ("b".to_string(), Value::Str("z".into())),
                ]),
            )]),
        };
        assert_eq!(encode(&node_real).unwrap(), encode(&node_stub).unwrap());
    }

    #[test]
    fn duplicate_prop_key_rejected_node_and_edge() {
        // A duplicate PropKeyId on the wire (reachable only via corruption): the size probe must
        // reject it with a "duplicate"-naming codec error rather than silently overcount.
        let node = NodeRecordVec {
            labels: vec![LabelId(1)],
            props: PropVec(vec![
                (PropKeyId(1), Value::Int(5)),
                (PropKeyId(1), Value::Str("second".into())),
            ]),
        };
        let node_bytes = encode(&node).unwrap();
        let err = node_record_extra_bytes(&node_bytes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate"),
            "node dup-key error must name the duplicate, got: {err}"
        );

        // Edge props flow through the same `PropsExtra` probe.
        let edge = EdgeRecordVec {
            src: NodeId(3),
            dst: NodeId(4),
            ty: RelTypeId(5),
            props: PropVec(vec![
                (PropKeyId(2), Value::Int(1)),
                (PropKeyId(2), Value::Int(2)),
            ]),
        };
        let edge_bytes = encode(&edge).unwrap();
        let err = edge_record_extra_bytes(&edge_bytes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate"),
            "edge dup-key error must name the duplicate, got: {err}"
        );
    }

    #[test]
    fn duplicate_value_map_string_key_rejected() {
        // A `Value::Map` with a duplicate string key (reachable only via corruption): the
        // `ValueMapExtra` probe must flag it, surfacing a "duplicate" codec error through the record.
        let node = NodeRecordMapVal {
            labels: vec![],
            props: PropVecMapVal(vec![(
                PropKeyId(1),
                ValueMapVec(vec![
                    ("k".to_string(), Value::Int(1)),
                    ("k".to_string(), Value::Int(2)),
                ]),
            )]),
        };
        let bytes = encode(&node).unwrap();
        let err = node_record_extra_bytes(&bytes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate"),
            "Value::Map dup-key error must name the duplicate, got: {err}"
        );
    }

    #[test]
    fn duplicate_prop_key_rejected_non_adjacent_node_and_edge() {
        // A duplicate PropKeyId that is NOT wire-adjacent — wire order [1, 2, 1], the duplicate `1`
        // separated by a distinct key `2`. The strict-monotonicity check only ever compares a key
        // against the single immediately-preceding one, but this must still be caught: for `1` to
        // reappear after the sequence has already reached `2`, the adjacent pair (2, 1) is itself a
        // descent (1 <= 2), so the single adjacent `<=` check catches it without needing to remember
        // every key seen so far.
        let node = NodeRecordVec {
            labels: vec![LabelId(1)],
            props: PropVec(vec![
                (PropKeyId(1), Value::Int(1)),
                (PropKeyId(2), Value::Int(2)),
                (PropKeyId(1), Value::Int(3)),
            ]),
        };
        let node_bytes = encode(&node).unwrap();
        let err = node_record_extra_bytes(&node_bytes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate"),
            "non-adjacent node dup-key error must name the duplicate, got: {err}"
        );

        // Edge props flow through the same `PropsExtra` probe.
        let edge = EdgeRecordVec {
            src: NodeId(3),
            dst: NodeId(4),
            ty: RelTypeId(5),
            props: PropVec(vec![
                (PropKeyId(1), Value::Int(1)),
                (PropKeyId(2), Value::Int(2)),
                (PropKeyId(1), Value::Int(3)),
            ]),
        };
        let edge_bytes = encode(&edge).unwrap();
        let err = edge_record_extra_bytes(&edge_bytes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate"),
            "non-adjacent edge dup-key error must name the duplicate, got: {err}"
        );
    }

    #[test]
    fn duplicate_value_map_string_key_rejected_non_adjacent() {
        // Same non-adjacent-duplicate shape as above, but for a `Value::Map` string key: wire order
        // ["a", "b", "a"].
        let node = NodeRecordMapVal {
            labels: vec![],
            props: PropVecMapVal(vec![(
                PropKeyId(1),
                ValueMapVec(vec![
                    ("a".to_string(), Value::Int(1)),
                    ("b".to_string(), Value::Int(2)),
                    ("a".to_string(), Value::Int(3)),
                ]),
            )]),
        };
        let bytes = encode(&node).unwrap();
        let err = node_record_extra_bytes(&bytes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate"),
            "non-adjacent Value::Map dup-key error must name the duplicate, got: {err}"
        );
    }

    #[test]
    fn out_of_order_distinct_keys_also_rejected() {
        // Not a duplicate at all — three *distinct* PropKeyIds in non-ascending wire order [2, 1, 3].
        // A real BTreeMap-backed record could never produce this on the wire (BTreeMap always
        // serializes in strictly ascending key order), so it is corrupted data exactly as much as an
        // actual repeated key is. This documents a deliberate strengthening of the check (rejecting
        // reordered-but-duplicate-free maps too) — it is not required by the "duplicate" acceptance
        // criterion, since no key value repeats here, but falls out for free from the same `<=`
        // monotonicity test and is asserted here so the behavior isn't mistaken for a bug later.
        let node = NodeRecordVec {
            labels: vec![],
            props: PropVec(vec![
                (PropKeyId(2), Value::Int(1)),
                (PropKeyId(1), Value::Int(2)),
                (PropKeyId(3), Value::Int(3)),
            ]),
        };
        let bytes = encode(&node).unwrap();
        let err = node_record_extra_bytes(&bytes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate"),
            "out-of-order distinct-key error should still surface via the same codec message, got: {err}"
        );
    }
}

#[cfg(test)]
mod property_read_tests {
    use super::*;
    use proptest::prelude::*;

    fn value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::Int),
            any::<f64>().prop_map(Value::Float),
            ".{0,8}".prop_map(Value::Str),
            prop::collection::vec(any::<u8>(), 0..8).prop_map(Value::Bytes),
        ];
        leaf.prop_recursive(3, 24, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4).prop_map(Value::List),
                prop::collection::btree_map(".{0,3}", inner, 0..4).prop_map(Value::Map),
            ]
        })
    }

    fn props() -> impl Strategy<Value = BTreeMap<PropKeyId, Value>> {
        prop::collection::btree_map((0u32..8).prop_map(PropKeyId), value(), 0..6)
    }

    /// A skipping property read against the full decode: the same value or error, except that a
    /// read may pass over text that the decode refuses. Compared as text, so that a `NaN` equals
    /// itself.
    fn same<T: std::fmt::Debug>(
        picked: Result<T, crate::StorageError>,
        full: Result<T, crate::StorageError>,
        bytes: &[u8],
    ) {
        let text = format!("{full:?}");
        if !text.contains("utf-8") {
            assert_eq!(format!("{picked:?}"), text, "{bytes:?}");
        }
    }

    /// The skipping reads of `bytes` against the decodes of what they read.
    fn agrees(bytes: &[u8]) {
        for label in [0, 1, 7, 299].map(LabelId) {
            // The labels alone, which come first.
            let labels = decode::<Vec<LabelId>>(bytes).map(|labels| labels.contains(&label));
            let walked = node_record_has_label(bytes, label);
            assert_eq!(format!("{walked:?}"), format!("{labels:?}"), "{bytes:?}");
        }
        for key in (0..9).map(PropKeyId) {
            let node = decode::<NodeRecord>(bytes).map(|mut r| r.props.remove(&key));
            let picked = node_record_property(bytes, key);
            same(picked, node, bytes);
            let edge = decode::<EdgeRecord>(bytes).map(|mut r| r.props.remove(&key));
            let picked = edge_record_property(bytes, key);
            same(picked, edge, bytes);
        }
    }

    proptest! {
        #[test]
        fn a_single_property_read_equals_the_full_decode(
            labels in prop::collection::vec(
                prop_oneof![0u32..8, Just(299u32)].prop_map(LabelId),
                0..4,
            ),
            props in props(),
            damage in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..4),
            cut in any::<prop::sample::Index>(),
        ) {
            let node = encode(&NodeRecord { labels, props: props.clone() }).unwrap();
            let edge = encode(&EdgeRecord {
                src: NodeId(1),
                dst: NodeId(u64::MAX),
                ty: RelTypeId(3),
                props,
            })
            .unwrap();
            for bytes in [node, edge] {
                agrees(&bytes);
                agrees(&bytes[..cut.index(bytes.len())]);
                let mut damaged = bytes;
                for (at, byte) in &damage {
                    let at = at.index(damaged.len());
                    damaged[at] = *byte;
                }
                agrees(&damaged);
            }
        }
    }

    #[test]
    fn a_label_test_reads_the_labels_only() {
        // Label 1; one property, a string of two bytes with one of them missing.
        let bytes = [1, 1, 1, 2, 4, 2, b'a'];
        assert!(matches!(
            node_record_has_label(&bytes, LabelId(1)),
            Ok(true)
        ));
        assert!(node_record_property(&bytes, PropKeyId(2)).is_err());
        // Cut off inside the labels.
        assert!(node_record_has_label(&bytes[..1], LabelId(1)).is_err());
        agrees(&bytes);
    }

    #[test]
    fn text_that_is_passed_over_is_not_checked() {
        // No labels; key 1: the text `0xff`, alone, in a list and as a map's key; key 2: `Int(1)`.
        for first in [&[4, 1, 0xff][..], &[6, 1, 4, 1, 0xff], &[7, 1, 1, 0xff, 0]] {
            let bytes = [&[0, 2, 1][..], first, &[2, 2, 2]].concat();
            assert!(matches!(
                node_record_property(&bytes, PropKeyId(2)),
                Ok(Some(Value::Int(1)))
            ));
            assert!(node_record_property(&bytes, PropKeyId(1)).is_err());
            assert!(decode::<NodeRecord>(&bytes).is_err());
            assert!(node_record_extra_bytes(&bytes).is_err());
            assert!(probe_node(&bytes, |_| {}).is_err());
        }
        // An unknown kind of value is reported also where it is passed over.
        let bytes = [0, 2, 1, 9, 2, 2, 2];
        assert!(node_record_property(&bytes, PropKeyId(2)).is_err());
    }

    #[test]
    fn the_last_of_a_repeated_key_wins_as_in_the_decoded_map() {
        // Labels: none. Two entries, both key 2: `Int(1)` then `Int(2)`.
        let bytes = [0, 2, 2, 2, 2, 2, 2, 4];
        assert!(matches!(
            node_record_property(&bytes, PropKeyId(2)),
            Ok(Some(Value::Int(2)))
        ));
        agrees(&bytes);
    }
}
