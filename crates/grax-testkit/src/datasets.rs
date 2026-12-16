//! Deterministic dataset builders for the P1 perf/space gate (perf-contract §5–6). Small, obvious,
//! seed-free (structure only) graphs the benches and the space/alloc gates share: a **narrow** chain,
//! a **wide-property** chain, and a **supernode** fixture (where adjacency/degree costs concentrate).
//!
//! Builds are **batched** into a few explicit `WriteTxn` commits (not one `Immediate` fsync per
//! entity) so datasets of 10⁵ entities are cheap to construct even on a slow-fsync host, and each
//! batch runs through `WriteTxn::ingest` (P3 slice 5) so table handles are opened once per commit
//! rather than once per `create_node`/`create_edge` call.

use grax_core::{LabelId, NodeId, PropKeyId, RelTypeId, Value};
use grax_storage::{Database, StorageError};
use std::collections::BTreeMap;

type Props = BTreeMap<PropKeyId, Value>;

/// Operations per batched commit (keeps each `WriteTxn` well under the default write caps).
const BATCH: u64 = 5_000;

/// A path of `nodes` nodes joined by `nodes − 1` single-type edges, one label per node, no
/// properties (the "narrow" dataset). Returns `(node_count, edge_count)`.
// Recorded reference outputs depend on what this builds (`reference::state`).
pub fn build_chain(db: &Database, nodes: u64) -> Result<(u64, u64), StorageError> {
    let mut prev: Option<NodeId> = None;
    let mut edges = 0u64;
    let mut i = 0;
    while i < nodes {
        let end = (i + BATCH).min(nodes);
        let w = db.begin_write()?;
        w.ingest(|b| {
            for _ in i..end {
                let n = b.create_node(vec![LabelId(0)], Props::new())?;
                if let Some(p) = prev {
                    b.create_edge(p, n, RelTypeId(0), Props::new())?;
                    edges += 1;
                }
                prev = Some(n);
            }
            Ok(())
        })?;
        w.commit()?;
        i = end;
    }
    Ok((nodes, edges))
}

/// A chain where every node carries `props_per_node` string properties and two labels (the
/// "wide-property" dataset — exercises record size, not adjacency). Returns `(node_count,
/// edge_count)`.
// Recorded reference outputs depend on what this builds (`reference::state`).
pub fn build_wide(
    db: &Database,
    nodes: u64,
    props_per_node: u32,
) -> Result<(u64, u64), StorageError> {
    let mut prev: Option<NodeId> = None;
    let mut edges = 0u64;
    let mut i = 0;
    while i < nodes {
        let end = (i + BATCH).min(nodes);
        let w = db.begin_write()?;
        w.ingest(|b| {
            for j in i..end {
                let mut props = Props::new();
                for k in 0..props_per_node {
                    props.insert(PropKeyId(k), Value::Str(format!("val-{j}-{k}")));
                }
                let n = b.create_node(vec![LabelId(0), LabelId(1)], props)?;
                if let Some(p) = prev {
                    b.create_edge(p, n, RelTypeId(0), Props::new())?;
                    edges += 1;
                }
                prev = Some(n);
            }
            Ok(())
        })?;
        w.commit()?;
        i = end;
    }
    Ok((nodes, edges))
}

/// One hub node with `leaves` out-edges to distinct leaf nodes (the "supernode" fixture, where
/// adjacency scan / degree / `edges_between` behaviour matters most). Returns `(hub, leaf_ids)`.
// Recorded reference outputs depend on what this builds (`reference::state`).
pub fn build_supernode(db: &Database, leaves: u64) -> Result<(NodeId, Vec<NodeId>), StorageError> {
    let hub = {
        let w = db.begin_write()?;
        let hub = w.create_node(vec![LabelId(0)], Props::new())?;
        w.commit()?;
        hub
    };
    let mut ids = Vec::with_capacity(leaves as usize);
    let mut i = 0;
    while i < leaves {
        let end = (i + BATCH).min(leaves);
        let w = db.begin_write()?;
        w.ingest(|b| {
            for _ in i..end {
                let l = b.create_node(vec![], Props::new())?;
                b.create_edge(hub, l, RelTypeId(0), Props::new())?;
                ids.push(l);
            }
            Ok(())
        })?;
        w.commit()?;
        i = end;
    }
    Ok((hub, ids))
}

/// A complete `branch`-ary tree of the given `depth` (`depth` root→leaf edges), one edge type, no
/// properties — the fixture for **variable-length / BFS depth** and the `O(depth)`-memory standing
/// gate (many enumerated paths, shallow resident state). Returns `(root, leaves)` where
/// `leaves.len() == branch.pow(depth)`. The caller sizes `branch`/`depth`; node count is
/// `(branch^(depth+1) − 1)/(branch − 1)`, so keep the product modest.
// Recorded reference outputs depend on what this builds (`reference::state`).
pub fn build_tree(
    db: &Database,
    branch: u64,
    depth: u32,
) -> Result<(NodeId, Vec<NodeId>), StorageError> {
    let root = {
        let w = db.begin_write()?;
        let r = w.create_node(vec![LabelId(0)], Props::new())?;
        w.commit()?;
        r
    };
    let mut frontier = vec![root];
    for _ in 0..depth {
        let mut next = Vec::with_capacity(frontier.len() * branch as usize);
        let mut parent_idx = 0;
        while parent_idx < frontier.len() {
            let w = db.begin_write()?;
            w.ingest(|b| {
                let mut ops = 0u64;
                // Whole parents per commit (not mid-parent, unlike the pre-ingest version) --
                // harmless: BATCH is just a write-cap safety margin, not a structural boundary.
                while parent_idx < frontier.len() && ops < BATCH {
                    let parent = frontier[parent_idx];
                    for _ in 0..branch {
                        let child = b.create_node(vec![], Props::new())?;
                        b.create_edge(parent, child, RelTypeId(0), Props::new())?;
                        next.push(child);
                        ops += 2;
                    }
                    parent_idx += 1;
                }
                Ok(())
            })?;
            w.commit()?;
        }
        frontier = next;
    }
    Ok((root, frontier))
}

/// A complete directed graph `K_n` — `n` nodes with every `i → j` (`i ≠ j`) edge, one edge type, no
/// properties. The **path-explosion** fixture: relationship-unique variable-length enumeration from
/// any node grows factorially, so it exercises the mandatory `max_rows`/path caps and the
/// `O(depth)`-memory bound *under* explosion. Returns the node ids. Keep `n` small (edges are
/// `n·(n−1)`; simple-path counts blow up fast).
// Recorded reference outputs depend on what this builds (`reference::state`).
pub fn build_complete(db: &Database, n: u64) -> Result<Vec<NodeId>, StorageError> {
    let mut ids = Vec::with_capacity(n as usize);
    let mut i = 0;
    while i < n {
        let end = (i + BATCH).min(n);
        let w = db.begin_write()?;
        w.ingest(|b| {
            for _ in i..end {
                ids.push(b.create_node(vec![], Props::new())?);
            }
            Ok(())
        })?;
        w.commit()?;
        i = end;
    }

    let pairs: Vec<(usize, usize)> = (0..n as usize)
        .flat_map(|a| {
            (0..n as usize)
                .filter(move |&b| b != a)
                .map(move |b| (a, b))
        })
        .collect();
    let mut idx = 0;
    while idx < pairs.len() {
        let end = (idx + BATCH as usize).min(pairs.len());
        let w = db.begin_write()?;
        w.ingest(|b| {
            for &(a, bb) in &pairs[idx..end] {
                b.create_edge(ids[a], ids[bb], RelTypeId(0), Props::new())?;
            }
            Ok(())
        })?;
        w.commit()?;
        idx = end;
    }
    Ok(ids)
}
