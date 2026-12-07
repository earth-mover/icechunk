//! Comparisons of node records and of an array's logical refs between two snapshots,
//! shared by merges and diffs.

use std::{pin::pin, sync::Arc};

use async_stream::try_stream;
use futures::{
    StreamExt as _, TryStreamExt as _,
    stream::{self, BoxStream},
};

use crate::{
    asset_manager::AssetManager,
    format::{
        NodeId, NodeType,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, DimensionName},
        v3::{
            fields::Doc,
            keys::{chunk_refs_range, split_chunk_refs_key},
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::{
        V3ResultExt as _,
        diff::{Changed, diff_trees},
        invalid,
        read::{self, in_grid, key_order_coords},
        snapshot::{SnapshotV3, TreeSel},
    },
    repository::{RepositoryResult, ic3_unsupported_error, session_to_repository_error},
};

/// The metadata of a record (M6): node type, document, and for arrays shape,
/// dimension names and key order.
#[derive(PartialEq)]
pub(crate) struct Meta<'a> {
    node_type: NodeType,
    doc: &'a Doc,
    shape: Option<&'a ArrayShape>,
    dimension_names: Option<&'a Vec<DimensionName>>,
    key_order: Option<&'a Vec<u8>>,
}

pub(crate) fn meta(r: &NodeRecord) -> Meta<'_> {
    let array = match &r.body {
        RecordBody::Group => None,
        RecordBody::Array(a) => Some(a),
    };
    Meta {
        node_type: r.node_type(),
        doc: &r.doc,
        shape: array.map(|a| &a.shape),
        dimension_names: array.and_then(|a| a.dimension_names.as_ref()),
        key_order: array.and_then(|a| a.key_order.as_ref()),
    }
}

/// What makes two records the same node: a group is its path, an array its id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Ident {
    Group,
    Array(NodeId),
}

pub(crate) fn ident(r: &NodeRecord) -> Ident {
    match r.body {
        RecordBody::Group => Ident::Group,
        RecordBody::Array(_) => Ident::Array(r.id.clone()),
    }
}

pub(crate) fn same_node(x: &NodeRecord, y: &NodeRecord) -> bool {
    ident(x) == ident(y)
}

pub(crate) fn in_tree(r: &NodeRecord) -> bool {
    matches!(&r.body, RecordBody::Array(ArrayMeta { refs: RecordRefs::InTree, .. }))
}

/// Whether two records carry the same `refs_stamp`, which isn't `None`.
pub(crate) fn same_stamp(x: &NodeRecord, y: &NodeRecord) -> bool {
    match (&x.body, &y.body) {
        (RecordBody::Array(x), RecordBody::Array(y)) => {
            x.refs_stamp.is_some() && x.refs_stamp == y.refs_stamp
        }
        _ => false,
    }
}

/// The coordinates of a chunk, its old ref and its new ref.
pub(crate) type RefChange = (Vec<u32>, Option<ChunkPayload>, Option<ChunkPayload>);

pub(crate) fn array_meta(rec: &NodeRecord) -> RepositoryResult<&ArrayMeta> {
    match &rec.body {
        RecordBody::Array(meta) => Ok(meta),
        RecordBody::Group => Err(invalid(format!("chunk refs of group {}", rec.id))),
    }
}

/// The logical ref of an in-tree entry of an array: `None` for a key of another
/// number of dimensions or outside the grid.
fn logical(
    key: &[u8],
    payload: Option<ChunkPayload>,
    rec: &NodeRecord,
    meta: &ArrayMeta,
) -> RepositoryResult<Option<(Vec<u32>, ChunkPayload)>> {
    let Some(payload) = payload else { return Ok(None) };
    let ndim = meta.shape.len();
    if Some(key.len()) != ndim.checked_mul(4).and_then(|n| n.checked_add(rec.id.0.len()))
    {
        return Ok(None);
    }
    let (_, coords) =
        split_chunk_refs_key(key, ndim, meta.key_order.as_deref()).or_repo()?;
    Ok(in_grid(&meta.shape, &coords).then_some((coords, payload)))
}

/// Changes of one array's logical refs from `(old_snap, old_rec)` to `(new_snap,
/// new_rec)`, in key order. A `None` record is an array without refs. Both in-tree
/// with the same id: a tree diff of the id's range (committed in-tree arrays have no
/// keys outside their grid). Otherwise a merge-join of `read::existing_chunks` on both
/// sides.
pub(crate) fn ref_changes<'a>(
    am: &'a Arc<AssetManager>,
    old: (&'a SnapshotV3, Option<&'a NodeRecord>),
    new: (&'a SnapshotV3, Option<&'a NodeRecord>),
) -> BoxStream<'a, RepositoryResult<RefChange>> {
    try_stream! {
        let ((old_snap, old_rec), (new_snap, new_rec)) = (old, new);
        let old_meta = old_rec.map(array_meta).transpose()?;
        let new_meta = new_rec.map(array_meta).transpose()?;
        if let (Some(o), Some(n)) = (old_meta, new_meta)
            && o.key_order != n.key_order
        {
            // FIXME(ic3): M19, no API sets a key order yet
            Err::<(), _>(ic3_unsupported_error("comparing chunk refs under different key orders"))?;
        }
        let order = old_meta.or(new_meta).and_then(|m| m.key_order.clone());
        match (old_rec.zip(old_meta), new_rec.zip(new_meta)) {
            (Some((o, om)), Some((n, nm)))
                if o.id == n.id && in_tree(o) && in_tree(n) =>
            {
                let (lo, hi) = chunk_refs_range(&o.id);
                let mut diff = pin!(diff_trees::<ChunkPayload>(
                    am,
                    old_snap,
                    new_snap,
                    TreeSel::ChunkRefs,
                    lo,
                    Some(hi)
                ));
                while let Some(Changed { key, old, new }) = diff.try_next().await? {
                    match (logical(&key, old, o, om)?, logical(&key, new, n, nm)?) {
                        (None, None) => {}
                        (Some((c, p)), None) => yield (c, Some(p), None),
                        (None, Some((c, p))) => yield (c, None, Some(p)),
                        (Some((c, po)), Some((_, pn))) => {
                            if po != pn {
                                yield (c, Some(po), Some(pn));
                            }
                        }
                    }
                }
            }
            _ => {
                let chunks = |snap: &'a SnapshotV3, rec: Option<&'a NodeRecord>| match rec {
                    Some(rec) => read::existing_chunks(am, snap, rec.clone())
                        .map_ok(|(c, p)| (c.0, p))
                        .map_err(session_to_repository_error)
                        .left_stream(),
                    None => stream::empty().right_stream(),
                };
                let mut olds = pin!(chunks(old_snap, old_rec));
                let mut news = pin!(chunks(new_snap, new_rec));
                let (mut o, mut n) = (olds.try_next().await?, news.try_next().await?);
                loop {
                    match (o.take(), n.take()) {
                        (None, None) => break,
                        (Some((c, p)), None) => {
                            o = olds.try_next().await?;
                            yield (c, Some(p), None);
                        }
                        (None, Some((c, p))) => {
                            n = news.try_next().await?;
                            yield (c, None, Some(p));
                        }
                        (Some((co, po)), Some((cn, pn))) => {
                            let ko = key_order_coords(&co, order.as_deref());
                            let kn = key_order_coords(&cn, order.as_deref());
                            match ko.cmp(&kn) {
                                std::cmp::Ordering::Less => {
                                    n = Some((cn, pn));
                                    o = olds.try_next().await?;
                                    yield (co, Some(po), None);
                                }
                                std::cmp::Ordering::Greater => {
                                    o = Some((co, po));
                                    n = news.try_next().await?;
                                    yield (cn, None, Some(pn));
                                }
                                std::cmp::Ordering::Equal => {
                                    o = olds.try_next().await?;
                                    n = news.try_next().await?;
                                    if po != pn {
                                        yield (co, Some(po), Some(pn));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    .boxed()
}
