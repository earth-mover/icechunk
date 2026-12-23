//! Node records (N§5.1) and the per-array meta entry of a node leaf (N§5.3).

use std::cmp::Ordering;

use super::{
    V3Error, V3Result,
    fields::{Doc, reassemble},
    ids::{CommitStamp, STAMP_LEN},
    keys::path_from_node_key,
    varint::{get_uvarint, get_uvarint_usize, put_uvarint},
};
use crate::{
    NodeId, NodeType, Path,
    manifest::ChunkPayload,
    snapshot::{ArrayShape, DimensionName},
};

#[derive(Clone, Debug, PartialEq)]
pub struct NodeRecord {
    pub key: Vec<u8>,
    pub id: NodeId,
    pub doc: Doc,
    pub body: RecordBody,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RecordBody {
    Group,
    Array(ArrayMeta),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ArrayMeta {
    pub shape: ArrayShape,
    pub dimension_names: Option<Vec<DimensionName>>,
    /// `None` is C order. FIXME(ic3): no API sets it yet.
    pub key_order: Option<Vec<u8>>,
    /// A change marker: a commit that writes the array's refs, or a merge that
    /// changes them, gives it a new stamp, so the record changes whenever its
    /// in-tree refs do and a node-tree diff finds the array. Records of one array
    /// with equal stamps have equal refs; different stamps say nothing (merges
    /// compare refs logically).
    /// `None` until the first commit that writes refs.
    pub refs_stamp: Option<CommitStamp>,
    pub refs: RecordRefs,
}

/// Where an array's refs are. In-record refs are in key order.
#[derive(Clone, Debug, PartialEq)]
pub enum RecordRefs {
    InTree,
    /// One ref per chunk of the grid.
    Dense(Vec<ChunkPayload>),
    /// Coordinates strictly ascending in key order.
    Sparse(Vec<(Vec<u32>, ChunkPayload)>),
}

impl NodeRecord {
    pub fn path(&self) -> V3Result<Path> {
        path_from_node_key(&self.key)
    }

    pub fn zarr_json(&self) -> Vec<u8> {
        reassemble(&self.doc)
    }

    pub fn node_type(&self) -> NodeType {
        match self.body {
            RecordBody::Group => NodeType::Group,
            RecordBody::Array(_) => NodeType::Array,
        }
    }
}

pub(crate) const TYPE_GROUP: u8 = 0;
pub(crate) const TYPE_ARRAY: u8 = 1;

const IN_TREE: u8 = 0;
const DENSE: u8 = 1;
const SPARSE: u8 = 2;

/// Number of chunks in `shape`'s grid; `None` on overflow.
pub(crate) fn grid_len(shape: &ArrayShape) -> Option<u64> {
    shape.num_chunks().try_fold(1u64, |acc, n| acc.checked_mul(n.into()))
}

fn is_permutation(order: &[u8], ndim: usize) -> bool {
    let mut seen = vec![false; ndim];
    order.len() == ndim
        && order.iter().all(|&d| {
            seen.get_mut(d as usize).is_some_and(|s| !std::mem::replace(s, true))
        })
}

/// Compares coordinates in key order: dimension `order[0]` first.
fn key_order_cmp(a: &[u32], b: &[u32], order: Option<&[u8]>) -> Ordering {
    match order {
        None => a.cmp(b),
        Some(order) => order
            .iter()
            .map(|&d| a[d as usize].cmp(&b[d as usize]))
            .find(|o| o.is_ne())
            .unwrap_or(Ordering::Equal),
    }
}

/// Checks `meta`'s columns and refs so that [`put_array_meta`] cannot write an entry
/// [`get_array_meta`] rejects.
// FIXME(ic3): sparse coordinates are not checked against the grid.
pub(crate) fn check_array_meta(meta: &ArrayMeta) -> V3Result<()> {
    let ndim = meta.shape.len();
    if let Some(order) = &meta.key_order
        && !is_permutation(order, ndim)
    {
        return Err(V3Error::Invalid(format!(
            "key order {order:?} is not a permutation of {ndim} dimensions"
        )));
    }
    match &meta.refs {
        RecordRefs::InTree => {}
        RecordRefs::Dense(refs) => {
            let grid = grid_len(&meta.shape);
            if grid != Some(refs.len() as u64) {
                return Err(V3Error::Invalid(format!(
                    "{} dense refs for a grid of {grid:?} chunks",
                    refs.len()
                )));
            }
        }
        RecordRefs::Sparse(refs) => {
            if let Some((c, _)) = refs.iter().find(|(c, _)| c.len() != ndim) {
                return Err(V3Error::Invalid(format!(
                    "sparse ref coordinates {c:?} of a {ndim}-d array"
                )));
            }
            let order = meta.key_order.as_deref();
            if let Some(w) =
                refs.windows(2).find(|w| key_order_cmp(&w[0].0, &w[1].0, order).is_ge())
            {
                return Err(V3Error::Invalid(format!(
                    "sparse ref coordinates {:?} do not follow {:?} in key order",
                    w[1].0, w[0].0
                )));
            }
        }
    }
    Ok(())
}

fn put_flag(out: &mut Vec<u8>, present: bool) {
    out.push(u8::from(present));
}

/// Appends `meta`'s entry; `block` is the refs block of in-record refs, ignored for
/// in-tree refs. `meta` must have passed [`check_array_meta`].
pub(crate) fn put_array_meta(out: &mut Vec<u8>, meta: &ArrayMeta, block: u32) {
    put_uvarint(out, meta.shape.len() as u64);
    for d in meta.shape.iter() {
        put_uvarint(out, d.array_length());
        put_uvarint(out, d.num_chunks().into());
    }
    put_flag(out, meta.dimension_names.is_some());
    if let Some(names) = &meta.dimension_names {
        put_uvarint(out, names.len() as u64);
        for n in names {
            match n {
                DimensionName::NotSpecified => put_uvarint(out, 0),
                DimensionName::Name(s) => {
                    put_uvarint(out, s.len() as u64 + 1);
                    out.extend_from_slice(s.as_bytes());
                }
            }
        }
    }
    put_flag(out, meta.key_order.is_some());
    if let Some(order) = &meta.key_order {
        order.iter().for_each(|&d| put_uvarint(out, d.into()));
    }
    put_flag(out, meta.refs_stamp.is_some());
    if let Some(stamp) = &meta.refs_stamp {
        out.extend_from_slice(&stamp.0);
    }
    match &meta.refs {
        RecordRefs::InTree => out.push(IN_TREE),
        RecordRefs::Dense(_) => {
            out.push(DENSE);
            put_uvarint(out, block.into());
        }
        RecordRefs::Sparse(refs) => {
            out.push(SPARSE);
            put_uvarint(out, block.into());
            put_uvarint(out, refs.len() as u64);
            for (coords, _) in refs {
                coords.iter().for_each(|&c| put_uvarint(out, c.into()));
            }
        }
    }
}

/// Where a decoded meta entry's refs are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Placement {
    InTree,
    Dense { block: u32 },
    Sparse { block: u32, coords: Vec<Vec<u32>> },
}

/// A decoded meta entry: an [`ArrayMeta`] with its refs still in the packed refs.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MetaEntry {
    pub(crate) shape: ArrayShape,
    pub(crate) dimension_names: Option<Vec<DimensionName>>,
    pub(crate) key_order: Option<Vec<u8>>,
    pub(crate) refs_stamp: Option<CommitStamp>,
    pub(crate) placement: Placement,
}

fn malformed(m: impl std::fmt::Display) -> V3Error {
    V3Error::Malformed(format!("array meta: {m}"))
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn varint(&mut self) -> V3Result<u64> {
        get_uvarint(self.buf, &mut self.pos)
    }

    fn usize(&mut self) -> V3Result<usize> {
        get_uvarint_usize(self.buf, &mut self.pos)
    }

    fn u32(&mut self) -> V3Result<u32> {
        let v = self.varint()?;
        u32::try_from(v).map_err(|_| malformed(format!("{v} exceeds u32")))
    }

    fn bytes(&mut self, n: usize) -> V3Result<&'a [u8]> {
        if n > self.remaining() {
            return Err(malformed(format!("{n} bytes past the end")));
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }

    fn byte(&mut self) -> V3Result<u8> {
        Ok(self.bytes(1)?[0])
    }

    fn flag(&mut self) -> V3Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            b => Err(malformed(format!("presence byte {b}"))),
        }
    }
}

/// Decodes one whole meta entry.
// FIXME(ic3): sparse coordinates are not checked against the grid.
pub(crate) fn get_array_meta(buf: &[u8]) -> V3Result<MetaEntry> {
    let mut r = Reader { buf, pos: 0 };
    let ndim = r.usize()?;
    // Each dimension takes two bytes at least.
    if ndim.saturating_mul(2) > r.remaining() {
        return Err(malformed(format!("{ndim} dimensions in {} bytes", buf.len())));
    }
    let dims =
        (0..ndim).map(|_| Ok((r.varint()?, r.u32()?))).collect::<V3Result<Vec<_>>>()?;
    let shape = ArrayShape::new(dims).ok_or_else(|| malformed("shape"))?;

    let dimension_names = if r.flag()? {
        let n = r.usize()?;
        if n > r.remaining() {
            return Err(malformed(format!("{n} dimension names")));
        }
        let names = (0..n)
            .map(|_| match r.usize()? {
                0 => Ok(DimensionName::NotSpecified),
                len => {
                    let s = std::str::from_utf8(r.bytes(len - 1)?)
                        .map_err(|e| malformed(format!("dimension name: {e}")))?;
                    Ok(DimensionName::Name(s.to_string()))
                }
            })
            .collect::<V3Result<Vec<_>>>()?;
        Some(names)
    } else {
        None
    };

    let key_order = if r.flag()? {
        let order = (0..ndim)
            .map(|_| {
                let d = r.varint()?;
                u8::try_from(d).map_err(|_| malformed(format!("key order dimension {d}")))
            })
            .collect::<V3Result<Vec<u8>>>()?;
        if !is_permutation(&order, ndim) {
            return Err(malformed(format!(
                "key order {order:?} is not a permutation of {ndim} dimensions"
            )));
        }
        Some(order)
    } else {
        None
    };

    let refs_stamp = if r.flag()? {
        let b = r.bytes(STAMP_LEN)?;
        let mut stamp = [0u8; STAMP_LEN];
        stamp.copy_from_slice(b);
        Some(CommitStamp(stamp))
    } else {
        None
    };

    let placement = match r.byte()? {
        IN_TREE => Placement::InTree,
        DENSE => Placement::Dense { block: r.u32()? },
        SPARSE => {
            let block = r.u32()?;
            let n = r.usize()?;
            let mut coords: Vec<Vec<u32>> = Vec::with_capacity(n.min(r.remaining()));
            for _ in 0..n {
                let c = (0..ndim).map(|_| r.u32()).collect::<V3Result<Vec<u32>>>()?;
                if let Some(prev) = coords.last()
                    && key_order_cmp(prev, &c, key_order.as_deref()).is_ge()
                {
                    return Err(malformed(format!(
                        "sparse coordinates {c:?} do not follow {prev:?}"
                    )));
                }
                coords.push(c);
            }
            Placement::Sparse { block, coords }
        }
        p => return Err(malformed(format!("placement {p}"))),
    };
    if r.remaining() != 0 {
        return Err(malformed(format!("{} trailing bytes", r.remaining())));
    }
    Ok(MetaEntry { shape, dimension_names, key_order, refs_stamp, placement })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::NativeChunkRef;
    use crate::v3::ids::WriterId;

    fn native(seq: u64) -> ChunkPayload {
        ChunkPayload::Native(NativeChunkRef {
            writer: WriterId([3; 16]),
            seq,
            offset: 0,
            length: 10,
        })
    }

    fn meta(shape: &[(u64, u32)], refs: RecordRefs) -> ArrayMeta {
        ArrayMeta {
            shape: ArrayShape::new(shape.iter().copied()).unwrap(),
            dimension_names: Some(vec![
                DimensionName::Name("x".into()),
                DimensionName::NotSpecified,
            ]),
            key_order: Some(vec![1, 0]),
            refs_stamp: Some(CommitStamp::new(7, 9).unwrap()),
            refs,
        }
    }

    #[test]
    fn meta_entry_round_trip() {
        let sparse = RecordRefs::Sparse(vec![
            (vec![5, 0], native(1)),
            (vec![0, 1], native(2)),
            (vec![3, 1], native(3)),
        ]);
        let m = meta(&[(100, 10), (20, 2)], sparse);
        check_array_meta(&m).unwrap();
        let mut buf = Vec::new();
        put_array_meta(&mut buf, &m, 4);
        let e = get_array_meta(&buf).unwrap();
        assert_eq!(e.shape, m.shape);
        assert_eq!(e.dimension_names, m.dimension_names);
        assert_eq!(e.key_order, m.key_order);
        assert_eq!(e.refs_stamp, m.refs_stamp);
        assert_eq!(
            e.placement,
            Placement::Sparse {
                block: 4,
                coords: vec![vec![5, 0], vec![0, 1], vec![3, 1]]
            }
        );
        assert!(get_array_meta(&buf[..buf.len() - 1]).is_err());
        buf.push(0);
        assert!(get_array_meta(&buf).is_err());
    }

    #[test]
    fn check_rejects_bad_refs() {
        // C order would accept these; key order (1, 0) puts [0, 1] after [5, 0].
        let unordered =
            RecordRefs::Sparse(vec![(vec![0, 1], native(1)), (vec![5, 0], native(2))]);
        assert!(check_array_meta(&meta(&[(100, 10), (20, 2)], unordered)).is_err());
        let dense = RecordRefs::Dense(vec![native(1); 19]);
        assert!(check_array_meta(&meta(&[(100, 10), (20, 2)], dense)).is_err());
        let mut m = meta(&[(100, 10), (20, 2)], RecordRefs::InTree);
        m.key_order = Some(vec![0, 0]);
        assert!(check_array_meta(&m).is_err());
    }
}
