//! Packed refs (N§6.1) with the writer table (N§6.4) and the location dictionary
//! (N§6.5). Refs are stored column by column and split into blocks that decode
//! independently. `block_pos` holds one row per block, the start of each column,
//! and an end row:
//!
//! `ref ordinal, writers, seqs, locations, offsets, lengths` (byte positions),
//! `payload ordinal` (index into `payload_ends`).
//!
//! Refs of kind 3 point at Icechunk 2 chunks. Their 12-byte ids are in
//! `v2_chunk_ids`, and `v2_chunk_pos` holds, per block and with an end entry, the
//! number of ids before the block.

use std::collections::HashMap;

use bytes::Bytes;

use super::{
    V3Error, V3Result,
    ids::WriterId,
    varint::{get_uvarint, get_uvarint_usize, put_uvarint, unzigzag, zigzag},
};
use crate::{
    ChunkId,
    manifest::{
        Checksum, ChunkPayload, ChunkRef, NativeChunkRef, VirtualChunkLocation,
        VirtualChunkRef,
    },
};

pub const KIND_NATIVE: u8 = 0;
pub const KIND_VIRTUAL: u8 = 1;
pub const KIND_INLINE: u8 = 2;
/// An Icechunk 2 chunk, the object `chunks/<id>`. Only the upgrade writes it.
pub const KIND_V2_CHUNK: u8 = 3;

const V2_CHUNK_ID_LEN: usize = 12;

const COLS: usize = 7;
type Row = [usize; COLS];

/// A chunk object a ref points at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoredChunk<'a> {
    Native { writer: &'a WriterId, seq: u64 },
    V2(ChunkId),
}

/// One entry of the location dictionary: the location's string form (absolute URL
/// or `vcc://…`) and its checksum.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LocationEntry {
    pub url: String,
    pub checksum: Option<Checksum>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackedRefsSection {
    pub block_pos: Vec<u32>,
    /// Empty when every ref has `uniform_kind`.
    pub kinds: Vec<u8>,
    pub uniform_kind: u8,
    pub writers_col: Vec<u8>,
    pub seqs: Vec<u8>,
    pub locations_col: Vec<u8>,
    pub offsets: Vec<u8>,
    pub lengths: Vec<u8>,
    pub payload_ends: Vec<u32>,
    pub payloads: Vec<u8>,
    /// Per block, the number of chunk ids before it, plus an end entry. Empty when
    /// no ref has kind 3.
    pub v2_chunk_pos: Vec<u32>,
    /// 12 bytes per ref of kind 3.
    pub v2_chunk_ids: Vec<u8>,
    pub writer_table: Vec<WriterId>,
    pub location_table: Vec<LocationEntry>,
}

fn checksum_len(c: Option<&Checksum>) -> usize {
    match c {
        None => 0,
        Some(Checksum::LastModified(_)) => 4,
        Some(Checksum::ETag(e)) => e.0.len(),
    }
}

impl PackedRefsSection {
    /// Bytes of the section's contents, writer table and location dictionary.
    pub fn encoded_len(&self) -> usize {
        4 * self.block_pos.len()
            + self.kinds.len()
            + 1
            + self.writers_col.len()
            + self.seqs.len()
            + self.locations_col.len()
            + self.offsets.len()
            + self.lengths.len()
            + 4 * self.payload_ends.len()
            + self.payloads.len()
            + 4 * self.v2_chunk_pos.len()
            + self.v2_chunk_ids.len()
            + 16 * self.writer_table.len()
            + self
                .location_table
                .iter()
                .map(|l| l.url.len() + checksum_len(l.checksum.as_ref()))
                .sum::<usize>()
    }

    pub fn slices(&self) -> PackedRefsSlices<'_> {
        PackedRefsSlices {
            block_pos: &self.block_pos,
            kinds: &self.kinds,
            uniform_kind: self.uniform_kind,
            writers_col: &self.writers_col,
            seqs: &self.seqs,
            locations_col: &self.locations_col,
            offsets: &self.offsets,
            lengths: &self.lengths,
            payload_ends: &self.payload_ends,
            payloads: &self.payloads,
            v2_chunk_pos: &self.v2_chunk_pos,
            v2_chunk_ids: &self.v2_chunk_ids,
            writer_table: &self.writer_table,
            location_table: &self.location_table,
        }
    }

    pub fn view(&self) -> V3Result<PackedRefsView<'_>> {
        PackedRefsView::new(self.slices())
    }
}

#[derive(Clone, Debug, Default)]
pub struct PackedRefsWriter {
    s: PackedRefsSection,
    writer_ids: HashMap<WriterId, u32>,
    /// By URL: each checksum seen with it and its dictionary index.
    location_ids: HashMap<String, Vec<(Option<Checksum>, u32)>>,
}

impl PackedRefsWriter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn blocks(&self) -> usize {
        self.s.block_pos.len() / COLS
    }

    fn positions(&self) -> [usize; COLS] {
        let s = &self.s;
        [
            s.kinds.len(),
            s.writers_col.len(),
            s.seqs.len(),
            s.locations_col.len(),
            s.offsets.len(),
            s.lengths.len(),
            s.payload_ends.len(),
        ]
    }

    /// The current positions; `push_block` keeps them below 4 GiB.
    fn row(&self) -> [u32; COLS] {
        self.positions().map(|p| p as u32)
    }

    fn writer_index(&mut self, w: &WriterId) -> u32 {
        let next = self.s.writer_table.len() as u32;
        *self.writer_ids.entry(*w).or_insert_with(|| {
            self.s.writer_table.push(*w);
            next
        })
    }

    fn location_index(&mut self, url: &str, checksum: Option<&Checksum>) -> u32 {
        if let Some(seen) = self.location_ids.get(url)
            && let Some((_, i)) = seen.iter().find(|(c, _)| c.as_ref() == checksum)
        {
            return *i;
        }
        let i = self.s.location_table.len() as u32;
        self.s
            .location_table
            .push(LocationEntry { url: url.to_string(), checksum: checksum.cloned() });
        self.location_ids
            .entry(url.to_string())
            .or_default()
            .push((checksum.cloned(), i));
        i
    }

    /// Appends one block and returns its index.
    pub fn push_block(&mut self, refs: &[&ChunkPayload]) -> V3Result<u32> {
        let block = self.blocks() as u32;
        let row = self.row();
        self.s.block_pos.extend(row);
        // at most one id per ref, and the ref count is kept below 4 GiB
        self.s.v2_chunk_pos.push((self.s.v2_chunk_ids.len() / V2_CHUNK_ID_LEN) as u32);
        let (mut prev_seq, mut prev_end) = (0u64, 0u64);
        for r in refs {
            match r {
                ChunkPayload::Native(NativeChunkRef { writer, seq, offset, length }) => {
                    self.s.kinds.push(KIND_NATIVE);
                    let w = self.writer_index(writer);
                    put_uvarint(&mut self.s.writers_col, w.into());
                    put_uvarint(
                        &mut self.s.seqs,
                        zigzag(seq.wrapping_sub(prev_seq) as i64),
                    );
                    put_uvarint(&mut self.s.offsets, *offset);
                    put_uvarint(&mut self.s.lengths, *length);
                    prev_seq = *seq;
                }
                ChunkPayload::Virtual(VirtualChunkRef {
                    location,
                    offset,
                    length,
                    checksum,
                }) => {
                    self.s.kinds.push(KIND_VIRTUAL);
                    let l = self.location_index(location.url(), checksum.as_ref());
                    put_uvarint(&mut self.s.locations_col, l.into());
                    put_uvarint(
                        &mut self.s.offsets,
                        zigzag(offset.wrapping_sub(prev_end) as i64),
                    );
                    put_uvarint(&mut self.s.lengths, *length);
                    prev_end = offset.wrapping_add(*length);
                }
                ChunkPayload::Inline(bytes) => {
                    self.s.kinds.push(KIND_INLINE);
                    self.s.payloads.extend_from_slice(bytes);
                    self.s.payload_ends.push(self.s.payloads.len() as u32);
                }
                ChunkPayload::Ref(ChunkRef { id, offset, length }) => {
                    self.s.kinds.push(KIND_V2_CHUNK);
                    self.s.v2_chunk_ids.extend_from_slice(&id.0);
                    put_uvarint(&mut self.s.offsets, *offset);
                    put_uvarint(&mut self.s.lengths, *length);
                }
            }
        }
        let max = u32::MAX as usize;
        if self.positions().iter().any(|&p| p > max) || self.s.payloads.len() > max {
            return Err(V3Error::Invalid("packed refs exceed 4 GiB".into()));
        }
        Ok(block)
    }

    pub fn finish(mut self) -> PackedRefsSection {
        let end = self.row();
        self.s.block_pos.extend(end);
        if self.s.v2_chunk_ids.is_empty() {
            self.s.v2_chunk_pos.clear();
        } else {
            self.s
                .v2_chunk_pos
                .push((self.s.v2_chunk_ids.len() / V2_CHUNK_ID_LEN) as u32);
        }
        if let Some(&first) = self.s.kinds.first()
            && self.s.kinds.iter().all(|&k| k == first)
        {
            self.s.uniform_kind = first;
            self.s.kinds.clear();
        }
        self.s
    }
}

/// The encoded size of a section holding only `refs`, as one block.
pub fn packed_block_size(refs: &[&ChunkPayload]) -> V3Result<usize> {
    let mut w = PackedRefsWriter::new();
    w.push_block(refs)?;
    Ok(w.finish().encoded_len())
}

/// The borrowed parts of a [`PackedRefsSection`], as a page stores them.
#[derive(Clone, Copy, Debug)]
pub struct PackedRefsSlices<'a> {
    pub block_pos: &'a [u32],
    pub kinds: &'a [u8],
    pub uniform_kind: u8,
    pub writers_col: &'a [u8],
    pub seqs: &'a [u8],
    pub locations_col: &'a [u8],
    pub offsets: &'a [u8],
    pub lengths: &'a [u8],
    pub payload_ends: &'a [u32],
    pub payloads: &'a [u8],
    pub v2_chunk_pos: &'a [u32],
    pub v2_chunk_ids: &'a [u8],
    pub writer_table: &'a [WriterId],
    pub location_table: &'a [LocationEntry],
}

/// A packed refs section whose first and end rows match its columns. Block rows and
/// column values are checked as each block is decoded.
#[derive(Clone, Copy, Debug)]
pub struct PackedRefsView<'a> {
    s: PackedRefsSlices<'a>,
    blocks: usize,
}

fn malformed(m: impl std::fmt::Display) -> V3Error {
    V3Error::Malformed(format!("packed refs: {m}"))
}

impl<'a> PackedRefsView<'a> {
    pub fn new(s: PackedRefsSlices<'a>) -> V3Result<Self> {
        let n = s.block_pos.len();
        if n == 0 || !n.is_multiple_of(COLS) {
            return Err(malformed(format!("{n} block positions")));
        }
        let v = PackedRefsView { s, blocks: n / COLS - 1 };
        let refs = v.row(v.blocks)[0];
        let expected: Row = [
            refs,
            s.writers_col.len(),
            s.seqs.len(),
            s.locations_col.len(),
            s.offsets.len(),
            s.lengths.len(),
            s.payload_ends.len(),
        ];
        if v.row(0) != [0; COLS] || v.row(v.blocks) != expected {
            return Err(malformed(format!(
                "rows {:?} .. {:?} for columns {expected:?}",
                v.row(0),
                v.row(v.blocks)
            )));
        }
        if !s.kinds.is_empty() && s.kinds.len() != refs {
            return Err(malformed(format!("{} kinds for {refs} refs", s.kinds.len())));
        }
        let last = s.payload_ends.last().map_or(0, |&e| e as usize);
        if !s.payload_ends.is_sorted() || last != s.payloads.len() {
            return Err(malformed(format!(
                "payloads end at {last} of {}",
                s.payloads.len()
            )));
        }
        let ids = s.v2_chunk_ids.len();
        let positions_fit = match s.v2_chunk_pos {
            [] => ids == 0,
            pos => {
                pos.len() == v.blocks + 1
                    && pos[0] == 0
                    && pos.is_sorted()
                    && ids > 0
                    && u64::from(pos[v.blocks]) * V2_CHUNK_ID_LEN as u64 == ids as u64
            }
        };
        if !positions_fit {
            return Err(malformed(format!(
                "{} chunk id positions and {ids} bytes of chunk ids in {} blocks",
                s.v2_chunk_pos.len(),
                v.blocks
            )));
        }
        Ok(v)
    }

    /// A view of `s` without the checks of [`Self::new`]; `s` must have passed them.
    pub(crate) fn new_unchecked(s: PackedRefsSlices<'a>) -> Self {
        PackedRefsView { s, blocks: (s.block_pos.len() / COLS).saturating_sub(1) }
    }

    pub fn blocks(&self) -> usize {
        self.blocks
    }

    /// Row `b`; `b <= blocks`.
    fn row(&self, b: usize) -> Row {
        std::array::from_fn(|j| self.s.block_pos[COLS * b + j] as usize)
    }

    /// The ordinals of block `b`'s chunk ids.
    fn v2_ids(&self, b: usize) -> V3Result<(usize, usize)> {
        let pos = self.s.v2_chunk_pos;
        if pos.is_empty() {
            return Ok((0, 0));
        }
        let ids = self.s.v2_chunk_ids.len() / V2_CHUNK_ID_LEN;
        match (pos.get(b), pos.get(b + 1)) {
            (Some(&from), Some(&to)) if from <= to && to as usize <= ids => {
                Ok((from as usize, to as usize))
            }
            _ => Err(malformed(format!("block {b}: chunk id positions"))),
        }
    }

    /// Chunk id `p`, inside the range [`Self::v2_ids`] returned.
    fn v2_id(&self, p: usize) -> ChunkId {
        let mut id = [0u8; V2_CHUNK_ID_LEN];
        id.copy_from_slice(
            &self.s.v2_chunk_ids[V2_CHUNK_ID_LEN * p..][..V2_CHUNK_ID_LEN],
        );
        ChunkId::new(id)
    }

    fn rows(&self, b: u32) -> V3Result<(Row, Row)> {
        let b = b as usize;
        if b >= self.blocks {
            return Err(V3Error::Invalid(format!("block {b} of {}", self.blocks)));
        }
        let (start, end, last) = (self.row(b), self.row(b + 1), self.row(self.blocks));
        if (0..COLS).any(|j| start[j] > end[j] || end[j] > last[j]) {
            return Err(malformed(format!("block {b}: rows {start:?} .. {end:?}")));
        }
        // Every native, virtual or Icechunk 2 ref takes at least one byte of
        // `lengths`, every inline ref one payload entry.
        let (refs, bound) =
            (end[0] - start[0], (end[5] - start[5]) + (end[6] - start[6]));
        if refs > bound {
            return Err(malformed(format!("block {b}: {refs} refs in {bound} values")));
        }
        Ok((start, end))
    }

    pub fn block_len(&self, b: u32) -> V3Result<usize> {
        let (start, end) = self.rows(b)?;
        Ok(end[0] - start[0])
    }

    pub fn block(&self, b: u32) -> V3Result<Vec<ChunkPayload>> {
        let (start, end) = self.rows(b)?;
        let (mut id_pos, id_end) = self.v2_ids(b as usize)?;
        let s = &self.s;
        let cols = [s.writers_col, s.seqs, s.locations_col, s.offsets, s.lengths]
            .map(|c| c as &[u8]);
        // Each column read is bounded by the block's end row.
        let col = |j: usize| &cols[j - 1][..end[j]];
        let mut pos = start;
        let (mut prev_seq, mut prev_end) = (0u64, 0u64);
        let mut out = Vec::with_capacity(end[0] - start[0]);
        for r in start[0]..end[0] {
            let kind = if s.kinds.is_empty() { s.uniform_kind } else { s.kinds[r] };
            let payload = match kind {
                KIND_NATIVE => {
                    let w = get_uvarint_usize(col(1), &mut pos[1])?;
                    let writer = *s.writer_table.get(w).ok_or_else(|| {
                        malformed(format!("writer {w} of {}", s.writer_table.len()))
                    })?;
                    let seq = prev_seq
                        .wrapping_add(unzigzag(get_uvarint(col(2), &mut pos[2])?) as u64);
                    let offset = get_uvarint(col(4), &mut pos[4])?;
                    let length = get_uvarint(col(5), &mut pos[5])?;
                    prev_seq = seq;
                    ChunkPayload::Native(NativeChunkRef { writer, seq, offset, length })
                }
                KIND_VIRTUAL => {
                    let l = get_uvarint_usize(col(3), &mut pos[3])?;
                    let loc = s.location_table.get(l).ok_or_else(|| {
                        malformed(format!("location {l} of {}", s.location_table.len()))
                    })?;
                    let delta = unzigzag(get_uvarint(col(4), &mut pos[4])?);
                    let offset = prev_end.wrapping_add(delta as u64);
                    let length = get_uvarint(col(5), &mut pos[5])?;
                    prev_end = offset.wrapping_add(length);
                    ChunkPayload::Virtual(VirtualChunkRef {
                        location: VirtualChunkLocation::from_trusted(loc.url.clone()),
                        offset,
                        length,
                        checksum: loc.checksum.clone(),
                    })
                }
                KIND_INLINE => {
                    let p = pos[6];
                    if p >= end[6] {
                        return Err(malformed(format!("block {b}: payloads short")));
                    }
                    let from = if p == 0 { 0 } else { s.payload_ends[p - 1] as usize };
                    let bytes = &s.payloads[from..s.payload_ends[p] as usize];
                    pos[6] += 1;
                    ChunkPayload::Inline(Bytes::copy_from_slice(bytes))
                }
                KIND_V2_CHUNK => {
                    if id_pos >= id_end {
                        return Err(malformed(format!("block {b}: chunk ids short")));
                    }
                    let id = self.v2_id(id_pos);
                    id_pos += 1;
                    let offset = get_uvarint(col(4), &mut pos[4])?;
                    let length = get_uvarint(col(5), &mut pos[5])?;
                    ChunkPayload::Ref(ChunkRef { id, offset, length })
                }
                k => return Err(malformed(format!("ref {r}: unknown kind {k}"))),
            };
            out.push(payload);
        }
        if pos[1..] != end[1..] || id_pos != id_end {
            return Err(malformed(format!("block {b}: trailing column values")));
        }
        Ok(out)
    }

    /// Calls `f` with every chunk object the refs point at, block by block and in
    /// order: native chunks and Icechunk 2 chunks. Builds no payload: virtual and
    /// inline refs are skipped over in their columns, with the same checks as
    /// [`Self::block`].
    pub fn for_each_stored(&self, mut f: impl FnMut(StoredChunk<'_>)) -> V3Result<()> {
        let s = &self.s;
        let cols = [s.writers_col, s.seqs, s.locations_col, s.offsets, s.lengths];
        for b in 0..self.blocks as u32 {
            let (start, end) = self.rows(b)?;
            let (mut id_pos, id_end) = self.v2_ids(b as usize)?;
            // Each column read is bounded by the block's end row.
            let col = |j: usize| &cols[j - 1][..end[j]];
            let mut pos = start;
            let mut prev_seq = 0u64;
            for r in start[0]..end[0] {
                let kind = if s.kinds.is_empty() { s.uniform_kind } else { s.kinds[r] };
                match kind {
                    KIND_NATIVE => {
                        let w = get_uvarint_usize(col(1), &mut pos[1])?;
                        let writer = s.writer_table.get(w).ok_or_else(|| {
                            malformed(format!("writer {w} of {}", s.writer_table.len()))
                        })?;
                        let delta = unzigzag(get_uvarint(col(2), &mut pos[2])?);
                        let seq = prev_seq.wrapping_add(delta as u64);
                        get_uvarint(col(4), &mut pos[4])?;
                        get_uvarint(col(5), &mut pos[5])?;
                        prev_seq = seq;
                        f(StoredChunk::Native { writer, seq });
                    }
                    KIND_VIRTUAL => {
                        let l = get_uvarint_usize(col(3), &mut pos[3])?;
                        if l >= s.location_table.len() {
                            return Err(malformed(format!(
                                "location {l} of {}",
                                s.location_table.len()
                            )));
                        }
                        get_uvarint(col(4), &mut pos[4])?;
                        get_uvarint(col(5), &mut pos[5])?;
                    }
                    KIND_INLINE => {
                        let p = pos[6];
                        if p >= end[6] {
                            return Err(malformed(format!("block {b}: payloads short")));
                        }
                        let from =
                            if p == 0 { 0 } else { s.payload_ends[p - 1] as usize };
                        let to = s.payload_ends[p] as usize;
                        if from > to || to > s.payloads.len() {
                            return Err(malformed(format!(
                                "payload {p} at {from}..{to} of {}",
                                s.payloads.len()
                            )));
                        }
                        pos[6] += 1;
                    }
                    KIND_V2_CHUNK => {
                        if id_pos >= id_end {
                            return Err(malformed(format!("block {b}: chunk ids short")));
                        }
                        let id = self.v2_id(id_pos);
                        id_pos += 1;
                        get_uvarint(col(4), &mut pos[4])?;
                        get_uvarint(col(5), &mut pos[5])?;
                        f(StoredChunk::V2(id));
                    }
                    k => return Err(malformed(format!("ref {r}: unknown kind {k}"))),
                }
            }
            if pos[1..] != end[1..] || id_pos != id_end {
                return Err(malformed(format!("block {b}: trailing column values")));
            }
        }
        Ok(())
    }

    /// [`Self::for_each_stored`] for the native refs alone: their writer and
    /// sequence number.
    pub fn for_each_native(&self, mut f: impl FnMut(&WriterId, u64)) -> V3Result<()> {
        self.for_each_stored(|chunk| {
            if let StoredChunk::Native { writer, seq } = chunk {
                f(writer, seq);
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::manifest::SecondsSinceEpoch;
    use icechunk_types::ETag;

    fn native(writer: WriterId, seq: u64, offset: u64, length: u64) -> ChunkPayload {
        ChunkPayload::Native(NativeChunkRef { writer, seq, offset, length })
    }

    fn virt(
        url: &str,
        offset: u64,
        length: u64,
        checksum: Option<Checksum>,
    ) -> ChunkPayload {
        ChunkPayload::Virtual(VirtualChunkRef {
            location: VirtualChunkLocation::from_url(url).unwrap(),
            offset,
            length,
            checksum,
        })
    }

    fn v2(id: u8, offset: u64, length: u64) -> ChunkPayload {
        ChunkPayload::Ref(ChunkRef { id: ChunkId::new([id; 12]), offset, length })
    }

    #[derive(Debug, PartialEq)]
    enum Stored {
        Native(WriterId, u64),
        V2(ChunkId),
    }

    fn stored(blocks: &[Vec<ChunkPayload>]) -> Vec<Stored> {
        blocks
            .iter()
            .flatten()
            .filter_map(|p| match p {
                ChunkPayload::Native(r) => Some(Stored::Native(r.writer, r.seq)),
                ChunkPayload::Ref(r) => Some(Stored::V2(r.id.clone())),
                _ => None,
            })
            .collect()
    }

    fn varints(col: &[u8]) -> Vec<u64> {
        let mut pos = 0;
        let mut out = Vec::new();
        while pos < col.len() {
            out.push(get_uvarint(col, &mut pos).unwrap());
        }
        out
    }

    fn pack(blocks: &[Vec<ChunkPayload>]) -> PackedRefsSection {
        let mut w = PackedRefsWriter::new();
        for (i, b) in blocks.iter().enumerate() {
            let refs: Vec<&ChunkPayload> = b.iter().collect();
            assert_eq!(w.push_block(&refs).unwrap() as usize, i);
        }
        w.finish()
    }

    fn natives(blocks: &[Vec<ChunkPayload>]) -> Vec<(WriterId, u64)> {
        blocks
            .iter()
            .flatten()
            .filter_map(|p| match p {
                ChunkPayload::Native(r) => Some((r.writer, r.seq)),
                _ => None,
            })
            .collect()
    }

    fn check_round_trip(blocks: &[Vec<ChunkPayload>]) -> PackedRefsSection {
        let s = pack(blocks);
        let v = s.view().unwrap();
        assert_eq!(v.blocks(), blocks.len());
        for (i, b) in blocks.iter().enumerate() {
            assert_eq!(&v.block(i as u32).unwrap(), b);
            assert_eq!(v.block_len(i as u32).unwrap(), b.len());
        }
        let mut seen = Vec::new();
        v.for_each_native(|writer, seq| seen.push((*writer, seq))).unwrap();
        assert_eq!(seen, natives(blocks));
        let mut seen = Vec::new();
        v.for_each_stored(|chunk| {
            seen.push(match chunk {
                StoredChunk::Native { writer, seq } => Stored::Native(*writer, seq),
                StoredChunk::V2(id) => Stored::V2(id),
            });
        })
        .unwrap();
        assert_eq!(seen, stored(blocks));
        // both columns are there only when a ref has kind 3
        let has_v2 = blocks.iter().flatten().any(|p| matches!(p, ChunkPayload::Ref(_)));
        assert_eq!(s.v2_chunk_pos.is_empty(), !has_v2);
        assert_eq!(s.v2_chunk_ids.is_empty(), !has_v2);
        assert!(v.block(blocks.len() as u32).is_err());
        s
    }

    #[test]
    fn design_example() {
        let (w0, w1) = (WriterId([7; 16]), WriterId([9; 16]));
        let url = "s3://bucket/granule.tif";
        let example = vec![
            virt(url, 1_048_576, 220_113, None),
            virt(url, 1_268_689, 219_870, None),
            native(w1, 18204, 0, 812_331),
        ];
        // A block before it puts its writer at index 1 of the writer table.
        let s = check_round_trip(&[vec![native(w0, 3, 0, 1)], example]);
        let v = s.view().unwrap();
        let (start, end) = v.rows(1).unwrap();
        let col = |c: &[u8], j: usize| varints(&c[start[j]..end[j]]);
        assert_eq!(s.kinds[start[0]..end[0]], [KIND_VIRTUAL, KIND_VIRTUAL, KIND_NATIVE]);
        assert_eq!(col(&s.writers_col, 1), [1]);
        assert_eq!(col(&s.seqs, 2), [zigzag(18204)]);
        assert_eq!(col(&s.locations_col, 3), [0, 0]);
        assert_eq!(col(&s.offsets, 4), [zigzag(1_048_576), 0, 0]);
        assert_eq!(col(&s.lengths, 5), [220_113, 219_870, 812_331]);
        assert_eq!(s.writer_table, [w0, w1]);
        assert_eq!(s.location_table, [LocationEntry { url: url.into(), checksum: None }]);
    }

    #[test]
    fn one_writer_consecutive_seqs() {
        let w = WriterId::random();
        let refs: Vec<ChunkPayload> =
            (0..100).map(|i| native(w, 1000 + i, 0, 50_000 + i)).collect();
        let s = check_round_trip(&[refs]);
        assert_eq!(s.writer_table.len(), 1);
        assert!(s.kinds.is_empty());
        assert_eq!(s.uniform_kind, KIND_NATIVE);
        assert_eq!(varints(&s.seqs)[1..], [2; 99]);
        assert_eq!(s.writers_col, [0; 100]);
    }

    #[test]
    fn inline_and_mixed_blocks() {
        let w = WriterId::random();
        let etag = Some(Checksum::ETag(ETag("\"abc\"".into())));
        let modified = Some(Checksum::LastModified(SecondsSinceEpoch(1_700_000_000)));
        let blocks = vec![
            vec![
                ChunkPayload::Inline(Bytes::from_static(b"hello")),
                ChunkPayload::Inline(Bytes::new()),
            ],
            vec![],
            vec![
                native(w, 5, 10, 20),
                virt("vcc://data/a.nc", 100, 10, etag.clone()),
                ChunkPayload::Inline(Bytes::from_static(b"\x00\x01")),
                virt("vcc://data/a.nc", 90, 10, modified.clone()),
                native(w, 2, 0, 1),
            ],
            vec![native(w, 5, 10, 20), virt("vcc://data/a.nc", 100, 10, etag)],
        ];
        let s = check_round_trip(&blocks);
        // Each block's deltas start from zero.
        let v = s.view().unwrap();
        let (start, end) = v.rows(3).unwrap();
        assert_eq!(varints(&s.seqs[start[2]..end[2]]), [zigzag(5)]);
        assert_eq!(varints(&s.offsets[start[4]..end[4]]), [10, zigzag(100)]);
        // One dictionary entry per (location, checksum).
        assert_eq!(s.location_table.len(), 2);
        assert_eq!(s.writer_table.len(), 1);
        assert_eq!(s.payload_ends, [5, 5, 7]);
        assert_eq!(s.kinds.len(), 9);

        let empty = check_round_trip(&[]);
        assert_eq!(empty.block_pos, [0; COLS]);
    }

    #[test]
    fn rejects_malformed_sections() {
        let w0 = WriterId::random();
        let s = pack(&[vec![
            native(w0, 1, 2, 3),
            ChunkPayload::Inline(Bytes::from_static(b"x")),
        ]]);
        let mut bad = s.clone();
        bad.kinds[0] = 7;
        assert!(bad.view().unwrap().block(0).is_err());
        assert!(bad.view().unwrap().for_each_native(|_, _| {}).is_err());
        let mut bad = s.clone();
        bad.writer_table.clear();
        assert!(bad.view().unwrap().block(0).is_err());
        assert!(bad.view().unwrap().for_each_native(|_, _| {}).is_err());
        // An inline payload that ends past `payloads`; `view` refuses it.
        let mut bad = s.clone();
        bad.payload_ends[0] = 5;
        assert!(bad.view().is_err());
        let v = PackedRefsView::new_unchecked(bad.slices());
        assert!(matches!(v.for_each_native(|_, _| {}), Err(V3Error::Malformed(_))));
        let mut bad = pack(&[vec![virt("s3://b/x.nc", 0, 1, None), native(w0, 1, 2, 3)]]);
        bad.location_table.clear();
        assert!(bad.view().unwrap().block(0).is_err());
        assert!(matches!(
            bad.view().unwrap().for_each_native(|_, _| {}),
            Err(V3Error::Malformed(_))
        ));
        let mut bad = s.clone();
        bad.lengths.push(0);
        assert!(bad.view().is_err());
        let mut bad = s.clone();
        bad.kinds.pop();
        assert!(bad.view().is_err());
        let mut bad = s.clone();
        bad.block_pos.pop();
        assert!(bad.view().is_err());

        // A uniform-kind section whose end row claims u32::MAX refs.
        let mut bad = pack(&[vec![native(w0, 1, 2, 3)]]);
        bad.block_pos[COLS] = u32::MAX;
        let v = bad.view().unwrap();
        assert!(matches!(v.block(0), Err(V3Error::Malformed(_))));
        assert!(matches!(v.block_len(0), Err(V3Error::Malformed(_))));
        assert!(matches!(v.for_each_native(|_, _| {}), Err(V3Error::Malformed(_))));
    }

    #[test]
    fn v2_chunk_refs_round_trip() {
        let w = WriterId([7; 16]);
        let blocks = vec![
            vec![native(w, 5, 10, 20), v2(1, 0, 100), virt("s3://b/x.nc", 7, 3, None)],
            vec![ChunkPayload::Inline(Bytes::from_static(b"in"))],
            vec![],
            vec![
                v2(2, 1 << 40, 1),
                v2(1, 100, 50),
                ChunkPayload::Inline(Bytes::new()),
                native(w, 6, 0, 1),
            ],
        ];
        let s = check_round_trip(&blocks);
        assert_eq!(s.kinds.len(), 8);
        assert_eq!(s.v2_chunk_pos, [0, 1, 1, 1, 3]);
        assert_eq!(s.v2_chunk_ids, [[1u8; 12], [2; 12], [1; 12]].concat());
        // the offset and the length of a ref of kind 3 are plain varints, and it
        // doesn't move the previous end the virtual refs count from
        let v = s.view().unwrap();
        let (start, end) = v.rows(0).unwrap();
        assert_eq!(varints(&s.offsets[start[4]..end[4]]), [10, 0, zigzag(7)]);
        assert_eq!(varints(&s.lengths[start[5]..end[5]]), [20, 100, 3]);
        let (start, end) = v.rows(3).unwrap();
        assert_eq!(varints(&s.offsets[start[4]..end[4]]), [1 << 40, 100, 0]);
        assert_eq!(varints(&s.lengths[start[5]..end[5]]), [1, 50, 1]);
    }

    #[test]
    fn a_section_of_v2_chunks_has_a_uniform_kind() {
        let refs: Vec<ChunkPayload> =
            (0..40u8).map(|i| v2(i, u64::from(i) * 10, 10)).collect();
        let s = check_round_trip(&[
            refs[..16].to_vec(),
            refs[16..32].to_vec(),
            refs[32..].to_vec(),
        ]);
        assert!(s.kinds.is_empty());
        assert_eq!(s.uniform_kind, KIND_V2_CHUNK);
        assert_eq!(s.v2_chunk_pos, [0, 16, 32, 40]);
        assert_eq!(s.v2_chunk_ids.len(), 40 * 12);
        assert!(s.writers_col.is_empty() && s.seqs.is_empty());
        assert!(s.locations_col.is_empty() && s.payload_ends.is_empty());
        assert_eq!(
            s.encoded_len(),
            4 * s.block_pos.len()
                + 1
                + s.offsets.len()
                + s.lengths.len()
                + 4 * 4
                + 40 * 12
        );
        // two rows of 7 u32, the uniform kind, one byte of offset, one of length,
        // two positions, one id
        assert_eq!(packed_block_size(&[&refs[3]]).unwrap(), 56 + 1 + 1 + 1 + 8 + 12);
    }

    #[test]
    fn malformed_v2_chunk_columns_are_refused() {
        let w = WriterId([7; 16]);
        let s = pack(&[vec![v2(1, 0, 1), native(w, 1, 2, 3)], vec![v2(2, 0, 1)]]);
        assert_eq!(s.v2_chunk_pos, [0, 1, 2]);
        let refused = |edit: fn(&mut PackedRefsSection)| {
            let mut bad = s.clone();
            edit(&mut bad);
            matches!(bad.view(), Err(V3Error::Malformed(_)))
        };
        // ids that are not 12 bytes per position
        assert!(refused(|s| s.v2_chunk_ids.push(0)));
        assert!(refused(|s| {
            s.v2_chunk_ids.pop();
        }));
        assert!(refused(|s| s.v2_chunk_ids.truncate(12)));
        // positions that don't match the blocks or the ids
        assert!(refused(|s| {
            s.v2_chunk_pos.pop();
        }));
        assert!(refused(|s| s.v2_chunk_pos.push(2)));
        assert!(refused(|s| s.v2_chunk_pos[0] = 1));
        assert!(refused(|s| s.v2_chunk_pos = vec![0, 3, 2]));
        // one column without the other
        assert!(refused(|s| s.v2_chunk_pos.clear()));
        assert!(refused(|s| s.v2_chunk_ids.clear()));
        assert!(refused(|s| {
            s.v2_chunk_pos = vec![0, 0, 0];
            s.v2_chunk_ids.clear();
        }));

        // a block with fewer ids than refs of kind 3, then one with more
        let mut bad = s.clone();
        bad.v2_chunk_pos = vec![0, 0, 2];
        let v = bad.view().unwrap();
        assert!(matches!(v.block(0), Err(V3Error::Malformed(_))));
        assert!(matches!(v.block(1), Err(V3Error::Malformed(_))));
        assert!(matches!(v.for_each_stored(|_| {}), Err(V3Error::Malformed(_))));
        assert!(matches!(v.for_each_native(|_, _| {}), Err(V3Error::Malformed(_))));
        let mut bad = s.clone();
        bad.v2_chunk_pos = vec![0, 2, 2];
        let v = bad.view().unwrap();
        assert!(matches!(v.block(0), Err(V3Error::Malformed(_))));
        assert!(matches!(v.block(1), Err(V3Error::Malformed(_))));

        // kind 4 doesn't exist
        let mut bad = s.clone();
        bad.kinds[0] = 4;
        let v = bad.view().unwrap();
        assert!(matches!(v.block(0), Err(V3Error::Malformed(_))));
        assert!(matches!(v.for_each_stored(|_| {}), Err(V3Error::Malformed(_))));
        let mut bad = pack(&[vec![v2(1, 0, 1)]]);
        bad.uniform_kind = 4;
        assert!(matches!(bad.view().unwrap().block(0), Err(V3Error::Malformed(_))));
    }

    fn payload() -> impl Strategy<Value = ChunkPayload> {
        let value = prop_oneof![0u64..300, 0u64..1 << 24, any::<u64>()];
        let writer = prop_oneof![Just(WriterId([1; 16])), Just(WriterId([2; 16]))];
        let url = prop_oneof![Just("s3://b/x.nc"), Just("vcc://c/y.nc")];
        let checksum = prop_oneof![
            Just(None),
            (0u32..3).prop_map(|t| Some(Checksum::LastModified(SecondsSinceEpoch(t)))),
        ];
        prop_oneof![
            (writer, value.clone(), value.clone(), value.clone())
                .prop_map(|(w, s, o, l)| native(w, s, o, l)),
            (url, value.clone(), value.clone(), checksum)
                .prop_map(|(u, o, l, c)| virt(u, o, l, c)),
            proptest::collection::vec(any::<u8>(), 0..8)
                .prop_map(|b| ChunkPayload::Inline(b.into())),
            (0u8..3, value.clone(), value).prop_map(|(id, o, l)| v2(id, o, l)),
        ]
    }

    proptest! {
        #[test]
        fn round_trip(blocks in proptest::collection::vec(
            proptest::collection::vec(payload(), 0..20), 0..6)
        ) {
            check_round_trip(&blocks);
            for b in &blocks {
                let refs: Vec<&ChunkPayload> = b.iter().collect();
                let alone = pack(std::slice::from_ref(b)).encoded_len();
                prop_assert_eq!(packed_block_size(&refs).unwrap(), alone);
            }
        }
    }
}
