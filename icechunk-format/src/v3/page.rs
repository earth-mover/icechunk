//! Objects (N§3.2), pages (N§4.2), tree roots (N§4.3) and the snapshot (N§7).
//!
//! An object is the Icechunk 2 binary header and one zstd frame holding a `FlatBuffers`
//! payload. A [`Page`] is a decoded page payload whose `FlatBuffers` and sections were
//! checked once, so its accessors read records without checking the page again.

use std::{io::Write as _, ops::Range};

use chrono::{DateTime, Utc};
use flatbuffers::{
    FLATBUFFERS_MAX_BUFFER_SIZE, FlatBufferBuilder, Follow, ForwardsUOffset,
    UnionWIPOffset, Vector, Verifiable, VerifierOptions, WIPOffset,
};
use icechunk_types::ETag;

use super::{
    V3Error, V3Result,
    fckey::{FcKeyWriter, FcKeys, RESTART_INTERVAL},
    fields::{FieldsSection, FieldsSlices, FieldsView, FieldsWriter},
    ids::{IndexId, NODE_ID_LEN, WriterId},
    record::{
        ArrayMeta, MetaEntry, NodeRecord, Placement, RecordBody, RecordRefs, TYPE_ARRAY,
        TYPE_GROUP, check_array_meta, get_array_meta, grid_len, put_array_meta,
    },
    refs::{
        LocationEntry, PackedRefsSection, PackedRefsSlices, PackedRefsView,
        PackedRefsWriter, StoredChunk,
    },
};
use crate::{
    IcechunkFormatErrorKind, NodeId, SnapshotId,
    envelope::binary_file_header,
    flatbuffers_v3::ic_3 as fb,
    format_constants::{
        CompressionAlgorithmBin, FileTypeBin, ICECHUNK_FILE_HEADER_LEN, SpecVersionBin,
        parse_file_header,
    },
    manifest::{Checksum, ChunkPayload, SecondsSinceEpoch},
    serializers::MAX_APPARENT_SIZE_INFLATION,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectKind {
    Snapshot,
    NodeLeaf,
    ChunkRefsLeaf,
    BTreeLeaf,
    BTreeDeltaLeaf,
    Internal,
    RecordLeaf,
    /// Not a page: the repo info object.
    RepoInfo,
}

impl ObjectKind {
    pub fn file_type(self) -> FileTypeBin {
        match self {
            ObjectKind::Snapshot => FileTypeBin::Snapshot,
            ObjectKind::NodeLeaf => FileTypeBin::V3NodeLeaf,
            ObjectKind::ChunkRefsLeaf => FileTypeBin::V3ChunkRefsLeaf,
            ObjectKind::BTreeLeaf => FileTypeBin::V3BTreeLeaf,
            ObjectKind::BTreeDeltaLeaf => FileTypeBin::V3BTreeDeltaLeaf,
            ObjectKind::Internal => FileTypeBin::V3Internal,
            ObjectKind::RecordLeaf => FileTypeBin::V3RecordLeaf,
            ObjectKind::RepoInfo => FileTypeBin::RepoInfo,
        }
    }
}

fn malformed(m: impl std::fmt::Display) -> V3Error {
    V3Error::Malformed(m.to_string())
}

const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
const ZSTD_CHECKSUM_FLAG: u8 = 0x04;

/// IC2 header (spec version 3, file type from `kind`, zstd) + one zstd frame with
/// content size and checksum.
pub fn encode_object(
    kind: ObjectKind,
    payload: &[u8],
    zstd_level: i32,
) -> V3Result<Vec<u8>> {
    let zstd_err = |e: std::io::Error| V3Error::Invalid(format!("zstd: {e}"));
    let mut out = binary_file_header(
        SpecVersionBin::V3,
        kind.file_type(),
        CompressionAlgorithmBin::Zstd,
    );
    let mut enc =
        zstd::stream::write::Encoder::new(&mut out, zstd_level).map_err(zstd_err)?;
    enc.include_checksum(true).map_err(zstd_err)?;
    enc.include_contentsize(true).map_err(zstd_err)?;
    enc.set_pledged_src_size(Some(payload.len() as u64)).map_err(zstd_err)?;
    enc.write_all(payload).map_err(zstd_err)?;
    enc.finish().map_err(zstd_err)?;
    Ok(out)
}

/// Verifies header, kind, frame content size and checksum; returns the `FlatBuffers`
/// payload. A frame declaring more than `decoded_cap` bytes is rejected before
/// decompressing.
pub fn decode_object(
    expected: ObjectKind,
    bytes: &[u8],
    decoded_cap: usize,
) -> V3Result<Vec<u8>> {
    let header = parse_file_header(bytes).map_err(|e| match e.kind() {
        IcechunkFormatErrorKind::InvalidSpecVersion { found, .. } => {
            V3Error::UnsupportedSpecVersion { found: *found }
        }
        _ => malformed(format!("header: {e}")),
    })?;
    if header.spec_version != SpecVersionBin::V3 {
        return Err(V3Error::UnsupportedSpecVersion { found: header.spec_version as u8 });
    }
    if header.file_type != expected.file_type() {
        return Err(malformed(format!(
            "expected a {expected:?} object, found {:?}",
            header.file_type
        )));
    }
    let frame = &bytes[ICECHUNK_FILE_HEADER_LEN..];
    if !frame.starts_with(&ZSTD_MAGIC) {
        return Err(malformed("not a zstd frame"));
    }
    let size = zstd::zstd_safe::get_frame_content_size(frame)
        .map_err(|e| malformed(format!("zstd frame header: {e:?}")))?
        .ok_or_else(|| malformed("zstd frame without content size"))?;
    if size > decoded_cap as u64 {
        return Err(malformed(format!(
            "object of {size} decoded bytes exceeds the cap of {decoded_cap}"
        )));
    }
    if frame.get(4).is_none_or(|d| d & ZSTD_CHECKSUM_FLAG == 0) {
        return Err(malformed("zstd frame without checksum"));
    }
    let framed = zstd::zstd_safe::find_frame_compressed_size(frame).map_err(|e| {
        malformed(format!("zstd frame: {}", zstd::zstd_safe::get_error_name(e)))
    })?;
    if framed != frame.len() {
        return Err(malformed(format!(
            "{} bytes after the zstd frame",
            frame.len().saturating_sub(framed)
        )));
    }
    // `size <= decoded_cap`, a usize.
    let out = zstd::bulk::decompress(frame, size as usize)
        .map_err(|e| malformed(format!("zstd: {e}")))?;
    if out.len() as u64 != size {
        return Err(malformed(format!(
            "zstd frame of {size} bytes decoded to {}",
            out.len()
        )));
    }
    Ok(out)
}

/// Any 12-byte object id; random for pages.
pub type PageId = SnapshotId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildRef {
    pub first_key: Vec<u8>,
    pub id: PageId,
    pub entries: u64,
    /// Stored bytes of the child's subtree, the child page included.
    pub stored_bytes: u64,
    /// Stored pages of the child's subtree, the child page included.
    pub objects: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum LeafEntries {
    Node(Vec<NodeRecord>),
    ChunkRefs(Vec<(Vec<u8>, ChunkPayload)>),
    BTree(Vec<Vec<u8>>),
    /// `true`: a put, `false`: a tombstone.
    BTreeDelta(Vec<(Vec<u8>, bool)>),
    /// `(key, value)`.
    Record(Vec<(Vec<u8>, Vec<u8>)>),
}

impl LeafEntries {
    pub fn kind(&self) -> ObjectKind {
        match self {
            LeafEntries::Node(_) => ObjectKind::NodeLeaf,
            LeafEntries::ChunkRefs(_) => ObjectKind::ChunkRefsLeaf,
            LeafEntries::BTree(_) => ObjectKind::BTreeLeaf,
            LeafEntries::BTreeDelta(_) => ObjectKind::BTreeDeltaLeaf,
            LeafEntries::Record(_) => ObjectKind::RecordLeaf,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            LeafEntries::Node(v) => v.len(),
            LeafEntries::ChunkRefs(v) => v.len(),
            LeafEntries::BTree(v) => v.len(),
            LeafEntries::BTreeDelta(v) => v.len(),
            LeafEntries::Record(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Calls `f` with every chunk object the refs of a leaf embedded in a tree root
    /// point at: native chunks and Icechunk 2 chunks.
    pub fn for_each_stored_chunk(&self, mut f: impl FnMut(StoredChunk<'_>)) {
        let mut stored = |payload: &ChunkPayload| match payload {
            ChunkPayload::Native(r) => {
                f(StoredChunk::Native { writer: &r.writer, seq: r.seq });
            }
            ChunkPayload::Ref(r) => f(StoredChunk::V2(r.id.clone())),
            _ => {}
        };
        match self {
            LeafEntries::Node(records) => {
                for record in records {
                    let RecordBody::Array(meta) = &record.body else { continue };
                    match &meta.refs {
                        RecordRefs::InTree => {}
                        RecordRefs::Dense(refs) => refs.iter().for_each(&mut stored),
                        RecordRefs::Sparse(refs) => {
                            refs.iter().for_each(|(_, payload)| stored(payload));
                        }
                    }
                }
            }
            LeafEntries::ChunkRefs(refs) => {
                refs.iter().for_each(|(_, payload)| stored(payload));
            }
            LeafEntries::BTree(_)
            | LeafEntries::BTreeDelta(_)
            | LeafEntries::Record(_) => {}
        }
    }

    /// Key of entry `i`.
    pub fn key(&self, i: usize) -> Option<&[u8]> {
        match self {
            LeafEntries::Node(v) => v.get(i).map(|r| r.key.as_slice()),
            LeafEntries::ChunkRefs(v) => v.get(i).map(|(k, _)| k.as_slice()),
            LeafEntries::BTree(v) => v.get(i).map(Vec::as_slice),
            LeafEntries::BTreeDelta(v) => v.get(i).map(|(k, _)| k.as_slice()),
            LeafEntries::Record(v) => v.get(i).map(|(k, _)| k.as_slice()),
        }
    }
}

// Building

fn finished(fbb: &FlatBufferBuilder<'_>) -> Vec<u8> {
    fbb.finished_data().to_vec()
}

fn write_keys<'a, 'k>(
    fbb: &mut FlatBufferBuilder<'a>,
    keys: impl IntoIterator<Item = &'k [u8]>,
) -> V3Result<WIPOffset<fb::Keys<'a>>> {
    let mut w = FcKeyWriter::new();
    for k in keys {
        w.push(k)?;
    }
    let s = w.finish();
    let entries = fbb.create_vector(&s.entries);
    let restarts = fbb.create_vector(&s.restarts);
    Ok(fb::Keys::create(
        fbb,
        &fb::KeysArgs {
            entries: Some(entries),
            restarts: Some(restarts),
            count: s.count,
            interval: RESTART_INTERVAL as u8,
        },
    ))
}

fn write_fields<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: &FieldsSection,
) -> WIPOffset<fb::Fields<'a>> {
    let args = fb::FieldsArgs {
        scopes: Some(fbb.create_vector(&s.scopes)),
        names: Some(fbb.create_vector(&s.names)),
        name_ends: Some(fbb.create_vector(&s.name_ends)),
        values: Some(fbb.create_vector(&s.values)),
        value_ends: Some(fbb.create_vector(&s.value_ends)),
        record_ids: Some(fbb.create_vector(&s.record_ids)),
        record_ends: Some(fbb.create_vector(&s.record_ends)),
    };
    fb::Fields::create(fbb, &args)
}

type LocationsOffset<'a> = WIPOffset<Vector<'a, ForwardsUOffset<fb::Location<'a>>>>;

struct RefsOffsets<'a> {
    refs: WIPOffset<fb::PackedRefs<'a>>,
    writers: WIPOffset<Vector<'a, fb::WriterId16>>,
    locations: LocationsOffset<'a>,
}

fn write_refs<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: &PackedRefsSection,
) -> RefsOffsets<'a> {
    let args = fb::PackedRefsArgs {
        block_pos: Some(fbb.create_vector(&s.block_pos)),
        kinds: (!s.kinds.is_empty()).then(|| fbb.create_vector(&s.kinds)),
        uniform_kind: s.uniform_kind,
        writers: Some(fbb.create_vector(&s.writers_col)),
        seqs: Some(fbb.create_vector(&s.seqs)),
        locations: Some(fbb.create_vector(&s.locations_col)),
        offsets: Some(fbb.create_vector(&s.offsets)),
        lengths: Some(fbb.create_vector(&s.lengths)),
        payload_ends: Some(fbb.create_vector(&s.payload_ends)),
        payloads: Some(fbb.create_vector(&s.payloads)),
        v2_chunk_pos: (!s.v2_chunk_pos.is_empty())
            .then(|| fbb.create_vector(&s.v2_chunk_pos)),
        v2_chunk_ids: (!s.v2_chunk_ids.is_empty())
            .then(|| fbb.create_vector(&s.v2_chunk_ids)),
    };
    let refs = fb::PackedRefs::create(fbb, &args);
    let writers: Vec<fb::WriterId16> =
        s.writer_table.iter().map(|w| fb::WriterId16(w.0)).collect();
    let writers = fbb.create_vector(&writers);
    let locations: Vec<_> = s
        .location_table
        .iter()
        .map(|l| {
            let url = Some(fbb.create_string(&l.url));
            let (etag, last_modified) = match &l.checksum {
                None => (None, None),
                Some(Checksum::ETag(e)) => (Some(fbb.create_string(&e.0)), None),
                Some(Checksum::LastModified(s)) => (None, Some(s.0)),
            };
            fb::Location::create(fbb, &fb::LocationArgs { url, etag, last_modified })
        })
        .collect();
    let locations = fbb.create_vector(&locations);
    RefsOffsets { refs, writers, locations }
}

fn refs_of(refs: &[ChunkPayload]) -> Vec<&ChunkPayload> {
    refs.iter().collect()
}

fn write_node_leaf<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    records: &[NodeRecord],
) -> V3Result<WIPOffset<fb::NodeLeaf<'a>>> {
    let mut fields = FieldsWriter::new();
    let mut packed = PackedRefsWriter::new();
    let mut node_ids = Vec::with_capacity(records.len());
    let mut types = Vec::with_capacity(records.len());
    let (mut meta, mut meta_ends) = (Vec::new(), Vec::new());
    for r in records {
        node_ids.push(fb::NodeId20(r.id.0));
        fields.push_record(&r.doc);
        let RecordBody::Array(m) = &r.body else {
            types.push(TYPE_GROUP);
            continue;
        };
        types.push(TYPE_ARRAY);
        check_array_meta(m)?;
        let block = match &m.refs {
            RecordRefs::InTree => 0,
            RecordRefs::Dense(refs) => packed.push_block(&refs_of(refs))?,
            RecordRefs::Sparse(refs) => {
                let refs: Vec<&ChunkPayload> = refs.iter().map(|(_, p)| p).collect();
                packed.push_block(&refs)?
            }
        };
        put_array_meta(&mut meta, m, block);
        meta_ends.push(
            u32::try_from(meta.len())
                .map_err(|_| V3Error::Invalid("array meta exceeds 4 GiB".into()))?,
        );
    }
    let keys = write_keys(fbb, records.iter().map(|r| r.key.as_slice()))?;
    let node_ids = fbb.create_vector(&node_ids);
    let types = fbb.create_vector(&types);
    let fields = write_fields(fbb, &fields.finish());
    let array_meta = fbb.create_vector(&meta);
    let array_meta_ends = fbb.create_vector(&meta_ends);
    let refs = write_refs(fbb, &packed.finish());
    Ok(fb::NodeLeaf::create(
        fbb,
        &fb::NodeLeafArgs {
            keys: Some(keys),
            node_ids: Some(node_ids),
            types: Some(types),
            fields: Some(fields),
            array_meta: Some(array_meta),
            array_meta_ends: Some(array_meta_ends),
            refs: Some(refs.refs),
            writers: Some(refs.writers),
            locations: Some(refs.locations),
        },
    ))
}

fn write_chunk_refs_leaf<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    entries: &[(Vec<u8>, ChunkPayload)],
) -> V3Result<WIPOffset<fb::ChunkRefsLeaf<'a>>> {
    let mut packed = PackedRefsWriter::new();
    for block in entries.chunks(RESTART_INTERVAL) {
        let refs: Vec<&ChunkPayload> = block.iter().map(|(_, p)| p).collect();
        packed.push_block(&refs)?;
    }
    let keys = write_keys(fbb, entries.iter().map(|(k, _)| k.as_slice()))?;
    let refs = write_refs(fbb, &packed.finish());
    Ok(fb::ChunkRefsLeaf::create(
        fbb,
        &fb::ChunkRefsLeafArgs {
            keys: Some(keys),
            refs: Some(refs.refs),
            writers: Some(refs.writers),
            locations: Some(refs.locations),
        },
    ))
}

fn write_btree_leaf<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    keys: &[Vec<u8>],
) -> V3Result<WIPOffset<fb::BTreeLeaf<'a>>> {
    let keys = write_keys(fbb, keys.iter().map(Vec::as_slice))?;
    Ok(fb::BTreeLeaf::create(fbb, &fb::BTreeLeafArgs { keys: Some(keys) }))
}

fn write_btree_delta_leaf<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    entries: &[(Vec<u8>, bool)],
) -> V3Result<WIPOffset<fb::BTreeDeltaLeaf<'a>>> {
    let mut puts = vec![0u8; entries.len().div_ceil(8)];
    for (i, _) in entries.iter().enumerate().filter(|(_, (_, put))| *put) {
        puts[i / 8] |= 1 << (i % 8);
    }
    let keys = write_keys(fbb, entries.iter().map(|(k, _)| k.as_slice()))?;
    let puts = fbb.create_vector(&puts);
    Ok(fb::BTreeDeltaLeaf::create(
        fbb,
        &fb::BTreeDeltaLeafArgs { keys: Some(keys), puts: Some(puts) },
    ))
}

pub(super) fn write_record_leaf<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    entries: &[(Vec<u8>, Vec<u8>)],
) -> V3Result<WIPOffset<fb::RecordLeaf<'a>>> {
    let values: Vec<u8> = entries.iter().flat_map(|(_, v)| v.iter().copied()).collect();
    let value_ends = entries
        .iter()
        .scan(0usize, |end, (_, v)| {
            *end += v.len();
            Some(*end)
        })
        .map(|end| {
            u32::try_from(end)
                .map_err(|_| V3Error::Invalid("record values exceed 4 GiB".into()))
        })
        .collect::<V3Result<Vec<u32>>>()?;
    let keys = write_keys(fbb, entries.iter().map(|(k, _)| k.as_slice()))?;
    let values = fbb.create_vector(&values);
    let value_ends = fbb.create_vector(&value_ends);
    Ok(fb::RecordLeaf::create(
        fbb,
        &fb::RecordLeafArgs {
            keys: Some(keys),
            values: Some(values),
            value_ends: Some(value_ends),
        },
    ))
}

fn write_internal<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    level: u8,
    children: &[ChildRef],
) -> V3Result<WIPOffset<fb::InternalPage<'a>>> {
    if level == 0 || children.is_empty() {
        return Err(V3Error::Invalid(format!(
            "internal page of level {level} with {} children",
            children.len()
        )));
    }
    let keys = write_keys(fbb, children.iter().map(|c| c.first_key.as_slice()))?;
    let ids: Vec<fb::ObjectId12> =
        children.iter().map(|c| fb::ObjectId12(c.id.0)).collect();
    let ids = fbb.create_vector(&ids);
    let entries: Vec<u64> = children.iter().map(|c| c.entries).collect();
    let entries = fbb.create_vector(&entries);
    let stored_bytes: Vec<u64> = children.iter().map(|c| c.stored_bytes).collect();
    let stored_bytes = fbb.create_vector(&stored_bytes);
    let objects: Vec<u64> = children.iter().map(|c| c.objects).collect();
    let objects = fbb.create_vector(&objects);
    Ok(fb::InternalPage::create(
        fbb,
        &fb::InternalPageArgs {
            level,
            keys: Some(keys),
            children: Some(ids),
            child_entries: Some(entries),
            child_stored_bytes: Some(stored_bytes),
            child_objects: Some(objects),
        },
    ))
}

fn write_leaf(
    fbb: &mut FlatBufferBuilder<'_>,
    entries: &LeafEntries,
) -> V3Result<(fb::Page, WIPOffset<UnionWIPOffset>)> {
    write_leaf_range(fbb, entries, 0..entries.len())
}

fn write_leaf_range(
    fbb: &mut FlatBufferBuilder<'_>,
    entries: &LeafEntries,
    range: Range<usize>,
) -> V3Result<(fb::Page, WIPOffset<UnionWIPOffset>)> {
    fn part<T>(v: &[T], r: Range<usize>) -> V3Result<&[T]> {
        let n = v.len();
        v.get(r.clone())
            .ok_or_else(|| V3Error::Invalid(format!("leaf entries {r:?} of {n}")))
    }
    Ok(match entries {
        LeafEntries::Node(r) => {
            (fb::Page::NodeLeaf, write_node_leaf(fbb, part(r, range)?)?.as_union_value())
        }
        LeafEntries::ChunkRefs(e) => (
            fb::Page::ChunkRefsLeaf,
            write_chunk_refs_leaf(fbb, part(e, range)?)?.as_union_value(),
        ),
        LeafEntries::BTree(k) => (
            fb::Page::BTreeLeaf,
            write_btree_leaf(fbb, part(k, range)?)?.as_union_value(),
        ),
        LeafEntries::BTreeDelta(e) => (
            fb::Page::BTreeDeltaLeaf,
            write_btree_delta_leaf(fbb, part(e, range)?)?.as_union_value(),
        ),
        LeafEntries::Record(e) => (
            fb::Page::RecordLeaf,
            write_record_leaf(fbb, part(e, range)?)?.as_union_value(),
        ),
    })
}

/// `FlatBuffers` payload of one leaf.
pub fn build_leaf(entries: &LeafEntries) -> V3Result<Vec<u8>> {
    build_leaf_range(entries, 0..entries.len())
}

/// `FlatBuffers` payload of the leaf holding `entries[range]`.
pub fn build_leaf_range(entries: &LeafEntries, range: Range<usize>) -> V3Result<Vec<u8>> {
    let mut fbb = FlatBufferBuilder::new();
    let (_, leaf) = write_leaf_range(&mut fbb, entries, range)?;
    fbb.finish(leaf, None);
    Ok(finished(&fbb))
}

pub fn build_internal(level: u8, children: &[ChildRef]) -> V3Result<Vec<u8>> {
    let mut fbb = FlatBufferBuilder::new();
    let page = write_internal(&mut fbb, level, children)?;
    fbb.finish(page, None);
    Ok(finished(&fbb))
}

// Decoding

static VERIFIER_OPTIONS: VerifierOptions = VerifierOptions {
    max_depth: 64,
    max_tables: 50_000_000,
    // As for IC2 snapshots: any buffer the builder can produce is readable.
    max_apparent_size: MAX_APPARENT_SIZE_INFLATION
        .saturating_mul(FLATBUFFERS_MAX_BUFFER_SIZE),
    ignore_missing_null_terminator: true,
};

pub(super) fn root<'a, T: Follow<'a> + Verifiable + 'a>(
    buf: &'a [u8],
) -> V3Result<T::Inner> {
    flatbuffers::root_with_opts::<T>(&VERIFIER_OPTIONS, buf)
        .map_err(|e| malformed(format!("flatbuffers: {e}")))
}

/// Byte range of `s` inside `base`; `s` comes from a verified buffer over `base`.
fn span(base: &[u8], s: &[u8]) -> V3Result<Range<usize>> {
    if s.is_empty() {
        return Ok(0..0);
    }
    let start = s
        .as_ptr()
        .addr()
        .checked_sub(base.as_ptr().addr())
        .filter(|start| start.saturating_add(s.len()) <= base.len())
        .ok_or_else(|| malformed("section outside its buffer"))?;
    Ok(start..start + s.len())
}

fn bytes_of<'a>(v: Option<Vector<'a, u8>>) -> &'a [u8] {
    v.map_or(&[], |v| v.bytes())
}

fn u32s(v: Option<Vector<'_, u32>>) -> Vec<u32> {
    v.map(|v| v.iter().collect()).unwrap_or_default()
}

#[derive(Debug)]
struct KeysCols {
    entries: Range<usize>,
    restarts: Vec<u32>,
    count: u32,
}

#[derive(Debug)]
struct FieldsCols {
    scopes: Range<usize>,
    names: Range<usize>,
    name_ends: Vec<u32>,
    values: Range<usize>,
    value_ends: Vec<u32>,
    record_ids: Range<usize>,
    record_ends: Vec<u32>,
}

#[derive(Debug)]
struct RefsCols {
    block_pos: Vec<u32>,
    kinds: Range<usize>,
    uniform_kind: u8,
    writers_col: Range<usize>,
    seqs: Range<usize>,
    locations_col: Range<usize>,
    offsets: Range<usize>,
    lengths: Range<usize>,
    payload_ends: Vec<u32>,
    payloads: Range<usize>,
    v2_chunk_pos: Vec<u32>,
    v2_chunk_ids: Range<usize>,
    writer_table: Vec<WriterId>,
    location_table: Vec<LocationEntry>,
}

#[derive(Debug)]
struct NodeCols {
    node_ids: Range<usize>,
    types: Range<usize>,
    fields: FieldsCols,
    array_meta: Range<usize>,
    array_meta_ends: Vec<u32>,
    /// Per record: its index among the leaf's arrays (groups: unused).
    array_of_record: Vec<u32>,
    refs: RefsCols,
}

#[derive(Debug)]
enum Body {
    Internal {
        level: u8,
        children: Range<usize>,
        child_entries: Vec<u64>,
        child_stored_bytes: Vec<u64>,
        child_objects: Vec<u64>,
    },
    Node(Box<NodeCols>),
    ChunkRefs(RefsCols),
    BTree,
    BTreeDelta {
        puts: Range<usize>,
    },
    Record {
        values: Range<usize>,
        value_ends: Vec<u32>,
    },
}

/// A checked page: its sections as ranges of the buffer it was parsed from.
#[derive(Debug)]
struct PageCols {
    kind: ObjectKind,
    keys: KeysCols,
    body: Body,
}

/// A [`PageCols`] with the buffer it was parsed from.
#[derive(Clone, Copy)]
struct PageRef<'a> {
    buf: &'a [u8],
    cols: &'a PageCols,
}

fn parse_keys(base: &[u8], k: fb::Keys<'_>) -> V3Result<KeysCols> {
    if k.interval() as usize != RESTART_INTERVAL {
        return Err(malformed(format!("key restart interval {}", k.interval())));
    }
    let entries = bytes_of(k.entries());
    let restarts = u32s(k.restarts());
    FcKeys::new(entries, &restarts, k.count())?;
    Ok(KeysCols { entries: span(base, entries)?, restarts, count: k.count() })
}

fn parse_fields(base: &[u8], f: fb::Fields<'_>) -> V3Result<FieldsCols> {
    let (scopes, names, values, record_ids) = (
        bytes_of(f.scopes()),
        bytes_of(f.names()),
        bytes_of(f.values()),
        bytes_of(f.record_ids()),
    );
    let (name_ends, value_ends, record_ends) =
        (u32s(f.name_ends()), u32s(f.value_ends()), u32s(f.record_ends()));
    FieldsView::new(FieldsSlices {
        scopes,
        names,
        name_ends: &name_ends,
        values,
        value_ends: &value_ends,
        record_ids,
        record_ends: &record_ends,
    })?;
    Ok(FieldsCols {
        scopes: span(base, scopes)?,
        names: span(base, names)?,
        name_ends,
        values: span(base, values)?,
        value_ends,
        record_ids: span(base, record_ids)?,
        record_ends,
    })
}

fn location(l: fb::Location<'_>) -> V3Result<LocationEntry> {
    let checksum = match (l.etag(), l.last_modified()) {
        (None, None) => None,
        (Some(e), None) => Some(Checksum::ETag(ETag(e.to_string()))),
        (None, Some(s)) => Some(Checksum::LastModified(SecondsSinceEpoch(s))),
        (Some(_), Some(_)) => {
            return Err(malformed(format!("location {} with two checksums", l.url())));
        }
    };
    Ok(LocationEntry { url: l.url().to_string(), checksum })
}

fn parse_refs<'a>(
    base: &'a [u8],
    r: fb::PackedRefs<'a>,
    writers: Option<Vector<'a, fb::WriterId16>>,
    locations: Option<Vector<'a, ForwardsUOffset<fb::Location<'a>>>>,
) -> V3Result<RefsCols> {
    let block_pos = u32s(r.block_pos());
    let payload_ends = u32s(r.payload_ends());
    let v2_chunk_pos = u32s(r.v2_chunk_pos());
    let writer_table: Vec<WriterId> =
        writers.map(|w| w.iter().map(|w| WriterId(w.0)).collect()).unwrap_or_default();
    let location_table = locations
        .map(|l| l.iter().map(location).collect::<V3Result<Vec<_>>>())
        .transpose()?
        .unwrap_or_default();
    let (kinds, writers_col, seqs, locations_col, offsets, lengths, payloads) = (
        bytes_of(r.kinds()),
        bytes_of(r.writers()),
        bytes_of(r.seqs()),
        bytes_of(r.locations()),
        bytes_of(r.offsets()),
        bytes_of(r.lengths()),
        bytes_of(r.payloads()),
    );
    let v2_chunk_ids = bytes_of(r.v2_chunk_ids());
    PackedRefsView::new(PackedRefsSlices {
        block_pos: &block_pos,
        kinds,
        uniform_kind: r.uniform_kind(),
        writers_col,
        seqs,
        locations_col,
        offsets,
        lengths,
        payload_ends: &payload_ends,
        payloads,
        v2_chunk_pos: &v2_chunk_pos,
        v2_chunk_ids,
        writer_table: &writer_table,
        location_table: &location_table,
    })?;
    Ok(RefsCols {
        block_pos,
        kinds: span(base, kinds)?,
        uniform_kind: r.uniform_kind(),
        writers_col: span(base, writers_col)?,
        seqs: span(base, seqs)?,
        locations_col: span(base, locations_col)?,
        offsets: span(base, offsets)?,
        lengths: span(base, lengths)?,
        payload_ends,
        payloads: span(base, payloads)?,
        v2_chunk_pos,
        v2_chunk_ids: span(base, v2_chunk_ids)?,
        writer_table,
        location_table,
    })
}

fn parse_node_leaf(base: &[u8], l: fb::NodeLeaf<'_>) -> V3Result<PageCols> {
    let keys = parse_keys(base, l.keys())?;
    let n = keys.count as usize;
    let node_ids = l.node_ids().map_or(&[][..], |v| v.bytes());
    let types = bytes_of(l.types());
    let fields = parse_fields(base, l.fields())?;
    let array_meta = bytes_of(l.array_meta());
    let array_meta_ends = u32s(l.array_meta_ends());
    let refs = parse_refs(base, l.refs(), l.writers(), l.locations())?;
    let records = fields.record_ends.len();
    if node_ids.len() != NODE_ID_LEN * n || types.len() != n || records != n {
        return Err(malformed(format!(
            "node leaf of {n} keys, {} node id bytes, {} types, {records} documents",
            node_ids.len(),
            types.len()
        )));
    }
    let mut arrays = 0u32;
    let mut array_of_record = Vec::with_capacity(n);
    for &t in types {
        array_of_record.push(arrays);
        match t {
            TYPE_GROUP => {}
            TYPE_ARRAY => arrays += 1,
            t => return Err(malformed(format!("node type {t}"))),
        }
    }
    let last = array_meta_ends.last().map_or(0, |&e| e as usize);
    if array_meta_ends.len() != arrays as usize
        || !array_meta_ends.is_sorted()
        || last != array_meta.len()
    {
        return Err(malformed(format!(
            "{arrays} arrays, {} array meta entries ending at {last} of {}",
            array_meta_ends.len(),
            array_meta.len()
        )));
    }
    Ok(PageCols {
        kind: ObjectKind::NodeLeaf,
        keys,
        body: Body::Node(Box::new(NodeCols {
            node_ids: span(base, node_ids)?,
            types: span(base, types)?,
            fields,
            array_meta: span(base, array_meta)?,
            array_meta_ends,
            array_of_record,
            refs,
        })),
    })
}

fn parse_chunk_refs_leaf(base: &[u8], l: fb::ChunkRefsLeaf<'_>) -> V3Result<PageCols> {
    let keys = parse_keys(base, l.keys())?;
    let refs = parse_refs(base, l.refs(), l.writers(), l.locations())?;
    let n = keys.count as usize;
    let view = refs_view(base, &refs);
    let blocks = n.div_ceil(RESTART_INTERVAL);
    if view.blocks() != blocks {
        return Err(malformed(format!("{} refs blocks for {n} keys", view.blocks())));
    }
    for b in 0..blocks {
        let expected = (n - b * RESTART_INTERVAL).min(RESTART_INTERVAL);
        let len = view.block_len(b as u32).map_err(|e| malformed(e.to_string()))?;
        if len != expected {
            return Err(malformed(format!(
                "refs block {b} of {len} refs, expected {expected}"
            )));
        }
    }
    Ok(PageCols { kind: ObjectKind::ChunkRefsLeaf, keys, body: Body::ChunkRefs(refs) })
}

fn parse_btree_leaf(base: &[u8], l: fb::BTreeLeaf<'_>) -> V3Result<PageCols> {
    Ok(PageCols {
        kind: ObjectKind::BTreeLeaf,
        keys: parse_keys(base, l.keys())?,
        body: Body::BTree,
    })
}

fn parse_btree_delta_leaf(base: &[u8], l: fb::BTreeDeltaLeaf<'_>) -> V3Result<PageCols> {
    let keys = parse_keys(base, l.keys())?;
    let n = keys.count as usize;
    let puts = bytes_of(l.puts());
    let padding_clear =
        puts.last().is_none_or(|&b| n.is_multiple_of(8) || b >> (n % 8) == 0);
    if puts.len() != n.div_ceil(8) || !padding_clear {
        return Err(malformed(format!("{} put bytes for {n} keys", puts.len())));
    }
    Ok(PageCols {
        kind: ObjectKind::BTreeDeltaLeaf,
        keys,
        body: Body::BTreeDelta { puts: span(base, puts)? },
    })
}

fn parse_record_leaf(base: &[u8], l: fb::RecordLeaf<'_>) -> V3Result<PageCols> {
    let keys = parse_keys(base, l.keys())?;
    let n = keys.count as usize;
    let values = bytes_of(l.values());
    let value_ends = u32s(l.value_ends());
    let last = value_ends.last().map_or(0, |&e| e as usize);
    if value_ends.len() != n || !value_ends.is_sorted() || last != values.len() {
        return Err(malformed(format!(
            "record leaf of {n} keys, {} value ends ending at {last} of {} value bytes",
            value_ends.len(),
            values.len()
        )));
    }
    Ok(PageCols {
        kind: ObjectKind::RecordLeaf,
        keys,
        body: Body::Record { values: span(base, values)?, value_ends },
    })
}

/// The records of a record leaf embedded in the buffer `base`.
pub(super) fn read_record_leaf(
    base: &[u8],
    l: fb::RecordLeaf<'_>,
) -> V3Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let cols = parse_record_leaf(base, l)?;
    match (PageRef { buf: base, cols: &cols }).entries()? {
        LeafEntries::Record(records) => Ok(records),
        e => Err(malformed(format!("a record leaf decoded as {:?}", e.kind()))),
    }
}

fn parse_internal(base: &[u8], p: fb::InternalPage<'_>) -> V3Result<PageCols> {
    let keys = parse_keys(base, p.keys())?;
    let n = keys.count as usize;
    let children = p.children().map_or(&[][..], |v| v.bytes());
    let column = |v: Option<Vector<'_, u64>>| -> Vec<u64> {
        v.map(|v| v.iter().collect()).unwrap_or_default()
    };
    let child_entries = column(p.child_entries());
    let child_stored_bytes = column(p.child_stored_bytes());
    let child_objects = column(p.child_objects());
    if p.level() == 0
        || n == 0
        || children.len() != 12 * n
        || child_entries.len() != n
        || child_stored_bytes.len() != n
        || child_objects.len() != n
    {
        return Err(malformed(format!(
            "internal page of level {} with {n} keys, {} child id bytes, {} entry counts, \
             {} stored sizes, {} object counts",
            p.level(),
            children.len(),
            child_entries.len(),
            child_stored_bytes.len(),
            child_objects.len()
        )));
    }
    Ok(PageCols {
        kind: ObjectKind::Internal,
        keys,
        body: Body::Internal {
            level: p.level(),
            children: span(base, children)?,
            child_entries,
            child_stored_bytes,
            child_objects,
        },
    })
}

/// `r` must have been parsed from `buf`.
fn refs_view<'a>(buf: &'a [u8], r: &'a RefsCols) -> PackedRefsView<'a> {
    let b = |r: &Range<usize>| &buf[r.clone()];
    PackedRefsView::new_unchecked(PackedRefsSlices {
        block_pos: &r.block_pos,
        kinds: b(&r.kinds),
        uniform_kind: r.uniform_kind,
        writers_col: b(&r.writers_col),
        seqs: b(&r.seqs),
        locations_col: b(&r.locations_col),
        offsets: b(&r.offsets),
        lengths: b(&r.lengths),
        payload_ends: &r.payload_ends,
        payloads: b(&r.payloads),
        v2_chunk_pos: &r.v2_chunk_pos,
        v2_chunk_ids: b(&r.v2_chunk_ids),
        writer_table: &r.writer_table,
        location_table: &r.location_table,
    })
}

fn wrong_kind(kind: ObjectKind, what: &str) -> V3Error {
    V3Error::Invalid(format!("{what} of a {kind:?} page"))
}

impl<'a> PageRef<'a> {
    fn bytes(&self, r: &Range<usize>) -> &'a [u8] {
        // Ranges come from `span` over this buffer.
        &self.buf[r.clone()]
    }

    fn len(&self) -> usize {
        self.cols.keys.count as usize
    }

    fn keys(&self) -> V3Result<FcKeys<'a>> {
        let k = &self.cols.keys;
        // `parse_keys` checked the section.
        Ok(FcKeys::new_unchecked(self.bytes(&k.entries), &k.restarts, k.count))
    }

    fn check_index(&self, i: usize) -> V3Result<()> {
        if i >= self.len() {
            return Err(V3Error::Invalid(format!("entry {i} of {}", self.len())));
        }
        Ok(())
    }

    fn refs_view(&self, r: &'a RefsCols) -> PackedRefsView<'a> {
        refs_view(self.buf, r)
    }

    fn fields_view(&self, f: &'a FieldsCols) -> FieldsView<'a> {
        FieldsView::new_unchecked(FieldsSlices {
            scopes: self.bytes(&f.scopes),
            names: self.bytes(&f.names),
            name_ends: &f.name_ends,
            values: self.bytes(&f.values),
            value_ends: &f.value_ends,
            record_ids: self.bytes(&f.record_ids),
            record_ends: &f.record_ends,
        })
    }

    fn level(&self) -> u8 {
        match &self.cols.body {
            Body::Internal { level, .. } => *level,
            _ => 0,
        }
    }

    fn child_with_key(&self, i: usize, first_key: Vec<u8>) -> V3Result<ChildRef> {
        let Body::Internal {
            children,
            child_entries,
            child_stored_bytes,
            child_objects,
            ..
        } = &self.cols.body
        else {
            return Err(wrong_kind(self.cols.kind, "child"));
        };
        self.check_index(i)?;
        let mut id = [0u8; 12];
        id.copy_from_slice(&self.bytes(children)[12 * i..12 * (i + 1)]);
        Ok(ChildRef {
            first_key,
            id: PageId::new(id),
            entries: child_entries[i],
            stored_bytes: child_stored_bytes[i],
            objects: child_objects[i],
        })
    }

    fn child(&self, i: usize) -> V3Result<ChildRef> {
        self.check_index(i)?;
        self.child_with_key(i, self.keys()?.get(i)?)
    }

    fn children(&self) -> V3Result<Vec<ChildRef>> {
        self.keys()?
            .iter_from(0)
            .enumerate()
            .map(|(i, k)| self.child_with_key(i, k?))
            .collect()
    }

    fn refs_block(&self, r: &'a RefsCols, block: u32) -> V3Result<Vec<ChunkPayload>> {
        let view = self.refs_view(r);
        if block as usize >= view.blocks() {
            return Err(malformed(format!("refs block {block} of {}", view.blocks())));
        }
        view.block(block)
    }

    fn array_meta(&self, n: &'a NodeCols, e: MetaEntry) -> V3Result<ArrayMeta> {
        let refs = match e.placement {
            Placement::InTree => RecordRefs::InTree,
            Placement::Dense { block } => {
                let refs = self.refs_block(&n.refs, block)?;
                let grid = grid_len(&e.shape);
                if grid != Some(refs.len() as u64) {
                    return Err(malformed(format!(
                        "{} dense refs for a grid of {grid:?} chunks",
                        refs.len()
                    )));
                }
                RecordRefs::Dense(refs)
            }
            Placement::Sparse { block, coords } => {
                let refs = self.refs_block(&n.refs, block)?;
                if refs.len() != coords.len() {
                    return Err(malformed(format!(
                        "{} sparse refs for {} coordinates",
                        refs.len(),
                        coords.len()
                    )));
                }
                RecordRefs::Sparse(coords.into_iter().zip(refs).collect())
            }
        };
        Ok(ArrayMeta {
            shape: e.shape,
            dimension_names: e.dimension_names,
            key_order: e.key_order,
            refs_stamp: e.refs_stamp,
            refs,
        })
    }

    fn node_record_with_key(&self, i: usize, key: Vec<u8>) -> V3Result<NodeRecord> {
        let Body::Node(n) = &self.cols.body else {
            return Err(wrong_kind(self.cols.kind, "node record"));
        };
        self.check_index(i)?;
        let mut id = [0u8; NODE_ID_LEN];
        id.copy_from_slice(
            &self.bytes(&n.node_ids)[NODE_ID_LEN * i..NODE_ID_LEN * (i + 1)],
        );
        let doc = self.fields_view(&n.fields).doc(i)?;
        let body = match self.bytes(&n.types)[i] {
            TYPE_GROUP => RecordBody::Group,
            TYPE_ARRAY => {
                let a = n.array_of_record[i] as usize;
                let start = if a == 0 { 0 } else { n.array_meta_ends[a - 1] as usize };
                let meta =
                    &self.bytes(&n.array_meta)[start..n.array_meta_ends[a] as usize];
                RecordBody::Array(self.array_meta(n, get_array_meta(meta)?)?)
            }
            t => return Err(malformed(format!("node type {t}"))),
        };
        Ok(NodeRecord { key, id: NodeId::new(id), doc, body })
    }

    fn node_record(&self, i: usize) -> V3Result<NodeRecord> {
        self.check_index(i)?;
        self.node_record_with_key(i, self.keys()?.get(i)?)
    }

    fn node_records_in(&self, range: Range<usize>) -> V3Result<Vec<NodeRecord>> {
        if !matches!(self.cols.body, Body::Node(_)) {
            return Err(wrong_kind(self.cols.kind, "node records"));
        }
        if range.end > self.len() {
            return Err(V3Error::Invalid(format!("entries {range:?} of {}", self.len())));
        }
        let keys = self.keys()?;
        let out = range
            .clone()
            .zip(keys.iter_from(range.start))
            .map(|(i, k)| self.node_record_with_key(i, k?))
            .collect::<V3Result<Vec<_>>>()?;
        if out.len() != range.len() {
            return Err(malformed(format!("{} keys for entries {range:?}", out.len())));
        }
        Ok(out)
    }

    fn chunk_ref(&self, i: usize) -> V3Result<ChunkPayload> {
        let Body::ChunkRefs(r) = &self.cols.body else {
            return Err(wrong_kind(self.cols.kind, "chunk ref"));
        };
        self.check_index(i)?;
        let block = self.refs_block(r, (i / RESTART_INTERVAL) as u32)?;
        // `parse_chunk_refs_leaf` checked every block length.
        block
            .into_iter()
            .nth(i % RESTART_INTERVAL)
            .ok_or_else(|| malformed(format!("chunk ref {i} past its block")))
    }

    /// Decodes only the refs blocks that hold `range`.
    fn chunk_refs_in(
        &self,
        range: Range<usize>,
    ) -> V3Result<Vec<(Vec<u8>, ChunkPayload)>> {
        let Body::ChunkRefs(r) = &self.cols.body else {
            return Err(wrong_kind(self.cols.kind, "chunk refs"));
        };
        if range.end > self.len() {
            return Err(V3Error::Invalid(format!("entries {range:?} of {}", self.len())));
        }
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let keys = self.keys()?;
        let mut keys = keys.iter_from(range.start);
        let mut out = Vec::with_capacity(range.len());
        for b in range.start / RESTART_INTERVAL..=(range.end - 1) / RESTART_INTERVAL {
            let first = b * RESTART_INTERVAL;
            let block = self.refs_block(r, b as u32)?;
            for (i, payload) in (first..).zip(block) {
                if i >= range.end {
                    break;
                }
                if i >= range.start {
                    let key =
                        keys.next().ok_or_else(|| malformed("more refs than keys"))??;
                    out.push((key, payload));
                }
            }
        }
        if out.len() != range.len() {
            return Err(malformed(format!("{} refs for entries {range:?}", out.len())));
        }
        Ok(out)
    }

    fn delta_put(&self, i: usize) -> V3Result<bool> {
        let Body::BTreeDelta { puts } = &self.cols.body else {
            return Err(wrong_kind(self.cols.kind, "delta entry"));
        };
        self.check_index(i)?;
        Ok(self.bytes(puts)[i / 8] >> (i % 8) & 1 == 1)
    }

    fn record_value(&self, i: usize) -> V3Result<&'a [u8]> {
        let Body::Record { values, value_ends } = &self.cols.body else {
            return Err(wrong_kind(self.cols.kind, "record value"));
        };
        self.check_index(i)?;
        // `parse_record_leaf` checked that the ends ascend up to the values' length.
        let start = if i == 0 { 0 } else { value_ends[i - 1] as usize };
        Ok(&self.bytes(values)[start..value_ends[i] as usize])
    }

    fn entries(&self) -> V3Result<LeafEntries> {
        let keys = self.keys()?;
        let mut keys = keys.iter_from(0);
        Ok(match &self.cols.body {
            Body::Internal { .. } => {
                return Err(wrong_kind(self.cols.kind, "leaf entries"));
            }
            Body::Node(_) => LeafEntries::Node(
                keys.enumerate()
                    .map(|(i, k)| self.node_record_with_key(i, k?))
                    .collect::<V3Result<_>>()?,
            ),
            Body::ChunkRefs(r) => {
                let view = self.refs_view(r);
                let mut out = Vec::with_capacity(self.len());
                for b in 0..view.blocks() {
                    for p in view.block(b as u32)? {
                        let k = keys
                            .next()
                            .ok_or_else(|| malformed("more refs than keys"))??;
                        out.push((k, p));
                    }
                }
                LeafEntries::ChunkRefs(out)
            }
            Body::BTree => LeafEntries::BTree(keys.collect::<V3Result<_>>()?),
            Body::BTreeDelta { .. } => LeafEntries::BTreeDelta(
                keys.enumerate()
                    .map(|(i, k)| Ok((k?, self.delta_put(i)?)))
                    .collect::<V3Result<_>>()?,
            ),
            Body::Record { .. } => LeafEntries::Record(
                keys.enumerate()
                    .map(|(i, k)| Ok((k?, self.record_value(i)?.to_vec())))
                    .collect::<V3Result<_>>()?,
            ),
        })
    }
}

/// A decoded page: owns the verified payload; typed accessors.
pub struct Page {
    buf: Vec<u8>,
    cols: PageCols,
}

impl std::fmt::Debug for Page {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Page")
            .field("kind", &self.cols.kind)
            .field("len", &self.len())
            .field("decoded_len", &self.buf.len())
            .finish()
    }
}

impl Page {
    /// Verifies the `FlatBuffers` and the page's sections once.
    pub fn decode(kind: ObjectKind, payload: Vec<u8>) -> V3Result<Self> {
        let cols = match kind {
            ObjectKind::Snapshot => {
                return Err(V3Error::Invalid("a snapshot is not a page".into()));
            }
            ObjectKind::RepoInfo => {
                return Err(V3Error::Invalid("a repo info is not a page".into()));
            }
            ObjectKind::NodeLeaf => {
                parse_node_leaf(&payload, root::<fb::NodeLeaf<'_>>(&payload)?)?
            }
            ObjectKind::ChunkRefsLeaf => {
                parse_chunk_refs_leaf(&payload, root::<fb::ChunkRefsLeaf<'_>>(&payload)?)?
            }
            ObjectKind::BTreeLeaf => {
                parse_btree_leaf(&payload, root::<fb::BTreeLeaf<'_>>(&payload)?)?
            }
            ObjectKind::BTreeDeltaLeaf => parse_btree_delta_leaf(
                &payload,
                root::<fb::BTreeDeltaLeaf<'_>>(&payload)?,
            )?,
            ObjectKind::Internal => {
                parse_internal(&payload, root::<fb::InternalPage<'_>>(&payload)?)?
            }
            ObjectKind::RecordLeaf => {
                parse_record_leaf(&payload, root::<fb::RecordLeaf<'_>>(&payload)?)?
            }
        };
        Ok(Page { buf: payload, cols })
    }

    fn r(&self) -> PageRef<'_> {
        PageRef { buf: &self.buf, cols: &self.cols }
    }

    pub fn kind(&self) -> ObjectKind {
        self.cols.kind
    }

    /// Entries (leaf) or children (internal).
    pub fn len(&self) -> usize {
        self.r().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn keys(&self) -> V3Result<FcKeys<'_>> {
        self.r().keys()
    }

    /// Bytes of the decoded payload.
    pub fn decoded_len(&self) -> usize {
        self.buf.len()
    }

    /// The internal page's level; 0 for leaves.
    pub fn level(&self) -> u8 {
        self.r().level()
    }

    pub fn child(&self, i: usize) -> V3Result<ChildRef> {
        self.r().child(i)
    }

    /// Entry count under each child of an internal page.
    pub fn child_entries(&self) -> V3Result<&[u64]> {
        match &self.cols.body {
            Body::Internal { child_entries, .. } => Ok(child_entries),
            _ => Err(wrong_kind(self.cols.kind, "child entries")),
        }
    }

    /// Stored bytes of each child's subtree of an internal page.
    pub fn child_stored_bytes(&self) -> V3Result<&[u64]> {
        match &self.cols.body {
            Body::Internal { child_stored_bytes, .. } => Ok(child_stored_bytes),
            _ => Err(wrong_kind(self.cols.kind, "child stored bytes")),
        }
    }

    /// Stored page count of each child's subtree of an internal page.
    pub fn child_objects(&self) -> V3Result<&[u64]> {
        match &self.cols.body {
            Body::Internal { child_objects, .. } => Ok(child_objects),
            _ => Err(wrong_kind(self.cols.kind, "child objects")),
        }
    }

    pub fn node_record(&self, i: usize) -> V3Result<NodeRecord> {
        self.r().node_record(i)
    }

    /// The node records in `range`, decoding only those.
    pub fn node_records_in(&self, range: Range<usize>) -> V3Result<Vec<NodeRecord>> {
        self.r().node_records_in(range)
    }

    pub fn chunk_ref(&self, i: usize) -> V3Result<ChunkPayload> {
        self.r().chunk_ref(i)
    }

    pub fn delta_put(&self, i: usize) -> V3Result<bool> {
        self.r().delta_put(i)
    }

    pub fn record_value(&self, i: usize) -> V3Result<&[u8]> {
        self.r().record_value(i)
    }

    /// The keys and refs of the chunk-refs entries in `range`, decoding only the
    /// refs blocks that hold them.
    pub fn chunk_refs_in(
        &self,
        range: Range<usize>,
    ) -> V3Result<Vec<(Vec<u8>, ChunkPayload)>> {
        self.r().chunk_refs_in(range)
    }

    /// The whole leaf, for copy-on-write.
    pub fn entries(&self) -> V3Result<LeafEntries> {
        self.r().entries()
    }

    /// Calls `f` with every chunk object the page's refs point at, native chunks and
    /// Icechunk 2 chunks: a node leaf's refs stored in records, or a chunk-refs
    /// leaf's.
    pub fn for_each_stored_chunk(&self, f: impl FnMut(StoredChunk<'_>)) -> V3Result<()> {
        match &self.cols.body {
            Body::Node(n) => self.r().refs_view(&n.refs).for_each_stored(f),
            Body::ChunkRefs(refs) => self.r().refs_view(refs).for_each_stored(f),
            _ => Err(wrong_kind(self.cols.kind, "chunk refs")),
        }
    }

    /// The ids of an internal page's children, in key order, without their keys.
    pub fn child_ids(&self) -> V3Result<impl Iterator<Item = PageId> + '_> {
        let Body::Internal { children, .. } = &self.cols.body else {
            return Err(wrong_kind(self.cols.kind, "child ids"));
        };
        // `parse_internal` checked that the column holds whole ids.
        Ok(self.buf[children.clone()]
            .as_chunks::<12>()
            .0
            .iter()
            .map(|id| PageId::new(*id)))
    }
}

// Snapshot

#[derive(Clone, Debug, PartialEq)]
pub struct TreeRootData {
    pub height: u8,
    pub root: LeafOrInternal,
    pub entry_count: u64,
    pub object_count: u64,
    pub stored_bytes: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum LeafOrInternal {
    Leaf(LeafEntries),
    Internal { level: u8, children: Vec<ChildRef> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotKind {
    Commit,
    Maintenance,
}

pub const BTREE_KIND: &str = "btree";
pub const BTREE_KIND_VERSION: u8 = 1;

#[derive(Clone, Debug, PartialEq)]
pub struct IndexDefData {
    pub id: IndexId,
    pub name: String,
    pub kind: String,
    pub kind_version: u8,
    /// JSON; its schema is set by `(kind, kind_version)`.
    pub definition: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BTreeDeltaData {
    pub id: PageId,
    pub tier: u8,
    pub tree: TreeRootData,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub puts: u64,
    pub tombstones: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BTreeIndexData {
    pub tree: TreeRootData,
    /// Oldest first.
    pub deltas: Vec<BTreeDeltaData>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum IndexData {
    BTree(BTreeIndexData),
    /// An index of a kind or kind version this client doesn't know; its data is not decoded.
    Unsupported,
}

impl IndexData {
    pub fn btree(&self) -> Option<&BTreeIndexData> {
        match self {
            IndexData::BTree(b) => Some(b),
            IndexData::Unsupported => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct IndexEntryData {
    pub def: IndexDefData,
    pub data: IndexData,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SnapshotData {
    pub id: SnapshotId,
    /// Stored in µs; `encode_snapshot` rejects sub-µs precision.
    pub flushed_at: DateTime<Utc>,
    pub message: String,
    /// Property names and their JSON-encoded values.
    pub metadata: Vec<(String, Vec<u8>)>,
    pub kind: SnapshotKind,
    pub generation: u64,
    /// See `Snapshot.parent_id` in v3.fbs.
    pub parent_id: Option<SnapshotId>,
    pub nodes: TreeRootData,
    pub chunk_refs: TreeRootData,
    /// By index id.
    pub indexes: Vec<IndexEntryData>,
}

fn write_index_def<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    d: &IndexDefData,
) -> V3Result<WIPOffset<fb::IndexDef<'a>>> {
    if d.kind_version == 0 {
        return Err(V3Error::Invalid(format!("index {:?}: kind version 0", d.name)));
    }
    let args = fb::IndexDefArgs {
        id: Some(&fb::IndexId20(d.id.0)),
        name: Some(fbb.create_string(&d.name)),
        kind: Some(fbb.create_string(&d.kind)),
        kind_version: d.kind_version,
        definition: Some(fbb.create_vector(&d.definition)),
    };
    Ok(fb::IndexDef::create(fbb, &args))
}

fn read_index_def(d: fb::IndexDef<'_>) -> V3Result<IndexDefData> {
    if d.kind_version() == 0 {
        return Err(malformed(format!("index {:?}: kind version 0", d.name())));
    }
    Ok(IndexDefData {
        id: IndexId(d.id().0),
        name: d.name().to_string(),
        kind: d.kind().to_string(),
        kind_version: d.kind_version(),
        definition: d.definition().bytes().to_vec(),
    })
}

fn check_ascending<'a>(
    ids: impl Iterator<Item = &'a IndexId>,
    what: &str,
    err: fn(String) -> V3Error,
) -> V3Result<()> {
    let ids: Vec<_> = ids.collect();
    if let Some(w) = ids.windows(2).find(|w| w[0] >= w[1]) {
        return Err(err(format!("{what}: index id {:?} after {:?}", w[1], w[0])));
    }
    Ok(())
}

pub(super) fn write_tree_root<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    t: &TreeRootData,
    leaf_kind: ObjectKind,
) -> V3Result<WIPOffset<fb::TreeRoot<'a>>> {
    let (root_type, root) = match &t.root {
        LeafOrInternal::Leaf(entries) if t.height == 0 && entries.kind() == leaf_kind => {
            write_leaf(fbb, entries)?
        }
        LeafOrInternal::Internal { level, children } if *level == t.height => (
            fb::Page::InternalPage,
            write_internal(fbb, *level, children)?.as_union_value(),
        ),
        _ => {
            return Err(V3Error::Invalid(format!(
                "tree root of height {} is not a {leaf_kind:?} tree root",
                t.height
            )));
        }
    };
    Ok(fb::TreeRoot::create(
        fbb,
        &fb::TreeRootArgs {
            height: t.height,
            root_type,
            root: Some(root),
            entry_count: t.entry_count,
            object_count: t.object_count,
            stored_bytes: t.stored_bytes,
        },
    ))
}

pub(super) fn read_tree_root(
    base: &[u8],
    t: fb::TreeRoot<'_>,
    leaf_kind: ObjectKind,
) -> V3Result<TreeRootData> {
    let missing = || malformed("tree root without its page");
    let cols = match t.root_type() {
        fb::Page::NodeLeaf => {
            parse_node_leaf(base, t.root_as_node_leaf().ok_or_else(missing)?)?
        }
        fb::Page::ChunkRefsLeaf => {
            parse_chunk_refs_leaf(base, t.root_as_chunk_refs_leaf().ok_or_else(missing)?)?
        }
        fb::Page::BTreeLeaf => {
            parse_btree_leaf(base, t.root_as_btree_leaf().ok_or_else(missing)?)?
        }
        fb::Page::BTreeDeltaLeaf => parse_btree_delta_leaf(
            base,
            t.root_as_btree_delta_leaf().ok_or_else(missing)?,
        )?,
        fb::Page::InternalPage => {
            parse_internal(base, t.root_as_internal_page().ok_or_else(missing)?)?
        }
        fb::Page::RecordLeaf => {
            parse_record_leaf(base, t.root_as_record_leaf().ok_or_else(missing)?)?
        }
        p => return Err(malformed(format!("tree root page type {}", p.0))),
    };
    let page = PageRef { buf: base, cols: &cols };
    let root = match cols.kind {
        ObjectKind::Internal if page.level() == t.height() => {
            LeafOrInternal::Internal { level: page.level(), children: page.children()? }
        }
        k if k == leaf_kind && t.height() == 0 => LeafOrInternal::Leaf(page.entries()?),
        k => {
            return Err(malformed(format!(
                "{leaf_kind:?} tree root of height {} holds a {k:?} page",
                t.height()
            )));
        }
    };
    Ok(TreeRootData {
        height: t.height(),
        root,
        entry_count: t.entry_count(),
        object_count: t.object_count(),
        stored_bytes: t.stored_bytes(),
    })
}

fn write_btree_index<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    b: &BTreeIndexData,
) -> V3Result<WIPOffset<fb::BTreeIndex<'a>>> {
    let tree = write_tree_root(fbb, &b.tree, ObjectKind::BTreeLeaf)?;
    let deltas = b
        .deltas
        .iter()
        .map(|d| {
            let tree = write_tree_root(fbb, &d.tree, ObjectKind::BTreeDeltaLeaf)?;
            let args = fb::BTreeDeltaArgs {
                id: Some(&fb::ObjectId12(d.id.0)),
                tier: d.tier,
                tree: Some(tree),
                min_key: Some(fbb.create_vector(&d.min_key)),
                max_key: Some(fbb.create_vector(&d.max_key)),
                puts: d.puts,
                tombstones: d.tombstones,
            };
            Ok(fb::BTreeDelta::create(fbb, &args))
        })
        .collect::<V3Result<Vec<_>>>()?;
    let deltas = fbb.create_vector(&deltas);
    Ok(fb::BTreeIndex::create(
        fbb,
        &fb::BTreeIndexArgs { tree: Some(tree), deltas: Some(deltas) },
    ))
}

/// Decodes the data of an index whose `(kind, kind_version)` this client knows, and
/// nothing of the others.
fn read_index_data(
    base: &[u8],
    def: &IndexDefData,
    i: fb::Index<'_>,
) -> V3Result<IndexData> {
    if (def.kind.as_str(), def.kind_version) != (BTREE_KIND, BTREE_KIND_VERSION) {
        return Ok(IndexData::Unsupported);
    }
    match i.data_type() {
        fb::IndexData::BTreeIndex => {
            let b = i.data_as_btree_index().ok_or_else(|| {
                malformed(format!("index {:?} without its data", def.name))
            })?;
            let deltas = b
                .deltas()
                .map(|v| {
                    v.iter()
                        .map(|d| {
                            Ok(BTreeDeltaData {
                                id: PageId::new(d.id().0),
                                tier: d.tier(),
                                tree: read_tree_root(
                                    base,
                                    d.tree(),
                                    ObjectKind::BTreeDeltaLeaf,
                                )?,
                                min_key: bytes_of(d.min_key()).to_vec(),
                                max_key: bytes_of(d.max_key()).to_vec(),
                                puts: d.puts(),
                                tombstones: d.tombstones(),
                            })
                        })
                        .collect::<V3Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            Ok(IndexData::BTree(BTreeIndexData {
                tree: read_tree_root(base, b.tree(), ObjectKind::BTreeLeaf)?,
                deltas,
            }))
        }
        fb::IndexData::NONE => {
            Err(malformed(format!("index {:?} without its data", def.name)))
        }
        t => Err(malformed(format!(
            "index {:?} of kind {:?} version {} holds data type {}",
            def.name, def.kind, def.kind_version, t.0
        ))),
    }
}

/// `FlatBuffers` payload of a snapshot.
pub fn encode_snapshot(s: &SnapshotData) -> V3Result<Vec<u8>> {
    check_ascending(s.indexes.iter().map(|i| &i.def.id), "indexes", V3Error::Invalid)?;
    if !s.flushed_at.timestamp_subsec_nanos().is_multiple_of(1000) {
        return Err(V3Error::Invalid(format!(
            "flushed_at {} is not a whole number of µs",
            s.flushed_at
        )));
    }
    let flushed_at = u64::try_from(s.flushed_at.timestamp_micros()).map_err(|_| {
        V3Error::Invalid(format!("flushed_at {} before the epoch", s.flushed_at))
    })?;

    let mut fbb = FlatBufferBuilder::new();
    let message = fbb.create_string(&s.message);
    let metadata: Vec<_> = s
        .metadata
        .iter()
        .map(|(name, value)| {
            let args = fb::MetadataItemArgs {
                name: Some(fbb.create_string(name)),
                value: Some(fbb.create_vector(value)),
            };
            fb::MetadataItem::create(&mut fbb, &args)
        })
        .collect();
    let metadata = fbb.create_vector(&metadata);
    let nodes = write_tree_root(&mut fbb, &s.nodes, ObjectKind::NodeLeaf)?;
    let chunk_refs = write_tree_root(&mut fbb, &s.chunk_refs, ObjectKind::ChunkRefsLeaf)?;

    let indexes = s
        .indexes
        .iter()
        .map(|IndexEntryData { def, data }| {
            let (data_type, data) = match data {
                IndexData::BTree(b) => (
                    fb::IndexData::BTreeIndex,
                    write_btree_index(&mut fbb, b)?.as_union_value(),
                ),
                IndexData::Unsupported => {
                    return Err(V3Error::Invalid(format!(
                        "index {:?} of kind {:?} version {} has no data to write",
                        def.name, def.kind, def.kind_version
                    )));
                }
            };
            let def = write_index_def(&mut fbb, def)?;
            Ok(fb::Index::create(
                &mut fbb,
                &fb::IndexArgs { def: Some(def), data_type, data: Some(data) },
            ))
        })
        .collect::<V3Result<Vec<_>>>()?;
    let indexes = fbb.create_vector(&indexes);
    let parent_id = s.parent_id.as_ref().map(|p| fb::ObjectId12(p.0));

    let snapshot = fb::Snapshot::create(
        &mut fbb,
        &fb::SnapshotArgs {
            id: Some(&fb::ObjectId12(s.id.0)),
            flushed_at,
            message: Some(message),
            metadata: Some(metadata),
            kind: match s.kind {
                SnapshotKind::Commit => fb::SnapshotKind::Commit,
                SnapshotKind::Maintenance => fb::SnapshotKind::Maintenance,
            },
            generation: s.generation,
            nodes: Some(nodes),
            chunk_refs: Some(chunk_refs),
            indexes: Some(indexes),
            parent_id: parent_id.as_ref(),
        },
    );
    fbb.finish(snapshot, None);
    Ok(finished(&fbb))
}

pub fn decode_snapshot(payload: &[u8]) -> V3Result<SnapshotData> {
    let s = root::<fb::Snapshot<'_>>(payload)?;
    let flushed_at = i64::try_from(s.flushed_at())
        .ok()
        .and_then(DateTime::from_timestamp_micros)
        .ok_or_else(|| malformed(format!("flushed_at {}", s.flushed_at())))?;
    let metadata = s
        .metadata()
        .map(|m| {
            m.iter().map(|i| (i.name().to_string(), i.value().bytes().to_vec())).collect()
        })
        .unwrap_or_default();
    let kind = match s.kind() {
        fb::SnapshotKind::Commit => SnapshotKind::Commit,
        fb::SnapshotKind::Maintenance => SnapshotKind::Maintenance,
        k => return Err(malformed(format!("snapshot kind {}", k.0))),
    };
    let indexes = s
        .indexes()
        .map(|v| {
            v.iter()
                .map(|i| {
                    let def = read_index_def(i.def())?;
                    let data = read_index_data(payload, &def, i)?;
                    Ok(IndexEntryData { def, data })
                })
                .collect::<V3Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    check_ascending(indexes.iter().map(|i| &i.def.id), "indexes", V3Error::Malformed)?;
    Ok(SnapshotData {
        id: SnapshotId::new(s.id().0),
        flushed_at,
        message: s.message().to_string(),
        metadata,
        kind,
        generation: s.generation(),
        parent_id: s.parent_id().map(|p| SnapshotId::new(p.0)),
        nodes: read_tree_root(payload, s.nodes(), ObjectKind::NodeLeaf)?,
        chunk_refs: read_tree_root(payload, s.chunk_refs(), ObjectKind::ChunkRefsLeaf)?,
        indexes,
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use icechunk_types::ETag;

    use super::*;
    use crate::{
        ChunkId, Path,
        manifest::{
            ChunkRef, NativeChunkRef, SecondsSinceEpoch, VirtualChunkLocation,
            VirtualChunkRef,
        },
        snapshot::{ArrayShape, DimensionName},
        v3::{
            fields::split_doc,
            ids::CommitStamp,
            keys::{chunk_refs_key, node_key},
            record::ArrayMeta,
        },
    };

    const CAP: usize = 1 << 30;

    fn native(seq: u64) -> ChunkPayload {
        ChunkPayload::Native(NativeChunkRef {
            writer: WriterId([seq as u8 % 3; 16]),
            seq,
            offset: seq * 100,
            length: 100,
        })
    }

    fn virt(offset: u64, checksum: Option<Checksum>) -> ChunkPayload {
        ChunkPayload::Virtual(VirtualChunkRef {
            location: VirtualChunkLocation::from_url("s3://bucket/granule.nc").unwrap(),
            offset,
            length: 50,
            checksum,
        })
    }

    fn inline(b: &'static [u8]) -> ChunkPayload {
        ChunkPayload::Inline(Bytes::from_static(b))
    }

    fn record(path: &str, id: u8, json: &str, body: RecordBody) -> NodeRecord {
        NodeRecord {
            key: node_key(&Path::new(path).unwrap()),
            id: NodeId::new([id; NODE_ID_LEN]),
            doc: split_doc(json.as_bytes()).unwrap(),
            body,
        }
    }

    fn array(shape: &[(u64, u32)], refs: RecordRefs) -> RecordBody {
        RecordBody::Array(ArrayMeta {
            shape: ArrayShape::new(shape.iter().copied()).unwrap(),
            dimension_names: None,
            key_order: None,
            refs_stamp: Some(CommitStamp::new(3, 42).unwrap()),
            refs,
        })
    }

    const ARRAY_JSON: &str = r#"{"zarr_format":3,"node_type":"array","shape":[4],"attributes":{"band":"B01"}}"#;

    /// A group, a dense 2-d array of inline, native and virtual refs, a sparse 3-d
    /// array and an in-tree array with dimension names, sorted by key.
    fn node_records() -> Vec<NodeRecord> {
        let etag = Some(Checksum::ETag(ETag("abc".into())));
        let modified = Some(Checksum::LastModified(SecondsSinceEpoch(1_700_000_000)));
        let dense = RecordRefs::Dense(vec![
            inline(b"x"),
            native(1),
            virt(0, etag),
            virt(50, modified),
            native(2),
            virt(1000, None),
        ]);
        let sparse = RecordRefs::Sparse(vec![
            (vec![0, 0, 1], native(5)),
            (vec![0, 2, 0], inline(b"yz")),
            (vec![3, 1, 1], native(6)),
        ]);
        let mut in_tree = array(&[(100, 10), (7, 1)], RecordRefs::InTree);
        if let RecordBody::Array(m) = &mut in_tree {
            m.dimension_names = Some(vec![
                DimensionName::Name("time".into()),
                DimensionName::NotSpecified,
            ]);
            m.refs_stamp = None;
        }
        let mut records = vec![
            record("/", 1, r#"{"zarr_format":3,"node_type":"group"}"#, RecordBody::Group),
            record("/dense", 2, ARRAY_JSON, array(&[(6, 2), (9, 3)], dense)),
            record("/g/sparse", 3, ARRAY_JSON, array(&[(8, 4), (6, 3), (4, 2)], sparse)),
            record("/in_tree", 4, ARRAY_JSON, in_tree),
            record(
                "/g",
                5,
                r#"{"zarr_format":3,"node_type":"group"}"#,
                RecordBody::Group,
            ),
        ];
        records.sort_by(|a, b| a.key.cmp(&b.key));
        records
    }

    fn round_trip(entries: &LeafEntries) -> Page {
        let payload = build_leaf(entries).unwrap();
        let object = encode_object(entries.kind(), &payload, 3).unwrap();
        let decoded = decode_object(entries.kind(), &object, CAP).unwrap();
        assert_eq!(decoded, payload);
        let page = Page::decode(entries.kind(), decoded).unwrap();
        assert_eq!(page.kind(), entries.kind());
        assert_eq!(page.len(), entries.len());
        assert_eq!(page.decoded_len(), payload.len());
        assert_eq!(page.level(), 0);
        assert_eq!(&page.entries().unwrap(), entries);
        page
    }

    #[test]
    fn node_leaf_round_trip() {
        let records = node_records();
        let page = round_trip(&LeafEntries::Node(records.clone()));
        let keys = page.keys().unwrap();
        for (i, r) in records.iter().enumerate() {
            assert_eq!(&page.node_record(i).unwrap(), r);
            assert_eq!(keys.get(i).unwrap(), r.key);
        }
        assert!(page.node_record(records.len()).is_err());
        assert!(page.chunk_ref(0).is_err());
        assert!(page.child(0).is_err());

        let at =
            records.iter().position(|r| r.path().unwrap().to_string() == "/g/sparse");
        let sparse = page.node_record(at.unwrap()).unwrap();
        assert_eq!(sparse.path().unwrap(), Path::new("/g/sparse").unwrap());
        assert_eq!(sparse.node_type(), crate::NodeType::Array);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&sparse.zarr_json()).unwrap(),
            serde_json::from_str::<serde_json::Value>(ARRAY_JSON).unwrap()
        );
    }

    #[test]
    fn node_leaf_rejects_bad_records() {
        let mut records = node_records();
        records.swap(0, 1);
        assert!(build_leaf(&LeafEntries::Node(records)).is_err());
        let wrong_grid = RecordRefs::Dense(vec![native(1)]);
        let records = vec![record("/a", 1, ARRAY_JSON, array(&[(6, 2)], wrong_grid))];
        assert!(build_leaf(&LeafEntries::Node(records)).is_err());
    }

    #[test]
    fn empty_leaves_round_trip() {
        round_trip(&LeafEntries::Node(vec![]));
        round_trip(&LeafEntries::ChunkRefs(vec![]));
        round_trip(&LeafEntries::BTree(vec![]));
        round_trip(&LeafEntries::BTreeDelta(vec![]));
    }

    fn chunk_refs(n: u32) -> Vec<(Vec<u8>, ChunkPayload)> {
        let id = NodeId::new([7; NODE_ID_LEN]);
        (0..n)
            .map(|i| {
                let payload = match i % 3 {
                    0 => native(i.into()),
                    1 => virt(u64::from(i) * 50, None),
                    _ => inline(b"inline"),
                };
                (chunk_refs_key(&id, &[i / 8, i % 8], None).unwrap(), payload)
            })
            .collect()
    }

    #[test]
    fn chunk_refs_leaf_round_trip() {
        let entries = chunk_refs(40);
        let page = round_trip(&LeafEntries::ChunkRefs(entries.clone()));
        for (i, (k, p)) in entries.iter().enumerate() {
            assert_eq!(&page.chunk_ref(i).unwrap(), p);
            assert_eq!(&page.keys().unwrap().get(i).unwrap(), k);
        }
        assert!(page.chunk_ref(40).is_err());
        assert!(page.node_record(0).is_err());
        for range in [0..0, 0..40, 0..1, 3..16, 15..17, 16..32, 17..39, 39..40, 5..33] {
            assert_eq!(page.chunk_refs_in(range.clone()).unwrap(), entries[range]);
        }
        assert!(page.chunk_refs_in(30..41).is_err());
    }

    const CHUNK_REFS_LEAF_SHA256: &str =
        "909122204eaac15f6424d7f1d59a7298dadd991cc465ec878c1c005fa5cb8acc";
    const NODE_LEAF_SHA256: &str =
        "d480a2687eb7e745dc419543347aaa2f8c352cf9e4e59beea14adbf217017797";

    fn sha256_hex(bytes: &[u8]) -> String {
        use sha2::{Digest as _, Sha256};
        Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Leaves without Icechunk 2 chunk refs have the bytes the writer made before
    /// `PackedRefs` got `v2_chunk_pos` and `v2_chunk_ids`.
    #[test]
    fn leaves_without_v2_chunks_keep_their_bytes() {
        let refs = build_leaf(&LeafEntries::ChunkRefs(chunk_refs(40))).unwrap();
        let nodes = build_leaf(&LeafEntries::Node(node_records())).unwrap();
        assert_eq!(sha256_hex(&refs), CHUNK_REFS_LEAF_SHA256);
        assert_eq!(sha256_hex(&nodes), NODE_LEAF_SHA256);
    }

    #[test]
    fn btree_and_btree_delta_leaves_round_trip() {
        let keys: Vec<Vec<u8>> = (0..37u32).map(|i| i.to_be_bytes().to_vec()).collect();
        let page = round_trip(&LeafEntries::BTree(keys.clone()));
        assert_eq!(page.keys().unwrap().get(20).unwrap(), keys[20]);
        assert!(page.delta_put(0).is_err());

        let delta: Vec<(Vec<u8>, bool)> =
            keys.into_iter().enumerate().map(|(i, k)| (k, i % 3 != 1)).collect();
        let page = round_trip(&LeafEntries::BTreeDelta(delta.clone()));
        for (i, (_, put)) in delta.iter().enumerate() {
            assert_eq!(page.delta_put(i).unwrap(), *put);
        }
        assert!(page.delta_put(delta.len()).is_err());
    }

    fn records() -> Vec<(Vec<u8>, Vec<u8>)> {
        vec![
            (b"a".to_vec(), b"first value".to_vec()),
            (b"ab".to_vec(), Vec::new()),
            (b"b".to_vec(), vec![7; 300]),
        ]
    }

    #[test]
    fn record_leaves_round_trip() {
        let records = records();
        let page = round_trip(&LeafEntries::Record(records.clone()));
        let keys = page.keys().unwrap();
        for (i, (k, v)) in records.iter().enumerate() {
            assert_eq!(page.record_value(i).unwrap(), v.as_slice());
            assert_eq!(keys.find(k).unwrap(), Some(i));
        }
        assert_eq!(keys.find(b"aa").unwrap(), None);
        assert!(page.record_value(records.len()).is_err());
        assert!(page.delta_put(0).is_err());
        round_trip(&LeafEntries::Record(vec![]));
    }

    fn raw_record_leaf(keys: &[&[u8]], values: &[u8], value_ends: &[u32]) -> Vec<u8> {
        let mut fbb = FlatBufferBuilder::new();
        let keys = write_keys(&mut fbb, keys.iter().copied()).unwrap();
        let values = fbb.create_vector(values);
        let value_ends = fbb.create_vector(value_ends);
        let leaf = fb::RecordLeaf::create(
            &mut fbb,
            &fb::RecordLeafArgs {
                keys: Some(keys),
                values: Some(values),
                value_ends: Some(value_ends),
            },
        );
        fbb.finish(leaf, None);
        finished(&fbb)
    }

    #[test]
    fn record_leaves_with_bad_value_ends_are_malformed() {
        let keys: [&[u8]; 3] = [b"a", b"b", b"c"];
        Page::decode(ObjectKind::RecordLeaf, raw_record_leaf(&keys, b"xyz", &[1, 1, 3]))
            .unwrap();
        for (values, ends) in [
            (b"xyz".as_slice(), [1u32, 3].as_slice()),
            (b"xyz", &[2, 1, 3]),
            (b"xyz", &[1, 2, 2]),
            (b"xyz", &[1, 2, 4]),
        ] {
            let err = Page::decode(
                ObjectKind::RecordLeaf,
                raw_record_leaf(&keys, values, ends),
            )
            .unwrap_err();
            assert!(matches!(err, V3Error::Malformed(_)), "{ends:?}: {err:?}");
        }
        let err = Page::decode(ObjectKind::RecordLeaf, raw_record_leaf(&[], b"x", &[]))
            .unwrap_err();
        assert!(matches!(err, V3Error::Malformed(_)), "{err:?}");
    }

    #[test]
    fn record_leaf_objects_carry_their_file_type() {
        let payload = build_leaf(&LeafEntries::Record(records())).unwrap();
        let object = encode_object(ObjectKind::RecordLeaf, &payload, 3).unwrap();
        let header = parse_file_header(&object).unwrap();
        assert_eq!(header.file_type as u8, 13);
        assert_eq!(FileTypeBin::try_from(13), Ok(FileTypeBin::V3RecordLeaf));
        assert_eq!(decode_object(ObjectKind::RecordLeaf, &object, CAP).unwrap(), payload);
        assert!(decode_object(ObjectKind::BTreeDeltaLeaf, &object, CAP).is_err());
    }

    #[test]
    fn objects_of_another_spec_version_are_unsupported() {
        use crate::format_constants::ICECHUNK_SPEC_VERSION_OFFSET;
        let payload = build_leaf(&LeafEntries::Record(records())).unwrap();
        let object = encode_object(ObjectKind::RecordLeaf, &payload, 3).unwrap();
        for found in [1u8, 2, 9] {
            let mut altered = object.clone();
            altered[ICECHUNK_SPEC_VERSION_OFFSET] = found;
            assert_eq!(
                decode_object(ObjectKind::RecordLeaf, &altered, CAP),
                Err(V3Error::UnsupportedSpecVersion { found })
            );
        }
    }

    fn children(n: u8) -> Vec<ChildRef> {
        (0..n)
            .map(|i| ChildRef {
                first_key: vec![i, 0, i],
                id: PageId::new([i; 12]),
                entries: 1000 + u64::from(i),
                stored_bytes: 4000 + u64::from(i),
                objects: 1 + u64::from(i),
            })
            .collect()
    }

    fn natives_of(entries: &LeafEntries) -> Vec<(WriterId, u64)> {
        let mut out = Vec::new();
        entries.for_each_stored_chunk(|chunk| {
            if let StoredChunk::Native { writer, seq } = chunk {
                out.push((*writer, seq));
            }
        });
        out
    }

    fn natives_in(page: &Page) -> V3Result<Vec<(WriterId, u64)>> {
        let mut out = Vec::new();
        page.for_each_stored_chunk(|chunk| {
            if let StoredChunk::Native { writer, seq } = chunk {
                out.push((*writer, seq));
            }
        })?;
        Ok(out)
    }

    #[test]
    fn native_refs_of_leaves() {
        // `native(seq)` uses this writer
        let writer = |seq: u64| WriterId([seq as u8 % 3; 16]);

        // a node leaf holds the refs its records store: dense 1 and 2, sparse 5 and 6
        let nodes = LeafEntries::Node(node_records());
        let mut expected: Vec<_> = [1, 2, 5, 6].map(|seq| (writer(seq), seq)).to_vec();
        expected.sort();
        let mut embedded = natives_of(&nodes);
        embedded.sort();
        assert_eq!(embedded, expected);
        let mut stored = natives_in(&round_trip(&nodes)).unwrap();
        stored.sort();
        assert_eq!(stored, expected);

        // a chunk-refs leaf: every third ref of `chunk_refs` is native, in key order
        let refs = LeafEntries::ChunkRefs(chunk_refs(40));
        let expected: Vec<_> = (0..40).step_by(3).map(|seq| (writer(seq), seq)).collect();
        assert_eq!(natives_of(&refs), expected);
        assert_eq!(natives_in(&round_trip(&refs)).unwrap(), expected);

        // index leaves hold none
        let btree = LeafEntries::BTree(vec![]);
        assert!(natives_of(&btree).is_empty());
        assert!(natives_in(&round_trip(&btree)).is_err());
    }

    fn v2_chunk(i: u32) -> ChunkPayload {
        ChunkPayload::Ref(ChunkRef {
            id: ChunkId::new([i as u8; 12]),
            offset: u64::from(i) * 7,
            length: 1000 + u64::from(i),
        })
    }

    /// Like `chunk_refs`, with every fourth ref an Icechunk 2 chunk.
    fn chunk_refs_with_v2(n: u32) -> Vec<(Vec<u8>, ChunkPayload)> {
        let id = NodeId::new([7; NODE_ID_LEN]);
        (0..n)
            .map(|i| {
                let payload = match i % 4 {
                    0 => native(i.into()),
                    1 => virt(u64::from(i) * 50, None),
                    2 => inline(b"inline"),
                    _ => v2_chunk(i),
                };
                (chunk_refs_key(&id, &[i / 8, i % 8], None).unwrap(), payload)
            })
            .collect()
    }

    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum Stored {
        Native(WriterId, u64),
        V2(ChunkId),
    }

    fn owned(chunk: StoredChunk<'_>) -> Stored {
        match chunk {
            StoredChunk::Native { writer, seq } => Stored::Native(*writer, seq),
            StoredChunk::V2(id) => Stored::V2(id),
        }
    }

    fn stored_of(entries: &LeafEntries) -> Vec<Stored> {
        let mut out = Vec::new();
        entries.for_each_stored_chunk(|chunk| out.push(owned(chunk)));
        out
    }

    fn stored_in(page: &Page) -> V3Result<Vec<Stored>> {
        let mut out = Vec::new();
        page.for_each_stored_chunk(|chunk| out.push(owned(chunk)))?;
        Ok(out)
    }

    #[test]
    fn v2_chunk_refs_round_trip_in_leaves() {
        // a chunk-refs leaf: three blocks, the four kinds in each
        let entries = chunk_refs_with_v2(40);
        let leaf = LeafEntries::ChunkRefs(entries.clone());
        let page = round_trip(&leaf);
        for (i, (_, p)) in entries.iter().enumerate() {
            assert_eq!(&page.chunk_ref(i).unwrap(), p);
        }
        for range in [0..40, 3..16, 15..17, 17..39] {
            assert_eq!(page.chunk_refs_in(range.clone()).unwrap(), entries[range]);
        }
        let expected: Vec<Stored> = (0..40u32)
            .filter_map(|i| match i % 4 {
                0 => Some(Stored::Native(WriterId([i as u8 % 3; 16]), i.into())),
                3 => Some(Stored::V2(ChunkId::new([i as u8; 12]))),
                _ => None,
            })
            .collect();
        assert_eq!(stored_of(&leaf), expected);
        assert_eq!(stored_in(&page).unwrap(), expected);
        // the native walk skips the Icechunk 2 chunks
        let natives: Vec<_> = (0..40u64)
            .step_by(4)
            .map(|seq| (WriterId([seq as u8 % 3; 16]), seq))
            .collect();
        assert_eq!(natives_of(&leaf), natives);
        assert_eq!(natives_in(&page).unwrap(), natives);

        // a leaf of Icechunk 2 chunks only
        let only: Vec<_> =
            entries.iter().map(|(k, _)| k.clone()).zip((0..).map(v2_chunk)).collect();
        let page = round_trip(&LeafEntries::ChunkRefs(only));
        assert_eq!(stored_in(&page).unwrap().len(), 40);
        assert!(natives_in(&page).unwrap().is_empty());

        // a node leaf: refs stored in records, dense and sparse
        let mut records = node_records();
        for record in &mut records {
            let RecordBody::Array(meta) = &mut record.body else { continue };
            match &mut meta.refs {
                RecordRefs::Dense(refs) => {
                    refs[0] = v2_chunk(1);
                    refs[4] = v2_chunk(2);
                }
                RecordRefs::Sparse(refs) => refs[1].1 = v2_chunk(3),
                RecordRefs::InTree => {}
            }
        }
        let nodes = LeafEntries::Node(records);
        let page = round_trip(&nodes);
        // dense: v2 1, native 1, v2 2. sparse: native 5, v2 3, native 6
        let mut expected = vec![
            Stored::V2(ChunkId::new([1; 12])),
            Stored::Native(WriterId([1; 16]), 1),
            Stored::V2(ChunkId::new([2; 12])),
            Stored::Native(WriterId([2; 16]), 5),
            Stored::V2(ChunkId::new([3; 12])),
            Stored::Native(WriterId([0; 16]), 6),
        ];
        expected.sort();
        let (mut embedded, mut stored) = (stored_of(&nodes), stored_in(&page).unwrap());
        embedded.sort();
        stored.sort();
        assert_eq!(embedded, expected);
        assert_eq!(stored, expected);

        // index leaves hold no chunk refs
        let btree = LeafEntries::BTree(vec![]);
        assert!(stored_of(&btree).is_empty());
        assert!(stored_in(&round_trip(&btree)).is_err());
    }

    #[test]
    fn child_ids_of_internal_pages() {
        let kids = children(5);
        let page = Page::decode(ObjectKind::Internal, build_internal(2, &kids).unwrap())
            .unwrap();
        let ids: Vec<PageId> = page.child_ids().unwrap().collect();
        assert_eq!(ids, kids.iter().map(|c| c.id.clone()).collect::<Vec<_>>());
        assert!(natives_in(&page).is_err());
        assert!(round_trip(&LeafEntries::ChunkRefs(chunk_refs(3))).child_ids().is_err());
    }

    #[test]
    fn internal_pages_keep_child_sizes() {
        let children = vec![
            ChildRef {
                first_key: b"a".to_vec(),
                id: PageId::random(),
                entries: 3,
                stored_bytes: 700,
                objects: 1,
            },
            ChildRef {
                first_key: b"m".to_vec(),
                id: PageId::random(),
                entries: 9,
                stored_bytes: 2_100,
                objects: 4,
            },
        ];
        let page =
            Page::decode(ObjectKind::Internal, build_internal(2, &children).unwrap())
                .unwrap();
        assert_eq!(page.child(1).unwrap(), children[1]);
        assert_eq!(page.child_stored_bytes().unwrap(), &[700, 2_100]);
        assert_eq!(page.child_objects().unwrap(), &[1, 4]);
    }

    #[test]
    fn internal_pages_without_child_sizes_are_malformed() {
        let mut fbb = FlatBufferBuilder::new();
        let keys = write_keys(&mut fbb, [b"a".as_slice()]).unwrap();
        let ids = fbb.create_vector(&[fb::ObjectId12(PageId::random().0)]);
        let entries = fbb.create_vector(&[1u64]);
        let page = fb::InternalPage::create(
            &mut fbb,
            &fb::InternalPageArgs {
                level: 1,
                keys: Some(keys),
                children: Some(ids),
                child_entries: Some(entries),
                child_stored_bytes: None,
                child_objects: None,
            },
        );
        fbb.finish(page, None);
        let err = Page::decode(ObjectKind::Internal, finished(&fbb)).unwrap_err();
        assert!(matches!(err, V3Error::Malformed(_)), "{err:?}");
    }

    #[test]
    fn internal_page_round_trip() {
        let children = children(20);
        let payload = build_internal(2, &children).unwrap();
        let object = encode_object(ObjectKind::Internal, &payload, 3).unwrap();
        let page = Page::decode(
            ObjectKind::Internal,
            decode_object(ObjectKind::Internal, &object, CAP).unwrap(),
        )
        .unwrap();
        assert_eq!(page.level(), 2);
        assert_eq!(page.len(), 20);
        for (i, c) in children.iter().enumerate() {
            assert_eq!(&page.child(i).unwrap(), c);
        }
        assert!(page.child(20).is_err());
        assert!(page.entries().is_err());
        assert!(build_internal(0, &children).is_err());
        assert!(build_internal(1, &[]).is_err());
    }

    #[test]
    fn decode_object_rejects_bad_objects() {
        let payload = build_leaf(&LeafEntries::ChunkRefs(chunk_refs(40))).unwrap();
        let object = encode_object(ObjectKind::ChunkRefsLeaf, &payload, 3).unwrap();
        decode_object(ObjectKind::ChunkRefsLeaf, &object, CAP).unwrap();

        assert!(decode_object(ObjectKind::NodeLeaf, &object, CAP).is_err());
        assert!(
            decode_object(ObjectKind::ChunkRefsLeaf, &object, payload.len() - 1).is_err()
        );
        decode_object(ObjectKind::ChunkRefsLeaf, &object, payload.len()).unwrap();

        // Inside the compressed blocks, and in the trailing content checksum.
        for at in [
            ICECHUNK_FILE_HEADER_LEN + (object.len() - ICECHUNK_FILE_HEADER_LEN) / 2,
            object.len() - 1,
        ] {
            let mut flipped = object.clone();
            flipped[at] ^= 0x10;
            assert!(decode_object(ObjectKind::ChunkRefsLeaf, &flipped, CAP).is_err());
        }

        let mut trailing = object.clone();
        trailing.push(0);
        assert!(decode_object(ObjectKind::ChunkRefsLeaf, &trailing, CAP).is_err());
        assert!(
            decode_object(ObjectKind::ChunkRefsLeaf, &object[..object.len() - 1], CAP)
                .is_err()
        );

        // An Icechunk 2 frame records no checksum.
        let ic2 = crate::envelope::compress_with_header(
            &payload,
            SpecVersionBin::V3,
            FileTypeBin::V3ChunkRefsLeaf,
            3,
        )
        .unwrap();
        assert!(decode_object(ObjectKind::ChunkRefsLeaf, &ic2, CAP).is_err());

        let mut v2 = object.clone();
        v2[crate::format_constants::ICECHUNK_SPEC_VERSION_OFFSET] =
            SpecVersionBin::V2 as u8;
        assert!(decode_object(ObjectKind::ChunkRefsLeaf, &v2, CAP).is_err());
    }

    #[test]
    fn page_decode_rejects_another_kind() {
        let payload = build_leaf(&LeafEntries::BTree(vec![b"a".to_vec()])).unwrap();
        assert!(Page::decode(ObjectKind::Snapshot, payload.clone()).is_err());
        assert!(Page::decode(ObjectKind::Internal, payload).is_err());
    }

    fn tree(height: u8, root: LeafOrInternal) -> TreeRootData {
        TreeRootData {
            height,
            root,
            entry_count: 77,
            object_count: 5,
            stored_bytes: 9000,
        }
    }

    fn snapshot() -> SnapshotData {
        let stamp = CommitStamp::new(9, 1).unwrap();
        let index_def = |counter: u32, name: &str, value_type: &str| IndexDefData {
            id: IndexId::new(&stamp, counter),
            name: name.into(),
            kind: BTREE_KIND.into(),
            kind_version: BTREE_KIND_VERSION,
            definition: serde_json::to_vec(&serde_json::json!({
                "value_type": value_type,
                "where": {"path_glob": "/**"},
                "pipeline": {"selector": {"attr": "/datetime"}},
                "strict": counter == 0,
            }))
            .unwrap(),
        };
        let delta = |root| BTreeDeltaData {
            id: PageId::new([8; 12]),
            tier: 1,
            tree: tree(0, root),
            min_key: b"a".to_vec(),
            max_key: b"z".to_vec(),
            puts: 3,
            tombstones: 1,
        };
        snapshot_with(vec![
            IndexEntryData {
                def: index_def(0, "datetime", "timestamp"),
                data: IndexData::BTree(BTreeIndexData {
                    tree: tree(
                        0,
                        LeafOrInternal::Leaf(LeafEntries::BTree(vec![b"k".to_vec()])),
                    ),
                    deltas: vec![delta(LeafOrInternal::Leaf(LeafEntries::BTreeDelta(
                        vec![(b"a".to_vec(), true), (b"z".to_vec(), false)],
                    )))],
                }),
            },
            IndexEntryData {
                def: index_def(1, "cloud", "float64"),
                data: IndexData::BTree(BTreeIndexData {
                    tree: tree(
                        2,
                        LeafOrInternal::Internal { level: 2, children: children(2) },
                    ),
                    deltas: vec![delta(LeafOrInternal::Leaf(LeafEntries::BTreeDelta(
                        vec![],
                    )))],
                }),
            },
        ])
    }

    fn snapshot_with(indexes: Vec<IndexEntryData>) -> SnapshotData {
        SnapshotData {
            id: SnapshotId::new([4; 12]),
            flushed_at: DateTime::from_timestamp_micros(1_762_600_000_123_456).unwrap(),
            message: "a commit".into(),
            metadata: vec![
                ("author".into(), br#""seba""#.to_vec()),
                ("n".into(), b"42".to_vec()),
            ],
            kind: SnapshotKind::Maintenance,
            generation: 9,
            parent_id: None,
            nodes: tree(0, LeafOrInternal::Leaf(LeafEntries::Node(node_records()))),
            chunk_refs: tree(
                1,
                LeafOrInternal::Internal { level: 1, children: children(3) },
            ),
            indexes,
        }
    }

    /// The fixture's first index definition under id `n`.
    fn index_def(n: u32) -> IndexDefData {
        let stamp = CommitStamp::new(9, 1).unwrap();
        IndexDefData {
            id: IndexId::new(&stamp, n),
            name: format!("index{n}"),
            ..snapshot().indexes[0].def.clone()
        }
    }

    fn index_tree(keys: &[&str]) -> TreeRootData {
        let keys = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
        tree(0, LeafOrInternal::Leaf(LeafEntries::BTree(keys)))
    }

    fn delta(tier: u8, keys: &[&str]) -> BTreeDeltaData {
        let entries = keys.iter().map(|k| (k.as_bytes().to_vec(), true)).collect();
        BTreeDeltaData {
            id: PageId::random(),
            tier,
            tree: tree(0, LeafOrInternal::Leaf(LeafEntries::BTreeDelta(entries))),
            min_key: keys.first().map(|k| k.as_bytes().to_vec()).unwrap_or_default(),
            max_key: keys.last().map(|k| k.as_bytes().to_vec()).unwrap_or_default(),
            puts: keys.len() as u64,
            tombstones: 0,
        }
    }

    #[icechunk_macros::test]
    fn snapshot_round_trips_per_index_deltas() -> V3Result<()> {
        let s = snapshot_with(vec![
            IndexEntryData {
                def: index_def(1),
                data: IndexData::BTree(BTreeIndexData {
                    tree: index_tree(&["a", "b"]),
                    deltas: vec![],
                }),
            },
            IndexEntryData {
                def: index_def(2),
                data: IndexData::BTree(BTreeIndexData {
                    tree: index_tree(&["c"]),
                    deltas: vec![delta(1, &["d", "e"]), delta(0, &["f"])],
                }),
            },
        ]);
        let back = decode_snapshot(&encode_snapshot(&s)?)?;
        assert_eq!(back, s);
        let d = back.indexes[1].data.btree().expect("btree");
        assert_eq!(d.deltas.iter().map(|d| d.tier).collect::<Vec<_>>(), [1, 0]);
        Ok(())
    }

    fn btree_entry(n: u32) -> IndexEntryData {
        IndexEntryData {
            def: index_def(n),
            data: IndexData::BTree(BTreeIndexData {
                tree: index_tree(&["a", "b"]),
                deltas: vec![delta(0, &["c"])],
            }),
        }
    }

    /// A snapshot with one index whose union discriminant is `data`; the union value,
    /// when there is one, is a valid `BTreeIndex` table whatever the discriminant says.
    fn raw_snapshot(
        kind: &str,
        kind_version: u8,
        data: Option<fb::IndexData>,
    ) -> Vec<u8> {
        let s = snapshot_with(vec![]);
        let mut fbb = FlatBufferBuilder::new();
        let nodes = write_tree_root(&mut fbb, &s.nodes, ObjectKind::NodeLeaf).unwrap();
        let chunk_refs =
            write_tree_root(&mut fbb, &s.chunk_refs, ObjectKind::ChunkRefsLeaf).unwrap();
        let def_args = fb::IndexDefArgs {
            id: Some(&fb::IndexId20([1; NODE_ID_LEN])),
            name: Some(fbb.create_string("x")),
            kind: Some(fbb.create_string(kind)),
            kind_version,
            definition: Some(fbb.create_vector(b"{}")),
        };
        let def = fb::IndexDef::create(&mut fbb, &def_args);
        let (data_type, data) = match data {
            Some(t) => {
                let b = BTreeIndexData { tree: index_tree(&["a"]), deltas: vec![] };
                (t, Some(write_btree_index(&mut fbb, &b).unwrap().as_union_value()))
            }
            None => (fb::IndexData::NONE, None),
        };
        let index = fb::Index::create(
            &mut fbb,
            &fb::IndexArgs { def: Some(def), data_type, data },
        );
        let indexes = fbb.create_vector(&[index]);
        let message = fbb.create_string("");
        let snapshot = fb::Snapshot::create(
            &mut fbb,
            &fb::SnapshotArgs {
                id: Some(&fb::ObjectId12([4; 12])),
                message: Some(message),
                nodes: Some(nodes),
                chunk_refs: Some(chunk_refs),
                indexes: Some(indexes),
                ..Default::default()
            },
        );
        fbb.finish(snapshot, None);
        finished(&fbb)
    }

    #[icechunk_macros::test]
    fn unknown_kinds_decode_without_their_data() -> V3Result<()> {
        // a btree index tagged with a future kind: the data is written but not read back
        let mut s = snapshot_with(vec![btree_entry(1), btree_entry(2)]);
        s.indexes[1].def.kind = "ivf_rq".into();
        let back = decode_snapshot(&encode_snapshot(&s)?)?;
        assert_eq!(back.indexes[0], s.indexes[0]);
        assert_eq!(back.indexes[1].def, s.indexes[1].def);
        assert_eq!(back.indexes[1].data, IndexData::Unsupported);

        let mut v2 = snapshot_with(vec![btree_entry(1)]);
        v2.indexes[0].def.kind_version = 2;
        assert_eq!(
            decode_snapshot(&encode_snapshot(&v2)?)?.indexes[0].data,
            IndexData::Unsupported
        );

        assert!(matches!(encode_snapshot(&back), Err(V3Error::Invalid(_))));
        Ok(())
    }

    #[icechunk_macros::test]
    fn index_data_must_match_a_known_kind() -> V3Result<()> {
        let unknown_member = fb::IndexData(200);
        assert!(matches!(
            decode_snapshot(&raw_snapshot("btree", 1, Some(unknown_member))),
            Err(V3Error::Malformed(_))
        ));
        assert!(matches!(
            decode_snapshot(&raw_snapshot("btree", 1, None)),
            Err(V3Error::Malformed(_))
        ));
        let s = decode_snapshot(&raw_snapshot("ivf_rq", 1, Some(unknown_member)))?;
        assert_eq!(s.indexes[0].data, IndexData::Unsupported);
        let s = decode_snapshot(&raw_snapshot("ivf_rq", 1, None))?;
        assert_eq!(s.indexes[0].data, IndexData::Unsupported);
        let s =
            decode_snapshot(&raw_snapshot("btree", 1, Some(fb::IndexData::BTreeIndex)))?;
        assert!(matches!(s.indexes[0].data, IndexData::BTree(_)));
        Ok(())
    }

    #[test]
    fn snapshot_round_trip() {
        let s = snapshot();
        let payload = encode_snapshot(&s).unwrap();
        let object = encode_object(ObjectKind::Snapshot, &payload, 3).unwrap();
        let decoded = decode_object(ObjectKind::Snapshot, &object, CAP).unwrap();
        assert_eq!(decode_snapshot(&decoded).unwrap(), s);
    }

    fn index_id(counter: u32) -> IndexId {
        IndexId::new(&CommitStamp::new(9, 1).unwrap(), counter)
    }

    fn btree_def(counter: u32) -> IndexDefData {
        IndexDefData {
            id: index_id(counter),
            name: format!("i{counter}"),
            kind: BTREE_KIND.into(),
            kind_version: BTREE_KIND_VERSION,
            definition:
                br#"{"value_type":"int64","pipeline":{"selector":{"attr":"/x"}}}"#
                    .to_vec(),
        }
    }

    fn snapshot_with_defs(defs: Vec<IndexDefData>) -> SnapshotData {
        snapshot_with(
            defs.into_iter()
                .map(|def| IndexEntryData {
                    def,
                    data: IndexData::BTree(BTreeIndexData {
                        tree: index_tree(&[]),
                        deltas: vec![],
                    }),
                })
                .collect(),
        )
    }

    #[icechunk_macros::test]
    fn index_definitions_are_stored_verbatim() -> V3Result<()> {
        let future = IndexDefData {
            id: index_id(2),
            name: "emb".into(),
            kind: "ivf_rq".into(),
            kind_version: 7,
            definition: b"not even json".to_vec(),
        };
        let s = snapshot_with_defs(vec![btree_def(1), future.clone()]);
        let back = decode_snapshot(&encode_snapshot(&s)?)?;
        let defs = |s: &SnapshotData| -> Vec<IndexDefData> {
            s.indexes.iter().map(|i| i.def.clone()).collect()
        };
        assert_eq!(defs(&back), defs(&s));

        let zero = snapshot_with_defs(vec![IndexDefData { kind_version: 0, ..future }]);
        assert!(matches!(encode_snapshot(&zero), Err(V3Error::Invalid(_))));
        Ok(())
    }

    #[icechunk_macros::test]
    fn stored_kind_version_0_is_malformed() {
        let mut fbb = FlatBufferBuilder::new();
        let args = fb::IndexDefArgs {
            id: Some(&fb::IndexId20(index_id(1).0)),
            name: Some(fbb.create_string("i")),
            kind: Some(fbb.create_string(BTREE_KIND)),
            kind_version: 0,
            definition: Some(fbb.create_vector(b"{}")),
        };
        let d = fb::IndexDef::create(&mut fbb, &args);
        fbb.finish(d, None);
        let d = flatbuffers::root::<fb::IndexDef<'_>>(fbb.finished_data()).unwrap();
        assert!(matches!(read_index_def(d), Err(V3Error::Malformed(_))));
    }

    #[test]
    fn snapshot_parent_id_round_trips() -> V3Result<()> {
        let parent = SnapshotId::random();
        for parent_id in [None, Some(parent)] {
            let data = SnapshotData { parent_id: parent_id.clone(), ..snapshot() };
            let payload = encode_snapshot(&data)?;
            assert_eq!(decode_snapshot(&payload)?.parent_id, parent_id);
        }
        Ok(())
    }

    #[test]
    fn snapshot_flushed_at_is_whole_microseconds() {
        let mut s = snapshot();
        s.flushed_at = DateTime::from_timestamp(1_762_600_000, 123_456_789).unwrap();
        assert!(encode_snapshot(&s).is_err());
        s.flushed_at =
            DateTime::from_timestamp_micros(s.flushed_at.timestamp_micros()).unwrap();
        assert_eq!(decode_snapshot(&encode_snapshot(&s).unwrap()).unwrap(), s);
    }

    #[test]
    fn snapshot_rejects_inconsistent_roots() {
        let mut s = snapshot();
        s.nodes.height = 1;
        assert!(encode_snapshot(&s).is_err());
        let mut s = snapshot();
        s.chunk_refs.root = LeafOrInternal::Leaf(LeafEntries::BTree(vec![]));
        s.chunk_refs.height = 0;
        assert!(encode_snapshot(&s).is_err());
        let mut s = snapshot();
        s.indexes.swap(0, 1);
        assert!(encode_snapshot(&s).is_err());
        let mut s = snapshot();
        let IndexData::BTree(b) = &mut s.indexes[0].data else { panic!("a btree") };
        b.deltas[0].tree.root = LeafOrInternal::Leaf(LeafEntries::BTree(vec![]));
        assert!(encode_snapshot(&s).is_err());
    }

    #[test]
    fn node_records_in_ranges() {
        let mut records = node_records();
        records.extend((0..40).map(|i| {
            let json = r#"{"zarr_format":3,"node_type":"group"}"#;
            record(&format!("/x{i:02}"), i, json, RecordBody::Group)
        }));
        records.sort_by(|a, b| a.key.cmp(&b.key));
        let n = records.len();
        let page = round_trip(&LeafEntries::Node(records.clone()));
        for range in [0..0, 0..n, 0..1, 3..16, 15..17, 16..32, 17..39, n - 1..n, n..n] {
            assert_eq!(page.node_records_in(range.clone()).unwrap(), records[range]);
        }
        assert!(page.node_records_in(30..n + 1).is_err());
        let refs = round_trip(&LeafEntries::ChunkRefs(chunk_refs(4)));
        assert!(refs.node_records_in(0..0).is_err());
    }
}
