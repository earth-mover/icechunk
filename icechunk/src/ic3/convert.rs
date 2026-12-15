//! Writing a converted Icechunk 2 snapshot on its parent's converted trees.

use std::{collections::BTreeMap, sync::Arc};

use chrono::{DateTime, SubsecRound as _, Utc};
use futures::try_join;

use super::{
    V3ResultExt as _,
    commit::{Placed, place, stored_metadata},
    cow::{self, LeafRun, Mutation, RunPiece, pack_rebalanced},
    malformed,
    merge::RefsBatcher,
    pack::{ClosePolicy, PackedPage, TreePolicy},
    read::record_refs,
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    format::{
        NodeId, Path, SnapshotId,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, DimensionName, SnapshotProperties},
        v3::{
            fields::Doc,
            ids::{CommitStamp, converted_refs_stamp},
            keys::{chunk_refs_key, chunk_refs_range, node_key},
            page::{ChildRef, LeafEntries, SnapshotData, SnapshotKind},
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    repository::{RepositoryError, RepositoryResult, session_to_repository_error},
};

/// What the converted snapshot keeps of its Icechunk 2 entry.
#[derive(Debug, Clone)]
pub(crate) struct ConvertedInfo {
    pub(crate) id: SnapshotId,
    pub(crate) parent_id: Option<SnapshotId>,
    pub(crate) generation: u64,
    pub(crate) flushed_at: DateTime<Utc>,
    pub(crate) message: String,
    pub(crate) metadata: SnapshotProperties,
}

pub(crate) struct ConvertWriter {
    am: Arc<AssetManager>,
    base: Arc<SnapshotV3>,
    info: ConvertedInfo,
    stamp: CommitStamp,
    max_bytes: u64,
    node_policy: TreePolicy,
    nodes: BTreeMap<Vec<u8>, Mutation<NodeRecord>>,
    refs: RefsBatcher,
}

impl ConvertWriter {
    pub(crate) fn new(
        am: Arc<AssetManager>,
        config: &RepositoryConfig,
        base: Arc<SnapshotV3>,
        info: ConvertedInfo,
    ) -> RepositoryResult<Self> {
        let stamp = converted_refs_stamp(info.generation.saturating_sub(1), &info.id)
            .or_repo()?;
        let refs = RefsBatcher::new(Arc::clone(&am), config, &base)?;
        Ok(Self {
            am,
            base,
            info,
            stamp,
            max_bytes: config.ic3().in_record_refs_max_bytes(),
            node_policy: TreePolicy::for_tree(config.ic3(), TreeSel::Nodes),
            nodes: BTreeMap::new(),
            refs,
        })
    }

    /// The generation of the nodes this snapshot creates: the parent's.
    pub(crate) fn node_generation(&self) -> u64 {
        self.info.generation.saturating_sub(1)
    }

    /// Deletes the record at `path`, unless a record is put there.
    pub(crate) fn delete_node(&mut self, path: &Path) {
        let key = node_key(path);
        self.nodes.entry(key.clone()).or_insert(Mutation::Delete(key));
    }

    /// Deletes the refs of `old`, the record of a deleted array, if they are in the tree.
    pub(crate) async fn delete_refs(&mut self, old: &NodeRecord) -> RepositoryResult<()> {
        if let RecordBody::Array(ArrayMeta { refs: RecordRefs::InTree, .. }) = &old.body {
            let (lo, hi) = chunk_refs_range(&old.id);
            self.refs.push(Mutation::DeleteRange(lo, hi)).await?;
        }
        Ok(())
    }

    fn put(&mut self, path: &Path, id: NodeId, doc: Doc, body: RecordBody) {
        let key = node_key(path);
        let rec = NodeRecord { key: key.clone(), id, doc, body };
        self.nodes.insert(key.clone(), Mutation::Put(key, rec));
    }

    pub(crate) fn put_group(&mut self, path: &Path, id: NodeId, doc: Doc) {
        self.put(path, id, doc, RecordBody::Group);
    }

    /// The record of an array; `old` is its record in the parent, if it has one.
    pub(crate) fn array(
        &mut self,
        path: Path,
        id: NodeId,
        doc: Doc,
        shape: ArrayShape,
        dimension_names: Option<Vec<DimensionName>>,
        old: Option<ArrayMeta>,
    ) -> ArrayWriter<'_> {
        let (refs, key_order, old_stamp) = match old {
            None => (Refs::held(Vec::new()), None, None),
            Some(meta) => {
                let refs = match meta.refs {
                    RecordRefs::InTree => Refs::Tree { old: BTreeMap::new() },
                    _ => Refs::held(record_refs(&meta)),
                };
                (refs, meta.key_order, meta.refs_stamp)
            }
        };
        ArrayWriter {
            w: self,
            path,
            id,
            doc,
            shape,
            dimension_names,
            key_order,
            old_stamp,
            refs,
            changed: false,
        }
    }

    /// Puts above this many refs never stay in a record.
    pub(crate) fn in_record_max(&self) -> u64 {
        self.max_bytes
    }

    /// The record of an array whose refs, in the tree, are `leaves`, written by
    /// [`pack_refs`]. The parent's record holds no refs, neither in itself nor in the
    /// tree. `leaves` hold more refs than [`ConvertWriter::in_record_max`].
    #[expect(clippy::too_many_arguments, reason = "the parts of a record")]
    pub(crate) async fn put_built_array(
        &mut self,
        path: &Path,
        id: NodeId,
        doc: Doc,
        shape: ArrayShape,
        dimension_names: Option<Vec<DimensionName>>,
        key_order: Option<Vec<u8>>,
        leaves: Vec<ChildRef>,
    ) -> RepositoryResult<()> {
        let (lo, hi) = chunk_refs_range(&id);
        let pieces = leaves.into_iter().map(RunPiece::Leaf).collect();
        self.refs.push(Mutation::Run(LeafRun { lo, hi, pieces })).await?;
        let meta = ArrayMeta {
            shape,
            dimension_names,
            key_order,
            refs_stamp: Some(self.stamp),
            refs: RecordRefs::InTree,
        };
        self.put(path, id, doc, RecordBody::Array(meta));
        Ok(())
    }

    /// Writes the trees' pages; the snapshot object is left to the caller.
    pub(crate) async fn finish(self) -> RepositoryResult<SnapshotData> {
        let Self { am, base, info, nodes, refs, node_policy, .. } = self;
        let muts: Vec<Mutation<NodeRecord>> = nodes.into_values().collect();
        let reader = TreeReader::new(Arc::clone(&am), &base);
        let node_root = async {
            if muts.is_empty() {
                return Ok::<_, RepositoryError>(base.data.nodes.clone());
            }
            cow::apply(&reader, &am, TreeSel::Nodes, muts, &node_policy)
                .await
                .map(|outcome| outcome.root)
                .map_err(session_to_repository_error)
        };
        let (nodes, chunk_refs) = try_join!(node_root, refs.finish())?;
        Ok(SnapshotData {
            id: info.id,
            flushed_at: info.flushed_at.trunc_subsecs(6),
            message: info.message,
            metadata: stored_metadata(&info.metadata)?,
            kind: SnapshotKind::Commit,
            generation: info.generation,
            parent_id: info.parent_id,
            nodes,
            chunk_refs,
            indexes: Vec::new(),
        })
    }
}

enum Refs {
    /// The old record's refs and the changes, until the placement is known.
    Held {
        old: Vec<(Vec<u32>, ChunkPayload)>,
        changes: BTreeMap<Vec<u32>, Option<ChunkPayload>>,
        puts: u64,
    },
    /// In the tree. `old` holds the old record's refs that are not pushed yet: they
    /// take later changes of their coordinates and are pushed at `finish`, so each
    /// key is pushed at most once.
    Tree { old: BTreeMap<Vec<u32>, ChunkPayload> },
}

impl Refs {
    fn held(old: Vec<(Vec<u32>, ChunkPayload)>) -> Self {
        Refs::Held { old, changes: BTreeMap::new(), puts: 0 }
    }
}

/// A change in tree placement: applied to `old`, the old refs not pushed yet, when
/// they have its coordinates; otherwise returned, to push. A delete of coordinates
/// `old` lacks is returned only if `tree_has_refs`: the tree may hold the ref.
fn to_push(
    old: &mut BTreeMap<Vec<u32>, ChunkPayload>,
    coords: Vec<u32>,
    payload: Option<ChunkPayload>,
    tree_has_refs: bool,
) -> Option<(Vec<u32>, Option<ChunkPayload>)> {
    match (old.get_mut(&coords), payload) {
        (Some(slot), Some(p)) => {
            *slot = p;
            None
        }
        (Some(_), None) => {
            old.remove(&coords);
            None
        }
        (None, None) if !tree_has_refs => None,
        (None, payload) => Some((coords, payload)),
    }
}

fn merged(
    old: Vec<(Vec<u32>, ChunkPayload)>,
    changes: BTreeMap<Vec<u32>, Option<ChunkPayload>>,
) -> BTreeMap<Vec<u32>, ChunkPayload> {
    let mut refs: BTreeMap<Vec<u32>, ChunkPayload> = old.into_iter().collect();
    for (coords, payload) in changes {
        match payload {
            Some(p) => refs.insert(coords, p),
            None => refs.remove(&coords),
        };
    }
    refs
}

/// Chunk-refs leaves, packed and not uploaded yet.
pub(crate) struct PackedRefs {
    pub(crate) pages: Vec<PackedPage>,
    pub(crate) first_key: Vec<u8>,
    pub(crate) last_key: Vec<u8>,
}

/// Packs the refs of array `id`, which must ascend by key, into leaves. CPU only.
pub(crate) fn pack_refs(
    id: &NodeId,
    key_order: Option<&[u8]>,
    refs: Vec<(Vec<u32>, ChunkPayload)>,
    policy: ClosePolicy,
) -> RepositoryResult<PackedRefs> {
    let entries = refs
        .into_iter()
        .map(|(coords, payload)| Ok((chunk_refs_key(id, &coords, key_order)?, payload)))
        .collect::<Result<Vec<_>, _>>()
        .or_repo()?;
    if let Some(i) = (1..entries.len()).find(|&i| entries[i - 1].0 >= entries[i].0) {
        return Err(malformed(format!(
            "chunk refs of node {id} out of key order at {:?}",
            entries[i].0
        )));
    }
    let (Some((first_key, _)), Some((last_key, _))) = (entries.first(), entries.last())
    else {
        return Err(malformed(format!("no chunk refs to pack for node {id}")));
    };
    let (first_key, last_key) = (first_key.clone(), last_key.clone());
    let pages = pack_rebalanced(&LeafEntries::ChunkRefs(entries), policy, 1).or_repo()?;
    Ok(PackedRefs { pages, first_key, last_key })
}

pub(crate) struct ArrayWriter<'w> {
    w: &'w mut ConvertWriter,
    path: Path,
    id: NodeId,
    doc: Doc,
    shape: ArrayShape,
    dimension_names: Option<Vec<DimensionName>>,
    key_order: Option<Vec<u8>>,
    old_stamp: Option<CommitStamp>,
    refs: Refs,
    changed: bool,
}

impl ArrayWriter<'_> {
    /// As a change that leaves the refs as they are, like a delete of an absent ref.
    pub(crate) fn mark_changed(&mut self) {
        self.changed = true;
    }

    pub(crate) async fn change(
        &mut self,
        coords: Vec<u32>,
        payload: Option<ChunkPayload>,
    ) -> RepositoryResult<()> {
        self.changed = true;
        let max_bytes = self.w.max_bytes;
        let spill = match &mut self.refs {
            Refs::Tree { old } => {
                return match to_push(old, coords, payload, true) {
                    Some((coords, payload)) => self.push(coords, payload).await,
                    None => Ok(()),
                };
            }
            Refs::Held { changes, puts, .. } => {
                if payload.is_some() {
                    *puts += 1;
                }
                changes.insert(coords, payload);
                *puts > max_bytes
            }
        };
        if spill {
            let tree = Refs::Tree { old: BTreeMap::new() };
            if let Refs::Held { old, changes, .. } =
                std::mem::replace(&mut self.refs, tree)
            {
                let mut old: BTreeMap<Vec<u32>, ChunkPayload> = old.into_iter().collect();
                for (coords, payload) in changes {
                    // the tree has no refs of this array yet
                    if let Some((coords, payload)) =
                        to_push(&mut old, coords, payload, false)
                    {
                        self.push(coords, payload).await?;
                    }
                }
                self.refs = Refs::Tree { old };
            }
        }
        Ok(())
    }

    async fn push(
        &mut self,
        coords: Vec<u32>,
        payload: Option<ChunkPayload>,
    ) -> RepositoryResult<()> {
        let key =
            chunk_refs_key(&self.id, &coords, self.key_order.as_deref()).or_repo()?;
        let m = match payload {
            Some(p) => Mutation::Put(key, p),
            None => Mutation::Delete(key),
        };
        self.w.refs.push(m).await
    }

    pub(crate) async fn finish(mut self) -> RepositoryResult<()> {
        let tree = Refs::Tree { old: BTreeMap::new() };
        let refs = match std::mem::replace(&mut self.refs, tree) {
            Refs::Tree { old } => {
                for (coords, payload) in old {
                    self.push(coords, Some(payload)).await?;
                }
                RecordRefs::InTree
            }
            Refs::Held { old, changes, .. } => {
                let placed = place(
                    merged(old, changes),
                    &self.shape,
                    self.key_order.as_deref(),
                    self.w.max_bytes,
                )
                .map_err(session_to_repository_error)?;
                match placed {
                    Placed::InRecord(refs) => refs,
                    Placed::InTree(refs) => {
                        for (coords, payload) in refs {
                            self.push(coords, Some(payload)).await?;
                        }
                        RecordRefs::InTree
                    }
                }
            }
        };
        let refs_stamp = if self.changed { Some(self.w.stamp) } else { self.old_stamp };
        let meta = ArrayMeta {
            shape: self.shape,
            dimension_names: self.dimension_names,
            key_order: self.key_order,
            refs_stamp,
            refs,
        };
        self.w.put(&self.path, self.id, self.doc, RecordBody::Array(meta));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use chrono::Utc;
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;

    use super::{ConvertWriter, ConvertedInfo};
    use crate::{
        RepositoryConfig,
        config::Ic3Config,
        format::{
            Path, SnapshotId,
            manifest::ChunkPayload,
            snapshot::{ArrayShape, SnapshotProperties},
            v3::{
                fields::split_doc,
                ids::{converted_node_id, converted_refs_stamp},
                record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
            },
        },
        ic3::{
            read::{existing_chunks, existing_descendants, existing_record},
            snapshot::SnapshotV3,
            test_utils::metered_manager,
        },
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn config() -> RepositoryConfig {
        let ic3 = Ic3Config { in_record_refs_max_bytes: Some(96), ..Default::default() };
        RepositoryConfig { ic3: Some(ic3), ..Default::default() }
    }

    fn info(parent: &SnapshotV3) -> ConvertedInfo {
        ConvertedInfo {
            id: SnapshotId::random(),
            parent_id: Some(parent.id().clone()),
            generation: parent.data.generation + 1,
            flushed_at: Utc::now(),
            message: "converted".to_string(),
            metadata: SnapshotProperties::default(),
        }
    }

    fn payload(n: u32) -> ChunkPayload {
        ChunkPayload::Inline(bytes::Bytes::copy_from_slice(&n.to_be_bytes()))
    }

    fn shape(chunks: u32) -> ArrayShape {
        ArrayShape::new([(u64::from(chunks), chunks)]).unwrap()
    }

    fn meta(rec: &NodeRecord) -> &ArrayMeta {
        match &rec.body {
            RecordBody::Array(meta) => meta,
            RecordBody::Group => panic!("a group"),
        }
    }

    async fn record(
        am: &Arc<crate::asset_manager::AssetManager>,
        snap: &SnapshotV3,
        path: &str,
    ) -> TestResult<NodeRecord> {
        Ok(existing_record(am, snap, &Path::new(path)?).await?.ok_or("no record")?)
    }

    async fn chunks(
        am: &Arc<crate::asset_manager::AssetManager>,
        snap: &SnapshotV3,
        rec: NodeRecord,
    ) -> TestResult<BTreeMap<u32, ChunkPayload>> {
        Ok(existing_chunks(am, snap, rec)
            .map_ok(|(c, p)| (c.0[0], p))
            .try_collect()
            .await?)
    }

    #[tokio_test]
    async fn placement_stickiness_and_deletes() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let config = config();
        let base = Arc::new(SnapshotV3::new(SnapshotV3::initial())?);
        let doc = || split_doc(br#"{"zarr_format":3,"node_type":"array"}"#).unwrap();
        let (big, small) = (converted_node_id(0, [1; 8])?, converted_node_id(0, [2; 8])?);

        // 1: /big spills to the tree, /small stays in its record.
        let info1 = info(&base);
        let mut w = ConvertWriter::new(
            Arc::clone(&am),
            &config,
            Arc::clone(&base),
            info1.clone(),
        )?;
        w.put_group(&Path::root(), converted_node_id(0, [3; 8])?, split_doc(b"{}")?);
        let mut a =
            w.array(Path::new("/big")?, big.clone(), doc(), shape(100), None, None);
        for i in 0..100 {
            a.change(vec![i], Some(payload(i))).await?;
        }
        a.finish().await?;
        let mut a =
            w.array(Path::new("/small")?, small.clone(), doc(), shape(100), None, None);
        a.change(vec![1], Some(payload(1))).await?;
        a.finish().await?;
        let s1 = Arc::new(SnapshotV3::new(w.finish().await?)?);
        assert_eq!(s1.data.generation, 1);
        assert_eq!(existing_descendants(&am, &s1, &Path::root()).await?.len(), 3);
        let rec = record(&am, &s1, "/big").await?;
        assert_eq!(meta(&rec).refs, RecordRefs::InTree);
        assert_eq!(meta(&rec).refs_stamp, Some(converted_refs_stamp(0, &info1.id)?));
        assert_eq!(chunks(&am, &s1, rec).await?.len(), 100);
        assert_ne!(meta(&record(&am, &s1, "/small").await?).refs, RecordRefs::InTree);

        // 2: /big shrinks to one ref and stays in the tree; /small grows past the limit;
        // /gone is deleted and /new created at the same path as /small's old self.
        let info2 = info(&s1);
        let mut w =
            ConvertWriter::new(Arc::clone(&am), &config, Arc::clone(&s1), info2.clone())?;
        assert_eq!(w.node_generation(), 1);
        let old = meta(&record(&am, &s1, "/big").await?).clone();
        let mut a =
            w.array(Path::new("/big")?, big.clone(), doc(), shape(100), None, Some(old));
        for i in 1..100 {
            a.change(vec![i], None).await?;
        }
        a.finish().await?;
        let old = meta(&record(&am, &s1, "/small").await?).clone();
        let mut a = w.array(
            Path::new("/small")?,
            small.clone(),
            doc(),
            shape(100),
            None,
            Some(old),
        );
        for i in 2..80 {
            a.change(vec![i], Some(payload(i))).await?;
        }
        a.finish().await?;
        let s2 = Arc::new(SnapshotV3::new(w.finish().await?)?);
        let rec = record(&am, &s2, "/big").await?;
        assert_eq!(meta(&rec).refs, RecordRefs::InTree);
        assert_eq!(chunks(&am, &s2, rec).await?, [(0, payload(0))].into_iter().collect());
        let rec = record(&am, &s2, "/small").await?;
        assert_eq!(meta(&rec).refs, RecordRefs::InTree);
        assert_eq!(meta(&rec).refs_stamp, Some(converted_refs_stamp(1, &info2.id)?));
        assert_eq!(chunks(&am, &s2, rec).await?.len(), 79);

        // 3: /big is deleted (one range delete); /small is deleted and re-created with
        // another id at the same path; the root group is untouched.
        let mut w =
            ConvertWriter::new(Arc::clone(&am), &config, Arc::clone(&s2), info(&s2))?;
        let renewed = converted_node_id(2, [4; 8])?;
        let mut a =
            w.array(Path::new("/small")?, renewed.clone(), doc(), shape(4), None, None);
        a.change(vec![0], Some(payload(9))).await?;
        a.finish().await?;
        for path in ["/big", "/small"] {
            let old = record(&am, &s2, path).await?;
            w.delete_node(&Path::new(path)?);
            w.delete_refs(&old).await?;
        }
        let s3 = Arc::new(SnapshotV3::new(w.finish().await?)?);
        assert!(existing_record(&am, &s3, &Path::new("/big")?).await?.is_none());
        let rec = record(&am, &s3, "/small").await?;
        assert_eq!(rec.id, renewed);
        assert_eq!(chunks(&am, &s3, rec).await?, [(0, payload(9))].into_iter().collect());
        assert_eq!(s3.data.chunk_refs.entry_count, 0);
        Ok(())
    }

    #[tokio_test]
    async fn an_unchanged_array_keeps_its_stamp_and_pages() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let config = config();
        let base = Arc::new(SnapshotV3::new(SnapshotV3::initial())?);
        let doc = || split_doc(br#"{"zarr_format":3,"node_type":"array"}"#).unwrap();
        let id = converted_node_id(0, [1; 8])?;
        let mut w = ConvertWriter::new(
            Arc::clone(&am),
            &config,
            base,
            info(&SnapshotV3::new(SnapshotV3::initial())?),
        )?;
        let mut a = w.array(Path::new("/a")?, id.clone(), doc(), shape(100), None, None);
        for i in 0..100 {
            a.change(vec![i], Some(payload(i))).await?;
        }
        a.finish().await?;
        let s1 = Arc::new(SnapshotV3::new(w.finish().await?)?);

        let mut w =
            ConvertWriter::new(Arc::clone(&am), &config, Arc::clone(&s1), info(&s1))?;
        let old = meta(&record(&am, &s1, "/a").await?).clone();
        w.array(Path::new("/a")?, id, doc(), shape(100), None, Some(old.clone()))
            .finish()
            .await?;
        let s2 = SnapshotV3::new(w.finish().await?)?;
        assert_eq!(s2.data.nodes, s1.data.nodes);
        assert_eq!(s2.data.chunk_refs, s1.data.chunk_refs);
        assert_eq!(meta(&record(&am, &s2, "/a").await?).refs_stamp, old.refs_stamp);
        Ok(())
    }

    #[tokio_test]
    async fn a_spilled_record_takes_later_changes_of_its_old_refs() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let config = config();
        let base = Arc::new(SnapshotV3::new(SnapshotV3::initial())?);
        let doc = || split_doc(br#"{"zarr_format":3,"node_type":"array"}"#).unwrap();
        let id = converted_node_id(0, [1; 8])?;
        let mut w =
            ConvertWriter::new(Arc::clone(&am), &config, Arc::clone(&base), info(&base))?;
        let mut a = w.array(Path::new("/a")?, id.clone(), doc(), shape(200), None, None);
        for i in 0..3 {
            a.change(vec![i], Some(payload(i))).await?;
        }
        a.finish().await?;
        let s1 = Arc::new(SnapshotV3::new(w.finish().await?)?);
        let old = meta(&record(&am, &s1, "/a").await?).clone();
        assert_ne!(old.refs, RecordRefs::InTree);

        let mut w =
            ConvertWriter::new(Arc::clone(&am), &config, Arc::clone(&s1), info(&s1))?;
        let mut a = w.array(Path::new("/a")?, id, doc(), shape(200), None, Some(old));
        for i in 10..110 {
            a.change(vec![i], Some(payload(i))).await?;
        }
        a.change(vec![0], Some(payload(100))).await?;
        a.change(vec![1], None).await?;
        a.finish().await?;
        let s2 = Arc::new(SnapshotV3::new(w.finish().await?)?);
        let rec = record(&am, &s2, "/a").await?;
        assert_eq!(meta(&rec).refs, RecordRefs::InTree);
        let expected: BTreeMap<u32, ChunkPayload> = [(0, payload(100)), (2, payload(2))]
            .into_iter()
            .chain((10..110).map(|i| (i, payload(i))))
            .collect();
        assert_eq!(chunks(&am, &s2, rec).await?, expected);
        Ok(())
    }
}
