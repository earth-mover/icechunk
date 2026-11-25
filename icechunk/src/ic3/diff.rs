//! Structural diff of a tree between two snapshots: subtrees stored under the same page
//! id on both sides are skipped without reading them.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashSet},
    pin::pin,
    sync::Arc,
};

use async_stream::try_stream;
use futures::{
    Stream, StreamExt as _, TryStreamExt as _,
    future::{ready, try_join_all},
    stream,
};
use icechunk_types::ICResultExt as _;
use itertools::Itertools as _;

use super::{
    V3ResultExt as _,
    cow::CowItem,
    invalid,
    logical::{in_tree, meta, ref_changes, same_node, same_stamp},
    malformed,
    moves::{GroupIds, Moves},
    snapshot::{SnapshotV3, TreeSel},
    tree::{AbortOnDrop, Inner, LeafRef, TreeReader, Visit, key_range},
};
use crate::{
    asset_manager::AssetManager,
    diff::Diff,
    format::{
        ChunkIndices, Move, NodeType, Path,
        v3::{
            keys::path_from_node_key,
            page::{LeafEntries, PageId},
            record::{NodeRecord, RecordBody},
        },
    },
    repository::{RepositoryError, RepositoryResult},
};

/// An entry that differs between two trees. `old` or `new` is `None` when the key is
/// absent there.
#[derive(Clone, Debug, PartialEq)]
pub struct Changed<I> {
    pub key: Vec<u8>,
    pub old: Option<I>,
    pub new: Option<I>,
}

/// The subtrees of one side still to compare, in key order.
enum Frontier<'a> {
    /// The embedded root of a tree of height 0, never shared.
    Embedded(&'a LeafEntries),
    /// Pages at `level` (0: leaves).
    Pages { level: u8, ids: Vec<PageId> },
}

impl Frontier<'_> {
    fn level(&self) -> Option<u8> {
        match self {
            Frontier::Embedded(_) => None,
            Frontier::Pages { level, .. } => Some(*level),
        }
    }
}

enum Leaf<'a> {
    Embedded(&'a LeafEntries),
    Page(PageId),
}

fn overlapping_ids(
    node: &Inner<'_>,
    lo: &[u8],
    hi: Option<&[u8]>,
) -> RepositoryResult<Vec<PageId>> {
    node.overlapping(lo, hi)?.map(|c| node.child(c).map(|child| child.id)).collect()
}

fn start<'a>(
    reader: &TreeReader<'a>,
    tree: TreeSel,
    lo: &[u8],
    hi: Option<&[u8]>,
) -> RepositoryResult<Frontier<'a>> {
    match reader.root(tree)? {
        Visit::Leaf(LeafRef::Embedded(e)) => Ok(Frontier::Embedded(e)),
        Visit::Leaf(LeafRef::Page(_)) => Err(malformed("a fetched page as a tree root")),
        Visit::Inner(root) => Ok(Frontier::Pages {
            level: root.level() - 1,
            ids: overlapping_ids(&root, lo, hi)?,
        }),
    }
}

/// Drops the pages both sides hold at `level`: equal ids are equal subtrees.
fn drop_shared(a: &mut Frontier<'_>, b: &mut Frontier<'_>, level: u8) {
    if let (Frontier::Pages { level: la, ids: a }, Frontier::Pages { level: lb, ids: b }) =
        (a, b)
        && *la == level
        && *lb == level
    {
        let in_b: HashSet<&PageId> = b.iter().collect();
        let shared: HashSet<PageId> =
            a.iter().filter(|id| in_b.contains(id)).cloned().collect();
        a.retain(|id| !shared.contains(id));
        b.retain(|id| !shared.contains(id));
    }
}

/// Replaces pages at `level > 0` by their children that meet `[lo, hi)`.
async fn descend(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    frontier: &mut Frontier<'_>,
    level: u8,
    lo: &[u8],
    hi: Option<&[u8]>,
) -> RepositoryResult<()> {
    let Frontier::Pages { level: at, ids } = frontier else { return Ok(()) };
    if *at != level || level == 0 {
        return Ok(());
    }
    let pages =
        try_join_all(ids.iter().map(|id| reader.fetch_child(tree, level, id))).await?;
    let mut children = Vec::new();
    for page in pages {
        match page {
            Visit::Inner(node) => children.extend(overlapping_ids(&node, lo, hi)?),
            Visit::Leaf(_) => return Err(invalid(format!("a leaf at level {level}"))),
        }
    }
    *frontier = Frontier::Pages { level: level - 1, ids: children };
    Ok(())
}

/// The leaves of each side that may hold entries of `[lo, hi)` the other side lacks
/// or holds differently, in key order.
async fn leftover_leaves<'a>(
    am: &Arc<AssetManager>,
    snaps: [&'a SnapshotV3; 2],
    tree: TreeSel,
    lo: &[u8],
    hi: Option<&[u8]>,
) -> RepositoryResult<[Vec<Leaf<'a>>; 2]> {
    let [ra, rb] = snaps.map(|snap| TreeReader::new(Arc::clone(am), snap));
    let (mut a, mut b) = (start(&ra, tree, lo, hi)?, start(&rb, tree, lo, hi)?);
    if let Some(top) = a.level().max(b.level()) {
        for level in (0..=top).rev() {
            drop_shared(&mut a, &mut b, level);
            futures::try_join!(
                descend(&ra, tree, &mut a, level, lo, hi),
                descend(&rb, tree, &mut b, level, lo, hi)
            )?;
        }
    }
    let leaves = |frontier| match frontier {
        Frontier::Embedded(e) => Ok(vec![Leaf::Embedded(e)]),
        Frontier::Pages { level: 0, ids } => {
            Ok(ids.into_iter().map(Leaf::Page).collect())
        }
        Frontier::Pages { level, .. } => {
            Err(invalid(format!("a diff stopped at level {level}")))
        }
    };
    Ok([leaves(a)?, leaves(b)?])
}

/// The entries of `leaves` in `[lo, hi)`, fetched with read-ahead and decoded as
/// [`LeafRef::entries_in`] does. The fetches run in tasks, so that they progress while
/// the caller works on earlier entries without polling this stream.
fn leaf_entries<'a, I: CowItem>(
    am: &'a Arc<AssetManager>,
    tree: TreeSel,
    leaves: Vec<Leaf<'a>>,
    lo: Arc<[u8]>,
    hi: Option<Arc<[u8]>>,
) -> impl Stream<Item = RepositoryResult<(Vec<u8>, I)>> + 'a {
    let mut last: Option<Vec<u8>> = None;
    stream::iter(leaves)
        .map(move |leaf| {
            let fetch = match leaf {
                Leaf::Embedded(e) => Err(e),
                Leaf::Page(id) => {
                    let am = Arc::clone(am);
                    Ok(AbortOnDrop(tokio::spawn(async move {
                        am.fetch_ic3_page(tree.dir(), tree.leaf_kind(), &id).await
                    })))
                }
            };
            let (lo, hi) = (Arc::clone(&lo), hi.clone());
            async move {
                let leaf = match fetch {
                    Err(e) => LeafRef::Embedded(e),
                    Ok(mut fetch) => LeafRef::Page((&mut fetch.0).await.capture()??),
                };
                let entries = leaf.entries_in(key_range(&leaf, &lo, hi.as_deref())?)?;
                I::decompose(entries)
            }
        })
        .buffered(am.ic3_config().scan_read_ahead())
        .map(move |entries| {
            let entries = entries?;
            let ordered = entries.windows(2).all(|w| w[0].0 < w[1].0)
                && entries
                    .first()
                    .is_none_or(|(k, _)| last.as_ref().is_none_or(|last| last < k));
            if !ordered {
                return Err(malformed(format!("{tree:?} tree keys out of order")));
            }
            if let Some((k, _)) = entries.last() {
                last = Some(k.clone());
            }
            Ok(stream::iter(entries.into_iter().map(Ok)))
        })
        .try_flatten()
}

/// The entries of `[lo, hi)` (`hi` `None`: unbounded) that differ between `tree` of
/// `old` and of `new`, in key order. Subtrees stored under the same page id on both
/// sides are not read.
pub fn diff_trees<'a, I: CowItem>(
    am: &'a Arc<AssetManager>,
    old: &'a SnapshotV3,
    new: &'a SnapshotV3,
    tree: TreeSel,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
) -> impl Stream<Item = RepositoryResult<Changed<I>>> + 'a {
    try_stream! {
        if tree.leaf_kind() != I::leaf_kind() {
            Err::<(), _>(invalid(format!(
                "a diff of the {tree:?} tree as {:?} entries",
                I::leaf_kind()
            )))?;
        }
        if hi.as_ref().is_none_or(|hi| lo < *hi) {
            let (lo, hi): (Arc<[u8]>, Option<Arc<[u8]>>) = (lo.into(), hi.map(Arc::from));
            let [old_leaves, new_leaves] =
                leftover_leaves(am, [old, new], tree, &lo, hi.as_deref()).await?;
            let mut olds =
                pin!(leaf_entries::<I>(am, tree, old_leaves, Arc::clone(&lo), hi.clone()));
            let mut news = pin!(leaf_entries::<I>(am, tree, new_leaves, lo, hi));
            // Shared leaves hold the same keys on both sides and a key occurs once per
            // tree: a key in one side's leftover leaves only is absent from the other.
            let (mut o, mut n) = futures::try_join!(olds.try_next(), news.try_next())?;
            loop {
                let (key, old, new) = match (o.take(), n.take()) {
                    (None, None) => break,
                    (Some((key, old)), None) => {
                        o = olds.try_next().await?;
                        (key, Some(old), None)
                    }
                    (None, Some((key, new))) => {
                        n = news.try_next().await?;
                        (key, None, Some(new))
                    }
                    (Some((ko, old)), Some((kn, new))) => match ko.cmp(&kn) {
                        Ordering::Less => {
                            n = Some((kn, new));
                            o = olds.try_next().await?;
                            (ko, Some(old), None)
                        }
                        Ordering::Greater => {
                            o = Some((ko, old));
                            n = news.try_next().await?;
                            (kn, None, Some(new))
                        }
                        Ordering::Equal => {
                            (o, n) = futures::try_join!(olds.try_next(), news.try_next())?;
                            if old == new {
                                continue;
                            }
                            (ko, Some(old), Some(new))
                        }
                    },
                };
                yield Changed { key, old, new };
            }
        }
    }
}

/// Arrays whose refs are compared at once.
const REF_DIFFS: usize = 16;

fn insert(
    groups: &mut BTreeSet<Path>,
    arrays: &mut BTreeSet<Path>,
    r: &NodeRecord,
    p: Path,
) {
    match r.node_type() {
        NodeType::Group => groups.insert(p),
        NodeType::Array => arrays.insert(p),
    };
}

fn is_array(r: &NodeRecord) -> bool {
    matches!(r.body, RecordBody::Array(_))
}

/// Lists the node at `path` of `new` in `updated_*` if its metadata changed. Returns
/// whether its chunk refs need comparing.
fn updated(diff: &mut Diff, path: &Path, o: &NodeRecord, n: &NodeRecord) -> bool {
    if meta(o) != meta(n) {
        insert(&mut diff.updated_groups, &mut diff.updated_arrays, n, path.clone());
    }
    is_array(n) && !(in_tree(o) && in_tree(n) && same_stamp(o, n))
}

/// The net change from `old` to `new`, any two snapshots, without chunk coordinates.
/// A group is its path and an array its id: another node at a path is deleted and
/// new, unless it moved. A node removed at one path and added at another under its id
/// moved: `moved_nodes` lists each moved root, sorted by `from`, and its changes are
/// listed under its new path. `updated_arrays` are the arrays whose metadata changed.
/// [`LazyDiff::updated_chunks_of`] reads one array's changed chunk coordinates: all
/// chunks of a new array, none of a deleted one.
#[derive(Debug)]
pub struct LazyDiff {
    pub new_groups: BTreeSet<Path>,
    pub new_arrays: BTreeSet<Path>,
    pub deleted_groups: BTreeSet<Path>,
    pub deleted_arrays: BTreeSet<Path>,
    pub updated_groups: BTreeSet<Path>,
    pub updated_arrays: BTreeSet<Path>,
    pub moved_nodes: Vec<Move>,
    am: Arc<AssetManager>,
    old: Arc<SnapshotV3>,
    new: Arc<SnapshotV3>,
    /// The arrays whose chunk refs may differ: their old record (`None` when new to
    /// `new`) and their new one.
    refs: BTreeMap<Path, (Option<NodeRecord>, NodeRecord)>,
}

impl LazyDiff {
    /// Reads the node trees of both snapshots where they differ, and no chunk refs.
    pub async fn new(
        am: Arc<AssetManager>,
        old: Arc<SnapshotV3>,
        new: Arc<SnapshotV3>,
    ) -> RepositoryResult<Self> {
        // FIXME(ic3): node changes are collected in memory, as merge does (M5)
        let changes: Vec<Changed<NodeRecord>> =
            diff_trees(&am, &old, &new, TreeSel::Nodes, Vec::new(), None)
                .try_collect()
                .await?;
        let moves = Moves::pair(
            changes.iter().map(|c| (c.old.as_ref(), c.new.as_ref())),
            GroupIds::ByPath,
        )?;
        let mut diff = Diff::default();
        let mut candidates: Vec<(Path, Option<NodeRecord>, NodeRecord)> = Vec::new();
        for Changed { key, old: o, new: n } in changes {
            let path = path_from_node_key(&key).or_repo()?;
            match (o, n) {
                (None, None) => {
                    return Err(invalid("a node diff entry absent on both sides"));
                }
                (Some(o), Some(n)) if same_node(&o, &n) => {
                    if updated(&mut diff, &path, &o, &n) {
                        candidates.push((path, Some(o), n));
                    }
                }
                (o, n) => {
                    if let Some(o) = o.filter(|_| moves.from_key(&key).is_none()) {
                        insert(
                            &mut diff.deleted_groups,
                            &mut diff.deleted_arrays,
                            &o,
                            path.clone(),
                        );
                    }
                    if let Some(n) = n.filter(|_| moves.to_key(&key).is_none()) {
                        insert(
                            &mut diff.new_groups,
                            &mut diff.new_arrays,
                            &n,
                            path.clone(),
                        );
                        if is_array(&n) {
                            candidates.push((path, None, n));
                        }
                    }
                }
            }
        }
        for m in moves.iter() {
            if updated(&mut diff, &m.to, &m.old, &m.new) {
                candidates.push((m.to.clone(), Some(m.old.clone()), m.new.clone()));
            }
        }
        let mut refs = BTreeMap::new();
        for (path, o, n) in candidates {
            if may_differ(&am, (&old, o.as_ref()), (&new, &n)).await? {
                refs.insert(path, (o, n));
            }
        }
        let Diff {
            new_groups,
            new_arrays,
            deleted_groups,
            deleted_arrays,
            updated_groups,
            updated_arrays,
            ..
        } = diff;
        Ok(Self {
            new_groups,
            new_arrays,
            deleted_groups,
            deleted_arrays,
            updated_groups,
            updated_arrays,
            moved_nodes: moves
                .roots()
                .map(|m| Move {
                    from: m.from.clone(),
                    to: m.to.clone(),
                    node_id: m.new.id.clone(),
                    node_type: m.new.node_type(),
                })
                .sorted_by(|x, y| x.from.cmp(&y.from))
                .collect(),
            am,
            old,
            new,
            refs,
        })
    }

    /// The arrays whose chunk refs may have changed, in path order. Exact for refs
    /// held in node records; for refs in the chunk-refs tree, the arrays with chunk
    /// writes or deletes, which may have changed nothing.
    pub fn arrays_with_updated_chunks(&self) -> impl Iterator<Item = &Path> {
        self.refs.keys()
    }

    /// The changed chunk coordinates of the array at `path`, in key order; empty for
    /// a path not in [`LazyDiff::arrays_with_updated_chunks`].
    pub fn updated_chunks_of(
        &self,
        path: &Path,
    ) -> impl Stream<Item = RepositoryResult<ChunkIndices>> + Send + use<> {
        self.chunks_stream(self.refs.get(path).cloned())
    }

    fn chunks_stream(
        &self,
        records: Option<(Option<NodeRecord>, NodeRecord)>,
    ) -> impl Stream<Item = RepositoryResult<ChunkIndices>> + Send + use<> {
        let (am, old, new) =
            (Arc::clone(&self.am), Arc::clone(&self.old), Arc::clone(&self.new));
        try_stream! {
            if let Some((o, n)) = records {
                let mut changes = pin!(ref_changes(&am, (&old, o.as_ref()), (&new, Some(&n))));
                while let Some((coords, _, _)) = changes.try_next().await? {
                    yield ChunkIndices(coords);
                }
            }
        }
    }

    /// The changed chunk coordinates of every array with some, read
    /// [`REF_DIFFS`] arrays at a time.
    pub async fn updated_chunks(
        &self,
    ) -> RepositoryResult<BTreeMap<Path, BTreeSet<ChunkIndices>>> {
        let arrays: Vec<_> = self
            .refs
            .iter()
            .map(|(path, records)| {
                (path.clone(), self.chunks_stream(Some(records.clone())))
            })
            .collect();
        stream::iter(arrays)
            .map(|(path, chunks)| async move {
                let coords: BTreeSet<ChunkIndices> = chunks.try_collect().await?;
                Ok::<_, RepositoryError>((path, coords))
            })
            .buffer_unordered(REF_DIFFS)
            .try_filter(|(_, coords)| ready(!coords.is_empty()))
            .try_collect()
            .await
    }

    /// The whole diff, every changed chunk coordinate included.
    pub async fn into_diff(self) -> RepositoryResult<Diff> {
        let updated_chunks = self.updated_chunks().await?;
        Ok(Diff {
            new_groups: self.new_groups,
            new_arrays: self.new_arrays,
            deleted_groups: self.deleted_groups,
            deleted_arrays: self.deleted_arrays,
            updated_groups: self.updated_groups,
            updated_arrays: self.updated_arrays,
            updated_chunks,
            moved_nodes: self.moved_nodes,
        })
    }
}

/// Whether the refs of `n` in `new` may differ from those of `o` in `old`: refs held in
/// both records are compared, without reading storage; otherwise yes.
async fn may_differ(
    am: &Arc<AssetManager>,
    old: (&SnapshotV3, Option<&NodeRecord>),
    new: (&SnapshotV3, &NodeRecord),
) -> RepositoryResult<bool> {
    if old.1.is_some_and(in_tree) || in_tree(new.1) {
        return Ok(true);
    }
    Ok(ref_changes(am, old, (new.0, Some(new.1))).try_next().await?.is_some())
}

/// The net change from `old` to `new` with every changed chunk coordinate: see
/// [`LazyDiff`].
pub async fn snapshot_diff(
    am: Arc<AssetManager>,
    old: Arc<SnapshotV3>,
    new: Arc<SnapshotV3>,
) -> RepositoryResult<Diff> {
    LazyDiff::new(am, old, new).await?.into_diff().await
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
    };

    use proptest::prelude::*;

    use super::*;
    use crate::{
        Storage,
        asset_manager::AssetManager,
        config::Ic3Config,
        diff::Diff,
        format::{
            NodeId, Path,
            format_constants::SpecVersionBin,
            manifest::ChunkPayload,
            v3::{
                fields::split_doc,
                keys::node_key,
                page::{LeafEntries, TreeRootData},
                record::{NodeRecord, RecordBody},
            },
        },
        ic3::{
            cow::{self, Mutation},
            pack::{TreePolicy, build_tree},
            snapshot::{SnapshotV3, TreeSel},
            test_utils::{metered_manager, tiny_policy},
            tree::TreeReader,
        },
        storage::{Settings, metering::MeteringStorage},
    };

    type Key = Vec<u8>;
    type Model = BTreeMap<Key, u64>;
    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn payload(v: u64) -> ChunkPayload {
        ChunkPayload::Inline(bytes::Bytes::copy_from_slice(&v.to_be_bytes()))
    }

    fn snapshot(root: TreeRootData) -> TestResult<SnapshotV3> {
        let mut data = SnapshotV3::initial();
        data.chunk_refs = root;
        Ok(SnapshotV3::new(data)?)
    }

    async fn build(
        am: &AssetManager,
        model: &Model,
        policy: &TreePolicy,
    ) -> TestResult<SnapshotV3> {
        let entries = LeafEntries::ChunkRefs(
            model.iter().map(|(k, v)| (k.clone(), payload(*v))).collect(),
        );
        snapshot(build_tree(am, TreeSel::ChunkRefs, entries, policy).await?)
    }

    async fn apply(
        am: &Arc<AssetManager>,
        snap: &SnapshotV3,
        muts: Vec<Mutation<ChunkPayload>>,
        policy: &TreePolicy,
    ) -> TestResult<SnapshotV3> {
        let reader = TreeReader::new(Arc::clone(am), snap);
        let out = cow::apply(&reader, am, TreeSel::ChunkRefs, muts, policy).await?;
        snapshot(out.root)
    }

    async fn diff(
        am: &Arc<AssetManager>,
        old: &SnapshotV3,
        new: &SnapshotV3,
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> TestResult<Vec<Changed<ChunkPayload>>> {
        let stream = diff_trees(
            am,
            old,
            new,
            TreeSel::ChunkRefs,
            lo.to_vec(),
            hi.map(<[u8]>::to_vec),
        );
        Ok(stream.try_collect().await?)
    }

    /// The entries of `[lo, hi)` that differ between the two models, in key order.
    fn model_diff(
        old: &Model,
        new: &Model,
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> Vec<Changed<ChunkPayload>> {
        let in_range =
            |k: &Key| k.as_slice() >= lo && hi.is_none_or(|hi| k.as_slice() < hi);
        let keys: BTreeSet<&Key> =
            old.keys().chain(new.keys()).filter(|k| in_range(k)).collect();
        keys.into_iter()
            .filter_map(|k| {
                let (o, n) = (old.get(k), new.get(k));
                (o != n).then(|| Changed {
                    key: k.clone(),
                    old: o.map(|v| payload(*v)),
                    new: n.map(|v| payload(*v)),
                })
            })
            .collect()
    }

    fn fresh_manager(storage: &Arc<MeteringStorage>) -> Arc<AssetManager> {
        let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(storage) as _;
        let am = AssetManager::new_no_cache(
            storage,
            Settings::default(),
            SpecVersionBin::V3,
            3,
            16,
        )
        .with_ic3_config(Ic3Config {
            page_cache_compressed_bytes: Some(64 << 20),
            page_cache_decoded_bytes: Some(64 << 20),
            ..Ic3Config::default()
        });
        Arc::new(am)
    }

    fn gets(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
    }

    /// Hashed keys, so that leaves compress poorly.
    fn hashed_model(n: u64) -> Model {
        (0..n)
            .map(|i| (i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes().to_vec(), i))
            .collect()
    }

    fn key() -> impl Strategy<Value = Key> {
        prop::collection::vec(0u8..6, 1..9)
    }

    /// A random mutation: kind, whether to pick an existing key, which one, a key, a
    /// range end, a value.
    type Spec = (u8, bool, prop::sample::Index, Key, Key, u64);

    fn spec() -> impl Strategy<Value = Spec> {
        (0u8..3, any::<bool>(), any::<prop::sample::Index>(), key(), key(), 0u64..8)
    }

    fn batches() -> impl Strategy<Value = Vec<Vec<Spec>>> {
        prop::collection::vec(prop::collection::vec(spec(), 0..40), 1..=3)
    }

    /// Valid `Put` / `Delete` / `DeleteRange` mutations from `specs`, applied to `model`.
    fn mutations(specs: Vec<Spec>, model: &mut Model) -> Vec<Mutation<ChunkPayload>> {
        let mut resolved: Vec<(u8, Key, Option<Key>, u64)> = specs
            .into_iter()
            .map(|(kind, existing, idx, k, hi, v)| {
                let k = match model.keys().nth(idx.index(model.len().max(1))) {
                    Some(e) if existing => e.clone(),
                    _ => k,
                };
                let hi = (kind == 2).then(|| match v % 2 {
                    0 => hi,
                    // Every key with `k` as a prefix but its last byte bumped.
                    _ => {
                        let mut hi = k.clone();
                        if let Some(b) = hi.last_mut() {
                            *b += 1;
                        }
                        hi
                    }
                });
                (kind, k, hi, v)
            })
            .collect();
        resolved.sort_by(|a, b| a.1.cmp(&b.1));
        // Keys below the bound (or equal to it, if strict) are taken.
        let mut bound: Option<(Key, bool)> = None;
        let mut muts = Vec::new();
        for (kind, k, hi, v) in resolved {
            if let Some((b, strict)) = &bound
                && (k < *b || (*strict && k == *b))
            {
                continue;
            }
            if hi.as_ref().is_some_and(|hi| k >= *hi) {
                continue;
            }
            bound = Some(match &hi {
                Some(hi) => (hi.clone(), false),
                None => (k.clone(), true),
            });
            let m = match (kind, hi) {
                (_, Some(hi)) => {
                    model.retain(|key, _| *key < k || *key >= hi);
                    Mutation::DeleteRange(k, hi)
                }
                (0, None) => {
                    model.insert(k.clone(), v);
                    Mutation::Put(k, payload(v))
                }
                (_, None) => {
                    model.remove(&k);
                    Mutation::Delete(k)
                }
            };
            muts.push(m);
        }
        muts
    }

    async fn derive(
        am: &Arc<AssetManager>,
        base: &SnapshotV3,
        model: &Model,
        batches: Vec<Vec<Spec>>,
        policy: &TreePolicy,
    ) -> TestResult<(SnapshotV3, Model)> {
        let mut model = model.clone();
        let mut snap = snapshot(base.data.chunk_refs.clone())?;
        for specs in batches {
            let muts = mutations(specs, &mut model);
            snap = apply(am, &snap, muts, policy).await?;
        }
        Ok((snap, model))
    }

    async fn check_derived(
        base: Model,
        a: Vec<Vec<Spec>>,
        b: Vec<Vec<Spec>>,
        (lo, hi): (Key, Option<Key>),
        policy: (u64, u64, u64),
    ) -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(policy.0, policy.1, policy.2);
        let base_snap = build(&am, &base, &policy).await?;
        let (a_snap, a_model) = derive(&am, &base_snap, &base, a, &policy).await?;
        let (b_snap, b_model) = derive(&am, &base_snap, &base, b, &policy).await?;
        let hi = hi.as_deref();
        for (old, old_model, new, new_model) in [
            (&a_snap, &a_model, &b_snap, &b_model),
            (&base_snap, &base, &b_snap, &b_model),
        ] {
            let found = diff(&am, old, new, &lo, hi).await?;
            assert_eq!(
                found,
                model_diff(old_model, new_model, &lo, hi),
                "{lo:?}..{hi:?}"
            );
            assert_eq!(
                diff(&am, old, new, &[], None).await?,
                model_diff(old_model, new_model, &[], None)
            );
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        #[test]
        fn diffs_agree_with_a_model(
            base in prop::collection::btree_map(key(), 0u64..8, 0..400),
            a in batches(),
            b in batches(),
            range in (key(), prop::option::of(key())),
            policy in prop_oneof![
                Just((128u64, 256u64, 256u64)),
                Just((256, 256, 256)),
                Just((512, 512, 1024)),
                Just((4096, 4096, 8192)),
            ],
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            rt.block_on(check_derived(base, a, b, range, policy))
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
        }
    }

    #[icechunk_macros::tokio_test]
    async fn identical_trees_read_nothing() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(2048, 2048, 4096);
        let model = hashed_model(20_000);
        let snap = build(&am, &model, &policy).await?;
        assert!(snap.data.chunk_refs.height >= 2);
        let same_root = snapshot(snap.data.chunk_refs.clone())?;

        let am = fresh_manager(&storage);
        storage.reset();
        assert!(diff(&am, &snap, &snap, &[], None).await?.is_empty());
        assert!(diff(&am, &snap, &same_root, &[], None).await?.is_empty());
        assert_eq!(gets(&storage), 0);
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn one_put_reads_one_path_per_side() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(2048, 2048, 4096);
        let model = hashed_model(20_000);
        let base = build(&am, &model, &policy).await?;
        let height = u64::from(base.data.chunk_refs.height);
        assert!(height >= 2, "height {height}");
        let mut key = model.keys().nth(12_345).ok_or("no key")?.clone();
        key.push(0);
        let a = apply(&am, &base, vec![Mutation::Put(key.clone(), payload(7))], &policy)
            .await?;

        let am = fresh_manager(&storage);
        storage.reset();
        let found = diff(&am, &base, &a, &[], None).await?;
        assert_eq!(found, vec![Changed { key, old: None, new: Some(payload(7)) }]);
        assert!(gets(&storage) <= 2 * height + 2, "{} gets", gets(&storage));
        Ok(())
    }

    /// Leaf fetches the diff started progress while its caller reads the same pages.
    #[icechunk_macros::tokio_test]
    async fn callers_can_read_while_holding_a_diff() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(2048, 2048, 4096);
        let model = hashed_model(20_000);
        let base = build(&am, &model, &policy).await?;
        let mut changed = model.clone();
        let muts = model
            .keys()
            .step_by(200)
            .map(|k| {
                changed.insert(k.clone(), u64::MAX);
                Mutation::Put(k.clone(), payload(u64::MAX))
            })
            .collect();
        let a = apply(&am, &base, muts, &policy).await?;

        let am = fresh_manager(&storage);
        let mut stream = pin!(diff_trees::<ChunkPayload>(
            &am,
            &base,
            &a,
            TreeSel::ChunkRefs,
            vec![],
            None
        ));
        let mut found = vec![stream.try_next().await?.ok_or("no change")?];
        let reader = TreeReader::new(Arc::clone(&am), &a);
        let scan = reader.scan(TreeSel::ChunkRefs, vec![], None).try_collect::<Vec<_>>();
        let leaves = tokio::time::timeout(std::time::Duration::from_secs(30), scan)
            .await
            .map_err(|_| "a read of the same pages hung")??;
        assert!(!leaves.is_empty());
        found.extend(stream.try_collect::<Vec<_>>().await?);
        assert_eq!(found, model_diff(&model, &changed, &[], None));
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn embedded_leaf_against_a_tall_tree() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(2048, 2048, 4096);
        let big = hashed_model(20_000);
        let tall = build(&am, &big, &policy).await?;
        assert!(tall.data.chunk_refs.height >= 2);
        // Some keys of the tall tree, equal and changed, and keys of its own.
        let mut small: Model =
            big.iter().step_by(4_000).map(|(k, v)| (k.clone(), *v)).collect();
        for v in small.values_mut().skip(2) {
            *v += 1;
        }
        small.insert(vec![0x55; 3], 1);
        small.insert(vec![0xfe; 9], 2);
        let short = build(&am, &small, &policy).await?;
        assert_eq!(short.data.chunk_refs.height, 0);

        let lo = big.keys().nth(5_000).ok_or("no key")?.clone();
        let hi = big.keys().nth(15_000).ok_or("no key")?.clone();
        for (lo, hi) in [(Vec::new(), None), (lo, Some(hi))] {
            let hi = hi.as_deref();
            assert_eq!(
                diff(&am, &short, &tall, &lo, hi).await?,
                model_diff(&small, &big, &lo, hi)
            );
            assert_eq!(
                diff(&am, &tall, &short, &lo, hi).await?,
                model_diff(&big, &small, &lo, hi)
            );
        }
        Ok(())
    }

    // Range diffs decode only the range (review 1, F11).

    fn decoded() -> usize {
        crate::ic3::tree::DECODED.with(std::cell::Cell::take)
    }

    /// A one-key diff over trees of one big leaf each decodes one entry per side.
    #[icechunk_macros::tokio_test]
    async fn one_key_range_of_a_big_leaf_decodes_the_key_only() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(1 << 20, 1 << 20, 64);

        let model = hashed_model(5_000);
        let base = build(&am, &model, &policy).await?;
        assert_eq!(base.data.chunk_refs.height, 1);
        let key = model.keys().nth(2_500).ok_or("no key")?.clone();
        let old = model.get(&key).copied().ok_or("no value")?;
        let muts = vec![Mutation::Put(key.clone(), payload(u64::MAX))];
        let a = apply(&am, &base, muts, &policy).await?;
        let hi = [key.as_slice(), &[0]].concat();
        decoded();
        let found = diff(&am, &base, &a, &key, Some(&hi)).await?;
        assert_eq!(
            found,
            vec![Changed { key, old: Some(payload(old)), new: Some(payload(u64::MAX)) }]
        );
        assert_eq!(decoded(), 2);

        let records: Vec<NodeRecord> = (0..5_000)
            .map(|i| {
                Ok(NodeRecord {
                    key: node_key(&Path::new(&format!("/g{i:06}"))?),
                    id: NodeId::new([1; 16]),
                    doc: split_doc(br#"{"zarr_format":3}"#)?,
                    body: RecordBody::Group,
                })
            })
            .collect::<TestResult<_>>()?;
        let entries = LeafEntries::Node(records.clone());
        let mut data = SnapshotV3::initial();
        data.nodes = build_tree(&am, TreeSel::Nodes, entries, &policy).await?;
        assert_eq!(data.nodes.height, 1);
        let base = SnapshotV3::new(data)?;
        let gone = records.get(2_500).ok_or("no record")?;
        let reader = TreeReader::new(Arc::clone(&am), &base);
        let muts = vec![Mutation::<NodeRecord>::Delete(gone.key.clone())];
        let out = cow::apply(&reader, &am, TreeSel::Nodes, muts, &policy).await?;
        let mut data = SnapshotV3::initial();
        data.nodes = out.root;
        let a = SnapshotV3::new(data)?;
        let hi = [gone.key.as_slice(), &[0xff]].concat();
        decoded();
        let found: Vec<Changed<NodeRecord>> =
            diff_trees(&am, &base, &a, TreeSel::Nodes, gone.key.clone(), Some(hi))
                .try_collect()
                .await?;
        assert_eq!(
            found,
            vec![Changed { key: gone.key.clone(), old: Some(gone.clone()), new: None }]
        );
        assert_eq!(decoded(), 1);
        Ok(())
    }

    fn group_record(i: u32, doc: &str) -> TestResult<NodeRecord> {
        Ok(NodeRecord {
            key: node_key(&Path::new(&format!("/g{i:06}"))?),
            id: NodeId::new([1; 16]),
            doc: split_doc(doc.as_bytes())?,
            body: RecordBody::Group,
        })
    }

    /// A one-group change reads one root-to-leaf path per side, not the hierarchy.
    #[icechunk_macros::tokio_test]
    async fn snapshot_diff_reads_one_path_per_side() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(2048, 2048, 4096);
        let records: Vec<NodeRecord> = (0..200_000)
            .map(|i| group_record(i, r#"{"zarr_format":3}"#))
            .collect::<TestResult<_>>()?;
        let mut data = SnapshotV3::initial();
        data.nodes =
            build_tree(&am, TreeSel::Nodes, LeafEntries::Node(records), &policy).await?;
        let height = u64::from(data.nodes.height);
        assert!(height >= 2, "height {height}");
        let base = SnapshotV3::new(data)?;

        let changed = group_record(2_500, r#"{"zarr_format":3,"attributes":{"n":1}}"#)?;
        let reader = TreeReader::new(Arc::clone(&am), &base);
        let muts = vec![Mutation::Put(changed.key.clone(), changed.clone())];
        let out = cow::apply(&reader, &am, TreeSel::Nodes, muts, &policy).await?;
        let mut data = SnapshotV3::initial();
        data.nodes = out.root;
        let new = SnapshotV3::new(data)?;

        let am = fresh_manager(&storage);
        storage.reset();
        let found = snapshot_diff(am, Arc::new(base), Arc::new(new)).await?;
        assert_eq!(
            found,
            Diff { updated_groups: [changed.path()?].into(), ..Diff::default() }
        );
        assert!(gets(&storage) <= 2 * height + 2, "{} gets", gets(&storage));
        Ok(())
    }
}
