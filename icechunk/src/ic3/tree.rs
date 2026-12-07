//! Tree reads (format design §4.2, §9.1): child `i` of an internal page holds the keys
//! `k` with `firstkey(i) <= k < firstkey(i + 1)`, and keys below `firstkey(0)` belong
//! to child 0. Level 1 pages list leaves; a tree of height 0 is its embedded leaf.

use std::{ops::Range, sync::Arc};

use async_stream::try_stream;
use futures::{Stream, future::try_join_all};
use icechunk_types::ICResultExt as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use super::{
    V3ResultExt as _, invalid, malformed, snapshot::SnapshotV3, snapshot::TreeSel,
};
use crate::{
    asset_manager::AssetManager,
    format::{
        manifest::ChunkPayload,
        v3::{
            page::{
                ChildRef, LeafEntries, LeafOrInternal, ObjectKind, Page, PageId,
                TreeRootData,
            },
            record::NodeRecord,
        },
    },
    repository::RepositoryResult,
};

/// The keys in `[lo, hi)`; `hi` `None`: unbounded.
pub type KeyRange = (Vec<u8>, Option<Vec<u8>>);

/// `[lo, hi)` as the range list of a scan: no range when it is empty.
pub fn one_range(lo: Vec<u8>, hi: Option<Vec<u8>>) -> Arc<[KeyRange]> {
    if hi.as_ref().is_some_and(|hi| *hi <= lo) {
        Arc::from([])
    } else {
        Arc::from([(lo, hi)])
    }
}

/// Where a reader's trees are rooted.
#[derive(Clone, Copy, Debug)]
pub enum TreeRoots<'a> {
    Snapshot(&'a SnapshotV3),
    /// The two trees of a repo info.
    RepoInfo {
        snapshots: &'a TreeRootData,
        ops: &'a TreeRootData,
    },
}

/// Holds the asset manager by `Arc`, so that scans can fetch ahead in tasks.
#[derive(Clone, Debug)]
pub struct TreeReader<'a> {
    pub am: Arc<AssetManager>,
    roots: TreeRoots<'a>,
}

/// A leaf: the tree's embedded root (height 0) or a fetched page.
#[derive(Clone, Debug)]
pub enum LeafRef<'a> {
    Embedded(&'a LeafEntries),
    Page(Arc<Page>),
}

fn wrong_leaf(kind: ObjectKind, what: &str) -> crate::repository::RepositoryError {
    invalid(format!("{what} of a {kind:?}"))
}

fn out_of_range(i: usize, len: usize) -> crate::repository::RepositoryError {
    invalid(format!("entry {i} of {len}"))
}

/// First index in `0..n` where `pred` is false; `pred` holds on a prefix.
fn partition_point(n: usize, mut pred: impl FnMut(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0, n);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

impl LeafRef<'_> {
    pub fn kind(&self) -> ObjectKind {
        match self {
            LeafRef::Embedded(e) => e.kind(),
            LeafRef::Page(p) => p.kind(),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            LeafRef::Embedded(e) => e.len(),
            LeafRef::Page(p) => p.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn key(&self, i: usize) -> RepositoryResult<Vec<u8>> {
        match self {
            LeafRef::Embedded(e) => {
                e.key(i).map(<[u8]>::to_vec).ok_or_else(|| out_of_range(i, e.len()))
            }
            LeafRef::Page(p) => p.keys().or_repo()?.get(i).or_repo(),
        }
    }

    pub fn node_record(&self, i: usize) -> RepositoryResult<NodeRecord> {
        match self {
            LeafRef::Embedded(LeafEntries::Node(v)) => {
                v.get(i).cloned().ok_or_else(|| out_of_range(i, v.len()))
            }
            LeafRef::Embedded(e) => Err(wrong_leaf(e.kind(), "node record")),
            LeafRef::Page(p) => p.node_record(i).or_repo(),
        }
    }

    pub fn chunk_ref(&self, i: usize) -> RepositoryResult<ChunkPayload> {
        match self {
            LeafRef::Embedded(LeafEntries::ChunkRefs(v)) => {
                v.get(i).map(|(_, p)| p.clone()).ok_or_else(|| out_of_range(i, v.len()))
            }
            LeafRef::Embedded(e) => Err(wrong_leaf(e.kind(), "chunk ref")),
            LeafRef::Page(p) => p.chunk_ref(i).or_repo(),
        }
    }

    pub fn delta_put(&self, i: usize) -> RepositoryResult<bool> {
        match self {
            LeafRef::Embedded(LeafEntries::BTreeDelta(v)) => {
                v.get(i).map(|(_, put)| *put).ok_or_else(|| out_of_range(i, v.len()))
            }
            LeafRef::Embedded(e) => Err(wrong_leaf(e.kind(), "delta put")),
            LeafRef::Page(p) => p.delta_put(i).or_repo(),
        }
    }

    pub fn record_value(&self, i: usize) -> RepositoryResult<Vec<u8>> {
        match self {
            LeafRef::Embedded(LeafEntries::Record(v)) => {
                v.get(i).map(|(_, v)| v.clone()).ok_or_else(|| out_of_range(i, v.len()))
            }
            LeafRef::Embedded(e) => Err(wrong_leaf(e.kind(), "record value")),
            LeafRef::Page(p) => p.record_value(i).map(<[u8]>::to_vec).or_repo(),
        }
    }

    /// The first entry whose key is `>= key`, else `len()`.
    pub fn lower_bound(&self, key: &[u8]) -> RepositoryResult<usize> {
        match self {
            LeafRef::Embedded(e) => {
                Ok(partition_point(e.len(), |i| e.key(i).unwrap_or_default() < key))
            }
            LeafRef::Page(p) => p.keys().or_repo()?.lower_bound(key).or_repo(),
        }
    }

    pub fn find(&self, key: &[u8]) -> RepositoryResult<Option<usize>> {
        match self {
            LeafRef::Embedded(e) => {
                let i = self.lower_bound(key)?;
                Ok((e.key(i) == Some(key)).then_some(i))
            }
            LeafRef::Page(p) => p.keys().or_repo()?.find(key).or_repo(),
        }
    }

    /// The keys of the entries in `range`, decoded in one pass.
    pub fn keys_in(&self, range: Range<usize>) -> RepositoryResult<Vec<Vec<u8>>> {
        self.keys_iter(range).collect()
    }

    /// The keys of the entries in `range`, decoded one at a time.
    pub fn keys_iter(
        &self,
        range: Range<usize>,
    ) -> Box<dyn Iterator<Item = RepositoryResult<Vec<u8>>> + Send + '_> {
        match self {
            LeafRef::Embedded(_) => Box::new(range.map(|i| self.key(i))),
            LeafRef::Page(p) => match p.keys().or_repo() {
                Ok(keys) => Box::new(
                    keys.iter_from(range.start).take(range.len()).map(|k| k.or_repo()),
                ),
                Err(e) => Box::new(std::iter::once(Err(e))),
            },
        }
    }

    /// The keys and refs of the chunk-refs entries in `range`, decoding only the refs
    /// blocks that hold them.
    pub fn chunk_refs_in(
        &self,
        range: Range<usize>,
    ) -> RepositoryResult<Vec<(Vec<u8>, ChunkPayload)>> {
        match self {
            LeafRef::Embedded(LeafEntries::ChunkRefs(v)) => v
                .get(range.clone())
                .map(<[_]>::to_vec)
                .ok_or_else(|| out_of_range(range.end, v.len())),
            LeafRef::Embedded(e) => Err(wrong_leaf(e.kind(), "chunk refs")),
            LeafRef::Page(p) => p.chunk_refs_in(range).or_repo(),
        }
    }

    /// The entries in `range`. Pages of chunk refs and node records decode only those
    /// entries, other pages decode the whole leaf.
    pub fn entries_in(&self, range: Range<usize>) -> RepositoryResult<LeafEntries> {
        fn slice<T: Clone>(v: &[T], range: Range<usize>) -> RepositoryResult<Vec<T>> {
            let len = v.len();
            v.get(range.clone())
                .map(<[T]>::to_vec)
                .ok_or_else(|| invalid(format!("entries {range:?} of {len}")))
        }
        let whole;
        let leaf = match self {
            LeafRef::Page(p) if p.kind() == ObjectKind::ChunkRefsLeaf => {
                count_decoded(range.len());
                return Ok(LeafEntries::ChunkRefs(p.chunk_refs_in(range).or_repo()?));
            }
            LeafRef::Page(p) if p.kind() == ObjectKind::NodeLeaf => {
                count_decoded(range.len());
                return Ok(LeafEntries::Node(p.node_records_in(range).or_repo()?));
            }
            LeafRef::Page(p) => {
                whole = p.entries().or_repo()?;
                count_decoded(whole.len());
                &whole
            }
            LeafRef::Embedded(e) => {
                count_decoded(range.len());
                *e
            }
        };
        Ok(match leaf {
            LeafEntries::Node(v) => LeafEntries::Node(slice(v, range)?),
            LeafEntries::ChunkRefs(v) => LeafEntries::ChunkRefs(slice(v, range)?),
            LeafEntries::BTree(v) => LeafEntries::BTree(slice(v, range)?),
            LeafEntries::BTreeDelta(v) => LeafEntries::BTreeDelta(slice(v, range)?),
            LeafEntries::Record(v) => LeafEntries::Record(slice(v, range)?),
        })
    }

    /// The whole leaf.
    pub fn entries(&self) -> RepositoryResult<LeafEntries> {
        match self {
            LeafRef::Embedded(e) => Ok((*e).clone()),
            LeafRef::Page(p) => p.entries().or_repo(),
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Entries [`LeafRef::entries_in`] decoded or copied on this thread.
    pub(crate) static DECODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn count_decoded(n: usize) {
    DECODED.with(|c| c.set(c.get() + n));
}

#[cfg(not(test))]
fn count_decoded(_: usize) {}

/// An internal page: the tree's embedded root or a fetched page.
#[derive(Clone, Debug)]
pub(crate) enum Inner<'a> {
    Embedded { level: u8, children: &'a [ChildRef] },
    Page(Arc<Page>),
}

impl Inner<'_> {
    pub(crate) fn level(&self) -> u8 {
        match self {
            Inner::Embedded { level, .. } => *level,
            Inner::Page(p) => p.level(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Inner::Embedded { children, .. } => children.len(),
            Inner::Page(p) => p.len(),
        }
    }

    pub(crate) fn child(&self, i: usize) -> RepositoryResult<ChildRef> {
        match self {
            Inner::Embedded { children, .. } => {
                children.get(i).cloned().ok_or_else(|| out_of_range(i, children.len()))
            }
            Inner::Page(p) => p.child(i).or_repo(),
        }
    }

    fn first_key(&self, i: usize) -> RepositoryResult<Vec<u8>> {
        match self {
            Inner::Embedded { children, .. } => children
                .get(i)
                .map(|c| c.first_key.clone())
                .ok_or_else(|| out_of_range(i, children.len())),
            Inner::Page(p) => p.keys().or_repo()?.get(i).or_repo(),
        }
    }

    /// The first child whose first key `pred` rejects, else `len()`.
    fn partition_point(
        &self,
        mut pred: impl FnMut(&[u8]) -> bool,
    ) -> RepositoryResult<usize> {
        match self {
            Inner::Embedded { children, .. } => {
                Ok(children.partition_point(|c| pred(&c.first_key)))
            }
            Inner::Page(p) => p.keys().or_repo()?.partition_point(pred).or_repo(),
        }
    }

    /// The child whose interval holds `key`.
    pub(crate) fn child_index(&self, key: &[u8]) -> RepositoryResult<usize> {
        Ok(self.partition_point(|k| k <= key)?.saturating_sub(1))
    }

    /// Entries under children `0..i`.
    fn entries_before(&self, i: usize) -> RepositoryResult<u64> {
        let sum = match self {
            Inner::Embedded { children, .. } => children
                .iter()
                .take(i)
                .try_fold(0u64, |acc, c| acc.checked_add(c.entries)),
            Inner::Page(p) => p
                .child_entries()
                .or_repo()?
                .iter()
                .take(i)
                .try_fold(0u64, |acc, n| acc.checked_add(*n)),
        };
        sum.ok_or_else(|| malformed("child entry counts overflow"))
    }

    /// The children whose intervals meet `[lo, hi)`, for `lo < hi`.
    pub(crate) fn overlapping(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> RepositoryResult<Range<usize>> {
        let first = self.child_index(lo)?;
        let last = match hi {
            Some(hi) => self.partition_point(|k| k < hi)?.saturating_sub(1).max(first),
            None => self.len().saturating_sub(1),
        };
        Ok(first..last + 1)
    }
}

/// The children of `node` that meet `ranges[span]`, in key order, each with the part of
/// `span` that meets it. The ranges are in key order and disjoint.
fn children_in(
    node: &Inner<'_>,
    ranges: &[KeyRange],
    span: Range<usize>,
) -> RepositoryResult<Vec<(PageId, Range<usize>)>> {
    let mut out: Vec<(usize, Range<usize>)> = Vec::new();
    for i in span {
        let (lo, hi) = &ranges[i];
        for c in node.overlapping(lo, hi.as_deref())? {
            match out.last_mut() {
                // one child holds the end of a range and the start of the next
                Some((last, met)) if *last == c => met.end = i + 1,
                _ => out.push((c, i..i + 1)),
            }
        }
    }
    out.into_iter().map(|(c, met)| Ok((node.child(c)?.id, met))).collect()
}

/// A tree node reached by a descent.
#[derive(Clone, Debug)]
pub(crate) enum Visit<'a> {
    Leaf(LeafRef<'a>),
    Inner(Inner<'a>),
}

/// The leaf a descending read ends at.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LeafAt<'k> {
    /// The tree's last leaf.
    Last,
    /// The leaf whose key interval holds the key.
    Holding(&'k [u8]),
    /// The last leaf whose first key is below the key.
    Before(&'k [u8]),
}

/// A task aborted when its handle is dropped, e.g. with the scan that started it.
pub(crate) struct AbortOnDrop<T>(pub(crate) crate::rt::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A leaf fetch a scan started, with its place in the scan's window.
type LeafFetch = (OwnedSemaphorePermit, AbortOnDrop<RepositoryResult<Arc<Page>>>);

async fn fetch_internal(
    am: &AssetManager,
    tree: TreeSel,
    level: u8,
    id: &PageId,
) -> RepositoryResult<Arc<Page>> {
    let page = am.fetch_ic3_page(tree.dir(), ObjectKind::Internal, id).await?;
    if page.level() != level {
        return Err(malformed(format!(
            "internal page {id} at level {} where level {level} was expected",
            page.level()
        )));
    }
    Ok(page)
}

/// Walks the subtrees of `children`, children at `level` of a scan's root with the
/// ranges that meet each, in key order, and starts a fetch of each leaf that meets
/// `ranges` as soon as `window` has a permit for it. Runs in its own task, so the
/// scan's reads progress while its reader holds a leaf.
async fn drive_scan(
    am: Arc<AssetManager>,
    tree: TreeSel,
    ranges: Arc<[KeyRange]>,
    level: u8,
    children: Vec<(PageId, Range<usize>)>,
    window: Arc<Semaphore>,
    leaves: mpsc::UnboundedSender<RepositoryResult<LeafFetch>>,
) {
    let walk = async {
        let mut stack = vec![(level, children.into_iter())];
        while let Some((level, mut children)) = stack.pop() {
            let Some((id, met)) = children.next() else { continue };
            stack.push((level, children));
            if level == 1 {
                let permit = Arc::clone(&window)
                    .acquire_owned()
                    .await
                    .map_err(|_| invalid("a closed scan window"))?;
                let am = Arc::clone(&am);
                let fetch = AbortOnDrop(crate::rt::spawn(async move {
                    am.fetch_ic3_page(tree.dir(), tree.leaf_kind(), &id).await
                }));
                if leaves.send(Ok((permit, fetch))).is_err() {
                    // the scan was dropped
                    return Ok(());
                }
                continue;
            }
            let sub = Inner::Page(fetch_internal(&am, tree, level - 1, &id).await?);
            stack.push((level - 1, children_in(&sub, &ranges, met)?.into_iter()));
        }
        Ok(())
    };
    if let Err(err) = walk.await {
        let _gone = leaves.send(Err(err));
    }
}

/// The positions of the entries of `leaf` in each range of `ranges[*next..]` that meets
/// it. Moves `next` past the ranges that end in `leaf`.
fn key_ranges(
    leaf: &LeafRef<'_>,
    ranges: &[KeyRange],
    next: &mut usize,
) -> RepositoryResult<Vec<Range<usize>>> {
    let mut out = Vec::new();
    while let Some((lo, hi)) = ranges.get(*next) {
        let entries = key_range(leaf, lo, hi.as_deref())?;
        // a range that reaches the end of the leaf can continue in the next leaf
        let ends_here = entries.end < leaf.len();
        if !entries.is_empty() {
            out.push(entries);
        }
        if !ends_here {
            break;
        }
        *next += 1;
    }
    Ok(out)
}

/// The positions of the entries of `leaf` in `[lo, hi)`.
pub(crate) fn key_range(
    leaf: &LeafRef<'_>,
    lo: &[u8],
    hi: Option<&[u8]>,
) -> RepositoryResult<Range<usize>> {
    let start = leaf.lower_bound(lo)?;
    let end = match hi {
        Some(hi) => leaf.lower_bound(hi)?,
        None => leaf.len(),
    };
    Ok(start..end.max(start))
}

impl<'a> TreeReader<'a> {
    pub fn new(am: Arc<AssetManager>, snap: &'a SnapshotV3) -> Self {
        TreeReader { am, roots: TreeRoots::Snapshot(snap) }
    }

    pub fn for_repo_info(
        am: Arc<AssetManager>,
        snapshots: &'a TreeRootData,
        ops: &'a TreeRootData,
    ) -> Self {
        TreeReader { am, roots: TreeRoots::RepoInfo { snapshots, ops } }
    }

    /// The reader's snapshot; an error for a repo info reader.
    pub fn snapshot(&self) -> RepositoryResult<&'a SnapshotV3> {
        match self.roots {
            TreeRoots::Snapshot(snap) => Ok(snap),
            TreeRoots::RepoInfo { .. } => {
                Err(invalid("no snapshot in a repo info reader"))
            }
        }
    }

    pub(crate) fn tree_root(&self, tree: TreeSel) -> RepositoryResult<&'a TreeRootData> {
        match (self.roots, tree) {
            // the snapshot has no catalog trees
            (TreeRoots::Snapshot(snap), _) => snap.existing_root(tree),
            (TreeRoots::RepoInfo { snapshots, .. }, TreeSel::CatalogSnapshots) => {
                Ok(snapshots)
            }
            (TreeRoots::RepoInfo { ops, .. }, TreeSel::CatalogOps) => Ok(ops),
            (TreeRoots::RepoInfo { .. }, _) => {
                Err(invalid(format!("no tree {tree:?} in the repo info")))
            }
        }
    }

    pub(crate) fn root(&self, tree: TreeSel) -> RepositoryResult<Visit<'a>> {
        let root = self.tree_root(tree)?;
        match &root.root {
            LeafOrInternal::Leaf(e)
                if root.height == 0 && e.kind() == tree.leaf_kind() =>
            {
                Ok(Visit::Leaf(LeafRef::Embedded(e)))
            }
            LeafOrInternal::Internal { level, children }
                if *level == root.height && *level > 0 && !children.is_empty() =>
            {
                Ok(Visit::Inner(Inner::Embedded { level: *level, children }))
            }
            _ => Err(malformed(format!(
                "{tree:?} tree of height {} with a mismatched root",
                root.height
            ))),
        }
    }

    /// Fetches a child at `level` (0: a leaf).
    pub(crate) async fn fetch_child(
        &self,
        tree: TreeSel,
        level: u8,
        id: &PageId,
    ) -> RepositoryResult<Visit<'a>> {
        if level == 0 {
            let page = self.am.fetch_ic3_page(tree.dir(), tree.leaf_kind(), id).await?;
            return Ok(Visit::Leaf(LeafRef::Page(page)));
        }
        Ok(Visit::Inner(Inner::Page(fetch_internal(&self.am, tree, level, id).await?)))
    }

    pub async fn find(
        &self,
        tree: TreeSel,
        key: &[u8],
    ) -> RepositoryResult<Option<(LeafRef<'a>, usize)>> {
        Ok(self.find_many(tree, &[key.to_vec()]).await?.pop().flatten())
    }

    /// Sorted keys; one round per level; returns, per input key, its leaf and position
    /// if present.
    pub async fn find_many(
        &self,
        tree: TreeSel,
        sorted_keys: &[Vec<u8>],
    ) -> RepositoryResult<Vec<Option<(LeafRef<'a>, usize)>>> {
        if !sorted_keys.is_sorted() {
            return Err(invalid("find_many needs sorted keys"));
        }
        let keys = sorted_keys;
        let mut out = vec![None; keys.len()];
        let mut frontier = match keys.is_empty() {
            true => Vec::new(),
            false => vec![(self.root(tree)?, 0..keys.len())],
        };
        while !frontier.is_empty() {
            let mut next = Vec::new();
            for (visit, range) in frontier {
                let node = match visit {
                    Visit::Leaf(leaf) => {
                        for j in range {
                            if let Some(i) = leaf.find(&keys[j])? {
                                out[j] = Some((leaf.clone(), i));
                            }
                        }
                        continue;
                    }
                    Visit::Inner(node) => node,
                };
                let mut start = range.start;
                while start < range.end {
                    let c = node.child_index(&keys[start])?;
                    let end = match c + 1 < node.len() {
                        true => {
                            let upper = node.first_key(c + 1)?;
                            let rest = &keys[start + 1..range.end];
                            start + 1 + rest.partition_point(|k| *k < upper)
                        }
                        false => range.end,
                    };
                    next.push((node.level() - 1, node.child(c)?.id, start..end));
                    start = end;
                }
            }
            frontier =
                try_join_all(next.into_iter().map(|(level, id, range)| async move {
                    Ok::<_, crate::repository::RepositoryError>((
                        self.fetch_child(tree, level, &id).await?,
                        range,
                    ))
                }))
                .await?;
        }
        Ok(out)
    }

    /// Leaves overlapping `[lo, hi)` in key order, with the entry range inside each
    /// leaf; hi None = unbounded. See [`TreeReader::scan_ranges`].
    pub fn scan<'b>(
        &'b self,
        tree: TreeSel,
        lo: Vec<u8>,
        hi: Option<Vec<u8>>,
    ) -> impl Stream<Item = RepositoryResult<(LeafRef<'a>, Range<usize>)>> + 'b {
        self.scan_ranges(tree, one_range(lo, hi))
    }

    /// Leaves overlapping `ranges` (in key order, disjoint, not empty) in key order, with
    /// the entry range of each range inside each leaf. Leaves without entries in range
    /// are skipped. Once polled, a task walks the tree and keeps up to `scan_read_ahead`
    /// leaf fetches in flight ahead of the caller, whether or not the caller polls.
    pub fn scan_ranges<'b>(
        &'b self,
        tree: TreeSel,
        ranges: Arc<[KeyRange]>,
    ) -> impl Stream<Item = RepositoryResult<(LeafRef<'a>, Range<usize>)>> + 'b {
        try_stream! {
            if !ranges.is_empty() {
                // the first range that can have entries in the next leaf
                let mut next = 0;
                match self.root(tree)? {
                    Visit::Leaf(LeafRef::Embedded(e)) => {
                        let leaf = LeafRef::Embedded(e);
                        for entries in key_ranges(&leaf, &ranges, &mut next)? {
                            yield (leaf.clone(), entries);
                        }
                    }
                    Visit::Leaf(LeafRef::Page(_)) => {
                        Err::<(), _>(malformed("a fetched page as a tree root"))?;
                    }
                    Visit::Inner(root) => {
                        let children = children_in(&root, &ranges, 0..ranges.len())?;
                        let window =
                            Arc::new(Semaphore::new(self.am.ic3_config().scan_read_ahead()));
                        let (tx, mut leaves) = mpsc::unbounded_channel();
                        let mut driver = AbortOnDrop(crate::rt::spawn(drive_scan(
                            Arc::clone(&self.am),
                            tree,
                            Arc::clone(&ranges),
                            root.level(),
                            children,
                            window,
                            tx,
                        )));
                        while let Some(fetched) = leaves.recv().await {
                            let (permit, mut fetch) = fetched?;
                            let page = (&mut fetch.0).await.capture()??;
                            drop(permit);
                            let leaf = LeafRef::Page(page);
                            for entries in key_ranges(&leaf, &ranges, &mut next)? {
                                yield (leaf.clone(), entries);
                            }
                        }
                        // all leaves were sent, unless the walk panicked
                        (&mut driver.0).await.capture()?;
                    }
                }
            }
        }
    }

    /// Up to `n` adjacent leaves ending at `at`, in descending key order. Leaves without
    /// entries are left out. The leaves are fetched concurrently.
    pub(crate) async fn leaves_back(
        &self,
        tree: TreeSel,
        at: LeafAt<'_>,
        n: usize,
    ) -> RepositoryResult<Vec<LeafRef<'a>>> {
        if n == 0 {
            return Ok(Vec::new());
        }
        let mut node = match self.root(tree)? {
            Visit::Leaf(leaf) => {
                let keep = !leaf.is_empty()
                    && match at {
                        LeafAt::Last | LeafAt::Holding(_) => true,
                        LeafAt::Before(key) => leaf.key(0)?.as_slice() < key,
                    };
                return Ok(if keep { vec![leaf] } else { Vec::new() });
            }
            Visit::Inner(root) => root,
        };
        // The internal pages from the root down to level 1, each with the child taken.
        let mut path: Vec<(Inner<'a>, usize)> = Vec::new();
        loop {
            let child = match at {
                LeafAt::Last => node.len().checked_sub(1),
                LeafAt::Holding(key) => Some(node.child_index(key)?),
                LeafAt::Before(key) => {
                    node.partition_point(|first| first < key)?.checked_sub(1)
                }
            };
            let child = match child {
                Some(child) => child,
                None if path.is_empty() => return Ok(Vec::new()),
                None => {
                    return Err(malformed(format!(
                        "{tree:?} page at level {} without the children its parent \
                         lists",
                        node.level()
                    )));
                }
            };
            if node.level() == 1 {
                path.push((node, child));
                break;
            }
            let sub = self.fetch_inner(tree, &node, child).await?;
            path.push((node, child));
            node = sub;
        }

        let mut ids = Vec::new();
        while let Some((node, child)) = path.last() {
            ids.push(node.child(*child)?.id);
            if ids.len() == n {
                break;
            }
            while path.last().is_some_and(|(_, child)| *child == 0) {
                path.pop();
            }
            let Some((_, child)) = path.last_mut() else { break };
            *child -= 1;
            while let Some((node, child)) = path.last()
                && node.level() > 1
            {
                let sub = self.fetch_inner(tree, node, *child).await?;
                let last = sub.len().checked_sub(1).ok_or_else(|| {
                    malformed(format!("{tree:?} internal page without children"))
                })?;
                path.push((sub, last));
            }
        }
        let pages = try_join_all(
            ids.iter().map(|id| self.am.fetch_ic3_page(tree.dir(), tree.leaf_kind(), id)),
        )
        .await?;
        Ok(pages.into_iter().filter(|p| !p.is_empty()).map(LeafRef::Page).collect())
    }

    /// Fetches child `child` of `node`, an internal page above level 1.
    async fn fetch_inner(
        &self,
        tree: TreeSel,
        node: &Inner<'_>,
        child: usize,
    ) -> RepositoryResult<Inner<'a>> {
        let id = node.child(child)?.id;
        match self.fetch_child(tree, node.level() - 1, &id).await? {
            Visit::Inner(sub) => Ok(sub),
            Visit::Leaf(_) => Err(malformed(format!("{tree:?} leaf above level 0"))),
        }
    }

    /// Exact count of keys in `[lo, hi)` using child entry counts; reads only boundary
    /// leaves.
    pub async fn count(
        &self,
        tree: TreeSel,
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> RepositoryResult<u64> {
        if hi.is_some_and(|hi| hi <= lo) {
            return Ok(0);
        }
        let (below_lo, below_hi) =
            futures::try_join!(self.rank(tree, Some(lo)), self.rank(tree, hi))?;
        below_hi.checked_sub(below_lo).ok_or_else(|| {
            malformed(format!("{tree:?} tree has inconsistent entry counts"))
        })
    }

    /// An estimate of the keys in `[lo, hi)` from the embedded root alone, without
    /// reads: exact for a leaf root, else the entries under the root's children that
    /// meet the range.
    pub(crate) fn root_estimate(
        &self,
        tree: TreeSel,
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> RepositoryResult<u64> {
        if hi.is_some_and(|hi| hi <= lo) {
            return Ok(0);
        }
        match self.root(tree)? {
            Visit::Leaf(leaf) => {
                let end = match hi {
                    Some(hi) => leaf.lower_bound(hi)?,
                    None => leaf.len(),
                };
                Ok(end.saturating_sub(leaf.lower_bound(lo)?) as u64)
            }
            Visit::Inner(root) => root.overlapping(lo, hi)?.try_fold(0u64, |acc, i| {
                acc.checked_add(root.child(i)?.entries)
                    .ok_or_else(|| malformed("child entry counts overflow"))
            }),
        }
    }

    /// The number of keys below `key`; all keys for `None`.
    async fn rank(&self, tree: TreeSel, key: Option<&[u8]>) -> RepositoryResult<u64> {
        let mut visit = self.root(tree)?;
        let mut below = 0u64;
        loop {
            let node = match visit {
                Visit::Leaf(leaf) => {
                    let i = match key {
                        Some(key) => leaf.lower_bound(key)?,
                        None => leaf.len(),
                    };
                    return below
                        .checked_add(i as u64)
                        .ok_or_else(|| malformed("child entry counts overflow"));
                }
                Visit::Inner(node) => node,
            };
            let overflow = || malformed("child entry counts overflow");
            let Some(key) = key else {
                return below
                    .checked_add(node.entries_before(node.len())?)
                    .ok_or_else(overflow);
            };
            let c = node.child_index(key)?;
            below = below.checked_add(node.entries_before(c)?).ok_or_else(overflow)?;
            let child = node.child(c)?;
            visit = self.fetch_child(tree, node.level() - 1, &child.id).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, ops::Bound};

    use futures::TryStreamExt as _;

    use proptest::prelude::*;

    use super::*;
    use crate::{
        format::v3::page::{LeafEntries, SnapshotData},
        ic3::{
            pack::build_tree,
            snapshot::SnapshotV3,
            test_utils::{metered_manager, tiny_policy, walk_tree},
        },
    };

    fn snapshot_with_index(root: TreeRootData) -> SnapshotV3 {
        use crate::format::v3::{
            ids::IndexId,
            page::{BTREE_KIND, BTREE_KIND_VERSION, IndexDefData},
        };
        let mut data: SnapshotData = SnapshotV3::initial();
        let def = IndexDefData {
            id: IndexId([1; 16]),
            name: "i".to_string(),
            kind: BTREE_KIND.to_string(),
            kind_version: BTREE_KIND_VERSION,
            definition:
                br#"{"value_type":"int64","pipeline":{"selector":{"attr":"/i"}}}"#
                    .to_vec(),
        };
        data.indexes.push(crate::format::v3::page::IndexEntryData {
            def,
            data: crate::format::v3::page::IndexData::BTree(
                crate::format::v3::page::BTreeIndexData {
                    tree: root,
                    deltas: Vec::new(),
                },
            ),
        });
        SnapshotV3::new(data).unwrap()
    }

    fn model_range<'m>(
        model: &'m BTreeSet<Vec<u8>>,
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> Vec<&'m Vec<u8>> {
        if hi.is_some_and(|hi| hi <= lo) {
            return Vec::new();
        }
        let upper = hi.map_or(Bound::Unbounded, |h| Bound::Excluded(h.to_vec()));
        model.range((Bound::Included(lo.to_vec()), upper)).collect()
    }

    type Key = Vec<u8>;

    /// Short keys over a small alphabet, so that they share prefixes.
    fn key() -> impl Strategy<Value = Key> {
        prop::collection::vec(0u8..6, 1..9)
    }

    async fn check(
        keys: BTreeSet<Key>,
        probes: Vec<Key>,
        ranges: Vec<(Key, Option<Key>)>,
        policy: (u64, u64, u64),
    ) -> Result<(), TestCaseError> {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        let policy = tiny_policy(policy.0, policy.1, policy.2);
        let entries = LeafEntries::BTree(keys.iter().cloned().collect());
        let root = build_tree(&am, tree, entries, &policy)
            .await
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        let snap = snapshot_with_index(root);
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let fail =
            |e: crate::repository::RepositoryError| TestCaseError::fail(e.to_string());

        // Members and probes, sorted with duplicates.
        let mut sorted: Vec<Key> =
            probes.iter().chain(keys.iter().step_by(97)).cloned().collect();
        sorted.sort();
        for k in &sorted {
            let found = reader.find(tree, k).await.map_err(fail)?;
            prop_assert_eq!(found.is_some(), keys.contains(k));
            if let Some((leaf, i)) = found {
                prop_assert_eq!(&leaf.key(i).map_err(fail)?, k);
            }
        }
        let many = reader.find_many(tree, &sorted).await.map_err(fail)?;
        prop_assert_eq!(many.len(), sorted.len());
        for (k, found) in sorted.iter().zip(many) {
            prop_assert_eq!(found.is_some(), keys.contains(k));
            if let Some((leaf, i)) = found {
                prop_assert_eq!(&leaf.key(i).map_err(fail)?, k);
            }
        }

        let mut ranges = ranges;
        ranges.push((vec![0], None));

        // Range lists in key order from the bounds of `ranges`: with gaps, and touching.
        let mut cuts: Vec<Key> = ranges
            .iter()
            .flat_map(|(lo, hi)| [Some(lo.clone()), hi.clone()])
            .flatten()
            .collect();
        cuts.sort();
        cuts.dedup();
        let apart: Vec<KeyRange> =
            cuts.chunks(2).map(|c| (c[0].clone(), c.get(1).cloned())).collect();
        let touching: Vec<KeyRange> =
            cuts.windows(2).map(|w| (w[0].clone(), Some(w[1].clone()))).collect();
        for list in [apart, touching, Vec::new()] {
            let expected: Vec<Key> = list
                .iter()
                .flat_map(|(lo, hi)| model_range(&keys, lo, hi.as_deref()))
                .cloned()
                .collect();
            let leaves: Vec<_> = reader
                .scan_ranges(tree, list.clone().into())
                .try_collect()
                .await
                .map_err(fail)?;
            let mut scanned = Vec::new();
            for (leaf, range) in leaves {
                prop_assert!(!range.is_empty());
                for i in range {
                    scanned.push(leaf.key(i).map_err(fail)?);
                }
            }
            prop_assert_eq!(&scanned, &expected, "scan_ranges {:?}", list);
        }

        for (lo, hi) in ranges {
            let expected = model_range(&keys, &lo, hi.as_deref());
            let leaves: Vec<_> = reader
                .scan(tree, lo.clone(), hi.clone())
                .try_collect()
                .await
                .map_err(fail)?;
            let mut scanned = Vec::new();
            for (leaf, range) in leaves {
                prop_assert!(!range.is_empty());
                if range.len() >= 3 {
                    let inner = range.start + 1..range.end - 1;
                    let got = leaf
                        .keys_iter(inner.clone())
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(fail)?;
                    let want = inner
                        .map(|i| leaf.key(i))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(fail)?;
                    prop_assert_eq!(got, want);
                }
                for i in range {
                    scanned.push(leaf.key(i).map_err(fail)?);
                }
            }
            let expected_owned: Vec<Key> =
                expected.iter().map(|k| (*k).clone()).collect();
            prop_assert_eq!(&scanned, &expected_owned, "scan {:?}..{:?}", lo, hi);
            let count = reader.count(tree, &lo, hi.as_deref()).await.map_err(fail)?;
            prop_assert_eq!(count, expected.len() as u64, "count {:?}..{:?}", lo, hi);
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        #[test]
        fn reads_agree_with_a_model(
            keys in prop_oneof![
                prop::collection::btree_set(key(), 0..50),
                prop::collection::btree_set(key(), 0..50_000),
            ],
            probes in prop::collection::vec(key(), 0..200),
            ranges in prop::collection::vec((key(), prop::option::of(key())), 1..16),
            policy in prop_oneof![
                Just((1024u64, 512u64, 1024u64)),
                Just((2048, 2048, 4096)),
                Just((256, 256, 256)),
            ],
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            rt.block_on(check(keys, probes, ranges, policy))?;
        }
    }

    #[icechunk_macros::tokio_test]
    async fn node_and_chunk_refs_trees_read_back()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::format::{
            NodeId, Path,
            manifest::NativeChunkRef,
            snapshot::ArrayShape,
            v3::{
                fields::split_doc,
                ids::WriterId,
                keys::{chunk_refs_key, node_key},
                record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
            },
        };
        let native = |seq: u64| {
            ChunkPayload::Native(NativeChunkRef {
                writer: WriterId([7; 16]),
                seq,
                offset: seq * 3,
                length: 100 + seq,
            })
        };
        let mut records: Vec<NodeRecord> = (0u32..2_000)
            .map(|i| {
                let path =
                    Path::new(&format!("/group{:02}/array{i:05}", i % 13)).unwrap();
                let body = match i % 3 {
                    0 => RecordBody::Group,
                    _ => RecordBody::Array(ArrayMeta {
                        shape: ArrayShape::new([(8, 2), (6, 3)]).unwrap(),
                        dimension_names: None,
                        key_order: None,
                        refs_stamp: None,
                        refs: match i % 2 {
                            0 => RecordRefs::InTree,
                            _ => RecordRefs::Dense((0..6).map(native).collect()),
                        },
                    }),
                };
                let json = format!(r#"{{"zarr_format":3,"attributes":{{"i":{i}}}}}"#);
                NodeRecord {
                    key: node_key(&path),
                    id: NodeId::new([(i % 251) as u8; 16]),
                    doc: split_doc(json.as_bytes()).unwrap(),
                    body,
                }
            })
            .collect();
        records.sort_by(|a, b| a.key.cmp(&b.key));
        let refs: Vec<(Key, ChunkPayload)> = (0u32..3_000)
            .map(|i| {
                let id = NodeId::new([(i / 100) as u8; 16]);
                let key = chunk_refs_key(&id, &[i % 100 / 10, i % 10], None).unwrap();
                let payload = match i % 4 {
                    0 => ChunkPayload::Inline(bytes::Bytes::from(vec![i as u8; 5])),
                    _ => native(u64::from(i)),
                };
                (key, payload)
            })
            .collect();

        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(2 << 10, 1 << 10, 2 << 10);
        let mut data = SnapshotV3::initial();
        data.nodes =
            build_tree(&am, TreeSel::Nodes, LeafEntries::Node(records.clone()), &policy)
                .await?;
        data.chunk_refs = build_tree(
            &am,
            TreeSel::ChunkRefs,
            LeafEntries::ChunkRefs(refs.clone()),
            &policy,
        )
        .await?;
        assert!(data.nodes.height >= 1 && data.chunk_refs.height >= 1);
        let snap = SnapshotV3::new(data)?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);

        for r in records.iter().step_by(37) {
            let (leaf, i) =
                reader.find(TreeSel::Nodes, &r.key).await?.ok_or("missing node")?;
            assert_eq!(&leaf.node_record(i)?, r);
        }
        let leaves: Vec<_> =
            reader.scan(TreeSel::Nodes, vec![], None).try_collect().await?;
        let mut scanned = Vec::new();
        for (leaf, range) in leaves {
            for i in range {
                scanned.push(leaf.node_record(i)?);
            }
        }
        assert_eq!(scanned, records);

        for (k, p) in refs.iter().step_by(41) {
            let (leaf, i) =
                reader.find(TreeSel::ChunkRefs, k).await?.ok_or("missing ref")?;
            assert_eq!(&leaf.chunk_ref(i)?, p);
        }
        let (lo, hi) = (refs[1_000].0.clone(), refs[2_000].0.clone());
        let leaves: Vec<_> =
            reader.scan(TreeSel::ChunkRefs, lo, Some(hi)).try_collect().await?;
        let mut scanned = Vec::new();
        for (leaf, range) in leaves {
            for i in range {
                scanned.push((leaf.key(i)?, leaf.chunk_ref(i)?));
            }
        }
        assert_eq!(scanned, refs[1_000..2_000]);
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn reads_need_one_fetch_per_level() -> Result<(), Box<dyn std::error::Error>> {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        // Hashed, so that leaves compress poorly.
        let mut keys: Vec<Key> = (0u64..100_000)
            .map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes().to_vec())
            .collect();
        keys.sort();
        let policy = tiny_policy(2048, 2048, 4096);
        let root =
            build_tree(&am, tree, LeafEntries::BTree(keys.clone()), &policy).await?;
        let height = root.height;
        assert!(height >= 2, "height {height}");
        let snap = snapshot_with_index(root);
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        am.clear_ic3_page_cache();
        storage.reset();
        let gets = || {
            storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
        };
        assert!(reader.find(tree, &keys[12_345]).await?.is_some());
        assert_eq!(gets(), u64::from(height));
        // Cached now.
        assert!(reader.find(tree, &keys[12_345]).await?.is_some());
        assert_eq!(gets(), u64::from(height));

        // A count reads at most the two boundary paths.
        am.clear_ic3_page_cache();
        storage.reset();
        let n = reader.count(tree, &keys[100], Some(&keys[99_000])).await?;
        assert_eq!(n, 98_900);
        assert!(gets() <= 2 * u64::from(height), "{} gets", gets());
        storage.reset();
        assert_eq!(reader.count(tree, b"", None).await?, 100_000);
        assert!(gets() <= u64::from(height));
        Ok(())
    }

    fn leaf_keys(leaf: &LeafRef<'_>) -> RepositoryResult<Vec<Key>> {
        leaf.keys_in(0..leaf.len())
    }

    fn all_keys(leaves: &[LeafRef<'_>]) -> RepositoryResult<Vec<Vec<Key>>> {
        leaves.iter().map(leaf_keys).collect()
    }

    #[icechunk_macros::tokio_test]
    async fn leaves_back_of_an_embedded_leaf() -> Result<(), Box<dyn std::error::Error>> {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        let policy = tiny_policy(2048, 2048, 4096);
        let keys: Vec<Key> = (3..8).map(|i| format!("k{i}").into_bytes()).collect();
        let root =
            build_tree(&am, tree, LeafEntries::BTree(keys.clone()), &policy).await?;
        assert_eq!(root.height, 0);
        let snap = snapshot_with_index(root);
        let reader = TreeReader::new(Arc::clone(&am), &snap);

        let last = reader.leaves_back(tree, LeafAt::Last, 3).await?;
        assert!(matches!(last.as_slice(), [LeafRef::Embedded(_)]));
        assert_eq!(all_keys(&last)?, vec![keys.clone()]);
        let holding = reader.leaves_back(tree, LeafAt::Holding(b"k5"), 2).await?;
        assert_eq!(all_keys(&holding)?, vec![keys.clone()]);
        assert!(reader.leaves_back(tree, LeafAt::Before(b"k3"), 1).await?.is_empty());
        let before = reader.leaves_back(tree, LeafAt::Before(b"k4"), 1).await?;
        assert_eq!(all_keys(&before)?, vec![keys.clone()]);
        assert!(reader.leaves_back(tree, LeafAt::Last, 0).await?.is_empty());

        let root = build_tree(&am, tree, LeafEntries::BTree(Vec::new()), &policy).await?;
        assert_eq!(root.height, 0);
        let snap = snapshot_with_index(root);
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        assert!(reader.leaves_back(tree, LeafAt::Last, 1).await?.is_empty());
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn leaves_back_of_a_stored_tree() -> Result<(), Box<dyn std::error::Error>> {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        // Hashed, so that leaves compress poorly.
        let mut keys: Vec<Key> = (0u64..20_000)
            .map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes().to_vec())
            .collect();
        keys.sort();
        let policy = tiny_policy(1024, 256, 256);
        let root = build_tree(&am, tree, LeafEntries::BTree(keys), &policy).await?;
        assert!(root.height >= 3, "height {}", root.height);
        let walked = walk_tree(&am, tree, &root).await?;
        // Per leaf in key order: its keys, and its stored internal pages from the top,
        // as positions in `walked.pages`.
        let mut leaves: Vec<Vec<Key>> = Vec::new();
        let mut ancestors: Vec<Vec<usize>> = Vec::new();
        let mut path: Vec<usize> = Vec::new();
        for (i, page) in walked.pages.iter().enumerate() {
            path.retain(|&p| walked.pages[p].level() > page.level());
            match page.level() {
                0 => {
                    leaves.push(page.keys()?.iter_from(0).collect::<Result<_, _>>()?);
                    ancestors.push(path.clone());
                }
                _ => path.push(i),
            }
        }
        let n = leaves.len();
        assert!(n >= 30, "{n} leaves");
        let snap = snapshot_with_index(root);
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let back = |from: usize, len: usize| -> Vec<Vec<Key>> {
            leaves[from + 1 - len..=from].iter().rev().cloned().collect()
        };

        let got = reader.leaves_back(tree, LeafAt::Last, 1).await?;
        assert_eq!(all_keys(&got)?, back(n - 1, 1));
        let got = reader.leaves_back(tree, LeafAt::Last, n + 5).await?;
        assert_eq!(all_keys(&got)?, back(n - 1, n));
        assert!(reader.leaves_back(tree, LeafAt::Last, 0).await?.is_empty());

        // The run leaves the subtree of a top stored page, and so a level 1 page.
        let j = (3..n)
            .find(|&j| ancestors[j][0] != ancestors[j - 3][0])
            .ok_or("no leaf after a top page boundary")?;
        let inside = &leaves[j][leaves[j].len() / 2];
        let got = reader.leaves_back(tree, LeafAt::Holding(inside), 4).await?;
        assert_eq!(all_keys(&got)?, back(j, 4));
        let got = reader.leaves_back(tree, LeafAt::Holding(b""), 2).await?;
        assert_eq!(all_keys(&got)?, back(0, 1));
        let got = reader.leaves_back(tree, LeafAt::Holding(&[0xff; 9]), 1).await?;
        assert_eq!(all_keys(&got)?, back(n - 1, 1));
        let got = reader.leaves_back(tree, LeafAt::Before(&leaves[j][0]), 2).await?;
        assert_eq!(all_keys(&got)?, back(j - 1, 2));
        assert!(
            reader.leaves_back(tree, LeafAt::Before(&leaves[0][0]), 1).await?.is_empty()
        );

        am.clear_ic3_page_cache();
        storage.reset();
        let got = reader.leaves_back(tree, LeafAt::Last, 8).await?;
        assert_eq!(all_keys(&got)?, back(n - 1, 8));
        let internal: BTreeSet<usize> =
            ancestors[n - 8..].iter().flatten().copied().collect();
        let gets =
            storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests);
        assert_eq!(gets, 8 + internal.len() as u64);
        Ok(())
    }

    fn is_invalid<T>(r: RepositoryResult<T>) -> bool {
        use crate::{
            format::{IcechunkFormatErrorKind, v3::V3Error},
            repository::RepositoryErrorKind,
        };
        matches!(
            r.err().map(|e| e.kind),
            Some(RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                V3Error::Invalid(_)
            )))
        )
    }

    #[icechunk_macros::tokio_test]
    async fn readers_only_serve_their_own_trees() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (snapshots, ops) =
            (TreeSel::CatalogSnapshots.empty_root(), TreeSel::CatalogOps.empty_root());
        let catalog = TreeReader::for_repo_info(Arc::clone(&am), &snapshots, &ops);
        assert_eq!(catalog.tree_root(TreeSel::CatalogSnapshots)?, &snapshots);
        assert_eq!(catalog.tree_root(TreeSel::CatalogOps)?, &ops);
        assert!(is_invalid(catalog.tree_root(TreeSel::Nodes)));
        assert!(is_invalid(catalog.snapshot()));

        let snap = SnapshotV3::new(SnapshotV3::initial())?;
        let reader = TreeReader::new(am, &snap);
        assert_eq!(reader.tree_root(TreeSel::Nodes)?, &snap.data.nodes);
        assert!(std::ptr::eq(reader.snapshot()?, &snap));
        assert!(is_invalid(reader.tree_root(TreeSel::CatalogOps)));
        Ok(())
    }
}
