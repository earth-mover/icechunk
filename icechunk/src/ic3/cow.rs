//! Copy-on-write tree apply (format design §11.1, §11.3): sorted mutations applied to
//! one tree of a snapshot. Only the pages whose key intervals hold mutation keys are
//! fetched, one round per level. Each changed stretch of adjacent leaves under one
//! parent is re-packed as one sequence, and so is each run of adjacent internal pages
//! with a changed child, up to the embedded root; every other page is kept by id. A
//! leaf run splits its stretch: the leaves it brings from another tree, and the
//! stretch's whole unchanged leaves beside it, are kept by id too.
//!
//! An apply is a [`capture`] (descent and merge: the old entries are known after it,
//! nothing is uploaded) and a [`finish`] (packing, uploads, upper levels, root).

use std::{
    collections::{HashMap, HashSet},
    fmt,
    ops::Range,
    sync::Arc,
};

use futures::{future::try_join_all, stream};
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    V3ResultExt as _, invalid, malformed,
    pack::{
        ClosePolicy, Closer, InternalSource, PackedPage, PageSource, Totals, TreePolicy,
        build_upper_levels, pack_pages, upload_all,
    },
    pages::PageDir,
    snapshot::TreeSel,
    tree::TreeReader,
};
use crate::{
    asset_manager::AssetManager,
    format::{
        manifest::ChunkPayload,
        v3::{
            V3Result,
            page::{
                ChildRef, LeafEntries, LeafOrInternal, ObjectKind, Page, PageId,
                TreeRootData, build_internal, build_leaf_range, encode_object,
            },
            record::NodeRecord,
        },
    },
    repository::{RepositoryError, RepositoryResult},
    session::SessionResult,
};

/// Replaces an entry with a function of it: `None` in for an absent key, `None` out
/// deletes.
pub type UpdateFn<I> = Box<dyn FnOnce(Option<I>) -> SessionResult<Option<I>> + Send>;

pub enum Mutation<I> {
    /// Inserts or replaces.
    Put(Vec<u8>, I),
    /// Keeps an existing entry.
    PutIfAbsent(Vec<u8>, I),
    /// A no-op if absent.
    Delete(Vec<u8>),
    /// Every key in `[lo, hi)`.
    DeleteRange(Vec<u8>, Vec<u8>),
    Update(Vec<u8>, UpdateFn<I>),
    /// Inserts a run; the tree must hold no key in the run's range.
    Run(LeafRun<I>),
}

impl<I> Mutation<I> {
    /// The key, or the range's or run's `lo`.
    pub fn key(&self) -> &[u8] {
        match self {
            Mutation::Put(k, _)
            | Mutation::PutIfAbsent(k, _)
            | Mutation::Delete(k)
            | Mutation::DeleteRange(k, _)
            | Mutation::Update(k, _)
            | Mutation::Run(LeafRun { lo: k, .. }) => k,
        }
    }
}

impl<I: fmt::Debug> fmt::Debug for Mutation<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Mutation::Put(k, v) => f.debug_tuple("Put").field(k).field(v).finish(),
            Mutation::PutIfAbsent(k, v) => {
                f.debug_tuple("PutIfAbsent").field(k).field(v).finish()
            }
            Mutation::Delete(k) => f.debug_tuple("Delete").field(k).finish(),
            Mutation::DeleteRange(lo, hi) => {
                f.debug_tuple("DeleteRange").field(lo).field(hi).finish()
            }
            Mutation::Update(k, _) => f.debug_tuple("Update").field(k).finish(),
            Mutation::Run(r) => f.debug_tuple("Run").field(r).finish(),
        }
    }
}

/// One part of a [`LeafRun`], in key order.
#[derive(Debug)]
pub enum RunPiece<I> {
    /// A stored leaf of a tree of the same kind, referenced by page id.
    Leaf(ChildRef),
    /// Entries put one by one.
    Entries(Vec<(Vec<u8>, I)>),
}

/// Entries of another tree of the same kind in the key range `[lo, hi)`. A leaf
/// piece's keys must lie in the range and before the next piece's keys.
#[derive(Debug)]
pub struct LeafRun<I> {
    pub(crate) lo: Vec<u8>,
    pub(crate) hi: Vec<u8>,
    pub(crate) pieces: Vec<RunPiece<I>>,
}

/// Keyed entries, in key order.
type Entries<I> = Vec<(Vec<u8>, I)>;

/// The item type of each tree kind: [`NodeRecord`] (nodes), [`ChunkPayload`] (chunk
/// refs), `()` (index), `bool` (delta put flag), `Vec<u8>` (record value). A
/// replacement by an equal item leaves the tree unchanged.
pub trait CowItem: Clone + PartialEq + fmt::Debug + Send + Sync + 'static {
    fn leaf_kind() -> ObjectKind;
    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>>;
    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries>;
}

fn wrong_leaf<T>(leaf: &LeafEntries, want: ObjectKind) -> RepositoryResult<T> {
    Err(malformed(format!("a {:?} where a {want:?} was expected", leaf.kind())))
}

impl CowItem for NodeRecord {
    fn leaf_kind() -> ObjectKind {
        ObjectKind::NodeLeaf
    }

    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>> {
        match leaf {
            LeafEntries::Node(v) => {
                Ok(v.into_iter().map(|r| (r.key.clone(), r)).collect())
            }
            other => wrong_leaf(&other, Self::leaf_kind()),
        }
    }

    /// Each record's own key must equal its entry key.
    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries> {
        entries
            .into_iter()
            .map(|(k, r)| match k == r.key {
                true => Ok(r),
                false => {
                    Err(invalid(format!("node record keyed {:?} put under {k:?}", r.key)))
                }
            })
            .collect::<RepositoryResult<_>>()
            .map(LeafEntries::Node)
    }
}

impl CowItem for ChunkPayload {
    fn leaf_kind() -> ObjectKind {
        ObjectKind::ChunkRefsLeaf
    }

    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>> {
        match leaf {
            LeafEntries::ChunkRefs(v) => Ok(v),
            other => wrong_leaf(&other, Self::leaf_kind()),
        }
    }

    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries> {
        Ok(LeafEntries::ChunkRefs(entries))
    }
}

impl CowItem for () {
    fn leaf_kind() -> ObjectKind {
        ObjectKind::BTreeLeaf
    }

    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>> {
        match leaf {
            LeafEntries::BTree(v) => Ok(v.into_iter().map(|k| (k, ())).collect()),
            other => wrong_leaf(&other, Self::leaf_kind()),
        }
    }

    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries> {
        Ok(LeafEntries::BTree(entries.into_iter().map(|(k, ())| k).collect()))
    }
}

impl CowItem for bool {
    fn leaf_kind() -> ObjectKind {
        ObjectKind::BTreeDeltaLeaf
    }

    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>> {
        match leaf {
            LeafEntries::BTreeDelta(v) => Ok(v),
            other => wrong_leaf(&other, Self::leaf_kind()),
        }
    }

    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries> {
        Ok(LeafEntries::BTreeDelta(entries))
    }
}

impl CowItem for Vec<u8> {
    fn leaf_kind() -> ObjectKind {
        ObjectKind::RecordLeaf
    }

    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>> {
        match leaf {
            LeafEntries::Record(v) => Ok(v),
            other => wrong_leaf(&other, Self::leaf_kind()),
        }
    }

    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries> {
        Ok(LeafEntries::Record(entries))
    }
}

#[derive(Debug)]
pub struct CowOutcome<I> {
    pub root: TreeRootData,
    /// As [`Captured::old`].
    pub old: Vec<(Vec<u8>, I)>,
    /// False when no stretch changed: `root` is then the input root.
    pub changed: bool,
}

/// Children `range` of the page at position `pi` of a level: `(pi, range)`.
type Children = (usize, Range<usize>);

/// An internal page the descent reached.
#[derive(Debug)]
struct Visited {
    /// 0 for the embedded root.
    stored_len: u64,
    level: u8,
    children: Vec<ChildRef>,
    /// Its position in the level above and its child index there; `None` for the root.
    parent: Option<(usize, usize)>,
}

#[derive(Debug)]
enum LeafInput {
    Page(Arc<Page>),
    Embedded(LeafEntries),
}

/// A leaf the descent reached.
#[derive(Debug)]
struct Reached {
    /// As its parent lists it; `None` for the embedded root.
    child: Option<ChildRef>,
    stored_len: u64,
    leaf: LeafInput,
    parent: Option<(usize, usize)>,
    /// The mutations routed to it.
    muts: Range<usize>,
}

/// A part of a stretch's merge, in key order.
#[derive(Debug)]
enum Segment<I> {
    /// Merged entries, to pack.
    Entries(Entries<I>),
    /// Input leaves `range` of the stretch, unchanged: kept by id.
    Kept(Range<usize>),
    /// Leaves of another tree.
    Reused(Vec<ChildRef>),
}

/// A stretch of adjacent leaves under one parent whose merge changed an entry.
#[derive(Debug)]
struct Stretch<I> {
    /// `None` for the embedded root leaf.
    parent: Option<Children>,
    /// Its stored leaves, as their parent lists them; empty for the embedded root.
    inputs: Vec<ChildRef>,
    /// In key order.
    segments: Vec<Segment<I>>,
}

/// An apply after its reads; see [`capture`] and [`finish`].
#[derive(Debug)]
pub struct Captured<I> {
    tree: TreeSel,
    root: TreeRootData,
    /// The internal pages reached, per level from the root down to level 1, each level
    /// in key order. Empty for a tree of height 0.
    levels: Vec<Vec<Visited>>,
    /// In key order.
    stretches: Vec<Stretch<I>>,
    inserted: u64,
    removed: u64,
    old: Entries<I>,
    /// Entries the mutations inserted or replaced, in key order; only kept by
    /// [`capture_with_new`].
    new: Entries<I>,
    /// Stored leaves the stretches replace (all but the kept ones), and their stored
    /// bytes.
    replaced: (u64, u64),
    /// Decoded bytes and entries of the leaves read.
    read: (u64, u64),
}

impl<I: CowItem> Captured<I> {
    /// Entries replaced or deleted by the mutations, with their keys, in key order. A
    /// replacement by an equal item counts; a kept `PutIfAbsent` does not.
    pub fn old(&self) -> &[(Vec<u8>, I)] {
        &self.old
    }

    /// Entries inserted or replaced by the mutations, with their keys, in key order;
    /// empty unless captured by [`capture_with_new`]. A replacement by an equal item
    /// counts; a kept `PutIfAbsent` does not.
    pub fn new_entries(&self) -> &[(Vec<u8>, I)] {
        &self.new
    }
}

/// [`capture`] then [`finish`].
pub async fn apply<I: CowItem>(
    reader: &TreeReader<'_>,
    am: &AssetManager,
    tree: TreeSel,
    muts: Vec<Mutation<I>>,
    policy: &TreePolicy,
) -> SessionResult<CowOutcome<I>> {
    let captured = capture(reader, tree, muts).await?;
    finish(am, captured, policy).await
}

/// The reads and merges of an apply of `muts` to `tree` of the reader's snapshot.
/// Mutations must be sorted by key, one per key (a `DeleteRange` or a run by `lo`,
/// non-empty, with no other mutation's key in it). One round per level fetches only
/// the pages whose key intervals hold mutation keys; the touched leaves, by stretches
/// of adjacent leaves under one parent, are merged with their mutations. A stretch
/// whose merge inserts, removes and replaces nothing (a `PutIfAbsent` of a present key,
/// a `Delete` of an absent one, a replacement by an equal item) keeps its leaves. A run
/// whose range holds a key of the tree fails the apply. Uploads nothing.
pub async fn capture<I: CowItem>(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    muts: Vec<Mutation<I>>,
) -> SessionResult<Captured<I>> {
    capture_inner(reader, tree, muts, false).await
}

/// [`capture`], also keeping the entries the mutations put ([`Captured::new_entries`]);
/// runs are refused.
pub async fn capture_with_new<I: CowItem>(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    muts: Vec<Mutation<I>>,
) -> SessionResult<Captured<I>> {
    capture_inner(reader, tree, muts, true).await
}

async fn capture_inner<I: CowItem>(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    muts: Vec<Mutation<I>>,
    keep_new: bool,
) -> SessionResult<Captured<I>> {
    if tree.leaf_kind() != I::leaf_kind() {
        return Err(invalid(format!(
            "{:?} mutations for the {tree:?} tree",
            I::leaf_kind()
        )))
        .inject();
    }
    check_order(&muts).inject()?;
    if keep_new && muts.iter().any(|m| matches!(m, Mutation::Run(_))) {
        return Err(invalid("a leaf run in an apply that keeps the entries it puts"))
            .inject();
    }
    let root = reader.tree_root(tree).inject()?.clone();
    // Owned bounds, so the descent holds no borrow of the closures (not `Sync`).
    let bounds: Vec<(Vec<u8>, Option<Vec<u8>>)> = muts
        .iter()
        .map(|m| match m {
            Mutation::DeleteRange(lo, hi) | Mutation::Run(LeafRun { lo, hi, .. }) => {
                (lo.clone(), Some(hi.clone()))
            }
            m => (m.key().to_vec(), None),
        })
        .collect();
    let (levels, leaves) = descend(&reader.am, tree, &root, &bounds).await.inject()?;

    let read = leaves
        .iter()
        .filter_map(|l| match &l.leaf {
            LeafInput::Page(p) => Some((p.decoded_len() as u64, p.len() as u64)),
            LeafInput::Embedded(_) => None,
        })
        .fold((0, 0), |(b, n), (pb, pn)| (b + pb, n + pn));
    let groups = sibling_spans(&leaves, |l| l.parent);
    let mut muts: Vec<Option<Mutation<I>>> = muts.into_iter().map(Some).collect();
    let mut leaves: Vec<Option<Reached>> = leaves.into_iter().map(Some).collect();
    let mut jobs = Vec::with_capacity(groups.len());
    for group in groups {
        let stretch: Vec<Reached> =
            leaves[group].iter_mut().filter_map(Option::take).collect();
        let (Some(first), Some(last)) = (stretch.first(), stretch.last()) else {
            continue;
        };
        let parent = first.parent.map(|(pi, c)| (pi, c..c + stretch.len()));
        let stretch_muts =
            take_muts(&mut muts, &bounds, first.muts.start..last.muts.end).inject()?;
        let (inputs, lens): (Vec<ChildRef>, Vec<u64>) = stretch
            .iter()
            .filter_map(|l| l.child.clone().map(|c| (c, l.stored_len)))
            .unzip();
        let leaves: Vec<LeafInput> = stretch.into_iter().map(|l| l.leaf).collect();
        let merged = reader
            .am
            .run_blocking(move || Ok(merge_stretch(leaves, stretch_muts, keep_new)));
        jobs.push(async move {
            let merged = merged.await.inject()??;
            Ok::<_, crate::session::SessionError>((parent, inputs, lens, merged))
        });
    }
    if let Some(j) = muts
        .iter()
        .position(|m| m.as_ref().is_some_and(|m| !matches!(m, Mutation::DeleteRange(..))))
    {
        return Err(invalid(format!("mutation {j} reached no leaf"))).inject();
    }
    drop((muts, bounds));

    let mut captured = Captured {
        tree,
        root,
        levels,
        stretches: Vec::new(),
        inserted: 0,
        removed: 0,
        old: Vec::new(),
        new: Vec::new(),
        replaced: (0, 0),
        read,
    };
    for (parent, inputs, lens, m) in try_join_all(jobs).await? {
        captured.inserted += m.inserted;
        captured.removed += m.removed;
        captured.old.extend(m.old);
        captured.new.extend(m.new);
        if !m.changed {
            continue;
        }
        let mut kept = vec![false; inputs.len()];
        for s in &m.segments {
            if let Segment::Kept(r) = s {
                kept[r.clone()].fill(true);
            }
        }
        for (len, _) in lens.iter().zip(&kept).filter(|(_, k)| !**k) {
            captured.replaced.0 += 1;
            captured.replaced.1 += len;
        }
        captured.stretches.push(Stretch { parent, inputs, segments: m.segments });
    }
    Ok(captured)
}

/// Mutations ascend by key, ranges and runs by `lo` and are non-empty, and no key
/// falls below the `hi` of a range or run before it.
fn check_order<I>(muts: &[Mutation<I>]) -> RepositoryResult<()> {
    // The bound the next key must reach: strictly above a key, at least a range's `hi`.
    let mut prev: Option<(&[u8], bool)> = None;
    for (j, m) in muts.iter().enumerate() {
        let k = m.key();
        match m {
            Mutation::DeleteRange(lo, hi) | Mutation::Run(LeafRun { lo, hi, .. })
                if lo >= hi =>
            {
                return Err(invalid(format!("mutation {j}: empty range")));
            }
            Mutation::Run(run) => check_pieces(run)?,
            _ => {}
        }
        if let Some((bound, strict)) = prev
            && (k < bound || (strict && k == bound))
        {
            return Err(invalid(format!(
                "mutation {j} out of order or overlapping another"
            )));
        }
        prev = Some(match m {
            Mutation::DeleteRange(_, hi) | Mutation::Run(LeafRun { hi, .. }) => {
                (hi, false)
            }
            _ => (k, true),
        });
    }
    Ok(())
}

/// The keys a run's pieces show before any read (entry keys and leaf first keys)
/// ascend inside its range, and each leaf piece is one page with entries.
fn check_pieces<I>(run: &LeafRun<I>) -> RepositoryResult<()> {
    let LeafRun { lo, hi, pieces } = run;
    let bad = |what: &str| invalid(format!("leaf run {lo:?}..{hi:?}: {what}"));
    if pieces
        .iter()
        .any(|p| matches!(p, RunPiece::Leaf(c) if c.objects != 1 || c.entries == 0))
    {
        return Err(bad("a leaf piece that is not one page with entries"));
    }
    let keys = pieces.iter().flat_map(|p| {
        let (first, entries): (_, &[_]) = match p {
            RunPiece::Leaf(c) => (Some(c.first_key.as_slice()), &[]),
            RunPiece::Entries(v) => (None, v.as_slice()),
        };
        first.into_iter().chain(entries.iter().map(|(k, _)| k.as_slice()))
    });
    let mut prev: Option<&[u8]> = None;
    for k in keys {
        if k < lo.as_slice() || k >= hi.as_slice() || prev.is_some_and(|p| p >= k) {
            return Err(bad("pieces out of order or outside the range"));
        }
        prev = Some(k);
    }
    Ok(())
}

fn occupied(lo: &[u8], hi: &[u8]) -> RepositoryError {
    invalid(format!("leaf run {lo:?}..{hi:?}: the tree holds keys in its range"))
}

/// The children of a page holding keys of `bounds[r]`, ascending, each with the
/// mutations routed to it: for a key, the last child whose first key is at most the
/// key (else child 0); for a range, every child whose interval meets it.
fn select_children(
    children: &[ChildRef],
    bounds: &[(Vec<u8>, Option<Vec<u8>>)],
    r: Range<usize>,
) -> Vec<(usize, Range<usize>)> {
    let child_of = |k: &[u8]| {
        children.partition_point(|c| c.first_key.as_slice() <= k).saturating_sub(1)
    };
    let mut out: Vec<(usize, Range<usize>)> = Vec::new();
    for (j, (k, hi)) in bounds.iter().enumerate().take(r.end).skip(r.start) {
        let first = child_of(k);
        let last = match hi {
            Some(hi) => children
                .partition_point(|c| c.first_key.as_slice() < hi.as_slice())
                .saturating_sub(1)
                .max(first),
            None => first,
        };
        for c in first..=last {
            match out.last_mut() {
                Some((lc, mr)) if *lc == c => mr.end = j + 1,
                _ => out.push((c, j..j + 1)),
            }
        }
    }
    out
}

fn internal_children(page: &Page) -> RepositoryResult<Vec<ChildRef>> {
    (0..page.len()).map(|i| page.child(i)).collect::<V3Result<_>>().or_repo()
}

/// Fetches an internal page at `level`, with its children and stored length.
async fn fetch_internal(
    am: &AssetManager,
    dir: PageDir,
    level: u8,
    id: &PageId,
) -> RepositoryResult<(Vec<ChildRef>, u64)> {
    let (page, stored_len) =
        am.fetch_ic3_page_sized(dir, ObjectKind::Internal, id).await?;
    if page.level() != level || page.is_empty() {
        return Err(malformed(format!(
            "internal page {id} at level {} with {} children where level {level} was \
             expected",
            page.level(),
            page.len()
        )));
    }
    Ok((internal_children(&page)?, stored_len))
}

/// One round per level from the root down, fetching the pages holding mutation keys;
/// returns the internal pages and the leaves reached, in key order.
async fn descend(
    am: &AssetManager,
    tree: TreeSel,
    root: &TreeRootData,
    bounds: &[(Vec<u8>, Option<Vec<u8>>)],
) -> RepositoryResult<(Vec<Vec<Visited>>, Vec<Reached>)> {
    let n = bounds.len();
    let (level, children) = match &root.root {
        LeafOrInternal::Leaf(e) if root.height == 0 && e.kind() == tree.leaf_kind() => {
            let leaves = match n {
                0 => Vec::new(),
                _ => vec![Reached {
                    child: None,
                    stored_len: 0,
                    leaf: LeafInput::Embedded(e.clone()),
                    parent: None,
                    muts: 0..n,
                }],
            };
            return Ok((Vec::new(), leaves));
        }
        LeafOrInternal::Internal { level, children }
            if *level == root.height && *level > 0 && !children.is_empty() =>
        {
            (*level, children)
        }
        _ => {
            return Err(malformed(format!(
                "{tree:?} tree of height {} with a mismatched root",
                root.height
            )));
        }
    };
    if n == 0 {
        return Ok((Vec::new(), Vec::new()));
    }
    let root_page =
        Visited { stored_len: 0, level, children: children.clone(), parent: None };
    let mut levels = vec![vec![root_page]];
    let mut ranges: Vec<Range<usize>> = std::iter::once(0..n).collect();
    loop {
        let pages = levels.last().map(Vec::as_slice).unwrap_or_default();
        let level = pages.first().map_or(1, |p| p.level);
        let mut targets = Vec::new();
        for (pi, (page, r)) in pages.iter().zip(&ranges).enumerate() {
            for (c, mr) in select_children(&page.children, bounds, r.clone()) {
                targets.push(((pi, c), page.children[c].clone(), mr));
            }
        }
        if level == 1 {
            let leaves = try_join_all(targets.into_iter().map(
                |(parent, child, muts)| async move {
                    let (page, stored_len) = am
                        .fetch_ic3_page_sized(tree.dir(), tree.leaf_kind(), &child.id)
                        .await?;
                    Ok::<_, RepositoryError>(Reached {
                        child: Some(child),
                        stored_len,
                        leaf: LeafInput::Page(page),
                        parent: Some(parent),
                        muts,
                    })
                },
            ))
            .await?;
            return Ok((levels, leaves));
        }
        let fetched =
            try_join_all(targets.into_iter().map(|(parent, child, muts)| async move {
                let (children, stored_len) =
                    fetch_internal(am, tree.dir(), level - 1, &child.id).await?;
                let page = Visited {
                    stored_len,
                    level: level - 1,
                    children,
                    parent: Some(parent),
                };
                Ok::<_, RepositoryError>((page, muts))
            }))
            .await?;
        let (pages, next): (Vec<_>, Vec<_>) = fetched.into_iter().unzip();
        levels.push(pages);
        ranges = next;
    }
}

/// The mutations `muts[keys]` of one stretch: its point mutations and runs, taken, and
/// copies of the ranges, which may reach further stretches. A run reaching a second
/// stretch meets a key of the tree in its range.
fn take_muts<I>(
    muts: &mut [Option<Mutation<I>>],
    bounds: &[(Vec<u8>, Option<Vec<u8>>)],
    keys: Range<usize>,
) -> RepositoryResult<Vec<Mutation<I>>> {
    let mut out = Vec::with_capacity(keys.len());
    for j in keys {
        let m = match (&muts[j], &bounds[j]) {
            (Some(Mutation::DeleteRange(lo, hi)), _) => {
                Mutation::DeleteRange(lo.clone(), hi.clone())
            }
            (None, (lo, Some(hi))) => return Err(occupied(lo, hi)),
            _ => muts[j]
                .take()
                .ok_or_else(|| invalid(format!("mutation {j} routed twice")))?,
        };
        out.push(m);
    }
    Ok(out)
}

/// Maximal spans of adjacent items with the same parent page and consecutive child
/// indices, as ranges of `items`; items without a parent form one span.
fn sibling_spans<T>(
    items: &[T],
    parent: impl Fn(&T) -> Option<(usize, usize)>,
) -> Vec<Range<usize>> {
    let mut out: Vec<Range<usize>> = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let joins = i > 0
            && match (parent(&items[i - 1]), parent(item)) {
                (Some((pa, ca)), Some((pb, cb))) => pa == pb && ca + 1 == cb,
                (None, None) => true,
                _ => false,
            };
        match out.last_mut() {
            Some(r) if joins => r.end = i + 1,
            _ => out.push(i..i + 1),
        }
    }
    out
}

/// One stretch's merge.
struct Merged<I> {
    /// In key order.
    segments: Vec<Segment<I>>,
    /// Whether an entry was inserted, removed or replaced by an unequal item.
    changed: bool,
    inserted: u64,
    removed: u64,
    /// In key order.
    old: Entries<I>,
    /// In key order; empty unless kept.
    new: Entries<I>,
}

fn merge_stretch<I: CowItem>(
    inputs: Vec<LeafInput>,
    muts: Vec<Mutation<I>>,
    keep_new: bool,
) -> SessionResult<Merged<I>> {
    let stored = inputs.iter().all(|l| matches!(l, LeafInput::Page(_)));
    let leaves = inputs
        .into_iter()
        .map(|input| {
            let leaf = match input {
                LeafInput::Page(p) => p.entries().or_repo().inject()?,
                LeafInput::Embedded(e) => e,
            };
            I::decompose(leaf).inject()
        })
        .collect::<SessionResult<Vec<_>>>()?;
    merge(leaves, stored, muts, keep_new)
}

/// A stretch's input entries, consumed in key order.
struct Cursor<I> {
    it: std::iter::Peekable<std::vec::IntoIter<(Vec<u8>, I)>>,
    /// Entries consumed.
    pos: usize,
}

impl<I> Cursor<I> {
    fn next_if(&mut self, f: impl FnOnce(&[u8]) -> bool) -> Option<(Vec<u8>, I)> {
        let e = self.it.next_if(|(k, _)| f(k))?;
        self.pos += 1;
        Some(e)
    }

    fn peek_key(&mut self) -> Option<&[u8]> {
        self.it.peek().map(|(k, _)| k.as_slice())
    }

    /// Moves the entries below `key` to `out`.
    fn copy_below(&mut self, out: &mut Entries<I>, key: &[u8]) {
        while let Some(e) = self.next_if(|k| k < key) {
            out.push(e);
        }
    }
}

/// The segments of a merge: the closed ones and the open one.
struct Segments<I> {
    done: Vec<Segment<I>>,
    open: Entries<I>,
    /// Input entries consumed before the open segment.
    start: usize,
    /// Whether the open segment has an entry inserted, removed or replaced by an
    /// unequal item, or one of a run.
    dirty: bool,
    /// The input position of each leaf's first entry, then the input length; `None`
    /// when the input is the embedded root.
    starts: Option<Vec<usize>>,
}

impl<I> Segments<I> {
    /// Closes the open segment at input position `pos`: kept if it is clean and spans
    /// whole stored leaves, else its entries, if any, joined to the segment before
    /// when that holds entries too.
    fn close(&mut self, pos: usize) {
        let entries = std::mem::take(&mut self.open);
        // The first leaf starting at `p`, if one does.
        let leaf_at = |p: usize| {
            let starts = self.starts.as_ref()?;
            let i = starts.partition_point(|&s| s < p);
            (starts.get(i) == Some(&p)).then_some(i)
        };
        let kept = match (self.dirty, leaf_at(self.start), leaf_at(pos)) {
            (false, Some(a), Some(b)) if a < b => Some(a..b),
            _ => None,
        };
        match (kept, self.done.last_mut()) {
            (Some(r), _) => self.done.push(Segment::Kept(r)),
            (None, _) if entries.is_empty() => {}
            (None, Some(Segment::Entries(before))) => before.extend(entries),
            (None, _) => self.done.push(Segment::Entries(entries)),
        }
        self.start = pos;
        self.dirty = false;
    }

    /// Closes the open segment at `pos` and appends `leaf` to the reused leaves.
    fn reuse(&mut self, pos: usize, leaf: ChildRef) {
        self.close(pos);
        match self.done.last_mut() {
            Some(Segment::Reused(leaves)) => leaves.push(leaf),
            _ => self.done.push(Segment::Reused(vec![leaf])),
        }
    }
}

/// A stretch's entries, per input leaf in key order, merged with its mutations
/// (sorted). A run closes the open segment at its `lo`, so that the part before it can
/// be kept; its leaves are reused and its entries join the merged entries around them.
/// Without runs there is one segment.
fn merge<I: CowItem>(
    leaves: Vec<Entries<I>>,
    stored: bool,
    muts: Vec<Mutation<I>>,
    keep_new: bool,
) -> SessionResult<Merged<I>> {
    let starts: Vec<usize> = std::iter::once(0)
        .chain(leaves.iter().scan(0, |n, l| {
            *n += l.len();
            Some(*n)
        }))
        .collect();
    let entries: Entries<I> = leaves.into_iter().flatten().collect();
    if entries.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(malformed("leaf keys out of order")).inject();
    }
    let total = entries.len();
    let mut m = Merged {
        segments: Vec::new(),
        changed: false,
        inserted: 0,
        removed: 0,
        old: Vec::new(),
        new: Vec::new(),
    };
    let mut segs = Segments {
        done: Vec::new(),
        open: Vec::with_capacity(entries.len() + muts.len()),
        start: 0,
        dirty: false,
        starts: stored.then_some(starts),
    };
    let mut replaced = false;
    let mut cur = Cursor { it: entries.into_iter().peekable(), pos: 0 };
    for mu in muts {
        let (existing, new) = match mu {
            Mutation::DeleteRange(lo, hi) => {
                cur.copy_below(&mut segs.open, &lo);
                while let Some(e) = cur.next_if(|k| k < hi.as_slice()) {
                    m.removed += 1;
                    m.old.push(e);
                    segs.dirty = true;
                }
                continue;
            }
            Mutation::Run(LeafRun { lo, hi, pieces }) => {
                cur.copy_below(&mut segs.open, &lo);
                if cur.peek_key().is_some_and(|k| k < hi.as_slice()) {
                    return Err(occupied(&lo, &hi)).inject();
                }
                segs.close(cur.pos);
                let too_many =
                    || invalid(format!("leaf run {lo:?}..{hi:?}: too many entries"));
                for piece in pieces {
                    let n = match &piece {
                        RunPiece::Entries(v) => v.len() as u64,
                        RunPiece::Leaf(c) => c.entries,
                    };
                    m.inserted =
                        m.inserted.checked_add(n).ok_or_else(too_many).inject()?;
                    match piece {
                        RunPiece::Entries(v) => {
                            segs.dirty |= !v.is_empty();
                            segs.open.extend(v);
                        }
                        RunPiece::Leaf(c) => segs.reuse(cur.pos, c),
                    }
                }
                continue;
            }
            mu => {
                cur.copy_below(&mut segs.open, mu.key());
                let existing = cur.next_if(|k| k == mu.key());
                match (mu, existing) {
                    (Mutation::PutIfAbsent(_, _), Some(e)) => {
                        segs.open.push(e);
                        continue;
                    }
                    (Mutation::Put(k, v) | Mutation::PutIfAbsent(k, v), e) => {
                        (e, Some((k, v)))
                    }
                    (Mutation::Delete(_), e) => (e, None),
                    (Mutation::Update(k, f), e) => {
                        let new = f(e.as_ref().map(|(_, v)| v.clone()))?;
                        (e, new.map(|v| (k, v)))
                    }
                    (Mutation::DeleteRange(..) | Mutation::Run(_), _) => continue,
                }
            }
        };
        match (existing, new) {
            (Some(e), Some(n)) => {
                if e.1 != n.1 {
                    replaced = true;
                    segs.dirty = true;
                }
                m.old.push(e);
                if keep_new {
                    m.new.push(n.clone());
                }
                segs.open.push(n);
            }
            (Some(e), None) => {
                m.removed += 1;
                m.old.push(e);
                segs.dirty = true;
            }
            (None, Some(n)) => {
                m.inserted += 1;
                if keep_new {
                    m.new.push(n.clone());
                }
                segs.open.push(n);
                segs.dirty = true;
            }
            (None, None) => {}
        }
    }
    segs.open.extend(cur.it);
    segs.close(total);
    m.segments = segs.done;
    m.changed = replaced || m.inserted > 0 || m.removed > 0;
    Ok(m)
}

/// Entries `start..start + len` of `src`.
struct Slice<'a, S> {
    src: &'a S,
    start: usize,
    len: usize,
}

impl<S: PageSource> Slice<'_, S> {
    fn shift(&self, r: Range<usize>) -> Range<usize> {
        r.start + self.start..r.end + self.start
    }
}

impl<S: PageSource> PageSource for Slice<'_, S> {
    fn kind(&self) -> ObjectKind {
        self.src.kind()
    }

    fn len(&self) -> usize {
        self.len
    }

    fn key(&self, i: usize) -> &[u8] {
        self.src.key(self.start + i)
    }

    fn estimate(&self, i: usize) -> u64 {
        self.src.estimate(self.start + i)
    }

    fn entries(&self, range: Range<usize>) -> V3Result<u64> {
        self.src.entries(self.shift(range))
    }

    fn below(&self, range: Range<usize>) -> V3Result<(u64, u64)> {
        self.src.below(self.shift(range))
    }

    fn build(&self, range: Range<usize>) -> V3Result<Vec<u8>> {
        self.src.build(self.shift(range))
    }
}

/// Packs `src` into pages, then rebalances them; none for an empty `src`.
pub(crate) fn pack_rebalanced<S: PageSource>(
    src: &S,
    policy: ClosePolicy,
    min_entries: usize,
) -> V3Result<Vec<PackedPage>> {
    if src.len() == 0 {
        return Ok(Vec::new());
    }
    let mut pages = Vec::new();
    pack_pages(src, &mut Closer::new(policy), min_entries, |p| {
        pages.push(p);
        Ok(())
    })?;
    rebalance(src, &mut pages, policy, min_entries)?;
    Ok(pages)
}

/// If the last page stores under half the stored target, the last two pages are
/// re-packed into two of about equal stored size: the first closes at half their
/// stored total, the second takes the rest. They stay as packed if the first takes
/// everything, or if the rest has fewer than `min_entries` entries or exceeds the
/// decoded cap.
fn rebalance<S: PageSource>(
    src: &S,
    pages: &mut Vec<PackedPage>,
    policy: ClosePolicy,
    min_entries: usize,
) -> V3Result<()> {
    let n = pages.len();
    let (Some(prev), Some(last)) = (n.checked_sub(2), n.checked_sub(1)) else {
        return Ok(());
    };
    let (prev_len, last_len) =
        (pages[prev].stored.len() as u64, pages[last].stored.len() as u64);
    if last_len * 2 >= policy.stored_target {
        return Ok(());
    }
    let tail = pages[prev].range.start..pages[last].range.end;
    let sub = Slice { src, start: tail.start, len: tail.len() };
    let half = ClosePolicy { stored_target: (prev_len + last_len).div_ceil(2), ..policy };
    let mut first = None;
    pack_pages(&sub, &mut Closer::new(half), min_entries, |p| {
        if first.is_none() {
            first = Some(p);
        }
        Ok(())
    })?;
    let Some(mut first) = first else { return Ok(()) };
    let rest = first.range.end..sub.len();
    if rest.len() < min_entries.max(1) {
        return Ok(());
    }
    let payload = sub.build(rest.clone())?;
    if payload.len() as u64 > policy.decoded_cap {
        return Ok(());
    }
    let stored = encode_object(sub.kind(), &payload, policy.zstd_level)?;
    let second = PackedPage {
        range: sub.shift(rest.clone()),
        first_key: sub.key(rest.start).to_vec(),
        entries: sub.entries(rest.clone())?,
        below: sub.below(rest)?,
        decoded_len: payload.len() as u64,
        stored,
    };
    first.range = sub.shift(first.range);
    pages.truncate(prev);
    pages.extend([first, second]);
    Ok(())
}

/// A part of a packed stretch, in key order.
#[derive(Debug)]
enum Part {
    /// New leaves of merged entries, not uploaded yet.
    Packed { entries: LeafEntries, pages: Vec<PackedPage> },
    /// Stored leaves: of another tree when `new`, else the stretch's own, kept.
    Stored { children: Vec<ChildRef>, new: bool },
}

/// A changed stretch, packed and not uploaded yet.
#[derive(Debug)]
struct PackedStretch {
    parent: Option<Children>,
    /// As [`Stretch::inputs`].
    inputs: Vec<ChildRef>,
    parts: Vec<Part>,
}

impl PackedStretch {
    fn pack<I: CowItem>(
        stretch: Stretch<I>,
        policy: ClosePolicy,
    ) -> RepositoryResult<Self> {
        let Stretch { parent, inputs, segments } = stretch;
        let parts = segments
            .into_iter()
            .map(|s| match s {
                Segment::Entries(e) => {
                    let entries = I::compose(e)?;
                    let pages = pack_rebalanced(&entries, policy, 1).or_repo()?;
                    Ok(Part::Packed { entries, pages })
                }
                Segment::Kept(r) => {
                    Ok(Part::Stored { children: inputs[r].to_vec(), new: false })
                }
                Segment::Reused(children) => Ok(Part::Stored { children, new: true }),
            })
            .collect::<RepositoryResult<_>>()?;
        Ok(PackedStretch { parent, inputs, parts })
    }

    fn pages(&self) -> impl Iterator<Item = &PackedPage> {
        self.parts.iter().flat_map(|p| match p {
            Part::Packed { pages, .. } => pages.as_slice(),
            Part::Stored { .. } => &[],
        })
    }

    /// The leaves of another tree.
    fn reused(&self) -> impl Iterator<Item = &ChildRef> {
        self.parts.iter().flat_map(|p| match p {
            Part::Stored { children, new: true } => children.as_slice(),
            _ => &[],
        })
    }

    /// One pass in key order: a packed part of one page storing under
    /// [`small_leaf_bytes`] takes a stored leaf beside it, the first of the part after
    /// it, else the last of the part before it, and is packed again with that leaf's
    /// entries. A part left without leaves goes. Returns the count and stored bytes
    /// of the stretch's own leaves taken.
    async fn absorb<I: CowItem>(
        &mut self,
        am: &AssetManager,
        tree: TreeSel,
        policy: ClosePolicy,
    ) -> RepositoryResult<(u64, u64)> {
        let threshold = small_leaf_bytes(policy);
        let small = |pages: &[PackedPage]| match pages {
            [p] => (p.stored.len() as u64) < threshold,
            _ => false,
        };
        // Per taker: its part, its entries, the leaf, whether the leaf is the
        // stretch's own, whether the leaf follows the entries.
        let mut takes = Vec::new();
        for i in 0..self.parts.len() {
            let entries = match &self.parts[i] {
                Part::Packed { entries, pages } if small(pages) => entries.clone(),
                _ => continue,
            };
            let (before, rest) = self.parts.split_at_mut(i);
            let after = match rest.get_mut(1) {
                Some(Part::Stored { children, new }) if !children.is_empty() => {
                    Some((children.remove(0), !*new, true))
                }
                _ => None,
            };
            let taken = after.or_else(|| match before.last_mut() {
                Some(Part::Stored { children, new }) => {
                    children.pop().map(|c| (c, !*new, false))
                }
                _ => None,
            });
            if let Some((leaf, own, follows)) = taken {
                takes.push((i, entries, leaf, own, follows));
            }
        }
        if takes.is_empty() {
            return Ok((0, 0));
        }

        let pages = try_join_all(takes.iter().map(|(_, _, leaf, ..)| {
            am.fetch_ic3_page_sized(tree.dir(), tree.leaf_kind(), &leaf.id)
        }))
        .await?;
        let mut own_taken = (0, 0);
        let mut jobs = Vec::with_capacity(takes.len());
        for ((i, entries, leaf, own, follows), (page, stored_len)) in
            takes.into_iter().zip(pages)
        {
            if page.len() as u64 != leaf.entries {
                return Err(malformed(format!(
                    "leaf {} of {} entries listed with {}",
                    leaf.id,
                    page.len(),
                    leaf.entries
                )));
            }
            if own {
                own_taken.0 += 1;
                own_taken.1 += stored_len;
            }
            jobs.push(am.run_blocking(move || {
                let (mine, theirs) =
                    (I::decompose(entries)?, I::decompose(page.entries().or_repo()?)?);
                let (lo, hi) = if follows { (mine, theirs) } else { (theirs, mine) };
                if let (Some((a, _)), Some((b, _))) = (lo.last(), hi.first())
                    && a >= b
                {
                    return Err(malformed("a leaf overlapping the entries beside it"));
                }
                let entries = I::compose(lo.into_iter().chain(hi).collect())?;
                let pages = pack_rebalanced(&entries, policy, 1).or_repo()?;
                Ok((i, Part::Packed { entries, pages }))
            }));
        }
        for (i, part) in try_join_all(jobs).await? {
            self.parts[i] = part;
        }
        self.parts.retain(
            |p| !matches!(p, Part::Stored { children, .. } if children.is_empty()),
        );
        Ok(own_taken)
    }
}

/// The stored size under which a leaf is too small to stand alone among the leaves of
/// another tree: 2/5 of the leaf target, rounded up.
pub(crate) fn small_leaf_bytes(policy: ClosePolicy) -> u64 {
    policy.stored_target.saturating_mul(2).div_ceil(5)
}

/// Uploads groups of pages together; returns each group's children.
async fn upload_groups(
    am: &AssetManager,
    dir: PageDir,
    groups: Vec<Vec<PackedPage>>,
    totals: &mut Totals,
) -> RepositoryResult<Vec<Vec<ChildRef>>> {
    let counts: Vec<usize> = groups.iter().map(Vec::len).collect();
    let pages = stream::iter(groups.into_iter().flatten());
    let mut refs = upload_all(am, dir, pages, totals).await?.into_iter();
    Ok(counts.into_iter().map(|n| refs.by_ref().take(n).collect()).collect())
}

/// Uploads the stretches' packed pages; returns each stretch's parent and new children,
/// in key order. Reused leaves add to `totals`, kept ones don't.
async fn upload_stretches(
    am: &AssetManager,
    dir: PageDir,
    packed: Vec<PackedStretch>,
    totals: &mut Totals,
) -> RepositoryResult<Vec<(Option<Children>, Vec<ChildRef>)>> {
    let mut groups = Vec::new();
    // Per stretch, its parts: `None` for the next uploaded group.
    let mut layouts = Vec::with_capacity(packed.len());
    for s in packed {
        let parts: Vec<Option<(Vec<ChildRef>, bool)>> = s
            .parts
            .into_iter()
            .map(|p| match p {
                Part::Packed { pages, .. } => {
                    groups.push(pages);
                    None
                }
                Part::Stored { children, new } => Some((children, new)),
            })
            .collect();
        layouts.push((s.parent, parts));
    }
    let mut uploaded = upload_groups(am, dir, groups, totals).await?.into_iter();
    let overflow = || invalid("stored size overflow");
    let mut out = Vec::with_capacity(layouts.len());
    for (parent, parts) in layouts {
        let mut children = Vec::new();
        for part in parts {
            match part {
                None => children.extend(
                    uploaded
                        .next()
                        .ok_or_else(|| malformed("a packed part without pages"))?,
                ),
                Some((leaves, new)) => {
                    if new {
                        for c in &leaves {
                            totals.objects = totals
                                .objects
                                .checked_add(c.objects)
                                .ok_or_else(overflow)?;
                            totals.stored_bytes = totals
                                .stored_bytes
                                .checked_add(c.stored_bytes)
                                .ok_or_else(overflow)?;
                        }
                    }
                    children.extend(leaves);
                }
            }
        }
        out.push((parent, children));
    }
    Ok(out)
}

/// The new child list of every page of `pages` that `repl` changes, in page order;
/// `repl` is ordered by page, then by child.
fn splice(
    pages: &[Visited],
    repl: Vec<(Children, Vec<ChildRef>)>,
) -> Vec<(usize, Vec<ChildRef>)> {
    let mut out: Vec<(usize, Vec<ChildRef>)> = Vec::new();
    // Children of the last page in `out` taken so far.
    let mut next = 0;
    for ((pi, r), new) in repl {
        if out.last().is_none_or(|(p, _)| *p != pi) {
            if let Some((p, list)) = out.last_mut() {
                list.extend_from_slice(&pages[*p].children[next..]);
            }
            out.push((pi, Vec::new()));
            next = 0;
        }
        if let Some((_, list)) = out.last_mut() {
            list.extend_from_slice(&pages[pi].children[next..r.start]);
            list.extend(new);
        }
        next = r.end;
    }
    if let Some((p, list)) = out.last_mut() {
        list.extend_from_slice(&pages[*p].children[next..]);
    }
    out
}

/// Whether `entries` as one leaf fit the root budget and the decoded cap.
async fn whole_fits(
    am: &AssetManager,
    entries: LeafEntries,
    policy: &TreePolicy,
) -> RepositoryResult<(LeafEntries, bool)> {
    let cap = policy.root_budget.min(policy.leaf.decoded_cap);
    am.run_blocking(move || {
        let len = build_leaf_range(&entries, 0..entries.len()).or_repo()?.len() as u64;
        Ok((entries, len <= cap))
    })
    .await
}

/// Where [`collect`] takes entries from.
enum Source<'a> {
    Leaf(&'a PageId),
    Packed(&'a LeafEntries),
}

/// The new tree's entries in key order: the old tree's untouched leaves, read in full,
/// with each changed stretch's parts in place of its leaves, its stored leaves read in
/// full too. Without `root` (a tree of height 0), the stretches' parts alone.
async fn collect<I: CowItem>(
    am: &AssetManager,
    tree: TreeSel,
    root: Option<&Visited>,
    packed: &[PackedStretch],
) -> RepositoryResult<Entries<I>> {
    let mut first_of: HashMap<&PageId, usize> = HashMap::new();
    let mut skip: HashSet<&PageId> = HashSet::new();
    for (s, stretch) in packed.iter().enumerate() {
        for (i, c) in stretch.inputs.iter().enumerate() {
            if i == 0 {
                first_of.insert(&c.id, s);
            } else {
                skip.insert(&c.id);
            }
        }
    }
    let dir = tree.dir();
    let (mut level, mut frontier) =
        root.map_or((1, Vec::new()), |r| (r.level, r.children.clone()));
    while level > 1 {
        let lists = try_join_all(
            frontier.iter().map(|c| fetch_internal(am, dir, level - 1, &c.id)),
        )
        .await?;
        frontier = lists.into_iter().flat_map(|(children, _)| children).collect();
        level -= 1;
    }
    fn parts_of(s: &PackedStretch) -> Vec<Source<'_>> {
        s.parts
            .iter()
            .flat_map(|p| match p {
                Part::Packed { entries, .. } => vec![Source::Packed(entries)],
                Part::Stored { children, .. } => {
                    children.iter().map(|c| Source::Leaf(&c.id)).collect()
                }
            })
            .collect()
    }
    let sources: Vec<Source<'_>> = match root {
        None => packed.iter().flat_map(parts_of).collect(),
        Some(_) => frontier
            .iter()
            .flat_map(|c| match first_of.get(&c.id) {
                Some(&s) => parts_of(&packed[s]),
                None if skip.contains(&c.id) => Vec::new(),
                None => vec![Source::Leaf(&c.id)],
            })
            .collect(),
    };
    let pages = try_join_all(sources.iter().filter_map(|s| match s {
        Source::Leaf(id) => Some(am.fetch_ic3_page(dir, tree.leaf_kind(), id)),
        Source::Packed(_) => None,
    }))
    .await?;
    let mut pages = pages.into_iter();
    let mut out = Vec::new();
    for s in sources {
        let entries = match s {
            Source::Leaf(_) => pages
                .next()
                .ok_or_else(|| malformed("a leaf fetched no page"))?
                .entries()
                .or_repo()?,
            Source::Packed(entries) => entries.clone(),
        };
        out.extend(I::decompose(entries)?);
    }
    Ok(out)
}

/// Re-packs, uploads and propagates a [`capture`]; see [`finish`].
async fn rebuild<I: CowItem>(
    am: &AssetManager,
    captured: Captured<I>,
    policy: &TreePolicy,
    entry_count: u64,
) -> RepositoryResult<TreeRootData> {
    let Captured { tree, root, levels, stretches, replaced, read, .. } = captured;
    let embedded = |entries| TreeRootData {
        height: 0,
        root: LeafOrInternal::Leaf(entries),
        entry_count,
        object_count: 0,
        stored_bytes: 0,
    };
    if entry_count == 0 {
        if stretches.iter().any(|s| !s.segments.is_empty()) {
            return Err(malformed(format!(
                "{tree:?} tree: entry count below its leaves'"
            )));
        }
        return Ok(tree.empty_root());
    }
    let leaf_policy = policy.leaf;
    let packed: Vec<PackedStretch> = try_join_all(
        stretches
            .into_iter()
            .map(|s| am.run_blocking(move || PackedStretch::pack(s, leaf_policy))),
    )
    .await?;
    let dir = tree.dir();
    let budget = policy.root_budget;
    let root_page = levels.first().and_then(|l| l.first());
    if root_page.is_none() && packed.len() != 1 {
        return Err(malformed("a tree of height 0 with several stretches"));
    }

    // Whole tree embedded when it fits (§4.3). Leaves repeat per-page overhead, so
    // their decoded sizes overstate the whole leaf: check exactly below twice the budget.
    let reuses = packed.iter().any(|s| s.reused().next().is_some());
    let check = match root_page {
        None if !reuses => {
            let decoded: u64 =
                packed.iter().flat_map(PackedStretch::pages).map(|p| p.decoded_len).sum();
            match packed.iter().flat_map(PackedStretch::pages).count() {
                1 => decoded <= budget.min(leaf_policy.decoded_cap),
                _ => decoded <= budget.saturating_mul(2),
            }
        }
        // The reused leaves are read only if their stored sizes, and the packed pages'
        // decoded ones, leave the tree a chance to fit.
        None => {
            let stored = packed
                .iter()
                .flat_map(PackedStretch::reused)
                .fold(0, |n: u64, c| n.saturating_add(c.stored_bytes));
            let decoded = packed
                .iter()
                .flat_map(PackedStretch::pages)
                .fold(0, |n: u64, p| n.saturating_add(p.decoded_len));
            stored <= budget.saturating_mul(2) && decoded <= budget.saturating_mul(2)
        }
        Some(_) => {
            let (bytes, n) = packed
                .iter()
                .flat_map(PackedStretch::pages)
                .fold(read, |(b, n), p| (b + p.decoded_len, n + p.entries));
            // Decoded bytes per entry of the leaves seen, times the new entry count.
            let estimate = (n > 0).then(|| entry_count as f64 * bytes as f64 / n as f64);
            estimate.is_some_and(|e| e <= budget as f64 * 2.0)
        }
    };
    if check {
        let all = collect::<I>(am, tree, root_page, &packed).await?;
        if all.len() as u64 != entry_count {
            return Err(malformed(format!(
                "{tree:?} tree of {} entries counts {entry_count}",
                all.len()
            )));
        }
        let (entries, fits) = whole_fits(am, I::compose(all)?, policy).await?;
        if fits {
            return Ok(embedded(entries));
        }
    }

    // After the root rule: an embedded tree has no leaves to balance.
    let mut packed = packed;
    let taken =
        try_join_all(packed.iter_mut().map(|s| s.absorb::<I>(am, tree, leaf_policy)))
            .await?;
    let replaced = taken.into_iter().fold(replaced, |(n, b), (tn, tb)| (n + tn, b + tb));
    let mut totals = Totals::default();
    let uploaded = upload_stretches(am, dir, packed, &mut totals).await?;
    let Some(root_page) = root_page else {
        let leaves = uploaded.into_iter().flat_map(|(_, children)| children).collect();
        let (height, top) =
            build_upper_levels(am, dir, leaves, 1, policy, &mut totals).await?;
        return Ok(TreeRootData {
            height,
            root: LeafOrInternal::Internal { level: height, children: top },
            entry_count,
            object_count: totals.objects,
            stored_bytes: totals.stored_bytes,
        });
    };
    let mut replaced = replaced;
    // The children of every internal page uploaded, with its stored length.
    let mut new_pages: HashMap<PageId, (Vec<ChildRef>, u64)> = HashMap::new();
    let mut repl: Vec<(Children, Vec<ChildRef>)> = uploaded
        .into_iter()
        .map(|(parent, children)| {
            parent
                .map(|p| (p, children))
                .ok_or_else(|| malformed("a leaf stretch without a parent"))
        })
        .collect::<RepositoryResult<_>>()?;

    let internal_policy = policy.internal;
    for d in (1..levels.len()).rev() {
        let pages = &levels[d];
        let lists = splice(pages, std::mem::take(&mut repl));
        let mut parents = Vec::new();
        let mut jobs = Vec::new();
        for span in sibling_spans(&lists, |(i, _)| pages[*i].parent) {
            let span = &lists[span];
            let (pi, c) =
                span.first().and_then(|(i, _)| pages[*i].parent).ok_or_else(|| {
                    malformed("an internal page below the root without a parent")
                })?;
            parents.push((pi, c..c + span.len()));
            for (i, _) in span {
                replaced.0 += 1;
                replaced.1 += pages[*i].stored_len;
            }
            let children: Vec<ChildRef> =
                span.iter().flat_map(|(_, list)| list.iter().cloned()).collect();
            let level = pages[span[0].0].level;
            jobs.push(am.run_blocking(move || {
                let src = InternalSource { level, children: &children };
                let packed = pack_rebalanced(&src, internal_policy, 2).or_repo()?;
                let kept: Vec<(Vec<ChildRef>, u64)> = packed
                    .iter()
                    .map(|p| (children[p.range.clone()].to_vec(), p.stored.len() as u64))
                    .collect();
                Ok((packed, kept))
            }));
        }
        let (groups, kept): (Vec<_>, Vec<_>) =
            try_join_all(jobs).await?.into_iter().unzip();
        let uploaded = upload_groups(am, dir, groups, &mut totals).await?;
        for (refs, kept) in uploaded.iter().zip(kept) {
            for (r, k) in refs.iter().zip(kept) {
                new_pages.insert(r.id.clone(), k);
            }
        }
        repl = parents.into_iter().zip(uploaded).collect();
    }

    let mut top = splice(std::slice::from_ref(root_page), repl)
        .into_iter()
        .next()
        .map_or_else(|| root_page.children.clone(), |(_, list)| list);
    let mut level = root_page.level;
    if top.is_empty() {
        return Err(malformed(format!(
            "{tree:?} tree of {entry_count} entries without pages"
        )));
    }
    // A root over one internal page lists that page's children instead, if they fit.
    // FIXME(ic3): a root over several small internal pages keeps its height.
    while level >= 2
        && let [only] = top.as_slice()
    {
        let (children, stored_len, new) = match new_pages.get(&only.id) {
            Some((children, len)) => (children.clone(), *len, true),
            None => {
                let (children, len) =
                    fetch_internal(am, dir, level - 1, &only.id).await?;
                (children, len, false)
            }
        };
        let size = build_internal(level - 1, &children).or_repo()?.len() as u64;
        if size > budget {
            break;
        }
        // A new page dropped here stays in storage, unreferenced.
        match new {
            true => {
                totals.objects -= 1;
                totals.stored_bytes -= stored_len;
            }
            false => {
                replaced.0 += 1;
                replaced.1 += stored_len;
            }
        }
        top = children;
        level -= 1;
    }
    let (height, top) =
        build_upper_levels(am, dir, top, level, policy, &mut totals).await?;
    let below = || malformed(format!("{tree:?} tree: totals below the pages replaced"));
    let object_count = root
        .object_count
        .checked_sub(replaced.0)
        .and_then(|n| n.checked_add(totals.objects))
        .ok_or_else(below)?;
    let stored_bytes = root
        .stored_bytes
        .checked_sub(replaced.1)
        .and_then(|n| n.checked_add(totals.stored_bytes))
        .ok_or_else(below)?;
    Ok(TreeRootData {
        height,
        root: LeafOrInternal::Internal { level: height, children: top },
        entry_count,
        object_count,
        stored_bytes,
    })
}

/// Uploads a [`capture`]. Each changed stretch is re-packed into new leaves with the
/// policy's `leaf` close policy, then rebalanced: a last leaf under half the stored
/// target is re-split with the one before it into two even halves. A stretch split by
/// runs is packed per segment, between the reused and kept leaves; in a stored tree, a
/// segment packed into one leaf under 2/5 of the leaf target is packed again with the
/// stored leaf after it, else the one before it. Internal pages with a changed child
/// are re-packed the same way with the `internal` policy, up to the root; emptied
/// leaves and pages leave their parents. The root follows §4.3: the whole tree,
/// embedded, if it fits the root budget as one leaf; else the top child list if it
/// fits, else more levels. Counts stay exact: entries from the merges, and objects and
/// stored bytes as the input's minus the pages replaced plus the new ones.
pub async fn finish<I: CowItem>(
    am: &AssetManager,
    captured: Captured<I>,
    policy: &TreePolicy,
) -> SessionResult<CowOutcome<I>> {
    let mut captured = captured;
    let old = std::mem::take(&mut captured.old);
    if captured.stretches.is_empty() {
        return Ok(CowOutcome { root: captured.root, old, changed: false });
    }
    let tree = captured.tree;
    let entry_count = captured
        .root
        .entry_count
        .checked_add(captured.inserted)
        .and_then(|n| n.checked_sub(captured.removed))
        .ok_or_else(|| malformed(format!("{tree:?} tree: entry count below its leaves'")))
        .inject()?;
    let root = rebuild(am, captured, policy, entry_count).await.inject()?;
    Ok(CowOutcome { root, old, changed: true })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use futures::TryStreamExt as _;
    use proptest::prelude::*;

    use super::*;
    use crate::{
        format::{
            IcechunkFormatErrorKind, NodeId, Path,
            manifest::NativeChunkRef,
            v3::{
                V3Error,
                fields::split_doc,
                ids::{IndexId, WriterId},
                keys::node_key,
                page::{BTREE_KIND, BTREE_KIND_VERSION, IndexDefData, build_leaf},
                record::RecordBody,
            },
        },
        ic3::{
            pack::build_tree,
            snapshot::SnapshotV3,
            test_utils::{metered_manager, tiny_policy, walk_tree},
            tree::{LeafAt, LeafRef},
        },
        repository::RepositoryErrorKind,
        session::{SessionError, SessionErrorKind},
        storage::metering::MeteringStorage,
    };

    type Key = Vec<u8>;
    type Model = BTreeMap<Key, u64>;
    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// An item the model holds as a `u64`.
    trait TestItem: CowItem {
        const TREE: TreeSel;
        fn from_u64(v: u64) -> Self;
        fn to_u64(&self) -> u64;
        fn read(leaf: &LeafRef<'_>, i: usize) -> RepositoryResult<Self>;
        fn snapshot(root: TreeRootData) -> SnapshotV3;
    }

    fn norm<I: TestItem>(v: u64) -> u64 {
        I::from_u64(v).to_u64()
    }

    fn snapshot(
        f: impl FnOnce(&mut crate::format::v3::page::SnapshotData),
    ) -> SnapshotV3 {
        let mut data = SnapshotV3::initial();
        f(&mut data);
        SnapshotV3::new(data).expect("a valid snapshot")
    }

    /// Index-like: the value lives in the key.
    impl TestItem for () {
        const TREE: TreeSel = TreeSel::Index(0);
        fn from_u64(_: u64) -> Self {}
        fn to_u64(&self) -> u64 {
            0
        }
        fn read(_: &LeafRef<'_>, _: usize) -> RepositoryResult<Self> {
            Ok(())
        }
        fn snapshot(root: TreeRootData) -> SnapshotV3 {
            snapshot(|data| {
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
            })
        }
    }

    impl TestItem for ChunkPayload {
        const TREE: TreeSel = TreeSel::ChunkRefs;
        fn from_u64(v: u64) -> Self {
            match v % 2 {
                0 => ChunkPayload::Inline(bytes::Bytes::from(v.to_be_bytes().to_vec())),
                _ => ChunkPayload::Native(NativeChunkRef {
                    writer: WriterId([7; 16]),
                    seq: v,
                    offset: v % 1000,
                    length: 100,
                }),
            }
        }
        fn to_u64(&self) -> u64 {
            match self {
                ChunkPayload::Inline(b) => {
                    b.as_ref().try_into().map(u64::from_be_bytes).unwrap_or(u64::MAX)
                }
                ChunkPayload::Native(r) => r.seq,
                _ => u64::MAX,
            }
        }
        fn read(leaf: &LeafRef<'_>, i: usize) -> RepositoryResult<Self> {
            leaf.chunk_ref(i)
        }
        fn snapshot(root: TreeRootData) -> SnapshotV3 {
            snapshot(|data| data.chunk_refs = root)
        }
    }

    fn entries<I: TestItem>(model: &Model) -> RepositoryResult<LeafEntries> {
        I::compose(model.iter().map(|(k, v)| (k.clone(), I::from_u64(*v))).collect())
    }

    fn puts(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("put_object").map_or(0, |s| s.requests)
    }

    fn gets(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
    }

    /// The tree holds the model, its totals are exact and its root follows §4.3.
    async fn check_tree<I: TestItem>(
        am: &Arc<AssetManager>,
        root: &TreeRootData,
        model: &Model,
        ranges: &[(Key, Option<Key>)],
        policy: &TreePolicy,
    ) -> TestResult {
        let tree = I::TREE;
        let w = walk_tree(am, tree, root).await?;
        let keys: Vec<Key> = model.keys().cloned().collect();
        assert_eq!(w.keys, keys);
        assert_eq!(root.entry_count, model.len() as u64);

        let snap = I::snapshot(root.clone());
        let reader = TreeReader::new(Arc::clone(am), &snap);
        let leaves: Vec<_> = reader.scan(tree, Vec::new(), None).try_collect().await?;
        let mut scanned = Vec::new();
        for (leaf, range) in leaves {
            for i in range {
                scanned.push((leaf.key(i)?, I::read(&leaf, i)?.to_u64()));
            }
        }
        let expected: Vec<(Key, u64)> =
            model.iter().map(|(k, v)| (k.clone(), *v)).collect();
        assert_eq!(scanned, expected);
        for (lo, hi) in ranges {
            let n = match hi {
                Some(hi) if hi <= lo => 0,
                Some(hi) => model.range(lo.clone()..hi.clone()).count(),
                None => model.range(lo.clone()..).count(),
            };
            assert_eq!(
                reader.count(tree, lo, hi.as_deref()).await?,
                n as u64,
                "{lo:?}..{hi:?}"
            );
        }

        let whole = build_leaf(&entries::<I>(model)?)?.len() as u64;
        let fits = whole <= policy.root_budget.min(policy.leaf.decoded_cap);
        match &root.root {
            LeafOrInternal::Leaf(_) => assert!(fits, "embedded {whole} bytes"),
            LeafOrInternal::Internal { level, children } => {
                assert!(!fits, "{whole} bytes not embedded");
                let top = build_internal(*level, children)?.len() as u64;
                assert!(children.len() == 1 || top <= policy.root_budget, "top {top}");
            }
        }
        Ok(())
    }

    /// A random mutation: kind, whether to pick an existing key, which one, a key, a
    /// range end, a value.
    type Spec = (u8, bool, prop::sample::Index, Key, Key, u64);

    fn key() -> impl Strategy<Value = Key> {
        prop::collection::vec(0u8..6, 1..9)
    }

    fn spec() -> impl Strategy<Value = Spec> {
        (0u8..12, any::<bool>(), any::<prop::sample::Index>(), key(), key(), any::<u64>())
    }

    /// The key suffixes of the tree a run comes from, and the key of the tree it lands
    /// after, if not after every key.
    type RunSpec = (std::collections::BTreeSet<Key>, Option<prop::sample::Index>);

    /// Whether it shrinks the tree, its mutations, and its run.
    type Batch = (bool, Vec<Spec>, Option<RunSpec>);

    fn batches() -> impl Strategy<Value = Vec<Batch>> {
        let suffixes = prop_oneof![
            prop::collection::btree_set(key(), 0..30),
            prop::collection::btree_set(key(), 0..3_000),
        ];
        let run = (suffixes, prop::option::of(any::<prop::sample::Index>()));
        prop::collection::vec(
            (
                prop::bool::weighted(0.3),
                prop::collection::vec(spec(), 0..40),
                prop::option::weighted(0.5, run),
            ),
            1..=5,
        )
    }

    /// The range of batch `b`'s run: right after the model's key `anchor`, if neither
    /// the model nor `muts` hold a key there, else past every key. Random keys draw
    /// bytes below 6: `k ++ [6]` follows `k` and its extensions, `[9, b]` all of them.
    fn run_range<I>(
        model: &Model,
        muts: &[Mutation<I>],
        anchor: Option<prop::sample::Index>,
        b: u8,
    ) -> (Key, Key) {
        let gap = anchor
            .and_then(|a| model.keys().nth(a.index(model.len().max(1))))
            .map(|k| ([&k[..], &[6]].concat(), [&k[..], &[7]].concat()));
        let free = |lo: &Key, hi: &Key| {
            model.range(lo.clone()..hi.clone()).next().is_none()
                && !muts.iter().any(|m| match m {
                    Mutation::DeleteRange(a, z)
                    | Mutation::Run(LeafRun { lo: a, hi: z, .. }) => a < hi && lo < z,
                    m => lo.as_slice() <= m.key() && m.key() < hi.as_slice(),
                })
        };
        match gap {
            Some((lo, hi)) if free(&lo, &hi) => (lo, hi),
            _ => (vec![9, b], vec![9, b + 1]),
        }
    }

    /// Valid mutations from `specs`, applied to `model`; returns them, the old entries
    /// and whether the model changed. A shrinking batch deletes existing keys in place
    /// of its puts.
    /// Keys with their expected values, in key order.
    type KeyValues = Vec<(Key, u64)>;

    fn mutations<I: TestItem>(
        (shrink, specs): (bool, Vec<Spec>),
        model: &mut Model,
    ) -> (Vec<Mutation<I>>, KeyValues, KeyValues, bool) {
        let mut resolved: Vec<(u8, Key, Option<Key>, u64)> = specs
            .into_iter()
            .map(|(kind, existing, idx, k, hi, v)| {
                let (kind, existing) = match (shrink, kind) {
                    (true, 0..=4 | 11) => (5, true),
                    _ => (kind, existing),
                };
                let k = match model.keys().nth(idx.index(model.len().max(1))) {
                    Some(e) if existing => e.clone(),
                    _ => k,
                };
                let hi = (kind == 7).then(|| match v % 8 {
                    // Wide: up to a random key.
                    0 => hi,
                    // Narrow: every key with `k` as a prefix but its last byte bumped.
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
        let mut bound: Option<(Key, bool)> = None;
        let mut muts = Vec::new();
        let (mut old, mut put, mut changed) = (Vec::new(), Vec::new(), false);
        for (kind, k, hi, v) in resolved {
            if let Some((b, strict)) = &bound
                && (k < *b || (*strict && k == *b))
            {
                continue;
            }
            if let Some(hi) = &hi
                && k >= *hi
            {
                continue;
            }
            bound = Some(match &hi {
                Some(hi) => (hi.clone(), false),
                None => (k.clone(), true),
            });
            let nv = norm::<I>(v);
            let m = match (kind, hi) {
                (_, Some(hi)) => {
                    let gone: Vec<Key> = model
                        .range(k.clone()..hi.clone())
                        .map(|(k, _)| k.clone())
                        .collect();
                    for g in gone {
                        if let Some(o) = model.remove(&g) {
                            old.push((g, o));
                            changed = true;
                        }
                    }
                    Mutation::DeleteRange(k, hi)
                }
                (0..=2 | 11, None) => {
                    put.push((k.clone(), nv));
                    match model.insert(k.clone(), nv) {
                        Some(o) => {
                            changed |= o != nv;
                            old.push((k.clone(), o));
                        }
                        None => changed = true,
                    }
                    Mutation::Put(k, I::from_u64(v))
                }
                (3..=4, None) => {
                    if !model.contains_key(&k) {
                        model.insert(k.clone(), nv);
                        put.push((k.clone(), nv));
                        changed = true;
                    }
                    Mutation::PutIfAbsent(k, I::from_u64(v))
                }
                (5..=6, None) => {
                    if let Some(o) = model.remove(&k) {
                        old.push((k.clone(), o));
                        changed = true;
                    }
                    Mutation::Delete(k)
                }
                (_, None) => {
                    let f = move |o: Option<u64>| {
                        (v % 4 != 0).then(|| o.map_or(v, |o| o.wrapping_add(v)))
                    };
                    let prev = model.get(&k).copied();
                    let new = f(prev).map(norm::<I>);
                    match (prev, new) {
                        (Some(o), Some(n)) => {
                            changed |= o != n;
                            old.push((k.clone(), o));
                            put.push((k.clone(), n));
                            model.insert(k.clone(), n);
                        }
                        (Some(o), None) => {
                            changed = true;
                            old.push((k.clone(), o));
                            model.remove(&k);
                        }
                        (None, Some(n)) => {
                            changed = true;
                            put.push((k.clone(), n));
                            model.insert(k.clone(), n);
                        }
                        (None, None) => {}
                    }
                    Mutation::Update(
                        k,
                        Box::new(move |o: Option<I>| {
                            Ok(f(o.map(|o| o.to_u64())).map(I::from_u64))
                        }),
                    )
                }
            };
            muts.push(m);
        }
        (muts, old, put, changed)
    }

    async fn check_batches<I: TestItem>(
        initial: Vec<Key>,
        batches: Vec<Batch>,
        ranges: Vec<(Key, Option<Key>)>,
        policy: (u64, u64, u64),
    ) -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(policy.0, policy.1, policy.2);
        let tree = I::TREE;
        let mut ranges = ranges;
        ranges.push((vec![9], None));
        let mut model = model_of::<I>(initial);
        let mut root = build_tree(&am, tree, entries::<I>(&model)?, &policy).await?;
        check_tree::<I>(&am, &root, &model, &ranges, &policy).await?;
        for (b, (shrink, specs, run)) in batches.into_iter().enumerate() {
            let (mut muts, expected_old, expected_new, mut changed) =
                mutations::<I>((shrink, specs), &mut model);
            let with_run = run.is_some();
            if let Some((suffixes, anchor)) = run {
                let (lo, hi) = run_range(&model, &muts, anchor, u8::try_from(b)?);
                let src =
                    model_of::<I>(suffixes.into_iter().map(|s| [&lo[..], &s].concat()));
                let src_root = build::<I>(&am, &src, &policy).await?;
                changed |= !src.is_empty();
                model.extend(src);
                let at = muts.partition_point(|m| m.key() < lo.as_slice());
                let run = whole_leaf_run(&am, &src_root, lo, hi).await?;
                muts.insert(at, Mutation::Run(run));
            }
            let snap = I::snapshot(root.clone());
            let reader = TreeReader::new(Arc::clone(&am), &snap);
            let puts_before = puts(&storage);
            let captured = match with_run {
                true => capture(&reader, tree, muts).await?,
                false => capture_with_new(&reader, tree, muts).await?,
            };
            let old = |o: &[(Key, I)]| -> Vec<(Key, u64)> {
                o.iter().map(|(k, i)| (k.clone(), i.to_u64())).collect()
            };
            assert_eq!(old(captured.old()), expected_old);
            if !with_run {
                assert_eq!(old(captured.new_entries()), expected_new);
            }
            let out = finish(&am, captured, &policy).await?;
            assert_eq!(old(&out.old), expected_old);
            assert_eq!(out.changed, changed);
            if !changed {
                assert_eq!(out.root, root);
                assert_eq!(puts(&storage), puts_before);
            }
            root = out.root;
            check_tree::<I>(&am, &root, &model, &ranges, &policy).await?;
        }
        Ok(())
    }

    fn run<I: TestItem>(
        initial: std::collections::BTreeSet<Key>,
        batches: Vec<Batch>,
        ranges: Vec<(Key, Option<Key>)>,
        policy: (u64, u64, u64),
    ) -> Result<(), TestCaseError> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        rt.block_on(check_batches::<I>(
            initial.into_iter().collect(),
            batches,
            ranges,
            policy,
        ))
        .map_err(|e| TestCaseError::fail(e.to_string()))
    }

    fn initial_keys() -> impl Strategy<Value = std::collections::BTreeSet<Key>> {
        prop_oneof![
            prop::collection::btree_set(key(), 0..50),
            prop::collection::btree_set(key(), 0..20_000),
        ]
    }

    fn policies() -> impl Strategy<Value = (u64, u64, u64)> {
        prop_oneof![
            Just((1024u64, 512u64, 1024u64)),
            Just((2048, 2048, 4096)),
            Just((256, 256, 256)),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

        #[test]
        fn index_trees_agree_with_a_model(
            initial in initial_keys(),
            batches in batches(),
            ranges in prop::collection::vec((key(), prop::option::of(key())), 1..8),
            policy in policies(),
        ) {
            run::<()>(initial, batches, ranges, policy)?;
        }

        #[test]
        fn chunk_refs_trees_agree_with_a_model(
            initial in initial_keys(),
            batches in batches(),
            ranges in prop::collection::vec((key(), prop::option::of(key())), 1..8),
            policy in policies(),
        ) {
            run::<ChunkPayload>(initial, batches, ranges, policy)?;
        }
    }

    /// Hashed keys, so that leaves compress poorly.
    fn hashed_keys(n: u64) -> Vec<Key> {
        let mut keys: Vec<Key> = (0..n)
            .map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes().to_vec())
            .collect();
        keys.sort();
        keys
    }

    async fn index_tree(
        am: &AssetManager,
        keys: &[Key],
        policy: &TreePolicy,
    ) -> TestResult<SnapshotV3> {
        let root =
            build_tree(am, TreeSel::Index(0), LeafEntries::BTree(keys.to_vec()), policy)
                .await?;
        Ok(<() as TestItem>::snapshot(root))
    }

    #[icechunk_macros::tokio_test]
    async fn noop_batches_change_nothing() -> TestResult {
        let policy = tiny_policy(1024, 1024, 2048);
        let tree = TreeSel::Index(0);
        for n in [10, 5_000] {
            let (storage, am) = metered_manager().await;
            let am = Arc::new(am);
            let keys: Vec<Key> =
                (0..n).map(|i| format!("k{:06}", i * 2).into_bytes()).collect();
            let snap = index_tree(&am, &keys, &policy).await?;
            let reader = TreeReader::new(Arc::clone(&am), &snap);
            let root = snap.btree(0).expect("an index").tree.clone();
            assert_eq!(root.height > 0, n > 10);
            storage.reset();

            let out = apply::<()>(&reader, &am, tree, Vec::new(), &policy).await?;
            assert!(!out.changed && out.old.is_empty());
            assert_eq!(out.root, root);

            let muts: Vec<Mutation<()>> = keys
                .iter()
                .step_by(7)
                .map(|k| Mutation::PutIfAbsent(k.clone(), ()))
                .collect();
            let out = apply(&reader, &am, tree, muts, &policy).await?;
            assert!(!out.changed && out.old.is_empty());
            assert_eq!(out.root, root);

            // Absent keys and an empty gap.
            let muts: Vec<Mutation<()>> = vec![
                Mutation::Delete(b"k000001".to_vec()),
                Mutation::DeleteRange(b"k000003".to_vec(), b"k000004".to_vec()),
                Mutation::Update(b"k000005".to_vec(), Box::new(|_| Ok(None))),
            ];
            let out = apply(&reader, &am, tree, muts, &policy).await?;
            assert!(!out.changed && out.old.is_empty());
            assert_eq!(out.root, root);
            assert_eq!(puts(&storage), 0);
        }
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn untouched_leaves_are_shared() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        let policy = tiny_policy(2048, 2048, 4096);
        let keys = hashed_keys(100_000);
        let snap = index_tree(&am, &keys, &policy).await?;
        let root = snap.btree(0).expect("an index").tree.clone();
        let height = u64::from(root.height);
        assert!(height >= 2, "height {height}");
        let before = walk_tree(&am, tree, &root).await?;

        let mut new_key = keys[50_000].clone();
        new_key.push(0);
        let muts = vec![
            Mutation::Put(new_key.clone(), ()),
            Mutation::Delete(keys[50_001].clone()),
        ];
        am.clear_ic3_page_cache();
        storage.reset();
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let out = apply::<()>(&reader, &am, tree, muts, &policy).await?;
        assert!(out.changed);
        assert_eq!(out.old, vec![(keys[50_001].clone(), ())]);
        // One path down, one leaf and its ancestors up.
        assert_eq!(gets(&storage), height);
        assert!(puts(&storage) <= height + 1, "{} puts", puts(&storage));

        let after = walk_tree(&am, tree, &out.root).await?;
        let kept: HashSet<&PageId> = after.leaves.iter().collect();
        let gone = before.leaves.iter().filter(|id| !kept.contains(id)).count();
        assert_eq!(gone, 1);
        assert!(after.leaves.len().abs_diff(before.leaves.len()) <= 1);
        let mut expected = keys.clone();
        expected[50_001] = new_key;
        expected.sort();
        assert_eq!(after.keys, expected);
        assert_eq!(out.root.entry_count, 100_000);
        assert_eq!(
            (out.root.object_count, out.root.stored_bytes),
            (after.objects, after.stored_bytes)
        );
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn trees_grow_and_shrink_levels() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        let policy = tiny_policy(1024, 1024, 2048);
        let mut snap = index_tree(&am, &[], &policy).await?;
        let keys = hashed_keys(20_000);
        let mut heights = Vec::new();
        // Appends in key order, then deletes back down to a few keys.
        for chunk in keys.chunks(2_000) {
            let muts = chunk.iter().map(|k| Mutation::Put(k.clone(), ())).collect();
            let reader = TreeReader::new(Arc::clone(&am), &snap);
            let out = apply::<()>(&reader, &am, tree, muts, &policy).await?;
            heights.push(out.root.height);
            snap = <() as TestItem>::snapshot(out.root);
        }
        let model: Model = keys.iter().map(|k| (k.clone(), 0)).collect();
        let root = snap.btree(0).expect("an index").tree.clone();
        check_tree::<()>(&am, &root, &model, &[], &policy).await?;
        assert!(
            heights.windows(2).all(|h| h[0] <= h[1]) && heights[9] >= 2,
            "{heights:?}"
        );

        let muts = vec![Mutation::DeleteRange(keys[3].clone(), keys[19_990].clone())];
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let out = apply::<()>(&reader, &am, tree, muts, &policy).await?;
        assert_eq!(out.old.len(), 19_987);
        assert_eq!(out.root.height, 0);
        assert_eq!((out.root.object_count, out.root.stored_bytes), (0, 0));
        let model: Model =
            keys[..3].iter().chain(&keys[19_990..]).map(|k| (k.clone(), 0)).collect();
        check_tree::<()>(&am, &out.root, &model, &[], &policy).await?;
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn invalid_batches_are_rejected() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        let policy = tiny_policy(1024, 1024, 2048);
        let keys: Vec<Key> = (0..100).map(|i| format!("k{i:03}").into_bytes()).collect();
        let snap = index_tree(&am, &keys, &policy).await?;
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let k = |s: &str| s.as_bytes().to_vec();
        let bad: Vec<Vec<Mutation<()>>> = vec![
            vec![Mutation::Put(k("b"), ()), Mutation::Put(k("a"), ())],
            vec![Mutation::Put(k("a"), ()), Mutation::Delete(k("a"))],
            vec![Mutation::DeleteRange(k("a"), k("c")), Mutation::Put(k("b"), ())],
            vec![Mutation::Put(k("a"), ()), Mutation::DeleteRange(k("a"), k("c"))],
            vec![Mutation::DeleteRange(k("c"), k("c"))],
            vec![
                Mutation::DeleteRange(k("a"), k("c")),
                Mutation::DeleteRange(k("b"), k("d")),
            ],
        ];
        for muts in bad {
            assert!(capture(&reader, tree, muts).await.is_err());
        }
        // Adjacent ranges and a key at a range's end are fine.
        let ok: Vec<Mutation<()>> = vec![
            Mutation::DeleteRange(k("a"), k("c")),
            Mutation::DeleteRange(k("c"), k("k010")),
            Mutation::Delete(k("k010")),
        ];
        let out = apply(&reader, &am, tree, ok, &policy).await?;
        assert_eq!(out.root.entry_count, 89);

        // Items of another tree kind.
        let refs = vec![Mutation::Delete(k("a"))];
        assert!(capture::<ChunkPayload>(&reader, tree, refs).await.is_err());

        // A failing update aborts the apply with its error.
        let failing: UpdateFn<()> = Box::new(|_| {
            Err(SessionError::capture(SessionErrorKind::Unsupported("boom".into())))
        });
        let muts = vec![Mutation::Update(k("k050"), failing)];
        let err =
            apply(&reader, &am, tree, muts, &policy).await.err().ok_or("no error")?;
        assert!(matches!(err.kind(), SessionErrorKind::Unsupported(m) if m == "boom"));

        // A node record must be put under its own key.
        let path = Path::new("/a")?;
        let record = NodeRecord {
            key: node_key(&path),
            id: NodeId::new([1; 16]),
            doc: split_doc(br#"{"zarr_format":3}"#)?,
            body: RecordBody::Group,
        };
        let empty = SnapshotV3::new(SnapshotV3::initial())?;
        let reader = TreeReader::new(Arc::clone(&am), &empty);
        let wrong = vec![Mutation::Put(k("x"), record.clone())];
        assert!(apply(&reader, &am, TreeSel::Nodes, wrong, &policy).await.is_err());
        let right = vec![Mutation::Put(record.key.clone(), record.clone())];
        let out = apply(&reader, &am, TreeSel::Nodes, right, &policy).await?;
        assert_eq!(out.root.root, LeafOrInternal::Leaf(LeafEntries::Node(vec![record])));
        Ok(())
    }

    /// The value the tests store under `k`.
    fn value<I: TestItem>(k: &[u8]) -> u64 {
        norm::<I>(
            k.iter().fold(17u64, |h, b| h.wrapping_mul(31).wrapping_add(u64::from(*b))),
        )
    }

    fn model_of<I: TestItem>(keys: impl IntoIterator<Item = Key>) -> Model {
        keys.into_iter()
            .map(|k| {
                let v = value::<I>(&k);
                (k, v)
            })
            .collect()
    }

    /// `n` keys under `prefix`, in key order, spread so that leaves compress poorly.
    fn prefixed(prefix: &[u8], n: u64) -> Vec<Key> {
        hashed_keys(n).into_iter().map(|k| [prefix, &k].concat()).collect()
    }

    async fn build<I: TestItem>(
        am: &AssetManager,
        model: &Model,
        policy: &TreePolicy,
    ) -> TestResult<TreeRootData> {
        Ok(build_tree(am, I::TREE, entries::<I>(model)?, policy).await?)
    }

    async fn apply_to<I: TestItem>(
        am: &Arc<AssetManager>,
        root: &TreeRootData,
        muts: Vec<Mutation<I>>,
        policy: &TreePolicy,
    ) -> SessionResult<CowOutcome<I>> {
        let snap = I::snapshot(root.clone());
        let reader = TreeReader::new(Arc::clone(am), &snap);
        apply(&reader, am, I::TREE, muts, policy).await
    }

    /// A run over all of `src`'s leaves in `[lo, hi)`; the tree must hold no other key
    /// in the leaves it lists. An embedded root gives one `Entries` piece.
    async fn whole_leaf_run<I: TestItem>(
        am: &AssetManager,
        src: &TreeRootData,
        lo: Key,
        hi: Key,
    ) -> TestResult<LeafRun<I>> {
        let in_range = |k: &[u8]| lo.as_slice() <= k && k < hi.as_slice();
        let children = match &src.root {
            LeafOrInternal::Leaf(e) => {
                let entries =
                    I::decompose(e.clone())?.into_iter().filter(|(k, _)| in_range(k));
                let pieces = vec![RunPiece::Entries(entries.collect())];
                return Ok(LeafRun { lo, hi, pieces });
            }
            LeafOrInternal::Internal { children, .. } => children.clone(),
        };
        let mut pieces = Vec::new();
        let mut stack: Vec<(ChildRef, u8)> =
            children.into_iter().rev().map(|c| (c, src.height - 1)).collect();
        while let Some((child, level)) = stack.pop() {
            if level == 0 {
                if in_range(&child.first_key) {
                    pieces.push(RunPiece::Leaf(child));
                }
                continue;
            }
            let page =
                am.fetch_ic3_page(I::TREE.dir(), ObjectKind::Internal, &child.id).await?;
            stack.extend(
                internal_children(&page)?.into_iter().rev().map(|c| (c, level - 1)),
            );
        }
        Ok(LeafRun { lo, hi, pieces })
    }

    /// Every leaf of a stored tree with its entries, in key order.
    async fn leaf_entries<I: TestItem>(
        am: &AssetManager,
        root: &TreeRootData,
    ) -> TestResult<Vec<(PageId, Entries<I>)>> {
        let tree = I::TREE;
        let mut out = Vec::new();
        for id in walk_tree(am, tree, root).await?.leaves {
            let page = am.fetch_ic3_page(tree.dir(), tree.leaf_kind(), &id).await?;
            out.push((id, I::decompose(page.entries()?)?));
        }
        Ok(out)
    }

    fn splitmix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    fn is_occupied<T>(r: SessionResult<T>) -> bool {
        r.is_err_and(|e| e.to_string().contains("holds keys in its range"))
    }

    /// The message of an `invalid` error.
    fn invalid_message<T>(r: SessionResult<T>) -> Option<String> {
        match r.err()?.kind {
            SessionErrorKind::RepositoryError(RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::V3(V3Error::Invalid(m)),
            )) => Some(m),
            _ => None,
        }
    }

    #[icechunk_macros::tokio_test]
    async fn run_into_an_empty_tree() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let tree = ChunkPayload::TREE;
        let model = model_of::<ChunkPayload>(prefixed(&[2], 2_000));
        let src = build::<ChunkPayload>(&am, &model, &policy).await?;
        let src_leaves = walk_tree(&am, tree, &src).await?.leaves;
        let dest = build::<ChunkPayload>(&am, &Model::new(), &policy).await?;
        let run = whole_leaf_run::<ChunkPayload>(&am, &src, vec![2], vec![3]).await?;
        assert_eq!(run.pieces.len(), src_leaves.len());

        storage.reset();
        let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
        assert!(out.changed && out.old.is_empty());
        let after = walk_tree(&am, tree, &out.root).await?;
        assert_eq!(after.leaves, src_leaves);
        // Only internal pages are written.
        assert_eq!(puts(&storage), after.objects - after.leaves.len() as u64);
        let ranges = [(vec![2, 128], None), (vec![0], Some(vec![2, 64]))];
        check_tree::<ChunkPayload>(&am, &out.root, &model, &ranges, &policy).await?;
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn run_after_the_last_leaf() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let tree = TreeSel::Index(0);
        let dest_model = model_of::<()>(prefixed(&[1], 2_000));
        let src_model = model_of::<()>(prefixed(&[2], 2_000));
        let dest = build::<()>(&am, &dest_model, &policy).await?;
        let src = build::<()>(&am, &src_model, &policy).await?;
        let before = walk_tree(&am, tree, &dest).await?;
        let src_leaves = walk_tree(&am, tree, &src).await?.leaves;
        let run = whole_leaf_run::<()>(&am, &src, vec![2], vec![3]).await?;

        storage.reset();
        let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
        let after = walk_tree(&am, tree, &out.root).await?;
        let all: Vec<PageId> = before.leaves.into_iter().chain(src_leaves).collect();
        assert_eq!(after.leaves, all);
        assert!(puts(&storage) <= after.objects - after.leaves.len() as u64);
        let model: Model = dest_model.into_iter().chain(src_model).collect();
        let ranges = [(vec![1, 200], Some(vec![2, 50]))];
        check_tree::<()>(&am, &out.root, &model, &ranges, &policy).await?;
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn run_between_leaves_and_mid_leaf() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let tree = TreeSel::Index(0);
        let dest_model =
            model_of::<()>(prefixed(&[1], 500).into_iter().chain(prefixed(&[3], 500)));
        let dest = build::<()>(&am, &dest_model, &policy).await?;
        let leaves = leaf_entries::<()>(&am, &dest).await?;
        let prefix_of =
            |e: &Entries<()>, i: usize| e.get(i).and_then(|(k, _)| k.first().copied());
        let split = leaves
            .iter()
            .position(|(_, e)| {
                prefix_of(e, 0) == Some(1) && prefix_of(e, e.len() - 1) == Some(3)
            })
            .ok_or("no leaf holds both prefixes")?;
        assert!(split >= 2, "leaf {split}");
        // Between leaves 0 and 1, both under prefix 1.
        let (last_0, first_1) = match (leaves[0].1.last(), leaves[1].1.first()) {
            (Some((a, _)), Some((b, _))) => (a.clone(), b.clone()),
            _ => return Err("empty leaves".into()),
        };
        let between_lo = [&last_0[..], &[0]].concat();
        let between = model_of::<()>(prefixed(&[&last_0[..], &[1]].concat(), 300));
        let mid = model_of::<()>(prefixed(&[2], 500));
        let between_src = build::<()>(&am, &between, &policy).await?;
        let mid_src = build::<()>(&am, &mid, &policy).await?;
        let between_leaves = walk_tree(&am, tree, &between_src).await?.leaves;
        let mid_leaves = walk_tree(&am, tree, &mid_src).await?.leaves;
        assert!(between_leaves.len() > 1 && mid_leaves.len() > 1);
        let muts: Vec<Mutation<()>> = vec![
            Mutation::Run(whole_leaf_run(&am, &between_src, between_lo, first_1).await?),
            Mutation::Run(whole_leaf_run(&am, &mid_src, vec![2], vec![3]).await?),
        ];

        let out = apply_to(&am, &dest, muts, &policy).await?;
        let after: HashSet<PageId> =
            walk_tree(&am, tree, &out.root).await?.leaves.into_iter().collect();
        for (i, (id, _)) in leaves.iter().enumerate() {
            assert_eq!(after.contains(id), i != split, "leaf {i}");
        }
        assert!(between_leaves.iter().chain(&mid_leaves).all(|id| after.contains(id)));
        let model: Model = dest_model.into_iter().chain(between).chain(mid).collect();
        check_tree::<()>(&am, &out.root, &model, &[], &policy).await?;
        Ok(())
    }

    async fn several_runs_and_puts<I: TestItem>() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let dest_keys: Vec<Key> =
            [1, 3, 5, 7].iter().flat_map(|p| prefixed(&[*p], 400)).collect();
        let mut model = model_of::<I>(dest_keys.clone());
        let dest = build::<I>(&am, &model, &policy).await?;
        let mut muts: BTreeMap<Key, Mutation<I>> = BTreeMap::new();
        for (p, n) in [(2u8, 300), (4, 5), (6, 800)] {
            let src_model = model_of::<I>(prefixed(&[p], n));
            let src = build::<I>(&am, &src_model, &policy).await?;
            let run = whole_leaf_run(&am, &src, vec![p], vec![p + 1]).await?;
            muts.insert(vec![p], Mutation::Run(run));
            model.extend(src_model);
        }
        for i in 0..50u64 {
            let r = splitmix(i);
            let k = match r % 3 {
                0 => dest_keys[(r >> 8) as usize % dest_keys.len()].clone(),
                _ => {
                    let p: u8 = [1, 3, 5, 7][(r >> 8) as usize % 4];
                    [&[p][..], &splitmix(r).to_be_bytes()[..]].concat()
                }
            };
            let m = match r % 2 {
                0 => {
                    model.remove(&k);
                    Mutation::Delete(k.clone())
                }
                _ => {
                    model.insert(k.clone(), norm::<I>(r));
                    Mutation::Put(k.clone(), I::from_u64(r))
                }
            };
            muts.insert(k, m);
        }

        let out = apply_to(&am, &dest, muts.into_values().collect(), &policy).await?;
        let ranges = [(vec![2], Some(vec![6, 128])), (vec![4], None)];
        check_tree::<I>(&am, &out.root, &model, &ranges, &policy).await?;
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn several_runs_and_puts_in_one_apply() -> TestResult {
        several_runs_and_puts::<()>().await?;
        several_runs_and_puts::<ChunkPayload>().await
    }

    #[icechunk_macros::tokio_test]
    async fn run_with_entries_pieces() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        type I = ChunkPayload;
        let mut model =
            model_of::<I>(prefixed(&[1], 500).into_iter().chain(prefixed(&[3], 500)));
        let dest = build::<I>(&am, &model, &policy).await?;
        let src = build::<I>(&am, &model_of::<I>(prefixed(&[2], 1_000)), &policy).await?;
        let src_leaves = leaf_entries::<I>(&am, &src).await?;
        let refs: Vec<ChildRef> = whole_leaf_run::<I>(&am, &src, vec![2], vec![3])
            .await?
            .pieces
            .into_iter()
            .filter_map(|p| match p {
                RunPiece::Leaf(c) => Some(c),
                RunPiece::Entries(_) => None,
            })
            .collect();
        assert!(src_leaves.len() >= 6, "{} leaves", src_leaves.len());
        // Leaves 1 and 4 straddle the range: their entries are put one by one.
        let (lo, hi) = match (src_leaves[1].1.first(), src_leaves[5].1.first()) {
            (Some((lo, _)), Some((hi, _))) => (lo.clone(), hi.clone()),
            _ => return Err("empty leaves".into()),
        };
        let pieces = vec![
            RunPiece::Entries(src_leaves[1].1.clone()),
            RunPiece::Leaf(refs[2].clone()),
            RunPiece::Leaf(refs[3].clone()),
            RunPiece::Entries(src_leaves[4].1.clone()),
        ];
        for (_, entries) in &src_leaves[1..5] {
            model.extend(entries.iter().map(|(k, v)| (k.clone(), v.to_u64())));
        }

        let run = LeafRun { lo, hi, pieces };
        let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
        let ranges = [(vec![2], Some(vec![3])), (vec![1, 200], Some(vec![2, 100]))];
        check_tree::<I>(&am, &out.root, &model, &ranges, &policy).await?;
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn run_into_an_occupied_range_fails() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let src = build::<()>(&am, &model_of::<()>(prefixed(&[2], 500)), &policy).await?;
        let wide =
            model_of::<()>(prefixed(&[1], 500).into_iter().chain(prefixed(&[3], 500)));
        let one_inside = |m: &Model| {
            let mut m = m.clone();
            m.insert(vec![2, 128], 0);
            m
        };
        // One key inside the range of a stored tree, of an embedded one; a range
        // over many leaves.
        let cases = [
            (one_inside(&wide), vec![2], vec![3]),
            (one_inside(&model_of::<()>(prefixed(&[1], 3))), vec![2], vec![3]),
            (wide.clone(), vec![1, 64], vec![3, 64]),
            (wide, vec![0], vec![4]),
        ];
        for (dest_model, lo, hi) in cases {
            let dest = build::<()>(&am, &dest_model, &policy).await?;
            let mut run = whole_leaf_run::<()>(&am, &src, vec![2], vec![3]).await?;
            (run.lo, run.hi) = (lo, hi);
            storage.reset();
            let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await;
            assert!(is_occupied(out), "{dest_model:?}");
            assert_eq!(puts(&storage), 0);
        }
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn runs_out_of_order_or_outside_their_range_fail() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let dest_model =
            model_of::<()>(prefixed(&[1], 500).into_iter().chain(prefixed(&[3], 500)));
        let dest = build::<()>(&am, &dest_model, &policy).await?;
        let src = build::<()>(&am, &model_of::<()>(prefixed(&[2], 500)), &policy).await?;
        let run = || whole_leaf_run::<()>(&am, &src, vec![2], vec![3]);
        let entries = |keys: &[&[u8]]| {
            RunPiece::Entries(keys.iter().map(|k| (k.to_vec(), ())).collect())
        };
        let with = |lo: &[u8], hi: &[u8], pieces| {
            Mutation::Run(LeafRun { lo: lo.to_vec(), hi: hi.to_vec(), pieces })
        };

        let pieces = "pieces out of order or outside the range";
        let overlapping = "mutation 1 out of order or overlapping another";
        let mut bad: Vec<(Vec<Mutation<()>>, &str)> = Vec::new();
        // A leaf first key below `lo`, and one at `hi`.
        let mut r = run().await?;
        r.lo = vec![2, 128];
        bad.push((vec![Mutation::Run(r)], pieces));
        let mut r = run().await?;
        r.hi = vec![2, 128];
        bad.push((vec![Mutation::Run(r)], pieces));
        // Entry keys below `lo`, at `hi`, descending, repeated.
        bad.push((vec![with(&[2], &[3], vec![entries(&[&[1, 9]])])], pieces));
        bad.push((vec![with(&[2], &[3], vec![entries(&[&[3]])])], pieces));
        bad.push((vec![with(&[2], &[3], vec![entries(&[&[2, 2], &[2, 1]])])], pieces));
        let repeated = vec![entries(&[&[2, 1]]), entries(&[&[2, 1]])];
        bad.push((vec![with(&[2], &[3], repeated)], pieces));
        // Leaves out of order, and entries before a leaf's first key after it.
        let mut r = run().await?;
        r.pieces.reverse();
        bad.push((vec![Mutation::Run(r)], pieces));
        let mut r = run().await?;
        r.pieces.push(entries(&[&[2, 0]]));
        bad.push((vec![Mutation::Run(r)], pieces));
        // A leaf piece that is not one leaf.
        let mut r = run().await?;
        if let Some(RunPiece::Leaf(c)) = r.pieces.first_mut() {
            c.objects = 2;
        }
        bad.push((
            vec![Mutation::Run(r)],
            "a leaf piece that is not one page with entries",
        ));
        // An empty range; overlapping runs; a key in a run's range; a run in a range.
        bad.push((vec![with(&[2], &[2], vec![])], "mutation 0: empty range"));
        bad.push((
            vec![Mutation::Run(run().await?), with(&[2, 200], &[4], vec![])],
            overlapping,
        ));
        bad.push((
            vec![Mutation::Run(run().await?), Mutation::Put(vec![2, 5], ())],
            overlapping,
        ));
        bad.push((
            vec![Mutation::DeleteRange(vec![1], vec![2, 1]), Mutation::Run(run().await?)],
            overlapping,
        ));

        storage.reset();
        for (muts, expected) in bad {
            let desc = format!("{muts:?}");
            let message = invalid_message(apply_to(&am, &dest, muts, &policy).await);
            assert!(message.is_some_and(|m| m.contains(expected)), "{desc}");
        }
        // Runs need the entries put in the tree to be dropped.
        let snap = <() as TestItem>::snapshot(dest.clone());
        let reader = TreeReader::new(Arc::clone(&am), &snap);
        let muts = vec![Mutation::Run(run().await?)];
        let message =
            invalid_message(capture_with_new(&reader, TreeSel::Index(0), muts).await);
        assert!(message.is_some_and(|m| m.contains("a leaf run in an apply that keeps")));
        assert_eq!(puts(&storage), 0);
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn small_runs_stay_embedded() -> TestResult {
        let policy = tiny_policy(256, 256, 512);
        let dest_model = model_of::<()>(prefixed(&[1], 12));
        let src_model = model_of::<()>(prefixed(&[2], 12));
        // Several entries per leaf: the root rule estimates from the leaves it sees.
        let stored = tiny_policy(128, 256, 0);
        // An embedded source; stored sources into an embedded, an empty and a stored
        // tree. The stored trees are small enough to embed under `policy`.
        for (dest_model, dest_policy, src_policy) in [
            (&dest_model, &policy, &policy),
            (&dest_model, &policy, &stored),
            (&Model::new(), &policy, &stored),
            (&dest_model, &stored, &stored),
        ] {
            let (storage, am) = metered_manager().await;
            let am = Arc::new(am);
            let dest = build::<()>(&am, dest_model, dest_policy).await?;
            let src = build::<()>(&am, &src_model, src_policy).await?;
            assert_eq!(src.height > 0, src_policy.root_budget == 0);
            assert_eq!(dest.height > 0, dest_policy.root_budget == 0);
            let run = whole_leaf_run::<()>(&am, &src, vec![2], vec![3]).await?;
            assert!(src.height == 0 || run.pieces.len() > 1);
            storage.reset();
            let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
            assert!(matches!(out.root.root, LeafOrInternal::Leaf(_)));
            assert_eq!(puts(&storage), 0);
            let model: Model = dest_model
                .iter()
                .chain(&src_model)
                .map(|(k, v)| (k.clone(), *v))
                .collect();
            check_tree::<()>(&am, &out.root, &model, &[], &policy).await?;
        }
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn reused_leaves_into_a_tiny_root_embed_when_they_fit() -> TestResult {
        let policy = tiny_policy(256, 256, 2048);
        let stored = tiny_policy(256, 256, 0);
        let src_model = model_of::<()>(prefixed(&[2], 100));
        // A root of few entries packs into a leaf of high overhead per entry: an
        // estimate from it alone would put the tree over twice the budget.
        for n in 1..=3 {
            let (_, am) = metered_manager().await;
            let am = Arc::new(am);
            let dest_model = model_of::<()>(prefixed(&[1], n));
            let dest = build::<()>(&am, &dest_model, &policy).await?;
            let src = build::<()>(&am, &src_model, &stored).await?;
            assert!(dest.height == 0 && src.height > 0);
            let run = whole_leaf_run::<()>(&am, &src, vec![2], vec![3]).await?;
            assert!(run.pieces.len() > 1);
            let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
            assert!(matches!(out.root.root, LeafOrInternal::Leaf(_)), "{n} entries");
            let model: Model = dest_model.into_iter().chain(src_model.clone()).collect();
            check_tree::<()>(&am, &out.root, &model, &[], &policy).await?;
        }
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn reused_leaves_over_twice_the_budget_are_not_read() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let dest_model = model_of::<()>(prefixed(&[1], 1));
        let src_model = model_of::<()>(prefixed(&[2], 300));
        let dest = build::<()>(&am, &dest_model, &policy).await?;
        let src = build::<()>(&am, &src_model, &policy).await?;
        let run = whole_leaf_run::<()>(&am, &src, vec![2], vec![3]).await?;
        let stored: u64 = run
            .pieces
            .iter()
            .map(|p| match p {
                RunPiece::Leaf(c) => c.stored_bytes,
                RunPiece::Entries(_) => 0,
            })
            .sum();
        assert!(stored > 2 * policy.root_budget, "{stored}");
        am.clear_ic3_page_cache();
        storage.reset();
        let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
        assert_eq!(gets(&storage), 0);
        assert!(matches!(out.root.root, LeafOrInternal::Internal { .. }));
        let model: Model = dest_model.into_iter().chain(src_model).collect();
        check_tree::<()>(&am, &out.root, &model, &[], &policy).await?;
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn reused_leaves_beside_large_entries_are_not_read() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        let policy = tiny_policy(256, 256, 512);
        let dest_model = model_of::<()>(prefixed(&[1], 3));
        let entries_model = model_of::<()>(prefixed(&[2, 0], 300));
        let leaf_model = model_of::<()>(prefixed(&[2, 1], 3));
        let dest = build::<()>(&am, &dest_model, &policy).await?;
        let src = build::<()>(&am, &leaf_model, &tiny_policy(256, 256, 0)).await?;
        let mut run = whole_leaf_run::<()>(&am, &src, vec![2], vec![3]).await?;
        let [RunPiece::Leaf(leaf)] = run.pieces.as_slice() else {
            return Err("not one leaf".into());
        };
        let leaf_id = leaf.id.clone();
        assert!(dest.height == 0 && leaf.stored_bytes <= 2 * policy.root_budget);
        let entries: Entries<()> =
            entries_model.keys().map(|k| (k.clone(), ())).collect();
        let decoded =
            build_leaf(&LeafEntries::BTree(entries_model.keys().cloned().collect()))?;
        assert!(decoded.len() as u64 > 2 * policy.root_budget);
        run.pieces.insert(0, RunPiece::Entries(entries));

        am.clear_ic3_page_cache();
        storage.reset();
        let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
        assert_eq!(gets(&storage), 0);
        assert!(matches!(out.root.root, LeafOrInternal::Internal { .. }));
        assert!(walk_tree(&am, tree, &out.root).await?.leaves.contains(&leaf_id));
        let model: Model =
            dest_model.into_iter().chain(entries_model).chain(leaf_model).collect();
        check_tree::<()>(&am, &out.root, &model, &[], &policy).await?;
        Ok(())
    }

    /// The first key of every leaf of a stored tree.
    async fn first_keys(am: &AssetManager, root: &TreeRootData) -> TestResult<Vec<Key>> {
        Ok(leaf_entries::<()>(am, root)
            .await?
            .into_iter()
            .filter_map(|(_, e)| e.first().map(|(k, _)| k.clone()))
            .collect())
    }

    #[icechunk_macros::tokio_test]
    async fn run_entries_pack_with_the_leaf_they_land_in() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let policy = tiny_policy(256, 256, 512);
        let tree = TreeSel::Index(0);
        let dest_model = model_of::<()>(prefixed(&[1], 500));
        let dest = build::<()>(&am, &dest_model, &policy).await?;
        let leaves = leaf_entries::<()>(&am, &dest).await?;
        let keys: Vec<Key> = leaves[5].1.iter().map(|(k, _)| k.clone()).collect();
        assert!(keys.len() >= 6, "{} keys", keys.len());
        // Runs into the gaps after keys `a` of leaf 5: keys `keys[a] ++ [1, ..]`.
        let gap = |a: usize| ([&keys[a][..], &[0]].concat(), keys[a + 1].clone());
        let gap_keys =
            |a: usize, tag: u8, n: u64| prefixed(&[&keys[a][..], &[tag]].concat(), n);
        let entries_run = |a: usize| {
            let (lo, hi) = gap(a);
            let pieces = vec![RunPiece::Entries(
                gap_keys(a, 1, 3).into_iter().map(|k| (k, ())).collect(),
            )];
            Mutation::Run(LeafRun { lo, hi, pieces })
        };
        let puts =
            |keys: Vec<Key>| keys.into_iter().map(|k| (k.clone(), Mutation::Put(k, ())));

        // Entries-only runs: packed as the same keys put one by one.
        let gaps = [1, 3, 4];
        let runs: Vec<Mutation<()>> = gaps.iter().map(|&a| entries_run(a)).collect();
        let put: BTreeMap<Key, Mutation<()>> =
            gaps.iter().flat_map(|&a| puts(gap_keys(a, 1, 3))).collect();
        let by_runs = apply_to(&am, &dest, runs, &policy).await?.root;
        let by_puts =
            apply_to(&am, &dest, put.into_values().collect(), &policy).await?.root;
        assert_eq!(
            walk_tree(&am, tree, &by_runs).await?.keys,
            walk_tree(&am, tree, &by_puts).await?.keys
        );
        assert_eq!(first_keys(&am, &by_runs).await?, first_keys(&am, &by_puts).await?);
        let mut model = dest_model.clone();
        model.extend(gaps.iter().flat_map(|&a| model_of::<()>(gap_keys(a, 1, 3))));
        check_tree::<()>(&am, &by_runs, &model, &[], &policy).await?;

        // With a run of entries then reused leaves in the gap after key 2.
        let src_model = model_of::<()>(gap_keys(2, 2, 60));
        let src = build::<()>(&am, &src_model, &policy).await?;
        let (lo, hi) = gap(2);
        let mut mixed = whole_leaf_run::<()>(&am, &src, lo, hi).await?;
        assert!(mixed.pieces.len() > 1);
        let lead: Entries<()> = gap_keys(2, 1, 3).into_iter().map(|k| (k, ())).collect();
        mixed.pieces.insert(0, RunPiece::Entries(lead));
        let mut runs: Vec<Mutation<()>> = gaps.iter().map(|&a| entries_run(a)).collect();
        runs.insert(1, Mutation::Run(mixed));
        let put: BTreeMap<Key, Mutation<()>> = gaps
            .iter()
            .flat_map(|&a| puts(gap_keys(a, 1, 3)))
            .chain(puts(gap_keys(2, 1, 3)))
            .chain(puts(src_model.keys().cloned().collect()))
            .collect();
        let by_runs = apply_to(&am, &dest, runs, &policy).await?.root;
        let by_puts =
            apply_to(&am, &dest, put.into_values().collect(), &policy).await?.root;
        let (w_runs, w_puts) = (
            walk_tree(&am, tree, &by_runs).await?,
            walk_tree(&am, tree, &by_puts).await?,
        );
        assert_eq!(w_runs.keys, w_puts.keys);
        // Leaf 5 becomes its keys up to the gap with the entries put there, packed as
        // one sequence, the reused leaves, and the rest packed as one sequence.
        let packed_keys = |mut keys: Vec<Key>| -> TestResult<Vec<Key>> {
            keys.sort();
            let pages = pack_rebalanced(&LeafEntries::BTree(keys), policy.leaf, 1)?;
            Ok(pages.into_iter().map(|p| p.first_key).collect())
        };
        let before: Vec<Key> = keys[..=2]
            .iter()
            .cloned()
            .chain(gap_keys(1, 1, 3))
            .chain(gap_keys(2, 1, 3))
            .collect();
        let after: Vec<Key> = keys[3..]
            .iter()
            .cloned()
            .chain(gap_keys(3, 1, 3))
            .chain(gap_keys(4, 1, 3))
            .collect();
        let all_leaves = first_keys(&am, &dest).await?;
        let expected: Vec<Key> = all_leaves[..5]
            .iter()
            .cloned()
            .chain(packed_keys(before)?)
            .chain(first_keys(&am, &src).await?)
            .chain(packed_keys(after)?)
            .chain(all_leaves[6..].iter().cloned())
            .collect();
        assert_eq!(first_keys(&am, &by_runs).await?, expected);
        let src_leaves = walk_tree(&am, tree, &src).await?.leaves;
        let kept: HashSet<&PageId> = w_runs.leaves.iter().collect();
        assert!(src_leaves.iter().all(|id| kept.contains(id)));
        model.extend(model_of::<()>(gap_keys(2, 1, 3)));
        model.extend(src_model);
        check_tree::<()>(&am, &by_runs, &model, &[], &policy).await?;
        Ok(())
    }

    /// A run that splits a destination leaf leaves no leaf under the threshold next to
    /// a reused one.
    #[icechunk_macros::tokio_test]
    async fn split_pieces_absorb_a_reused_leaf() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::Index(0);
        // A page stores about 100 bytes of overhead: a target of 1024 bytes puts the
        // threshold (410 bytes) above the destination's one leaf and its pieces.
        let policy = tiny_policy(1024, 1024, 2048);
        let dest_model = model_of::<()>((0..5u8).flat_map(|i| [vec![1, i], vec![3, i]]));
        let dest = build::<()>(&am, &dest_model, &tiny_policy(1024, 1024, 0)).await?;
        assert_eq!(walk_tree(&am, tree, &dest).await?.leaves.len(), 1);
        let src_model = model_of::<()>(prefixed(&[2], 2_000));
        let src = build::<()>(&am, &src_model, &policy).await?;
        let src_leaves = walk_tree(&am, tree, &src).await?.leaves;
        let run = whole_leaf_run::<()>(&am, &src, vec![2], vec![3]).await?;

        let out = apply_to(&am, &dest, vec![Mutation::Run(run)], &policy).await?;
        let model: Model = dest_model.into_iter().chain(src_model).collect();
        check_tree::<()>(&am, &out.root, &model, &[], &policy).await?;
        let leaves = walk_tree(&am, tree, &out.root).await?.leaves;
        let from_src: HashSet<&PageId> = src_leaves.iter().collect();
        let mut beside = 0;
        for (i, id) in leaves.iter().enumerate() {
            let next_to_src = [i.checked_sub(1), Some(i + 1)]
                .into_iter()
                .flatten()
                .filter_map(|j| leaves.get(j))
                .any(|n| from_src.contains(n));
            if !next_to_src {
                continue;
            }
            beside += 1;
            let (_, stored) =
                am.fetch_ic3_page_sized(tree.dir(), tree.leaf_kind(), id).await?;
            let small = small_leaf_bytes(policy.leaf);
            assert!(stored >= small, "leaf {i} stores {stored} bytes");
        }
        assert!(beside >= 2);
        let kept = leaves.iter().filter(|id| from_src.contains(id)).count();
        assert!(kept + 2 >= src_leaves.len(), "{kept} of {}", src_leaves.len());
        Ok(())
    }

    fn record_key(n: u32) -> Key {
        (n * 2).to_be_bytes().to_vec()
    }

    fn record_value(key: &[u8]) -> Vec<u8> {
        [b"value ", key].concat()
    }

    async fn apply_records(
        am: &Arc<AssetManager>,
        root: &TreeRootData,
        muts: Vec<Mutation<Vec<u8>>>,
        policy: &TreePolicy,
    ) -> SessionResult<CowOutcome<Vec<u8>>> {
        let ops = TreeSel::CatalogOps.empty_root();
        let reader = TreeReader::for_repo_info(Arc::clone(am), root, &ops);
        apply(&reader, am, TreeSel::CatalogSnapshots, muts, policy).await
    }

    /// A snapshot entries tree grown by 30 rounds of 20 ascending puts, checked after
    /// every round, and its keys.
    async fn grown_record_tree(
        am: &Arc<AssetManager>,
        policy: &TreePolicy,
    ) -> TestResult<(TreeRootData, Vec<Key>)> {
        let tree = TreeSel::CatalogSnapshots;
        let mut root = tree.empty_root();
        let mut keys = Vec::new();
        for round in 0..30 {
            let fresh: Vec<Key> =
                (round * 20..(round + 1) * 20).map(record_key).collect();
            let muts =
                fresh.iter().map(|k| Mutation::Put(k.clone(), record_value(k))).collect();
            root = apply_records(am, &root, muts, policy).await?.root;
            keys.extend(fresh);
            assert_eq!(walk_tree(am, tree, &root).await?.keys, keys);
        }
        Ok((root, keys))
    }

    #[icechunk_macros::tokio_test]
    async fn record_trees_grow_at_the_right_edge() -> TestResult {
        use crate::storage::{Settings, Storage as _, StorageContext};

        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::CatalogSnapshots;
        let policy = tiny_policy(512, 512, 512);
        let (root, keys) = grown_record_tree(&am, &policy).await?;
        assert!(root.height >= 2, "height {}", root.height);

        let ops = TreeSel::CatalogOps.empty_root();
        let reader = TreeReader::for_repo_info(Arc::clone(&am), &root, &ops);
        for k in &keys {
            let (leaf, i) = reader.find(tree, k).await?.ok_or("missing record")?;
            assert_eq!(leaf.record_value(i)?, record_value(k));
        }
        let leaves = reader.leaves_back(tree, LeafAt::Last, usize::MAX).await?;
        let descending: Vec<Key> = leaves
            .iter()
            .flat_map(|leaf| (0..leaf.len()).rev().map(|i| leaf.key(i)))
            .collect::<RepositoryResult<_>>()?;
        assert_eq!(descending, keys.iter().rev().cloned().collect::<Vec<_>>());

        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let stored: Vec<String> = storage
            .list_objects(&ctx, "")
            .await?
            .map_ok(|info| info.id)
            .try_collect()
            .await?;
        assert!(!stored.is_empty());
        assert!(stored.iter().all(|k| k.starts_with("catalog/snapshots/")), "{stored:?}");
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn record_trees_take_a_key_in_the_middle() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::CatalogSnapshots;
        let policy = tiny_policy(512, 512, 512);
        let (root, mut keys) = grown_record_tree(&am, &policy).await?;

        let middle = (300u32 * 2 + 1).to_be_bytes().to_vec();
        assert!(keys.last().is_some_and(|max| &middle < max));
        let muts = vec![Mutation::Put(middle.clone(), record_value(&middle))];
        let root = apply_records(&am, &root, muts, &policy).await?.root;
        keys.push(middle.clone());
        keys.sort();
        assert_eq!(walk_tree(&am, tree, &root).await?.keys, keys);

        let ops = TreeSel::CatalogOps.empty_root();
        let reader = TreeReader::for_repo_info(Arc::clone(&am), &root, &ops);
        let (leaf, i) = reader.find(tree, &middle).await?.ok_or("missing record")?;
        assert_eq!(leaf.record_value(i)?, record_value(&middle));
        Ok(())
    }

    #[icechunk_macros::tokio_test]
    async fn an_update_can_refuse_an_existing_record() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let tree = TreeSel::CatalogSnapshots;
        let policy = tiny_policy(512, 512, 512);
        let present = record_key(1);
        let muts = vec![Mutation::Put(present.clone(), record_value(&present))];
        let root = apply_records(&am, &tree.empty_root(), muts, &policy).await?.root;

        let refuse = |key: &Key| -> Mutation<Vec<u8>> {
            let value = record_value(key);
            Mutation::Update(
                key.clone(),
                Box::new(move |old| match old {
                    Some(_) => Err(SessionError::capture(SessionErrorKind::Unsupported(
                        "taken".into(),
                    ))),
                    None => Ok(Some(value)),
                }),
            )
        };
        let err = apply_records(&am, &root, vec![refuse(&present)], &policy)
            .await
            .err()
            .ok_or("no error")?;
        assert!(matches!(err.kind(), SessionErrorKind::Unsupported(m) if m == "taken"));

        let absent = record_key(2);
        let root = apply_records(&am, &root, vec![refuse(&absent)], &policy).await?.root;
        assert_eq!(
            root.root,
            LeafOrInternal::Leaf(LeafEntries::Record(vec![
                (present.clone(), record_value(&present)),
                (absent.clone(), record_value(&absent)),
            ]))
        );
        Ok(())
    }
}
