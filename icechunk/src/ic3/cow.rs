//! Copy-on-write tree apply (format design §11.1, §11.3): sorted mutations applied to
//! one tree of a snapshot. Only the pages whose key intervals hold mutation keys are
//! fetched, one round per level. Each changed stretch of adjacent leaves under one
//! parent is re-packed as one sequence, and so is each run of adjacent internal pages
//! with a changed child, up to the embedded root; every other page is kept by id.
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
}

impl<I> Mutation<I> {
    /// The key, or the range's `lo`.
    pub fn key(&self) -> &[u8] {
        match self {
            Mutation::Put(k, _)
            | Mutation::PutIfAbsent(k, _)
            | Mutation::Delete(k)
            | Mutation::DeleteRange(k, _)
            | Mutation::Update(k, _) => k,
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

/// Entries of another tree of the same kind in the key range `[lo, hi)`.
#[derive(Debug)]
pub struct LeafRun<I> {
    pub lo: Vec<u8>,
    pub hi: Vec<u8>,
    pub pieces: Vec<RunPiece<I>>,
}

/// Keyed entries, in key order.
type Entries<I> = Vec<(Vec<u8>, I)>;

/// The item type of each tree kind: [`NodeRecord`] (nodes), [`ChunkPayload`] (chunk
/// refs), `()` (index), `bool` (delta put flag). A replacement by an equal item leaves
/// the tree unchanged.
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
        ObjectKind::IndexLeaf
    }

    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>> {
        match leaf {
            LeafEntries::Index(v) => Ok(v.into_iter().map(|k| (k, ())).collect()),
            other => wrong_leaf(&other, Self::leaf_kind()),
        }
    }

    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries> {
        Ok(LeafEntries::Index(entries.into_iter().map(|(k, ())| k).collect()))
    }
}

impl CowItem for bool {
    fn leaf_kind() -> ObjectKind {
        ObjectKind::DeltaLeaf
    }

    fn decompose(leaf: LeafEntries) -> RepositoryResult<Entries<Self>> {
        match leaf {
            LeafEntries::Delta(v) => Ok(v),
            other => wrong_leaf(&other, Self::leaf_kind()),
        }
    }

    fn compose(entries: Entries<Self>) -> RepositoryResult<LeafEntries> {
        Ok(LeafEntries::Delta(entries))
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
    /// `None` for the embedded root.
    id: Option<PageId>,
    stored_len: u64,
    leaf: LeafInput,
    parent: Option<(usize, usize)>,
    /// The mutations routed to it.
    muts: Range<usize>,
}

/// A stretch of adjacent leaves under one parent whose merge changed an entry.
#[derive(Debug)]
struct Stretch<I> {
    /// `None` for the embedded root leaf.
    parent: Option<Children>,
    /// The stored leaves it replaces.
    leaves: Vec<PageId>,
    entries: Entries<I>,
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
    /// Stored leaves the stretches replace, and their stored bytes.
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
/// Mutations must be sorted by key, one per key (a `DeleteRange` by `lo`, non-empty,
/// with no other mutation's key in it). One round per level fetches only the pages
/// whose key intervals hold mutation keys; the touched leaves, by stretches of adjacent
/// leaves under one parent, are merged with their mutations. A stretch whose merge
/// inserts, removes and replaces nothing (a `PutIfAbsent` of a present key, a `Delete`
/// of an absent one, a replacement by an equal item) keeps its leaves. Uploads nothing.
pub async fn capture<I: CowItem>(
    reader: &TreeReader<'_>,
    tree: TreeSel,
    muts: Vec<Mutation<I>>,
) -> SessionResult<Captured<I>> {
    capture_inner(reader, tree, muts, false).await
}

/// [`capture`], also keeping the entries the mutations put ([`Captured::new_entries`]).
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
    let root = reader.snap.existing_root(tree).inject()?.clone();
    // Owned bounds, so the descent holds no borrow of the closures (not `Sync`).
    let bounds: Vec<(Vec<u8>, Option<Vec<u8>>)> = muts
        .iter()
        .map(|m| match m {
            Mutation::DeleteRange(lo, hi) => (lo.clone(), Some(hi.clone())),
            m => (m.key().to_vec(), None),
        })
        .collect();
    let (levels, leaves) = descend(&reader.am, tree, &root, &bounds).await.inject()?;
    drop(bounds);

    let read = leaves
        .iter()
        .filter_map(|l| match &l.leaf {
            LeafInput::Page(p) => Some((p.decoded_len() as u64, p.len() as u64)),
            LeafInput::Embedded(_) => None,
        })
        .fold((0, 0), |(b, n), (pb, pn)| (b + pb, n + pn));
    let groups = runs(&leaves, |l| l.parent);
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
        let run_muts = take_muts(&mut muts, first.muts.start..last.muts.end).inject()?;
        let ids: Vec<(PageId, u64)> = stretch
            .iter()
            .filter_map(|l| l.id.clone().map(|id| (id, l.stored_len)))
            .collect();
        let inputs: Vec<LeafInput> = stretch.into_iter().map(|l| l.leaf).collect();
        let merged =
            reader.am.run_blocking(move || Ok(merge_stretch(inputs, run_muts, keep_new)));
        jobs.push(async move {
            let merged = merged.await.inject()??;
            Ok::<_, crate::session::SessionError>((parent, ids, merged))
        });
    }
    if let Some(j) = muts
        .iter()
        .position(|m| m.as_ref().is_some_and(|m| !matches!(m, Mutation::DeleteRange(..))))
    {
        return Err(invalid(format!("mutation {j} reached no leaf"))).inject();
    }
    drop(muts);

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
    for (parent, ids, m) in try_join_all(jobs).await? {
        captured.inserted += m.inserted;
        captured.removed += m.removed;
        captured.old.extend(m.old);
        captured.new.extend(m.new);
        if !m.changed {
            continue;
        }
        captured.replaced.0 += ids.len() as u64;
        captured.replaced.1 += ids.iter().map(|(_, len)| len).sum::<u64>();
        captured.stretches.push(Stretch {
            parent,
            leaves: ids.into_iter().map(|(id, _)| id).collect(),
            entries: m.entries,
        });
    }
    Ok(captured)
}

/// Mutations ascend by key, ranges by `lo` and are non-empty, and no key falls below
/// the `hi` of a range before it.
fn check_order<I>(muts: &[Mutation<I>]) -> RepositoryResult<()> {
    // The bound the next key must reach: strictly above a key, at least a range's `hi`.
    let mut prev: Option<(&[u8], bool)> = None;
    for (j, m) in muts.iter().enumerate() {
        let k = m.key();
        if let Mutation::DeleteRange(lo, hi) = m
            && lo >= hi
        {
            return Err(invalid(format!("mutation {j}: empty range")));
        }
        if let Some((bound, strict)) = prev
            && (k < bound || (strict && k == bound))
        {
            return Err(invalid(format!(
                "mutation {j} out of order or overlapping another"
            )));
        }
        prev = Some(match m {
            Mutation::DeleteRange(_, hi) => (hi, false),
            _ => (k, true),
        });
    }
    Ok(())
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
                    id: None,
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
                targets.push(((pi, c), page.children[c].id.clone(), mr));
            }
        }
        if level == 1 {
            let leaves =
                try_join_all(targets.into_iter().map(|(parent, id, muts)| async move {
                    let (page, stored_len) = am
                        .fetch_ic3_page_sized(tree.dir(), tree.leaf_kind(), &id)
                        .await?;
                    Ok::<_, RepositoryError>(Reached {
                        id: Some(id),
                        stored_len,
                        leaf: LeafInput::Page(page),
                        parent: Some(parent),
                        muts,
                    })
                }))
                .await?;
            return Ok((levels, leaves));
        }
        let fetched =
            try_join_all(targets.into_iter().map(|(parent, id, muts)| async move {
                let (children, stored_len) =
                    fetch_internal(am, tree.dir(), level - 1, &id).await?;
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

/// The mutations `muts[keys]` of one stretch: its point mutations, taken, and copies of
/// the ranges, which may reach further stretches.
fn take_muts<I>(
    muts: &mut [Option<Mutation<I>>],
    keys: Range<usize>,
) -> RepositoryResult<Vec<Mutation<I>>> {
    let mut out = Vec::with_capacity(keys.len());
    for j in keys {
        let m = match &muts[j] {
            Some(Mutation::DeleteRange(lo, hi)) => {
                Mutation::DeleteRange(lo.clone(), hi.clone())
            }
            _ => muts[j]
                .take()
                .ok_or_else(|| invalid(format!("mutation {j} routed twice")))?,
        };
        out.push(m);
    }
    Ok(out)
}

/// Maximal runs of adjacent items with the same parent page and consecutive child
/// indices, as ranges of `items`; items without a parent form one run.
fn runs<T>(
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
    entries: Entries<I>,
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
    let mut entries = Vec::new();
    for input in inputs {
        let leaf = match input {
            LeafInput::Page(p) => p.entries().or_repo().inject()?,
            LeafInput::Embedded(e) => e,
        };
        entries.extend(I::decompose(leaf).inject()?);
    }
    merge(entries, muts, keep_new)
}

/// Moves the entries below `key` to `out`.
fn copy_below<I>(
    it: &mut std::iter::Peekable<std::vec::IntoIter<(Vec<u8>, I)>>,
    out: &mut Entries<I>,
    key: &[u8],
) {
    while let Some(e) = it.next_if(|(k, _)| k.as_slice() < key) {
        out.push(e);
    }
}

/// A stretch's entries, in key order, merged with its mutations (sorted).
fn merge<I: CowItem>(
    entries: Entries<I>,
    muts: Vec<Mutation<I>>,
    keep_new: bool,
) -> SessionResult<Merged<I>> {
    if entries.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(malformed("leaf keys out of order")).inject();
    }
    let mut m = Merged {
        entries: Vec::with_capacity(entries.len() + muts.len()),
        changed: false,
        inserted: 0,
        removed: 0,
        old: Vec::new(),
        new: Vec::new(),
    };
    let mut replaced = false;
    let mut it = entries.into_iter().peekable();
    for mu in muts {
        let (existing, new) = match mu {
            Mutation::DeleteRange(lo, hi) => {
                copy_below(&mut it, &mut m.entries, &lo);
                while let Some(e) = it.next_if(|(k, _)| k.as_slice() < hi.as_slice()) {
                    m.removed += 1;
                    m.old.push(e);
                }
                continue;
            }
            mu => {
                copy_below(&mut it, &mut m.entries, mu.key());
                let existing = it.next_if(|(k, _)| k.as_slice() == mu.key());
                match (mu, existing) {
                    (Mutation::PutIfAbsent(_, _), Some(e)) => {
                        m.entries.push(e);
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
                    (Mutation::DeleteRange(..), _) => continue,
                }
            }
        };
        match (existing, new) {
            (Some(e), Some(n)) => {
                replaced |= e.1 != n.1;
                m.old.push(e);
                if keep_new {
                    m.new.push(n.clone());
                }
                m.entries.push(n);
            }
            (Some(e), None) => {
                m.removed += 1;
                m.old.push(e);
            }
            (None, Some(n)) => {
                m.inserted += 1;
                if keep_new {
                    m.new.push(n.clone());
                }
                m.entries.push(n);
            }
            (None, None) => {}
        }
    }
    m.entries.extend(it);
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
fn pack_rebalanced<S: PageSource>(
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

/// A changed stretch, packed and not uploaded yet.
#[derive(Debug)]
struct PackedStretch {
    parent: Option<Children>,
    leaves: Vec<PageId>,
    entries: LeafEntries,
    pages: Vec<PackedPage>,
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

/// The new tree's entries in key order: the old tree's untouched leaves, read in full,
/// with each changed stretch's merged entries in place of its leaves.
async fn collect<I: CowItem>(
    am: &AssetManager,
    tree: TreeSel,
    root: &Visited,
    packed: &[PackedStretch],
) -> RepositoryResult<Entries<I>> {
    let mut first_of: HashMap<&PageId, usize> = HashMap::new();
    let mut skip: HashSet<&PageId> = HashSet::new();
    for (s, stretch) in packed.iter().enumerate() {
        for (i, id) in stretch.leaves.iter().enumerate() {
            if i == 0 {
                first_of.insert(id, s);
            } else {
                skip.insert(id);
            }
        }
    }
    let dir = tree.dir();
    let (mut level, mut frontier) = (root.level, root.children.clone());
    while level > 1 {
        let lists = try_join_all(
            frontier.iter().map(|c| fetch_internal(am, dir, level - 1, &c.id)),
        )
        .await?;
        frontier = lists.into_iter().flat_map(|(children, _)| children).collect();
        level -= 1;
    }
    let untouched = try_join_all(
        frontier
            .iter()
            .filter(|c| !first_of.contains_key(&c.id) && !skip.contains(&c.id))
            .map(|c| am.fetch_ic3_page(dir, tree.leaf_kind(), &c.id)),
    )
    .await?;
    let mut untouched = untouched.into_iter();
    let mut out = Vec::new();
    for c in &frontier {
        if let Some(&s) = first_of.get(&c.id) {
            out.extend(I::decompose(packed[s].entries.clone())?);
        } else if !skip.contains(&c.id) {
            let page =
                untouched.next().ok_or_else(|| malformed("a leaf fetched no page"))?;
            out.extend(I::decompose(page.entries().or_repo()?)?);
        }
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
        if stretches.iter().any(|s| !s.entries.is_empty()) {
            return Err(malformed(format!(
                "{tree:?} tree: entry count below its leaves'"
            )));
        }
        return Ok(tree.empty_root());
    }
    let leaf_policy = policy.leaf;
    let packed: Vec<PackedStretch> = try_join_all(stretches.into_iter().map(|s| {
        am.run_blocking(move || {
            let entries = I::compose(s.entries)?;
            let pages = pack_rebalanced(&entries, leaf_policy, 1).or_repo()?;
            Ok(PackedStretch { parent: s.parent, leaves: s.leaves, entries, pages })
        })
    }))
    .await?;
    let dir = tree.dir();
    let budget = policy.root_budget;

    // Whole tree embedded when it fits (§4.3). Leaves repeat per-page overhead, so
    // their decoded sizes overstate the whole leaf: check exactly below twice the budget.
    let packed = match levels.first().and_then(|l| l.first()) {
        None => {
            let [PackedStretch { entries, pages, .. }] =
                <[PackedStretch; 1]>::try_from(packed).map_err(|_| {
                    malformed("a tree of height 0 with several stretches")
                })?;
            let decoded: u64 = pages.iter().map(|p| p.decoded_len).sum();
            let (entries, fits) = match pages.as_slice() {
                [only] => {
                    let fits = only.decoded_len <= budget.min(leaf_policy.decoded_cap);
                    (entries, fits)
                }
                _ if decoded <= budget.saturating_mul(2) => {
                    whole_fits(am, entries, policy).await?
                }
                _ => (entries, false),
            };
            if fits {
                return Ok(embedded(entries));
            }
            drop(entries);
            let mut totals = Totals::default();
            let leaves = upload_all(am, dir, stream::iter(pages), &mut totals).await?;
            let (height, top) =
                build_upper_levels(am, dir, leaves, 1, policy, &mut totals).await?;
            return Ok(TreeRootData {
                height,
                root: LeafOrInternal::Internal { level: height, children: top },
                entry_count,
                object_count: totals.objects,
                stored_bytes: totals.stored_bytes,
            });
        }
        Some(root_page) => {
            let (bytes, n) = packed
                .iter()
                .flat_map(|s| &s.pages)
                .fold(read, |(b, n), p| (b + p.decoded_len, n + p.entries));
            // Decoded bytes per entry of the leaves seen, times the new entry count.
            let estimate = (n > 0).then(|| entry_count as f64 * bytes as f64 / n as f64);
            if estimate.is_some_and(|e| e <= budget as f64 * 2.0) {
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
            packed
        }
    };

    let mut totals = Totals::default();
    let mut replaced = replaced;
    // The children of every internal page uploaded, with its stored length.
    let mut new_pages: HashMap<PageId, (Vec<ChildRef>, u64)> = HashMap::new();
    let mut parents = Vec::with_capacity(packed.len());
    let mut groups = Vec::with_capacity(packed.len());
    for s in packed {
        parents
            .push(s.parent.ok_or_else(|| malformed("a leaf stretch without a parent"))?);
        groups.push(s.pages);
    }
    let mut repl: Vec<(Children, Vec<ChildRef>)> = parents
        .into_iter()
        .zip(upload_groups(am, dir, groups, &mut totals).await?)
        .collect();

    let internal_policy = policy.internal;
    for d in (1..levels.len()).rev() {
        let pages = &levels[d];
        let lists = splice(pages, std::mem::take(&mut repl));
        let mut parents = Vec::new();
        let mut jobs = Vec::new();
        for run in runs(&lists, |(i, _)| pages[*i].parent) {
            let run = &lists[run];
            let (pi, c) =
                run.first().and_then(|(i, _)| pages[*i].parent).ok_or_else(|| {
                    malformed("an internal page below the root without a parent")
                })?;
            parents.push((pi, c..c + run.len()));
            for (i, _) in run {
                replaced.0 += 1;
                replaced.1 += pages[*i].stored_len;
            }
            let children: Vec<ChildRef> =
                run.iter().flat_map(|(_, list)| list.iter().cloned()).collect();
            let level = pages[run[0].0].level;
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

    let root_page = levels
        .first()
        .and_then(|l| l.first())
        .ok_or_else(|| malformed("a tree without its root"))?;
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
/// target is re-split with the one before it into two even halves. Internal pages
/// with a changed child are re-packed the same way with the `internal` policy, up to
/// the root; emptied leaves and pages leave their parents. The root follows §4.3: the
/// whole tree, embedded, if it fits the root budget as one leaf; else the top child
/// list if it fits, else more levels. Counts stay exact: entries from the merges, and
/// objects and stored bytes as the input's minus the pages replaced plus the new ones.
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
            NodeId, Path,
            manifest::NativeChunkRef,
            v3::{
                fields::split_doc,
                ids::{IndexId, WriterId},
                keys::node_key,
                page::{IndexDefData, build_leaf},
                record::RecordBody,
                values::ValueType,
            },
        },
        ic3::{
            pack::build_tree,
            snapshot::SnapshotV3,
            test_utils::{metered_manager, tiny_policy},
            tree::LeafRef,
        },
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
                    value_type: ValueType::Int64,
                    where_json: b"null".to_vec(),
                    pipeline_json: b"[]".to_vec(),
                    strict: false,
                };
                data.indexes.push((def, root));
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

    struct Walked {
        keys: Vec<Key>,
        leaves: Vec<PageId>,
        objects: u64,
        stored_bytes: u64,
    }

    /// Walks the stored tree, checking levels, first keys, entry counts, subtree sizes
    /// and key order.
    async fn walk(
        am: &AssetManager,
        tree: TreeSel,
        root: &TreeRootData,
    ) -> TestResult<Walked> {
        let mut w =
            Walked { keys: Vec::new(), leaves: Vec::new(), objects: 0, stored_bytes: 0 };
        let children = match &root.root {
            LeafOrInternal::Leaf(e) => {
                assert_eq!(root.height, 0);
                w.keys.extend((0..e.len()).filter_map(|i| e.key(i).map(<[u8]>::to_vec)));
                return Ok(w);
            }
            LeafOrInternal::Internal { level, children } => {
                assert_eq!(*level, root.height);
                assert!(!children.is_empty());
                children.clone()
            }
        };
        let mut stack: Vec<(ChildRef, u8)> =
            children.into_iter().rev().map(|c| (c, root.height - 1)).collect();
        while let Some((child, level)) = stack.pop() {
            let kind = if level == 0 { tree.leaf_kind() } else { ObjectKind::Internal };
            let (page, stored_len) =
                am.fetch_ic3_page_sized(tree.dir(), kind, &child.id).await?;
            w.objects += 1;
            w.stored_bytes += stored_len;
            assert_eq!(page.level(), level);
            assert!(!page.is_empty());
            assert_eq!(page.keys()?.get(0)?, child.first_key);
            if level == 0 {
                assert_eq!(page.len() as u64, child.entries);
                assert_eq!((child.objects, child.stored_bytes), (1, stored_len));
                w.keys.extend(page.keys()?.iter_from(0).collect::<Result<Vec<_>, _>>()?);
                w.leaves.push(child.id);
            } else {
                assert_eq!(page.child_entries()?.iter().sum::<u64>(), child.entries);
                let grandchildren = internal_children(&page)?;
                assert_eq!(
                    child.objects,
                    1 + grandchildren.iter().map(|c| c.objects).sum::<u64>()
                );
                assert_eq!(
                    child.stored_bytes,
                    stored_len
                        + grandchildren.iter().map(|c| c.stored_bytes).sum::<u64>()
                );
                stack.extend(grandchildren.into_iter().rev().map(|c| (c, level - 1)));
            }
        }
        assert!(w.keys.windows(2).all(|p| p[0] < p[1]), "keys out of order");
        Ok(w)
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
        let w = walk(am, tree, root).await?;
        let keys: Vec<Key> = model.keys().cloned().collect();
        assert_eq!(w.keys, keys);
        assert_eq!(root.entry_count, model.len() as u64);
        assert_eq!((root.object_count, root.stored_bytes), (w.objects, w.stored_bytes));
        if let LeafOrInternal::Internal { children, .. } = &root.root {
            assert_eq!(
                (root.object_count, root.stored_bytes),
                (
                    children.iter().map(|c| c.objects).sum(),
                    children.iter().map(|c| c.stored_bytes).sum()
                )
            );
        }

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

    /// Whether it shrinks the tree, and its mutations.
    type Batch = (bool, Vec<Spec>);

    fn batches() -> impl Strategy<Value = Vec<Batch>> {
        prop::collection::vec(
            (prop::bool::weighted(0.3), prop::collection::vec(spec(), 0..40)),
            1..=5,
        )
    }

    /// Valid mutations from `specs`, applied to `model`; returns them, the old entries
    /// and whether the model changed. A shrinking batch deletes existing keys in place
    /// of its puts.
    /// Keys with their expected values, in key order.
    type KeyValues = Vec<(Key, u64)>;

    fn mutations<I: TestItem>(
        (shrink, specs): Batch,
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
        let mut model: Model = initial
            .into_iter()
            .map(|k| {
                let v = k
                    .iter()
                    .fold(17u64, |h, b| h.wrapping_mul(31).wrapping_add(u64::from(*b)));
                let v = norm::<I>(v);
                (k, v)
            })
            .collect();
        let mut root = build_tree(&am, tree, entries::<I>(&model)?, &policy).await?;
        check_tree::<I>(&am, &root, &model, &ranges, &policy).await?;
        for batch in batches {
            let (muts, expected_old, expected_new, changed) =
                mutations::<I>(batch, &mut model);
            let snap = I::snapshot(root.clone());
            let reader = TreeReader::new(Arc::clone(&am), &snap);
            let puts_before = puts(&storage);
            let captured = capture_with_new(&reader, tree, muts).await?;
            let old = |o: &[(Key, I)]| -> Vec<(Key, u64)> {
                o.iter().map(|(k, i)| (k.clone(), i.to_u64())).collect()
            };
            assert_eq!(old(captured.old()), expected_old);
            assert_eq!(old(captured.new_entries()), expected_new);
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
            build_tree(am, TreeSel::Index(0), LeafEntries::Index(keys.to_vec()), policy)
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
            let root = snap.data.indexes[0].1.clone();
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
        let root = snap.data.indexes[0].1.clone();
        let height = u64::from(root.height);
        assert!(height >= 2, "height {height}");
        let before = walk(&am, tree, &root).await?;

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

        let after = walk(&am, tree, &out.root).await?;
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
        let root = snap.data.indexes[0].1.clone();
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
}
