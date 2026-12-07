//! Bulk tree packing (format design §4.3, §4.4). Pages close on their stored size
//! (header plus compressed payload) against a per-tree target, under the decoded cap;
//! the closing rule depends only on the input sequence, so page boundaries do too.

use std::ops::Range;

use futures::{StreamExt as _, TryStreamExt as _, stream};
use tokio::sync::mpsc::{self, error::TrySendError};

use super::{V3ResultExt as _, invalid, snapshot::TreeSel};
use crate::{
    asset_manager::AssetManager,
    config::Ic3Config,
    format::{
        manifest::ChunkPayload,
        snapshot::DimensionName,
        v3::{
            V3Error, V3Result,
            page::{
                ChildRef, LeafEntries, LeafOrInternal, ObjectKind, TreeRootData,
                build_internal, build_leaf_range, encode_object,
            },
            record::{NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::pages::PageDir,
    repository::RepositoryResult,
};

/// When a page closes: once its stored size reaches `stored_target`, or its decoded
/// size reaches `decoded_cap`. No page exceeds `decoded_cap`.
#[derive(Clone, Copy, Debug)]
pub struct ClosePolicy {
    pub stored_target: u64,
    pub decoded_cap: u64,
    pub zstd_level: i32,
}

#[derive(Clone, Copy, Debug)]
pub struct TreePolicy {
    pub leaf: ClosePolicy,
    pub internal: ClosePolicy,
    /// Decoded size up to which the top level is embedded in the snapshot.
    pub root_budget: u64,
}

impl TreePolicy {
    /// Deltas use the index leaf target.
    pub fn for_tree(cfg: &Ic3Config, tree: TreeSel) -> Self {
        let close = |stored_target| ClosePolicy {
            stored_target,
            decoded_cap: cfg.decoded_cap_bytes(),
            zstd_level: cfg.zstd_level(),
        };
        let internal = cfg.internal_target_bytes();
        let (leaf_target, internal_target, root_budget) = match tree {
            TreeSel::Nodes => {
                (cfg.node_leaf_target_bytes(), internal, cfg.root_budget_bytes())
            }
            TreeSel::ChunkRefs => {
                (cfg.chunk_refs_leaf_target_bytes(), internal, cfg.root_budget_bytes())
            }
            TreeSel::Index(_) => {
                (cfg.index_leaf_target_bytes(), internal, cfg.index_root_budget_bytes())
            }
            TreeSel::Delta { .. } => {
                (cfg.index_leaf_target_bytes(), internal, cfg.delta_root_budget_bytes())
            }
            TreeSel::CatalogSnapshots => (
                cfg.catalog_snapshot_leaf_target_bytes(),
                cfg.catalog_internal_target_bytes(),
                cfg.catalog_root_budget_bytes(),
            ),
            TreeSel::CatalogOps => (
                cfg.catalog_ops_leaf_target_bytes(),
                cfg.catalog_internal_target_bytes(),
                cfg.catalog_root_budget_bytes(),
            ),
        };
        TreePolicy {
            leaf: close(leaf_target),
            internal: close(internal_target),
            root_budget,
        }
    }
}

/// Bytes of tables, vtables, vector lengths and padding added to the estimates.
const OVERHEAD: u64 = 64;
/// The step bound assumes new bytes store at no more than this many times the
/// stored/estimate ratio of the last measurement.
const RATIO_SLACK: f64 = 1.5;
/// Steps grow the estimate by at least 5%.
const MIN_STEP_DIV: u64 = 20;

/// Decides when a growing page candidate is encoded and measured. Candidates are
/// sized by a cheap estimate; a candidate is measured when
/// - its estimate times the decoded/estimate ratio of the last measurement reaches
///   the decoded cap, or
/// - its estimate times the stored/estimate ratio of the last measurement reaches
///   the stored target, or
/// - its estimate grew by the stored gap to the target left at the page's last
///   measurement (at its start: the whole target), converted to estimate bytes at
///   [`RATIO_SLACK`] times the stored/estimate ratio, but by at least
///   1/[`MIN_STEP_DIV`] of the estimate then, so a stale ratio cannot carry the page
///   far past the target.
///
/// Steps scale with the measured ratio, so a page takes a few measurements however
/// well its entries compress. The ratios carry over from page to page of one level;
/// a new closer assumes 1.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Closer {
    policy: ClosePolicy,
    stored_ratio: f64,
    decoded_ratio: f64,
    /// Estimate and stored size at the current page's last measurement.
    last: (u64, u64),
}

impl Closer {
    pub(crate) fn new(policy: ClosePolicy) -> Self {
        Closer { policy, stored_ratio: 1.0, decoded_ratio: 1.0, last: (0, 0) }
    }

    fn restart(&mut self) {
        self.last = (0, 0);
    }

    fn due(&self, estimate: u64) -> bool {
        let (at, stored) = self.last;
        let gap = self.policy.stored_target.saturating_sub(stored);
        let step = ((gap as f64 / (RATIO_SLACK * self.stored_ratio)) as u64)
            .max(at / MIN_STEP_DIV);
        estimate as f64 * self.decoded_ratio >= self.policy.decoded_cap as f64
            || estimate as f64 * self.stored_ratio >= self.policy.stored_target as f64
            || estimate.saturating_sub(at) >= step
    }

    fn encode(&self, kind: ObjectKind, payload: &[u8]) -> V3Result<Vec<u8>> {
        encode_object(kind, payload, self.policy.zstd_level)
    }

    /// Measures a candidate of at most `decoded_cap` bytes; returns its stored object
    /// if the page closes.
    fn closes(
        &mut self,
        kind: ObjectKind,
        estimate: u64,
        payload: &[u8],
    ) -> V3Result<Option<Vec<u8>>> {
        let stored = self.encode(kind, payload)?;
        let e = estimate.max(1) as f64;
        self.stored_ratio = stored.len() as f64 / e;
        self.decoded_ratio = payload.len() as f64 / e;
        let closes = stored.len() as u64 >= self.policy.stored_target
            || payload.len() as u64 >= self.policy.decoded_cap;
        self.last = match closes {
            true => (0, 0),
            false => (estimate, stored.len() as u64),
        };
        Ok(closes.then_some(stored))
    }
}

/// A sequence of page entries in key order.
pub(crate) trait PageSource {
    fn kind(&self) -> ObjectKind;
    fn len(&self) -> usize;
    fn key(&self, i: usize) -> &[u8];
    /// Rough encoded size of entry `i`.
    fn estimate(&self, i: usize) -> u64;
    /// Entries under entries `range`.
    fn entries(&self, range: Range<usize>) -> V3Result<u64>;
    /// Stored pages and bytes under entries `range`; zero for leaf entries.
    fn below(&self, _range: Range<usize>) -> V3Result<(u64, u64)> {
        Ok((0, 0))
    }
    fn build(&self, range: Range<usize>) -> V3Result<Vec<u8>>;
}

impl PageSource for LeafEntries {
    fn kind(&self) -> ObjectKind {
        LeafEntries::kind(self)
    }

    fn len(&self) -> usize {
        LeafEntries::len(self)
    }

    fn key(&self, i: usize) -> &[u8] {
        LeafEntries::key(self, i).unwrap_or_default()
    }

    fn estimate(&self, i: usize) -> u64 {
        let payload = match self {
            LeafEntries::Node(v) => v.get(i).map_or(0, node_estimate),
            LeafEntries::ChunkRefs(v) => v.get(i).map_or(0, |(_, p)| payload_estimate(p)),
            LeafEntries::BTree(_) | LeafEntries::BTreeDelta(_) => 2,
            LeafEntries::Record(v) => v.get(i).map_or(0, |(_, v)| v.len() as u64) + 2,
        };
        PageSource::key(self, i).len() as u64 + payload
    }

    fn entries(&self, range: Range<usize>) -> V3Result<u64> {
        Ok(range.len() as u64)
    }

    fn build(&self, range: Range<usize>) -> V3Result<Vec<u8>> {
        build_leaf_range(self, range)
    }
}

fn payload_estimate(p: &ChunkPayload) -> u64 {
    match p {
        ChunkPayload::Inline(b) => b.len() as u64 + 4,
        ChunkPayload::Virtual(v) => v.location.url().len() as u64 + 40,
        _ => 28,
    }
}

fn node_estimate(r: &NodeRecord) -> u64 {
    let doc: u64 = r.doc.iter().map(|f| (f.name.len() + f.value.len()) as u64 + 6).sum();
    let meta = match &r.body {
        RecordBody::Group => 0,
        RecordBody::Array(m) => {
            let names: u64 = m
                .dimension_names
                .iter()
                .flatten()
                .map(|n| match n {
                    DimensionName::NotSpecified => 1,
                    DimensionName::Name(s) => s.len() as u64 + 2,
                })
                .sum();
            let refs: u64 = match &m.refs {
                RecordRefs::InTree => 0,
                RecordRefs::Dense(v) => v.iter().map(payload_estimate).sum(),
                RecordRefs::Sparse(v) => {
                    v.iter().map(|(c, p)| c.len() as u64 * 3 + payload_estimate(p)).sum()
                }
            };
            32 + m.shape.len() as u64 * 12 + names + refs
        }
    };
    17 + doc + meta
}

/// The children of one internal page level.
pub(crate) struct InternalSource<'a> {
    pub(crate) level: u8,
    pub(crate) children: &'a [ChildRef],
}

impl PageSource for InternalSource<'_> {
    fn kind(&self) -> ObjectKind {
        ObjectKind::Internal
    }

    fn len(&self) -> usize {
        self.children.len()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.children.get(i).map_or(&[], |c| c.first_key.as_slice())
    }

    fn estimate(&self, i: usize) -> u64 {
        self.key(i).len() as u64 + 24
    }

    fn entries(&self, range: Range<usize>) -> V3Result<u64> {
        self.children
            .get(range)
            .unwrap_or_default()
            .iter()
            .try_fold(0u64, |acc, c| acc.checked_add(c.entries))
            .ok_or_else(|| V3Error::Invalid("entry count overflow".into()))
    }

    fn below(&self, range: Range<usize>) -> V3Result<(u64, u64)> {
        self.children
            .get(range)
            .unwrap_or_default()
            .iter()
            .try_fold((0u64, 0u64), |(objects, bytes), c| {
                Some((
                    objects.checked_add(c.objects)?,
                    bytes.checked_add(c.stored_bytes)?,
                ))
            })
            .ok_or_else(|| V3Error::Invalid("stored size overflow".into()))
    }

    fn build(&self, range: Range<usize>) -> V3Result<Vec<u8>> {
        let children = self.children.get(range.clone()).ok_or_else(|| {
            V3Error::Invalid(format!("children {range:?} of {}", self.children.len()))
        })?;
        build_internal(self.level, children)
    }
}

/// A closed page, encoded.
#[derive(Debug)]
pub(crate) struct PackedPage {
    /// The source entries it holds.
    pub(crate) range: Range<usize>,
    pub(crate) first_key: Vec<u8>,
    pub(crate) entries: u64,
    pub(crate) decoded_len: u64,
    pub(crate) stored: Vec<u8>,
    /// Stored pages and bytes under it.
    pub(crate) below: (u64, u64),
}

fn packed<S: PageSource>(
    src: &S,
    range: Range<usize>,
    decoded_len: usize,
    stored: Vec<u8>,
) -> V3Result<PackedPage> {
    Ok(PackedPage {
        first_key: src.key(range.start).to_vec(),
        entries: src.entries(range.clone())?,
        below: src.below(range.clone())?,
        range,
        decoded_len: decoded_len as u64,
        stored,
    })
}

fn check_ascending<S: PageSource>(src: &S) -> V3Result<()> {
    match (1..src.len()).find(|&i| src.key(i - 1) >= src.key(i)) {
        Some(i) => Err(V3Error::Invalid(format!(
            "{:?} keys not strictly ascending at entry {i}",
            src.kind()
        ))),
        None => Ok(()),
    }
}

/// The longest prefix `start..cut` of `start..end` whose page fits the cap, with its
/// payload; `start..end` does not fit.
fn largest_fitting<S: PageSource>(
    src: &S,
    start: usize,
    end: usize,
    cap: u64,
) -> V3Result<(usize, Vec<u8>)> {
    let fits = |cut: usize| -> V3Result<Option<Vec<u8>>> {
        let payload = src.build(start..cut)?;
        Ok((payload.len() as u64 <= cap).then_some(payload))
    };
    let mut best = match fits(start + 1)? {
        Some(p) => (start + 1, p),
        None => {
            return Err(V3Error::Invalid(format!(
                "a {:?} entry exceeds the decoded cap of {cap} bytes",
                src.kind()
            )));
        }
    };
    // `best.0` fits and `hi` does not.
    let mut hi = end;
    while hi - best.0 > 1 {
        let mid = best.0 + (hi - best.0) / 2;
        match fits(mid)? {
            Some(p) => best = (mid, p),
            None => hi = mid,
        }
    }
    Ok(best)
}

/// Packs all of `src` into pages, in order, handing each to `emit`. An empty `src`
/// yields one empty page. A page holds at least `min_entries` entries unless it is
/// the last one or the decoded cap forbids it.
pub(crate) fn pack_pages<S: PageSource>(
    src: &S,
    closer: &mut Closer,
    min_entries: usize,
    mut emit: impl FnMut(PackedPage) -> V3Result<()>,
) -> V3Result<()> {
    let n = src.len();
    let kind = src.kind();
    let cap = closer.policy.decoded_cap;
    closer.restart();
    if n == 0 {
        let payload = src.build(0..0)?;
        let stored = closer.encode(kind, &payload)?;
        return emit(packed(src, 0..0, payload.len(), stored)?);
    }
    let (mut start, mut estimate) = (0, OVERHEAD);
    for i in 0..n {
        estimate += src.estimate(i);
        let end = i + 1;
        if end == n {
            break;
        }
        if end - start < min_entries || !closer.due(estimate) {
            continue;
        }
        let payload = src.build(start..end)?;
        if payload.len() as u64 > cap {
            let (cut, payload) = largest_fitting(src, start, end, cap)?;
            let stored = closer.encode(kind, &payload)?;
            emit(packed(src, start..cut, payload.len(), stored)?)?;
            closer.restart();
            start = cut;
            estimate = OVERHEAD + (cut..end).map(|j| src.estimate(j)).sum::<u64>();
            continue;
        }
        if let Some(stored) = closer.closes(kind, estimate, &payload)? {
            emit(packed(src, start..end, payload.len(), stored)?)?;
            start = end;
            estimate = OVERHEAD;
        }
    }
    // The rest closes at the end of the input, split only by the cap.
    while start < n {
        let payload = src.build(start..n)?;
        let (cut, payload) = match payload.len() as u64 <= cap {
            true => (n, payload),
            false => largest_fitting(src, start, n, cap)?,
        };
        let stored = closer.encode(kind, &payload)?;
        emit(packed(src, start..cut, payload.len(), stored)?)?;
        start = cut;
    }
    Ok(())
}

/// Leaves in flight between the packer and the uploads.
const PACKED_QUEUE: usize = 4;
const UPLOAD_CONCURRENCY: usize = 16;

#[derive(Default)]
pub(crate) struct Totals {
    pub(crate) objects: u64,
    pub(crate) stored_bytes: u64,
}

async fn upload(
    am: &AssetManager,
    dir: PageDir,
    page: PackedPage,
) -> RepositoryResult<(ChildRef, u64)> {
    let (objects_below, bytes_below) = page.below;
    let stored = am.write_ic3_encoded_page(dir, page.stored).await?;
    let overflow = || invalid("stored size overflow");
    Ok((
        ChildRef {
            first_key: page.first_key,
            id: stored.id,
            entries: page.entries,
            stored_bytes: bytes_below
                .checked_add(stored.stored_len)
                .ok_or_else(overflow)?,
            objects: objects_below.checked_add(1).ok_or_else(overflow)?,
        },
        stored.stored_len,
    ))
}

/// Uploads `pages` in parallel; the children come back in input order.
pub(crate) async fn upload_all(
    am: &AssetManager,
    dir: PageDir,
    pages: impl stream::Stream<Item = PackedPage>,
    totals: &mut Totals,
) -> RepositoryResult<Vec<ChildRef>> {
    let uploaded: Vec<(ChildRef, u64)> = pages
        .map(|p| upload(am, dir, p))
        .buffered(UPLOAD_CONCURRENCY)
        .try_collect()
        .await?;
    totals.objects += uploaded.len() as u64;
    totals.stored_bytes += uploaded.iter().map(|(_, len)| len).sum::<u64>();
    Ok(uploaded.into_iter().map(|(c, _)| c).collect())
}

/// What the leaf uploads saw.
enum Leaves {
    /// The input ended while the leaves' decoded sizes summed to at most twice the
    /// root budget: none was uploaded.
    Held(Vec<PackedPage>),
    Uploaded(Vec<ChildRef>),
}

/// Packs sorted, distinct entries into a whole new tree (bulk build). Uploads pages
/// through `am`. A tree whose entries fit the root budget as one leaf is embedded
/// (height 0), however many leaves the stored-size policy would close.
pub async fn build_tree(
    am: &AssetManager,
    tree: TreeSel,
    entries: LeafEntries,
    policy: &TreePolicy,
) -> RepositoryResult<TreeRootData> {
    if entries.kind() != tree.leaf_kind() {
        return Err(invalid(format!(
            "{:?} entries for the {tree:?} tree",
            entries.kind()
        )));
    }
    let dir = tree.dir();
    let entry_count = entries.len() as u64;
    let leaf_policy = policy.leaf;
    let root_budget = policy.root_budget;
    let (tx, mut rx) = mpsc::channel::<PackedPage>(PACKED_QUEUE);
    let packer = am.run_blocking_with_permit(move |permit| {
        check_ascending(&entries).or_repo()?;
        let mut closer = Closer::new(leaf_policy);
        let stopped = || V3Error::Invalid("leaf uploads stopped".into());
        pack_pages(&entries, &mut closer, 1, |page| match tx.try_send(page) {
            Ok(()) => Ok(()),
            // Waits for the uploads without holding the decode permit.
            Err(TrySendError::Full(page)) => permit
                .released(|| tx.blocking_send(page))
                .map_err(|e| V3Error::Invalid(format!("decode permit: {e}")))?
                .map_err(|_| stopped()),
            Err(TrySendError::Closed(_)) => Err(stopped()),
        })
        .or_repo()?;
        Ok(entries)
    });
    let mut totals = Totals::default();
    let consumer =
        async {
            let mut held = Vec::new();
            let mut held_decoded = 0u64;
            // Leaves repeat per-page overhead and restart front coding, so their sum
            // overstates the whole leaf: hold up to twice the budget, then decide exactly.
            while held_decoded <= root_budget.saturating_mul(2) {
                let Some(page) = rx.recv().await else {
                    return Ok(Leaves::Held(held));
                };
                held_decoded = held_decoded.saturating_add(page.decoded_len);
                held.push(page);
            }
            let rest = stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|page| (page, rx))
            });
            let pages = stream::iter(held).chain(rest);
            upload_all(am, dir, pages, &mut totals).await.map(Leaves::Uploaded)
        };
    let (entries, leaves) = tokio::try_join!(packer, consumer)?;
    let embedded = |entries| TreeRootData {
        height: 0,
        root: LeafOrInternal::Leaf(entries),
        entry_count,
        object_count: 0,
        stored_bytes: 0,
    };
    let leaves = match leaves {
        Leaves::Held(held) if held.len() == 1 && held[0].decoded_len <= root_budget => {
            return Ok(embedded(entries));
        }
        Leaves::Held(held) => {
            let cap = root_budget.min(leaf_policy.decoded_cap);
            let (entries, whole) = am
                .run_blocking(move || {
                    let len =
                        build_leaf_range(&entries, 0..entries.len()).or_repo()?.len();
                    Ok((entries, len as u64))
                })
                .await?;
            if whole <= cap {
                return Ok(embedded(entries));
            }
            upload_all(am, dir, stream::iter(held), &mut totals).await?
        }
        Leaves::Uploaded(leaves) => {
            drop(entries);
            leaves
        }
    };
    let (height, children) =
        build_upper_levels(am, dir, leaves, 1, policy, &mut totals).await?;
    Ok(TreeRootData {
        height,
        root: LeafOrInternal::Internal { level: height, children },
        entry_count,
        object_count: totals.objects,
        stored_bytes: totals.stored_bytes,
    })
}

/// What one level of internal packing produced.
enum Level {
    /// The children fit the root budget as they are.
    Fits(Vec<ChildRef>),
    Packed(Vec<ChildRef>, Vec<PackedPage>, Closer),
}

/// Adds internal levels above the uploaded `children`, the child list of a root at
/// `level`, until the top level fits the root budget; returns the height and the top
/// level's children.
pub(crate) async fn build_upper_levels(
    am: &AssetManager,
    dir: PageDir,
    mut children: Vec<ChildRef>,
    mut level: u8,
    policy: &TreePolicy,
    totals: &mut Totals,
) -> RepositoryResult<(u8, Vec<ChildRef>)> {
    let root_budget = policy.root_budget;
    let mut closer = Closer::new(policy.internal);
    loop {
        let packed = am
            .run_blocking(move || {
                let fits = children.len() <= 1
                    || build_internal(level, &children).or_repo()?.len() as u64
                        <= root_budget;
                if fits {
                    return Ok(Level::Fits(children));
                }
                let mut pages = Vec::new();
                let src = InternalSource { level, children: &children };
                // At least two children per page, so every level is smaller.
                pack_pages(&src, &mut closer, 2, |p| {
                    pages.push(p);
                    Ok(())
                })
                .or_repo()?;
                Ok(Level::Packed(children, pages, closer))
            })
            .await?;
        let (below, pages) = match packed {
            Level::Fits(top) => return Ok((level, top)),
            Level::Packed(below, pages, c) => {
                closer = c;
                (below, pages)
            }
        };
        let next = upload_all(am, dir, stream::iter(pages), totals).await?;
        if next.len() >= below.len() {
            return Err(invalid(format!(
                "internal level {level} of {} pages does not shrink {} children",
                next.len(),
                below.len()
            )));
        }
        children = next;
        level = level.checked_add(1).ok_or_else(|| invalid("tree height exceeds 255"))?;
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, sync::Arc};

    use bytes::Bytes;
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::{
        format::{
            NodeId,
            manifest::{VirtualChunkLocation, VirtualChunkRef},
            v3::{keys::chunk_refs_key, page::Page},
        },
        ic3::{
            snapshot::TreeSel,
            test_utils::{metered_manager, tiny_policy, walk_tree},
        },
    };

    /// Index-like keys: a value shared by runs of keys, then a path.
    pub(crate) fn index_keys(n: u64) -> Vec<Vec<u8>> {
        (0..n)
            .map(|i| {
                let mut key = (i / 3).to_be_bytes().to_vec();
                key.extend_from_slice(format!("/group/array{i:07}").as_bytes());
                key
            })
            .collect()
    }

    /// [`walk_tree`], also checking that no page exceeds the cap; returns the keys in
    /// order and the stored pages.
    async fn walk(
        am: &AssetManager,
        tree: TreeSel,
        root: &TreeRootData,
        policy: &TreePolicy,
    ) -> Result<(Vec<Vec<u8>>, Vec<Arc<Page>>), Box<dyn std::error::Error>> {
        let w = walk_tree(am, tree, root).await?;
        assert!(
            w.pages.iter().all(|p| p.decoded_len() as u64 <= policy.leaf.decoded_cap)
        );
        Ok((w.keys, w.pages))
    }

    #[icechunk_macros::test]
    fn index_trees_have_their_own_root_budget() {
        let cfg = Ic3Config {
            root_budget_bytes: Some(1 << 20),
            index_root_budget_bytes: Some(4096),
            ..Ic3Config::default()
        };
        assert_eq!(TreePolicy::for_tree(&cfg, TreeSel::Index(0)).root_budget, 4096);
        assert_eq!(TreePolicy::for_tree(&cfg, TreeSel::Nodes).root_budget, 1 << 20);
        assert_eq!(TreePolicy::for_tree(&cfg, TreeSel::ChunkRefs).root_budget, 1 << 20);
        let default = Ic3Config::default();
        assert_eq!(
            TreePolicy::for_tree(&default, TreeSel::Index(0)).root_budget,
            16 << 10
        );
        for (tree, leaf) in
            [(TreeSel::CatalogSnapshots, 256 << 10), (TreeSel::CatalogOps, 64 << 10)]
        {
            let p = TreePolicy::for_tree(&default, tree);
            assert_eq!(
                (p.leaf.stored_target, p.internal.stored_target, p.root_budget),
                (leaf, 64 << 10, 4 << 10)
            );
        }
        assert_eq!(
            TreePolicy::for_tree(&default, TreeSel::Nodes).internal.stored_target,
            400_000
        );
    }

    #[tokio_test]
    async fn record_trees_pack_under_their_directory()
    -> Result<(), Box<dyn std::error::Error>> {
        use futures::TryStreamExt as _;

        use crate::storage::{Settings, Storage as _, StorageContext};

        let (storage, am) = metered_manager().await;
        let records: Vec<(Vec<u8>, Vec<u8>)> = (0..1000u32)
            .map(|i| (i.to_be_bytes().to_vec(), format!("value {i}").into_bytes()))
            .collect();
        let policy = tiny_policy(512, 512, 512);
        let tree = TreeSel::CatalogSnapshots;
        let root =
            build_tree(&am, tree, LeafEntries::Record(records.clone()), &policy).await?;
        assert!(root.height >= 2, "height {}", root.height);
        let walked = walk_tree(&am, tree, &root).await?;
        let keys: Vec<Vec<u8>> = records.into_iter().map(|(k, _)| k).collect();
        assert_eq!(walked.keys, keys);

        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let stored: Vec<String> = storage
            .list_objects(&ctx, "")
            .await?
            .map_ok(|info| info.id)
            .try_collect()
            .await?;
        assert_eq!(stored.len() as u64, root.object_count);
        assert!(stored.iter().all(|k| k.starts_with("catalog/snapshots/")), "{stored:?}");
        Ok(())
    }

    #[tokio_test]
    async fn index_trees_grow_levels() -> Result<(), Box<dyn std::error::Error>> {
        let policy = tiny_policy(2 << 10, 2 << 10, 4 << 10);
        let tree = TreeSel::Index(0);
        for (n, min_height, max_height) in
            [(0, 0, 0), (1, 0, 0), (1_000, 1, 1), (200_000, 2, u8::MAX)]
        {
            let (storage, am) = metered_manager().await;
            let keys = index_keys(n);
            let root =
                build_tree(&am, tree, LeafEntries::BTree(keys.clone()), &policy).await?;
            assert!(
                (min_height..=max_height).contains(&root.height),
                "{n} keys: height {}",
                root.height
            );
            assert_eq!(root.entry_count, n);
            let report = storage.snapshot();
            let puts = report.per_op.get("put_object").copied().unwrap_or_default();
            assert_eq!(root.object_count, puts.requests, "{n} keys");
            assert_eq!(root.stored_bytes, puts.bytes_written, "{n} keys");

            let (walked, pages) = walk(&am, tree, &root, &policy).await?;
            assert_eq!(walked, keys, "{n} keys");
            assert_eq!(pages.len() as u64, root.object_count);
        }
        Ok(())
    }

    #[tokio_test]
    async fn trees_within_the_root_budget_are_embedded()
    -> Result<(), Box<dyn std::error::Error>> {
        let keys = index_keys(2_000);
        let entries = LeafEntries::BTree(keys.clone());
        let whole = build_leaf_range(&entries, 0..keys.len())?.len() as u64;
        // The stored-size policy alone would close many leaves.
        let leaf_target = 256;
        assert!(whole > 8 * leaf_target, "{whole}");
        for (budget, embedded) in
            [(whole, true), (whole + 1000, true), (whole - 1, false)]
        {
            let (storage, am) = metered_manager().await;
            let policy = tiny_policy(leaf_target, 2 << 10, budget);
            let root =
                build_tree(&am, TreeSel::Index(0), entries.clone(), &policy).await?;
            let puts =
                storage.snapshot().per_op.get("put_object").copied().unwrap_or_default();
            assert_eq!(root.entry_count, 2_000);
            if embedded {
                assert_eq!(root.height, 0, "budget {budget}");
                assert_eq!(
                    (root.object_count, root.stored_bytes, puts.requests),
                    (0, 0, 0)
                );
                assert_eq!(root.root, LeafOrInternal::Leaf(entries.clone()));
            } else {
                assert!(root.height >= 1, "budget {budget}");
                assert!(root.object_count > 8);
                assert_eq!(root.object_count, puts.requests);
                let (walked, _) = walk(&am, TreeSel::Index(0), &root, &policy).await?;
                assert_eq!(walked, keys);
            }
        }
        Ok(())
    }

    #[tokio_test]
    async fn leaves_close_on_stored_size() -> Result<(), Box<dyn std::error::Error>> {
        const TARGET: u64 = 8 << 10;
        let keys = index_keys(50_000);
        let entries = LeafEntries::BTree(keys.clone());
        let mut closer = Closer::new(ClosePolicy {
            stored_target: TARGET,
            decoded_cap: 1 << 30,
            zstd_level: 3,
        });
        let mut pages = Vec::new();
        pack_pages(&entries, &mut closer, 1, |p| {
            pages.push(p);
            Ok(())
        })?;
        assert!(pages.len() > 5, "{} pages", pages.len());
        let (last, closed) = pages.split_last().ok_or("no pages")?;
        for p in closed {
            // Closed once the stored size reached the target, with a small overshoot.
            let stored = p.stored.len() as u64;
            assert!((TARGET..TARGET + TARGET / 10).contains(&stored), "{stored}");
        }
        assert!((last.stored.len() as u64) < TARGET + TARGET / 10);
        assert_eq!(pages.iter().map(|p| p.entries).sum::<u64>(), 50_000);

        // Boundaries depend only on the input.
        let mut again = Vec::new();
        let mut closer = Closer::new(closer.policy);
        pack_pages(&entries, &mut closer, 1, |p| {
            again.push((p.first_key, p.entries));
            Ok(())
        })?;
        let first: Vec<_> =
            pages.iter().map(|p| (p.first_key.clone(), p.entries)).collect();
        assert_eq!(first, again);

        // The decoded cap closes pages whose stored size stays under the target.
        const CAP: u64 = 4 << 10;
        let mut closer = Closer::new(ClosePolicy {
            stored_target: 1 << 30,
            decoded_cap: CAP,
            zstd_level: 3,
        });
        let mut pages = Vec::new();
        pack_pages(&entries, &mut closer, 1, |p| {
            pages.push(p);
            Ok(())
        })?;
        assert!(pages.len() > 5);
        assert!(pages.iter().all(|p| p.decoded_len <= CAP));
        assert!(pages.iter().rev().skip(1).all(|p| p.decoded_len > CAP / 2));
        assert_eq!(pages.iter().map(|p| p.entries).sum::<u64>(), 50_000);
        Ok(())
    }

    /// Counts the candidates built.
    struct CountBuilds<'a, S> {
        src: &'a S,
        builds: Cell<usize>,
    }

    impl<S: PageSource> PageSource for CountBuilds<'_, S> {
        fn kind(&self) -> ObjectKind {
            self.src.kind()
        }
        fn len(&self) -> usize {
            self.src.len()
        }
        fn key(&self, i: usize) -> &[u8] {
            self.src.key(i)
        }
        fn estimate(&self, i: usize) -> u64 {
            self.src.estimate(i)
        }
        fn entries(&self, range: Range<usize>) -> V3Result<u64> {
            self.src.entries(range)
        }
        fn below(&self, range: Range<usize>) -> V3Result<(u64, u64)> {
            self.src.below(range)
        }
        fn build(&self, range: Range<usize>) -> V3Result<Vec<u8>> {
            self.builds.set(self.builds.get() + 1);
            self.src.build(range)
        }
    }

    /// Packs `entries` against a stored `target`; checks that every page but the last
    /// closed at the target with a small overshoot and returns the builds per page.
    fn builds_per_page(
        entries: &LeafEntries,
        target: u64,
    ) -> Result<f64, Box<dyn std::error::Error>> {
        let src = CountBuilds { src: entries, builds: Cell::new(0) };
        let mut closer = Closer::new(ClosePolicy {
            stored_target: target,
            decoded_cap: 1 << 30,
            zstd_level: 3,
        });
        let mut pages = Vec::new();
        pack_pages(&src, &mut closer, 1, |p| {
            pages.push(p);
            Ok(())
        })?;
        assert!(pages.len() > 5, "{} pages", pages.len());
        for p in &pages[..pages.len() - 1] {
            let stored = p.stored.len() as u64;
            assert!((target..target + target / 10).contains(&stored), "{stored}");
        }
        assert_eq!(pages.iter().map(|p| p.entries).sum::<u64>(), entries.len() as u64);
        Ok(src.builds.get() as f64 / pages.len() as f64)
    }

    fn splitmix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    #[test]
    fn pages_take_few_builds_however_they_compress()
    -> Result<(), Box<dyn std::error::Error>> {
        let id = NodeId::new([7; 16]);
        // Virtual refs into one file per 96 refs: stored at a few percent of the estimate.
        let virtual_refs = (0..120_000u32)
            .map(|i| {
                let file = i / 96;
                let url = format!("s3://bucket/era5/t2m/{file:06}/t2m_{file:06}.nc");
                let payload = ChunkPayload::Virtual(VirtualChunkRef {
                    location: VirtualChunkLocation::from_url(&url)?,
                    offset: u64::from(i % 96) * 600_000,
                    length: 400_000 + splitmix(i.into()) % 200_000,
                    checksum: None,
                });
                Ok((chunk_refs_key(&id, &[i / 4, i % 4], None)?, payload))
            })
            .collect::<Result<_, Box<dyn std::error::Error>>>()?;
        let compressible =
            builds_per_page(&LeafEntries::ChunkRefs(virtual_refs), 32 << 10)?;
        // Random inline chunks: stored at about their estimate.
        let inline = (0..4_000u32)
            .map(|i| {
                let bytes: Vec<u8> = (0..8)
                    .flat_map(|j| splitmix(u64::from(i) * 8 + j).to_le_bytes())
                    .collect();
                Ok((
                    chunk_refs_key(&id, &[i], None)?,
                    ChunkPayload::Inline(Bytes::from(bytes)),
                ))
            })
            .collect::<Result<_, Box<dyn std::error::Error>>>()?;
        let incompressible = builds_per_page(&LeafEntries::ChunkRefs(inline), 32 << 10)?;
        assert!(compressible <= 6.0, "{compressible} builds per page");
        assert!(incompressible <= 6.0, "{incompressible} builds per page");
        Ok(())
    }

    #[tokio_test]
    async fn build_rejects_bad_input() -> Result<(), Box<dyn std::error::Error>> {
        let (_, am) = metered_manager().await;
        let policy = tiny_policy(1024, 1024, 1024);
        let unsorted = LeafEntries::BTree(vec![b"b".to_vec(), b"a".to_vec()]);
        assert!(build_tree(&am, TreeSel::Index(0), unsorted, &policy).await.is_err());
        let dup = LeafEntries::BTree(vec![b"a".to_vec(), b"a".to_vec()]);
        assert!(build_tree(&am, TreeSel::Index(0), dup, &policy).await.is_err());
        let wrong_kind = LeafEntries::BTree(vec![b"a".to_vec()]);
        assert!(build_tree(&am, TreeSel::Nodes, wrong_kind, &policy).await.is_err());
        // An entry larger than the cap.
        let mut policy = policy;
        policy.leaf.decoded_cap = 64;
        let huge = LeafEntries::BTree(vec![vec![7; 1000]]);
        assert!(build_tree(&am, TreeSel::Index(0), huge, &policy).await.is_err());
        Ok(())
    }
}
