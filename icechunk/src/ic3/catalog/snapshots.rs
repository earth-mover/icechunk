//! Snapshot lookups, ancestry and merge base over the repo info and the snapshot tree.

use std::{
    collections::{BTreeMap, BinaryHeap, HashMap, HashSet, hash_map::Entry},
    sync::Arc,
};

use async_stream::try_stream;
use futures::{Stream, StreamExt as _};

use super::RepoInfoV3;
use crate::{
    asset_manager::AssetManager,
    compat::MaybeSend,
    format::{
        IcechunkFormatErrorKind, SnapshotId,
        repo_info::MergeBase,
        snapshot::SnapshotInfo,
        v3::{
            V3Result,
            repo_info::{RepoInfoData, SnapshotEntry, snapshot_id_of, snapshot_key},
            squash_links::SeriesLinks,
        },
    },
    ic3::{
        V3ResultExt as _, malformed,
        snapshot::TreeSel,
        tree::{LeafAt, LeafRef, TreeReader},
    },
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
};

fn not_found(id: &SnapshotId) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::FormatError(
        IcechunkFormatErrorKind::SnapshotIdNotFound { snapshot_id: id.clone() },
    ))
}

/// A fetched snapshot tree leaf with its keys checked.
#[derive(Debug)]
struct KeptLeaf<'a> {
    /// Ascending, not empty.
    ids: Vec<SnapshotId>,
    leaf: LeafRef<'a>,
}

impl<'a> KeptLeaf<'a> {
    /// `None` for a leaf without entries.
    fn new(leaf: LeafRef<'a>) -> RepositoryResult<Option<Self>> {
        let ids = leaf
            .keys_in(0..leaf.len())?
            .iter()
            .map(|key| snapshot_id_of(key))
            .collect::<V3Result<Vec<_>>>()
            .or_repo()?;
        if !ids.windows(2).all(|w| w[0] < w[1]) {
            return Err(malformed("snapshot tree leaf keys don't ascend"));
        }
        Ok((!ids.is_empty()).then_some(KeptLeaf { ids, leaf }))
    }

    fn holds(&self, id: &SnapshotId) -> bool {
        self.ids.first().is_some_and(|first| first <= id)
            && self.ids.last().is_some_and(|last| id <= last)
    }

    fn find(&self, id: &SnapshotId) -> RepositoryResult<Option<SnapshotEntry>> {
        match self.ids.binary_search(id) {
            Ok(i) => {
                SnapshotEntry::decode(&self.leaf.record_value(i)?).or_repo().map(Some)
            }
            Err(_) => Ok(None),
        }
    }
}

/// The snapshot entries of one repo info version: those in the repo info, then the
/// tree. Keeps the leaves it fetched and reads further ahead on each miss.
#[derive(Debug)]
pub(crate) struct SnapshotTable<'a> {
    info: &'a RepoInfoData,
    reader: TreeReader<'a>,
    /// By first id.
    kept: BTreeMap<SnapshotId, KeptLeaf<'a>>,
    window: usize,
}

impl<'a> SnapshotTable<'a> {
    pub(crate) fn new(am: Arc<AssetManager>, info: &'a RepoInfoData) -> Self {
        let reader = TreeReader::for_repo_info(am, &info.snapshot_tree, &info.ops_tree);
        SnapshotTable { info, reader, kept: BTreeMap::new(), window: 1 }
    }

    /// `None` if the repo info has no such snapshot.
    pub(crate) async fn get(
        &mut self,
        id: &SnapshotId,
    ) -> RepositoryResult<Option<SnapshotEntry>> {
        if let Some(entry) = self.info.snapshots.get(id) {
            return Ok(Some(entry.clone()));
        }
        if let Some((_, kept)) = self.kept.range(..=id).next_back()
            && kept.holds(id)
        {
            return kept.find(id);
        }
        let key = snapshot_key(id);
        let leaves = self
            .reader
            .leaves_back(TreeSel::CatalogSnapshots, LeafAt::Holding(&key), self.window)
            .await?;
        self.window =
            (self.window * 2).min(self.reader.am.ic3_config().scan_read_ahead());
        let mut found = None;
        for (i, leaf) in leaves.into_iter().enumerate() {
            let Some(kept) = KeptLeaf::new(leaf)? else { continue };
            if i == 0 {
                found = kept.find(id)?;
            }
            self.kept.insert(kept.ids[0].clone(), kept);
        }
        Ok(found)
    }

    /// [`Self::get`], or `SnapshotIdNotFound`.
    pub(crate) async fn expect(
        &mut self,
        id: &SnapshotId,
    ) -> RepositoryResult<SnapshotEntry> {
        self.get(id).await?.ok_or_else(|| not_found(id))
    }
}

/// Every snapshot entry of `info`: the repo info's, then the snapshot tree's in key
/// order.
pub(crate) fn all_entries<'a>(
    am: Arc<AssetManager>,
    info: &'a RepoInfoData,
) -> impl Stream<Item = RepositoryResult<(SnapshotId, SnapshotEntry)>> + MaybeSend + 'a {
    try_stream! {
        for (id, entry) in &info.snapshots {
            yield (id.clone(), entry.clone());
        }
        let reader = TreeReader::for_repo_info(am, &info.snapshot_tree, &info.ops_tree);
        let leaves = reader.scan(TreeSel::CatalogSnapshots, Vec::new(), None);
        let mut leaves = std::pin::pin!(leaves);
        while let Some(next) = leaves.next().await {
            let (leaf, range) = next?;
            let keys = leaf.keys_in(range.clone())?;
            for (key, i) in keys.iter().zip(range) {
                let id = snapshot_id_of(key).or_repo()?;
                let entry = SnapshotEntry::decode(&leaf.record_value(i)?).or_repo()?;
                yield (id, entry);
            }
        }
    }
}

pub(crate) fn snapshot_info(id: SnapshotId, entry: SnapshotEntry) -> SnapshotInfo {
    SnapshotInfo {
        id,
        parent_id: entry.parent_id,
        flushed_at: entry.flushed_at,
        message: entry.message,
        metadata: entry.metadata,
        pruned_ancestor_tx_logs: Vec::new(),
        merge_source: entry.merge_source,
    }
}

fn check_edge(
    from: &SnapshotId,
    from_generation: u64,
    to: &SnapshotId,
    to_generation: u64,
) -> RepositoryResult<()> {
    if to_generation < from_generation {
        Ok(())
    } else {
        Err(malformed(format!(
            "snapshot generations don't decrease from {from} ({from_generation}) to \
             {to} ({to_generation})"
        )))
    }
}

/// The parent of snapshot `id`, which must be in the table, at a lower generation.
async fn parent_of(
    table: &mut SnapshotTable<'_>,
    id: &SnapshotId,
    entry: &SnapshotEntry,
) -> RepositoryResult<Option<(SnapshotId, SnapshotEntry)>> {
    let Some(parent) = &entry.parent_id else { return Ok(None) };
    let parent_entry = table.get(parent).await?.ok_or_else(|| {
        malformed(format!("the parent {parent} of snapshot {id} is not in the repo info"))
    })?;
    check_edge(id, entry.generation, parent, parent_entry.generation)?;
    Ok(Some((parent.clone(), parent_entry)))
}

/// `start` and its ancestors over parent links, newest first.
pub(crate) fn ancestry(
    am: Arc<AssetManager>,
    info: Arc<RepoInfoV3>,
    start: SnapshotId,
) -> impl Stream<Item = RepositoryResult<SnapshotInfo>> + MaybeSend + use<> {
    try_stream! {
        let mut table = SnapshotTable::new(am, &info.data);
        let mut entry = table.expect(&start).await?;
        let mut id = start;
        loop {
            yield snapshot_info(id.clone(), entry.clone());
            match parent_of(&mut table, &id, &entry).await? {
                Some((parent, parent_entry)) => (id, entry) = (parent, parent_entry),
                None => break,
            }
        }
    }
}

const TARGET_SIDE: u8 = 1;
const SOURCE_SIDE: u8 = 2;
const BOTH_SIDES: u8 = TARGET_SIDE | SOURCE_SIDE;
const STALE: u8 = 4;

/// A snapshot a merge base walk reached.
struct Reached {
    marks: u8,
    generation: u64,
    edges: Vec<SnapshotId>,
}

/// As `RepoInfo::merge_base`: the merge bases over parents, merge sources and merged ancestors.
pub(crate) async fn merge_base(
    table: &mut SnapshotTable<'_>,
    target: &SnapshotId,
    source: &SnapshotId,
) -> RepositoryResult<MergeBase> {
    let mut reached: HashMap<SnapshotId, Reached> = HashMap::new();
    let mut heap: BinaryHeap<(u64, SnapshotId)> = BinaryHeap::new();
    // The snapshots in the heap that aren't stale. Every snapshot enters the heap once:
    // marks only go to lower generations, which aren't popped yet.
    let mut live = 0usize;
    for (id, mark) in [(target, TARGET_SIDE), (source, SOURCE_SIDE)] {
        if let Some(r) = reached.get_mut(id) {
            r.marks |= mark;
            continue;
        }
        let entry = table.expect(id).await?;
        heap.push((entry.generation, id.clone()));
        reached.insert(
            id.clone(),
            Reached {
                marks: mark,
                generation: entry.generation,
                edges: entry.links().cloned().collect(),
            },
        );
        live += 1;
    }

    let mut results = Vec::new();
    while live > 0 {
        let Some((_, id)) = heap.pop() else { break };
        let Some(r) = reached.get_mut(&id) else {
            return Err(malformed(format!("snapshot {id} popped but never reached")));
        };
        if r.marks & STALE == 0 {
            live -= 1;
        }
        if id == *source && r.marks & TARGET_SIDE != 0 {
            return Ok(MergeBase::AlreadyMerged);
        }
        if r.marks & (BOTH_SIDES | STALE) == BOTH_SIDES {
            results.push(id.clone());
            r.marks |= STALE;
        }
        let (marks, generation, edges) = (r.marks, r.generation, r.edges.clone());
        // Only stale snapshots are left: their ancestors can't change the result.
        if live == 0 && marks & STALE != 0 {
            break;
        }
        for to in edges {
            match reached.entry(to) {
                Entry::Occupied(mut e) => {
                    check_edge(&id, generation, e.key(), e.get().generation)?;
                    let r = e.get_mut();
                    if r.marks & STALE == 0 && marks & STALE != 0 {
                        live -= 1;
                    }
                    r.marks |= marks;
                }
                Entry::Vacant(e) => {
                    let entry = table.get(e.key()).await?.ok_or_else(|| {
                        malformed(format!(
                            "snapshot {} reached from {id} is not in the repo info",
                            e.key()
                        ))
                    })?;
                    check_edge(&id, generation, e.key(), entry.generation)?;
                    heap.push((entry.generation, e.key().clone()));
                    if marks & STALE == 0 {
                        live += 1;
                    }
                    e.insert(Reached {
                        marks,
                        generation: entry.generation,
                        edges: entry.links().cloned().collect(),
                    });
                }
            }
        }
    }

    results.sort();
    match results.len() {
        0 => Err(malformed(format!(
            "snapshots {target} and {source} have no common ancestor"
        ))),
        1 => Ok(MergeBase::Unique(results.remove(0))),
        _ => Ok(MergeBase::Ambiguous(results)),
    }
}

/// Whether `start` or one of its ancestors, over parents, merge sources and merged
/// ancestors, is marked `history_may_be_missing`.
pub(crate) async fn reaches_missing_history(
    table: &mut SnapshotTable<'_>,
    start: &SnapshotId,
) -> RepositoryResult<bool> {
    let mut seen: HashSet<SnapshotId> = HashSet::from([start.clone()]);
    let mut pending = vec![(start.clone(), table.expect(start).await?)];
    while let Some((id, entry)) = pending.pop() {
        if entry.history_may_be_missing {
            return Ok(true);
        }
        for to in entry.links() {
            if seen.contains(to) {
                continue;
            }
            let linked = table.get(to).await?.ok_or_else(|| {
                malformed(format!(
                    "snapshot {to} reached from {id} is not in the repo info"
                ))
            })?;
            check_edge(&id, entry.generation, to, linked.generation)?;
            seen.insert(to.clone());
            pending.push((to.clone(), linked));
        }
    }
    Ok(false)
}

/// Whether `target` and `source` each have, among themselves and their ancestors over
/// every link, a snapshot marked `history_may_be_missing`. A merge whose base is the
/// initial snapshot is refused then: the two sides may share history that Icechunk 2
/// expiration removed.
pub(crate) async fn history_missing_on_both_sides(
    table: &mut SnapshotTable<'_>,
    target: &SnapshotId,
    source: &SnapshotId,
) -> RepositoryResult<bool> {
    Ok(reaches_missing_history(table, target).await?
        && reaches_missing_history(table, source).await?)
}

/// Whether `ancestor` is `of` or one of its ancestors over parent links.
pub(crate) async fn is_ancestor(
    table: &mut SnapshotTable<'_>,
    ancestor: &SnapshotId,
    of: &SnapshotId,
) -> RepositoryResult<bool> {
    let Some(ancestor_generation) = table.get(ancestor).await?.map(|e| e.generation)
    else {
        return Ok(false);
    };
    let mut id = of.clone();
    let mut entry = table.expect(of).await?;
    loop {
        if id == *ancestor {
            return Ok(true);
        }
        if entry.generation <= ancestor_generation {
            return Ok(false);
        }
        match parent_of(table, &id, &entry).await? {
            Some((parent, parent_entry)) => (id, entry) = (parent, parent_entry),
            None => return Ok(false),
        }
    }
}

/// The merge links of each commit from `tip` down to the child of `onto`, newest first.
// ic[impl squash.onto.ancestor]
// ic[impl squash.errors.onto-invalid]
// ic[impl squash.errors.onto-not-found]
// ic[impl squash.concurrent.onto-lost]
pub(crate) async fn squash_series(
    table: &mut SnapshotTable<'_>,
    branch: &str,
    tip: &SnapshotId,
    onto: &SnapshotId,
) -> RepositoryResult<Vec<SeriesLinks>> {
    let invalid = || {
        RepositoryError::capture(RepositoryErrorKind::InvalidSquashOnto {
            branch: branch.to_string(),
            onto: onto.clone(),
        })
    };
    if tip == onto {
        return Err(invalid());
    }
    let onto_generation = table.expect(onto).await?.generation;
    let mut series = Vec::new();
    let mut id = tip.clone();
    let mut entry = table.expect(tip).await?;
    loop {
        // a commit not above the generation of `onto` cannot descend from it
        if entry.generation <= onto_generation {
            return Err(invalid());
        }
        series.push(series_links(&entry));
        match parent_of(table, &id, &entry).await? {
            Some((parent, _)) if parent == *onto => return Ok(series),
            Some((parent, parent_entry)) => (id, entry) = (parent, parent_entry),
            None => return Err(invalid()),
        }
    }
}

/// The links of `entry` that a snapshot standing in for it takes over.
pub(crate) fn series_links(entry: &SnapshotEntry) -> SeriesLinks {
    SeriesLinks {
        merge_source: entry.merge_source.clone(),
        merged_ancestors: entry.merged_ancestors.clone(),
        history_may_be_missing: entry.history_may_be_missing,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        ops::Range,
        pin::{Pin, pin},
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use chrono::{DateTime, TimeZone as _, Utc};
    use futures::{Stream, TryStreamExt as _};
    use icechunk_macros::tokio_test;
    use rand::{
        RngExt as _, SeedableRng as _,
        rngs::{SmallRng, StdRng},
    };

    use super::*;
    use crate::{
        Storage, StorageError,
        config::Ic3Config,
        format::{
            IcechunkFormatErrorKind,
            flatbuffers::generated::RepoAvailability,
            format_constants::SpecVersionBin,
            repo_info::StoredRepoStatus,
            snapshot::SnapshotProperties,
            v3::{
                V3Error,
                ids::new_snapshot_id,
                page::{LeafEntries, TreeRootData},
                repo_info::{ChangeId, Op, RootToken},
            },
        },
        ic3::{
            pack::{TreePolicy, build_tree},
            test_utils::{metered_manager, tiny_policy},
        },
        new_in_memory_storage,
        repository::RepositoryErrorKind,
        storage::{
            Settings, StorageContext, StorageResult,
            intercepting::{Intercept, InterceptingStorage},
            metering::MeteringStorage,
        },
    };

    pub(crate) type TestResult = Result<(), Box<dyn std::error::Error>>;

    pub(crate) fn at(seconds: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_780_000_000 + seconds, 0).unwrap()
    }

    pub(crate) fn info_of(
        n: u64,
        snapshots: BTreeMap<SnapshotId, SnapshotEntry>,
        snapshot_tree: TreeRootData,
        ops: BTreeMap<u64, Op>,
        ops_tree: TreeRootData,
    ) -> RepoInfoV3 {
        RepoInfoV3 {
            n,
            data: RepoInfoData {
                token: RootToken::default(),
                change_id: ChangeId::default(),
                base_token: RootToken::default(),
                status: StoredRepoStatus::for_tests(
                    RepoAvailability::Online,
                    at(0),
                    None,
                ),
                config: None,
                metadata: SnapshotProperties::new(),
                enabled_feature_flags: Vec::new(),
                disabled_feature_flags: Vec::new(),
                branches: BTreeMap::new(),
                tags: BTreeMap::new(),
                deleted_tags: BTreeSet::new(),
                snapshots,
                snapshot_tree,
                ops,
                ops_tree,
            },
        }
    }

    pub(crate) fn is_malformed<T: std::fmt::Debug>(r: RepositoryResult<T>) -> bool {
        matches!(
            r.expect_err("an error").kind,
            RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                V3Error::Malformed(_)
            ))
        )
    }

    pub(crate) fn gets(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
    }

    fn is_not_found<T: std::fmt::Debug>(r: RepositoryResult<T>) -> bool {
        matches!(
            r.expect_err("an error").kind,
            RepositoryErrorKind::FormatError(
                IcechunkFormatErrorKind::SnapshotIdNotFound { .. }
            )
        )
    }

    /// Per snapshot, in creation order: its parent and merge source, as positions of
    /// earlier snapshots.
    type Shape = [(Option<usize>, Option<usize>)];

    fn chain(n: usize) -> Vec<(Option<usize>, Option<usize>)> {
        (0..n).map(|i| (i.checked_sub(1), None)).collect()
    }

    /// The id [`new_snapshot_id`] would give at `at(i)`, with a random half that is
    /// the same on every run and platform: leaves close at a compressed size, so random
    /// ids would move page boundaries between runs.
    fn fixed_snapshot_id(i: usize) -> SnapshotId {
        let millis = at(i as i64).timestamp_millis().to_be_bytes();
        let random: [u8; 6] = StdRng::seed_from_u64(i as u64).random();
        let mut buf = [0u8; 12];
        buf[0..6].copy_from_slice(&millis[2..8]);
        buf[6..12].copy_from_slice(&random);
        SnapshotId::new(buf)
    }

    /// Snapshots `0..shape.len()` with ids at increasing times and generations by
    /// depth; the newest `in_info` entries are in the repo info, the rest in the tree.
    async fn history(
        am: &AssetManager,
        shape: &Shape,
        in_info: usize,
        policy: &TreePolicy,
    ) -> Result<(RepoInfoV3, Vec<(SnapshotId, SnapshotEntry)>), Box<dyn std::error::Error>>
    {
        let mut snaps: Vec<(SnapshotId, SnapshotEntry)> = Vec::new();
        for (i, (parent, merge_source)) in shape.iter().enumerate() {
            let edge = |e: &Option<usize>| e.map(|e| &snaps[e]);
            let generation = [edge(parent), edge(merge_source)]
                .into_iter()
                .flatten()
                .map(|(_, e)| e.generation + 1)
                .max()
                .unwrap_or(0);
            let entry = SnapshotEntry {
                parent_id: edge(parent).map(|(id, _)| id.clone()),
                merge_source: edge(merge_source).map(|(id, _)| id.clone()),
                merged_ancestors: Vec::new(),
                history_may_be_missing: false,
                flushed_at: at(i as i64),
                generation,
                message: format!("snapshot {i}"),
                metadata: SnapshotProperties::new(),
            };
            snaps.push((fixed_snapshot_id(i), entry));
        }
        let split = snaps.len().saturating_sub(in_info);
        let records = snaps[..split]
            .iter()
            .map(|(id, e)| Ok((snapshot_key(id), e.encode()?)))
            .collect::<Result<Vec<_>, V3Error>>()?;
        let snapshot_tree = build_tree(
            am,
            TreeSel::CatalogSnapshots,
            LeafEntries::Record(records),
            policy,
        )
        .await?;
        let info = info_of(
            1,
            snaps[split..].iter().cloned().collect(),
            snapshot_tree,
            BTreeMap::new(),
            TreeSel::CatalogOps.empty_root(),
        );
        Ok((info, snaps))
    }

    fn policy() -> TreePolicy {
        tiny_policy(512, 1024, 8192)
    }

    #[tokio_test]
    async fn entries_are_found_in_the_repo_info_and_in_the_tree() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (info, snaps) = history(&am, &chain(200), 10, &policy()).await?;
        assert!(info.data.snapshot_tree.height >= 1);
        assert_eq!(info.data.snapshots.len(), 10);
        let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
        for (id, entry) in snaps.iter().rev() {
            assert_eq!(table.get(id).await?.as_ref(), Some(entry));
        }
        for (id, entry) in &snaps {
            assert_eq!(&table.expect(id).await?, entry);
        }
        let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
        for unknown in [at(-5), at(50), at(500)] {
            let unknown = new_snapshot_id(unknown)?;
            assert_eq!(table.get(&unknown).await?, None);
            assert!(is_not_found(table.expect(&unknown).await));
        }
        Ok(())
    }

    #[tokio_test]
    async fn ancestry_walks_to_the_first_snapshot() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let (info, snaps) = history(&am, &chain(500), 20, &policy()).await?;
        let tree = &info.data.snapshot_tree;
        assert_eq!(tree.height, 1);
        assert!(tree.object_count >= 10, "{} leaves", tree.object_count);
        let objects = tree.object_count;

        am.clear_ic3_page_cache();
        storage.reset();
        let start = snaps[499].0.clone();
        let walked: Vec<SnapshotInfo> =
            ancestry(Arc::clone(&am), Arc::new(info), start).try_collect().await?;
        let expected: Vec<SnapshotInfo> = snaps
            .iter()
            .rev()
            .map(|(id, entry)| snapshot_info(id.clone(), entry.clone()))
            .collect();
        assert_eq!(walked, expected);
        assert_eq!(gets(&storage), objects);
        Ok(())
    }

    /// Records, per page read, how many reads had completed when it started.
    #[derive(Debug, Default)]
    struct Rounds {
        completed: AtomicUsize,
        starts: Mutex<Vec<usize>>,
    }

    impl Rounds {
        /// The sizes of the groups of reads that were in flight together.
        fn sizes(&self) -> Vec<usize> {
            let starts = self.starts.lock().unwrap();
            starts.chunk_by(|a, b| a == b).map(<[usize]>::len).collect()
        }
    }

    #[async_trait]
    impl Intercept for Rounds {
        async fn get_object_range(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            range: Option<&Range<u64>>,
        ) -> StorageResult<Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>>
        {
            self.starts.lock().unwrap().push(self.completed.load(Ordering::SeqCst));
            tokio::time::sleep(Duration::from_millis(10)).await;
            let res = backend.get_object_range(ctx, path, range).await;
            self.completed.fetch_add(1, Ordering::SeqCst);
            res
        }
    }

    #[tokio_test]
    async fn ancestry_reads_ahead_in_doubling_windows() -> TestResult {
        let rounds = Arc::new(Rounds::default());
        let storage: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            new_in_memory_storage().await?,
            Arc::clone(&rounds) as Arc<dyn Intercept>,
        );
        let am = Arc::new(
            AssetManager::new_no_cache(
                storage,
                Settings::default(),
                SpecVersionBin::V3,
                3,
                16,
            )
            .with_metadata_page_cache(64 << 20, 64 << 20)
            .with_ic3_config(Ic3Config {
                scan_read_ahead: Some(4),
                ..Ic3Config::default()
            }),
        );
        let (info, snaps) = history(&am, &chain(500), 20, &policy()).await?;
        let tree = &info.data.snapshot_tree;
        assert_eq!(tree.height, 1);
        let leaves = tree.object_count as usize;
        assert!(leaves >= 12, "{leaves} leaves");

        am.clear_ic3_page_cache();
        let walked: Vec<SnapshotInfo> =
            ancestry(Arc::clone(&am), Arc::new(info), snaps[499].0.clone())
                .try_collect()
                .await?;
        assert_eq!(walked.len(), 500);
        let sizes = rounds.sizes();
        assert_eq!(sizes.iter().sum::<usize>(), leaves);
        assert_eq!(sizes[..3], [1, 2, 4]);
        let (last, middle) = sizes[3..].split_last().unwrap();
        assert!(middle.iter().all(|&s| s == 4), "{sizes:?}");
        assert!(*last <= 4, "{sizes:?}");
        Ok(())
    }

    #[tokio_test]
    async fn ancestry_of_an_unknown_snapshot_fails() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (info, _) = history(&am, &chain(50), 10, &policy()).await?;
        let unknown = new_snapshot_id(at(20))?;
        let mut walk = pin!(ancestry(am, Arc::new(info), unknown));
        assert!(is_not_found(walk.next().await.unwrap()));
        Ok(())
    }

    fn entry(parent_id: &SnapshotId, generation: u64) -> SnapshotEntry {
        SnapshotEntry {
            parent_id: Some(parent_id.clone()),
            merge_source: None,
            merged_ancestors: Vec::new(),
            history_may_be_missing: false,
            flushed_at: at(0),
            generation,
            message: String::new(),
            metadata: SnapshotProperties::new(),
        }
    }

    pub(crate) fn hand_built(
        entries: Vec<(SnapshotId, SnapshotEntry)>,
    ) -> Arc<RepoInfoV3> {
        Arc::new(info_of(
            1,
            entries.into_iter().collect(),
            TreeSel::CatalogSnapshots.empty_root(),
            BTreeMap::new(),
            TreeSel::CatalogOps.empty_root(),
        ))
    }

    #[tokio_test]
    async fn a_missing_parent_is_malformed() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (a, b, missing) =
            (new_snapshot_id(at(1))?, new_snapshot_id(at(2))?, new_snapshot_id(at(0))?);
        let info =
            hand_built(vec![(a.clone(), entry(&missing, 1)), (b.clone(), entry(&a, 2))]);
        let mut walk = pin!(ancestry(am, info, b.clone()));
        assert_eq!(walk.next().await.unwrap()?.id, b);
        assert_eq!(walk.next().await.unwrap()?.id, a);
        assert!(is_malformed(walk.next().await.unwrap()));
        Ok(())
    }

    #[tokio_test]
    async fn generations_that_do_not_decrease_are_malformed() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (a, b) = (new_snapshot_id(at(1))?, new_snapshot_id(at(2))?);
        let info = hand_built(vec![(a.clone(), entry(&b, 1)), (b.clone(), entry(&a, 2))]);
        let mut walk = pin!(ancestry(Arc::clone(&am), Arc::clone(&info), b.clone()));
        assert_eq!(walk.next().await.unwrap()?.id, b);
        assert_eq!(walk.next().await.unwrap()?.id, a);
        assert!(is_malformed(walk.next().await.unwrap()));
        Ok(())
    }

    /// The history of [`merge_bases`] and [`ancestors_over_parent_links`].
    fn branchy() -> Vec<(Option<usize>, Option<usize>)> {
        vec![
            (None, None),        // 0
            (Some(0), None),     // 1
            (Some(1), None),     // 2
            (Some(2), None),     // 3: main
            (Some(2), None),     // 4: a branch off 2
            (Some(4), None),     // 5
            (Some(3), Some(5)),  // 6: merges 5 into main
            (Some(6), None),     // 7
            (Some(5), None),     // 8: the branch goes on
            (Some(7), None),     // 9
            (Some(8), None),     // 10
            (Some(9), Some(10)), // 11: criss-cross merges
            (Some(10), Some(9)), // 12
            (None, None),        // 13: an unrelated history
            (Some(13), None),    // 14
        ]
    }

    #[tokio_test]
    async fn merge_bases() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (info, snaps) =
            history(&am, &branchy(), 4, &tiny_policy(128, 256, 256)).await?;
        assert!(info.data.snapshot_tree.height >= 1);
        let id = |i: usize| snaps[i].0.clone();
        let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
        let mut mb =
            async |t: usize, s: usize| merge_base(&mut table, &id(t), &id(s)).await;
        assert_eq!(mb(3, 1).await?, MergeBase::AlreadyMerged);
        assert_eq!(mb(7, 5).await?, MergeBase::AlreadyMerged);
        assert_eq!(mb(3, 3).await?, MergeBase::AlreadyMerged);
        assert_eq!(mb(1, 3).await?, MergeBase::Unique(id(1)));
        assert_eq!(mb(3, 5).await?, MergeBase::Unique(id(2)));
        assert_eq!(mb(7, 8).await?, MergeBase::Unique(id(5)));
        let mut both = vec![id(9), id(10)];
        both.sort();
        assert_eq!(mb(11, 12).await?, MergeBase::Ambiguous(both));
        assert!(is_malformed(mb(14, 3).await));
        let unknown = new_snapshot_id(at(100))?;
        assert!(is_not_found(merge_base(&mut table, &unknown, &id(3)).await));
        assert!(is_not_found(merge_base(&mut table, &id(3), &unknown).await));
        Ok(())
    }

    /// `x` reaches `q` only through its merged ancestors.
    fn with_merged_ancestors()
    -> Result<(Arc<RepoInfoV3>, [SnapshotId; 5]), Box<dyn std::error::Error>> {
        let ids =
            (0..5).map(|i| new_snapshot_id(at(i))).collect::<Result<Vec<_>, _>>()?;
        let [r, p, q, x, y]: [SnapshotId; 5] = ids.try_into().map_err(|_| "five ids")?;
        let root = SnapshotEntry { parent_id: None, ..entry(&r, 0) };
        let merged = SnapshotEntry { merged_ancestors: vec![q.clone()], ..entry(&p, 2) };
        let info = hand_built(vec![
            (r.clone(), root),
            (p.clone(), entry(&r, 1)),
            (q.clone(), entry(&r, 1)),
            (x.clone(), merged),
            (y.clone(), entry(&q, 2)),
        ]);
        Ok((info, [r, p, q, x, y]))
    }

    #[tokio_test]
    async fn merge_base_follows_merged_ancestors() -> TestResult {
        let (_, am) = metered_manager().await;
        let (info, [_, p, q, x, y]) = with_merged_ancestors()?;
        let mut table = SnapshotTable::new(Arc::new(am), &info.data);
        assert_eq!(merge_base(&mut table, &x, &y).await?, MergeBase::Unique(q.clone()));
        assert_eq!(merge_base(&mut table, &y, &x).await?, MergeBase::Unique(q.clone()));
        assert_eq!(merge_base(&mut table, &x, &q).await?, MergeBase::AlreadyMerged);
        assert_eq!(merge_base(&mut table, &x, &p).await?, MergeBase::AlreadyMerged);
        Ok(())
    }

    #[tokio_test]
    async fn a_bad_merged_ancestor_is_malformed() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (info, [r, p, q, x, y]) = with_merged_ancestors()?;

        // not in the repo info
        let missing = new_snapshot_id(at(50))?;
        let mut entries: Vec<_> = info.data.snapshots.clone().into_iter().collect();
        for (id, e) in &mut entries {
            if *id == x {
                e.merged_ancestors = vec![missing.clone()];
            }
        }
        let broken = hand_built(entries);
        let mut table = SnapshotTable::new(Arc::clone(&am), &broken.data);
        assert!(is_malformed(merge_base(&mut table, &x, &y).await));

        // not at a lower generation
        let same = SnapshotEntry { merged_ancestors: vec![y.clone()], ..entry(&p, 2) };
        let broken = hand_built(vec![
            (r.clone(), SnapshotEntry { parent_id: None, ..entry(&r, 0) }),
            (p.clone(), entry(&r, 1)),
            (q.clone(), entry(&r, 1)),
            (x.clone(), same),
            (y.clone(), entry(&q, 2)),
        ]);
        let mut table = SnapshotTable::new(am, &broken.data);
        assert!(is_malformed(merge_base(&mut table, &x, &q).await));
        Ok(())
    }

    /// `r` is the root. `a ← b` and `c ← d` are two branches attached to it, with `a`
    /// and `c` marked as asked. `n` is a third child of `r`, never marked. `m` is on
    /// `n` and merges `b`. `x` is on `n` and lists `a` as a merged ancestor.
    fn re_attached(
        mark_a: bool,
        mark_c: bool,
    ) -> Result<(Arc<RepoInfoV3>, [SnapshotId; 8]), Box<dyn std::error::Error>> {
        let ids =
            (0..8).map(|i| new_snapshot_id(at(i))).collect::<Result<Vec<_>, _>>()?;
        let [r, a, b, c, d, n, m, x]: [SnapshotId; 8] =
            ids.try_into().map_err(|_| "eight ids")?;
        let info = hand_built(vec![
            (r.clone(), SnapshotEntry { parent_id: None, ..entry(&r, 0) }),
            (a.clone(), SnapshotEntry { history_may_be_missing: mark_a, ..entry(&r, 1) }),
            (b.clone(), entry(&a, 2)),
            (c.clone(), SnapshotEntry { history_may_be_missing: mark_c, ..entry(&r, 1) }),
            (d.clone(), entry(&c, 2)),
            (n.clone(), entry(&r, 1)),
            (m.clone(), SnapshotEntry { merge_source: Some(b.clone()), ..entry(&n, 3) }),
            (
                x.clone(),
                SnapshotEntry { merged_ancestors: vec![a.clone()], ..entry(&n, 2) },
            ),
        ]);
        Ok((info, [r, a, b, c, d, n, m, x]))
    }

    #[tokio_test]
    async fn history_is_missing_on_both_sides_only_with_a_mark_on_each() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);

        let (info, [r, a, b, c, d, n, m, x]) = re_attached(true, true)?;
        let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
        for (target, source) in [(&b, &d), (&d, &b), (&a, &c), (&a, &d)] {
            assert!(history_missing_on_both_sides(&mut table, target, source).await?);
        }
        // through a merge source, and through a merged ancestor
        assert!(history_missing_on_both_sides(&mut table, &m, &d).await?);
        assert!(history_missing_on_both_sides(&mut table, &d, &x).await?);
        // one side has no marked snapshot
        for (target, source) in [(&b, &n), (&n, &d), (&r, &d), (&d, &r), (&n, &n)] {
            assert!(!history_missing_on_both_sides(&mut table, target, source).await?);
        }

        for (mark_a, mark_c) in [(true, false), (false, true), (false, false)] {
            let (info, [_, _, b, _, d, ..]) = re_attached(mark_a, mark_c)?;
            let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
            assert!(!history_missing_on_both_sides(&mut table, &b, &d).await?);
            assert!(!history_missing_on_both_sides(&mut table, &d, &b).await?);
        }
        Ok(())
    }

    #[tokio_test]
    async fn history_walks_refuse_unknown_and_broken_links() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (info, [_, _, b, _, d, ..]) = re_attached(true, true)?;
        let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
        let unknown = new_snapshot_id(at(40))?;
        assert!(is_not_found(
            history_missing_on_both_sides(&mut table, &unknown, &d).await
        ));
        assert!(is_not_found(
            history_missing_on_both_sides(&mut table, &b, &unknown).await
        ));

        // a link to a snapshot that is not in the repo info
        let (p, q) = (new_snapshot_id(at(1))?, new_snapshot_id(at(2))?);
        let broken =
            hand_built(vec![(p.clone(), entry(&unknown, 1)), (q.clone(), entry(&p, 2))]);
        let mut table = SnapshotTable::new(Arc::clone(&am), &broken.data);
        assert!(is_malformed(history_missing_on_both_sides(&mut table, &q, &q).await));

        // generations that don't decrease: a cycle must not loop
        let cycle =
            hand_built(vec![(p.clone(), entry(&q, 2)), (q.clone(), entry(&p, 2))]);
        let mut table = SnapshotTable::new(am, &cycle.data);
        assert!(is_malformed(history_missing_on_both_sides(&mut table, &q, &p).await));
        Ok(())
    }

    #[tokio_test]
    async fn merge_base_reads_nothing_past_the_base() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let ids =
            (0..4).map(|i| new_snapshot_id(at(i))).collect::<Result<Vec<_>, _>>()?;
        let (missing, base, t, s) = (&ids[0], &ids[1], &ids[2], &ids[3]);
        let info = hand_built(vec![
            (base.clone(), entry(missing, 1)),
            (t.clone(), entry(base, 2)),
            (s.clone(), entry(base, 2)),
        ]);
        let mut table = SnapshotTable::new(am, &info.data);
        assert_eq!(merge_base(&mut table, t, s).await?, MergeBase::Unique(base.clone()));
        Ok(())
    }

    #[tokio_test]
    async fn a_missing_snapshot_inside_a_merge_base_walk_is_malformed() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let ids =
            (0..4).map(|i| new_snapshot_id(at(i))).collect::<Result<Vec<_>, _>>()?;
        let (missing, base, t, s) = (&ids[0], &ids[1], &ids[2], &ids[3]);
        let mut with_source = entry(base, 2);
        with_source.merge_source = Some(missing.clone());
        let info = hand_built(vec![
            (base.clone(), entry(missing, 1)),
            (t.clone(), with_source),
            (s.clone(), entry(base, 2)),
        ]);
        let mut table = SnapshotTable::new(am, &info.data);
        assert!(is_malformed(merge_base(&mut table, t, s).await));
        Ok(())
    }

    /// The common ancestors that no other common ancestor descends from; `None` if
    /// there is no common ancestor.
    fn brute_force_merge_base(
        shape: &Shape,
        ids: &[SnapshotId],
        target: usize,
        source: usize,
    ) -> Option<MergeBase> {
        let mut ancestors: Vec<BTreeSet<usize>> = Vec::new();
        for (i, (parent, merge_source)) in shape.iter().enumerate() {
            let mut set = BTreeSet::from([i]);
            for e in parent.iter().chain(merge_source) {
                set.extend(ancestors[*e].iter().copied());
            }
            ancestors.push(set);
        }
        if ancestors[target].contains(&source) {
            return Some(MergeBase::AlreadyMerged);
        }
        let common: BTreeSet<usize> =
            ancestors[target].intersection(&ancestors[source]).copied().collect();
        let mut lowest: Vec<SnapshotId> = common
            .iter()
            .filter(|&&c| !common.iter().any(|&d| d != c && ancestors[d].contains(&c)))
            .map(|&c| ids[c].clone())
            .collect();
        lowest.sort();
        match lowest.len() {
            0 => None,
            1 => lowest.pop().map(MergeBase::Unique),
            _ => Some(MergeBase::Ambiguous(lowest)),
        }
    }

    #[tokio_test]
    async fn merge_base_matches_reachability() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        for seed in 0..200 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let n = rng.random_range(1..=40);
            let shape: Vec<_> = (0..n)
                .map(|i| {
                    let parent =
                        (i > 0 && rng.random_bool(0.95)).then(|| rng.random_range(0..i));
                    let merge_source = (parent.is_some() && rng.random_bool(0.3))
                        .then(|| rng.random_range(0..i))
                        .filter(|m| Some(*m) != parent);
                    (parent, merge_source)
                })
                .collect();
            let in_info = rng.random_range(0..=n);
            let (info, snaps) =
                history(&am, &shape, in_info, &tiny_policy(128, 256, 512)).await?;
            let ids: Vec<SnapshotId> = snaps.iter().map(|(id, _)| id.clone()).collect();
            let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
            for _ in 0..5 {
                let (t, s) = (rng.random_range(0..n), rng.random_range(0..n));
                let got = merge_base(&mut table, &ids[t], &ids[s]).await;
                match brute_force_merge_base(&shape, &ids, t, s) {
                    Some(expected) => {
                        assert_eq!(
                            got?, expected,
                            "seed {seed}, {t} and {s} in {shape:?}"
                        );
                    }
                    None => assert!(is_malformed(got), "seed {seed}, {t} and {s}"),
                }
            }
        }
        Ok(())
    }

    #[tokio_test]
    async fn merge_base_reads_only_recent_history() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let mut shape = chain(2_000);
        shape.push((Some(1_994), None));
        shape.extend((2_001..2_005).map(|i| (Some(i - 1), None)));
        let (info, snaps) = history(&am, &shape, 8, &policy()).await?;
        assert!(
            info.data.snapshot_tree.object_count >= 40,
            "{} leaves",
            info.data.snapshot_tree.object_count
        );
        am.clear_ic3_page_cache();
        storage.reset();
        let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
        assert_eq!(
            merge_base(&mut table, &snaps[1_999].0, &snaps[2_004].0).await?,
            MergeBase::Unique(snaps[1_994].0.clone())
        );
        assert!(gets(&storage) <= 2, "{} gets", gets(&storage));
        Ok(())
    }

    #[tokio_test]
    async fn ancestors_over_parent_links() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let (info, snaps) =
            history(&am, &branchy(), 4, &tiny_policy(128, 256, 256)).await?;
        let id = |i: usize| snaps[i].0.clone();
        let mut table = SnapshotTable::new(Arc::clone(&am), &info.data);
        assert!(is_ancestor(&mut table, &id(1), &id(3)).await?);
        assert!(is_ancestor(&mut table, &id(0), &id(12)).await?);
        assert!(is_ancestor(&mut table, &id(3), &id(3)).await?);
        assert!(!is_ancestor(&mut table, &id(4), &id(3)).await?);
        assert!(!is_ancestor(&mut table, &id(5), &id(6)).await?);
        assert!(!is_ancestor(&mut table, &id(3), &id(1)).await?);
        let unknown = new_snapshot_id(at(100))?;
        assert!(!is_ancestor(&mut table, &unknown, &id(3)).await?);
        Ok(())
    }

    #[tokio_test]
    async fn all_entries_reads_the_repo_info_and_the_tree() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        for in_info in [0, 7, 300] {
            let (info, snaps) =
                history(&am, &chain(300), in_info, &tiny_policy(128, 256, 256)).await?;
            let mut got: Vec<(SnapshotId, SnapshotEntry)> =
                all_entries(Arc::clone(&am), &info.data).try_collect().await?;
            got.sort_by(|a, b| a.0.cmp(&b.0));
            let mut expected = snaps.clone();
            expected.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(got, expected, "{in_info} entries in the repo info");
        }
        Ok(())
    }

    #[tokio_test]
    async fn all_entries_fails_on_a_malformed_entry() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let records = vec![(snapshot_key(&new_snapshot_id(at(1))?), vec![0xff])];
        let snapshot_tree = build_tree(
            &am,
            TreeSel::CatalogSnapshots,
            LeafEntries::Record(records),
            &tiny_policy(128, 256, 256),
        )
        .await?;
        let info = info_of(
            1,
            BTreeMap::new(),
            snapshot_tree,
            BTreeMap::new(),
            TreeSel::CatalogOps.empty_root(),
        );
        let got: RepositoryResult<Vec<(SnapshotId, SnapshotEntry)>> =
            all_entries(am, &info.data).try_collect().await;
        assert!(is_malformed(got));
        Ok(())
    }
}
