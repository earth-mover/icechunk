//! The mark of garbage collection on spec version 3: the pages, the native chunks and
//! the Icechunk 2 chunks that the trees of a set of snapshots reach.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use futures::{StreamExt as _, stream::FuturesUnordered};
use roaring::RoaringTreemap;

use crate::{
    asset_manager::AssetManager,
    format::{
        ChunkId, SnapshotId,
        v3::{
            ids::WriterId,
            page::{LeafOrInternal, ObjectKind, Page, PageId, TreeRootData},
            refs::StoredChunk,
        },
    },
    ic3::{
        V3ResultExt as _,
        index::btree_data,
        malformed,
        pages::PageDir,
        snapshot::{SnapshotV3, TreeSel},
    },
    ops::sharded_set::ChunkIdSet,
    repository::{RepositoryResult, session_to_repository_error},
};

/// The native chunks a mark found: sequence numbers by writer.
#[derive(Debug, Default)]
pub(crate) struct RetainedChunks {
    by_writer: HashMap<WriterId, RoaringTreemap>,
}

impl RetainedChunks {
    pub(crate) fn insert(&mut self, writer: &WriterId, seq: u64) {
        self.by_writer.entry(*writer).or_default().insert(seq);
    }

    pub(crate) fn contains(&self, writer: &WriterId, seq: u64) -> bool {
        self.by_writer.get(writer).is_some_and(|seqs| seqs.contains(seq))
    }

    pub(crate) fn len(&self) -> u64 {
        self.by_writer.values().map(RoaringTreemap::len).sum()
    }
}

pub(crate) struct MarkLimits {
    pub(crate) pages_in_flight: usize,
    pub(crate) snapshots_in_flight: usize,
}

/// What the trees of the marked snapshots reach.
#[derive(Debug, Default)]
pub(crate) struct Marked {
    pub(crate) pages: HashSet<PageId>,
    /// Empty when the mark didn't read leaves.
    pub(crate) chunks: RetainedChunks,
    /// The chunks Icechunk 2 wrote that the trees reference. Empty when the mark
    /// didn't read leaves, and in a repository that was never upgraded.
    pub(crate) v2_chunks: ChunkIdSet,
}

/// Sorts one stored chunk of a leaf: a native one goes to `chunks`, the id of an
/// Icechunk 2 one to `v2`.
fn retain(chunks: &mut RetainedChunks, v2: &mut Vec<ChunkId>, chunk: StoredChunk<'_>) {
    match chunk {
        StoredChunk::Native { writer, seq } => chunks.insert(writer, seq),
        StoredChunk::V2(id) => v2.push(id),
    }
}

/// A page to fetch.
struct Job {
    dir: PageDir,
    /// 0 is a leaf.
    level: u8,
    /// The kind of the tree's leaves.
    leaf_kind: ObjectKind,
    id: PageId,
}

fn holds_refs(leaf_kind: ObjectKind) -> bool {
    matches!(leaf_kind, ObjectKind::NodeLeaf | ObjectKind::ChunkRefsLeaf)
}

#[derive(Default)]
struct Walk {
    read_leaves: bool,
    marked: Marked,
    /// Marked pages still to fetch. A stack: the walk goes deep first, so it holds
    /// about one path's siblings per snapshot in flight.
    pending: Vec<Job>,
}

impl Walk {
    /// Marks a page a parent names, and queues its fetch if the walk reads it.
    fn child(&mut self, dir: PageDir, leaf_kind: ObjectKind, level: u8, id: PageId) {
        if !self.marked.pages.insert(id.clone()) {
            return;
        }
        if level > 0 || (self.read_leaves && holds_refs(leaf_kind)) {
            self.pending.push(Job { dir, level, leaf_kind, id });
        }
    }

    /// The Icechunk 2 chunks of one leaf. Nothing to do in a repository that was
    /// never upgraded.
    fn retain_v2(&mut self, ids: Vec<ChunkId>) {
        if !ids.is_empty() {
            self.marked.v2_chunks.extend(ids);
        }
    }

    fn root(&mut self, tree: TreeSel, root: &TreeRootData) -> RepositoryResult<()> {
        let (dir, leaf_kind) = (tree.dir(), tree.leaf_kind());
        match &root.root {
            LeafOrInternal::Leaf(entries)
                if root.height == 0 && entries.kind() == leaf_kind =>
            {
                if self.read_leaves {
                    let mut v2 = Vec::new();
                    let chunks = &mut self.marked.chunks;
                    entries.for_each_stored_chunk(|chunk| retain(chunks, &mut v2, chunk));
                    self.retain_v2(v2);
                }
                Ok(())
            }
            LeafOrInternal::Internal { level, children }
                if *level == root.height && *level > 0 && !children.is_empty() =>
            {
                for child in children {
                    self.child(dir, leaf_kind, level - 1, child.id.clone());
                }
                Ok(())
            }
            _ => Err(malformed(format!(
                "{tree:?} tree of height {} with a mismatched root",
                root.height
            ))),
        }
    }

    fn snapshot(&mut self, snap: &SnapshotV3) -> RepositoryResult<()> {
        self.root(TreeSel::Nodes, &snap.data.nodes)?;
        self.root(TreeSel::ChunkRefs, &snap.data.chunk_refs)?;
        for index in 0..snap.data.indexes.len() {
            // `UnsupportedIndex` when this client didn't decode the index's data:
            // its pages can't be found, so nothing may be swept
            let btree = btree_data(snap, index).map_err(session_to_repository_error)?;
            self.root(TreeSel::Index(index), &btree.tree)?;
            for (delta, data) in btree.deltas.iter().enumerate() {
                self.root(TreeSel::Delta { index, delta }, &data.tree)?;
            }
        }
        Ok(())
    }

    fn page(&mut self, job: &Job, page: &Page) -> RepositoryResult<()> {
        if job.level == 0 {
            let mut v2 = Vec::new();
            let chunks = &mut self.marked.chunks;
            page.for_each_stored_chunk(|chunk| retain(chunks, &mut v2, chunk))
                .or_repo()?;
            self.retain_v2(v2);
            return Ok(());
        }
        if page.level() != job.level {
            return Err(malformed(format!(
                "internal page {} at level {} where level {} was expected",
                job.id,
                page.level(),
                job.level
            )));
        }
        for id in page.child_ids().or_repo()? {
            self.child(job.dir, job.leaf_kind, job.level - 1, id);
        }
        Ok(())
    }
}

async fn fetch(am: &AssetManager, job: Job) -> RepositoryResult<(Job, Arc<Page>)> {
    let kind = if job.level == 0 { job.leaf_kind } else { ObjectKind::Internal };
    let page = am.fetch_ic3_page(job.dir, kind, &job.id).await?;
    Ok((job, page))
}

/// Walks the node tree, the chunk-refs tree and every index tree of `snapshots`.
/// Internal pages are always read. Node and chunk-refs leaves are read only with
/// `read_leaves`, to collect the refs to native chunks and to Icechunk 2 chunks.
/// Index leaves are never read. A page is read once, however many trees share it.
///
/// Fails on a missing or malformed snapshot or page, and with `UnsupportedIndex` on
/// an index whose data this client did not decode.
pub(crate) async fn mark(
    am: &Arc<AssetManager>,
    snapshots: Vec<SnapshotId>,
    read_leaves: bool,
    limits: MarkLimits,
) -> RepositoryResult<Marked> {
    let mut walk = Walk { read_leaves, ..Walk::default() };
    let mut snapshots = snapshots.into_iter();
    let mut snapshots_flying = FuturesUnordered::new();
    let mut pages_flying = FuturesUnordered::new();
    loop {
        while pages_flying.len() < limits.pages_in_flight.max(1) {
            let Some(job) = walk.pending.pop() else { break };
            pages_flying.push(fetch(am, job));
        }
        // a new snapshot only when the pages of the ones before are under way
        while walk.pending.is_empty()
            && snapshots_flying.len() < limits.snapshots_in_flight.max(1)
        {
            let Some(id) = snapshots.next() else { break };
            snapshots_flying.push(async move { am.fetch_snapshot_v3(&id).await });
        }
        tokio::select! {
            Some(snap) = snapshots_flying.next(), if !snapshots_flying.is_empty() => {
                let snap = snap?;
                walk.snapshot(&snap)?;
            }
            Some(fetched) = pages_flying.next(), if !pages_flying.is_empty() => {
                let (job, page) = fetched?;
                walk.page(&job, &page)?;
            }
            else => break,
        }
    }
    Ok(walk.marked)
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use bytes::Bytes;
    use icechunk_macros::tokio_test;
    use serde_json::json;

    use super::*;
    use crate::{
        Repository, Storage,
        config::Ic3Config,
        format::{
            ChunkId, ChunkIndices, Path,
            format_constants::SpecVersionBin,
            manifest::{ChunkPayload, ChunkRef, NativeChunkRef},
            snapshot::ArrayShape,
            v3::ids::{CHUNK_REFS_DIR, INDEX_BASE_DIR, INDEX_DELTA_DIR, NODES_DIR},
        },
        ic3::{
            index::IndexDefinition,
            test_utils::{Recorder, Req, create_v3, recorded_storage, walk_tree},
        },
        session::Session,
        storage::{Settings, StorageContext, WriteHint},
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const WRITER: WriterId = WriterId([7; 16]);
    /// `/big`'s refs fill about 43 chunk-refs leaves of `small_pages`, twice the 21
    /// children its 1 KiB root holds, so the tree always has internal pages. The leaf
    /// count varies by one with the array's random node id.
    const ROWS: u32 = 16_000;

    fn small_pages() -> Ic3Config {
        Ic3Config {
            in_record_refs_max_bytes: Some(256),
            node_leaf_target_bytes: Some(1 << 10),
            chunk_refs_leaf_target_bytes: Some(1 << 10),
            index_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(1 << 10),
            index_root_budget_bytes: Some(1 << 10),
            delta_root_budget_bytes: Some(1 << 10),
            ..Ic3Config::default()
        }
    }

    fn limits() -> MarkLimits {
        MarkLimits { pages_in_flight: 8, snapshots_in_flight: 2 }
    }

    fn path(p: &str) -> Path {
        Path::new(p).expect("valid path")
    }

    fn group(attrs: &serde_json::Value) -> Bytes {
        serde_json::to_vec(
            &json!({"zarr_format": 3, "node_type": "group", "attributes": attrs}),
        )
        .expect("JSON")
        .into()
    }

    async fn add_array(session: &mut Session, p: &str, rows: u32) -> TestResult {
        let meta = serde_json::to_vec(&json!({
            "zarr_format": 3, "node_type": "array", "shape": [rows], "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
        }))?;
        let shape = ArrayShape::new([(u64::from(rows), rows)]).expect("shape");
        session.add_array(path(p), shape, None, meta.into()).await?;
        Ok(())
    }

    /// The mark reads refs, never chunks: no chunk object is written.
    async fn set(session: &mut Session, p: &str, row: u32, seq: u64) -> TestResult {
        let payload = ChunkPayload::Native(NativeChunkRef {
            writer: WRITER,
            seq,
            offset: 0,
            length: 4,
        });
        session.set_chunk_ref(path(p), ChunkIndices(vec![row]), Some(payload)).await?;
        Ok(())
    }

    fn v2_id(n: u32) -> ChunkId {
        let mut bytes = [0xA5; 12];
        bytes[..4].copy_from_slice(&n.to_be_bytes());
        ChunkId::new(bytes)
    }

    /// A ref to the Icechunk 2 chunk `v2_id(n)`. No chunk object is written.
    async fn set_v2(session: &mut Session, p: &str, row: u32, n: u32) -> TestResult {
        let payload = ChunkPayload::Ref(ChunkRef { id: v2_id(n), offset: 0, length: 4 });
        session.set_chunk_ref(path(p), ChunkIndices(vec![row]), Some(payload)).await?;
        Ok(())
    }

    /// `main`: a commit that writes rows `0..ROWS` of `/big` (sequence number = row)
    /// and the four rows of `/small` (`1_000_000 + row`), then a commit that overwrites
    /// row 0 of `/big` with sequence number `ROWS`. Returns the two commits.
    async fn repo(
        storage: &Arc<dyn Storage + Send + Sync>,
    ) -> TestResult<(Repository, SnapshotId, SnapshotId)> {
        let repo = create_v3(storage, &small_pages()).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group(&json!({}))).await?;
        add_array(&mut session, "/big", ROWS).await?;
        add_array(&mut session, "/small", 4).await?;
        for row in 0..ROWS {
            set(&mut session, "/big", row, u64::from(row)).await?;
        }
        for row in 0..4 {
            set(&mut session, "/small", row, 1_000_000 + u64::from(row)).await?;
        }
        let first = session.commit("first").execute().await?;
        let mut session = repo.writable_session("main").await?;
        set(&mut session, "/big", 0, u64::from(ROWS)).await?;
        let second = session.commit("second").execute().await?;
        Ok((repo, first, second))
    }

    /// Without caches, so a page fetched twice reaches storage twice.
    fn cold_manager(storage: &Arc<dyn Storage + Send + Sync>) -> Arc<AssetManager> {
        Arc::new(AssetManager::new_no_cache(
            Arc::clone(storage),
            Settings::default(),
            SpecVersionBin::V3,
            1,
            100,
        ))
    }

    /// The paths of the page GETs since the last call.
    fn page_gets(recorder: &Recorder) -> Vec<String> {
        recorder
            .take_requests()
            .into_iter()
            .filter(|(req, path)| {
                *req == Req::Get
                    && [NODES_DIR, CHUNK_REFS_DIR, "indexes"]
                        .iter()
                        .any(|dir| path.starts_with(&format!("{dir}/")))
            })
            .map(|(_, path)| path)
            .collect()
    }

    fn pages_of(snap: &SnapshotV3) -> u64 {
        snap.data.nodes.object_count + snap.data.chunk_refs.object_count
    }

    #[tokio_test]
    async fn a_mark_reads_every_page_once() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let (repo, first, second) = repo(&storage).await?;
        let am = repo.asset_manager();
        let one = am.fetch_snapshot_v3(&first).await?;
        let two = am.fetch_snapshot_v3(&second).await?;
        // internal pages below the root, or the walk has only leaves to find
        assert!(one.data.chunk_refs.height >= 2, "{}", one.data.chunk_refs.height);
        // the small array's refs are in its record, in the embedded root leaf
        assert_eq!(one.data.nodes.height, 0);

        let cold = cold_manager(&storage);
        recorder.take_requests();
        let marked = mark(&cold, vec![first.clone()], true, limits()).await?;
        let gets = page_gets(&recorder);
        assert_eq!(marked.pages.len() as u64, pages_of(&one));
        assert_eq!(gets.len(), marked.pages.len());
        assert_eq!(marked.chunks.len(), u64::from(ROWS) + 4);
        assert!(marked.chunks.contains(&WRITER, 0));
        assert!(marked.chunks.contains(&WRITER, 1_000_003));
        assert!(!marked.chunks.contains(&WRITER, u64::from(ROWS)));

        // the second commit rewrote one path of the tree: the rest is shared
        let cold = cold_manager(&storage);
        recorder.take_requests();
        let both = mark(&cold, vec![first, second.clone()], true, limits()).await?;
        let gets = page_gets(&recorder);
        let unique: HashSet<&String> = gets.iter().collect();
        assert_eq!(unique.len(), gets.len(), "a page was read twice");
        assert_eq!(gets.len(), both.pages.len());
        assert!(both.pages.len() > marked.pages.len());
        assert!((both.pages.len() as u64) < pages_of(&one) + pages_of(&two));
        assert_eq!(both.chunks.len(), u64::from(ROWS) + 5);

        // the newer commit alone doesn't retain the overwritten chunk
        let newer = mark(&cold_manager(&storage), vec![second], true, limits()).await?;
        assert!(!newer.chunks.contains(&WRITER, 0));
        assert!(newer.chunks.contains(&WRITER, u64::from(ROWS)));
        assert_eq!(newer.chunks.len(), u64::from(ROWS) + 4);
        Ok(())
    }

    #[tokio_test]
    async fn a_mark_collects_icechunk_2_chunks() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let repo = create_v3(&storage, &small_pages()).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group(&json!({}))).await?;
        add_array(&mut session, "/v2big", ROWS).await?;
        add_array(&mut session, "/mixed", 4).await?;
        for row in 0..ROWS {
            set_v2(&mut session, "/v2big", row, row).await?;
        }
        for row in 0..2 {
            set_v2(&mut session, "/mixed", row, 1_000_000 + row).await?;
        }
        for row in 2..4 {
            set(&mut session, "/mixed", row, u64::from(row)).await?;
        }
        let commit = session.commit("refs").execute().await?;
        let snap = repo.asset_manager().fetch_snapshot_v3(&commit).await?;
        // `/v2big`'s refs are in chunk-refs leaves, read as pages
        assert!(snap.data.chunk_refs.height >= 1, "{}", snap.data.chunk_refs.height);
        // `/mixed`'s refs are in its record, in the embedded root leaf
        assert_eq!(snap.data.nodes.height, 0);

        let cold = cold_manager(&storage);
        recorder.take_requests();
        let marked = mark(&cold, vec![commit.clone()], true, limits()).await?;
        let gets = page_gets(&recorder);
        assert_eq!(marked.pages.len() as u64, pages_of(&snap));
        assert_eq!(gets.len(), marked.pages.len(), "a page was read twice");

        assert_eq!(marked.v2_chunks.len() as u64, u64::from(ROWS) + 2);
        assert!(marked.v2_chunks.contains(&v2_id(0)));
        assert!(marked.v2_chunks.contains(&v2_id(ROWS - 1)));
        assert!(marked.v2_chunks.contains(&v2_id(1_000_001)));
        assert!(!marked.v2_chunks.contains(&v2_id(ROWS)));
        // the native refs next to them are still found
        assert_eq!(marked.chunks.len(), 2);
        assert!(marked.chunks.contains(&WRITER, 2) && marked.chunks.contains(&WRITER, 3));

        // without the leaves no chunk of either kind is known
        let unread = mark(&cold_manager(&storage), vec![commit], false, limits()).await?;
        assert_eq!(unread.pages, marked.pages);
        assert!(unread.v2_chunks.is_empty());
        assert_eq!(unread.chunks.len(), 0);
        Ok(())
    }

    #[tokio_test]
    async fn leaves_are_read_only_to_collect_chunks() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let (repo, first, _) = repo(&storage).await?;
        let am = repo.asset_manager();
        let snap = am.fetch_snapshot_v3(&first).await?;
        let walked = walk_tree(am, TreeSel::ChunkRefs, &snap.data.chunk_refs).await?;

        recorder.take_requests();
        let marked = mark(&cold_manager(&storage), vec![first], false, limits()).await?;
        let gets = page_gets(&recorder);
        // every page is marked, the leaves through their parents
        assert_eq!(marked.pages.len() as u64, pages_of(&snap));
        assert!(walked.leaves.iter().all(|leaf| marked.pages.contains(leaf)));
        assert_eq!(gets.len(), marked.pages.len() - walked.leaves.len());
        assert!(
            walked
                .leaves
                .iter()
                .all(|leaf| !gets.contains(&PageDir::ChunkRefs.path(leaf)))
        );
        assert_eq!(marked.chunks.len(), 0);
        Ok(())
    }

    #[tokio_test]
    async fn index_leaves_are_never_read() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let repo = create_v3(&storage, &small_pages()).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group(&json!({}))).await?;
        for i in 0..2_000 {
            session
                .add_group(path(&format!("/g{i:04}")), group(&json!({"a": i})))
                .await?;
        }
        session.commit("groups").execute().await?;
        let mut session = repo.writable_session("main").await?;
        let index: IndexDefinition = serde_json::from_value(json!({
            "name": "a", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/a"}},
        }))?;
        session.create_index(index).await?;
        let tip = session.commit("index").execute().await?;

        let am = repo.asset_manager();
        let snap = am.fetch_snapshot_v3(&tip).await?;
        let tree = &snap.btree(0).expect("the index").tree;
        // the index has leaf pages, and the node tree too
        assert!(tree.height >= 1 && snap.data.nodes.height >= 1);
        let index = walk_tree(am, TreeSel::Index(0), tree).await?;
        let nodes = walk_tree(am, TreeSel::Nodes, &snap.data.nodes).await?;

        recorder.take_requests();
        let marked = mark(&cold_manager(&storage), vec![tip], true, limits()).await?;
        let gets = page_gets(&recorder);
        assert!(index.leaves.iter().all(|leaf| marked.pages.contains(leaf)));
        assert!(!gets.iter().any(|path| {
            index.leaves.iter().any(|leaf| *path == PageDir::IndexBase.path(leaf))
        }));
        let index_gets =
            gets.iter().filter(|path| path.starts_with(INDEX_BASE_DIR)).count() as u64;
        assert_eq!(index_gets, tree.object_count - index.leaves.len() as u64);
        // node leaves can hold refs, so they are read
        assert!(
            nodes.leaves.iter().all(|leaf| gets.contains(&PageDir::Nodes.path(leaf)))
        );
        Ok(())
    }

    #[tokio_test]
    async fn index_delta_pages_are_marked_and_their_leaves_never_read() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let repo = create_v3(&storage, &small_pages()).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group(&json!({}))).await?;
        for i in 0..2_000 {
            session
                .add_group(path(&format!("/g{i:04}")), group(&json!({"a": i})))
                .await?;
        }
        session.commit("groups").execute().await?;
        let mut session = repo.writable_session("main").await?;
        let index: IndexDefinition = serde_json::from_value(json!({
            "name": "a", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/a"}},
        }))?;
        session.create_index(index).await?;
        session.commit("index").execute().await?;
        // the index's changes go to a delta, too large to embed in the snapshot
        let mut session = repo.writable_session("main").await?;
        for i in 0..1_000 {
            session
                .update_group(&path(&format!("/g{i:04}")), group(&json!({"a": -i})))
                .await?;
        }
        let tip = session.commit("updates").execute().await?;

        let am = repo.asset_manager();
        let snap = am.fetch_snapshot_v3(&tip).await?;
        let btree = snap.btree(0).expect("the index");
        let [delta] = btree.deltas.as_slice() else {
            panic!("one delta expected, got {}", btree.deltas.len());
        };
        assert!(delta.tree.height >= 1, "{}", delta.tree.height);
        let walked =
            walk_tree(am, TreeSel::Delta { index: 0, delta: 0 }, &delta.tree).await?;
        assert!(!walked.leaves.is_empty());

        recorder.take_requests();
        let marked = mark(&cold_manager(&storage), vec![tip], true, limits()).await?;
        let gets = page_gets(&recorder);
        assert!(walked.leaves.iter().all(|leaf| marked.pages.contains(leaf)));
        assert!(!gets.iter().any(|path| {
            walked.leaves.iter().any(|leaf| *path == PageDir::IndexDelta.path(leaf))
        }));
        let delta_gets =
            gets.iter().filter(|path| path.starts_with(INDEX_DELTA_DIR)).count() as u64;
        assert_eq!(delta_gets, delta.tree.object_count - walked.leaves.len() as u64);
        Ok(())
    }

    #[tokio_test]
    async fn a_missing_or_malformed_page_fails_the_mark() -> TestResult {
        let (storage, _) = recorded_storage().await;
        let (repo, first, _) = repo(&storage).await?;
        let am = repo.asset_manager();
        let snap = am.fetch_snapshot_v3(&first).await?;
        let walked = walk_tree(am, TreeSel::ChunkRefs, &snap.data.chunk_refs).await?;
        let leaf = PageDir::ChunkRefs.path(&walked.leaves[0]);
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);

        storage
            .put_object(
                &ctx,
                &leaf,
                Bytes::from_static(b"not a page"),
                None,
                Vec::new(),
                WriteHint::NewObject,
            )
            .await?;
        let cold = cold_manager(&storage);
        assert!(mark(&cold, vec![first.clone()], true, limits()).await.is_err());
        // the leaf is not read when no chunk will be deleted
        assert!(mark(&cold, vec![first.clone()], false, limits()).await.is_ok());

        let key =
            leaf.strip_prefix("chunk-refs/").expect("a chunk-refs page").to_string();
        storage.delete_batch(&ctx, CHUNK_REFS_DIR, vec![(key, 0)]).await?;
        let cold = cold_manager(&storage);
        assert!(mark(&cold, vec![first], true, limits()).await.is_err());
        Ok(())
    }

    #[test]
    fn retained_chunks_are_kept_per_writer() {
        let (a, b) = (WriterId([1; 16]), WriterId([2; 16]));
        let far = u64::from(u32::MAX) + 5;
        let mut retained = RetainedChunks::default();
        assert_eq!(retained.len(), 0);
        assert!(!retained.contains(&a, 0));
        for seq in [0, 1, 1, 7, far] {
            retained.insert(&a, seq);
        }
        retained.insert(&b, 1);
        assert_eq!(retained.len(), 5);
        assert!(retained.contains(&a, 7) && retained.contains(&a, far));
        assert!(retained.contains(&b, 1));
        assert!(!retained.contains(&b, 7) && !retained.contains(&a, 2));
    }
}
