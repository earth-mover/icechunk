//! M7: the current version references only objects that exist.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::Context as _;
use futures::TryStreamExt as _;
use icechunk::{
    Repository,
    format::{
        CHUNKS_FILE_PATH, SnapshotId,
        manifest::ChunkPayload,
        v3::{
            ids::{CHUNKS_DIR, chunk_name, fanout_path, snapshot_path},
            page::{IndexData, LeafOrInternal, ObjectKind, PageId, TreeRootData},
            refs::StoredChunk,
            repo_info::{RepoInfoData, snapshot_id_of},
        },
    },
    ic3::{
        pages::PageDir,
        snapshot::{SnapshotV3, TreeSel},
        tree::TreeReader,
    },
    repository::RepositoryError,
    storage::{StorageContext, StorageErrorKind},
};

use crate::oracle::{Verdict, Violation, Warning, gc_cutoff::missing_after_gc_cutoff};

/// M7: the pages of the current version's snapshot and ops trees exist, and so
/// do every snapshot entry's snapshot object, the pages of its trees and the
/// chunks their refs name. Each missing object is reported once. The missing
/// objects a commit wrote itself ([`missing_own_objects`]), of a commit that a
/// GC's cutoff came after, are no violation: they go to the commit's
/// [`Warning::GcCutoffAfterSessionStart`] in `verdict`. `Err` if the current
/// version can't be read, or an object can't be opened for a reason other than
/// its absence.
pub async fn check_current_objects(
    repo: &Repository,
    verdict: &mut Verdict,
) -> anyhow::Result<()> {
    let info =
        repo.asset_manager().fetch_current_repo_info_v3().await.map_err(|err| {
            anyhow::anyhow!("reading the current version: {}", err.kind())
        })?;
    let mut walk = ObjectWalk::new(repo);
    let catalog = walk.catalog_keys(&info.data).await?;
    let missing_catalog: Vec<&String> =
        catalog.iter().filter(|key| !walk.found(key)).collect();
    if !missing_catalog.is_empty() {
        // The snapshot entries can't all be read.
        for key in missing_catalog {
            verdict.violations.push(Violation::DanglingReference {
                detail: format!(
                    "the current version {} references the missing {key}",
                    info.n
                ),
            });
        }
        return Ok(());
    }
    let ids = snapshot_ids(repo, &info.data).await?;
    let mut missing: Vec<(SnapshotId, Vec<String>)> = Vec::new();
    for id in ids {
        match walk.reach(&id).await {
            Ok(reach) => {
                let keys: Vec<String> =
                    reach.into_keys().filter(|key| !walk.found(key)).collect();
                if !keys.is_empty() {
                    missing.push((id, keys));
                }
            }
            Err(err) => verdict.violations.push(Violation::DanglingReference {
                detail: format!("reading the objects of the snapshot {id}: {err:#}"),
            }),
        }
    }
    // A warned commit's own objects stay excused in the later snapshots that
    // inherit them.
    let mut excused: HashMap<String, SnapshotId> = HashMap::new();
    for (id, _) in &missing {
        if is_warned(&verdict.warnings, id) {
            for key in walk.own_objects(id).await? {
                excused.entry(key).or_insert_with(|| id.clone());
            }
        }
    }
    let mut reported: HashSet<String> = HashSet::new();
    for (id, keys) in missing {
        for key in keys {
            if let Some(warned) = excused.get(&key)
                && missing_after_gc_cutoff(
                    &mut verdict.warnings,
                    &warned.to_string(),
                    &key,
                )
            {
                continue;
            }
            if reported.insert(key.clone()) {
                verdict.violations.push(Violation::DanglingReference {
                    detail: format!(
                        "the current version's snapshot {id} references the missing {key}"
                    ),
                });
            }
        }
    }
    Ok(())
}

/// Where a read of a chunk of a snapshot found an object missing.
#[derive(Debug)]
pub enum ReadMiss {
    /// The chunk itself, at this key.
    Chunk(String),
    /// The snapshot object or a page on the way to the chunk.
    Page,
}

/// The missing objects that `miss` may name and that the commit that made
/// `snapshot` wrote, sorted: its snapshot object, and the pages and chunks it
/// reaches that its parent doesn't (copy-on-write commits share every other
/// page and chunk with the parent). When the parent's walk is incomplete, only
/// the snapshot object is the commit's own. Empty if `miss` may name an object
/// the commit didn't write: a missing page is any of the snapshot's missing pages.
pub async fn missing_own_objects(
    repo: &Repository,
    snapshot: &SnapshotId,
    miss: &ReadMiss,
) -> anyhow::Result<Vec<String>> {
    let mut walk = ObjectWalk::new(repo);
    let own = walk.own_objects(snapshot).await?;
    let mut candidates = match miss {
        ReadMiss::Chunk(key) => {
            if walk.exists(key).await? {
                Vec::new()
            } else {
                vec![key.clone()]
            }
        }
        ReadMiss::Page => {
            let pages = walk.reach(snapshot).await?.pages;
            pages.into_iter().filter(|key| !walk.found(key)).collect()
        }
    };
    if candidates.iter().any(|key| !own.contains(key)) {
        return Ok(Vec::new());
    }
    candidates.sort();
    Ok(candidates)
}

/// The key of the chunk object `payload` names; `None` for an inline or
/// virtual chunk.
pub fn payload_key(payload: &ChunkPayload) -> Option<String> {
    match payload {
        ChunkPayload::Native(chunk) => {
            Some(chunk_key(StoredChunk::Native { writer: &chunk.writer, seq: chunk.seq }))
        }
        ChunkPayload::Ref(chunk) => Some(chunk_key(StoredChunk::V2(chunk.id.clone()))),
        _ => None,
    }
}

fn is_warned(warnings: &[Warning], snapshot: &SnapshotId) -> bool {
    let snapshot = snapshot.to_string();
    warnings.iter().any(|warning| {
        matches!(warning, Warning::GcCutoffAfterSessionStart { snapshot: Some(warned), .. }
            if *warned == snapshot)
    })
}

/// The ids of the snapshot entries of `info`: its own, then its snapshot tree's.
async fn snapshot_ids(
    repo: &Repository,
    info: &RepoInfoData,
) -> anyhow::Result<Vec<SnapshotId>> {
    let failed = |err: RepositoryError| {
        anyhow::anyhow!("reading the current version's snapshot entries: {}", err.kind())
    };
    let mut ids: Vec<SnapshotId> = info.snapshots.keys().cloned().collect();
    let reader = TreeReader::for_repo_info(
        Arc::clone(repo.asset_manager()),
        &info.snapshot_tree,
        &info.ops_tree,
    );
    let mut leaves =
        std::pin::pin!(reader.scan(TreeSel::CatalogSnapshots, Vec::new(), None));
    while let Some((leaf, range)) = leaves.try_next().await.map_err(failed)? {
        for key in leaf.keys_in(range).map_err(failed)? {
            let id = snapshot_id_of(&key).map_err(|err| {
                anyhow::anyhow!("a malformed snapshot entry key: {err}")
            })?;
            ids.push(id);
        }
    }
    Ok(ids)
}

/// A page of a tree, to visit.
struct PageJob {
    dir: PageDir,
    /// 0 is a leaf.
    level: u8,
    leaf_kind: ObjectKind,
    id: PageId,
}

/// Only node and chunk-refs leaves hold chunk refs.
fn holds_refs(leaf_kind: ObjectKind) -> bool {
    matches!(leaf_kind, ObjectKind::NodeLeaf | ObjectKind::ChunkRefsLeaf)
}

fn chunk_key(chunk: StoredChunk<'_>) -> String {
    match chunk {
        StoredChunk::Native { writer, seq } => {
            fanout_path(CHUNKS_DIR, &chunk_name(writer, seq))
        }
        StoredChunk::V2(id) => format!("{CHUNKS_FILE_PATH}/{id}"),
    }
}

/// The objects a snapshot reaches.
struct Reach {
    /// Its snapshot object, then the pages of its trees.
    pages: Vec<String>,
    /// The chunks their refs name, each once.
    chunks: Vec<String>,
}

impl Reach {
    fn into_keys(self) -> impl Iterator<Item = String> {
        self.pages.into_iter().chain(self.chunks)
    }
}

/// Walks the objects of snapshots, opening each object once.
struct ObjectWalk<'a> {
    repo: &'a Repository,
    exists: HashMap<String, bool>,
}

impl<'a> ObjectWalk<'a> {
    fn new(repo: &'a Repository) -> Self {
        Self { repo, exists: HashMap::new() }
    }

    /// Whether the walk found `key`, which it opened.
    fn found(&self, key: &str) -> bool {
        self.exists.get(key).copied().unwrap_or(true)
    }

    async fn exists(&mut self, key: &str) -> anyhow::Result<bool> {
        if let Some(found) = self.exists.get(key) {
            return Ok(*found);
        }
        let found = object_exists(self.repo, key).await?;
        self.exists.insert(key.to_owned(), found);
        Ok(found)
    }

    /// The keys of the pages of the snapshot and ops trees of `info`.
    async fn catalog_keys(&mut self, info: &RepoInfoData) -> anyhow::Result<Vec<String>> {
        let mut keys = Vec::new();
        for (tree, root) in [
            (TreeSel::CatalogSnapshots, &info.snapshot_tree),
            (TreeSel::CatalogOps, &info.ops_tree),
        ] {
            self.tree(tree, root, &mut keys, &mut Vec::new()).await?;
        }
        Ok(keys)
    }

    /// The objects `snapshot` reaches. The walk doesn't go below a missing
    /// object. `Err` if an object that exists can't be read.
    async fn reach(&mut self, snapshot: &SnapshotId) -> anyhow::Result<Reach> {
        let key = snapshot_path(snapshot);
        let mut pages = vec![key.clone()];
        if !self.exists(&key).await? {
            return Ok(Reach { pages, chunks: Vec::new() });
        }
        let snap = self.snapshot(snapshot).await?;
        let mut named = Vec::new();
        for (tree, root) in trees(&snap)? {
            self.tree(tree, root, &mut pages, &mut named).await?;
        }
        let mut chunks = Vec::new();
        let mut seen = HashSet::new();
        for key in named {
            if seen.insert(key.clone()) {
                self.exists(&key).await?;
                chunks.push(key);
            }
        }
        Ok(Reach { pages, chunks })
    }

    /// The keys [`Self::reach`] finds for `snapshot` and not for its parent, its
    /// snapshot object always among them. Only the snapshot object if the
    /// parent's reach is incomplete, a missing page or snapshot object or a
    /// read error cutting it short: what else the commit wrote is then unknown.
    async fn own_objects(
        &mut self,
        snapshot: &SnapshotId,
    ) -> anyhow::Result<HashSet<String>> {
        let reached = self.reach(snapshot).await?.into_keys();
        let key = snapshot_path(snapshot);
        let parent = if self.found(&key) {
            self.snapshot(snapshot).await?.data.parent_id.clone()
        } else {
            None
        };
        let inherited: HashSet<String> = match parent {
            Some(parent) => match self.reach(&parent).await {
                // A missing chunk hides nothing; a missing page or snapshot
                // object hides what is below it.
                Ok(reach) if reach.pages.iter().any(|page| !self.found(page)) => {
                    return Ok(HashSet::from([key]));
                }
                Ok(reach) => reach.into_keys().collect(),
                Err(_) => return Ok(HashSet::from([key])),
            },
            None => HashSet::new(),
        };
        Ok(reached
            .filter(|reached| *reached == key || !inherited.contains(reached))
            .collect())
    }

    async fn snapshot(&self, snapshot: &SnapshotId) -> anyhow::Result<Arc<SnapshotV3>> {
        self.repo.asset_manager().fetch_snapshot_v3(snapshot).await.map_err(|err| {
            anyhow::anyhow!("reading the snapshot {snapshot}: {}", err.kind())
        })
    }

    /// Adds the keys of the pages of the tree `tree` rooted at `root` to `keys`,
    /// and those of the chunks its leaves name to `chunks`.
    async fn tree(
        &mut self,
        tree: TreeSel,
        root: &TreeRootData,
        keys: &mut Vec<String>,
        chunks: &mut Vec<String>,
    ) -> anyhow::Result<()> {
        let (dir, leaf_kind) = (tree.dir(), tree.leaf_kind());
        let mut pending = Vec::new();
        match &root.root {
            LeafOrInternal::Leaf(entries) => {
                if holds_refs(leaf_kind) {
                    entries.for_each_stored_chunk(|chunk| chunks.push(chunk_key(chunk)));
                }
            }
            LeafOrInternal::Internal { level, children } => {
                let level = level.checked_sub(1).with_context(|| {
                    format!(
                        "the root of the {tree:?} tree is an internal page at level 0"
                    )
                })?;
                pending.extend(children.iter().map(|child| PageJob {
                    dir,
                    level,
                    leaf_kind,
                    id: child.id.clone(),
                }));
            }
        }
        while let Some(job) = pending.pop() {
            let key = job.dir.path(&job.id);
            keys.push(key.clone());
            if !self.exists(&key).await? || (job.level == 0 && !holds_refs(job.leaf_kind))
            {
                continue;
            }
            let kind = if job.level == 0 { job.leaf_kind } else { ObjectKind::Internal };
            let page = self
                .repo
                .asset_manager()
                .fetch_ic3_page(job.dir, kind, &job.id)
                .await
                .map_err(|err| anyhow::anyhow!("reading {key}: {}", err.kind()))?;
            let malformed = |err| anyhow::anyhow!("reading {key}: {err}");
            if job.level == 0 {
                page.for_each_stored_chunk(|chunk| chunks.push(chunk_key(chunk)))
                    .map_err(malformed)?;
            } else {
                let level = job.level - 1;
                pending.extend(page.child_ids().map_err(malformed)?.map(|id| PageJob {
                    level,
                    id,
                    ..job
                }));
            }
        }
        Ok(())
    }
}

/// The trees of `snap`: nodes, chunk refs, and each index's base and deltas.
fn trees(snap: &SnapshotV3) -> anyhow::Result<Vec<(TreeSel, &TreeRootData)>> {
    let data = &snap.data;
    let mut trees =
        vec![(TreeSel::Nodes, &data.nodes), (TreeSel::ChunkRefs, &data.chunk_refs)];
    for (index, entry) in data.indexes.iter().enumerate() {
        let IndexData::BTree(btree) = &entry.data else {
            anyhow::bail!("the snapshot {} has an index this client can't read", data.id);
        };
        trees.push((TreeSel::Index(index), &btree.tree));
        trees.extend(
            btree
                .deltas
                .iter()
                .enumerate()
                .map(|(delta, d)| (TreeSel::Delta { index, delta }, &d.tree)),
        );
    }
    Ok(trees)
}

/// Whether the object exists, by a fresh open of its name: a directory
/// listing may be stale on a network filesystem.
pub async fn object_exists(repo: &Repository, key: &str) -> anyhow::Result<bool> {
    let ctx = StorageContext::unattributed(repo.storage_settings());
    // `object_store` rejects empty ranges; these files are never empty.
    match repo.storage().get_object_range(&ctx, key, Some(&(0..1))).await {
        Ok(_) => Ok(true),
        Err(err) if matches!(err.kind(), StorageErrorKind::ObjectNotFound) => Ok(false),
        Err(err) => Err(anyhow::anyhow!("opening {key}: {}", err.kind())),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{fs, time::Duration};

    use bytes::Bytes;
    use chrono::Utc;
    use icechunk::{
        RepositoryConfig,
        config::Ic3Config,
        format::{
            ChunkIndices, Path,
            manifest::ChunkPayload,
            snapshot::ArrayShape,
            v3::ids::{
                CATALOG_OPS_DIR, CATALOG_SNAPSHOTS_DIR, CHUNK_REFS_DIR, NODES_DIR,
                SNAPSHOTS_DIR,
            },
        },
        repository::VersionInfo,
    };
    use uuid::Uuid;

    use super::*;
    use crate::{
        layout::RunRoot,
        log::OpResult,
        repo_mode::{
            array_path_on_branch, array_path_on_main, collect_garbage, expire_snapshots,
            open_repo, repository_config,
            tests::{files_under, repo_root, repo_worker, who},
        },
    };

    /// The key of the native chunk [0] of `array` at `snapshot`.
    pub(crate) async fn chunk_key_at(
        repo: &Repository,
        snapshot: &str,
        array: &Path,
    ) -> String {
        let id = SnapshotId::try_from(snapshot).unwrap();
        let session = repo.readonly_session(&VersionInfo::SnapshotId(id)).await.unwrap();
        match session.get_chunk_ref(array, &ChunkIndices(vec![0])).await.unwrap() {
            Some(ChunkPayload::Native(chunk)) => {
                fanout_path(CHUNKS_DIR, &chunk_name(&chunk.writer, chunk.seq))
            }
            other => panic!("expected a native chunk, got {other:?}"),
        }
    }

    async fn check(repo: &Repository, verdict: &mut Verdict) {
        check_current_objects(repo, verdict).await.unwrap();
    }

    /// A repository whose trees and catalog spill into pages: `/big` with 200
    /// chunks, each an object, then a commit that rewrites chunk [0], with
    /// enough arrays to fill several node pages, and enough commits on another
    /// branch to fill several catalog pages. The snapshots of the two commits.
    async fn paged_repo() -> (tempfile::TempDir, RunRoot, Repository, [SnapshotId; 2]) {
        let (dir, root, config) = repo_root().await;
        let small_pages = Ic3Config {
            in_record_refs_max_bytes: Some(256),
            node_leaf_target_bytes: Some(256),
            chunk_refs_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(1 << 10),
            catalog_snapshots_low_bytes: Some(0),
            catalog_snapshots_high_bytes: Some(1),
            catalog_ops_low_bytes: Some(0),
            catalog_ops_high_bytes: Some(1),
            catalog_snapshot_leaf_target_bytes: Some(256),
            catalog_ops_leaf_target_bytes: Some(256),
            catalog_internal_target_bytes: Some(256),
            catalog_root_budget_bytes: Some(256),
            ..Ic3Config::default()
        };
        // Not `reopen`: it keeps the asset manager, whose IC3 settings the
        // catalog uses.
        let storage = crate::storage_mode::storage(&root, &config, None).await.unwrap();
        let repo = Repository::open(storage)
            .config(repository_config(&config).merge(RepositoryConfig {
                ic3: Some(small_pages),
                // Every chunk an object, to delete.
                inline_chunk_threshold_bytes: Some(0),
                ..RepositoryConfig::default()
            }))
            .execute()
            .await
            .unwrap();
        let metadata = Bytes::from_static(
            br#"{"attributes":{},"node_type":"array","zarr_format":3}"#,
        );
        let big = Path::new("/big").unwrap();
        let rows: u32 = 200;
        let mut snapshots = Vec::new();
        for commit in 0..2 {
            let mut session = repo.writable_session("main").await.unwrap();
            if commit == 0 {
                let shape = ArrayShape::new([(u64::from(rows), rows)]).unwrap();
                session
                    .add_array(big.clone(), shape, None, metadata.clone())
                    .await
                    .unwrap();
                for array in 0..30 {
                    let path = Path::new(&format!("/array-{array}")).unwrap();
                    let shape = ArrayShape::new([(1, 1)]).unwrap();
                    session.add_array(path, shape, None, metadata.clone()).await.unwrap();
                }
            }
            // The second commit rewrites one chunk, so it shares most pages.
            for row in 0..if commit == 0 { rows } else { 1 } {
                let index = ChunkIndices(vec![row]);
                let payload = session.get_chunk_writer(&big, &index).unwrap()(
                    Bytes::from(format!("{commit}.{row}")),
                )
                .await
                .unwrap();
                session.set_chunk_ref(big.clone(), index, Some(payload)).await.unwrap();
            }
            snapshots.push(
                session.commit(format!("commit {commit}")).execute().await.unwrap(),
            );
        }
        // Commits on another branch, to fill the catalog.
        repo.create_branch("side", &snapshots[1]).await.unwrap();
        let side = Path::new("/array-0").unwrap();
        for commit in 0..12 {
            let mut session = repo.writable_session("side").await.unwrap();
            let index = ChunkIndices(vec![0]);
            let payload = session.get_chunk_writer(&side, &index).unwrap()(Bytes::from(
                format!("side.{commit}"),
            ))
            .await
            .unwrap();
            session.set_chunk_ref(side.clone(), index, Some(payload)).await.unwrap();
            session.commit(format!("side {commit}")).execute().await.unwrap();
        }
        let [first, second] = snapshots.try_into().unwrap();
        (dir, root, repo, [first, second])
    }

    /// The keys of the catalog pages the current version references.
    async fn current_catalog_pages(repo: &Repository) -> Vec<String> {
        let info = repo.asset_manager().fetch_current_repo_info_v3().await.unwrap();
        let mut keys = ObjectWalk::new(repo).catalog_keys(&info.data).await.unwrap();
        keys.sort();
        keys
    }

    /// The key of the file holding `bytes` among the chunks.
    fn chunk_holding(storage: &std::path::Path, bytes: &[u8]) -> String {
        files_under(storage, CHUNKS_DIR)
            .into_iter()
            .find(|key| fs::read(storage.join(key)).unwrap() == bytes)
            .unwrap()
    }

    /// Runs M7 with `keys` deleted, then puts them back.
    async fn check_without(
        repo: &Repository,
        storage: &std::path::Path,
        keys: &[String],
        verdict: &mut Verdict,
    ) -> anyhow::Result<()> {
        let saved: Vec<_> = keys
            .iter()
            .map(|key| {
                let path = storage.join(key);
                let bytes = fs::read(&path).unwrap();
                fs::remove_file(&path).unwrap();
                (path, bytes)
            })
            .collect();
        let result = check_current_objects(repo, verdict).await;
        for (path, bytes) in saved {
            fs::write(path, bytes).unwrap();
        }
        result
    }

    /// M7 on trees and a catalog that spill into pages: a missing snapshot
    /// object, node page, chunk-refs page, catalog page or chunk is reported
    /// once, however many snapshots reach it.
    #[tokio::test]
    async fn objects_the_current_version_references_must_exist() {
        let (_dir, root, repo, _) = paged_repo().await;
        let storage = root.storage();
        let mut verdict = Verdict::default();
        check(&repo, &mut verdict).await;
        assert_eq!(verdict.violations, []);

        let first = |dir: &str| {
            let mut keys = files_under(&storage, dir);
            keys.sort();
            keys.remove(0)
        };
        let catalog = current_catalog_pages(&repo).await;
        let catalog_page =
            |dir: &str| catalog.iter().find(|key| key.starts_with(dir)).unwrap().clone();
        // A chunk of the first commit's that the second keeps.
        let chunk = chunk_holding(&storage, b"0.5");
        for key in [
            first(SNAPSHOTS_DIR),
            first(NODES_DIR),
            first(CHUNK_REFS_DIR),
            catalog_page(CATALOG_SNAPSHOTS_DIR),
            catalog_page(CATALOG_OPS_DIR),
            chunk,
        ] {
            let mut verdict = Verdict::default();
            check_without(&repo, &storage, std::slice::from_ref(&key), &mut verdict)
                .await
                .unwrap();
            assert!(
                matches!(&verdict.violations[..], [Violation::DanglingReference { detail }]
                    if detail.contains(&key)),
                "{key}: {verdict:?}"
            );
        }
    }

    /// M7 with a catalog page missing reports only that page: the snapshot
    /// entries can't all be read, so it walks no snapshot.
    #[tokio::test]
    async fn a_missing_catalog_page_stops_the_walk() {
        let (_dir, root, repo, _) = paged_repo().await;
        let storage = root.storage();
        let page = current_catalog_pages(&repo).await.remove(0);
        let chunk = chunk_holding(&storage, b"0.5");
        let mut verdict = Verdict::default();
        check_without(&repo, &storage, &[page.clone(), chunk], &mut verdict)
            .await
            .unwrap();
        assert!(
            matches!(&verdict.violations[..], [Violation::DanglingReference { detail }]
                if detail.contains(&page)),
            "{verdict:?}"
        );
    }

    /// A read of a commit's snapshot that found an object missing names only
    /// the commit's own missing objects, and nothing when an object it may
    /// have found missing came from the parent.
    #[tokio::test]
    async fn a_read_miss_names_only_the_commits_own_objects() {
        let (_dir, root, repo, [first, second]) = paged_repo().await;
        let storage = root.storage();
        let mut walk = ObjectWalk::new(&repo);
        let own = walk.own_objects(&second).await.unwrap();
        let inherited_pages: Vec<String> = walk
            .reach(&first)
            .await
            .unwrap()
            .pages
            .into_iter()
            .filter(|key| key.starts_with(CHUNK_REFS_DIR) && !own.contains(key))
            .collect();
        let own_page =
            own.iter().find(|key| key.starts_with(CHUNK_REFS_DIR)).unwrap().clone();
        let own_chunk = chunk_holding(&storage, b"1.0");
        let inherited_chunk = chunk_holding(&storage, b"0.5");

        let cases = [
            (
                vec![own_chunk.clone()],
                ReadMiss::Chunk(own_chunk.clone()),
                vec![own_chunk.clone()],
            ),
            (vec![inherited_chunk.clone()], ReadMiss::Chunk(inherited_chunk), vec![]),
            (vec![own_page.clone()], ReadMiss::Page, vec![own_page.clone()]),
            (vec![own_chunk.clone(), inherited_pages[0].clone()], ReadMiss::Page, vec![]),
        ];
        for (deleted, miss, expected) in cases {
            let saved: Vec<_> = deleted
                .iter()
                .map(|key| {
                    let path = storage.join(key);
                    let bytes = fs::read(&path).unwrap();
                    fs::remove_file(&path).unwrap();
                    (path, bytes)
                })
                .collect();
            let named = missing_own_objects(&repo, &second, &miss).await.unwrap();
            for (path, bytes) in saved {
                fs::write(path, bytes).unwrap();
            }
            assert_eq!(named, expected, "{deleted:?} {miss:?}");
        }
    }

    /// M7 after a GC whose cutoff came after a commit's start, as in a run on
    /// Lustre: that commit's missing snapshot object and chunk are part of its
    /// warning; another snapshot's missing chunk, or those of a commit that
    /// started after the cutoff, are violations.
    #[tokio::test]
    async fn objects_of_a_commit_a_gc_cutoff_came_after_are_warned() {
        use crate::oracle::gc_cutoff::{
            check_gc_cutoffs,
            tests::{CUTOFF_MS, incident},
        };
        let (_dir, root, config) = repo_root().await;
        let who = who("h", "0", 0);
        let mut worker = repo_worker(&root, &config, &who).await;
        assert!(worker.ensure_branch().await.unwrap());
        let mut snapshots = Vec::new();
        for _ in 0..2 {
            match worker.branch_commit().await.unwrap() {
                Some(OpResult::Ack { snapshot: Some(snapshot) }) => {
                    snapshots.push(snapshot);
                }
                other => panic!("expected an ack, got {other:?}"),
            }
        }
        let [first, second] = &snapshots[..] else { unreachable!() };
        let repo = open_repo(&root, &config, None).await.unwrap();
        let array = array_path_on_branch(&who.tag, &who.slot).unwrap();
        let snapshot_key = |id: &str| snapshot_path(&SnapshotId::try_from(id).unwrap());
        let first_chunk = chunk_key_at(&repo, first, &array).await;
        let second_chunk = chunk_key_at(&repo, second, &array).await;
        let storage = root.storage();
        let check = |intent_ms, missing: Vec<String>| {
            let (commit, gc) = (Uuid::new_v4(), Uuid::new_v4());
            let history = incident(commit, gc, first, intent_ms);
            let repo = &repo;
            let storage = &storage;
            async move {
                let saved: Vec<_> = missing
                    .iter()
                    .map(|key| {
                        let path = storage.join(key);
                        let bytes = fs::read(&path).unwrap();
                        fs::remove_file(&path).unwrap();
                        (path, bytes)
                    })
                    .collect();
                let mut verdict = Verdict::default();
                check_gc_cutoffs(&history, &mut verdict);
                check(repo, &mut verdict).await;
                for (path, bytes) in saved {
                    fs::write(path, bytes).unwrap();
                }
                verdict
            }
        };

        for excused in [snapshot_key(first), first_chunk.clone()] {
            let verdict =
                check(973_998, vec![excused.clone(), second_chunk.clone()]).await;
            assert!(
                matches!(&verdict.violations[..], [Violation::DanglingReference { detail }]
                    if detail.contains(&second_chunk)),
                "{verdict:?}"
            );
            assert!(
                matches!(&verdict.warnings[..], [Warning::GcCutoffAfterSessionStart { missing, .. }]
                    if *missing == [excused.clone()]),
                "{verdict:?}"
            );
        }

        let verdict = check(CUTOFF_MS + 1, vec![first_chunk, second_chunk]).await;
        assert_eq!(verdict.warnings, []);
        assert_eq!(verdict.violations.len(), 2, "{verdict:?}");
    }

    /// M7 with two chained warned commits: P, whose own chunk-refs page is
    /// missing, and its child W. P's reach stops at that page, so which of the
    /// objects under W's copy of it W wrote is unknown: an older commit's
    /// missing chunk there is a violation.
    #[tokio::test]
    async fn a_parent_missing_a_page_leaves_its_childs_own_objects_unknown() {
        let (_dir, root, repo, [_, p]) = paged_repo().await;
        let storage = root.storage();
        let big = Path::new("/big").unwrap();
        let mut session = repo.writable_session("main").await.unwrap();
        let index = ChunkIndices(vec![1]);
        let payload = session.get_chunk_writer(&big, &index).unwrap()(Bytes::from("2.1"))
            .await
            .unwrap();
        session.set_chunk_ref(big, index, Some(payload)).await.unwrap();
        let w = session.commit("commit 2").execute().await.unwrap();

        let own_page = ObjectWalk::new(&repo)
            .own_objects(&p)
            .await
            .unwrap()
            .into_iter()
            .find(|key| key.starts_with(CHUNK_REFS_DIR))
            .unwrap();
        // Written by the first commit, under the page W rewrote.
        let older_chunk = chunk_holding(&storage, b"0.2");
        let warned = |snapshot: &SnapshotId| Warning::GcCutoffAfterSessionStart {
            id: Uuid::new_v4(),
            snapshot: Some(snapshot.to_string()),
            intent_ms: 1,
            outcome_ms: None,
            gc: Uuid::new_v4(),
            gc_intent_ms: 2,
            cutoff_ms: 3,
            missing: Vec::new(),
        };
        let deleted: Vec<_> = [&own_page, &older_chunk]
            .into_iter()
            .map(|key| {
                let path = storage.join(key);
                let bytes = fs::read(&path).unwrap();
                fs::remove_file(&path).unwrap();
                (path, bytes)
            })
            .collect();
        let mut verdict =
            Verdict { warnings: vec![warned(&p), warned(&w)], ..Verdict::default() };
        check(&repo, &mut verdict).await;
        let miss = ReadMiss::Chunk(older_chunk.clone());
        let named = missing_own_objects(&repo, &w, &miss).await.unwrap();
        for (path, bytes) in deleted {
            fs::write(path, bytes).unwrap();
        }
        assert!(
            matches!(&verdict.violations[..], [Violation::DanglingReference { detail }]
                if detail.contains(&older_chunk)),
            "{verdict:?}"
        );
        assert!(
            matches!(verdict.warnings.as_slice(),
                [Warning::GcCutoffAfterSessionStart { missing, .. }, ..]
                if *missing == [own_page.clone()]),
            "{verdict:?}"
        );
        assert_eq!(named, Vec::<String>::new());
    }

    /// M7 after a GC whose cutoff came after a main commit's start: its missing
    /// chunk is excused too in another worker's later main commit, which
    /// inherits it.
    #[tokio::test]
    async fn an_inherited_object_of_a_commit_a_gc_cutoff_came_after_is_warned() {
        use crate::oracle::gc_cutoff::{check_gc_cutoffs, tests::incident};
        let (_dir, root, config) = repo_root().await;
        let (a, b) = (who("h", "0", 0), who("h", "1", 0));
        let mut snapshots = Vec::new();
        for who in [&a, &b] {
            let mut worker = repo_worker(&root, &config, who).await;
            match worker.main_commit().await.unwrap() {
                Some(OpResult::Ack { snapshot: Some(snapshot) }) => {
                    snapshots.push(snapshot);
                }
                other => panic!("expected an ack, got {other:?}"),
            }
        }
        let first = &snapshots[0];
        let repo = open_repo(&root, &config, None).await.unwrap();
        let array = array_path_on_main(&a.tag, &a.slot).unwrap();
        let chunk = chunk_key_at(&repo, first, &array).await;
        assert_eq!(chunk_key_at(&repo, &snapshots[1], &array).await, chunk);
        fs::remove_file(root.storage().join(&chunk)).unwrap();

        let history = incident(Uuid::new_v4(), Uuid::new_v4(), first, 973_998);
        let mut verdict = Verdict::default();
        check_gc_cutoffs(&history, &mut verdict);
        check(&repo, &mut verdict).await;
        assert_eq!(verdict.violations, []);
        assert!(
            matches!(&verdict.warnings[..], [Warning::GcCutoffAfterSessionStart { missing, .. }]
                if *missing == [chunk.clone()]),
            "{verdict:?}"
        );
    }

    /// M7 through the workload: after a branch deletion or an expiration, GC
    /// deletes only what the current version no longer references.
    #[tokio::test]
    async fn gc_after_a_deletion_or_an_expiration_leaves_nothing_dangling() {
        for expiration in [false, true] {
            let (_dir, root, config) = repo_root().await;
            let mut worker = repo_worker(&root, &config, &who("h", "0", 0)).await;
            assert!(worker.ensure_branch().await.unwrap());
            for _ in 0..2 {
                assert!(matches!(
                    worker.branch_commit().await.unwrap(),
                    Some(OpResult::Ack { .. })
                ));
            }
            let repo = open_repo(&root, &config, None).await.unwrap();
            if expiration {
                // Releases the first branch commit, which no ref points at.
                tokio::time::sleep(Duration::from_millis(5)).await;
                let older_than_ms = crate::log::now_ms();
                expire_snapshots(&repo, &config, older_than_ms).await.unwrap();
            } else {
                assert!(matches!(
                    worker.delete_branch().await.unwrap(),
                    OpResult::Ack { .. }
                ));
            }
            let repo = open_repo(&root, &config, None).await.unwrap();
            let snapshots = files_under(&root.storage(), SNAPSHOTS_DIR).len();
            collect_garbage(&repo, &config, Utc::now()).await.unwrap();
            let left = files_under(&root.storage(), SNAPSHOTS_DIR).len();
            assert!(left < snapshots, "expiration: {expiration}: GC deleted nothing");
            let mut verdict = Verdict::default();
            check(&repo, &mut verdict).await;
            assert_eq!(verdict.violations, [], "expiration: {expiration}");
        }
    }
}
