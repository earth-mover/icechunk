//! Requests of spec version 3 operations: repo-info round trips (format design
//! §10.1) and the leaf fetches a scan keeps in flight (§9.1).

use std::{
    ops::Range,
    pin::{Pin, pin},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{Stream, TryStreamExt as _};
use icechunk_macros::tokio_test;
use tokio::sync::RwLock;

use crate::{
    Repository, RepositoryConfig, Storage, StorageError,
    config::Ic3Config,
    format::{
        ChunkIndices, OVERWRITTEN_FILES_PATH, Path,
        format_constants::SpecVersionBin,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, DimensionName},
        v3::ids::{CHUNK_REFS_DIR, REPO_D_DIR},
    },
    ic3::{snapshot::TreeSel, tree::TreeReader},
    new_in_memory_storage,
    repository::{MergeOptions, VersionInfo},
    storage::{
        self, DeleteObjectsResult, GetModifiedResult, ListInfo, PutCondition,
        StorageContext, StorageResult, VersionedUpdateResult, WriteHint,
        intercepting::{Intercept, InterceptingStorage},
    },
};

type Backend<'a> = &'a (dyn Storage + Send + Sync);

/// Records the repo-info requests in order, holds `repo.d/` deletes while
/// `deletes` is write-locked, and counts the page reads in flight, each delayed
/// by `read_delay_ms`.
#[derive(Debug, Default)]
struct Recorder {
    repo_info: Mutex<Vec<&'static str>>,
    deletes: RwLock<()>,
    read_delay_ms: AtomicU64,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    reads: AtomicUsize,
    chunk_refs_puts: AtomicUsize,
}

impl Recorder {
    fn record(&self, op: &'static str) {
        self.repo_info.lock().expect("poison lock").push(op);
    }

    /// The repo-info requests since the last call.
    fn take(&self) -> Vec<&'static str> {
        std::mem::take(&mut *self.repo_info.lock().expect("poison lock"))
    }

    fn reset_reads(&self) {
        self.max_in_flight.store(0, Ordering::SeqCst);
        self.reads.store(0, Ordering::SeqCst);
    }
}

#[async_trait]
impl Intercept for Recorder {
    async fn list_objects<'a>(
        &self,
        backend: Backend<'a>,
        ctx: &StorageContext<'_>,
        prefix: &str,
    ) -> StorageResult<futures::stream::BoxStream<'a, StorageResult<ListInfo<String>>>>
    {
        if prefix == format!("{REPO_D_DIR}/") {
            self.record("LIST");
        }
        backend.list_objects(ctx, prefix).await
    }

    async fn get_object_conditional(
        &self,
        backend: Backend<'_>,
        ctx: &StorageContext<'_>,
        path: &str,
        previous_version: Option<&storage::VersionInfo>,
    ) -> StorageResult<GetModifiedResult> {
        if path.starts_with(REPO_D_DIR) {
            self.record("GET");
        }
        backend.get_object_conditional(ctx, path, previous_version).await
    }

    async fn put_object(
        &self,
        backend: Backend<'_>,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        content_type: Option<&str>,
        metadata: Vec<(String, String)>,
        hint: WriteHint,
    ) -> StorageResult<()> {
        if path.starts_with(OVERWRITTEN_FILES_PATH) {
            self.record("PUT backup");
        }
        if path.starts_with(&format!("{CHUNK_REFS_DIR}/")) {
            self.chunk_refs_puts.fetch_add(1, Ordering::SeqCst);
        }
        backend.put_object(ctx, path, bytes, content_type, metadata, hint).await
    }

    async fn put_object_conditional(
        &self,
        backend: Backend<'_>,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        content_type: Option<&str>,
        metadata: Vec<(String, String)>,
        condition: PutCondition<'_>,
    ) -> StorageResult<VersionedUpdateResult> {
        if path.starts_with(REPO_D_DIR) {
            self.record("PUT");
        }
        backend
            .put_object_conditional(ctx, path, bytes, content_type, metadata, condition)
            .await
    }

    async fn delete_batch(
        &self,
        backend: Backend<'_>,
        ctx: &StorageContext<'_>,
        prefix: &str,
        batch: Vec<(String, u64)>,
    ) -> StorageResult<DeleteObjectsResult> {
        if prefix == REPO_D_DIR {
            let _held = self.deletes.read().await;
            self.record("DELETE");
        }
        backend.delete_batch(ctx, prefix, batch).await
    }

    async fn get_object_range(
        &self,
        backend: Backend<'_>,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>>
    {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        self.reads.fetch_add(1, Ordering::SeqCst);
        let delay = self.read_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        let res = backend.get_object_range(ctx, path, range).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        res
    }
}

async fn recorded_storage() -> (Arc<dyn Storage + Send + Sync>, Arc<Recorder>) {
    let backend = new_in_memory_storage().await.expect("in-memory storage");
    let recorder = Arc::new(Recorder::default());
    let storage: Arc<dyn Storage + Send + Sync> =
        InterceptingStorage::new(backend, Arc::clone(&recorder) as Arc<dyn Intercept>);
    (storage, recorder)
}

async fn create_v3(
    storage: &Arc<dyn Storage + Send + Sync>,
    ic3: Ic3Config,
) -> Result<Repository, Box<dyn std::error::Error>> {
    let config = RepositoryConfig { ic3: Some(ic3), ..RepositoryConfig::default() };
    Ok(Repository::create(Arc::clone(storage))
        .spec_version(SpecVersionBin::V3)
        .config(config)
        .execute()
        .await?)
}

fn path(p: &str) -> Path {
    Path::new(p).expect("valid path")
}

fn main_tip() -> VersionInfo {
    VersionInfo::BranchTipRef("main".to_string())
}

fn group_meta() -> Bytes {
    Bytes::from_static(br#"{"zarr_format": 3, "node_type": "group", "attributes": {}}"#)
}

/// Open and a read-only session: the open's LIST and GET, then the session's
/// LIST finds no newer version.
#[tokio_test]
async fn open_and_readonly_session_round_trips() -> Result<(), Box<dyn std::error::Error>>
{
    let (storage, recorder) = recorded_storage().await;
    create_v3(&storage, Ic3Config::default()).await?;
    recorder.take();

    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(recorder.take(), ["LIST", "GET"]);
    repo.readonly_session(&main_tip()).await?;
    assert_eq!(recorder.take(), ["LIST"]);
    Ok(())
}

/// A writable session lists `repo.d/` once; a commit lists for its base, backs
/// it up, creates the next version, lists again (R15) and returns before the
/// tidy-up DELETE, which runs in the background.
#[tokio_test]
async fn writable_session_and_commit_round_trips()
-> Result<(), Box<dyn std::error::Error>> {
    let (storage, recorder) = recorded_storage().await;
    create_v3(&storage, Ic3Config::default()).await?;
    let repo = Repository::open(Arc::clone(&storage)).execute().await?;
    recorder.take();

    let mut session = repo.writable_session("main").await?;
    assert_eq!(recorder.take(), ["LIST"]);

    session.add_group(path("/"), group_meta()).await?;
    let held = recorder.deletes.write().await;
    session.commit("first").execute().await?;
    assert_eq!(recorder.take(), ["LIST", "PUT backup", "PUT", "LIST"]);
    drop(held);

    let mut waited = 0;
    while recorder.take() != ["DELETE"] {
        assert!(waited < 500, "the tidy-up DELETE never ran");
        tokio::time::sleep(Duration::from_millis(10)).await;
        waited += 1;
    }
    Ok(())
}

fn array_meta(rows: u32) -> Bytes {
    serde_json::to_vec(&serde_json::json!({
        "zarr_format": 3, "node_type": "array", "shape": [rows, 1], "data_type": "int32",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, 1]}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
        "dimension_names": ["t", null],
    }))
    .expect("JSON")
    .into()
}

/// Listing the chunks of an array over many chunk-refs leaves keeps
/// `scan_read_ahead` leaf reads in flight, and lists every chunk.
#[tokio_test]
async fn scans_keep_their_window_of_leaf_reads_in_flight()
-> Result<(), Box<dyn std::error::Error>> {
    const ROWS: u32 = 8_000;
    for (scan_read_ahead, window) in [(None, 16), (Some(4), 4)] {
        let (storage, recorder) = recorded_storage().await;
        let ic3 = Ic3Config {
            in_record_refs_max_bytes: Some(256),
            chunk_refs_leaf_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(8 << 10),
            scan_read_ahead,
            ..Ic3Config::default()
        };
        let repo = create_v3(&storage, ic3).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group_meta()).await?;
        let shape = ArrayShape::new([(u64::from(ROWS), ROWS), (1, 1)]).expect("shape");
        let dims =
            Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified]);
        session.add_array(path("/a"), shape, dims, array_meta(ROWS)).await?;
        for i in 0..ROWS {
            let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
            session
                .set_chunk_ref(path("/a"), ChunkIndices(vec![i, 0]), Some(payload))
                .await?;
        }
        let snap = session.commit("refs").execute().await?;
        let tree =
            repo.asset_manager().fetch_snapshot_v3(&snap).await?.data.chunk_refs.clone();
        // only leaves to fetch, enough to fill the window a few times
        assert_eq!(tree.height, 1);
        assert!(tree.object_count >= 3 * window as u64, "{}", tree.object_count);

        // a new repository instance reads through cold caches
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let session = repo.readonly_session(&main_tip()).await?;
        session.get_node(&path("/a")).await?;
        recorder.read_delay_ms.store(20, Ordering::SeqCst);
        recorder.reset_reads();
        let mut listed: Vec<ChunkIndices> =
            session.chunk_coordinates(&path("/a")).await?.try_collect().await?;
        listed.sort();
        let all: Vec<_> = (0..ROWS).map(|i| ChunkIndices(vec![i, 0])).collect();
        assert_eq!(listed, all);
        assert_eq!(recorder.reads.load(Ordering::SeqCst) as u64, tree.object_count);
        assert_eq!(recorder.max_in_flight.load(Ordering::SeqCst), window);

        // the window refills while the reader holds a leaf without polling
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let snap = repo.readonly_session(&main_tip()).await?.snapshot_v3().await?;
        recorder.reset_reads();
        let reader = TreeReader::new(Arc::clone(repo.asset_manager()), &snap);
        let mut leaves = pin!(reader.scan(TreeSel::ChunkRefs, Vec::new(), None));
        leaves.try_next().await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(recorder.reads.load(Ordering::SeqCst), window + 1);
    }
    Ok(())
}

/// A merge of arrays the source created puts its well-filled chunk-refs leaves in the
/// target by id: it writes far fewer chunk-refs pages than the source's tree has.
#[tokio_test]
async fn merges_reuse_the_leaves_of_new_arrays() -> Result<(), Box<dyn std::error::Error>>
{
    const ROWS: u32 = 4_000;
    let (storage, recorder) = recorded_storage().await;
    let ic3 = Ic3Config {
        chunk_refs_leaf_target_bytes: Some(1 << 10),
        root_budget_bytes: Some(1 << 10),
        ..Ic3Config::default()
    };
    let repo = create_v3(&storage, ic3).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta()).await?;
    let base = session.commit("base").execute().await?;
    repo.create_branch("dev", &base).await?;

    let shape = || ArrayShape::new([(u64::from(ROWS), ROWS), (1, 1)]).expect("shape");
    let dims =
        || Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified]);
    let payload = |a: u32, i: u32| {
        ChunkPayload::Inline(Bytes::from([a, i].map(u32::to_be_bytes).concat()))
    };
    let arrays = ["/x", "/y", "/z"];
    let mut session = repo.writable_session("dev").await?;
    for (a, p) in (0..).zip(arrays) {
        session.add_array(path(p), shape(), dims(), array_meta(ROWS)).await?;
        for i in 0..ROWS {
            session
                .set_chunk_ref(path(p), ChunkIndices(vec![i, 0]), Some(payload(a, i)))
                .await?;
        }
    }
    let dev = session.commit("dev").execute().await?;
    let leaves =
        repo.asset_manager().fetch_snapshot_v3(&dev).await?.data.chunk_refs.object_count;

    let mut session = repo.writable_session("main").await?;
    session.add_array(path("/w"), shape(), dims(), array_meta(ROWS)).await?;
    session
        .set_chunk_ref(path("/w"), ChunkIndices(vec![0, 0]), Some(payload(9, 0)))
        .await?;
    session.commit("main").execute().await?;

    recorder.chunk_refs_puts.store(0, Ordering::SeqCst);
    let dev_tip = VersionInfo::BranchTipRef("dev".to_string());
    repo.merge(&dev_tip, "main", MergeOptions::default()).await?;
    let puts = recorder.chunk_refs_puts.load(Ordering::SeqCst) as u64;
    assert!(puts * 4 < leaves, "{puts} chunk-refs puts for {leaves} source pages");

    let session = repo.readonly_session(&main_tip()).await?;
    for (a, p) in (0..).zip(arrays) {
        for i in 0..ROWS {
            let found =
                session.get_chunk_ref(&path(p), &ChunkIndices(vec![i, 0])).await?;
            assert_eq!(found, Some(payload(a, i)), "{p} {i}");
        }
    }
    Ok(())
}

/// A source whose arrays come from two commits, merged into a target that created an
/// array between them in id order: the runs of the source's arrays leave the
/// target's refs alone, and the merge has every array's chunks.
#[tokio_test]
async fn merges_of_arrays_from_two_source_commits_around_a_target_array()
-> Result<(), Box<dyn std::error::Error>> {
    const ROWS: u32 = 300;
    let shape = || ArrayShape::new([(u64::from(ROWS), ROWS), (1, 1)]).expect("shape");
    let dims =
        || Some(vec![DimensionName::Name("t".to_string()), DimensionName::NotSpecified]);
    let write = async |repo: &Repository, branch: &str, p: &str| {
        let mut session = repo.writable_session(branch).await?;
        session.add_array(path(p), shape(), dims(), array_meta(ROWS)).await?;
        for i in 0..ROWS {
            let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
            session
                .set_chunk_ref(path(p), ChunkIndices(vec![i, 0]), Some(payload))
                .await?;
        }
        session.commit(p).execute().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    // which of two stamps of one generation sorts first is random: retried until the
    // target's id falls between the source's, which each attempt does with odds 1/2
    const ATTEMPTS: usize = 64;
    for _ in 0..ATTEMPTS {
        let (storage, _) = recorded_storage().await;
        let repo = create_v3(&storage, Ic3Config::default()).await?;
        let mut session = repo.writable_session("main").await?;
        session.add_group(Path::root(), group_meta()).await?;
        let base = session.commit("base").execute().await?;
        repo.create_branch("dev", &base).await?;
        write(&repo, "main", "/t").await?;
        write(&repo, "dev", "/a").await?;
        write(&repo, "dev", "/b").await?;
        let id = async |branch: &str, p: &str| {
            let session = repo
                .readonly_session(&VersionInfo::BranchTipRef(branch.to_string()))
                .await?;
            Ok::<_, Box<dyn std::error::Error>>(session.get_node(&path(p)).await?.id)
        };
        let (a, b, t) =
            (id("dev", "/a").await?, id("dev", "/b").await?, id("main", "/t").await?);
        if !(a < t && t < b) {
            continue;
        }
        let dev_tip = VersionInfo::BranchTipRef("dev".to_string());
        repo.merge(&dev_tip, "main", MergeOptions::default()).await?;
        let session = repo.readonly_session(&main_tip()).await?;
        for p in ["/t", "/a", "/b"] {
            for i in 0..ROWS {
                let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
                let found =
                    session.get_chunk_ref(&path(p), &ChunkIndices(vec![i, 0])).await?;
                assert_eq!(found, Some(payload), "{p} {i}");
            }
        }
        return Ok(());
    }
    panic!("no attempt of {ATTEMPTS} put the target's array between the source's");
}

/// Range counts of an index read only the boundary leaves (entry counts) once this
/// client has seen the index to be single-valued: a count of its whole range found as
/// many nodes as it has entries. An index with several entries per node keeps
/// scanning. Counts agree with scanning either way.
#[tokio_test]
async fn range_counts_of_single_valued_indexes_use_entry_counts()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::ic3::{
        index::IndexDefinition,
        query::{QueryExpr, QueryOutput, QueryResult},
    };
    const N: u32 = 4_000;
    let (storage, recorder) = recorded_storage().await;
    let ic3 = Ic3Config {
        index_leaf_target_bytes: Some(1 << 10),
        index_root_budget_bytes: Some(1 << 10),
        ..Ic3Config::default()
    };
    let repo = create_v3(&storage, ic3).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta()).await?;
    for i in 0..N {
        // `v`: one value per node; `tags`: two for even nodes
        let tags = if i % 2 == 0 { vec![i, i + 1] } else { vec![i] };
        let meta = serde_json::json!({
            "zarr_format": 3, "node_type": "group", "attributes": {"v": i, "tags": tags},
        });
        session
            .add_group(path(&format!("/g{i:05}")), serde_json::to_vec(&meta)?.into())
            .await?;
    }
    session.commit("groups").execute().await?;
    let mut session = repo.writable_session("main").await?;
    for (name, selector) in [("v", "/v"), ("tags", "/tags")] {
        let def: IndexDefinition = serde_json::from_value(serde_json::json!({
            "name": name, "value_type": "int64", "strict": false,
            "where": {"node_type": "group"},
            "pipeline": {"selector": {"attr": selector}},
        }))?;
        session.create_index(def).await?;
    }
    session.commit("indexes").execute().await?;

    let range = |index: &str, lo: Option<u32>, hi: Option<u32>| QueryExpr::Range {
        index: index.to_string(),
        lo: lo.map(|v| v.into()),
        hi: hi.map(|v| v.into()),
    };
    // (count, page reads) of `q` through a new repository instance's cold caches
    let cold_count =
        async |q: &QueryExpr| -> Result<(u64, usize), Box<dyn std::error::Error>> {
            let repo = Repository::open(Arc::clone(&storage)).execute().await?;
            let session = repo.readonly_session(&main_tip()).await?;
            session.snapshot_v3().await?;
            recorder.reset_reads();
            let QueryResult::Count(n) =
                session.query(q, QueryOutput::Count, None, None).await?
            else {
                panic!("a count expected");
            };
            Ok((n, recorder.reads.load(Ordering::SeqCst)))
        };

    let middle = range("v", Some(100), Some(3_900));
    let (n, scanned) = cold_count(&middle).await?;
    assert_eq!(n, 3_800);
    assert!(scanned > 10, "a scan reads every leaf in range: {scanned}");
    // the whole range: as many nodes as entries
    assert_eq!(cold_count(&range("v", None, None)).await?.0, u64::from(N));
    for (lo, hi, want) in
        [(Some(100), Some(3_900), 3_800), (None, Some(7), 7), (Some(3_990), None, 10)]
    {
        let (n, reads) = cold_count(&range("v", lo, hi)).await?;
        assert_eq!(n, want, "{lo:?}..{hi:?}");
        assert!(reads <= 4, "{lo:?}..{hi:?}: boundary leaves only, read {reads}");
    }

    // `tags`: 6,000 entries for 4,000 nodes, so never learned single-valued
    assert_eq!(cold_count(&range("tags", None, None)).await?.0, u64::from(N));
    let (n, reads) = cold_count(&range("tags", Some(100), Some(3_900))).await?;
    // node 99 is odd (one tag); node 3_898 has 3_899 too; node 3_899 is in range
    assert_eq!(n, 3_800);
    assert!(reads > 10, "still a scan: {reads}");
    Ok(())
}

/// Limited queries matching much of the repository are walked in node-key order and
/// read a few node leaves instead of every index leaf in range; a walk that doesn't
/// reach its limit within its budget (matches clustered late in node-key order) falls
/// back to the scan; an `And` with a small child and a far larger unprobed one tests
/// the larger one on the candidates' records. Every plan returns what the scan does,
/// pages (`after`) included.
#[tokio_test]
async fn walks_and_deferred_children_return_what_scans_do()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::ic3::{
        index::IndexDefinition,
        query::{QueryExpr, QueryOutput, QueryResult, QueryStrategy},
    };
    const N: u32 = 20_000;
    let (storage, recorder) = recorded_storage().await;
    let ic3 = Ic3Config {
        index_leaf_target_bytes: Some(1 << 10),
        index_root_budget_bytes: Some(1 << 10),
        ..Ic3Config::default()
    };
    let repo = create_v3(&storage, ic3).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta()).await?;
    for i in 0..N {
        // `v`: one value per node; `b`: 0 to 19, in node-key order (clustered)
        let meta = serde_json::json!({
            "zarr_format": 3, "node_type": "group", "attributes": {"v": i, "b": i / 1_000},
        });
        session
            .add_group(path(&format!("/g{i:05}")), serde_json::to_vec(&meta)?.into())
            .await?;
    }
    session.commit("groups").execute().await?;
    let mut session = repo.writable_session("main").await?;
    for (name, selector) in [("v", "/v"), ("b", "/b")] {
        let def: IndexDefinition = serde_json::from_value(serde_json::json!({
            "name": name, "value_type": "int64", "strict": false,
            "where": {"node_type": "group"},
            "pipeline": {"selector": {"attr": selector}},
        }))?;
        session.create_index(def).await?;
    }
    session.commit("indexes").execute().await?;

    let range = |index: &str, lo: Option<u32>, hi: Option<u32>| QueryExpr::Range {
        index: index.to_string(),
        lo: lo.map(|v| v.into()),
        hi: hi.map(|v| v.into()),
    };
    // (result, page reads) of `q` through a new repository instance's cold caches
    let cold = async |q: &QueryExpr,
                      output: QueryOutput,
                      limit: Option<u64>,
                      after: Option<&Path>,
                      strategy: QueryStrategy|
           -> Result<(QueryResult, usize), Box<dyn std::error::Error>> {
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let session = repo.readonly_session(&main_tip()).await?;
        session.snapshot_v3().await?;
        recorder.reset_reads();
        let r = session.query_with(q, output, limit, after, strategy).await?;
        Ok((r, recorder.reads.load(Ordering::SeqCst)))
    };

    let every = range("v", None, None);
    let (walked, walk_reads) =
        cold(&every, QueryOutput::Paths, Some(10), None, QueryStrategy::Auto).await?;
    let (scanned, scan_reads) =
        cold(&every, QueryOutput::Paths, Some(10), None, QueryStrategy::Scan).await?;
    assert_eq!(walked, scanned);
    assert!(
        walk_reads * 4 < scan_reads,
        "a walk reads a few node leaves ({walk_reads}), a scan every index leaf ({scan_reads})"
    );
    let QueryResult::Paths(first) = &walked else { panic!("paths expected") };
    assert_eq!(first.len(), 10);
    assert_eq!(first[0], path("/g00000"));

    let and =
        QueryExpr::And(vec![range("v", Some(100), Some(120)), range("b", None, None)]);
    let cases = [
        // walked, then paged
        (every.clone(), Some(10), Some(path("/g00004"))),
        (every.clone(), Some(25), Some(path("/g19990"))),
        // matches only at the end of node-key order: the walk gives up
        (range("b", Some(19), None), Some(10), None),
        // few matches: scanned
        (range("v", Some(2_000), Some(2_010)), Some(5), None),
        // `b`'s child is deferred to the residual filter
        (and.clone(), Some(7), None),
        (and.clone(), None, None),
        (and, Some(5), Some(path("/g00104"))),
        (every, None, None),
    ];
    for (q, limit, after) in &cases {
        for output in [QueryOutput::Paths, QueryOutput::Records, QueryOutput::Count] {
            let (auto, _) =
                cold(q, output, *limit, after.as_ref(), QueryStrategy::Auto).await?;
            let (scan, _) =
                cold(q, output, *limit, after.as_ref(), QueryStrategy::Scan).await?;
            assert_eq!(auto, scan, "{q:?} {output:?} limit {limit:?} after {after:?}");
        }
    }
    Ok(())
}
