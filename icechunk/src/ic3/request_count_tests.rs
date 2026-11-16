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
        v3::ids::REPO_D_DIR,
    },
    ic3::{snapshot::TreeSel, tree::TreeReader},
    new_in_memory_storage,
    repository::VersionInfo,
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

/// A table read over many disjoint ranges is one scan: it reads each leaf once and
/// keeps `scan_read_ahead` leaf reads in flight, also with many ranges in one leaf.
#[cfg(feature = "arrow")]
#[tokio_test]
async fn table_reads_scan_all_ranges_at_once() -> Result<(), Box<dyn std::error::Error>> {
    use crate::ic3::query::{FilterMode, QueryExpr};
    const ROWS: i64 = 8_000;
    const WINDOW: usize = 16;

    let (storage, recorder) = recorded_storage().await;
    let ic3 = Ic3Config {
        index_leaf_target_bytes: Some(1 << 10),
        root_budget_bytes: Some(8 << 10),
        ..Ic3Config::default()
    };
    let repo = create_v3(&storage, ic3).await?;
    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::root(), group_meta()).await?;
    for i in 0..ROWS {
        let meta = format!(
            r#"{{"zarr_format": 3, "node_type": "group", "attributes": {{"n": {i}}}}}"#
        );
        session.add_group(path(&format!("/g{i:05}")), Bytes::from(meta)).await?;
    }
    session.commit("groups").execute().await?;
    let mut session = repo.writable_session("main").await?;
    session
        .create_index(serde_json::from_value(serde_json::json!({
            "name": "n", "value_type": "int64",
            "pipeline": {"selector": {"attr": "/n"}},
        }))?)
        .await?;
    let snap = session.commit("index").execute().await?;
    let tree =
        repo.asset_manager().fetch_snapshot_v3(&snap).await?.data.indexes[0].1.clone();
    // only leaves to fetch, enough to fill the window
    assert_eq!(tree.height, 1);
    assert!(tree.object_count > WINDOW as u64, "{}", tree.object_count);

    // (ranges, storage reads): many ranges in each leaf, then fewer ranges than leaves
    let leaves = tree.object_count as usize;
    for (step, reads) in [(10, leaves), (2_000, 4)] {
        // a new repository instance reads through cold caches
        let repo = Repository::open(Arc::clone(&storage)).execute().await?;
        let session = repo.readonly_session(&main_tip()).await?;
        let values: Vec<i64> = (0..ROWS).step_by(step).collect();
        let expr = QueryExpr::Or(
            values
                .iter()
                .map(|v| QueryExpr::Eq { index: "n".into(), value: (*v).into() })
                .collect(),
        );
        let source =
            session.index_table_source("n", Some(&expr), &[], FilterMode::Exact).await?;
        recorder.read_delay_ms.store(20, Ordering::SeqCst);
        recorder.reset_reads();
        let batches: Vec<_> = source.stream().try_collect().await?;
        recorder.read_delay_ms.store(0, Ordering::SeqCst);
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, values.len(), "{step}");
        assert_eq!(recorder.reads.load(Ordering::SeqCst), reads, "{step}");
        assert_eq!(
            recorder.max_in_flight.load(Ordering::SeqCst),
            reads.min(WINDOW),
            "{step}"
        );
    }
    Ok(())
}
