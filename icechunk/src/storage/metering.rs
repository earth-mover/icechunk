//! Storage wrapper that counts requests and bytes per operation and per object kind
//! (benchmarks, the IC3 demo's S3 activity chart).

use std::{
    collections::BTreeMap,
    fmt, io,
    ops::Range,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Instant,
};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt as _, stream::BoxStream};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncRead, ReadBuf};

use super::{
    Confirmed, Confirmer, DeleteObjectsResult, ETag, GetIfMatchResult, GetModifiedResult,
    ListInfo, PutCondition, RepositoryCreation, Settings, SpecVersionBin, Storage,
    StorageContext, StorageError, StorageInfo, StorageResult, VersionInfo,
    VersionedUpdateResult, WriteHint,
};
use icechunk_storage::sealed;

/// Counters for one `Storage` method.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OpStats {
    pub requests: u64,
    /// `get_object_range` and `get_object_conditional` count bytes read, as they are yielded.
    pub bytes_read: u64,
    /// Only the `put_object` label counts bytes written, for both
    /// `put_object` and `put_object_conditional`.
    pub bytes_written: u64,
    /// Only `delete_batch` and `sweep_leftovers` count deleted objects.
    pub objects_deleted: u64,
    /// Only the `list_*` methods count keys, as they are yielded by the stream.
    pub keys_listed: u64,
}

/// Activity during one wall-clock second since the wrapper was created.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SecondStats {
    pub bytes_read: u64,
    pub requests_started: u64,
    pub keys_listed: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MeteringReport {
    pub per_op: BTreeMap<&'static str, OpStats>,
    /// Index is the elapsed second.
    pub read_timeline: Vec<SecondStats>,
}

/// What a storage operation touches, from the leading segments of its key (or list/delete
/// prefix): the repository's object directories and files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ObjectKind {
    Repo,
    Config,
    Snapshots,
    Nodes,
    ChunkRefs,
    IndexBase,
    IndexDelta,
    Chunks,
    Manifests,
    Transactions,
    Recent,
    Catalog,
    Other,
}

impl ObjectKind {
    pub const ALL: [Self; 13] = [
        Self::Repo,
        Self::Config,
        Self::Snapshots,
        Self::Nodes,
        Self::ChunkRefs,
        Self::IndexBase,
        Self::IndexDelta,
        Self::Chunks,
        Self::Manifests,
        Self::Transactions,
        Self::Recent,
        Self::Catalog,
        Self::Other,
    ];

    pub fn of_key(key: &str) -> Self {
        let mut segments = key.trim_matches('/').split('/');
        match (segments.next(), segments.next()) {
            (Some("repo"), None) => Self::Repo,
            (Some("config.yaml"), None) => Self::Config,
            (Some("snapshots"), _) => Self::Snapshots,
            (Some("nodes"), _) => Self::Nodes,
            (Some("chunk-refs"), _) => Self::ChunkRefs,
            (Some("indexes"), Some("base")) => Self::IndexBase,
            (Some("indexes"), Some("delta")) => Self::IndexDelta,
            (Some("chunks"), _) => Self::Chunks,
            (Some("manifests"), _) => Self::Manifests,
            (Some("transactions"), _) => Self::Transactions,
            (Some("recent"), None) => Self::Recent,
            (Some("catalog"), _) => Self::Catalog,
            _ => Self::Other,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Repo => "repo",
            Self::Config => "config",
            Self::Snapshots => "snapshots",
            Self::Nodes => "nodes",
            Self::ChunkRefs => "chunk-refs",
            Self::IndexBase => "index-base",
            Self::IndexDelta => "index-delta",
            Self::Chunks => "chunks",
            Self::Manifests => "manifests",
            Self::Transactions => "transactions",
            Self::Recent => "recent",
            Self::Catalog => "catalog",
            Self::Other => "other",
        }
    }
}

/// The kind of request a storage method makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OpClass {
    Get,
    Head,
    Put,
    List,
    Delete,
}

impl OpClass {
    pub const ALL: [Self; 5] =
        [Self::Get, Self::Head, Self::Put, Self::List, Self::Delete];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Head => "head",
            Self::Put => "put",
            Self::List => "list",
            Self::Delete => "delete",
        }
    }
}

/// Requests and the bytes they moved (only `get` and `put` move counted bytes).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Traffic {
    pub requests: u64,
    pub bytes: u64,
}

#[derive(Debug, Default)]
struct Cell {
    requests: AtomicU64,
    bytes: AtomicU64,
}

/// (requests, bytes) per kind × op, updated with relaxed atomic adds: no lock per request.
#[derive(Debug, Default)]
struct KindOpTable([[Cell; OpClass::ALL.len()]; ObjectKind::ALL.len()]);

impl KindOpTable {
    fn cell(&self, kind: ObjectKind, op: OpClass) -> &Cell {
        &self.0[kind as usize][op as usize]
    }

    fn request(&self, kind: ObjectKind, op: OpClass) {
        self.cell(kind, op).requests.fetch_add(1, Ordering::Relaxed);
    }

    fn bytes(&self, kind: ObjectKind, op: OpClass, bytes: u64) {
        self.cell(kind, op).bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn snapshot(&self) -> BTreeMap<(ObjectKind, OpClass), Traffic> {
        ObjectKind::ALL
            .into_iter()
            .flat_map(|kind| OpClass::ALL.into_iter().map(move |op| (kind, op)))
            .filter_map(|(kind, op)| {
                let cell = self.cell(kind, op);
                let traffic = Traffic {
                    requests: cell.requests.load(Ordering::Relaxed),
                    bytes: cell.bytes.load(Ordering::Relaxed),
                };
                (traffic != Traffic::default()).then_some(((kind, op), traffic))
            })
            .collect()
    }

    fn clear(&self) {
        for cell in self.0.iter().flatten() {
            cell.requests.store(0, Ordering::Relaxed);
            cell.bytes.store(0, Ordering::Relaxed);
        }
    }
}

#[derive(Debug)]
struct Meter {
    /// Second 0 of the timeline. Moved by [`Meter::reset`] so a measurement
    /// can exclude the setup that preceded it.
    started: Mutex<Instant>,
    per_op: Mutex<BTreeMap<&'static str, OpStats>>,
    timeline: Mutex<Vec<SecondStats>>,
    table: KindOpTable,
}

impl Default for Meter {
    fn default() -> Self {
        Self {
            started: Mutex::new(Instant::now()),
            per_op: Mutex::new(BTreeMap::new()),
            timeline: Mutex::new(Vec::new()),
            table: KindOpTable::default(),
        }
    }
}

impl Meter {
    fn with_op(&self, op: &'static str, f: impl FnOnce(&mut OpStats)) {
        let mut per_op = self.per_op.lock().unwrap_or_else(|p| p.into_inner());
        f(per_op.entry(op).or_default());
    }

    fn with_second(&self, f: impl FnOnce(&mut SecondStats)) {
        let second =
            self.started.lock().unwrap_or_else(|p| p.into_inner()).elapsed().as_secs()
                as usize;
        let mut timeline = self.timeline.lock().unwrap_or_else(|p| p.into_inner());
        if timeline.len() <= second {
            timeline.resize(second + 1, SecondStats::default());
        }
        if let Some(stats) = timeline.get_mut(second) {
            f(stats);
        }
    }

    fn request(&self, op: &'static str) {
        self.with_op(op, |s| s.requests += 1);
        self.with_second(|s| s.requests_started += 1);
    }

    fn read(&self, op: &'static str, bytes: u64) {
        self.with_op(op, |s| s.bytes_read += bytes);
        self.with_second(|s| s.bytes_read += bytes);
    }

    fn listed(&self, op: &'static str, keys: u64) {
        self.with_op(op, |s| s.keys_listed += keys);
        self.with_second(|s| s.keys_listed += keys);
    }

    fn written(&self, op: &'static str, bytes: u64) {
        self.with_op(op, |s| s.bytes_written += bytes);
    }

    fn deleted(&self, op: &'static str, objects: u64) {
        self.with_op(op, |s| s.objects_deleted += objects);
    }

    fn count(&self, kind: ObjectKind, op: OpClass) {
        self.table.request(kind, op);
    }

    fn got(&self, op: &'static str, kind: ObjectKind, bytes: u64) {
        self.read(op, bytes);
        self.table.bytes(kind, OpClass::Get, bytes);
    }

    fn put(&self, kind: ObjectKind, bytes: u64) {
        self.written("put_object", bytes);
        self.table.bytes(kind, OpClass::Put, bytes);
    }

    fn reset(&self) {
        *self.started.lock().unwrap_or_else(|p| p.into_inner()) = Instant::now();
        self.per_op.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.timeline.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.table.clear();
    }

    fn snapshot(&self) -> MeteringReport {
        MeteringReport {
            per_op: self.per_op.lock().unwrap_or_else(|p| p.into_inner()).clone(),
            read_timeline: self
                .timeline
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MeteringStorage {
    backend: Arc<dyn Storage + Send + Sync>,
    #[serde(skip, default)]
    meter: Arc<Meter>,
}

impl MeteringStorage {
    pub fn new(backend: Arc<dyn Storage + Send + Sync>) -> Self {
        Self { backend, meter: Arc::new(Meter::default()) }
    }

    pub fn snapshot(&self) -> MeteringReport {
        self.meter.snapshot()
    }

    /// Forget everything measured so far and restart the timeline at now, so
    /// the report describes only what happens after this point.
    pub fn reset(&self) {
        self.meter.reset();
    }

    /// Cumulative requests and bytes per object kind and op since creation (or the last
    /// [`MeteringStorage::reset`]); only nonzero entries.
    pub fn counters(&self) -> BTreeMap<(ObjectKind, OpClass), Traffic> {
        self.meter.table.snapshot()
    }
}

impl fmt::Display for MeteringStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MeteringStorage(backend={})", self.backend)
    }
}

impl sealed::Sealed for MeteringStorage {}

#[icechunk_storage::maybe_send_async_trait]
#[typetag::serde]
impl Storage for MeteringStorage {
    fn storage_info(&self) -> StorageInfo {
        self.backend.storage_info()
    }

    async fn default_settings(&self) -> StorageResult<Settings> {
        self.backend.default_settings().await
    }

    async fn can_write(&self) -> StorageResult<bool> {
        self.backend.can_write().await
    }

    async fn minimum_spec_version(&self) -> StorageResult<SpecVersionBin> {
        self.backend.minimum_spec_version().await
    }

    async fn supports_conditional_updates(&self) -> StorageResult<bool> {
        self.backend.supports_conditional_updates().await
    }

    async fn confirm(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        who: Confirmer,
        held: bool,
    ) -> StorageResult<Confirmed> {
        // an `AsHeld` answer made no request
        let answered = if held {
            let answered = self.backend.confirm(ctx, path, who, held).await;
            if matches!(answered, Ok(Confirmed::AsHeld)) {
                return answered;
            }
            Some(answered)
        } else {
            None
        };
        self.meter.request("confirm");
        let kind = ObjectKind::of_key(path);
        self.meter.count(kind, OpClass::Get);
        let confirmed = match answered {
            Some(answered) => answered,
            None => self.backend.confirm(ctx, path, who, held).await,
        }?;
        if let Confirmed::Present(bytes) = &confirmed {
            self.meter.got("confirm", kind, bytes.len() as u64);
        }
        Ok(confirmed)
    }

    async fn create_location_if_needed(&self) -> StorageResult<()> {
        self.backend.create_location_if_needed().await
    }

    async fn root_is_clean(&self, ctx: &StorageContext<'_>) -> StorageResult<bool> {
        self.meter.request("root_is_clean");
        self.meter.count(ObjectKind::Other, OpClass::List);
        self.backend.root_is_clean(ctx).await
    }

    async fn can_create_repository(&self) -> StorageResult<RepositoryCreation> {
        self.backend.can_create_repository().await
    }

    async fn put_object(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        content_type: Option<&str>,
        metadata: Vec<(String, String)>,
        hint: WriteHint,
    ) -> StorageResult<()> {
        self.meter.request("put_object");
        let kind = ObjectKind::of_key(path);
        self.meter.count(kind, OpClass::Put);
        let written = bytes.len() as u64;
        let result =
            self.backend.put_object(ctx, path, bytes, content_type, metadata, hint).await;
        if result.is_ok() {
            self.meter.put(kind, written);
        }
        result
    }

    async fn put_object_conditional(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        bytes: Bytes,
        content_type: Option<&str>,
        metadata: Vec<(String, String)>,
        condition: PutCondition<'_>,
    ) -> StorageResult<VersionedUpdateResult> {
        self.meter.request("put_object");
        let kind = ObjectKind::of_key(path);
        self.meter.count(kind, OpClass::Put);
        let written = bytes.len() as u64;
        let result = self
            .backend
            .put_object_conditional(ctx, path, bytes, content_type, metadata, condition)
            .await;
        if result.is_ok() {
            self.meter.put(kind, written);
        }
        result
    }

    async fn copy_object(
        &self,
        ctx: &StorageContext<'_>,
        from: &str,
        to: &str,
        content_type: Option<&str>,
        version: &VersionInfo,
    ) -> StorageResult<VersionedUpdateResult> {
        self.meter.request("copy_object");
        self.meter.count(ObjectKind::of_key(to), OpClass::Put);
        self.backend.copy_object(ctx, from, to, content_type, version).await
    }

    async fn list_objects<'a>(
        &'a self,
        ctx: &StorageContext<'_>,
        prefix: &str,
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
        self.meter.request("list_objects");
        self.meter.count(ObjectKind::of_key(prefix), OpClass::List);
        let stream = self.backend.list_objects(ctx, prefix).await?;
        let meter = Arc::clone(&self.meter);
        Ok(stream
            .inspect(move |item| {
                if item.is_ok() {
                    meter.listed("list_objects", 1);
                }
            })
            .boxed())
    }

    async fn list_objects_with_id_prefixes<'a>(
        &'a self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        id_prefixes: &[String],
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
        self.meter.request("list_objects_with_id_prefixes");
        self.meter.count(ObjectKind::of_key(prefix), OpClass::List);
        let stream =
            self.backend.list_objects_with_id_prefixes(ctx, prefix, id_prefixes).await?;
        let meter = Arc::clone(&self.meter);
        Ok(stream
            .inspect(move |item| {
                if item.is_ok() {
                    meter.listed("list_objects_with_id_prefixes", 1);
                }
            })
            .boxed())
    }

    fn lists_id_prefixes_natively(&self) -> bool {
        self.backend.lists_id_prefixes_natively()
    }

    async fn delete_batch(
        &self,
        ctx: &StorageContext<'_>,
        prefix: &str,
        batch: Vec<(String, u64)>,
    ) -> StorageResult<DeleteObjectsResult> {
        self.meter.request("delete_batch");
        self.meter.count(ObjectKind::of_key(prefix), OpClass::Delete);
        // count what the backend reports deleted, not what we asked it to
        // delete: a batch can come back `Ok` with per-key failures inside
        let result = self.backend.delete_batch(ctx, prefix, batch).await?;
        self.meter.deleted("delete_batch", result.deleted_objects);
        Ok(result)
    }

    async fn sweep_leftovers(
        &self,
        ctx: &StorageContext<'_>,
        older_than: DateTime<Utc>,
        dry_run: bool,
    ) -> StorageResult<DeleteObjectsResult> {
        self.meter.request("sweep_leftovers");
        self.meter.count(ObjectKind::Other, OpClass::Delete);
        let result = self.backend.sweep_leftovers(ctx, older_than, dry_run).await?;
        self.meter.deleted("sweep_leftovers", result.deleted_objects);
        Ok(result)
    }

    async fn get_object_last_modified(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<DateTime<Utc>> {
        self.meter.request("get_object_last_modified");
        self.meter.count(ObjectKind::of_key(path), OpClass::Head);
        self.backend.get_object_last_modified(ctx, path).await
    }

    async fn server_time(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<Option<DateTime<Utc>>> {
        let time = self.backend.server_time(ctx, path).await?;
        // a storage without a clock makes no request
        if time.is_some() {
            self.meter.request("server_time");
            self.meter.count(ObjectKind::of_key(path), OpClass::Head);
        }
        Ok(time)
    }

    async fn get_object_conditional(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        previous_version: Option<&VersionInfo>,
    ) -> StorageResult<GetModifiedResult> {
        self.meter.request("get_object_conditional");
        let kind = ObjectKind::of_key(path);
        self.meter.count(kind, OpClass::Get);
        Ok(
            match self.backend.get_object_conditional(ctx, path, previous_version).await?
            {
                GetModifiedResult::Modified { data, new_version } => {
                    GetModifiedResult::Modified {
                        data: Box::pin(CountingReader {
                            inner: data,
                            meter: Arc::clone(&self.meter),
                            kind,
                        }),
                        new_version,
                    }
                }
                GetModifiedResult::OnLatestVersion => GetModifiedResult::OnLatestVersion,
            },
        )
    }

    async fn get_object_range(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>>
    {
        self.meter.request("get_object_range");
        let kind = ObjectKind::of_key(path);
        self.meter.count(kind, OpClass::Get);
        let stream = self.backend.get_object_range(ctx, path, range).await?;
        let meter = Arc::clone(&self.meter);
        let stream = stream.inspect(move |item| {
            if let Ok(bytes) = item {
                meter.got("get_object_range", kind, bytes.len() as u64);
            }
        });
        Ok(Box::pin(stream))
    }

    async fn get_object_range_if_match(
        &self,
        ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
        etag: &ETag,
    ) -> StorageResult<GetIfMatchResult> {
        self.meter.request("get_object_range_if_match");
        match self.backend.get_object_range_if_match(ctx, path, range, etag).await? {
            GetIfMatchResult::Matched(stream) => {
                let meter = Arc::clone(&self.meter);
                let stream = stream.inspect(move |item| {
                    if let Ok(bytes) = item {
                        meter.read("get_object_range_if_match", bytes.len() as u64);
                    }
                });
                Ok(GetIfMatchResult::Matched(Box::pin(stream)))
            }
            GetIfMatchResult::Modified => Ok(GetIfMatchResult::Modified),
        }
    }
}

/// Counts the body bytes of a conditional GET as they are read.
struct CountingReader {
    inner: Pin<Box<dyn AsyncBufRead + Send>>,
    meter: Arc<Meter>,
    kind: ObjectKind,
}

impl AsyncRead for CountingReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let poll = this.inner.as_mut().poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = poll {
            let n = (buf.filled().len() - before) as u64;
            this.meter.got("get_object_conditional", this.kind, n);
        }
        poll
    }
}

impl AsyncBufRead for CountingReader {
    fn poll_fill_buf(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<&[u8]>> {
        self.get_mut().inner.as_mut().poll_fill_buf(cx)
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        let this = self.get_mut();
        this.meter.got("get_object_conditional", this.kind, amt as u64);
        this.inner.as_mut().consume(amt);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::TryStreamExt as _;

    use super::*;
    use crate::storage::new_in_memory_storage;

    #[tokio::test]
    async fn counts_requests_and_bytes() {
        let backend = new_in_memory_storage().await.unwrap();
        let storage = MeteringStorage::new(backend);
        let settings = storage.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);

        storage
            .put_object(
                &ctx,
                "a/b",
                Bytes::from_static(b"hello"),
                None,
                vec![],
                WriteHint::Atomic,
            )
            .await
            .unwrap();
        let stream = storage.get_object_range(&ctx, "a/b", None).await.unwrap();
        let chunks: Vec<Bytes> = stream.try_collect().await.unwrap();
        assert_eq!(chunks.concat(), b"hello");
        let listed: Vec<_> =
            storage.list_objects(&ctx, "").await.unwrap().try_collect().await.unwrap();
        assert_eq!(listed.len(), 1);
        storage.delete_batch(&ctx, "a", vec![("b".to_string(), 5)]).await.unwrap();

        let report = storage.snapshot();
        let put = report.per_op["put_object"];
        assert_eq!(put.requests, 1);
        assert_eq!(put.bytes_written, 5);
        let get = report.per_op["get_object_range"];
        assert_eq!(get.requests, 1);
        assert_eq!(get.bytes_read, 5);
        let del = report.per_op["delete_batch"];
        assert_eq!(del.requests, 1);
        assert_eq!(del.objects_deleted, 1);
        let list = report.per_op["list_objects"];
        assert_eq!(list.requests, 1);
        assert_eq!(list.keys_listed, 1);

        assert!(!report.read_timeline.is_empty());
        let total: u64 = report.read_timeline.iter().map(|s| s.bytes_read).sum();
        assert_eq!(total, 5);
        let started: u64 = report.read_timeline.iter().map(|s| s.requests_started).sum();
        assert_eq!(started, 4);
        let keys: u64 = report.read_timeline.iter().map(|s| s.keys_listed).sum();
        assert_eq!(keys, 1);
    }

    #[tokio::test]
    async fn counts_confirms_as_reads() {
        let backend = new_in_memory_storage().await.unwrap();
        let storage = MeteringStorage::new(backend);
        let settings = storage.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);
        storage
            .put_object(
                &ctx,
                "a/b",
                Bytes::from_static(b"hello"),
                None,
                vec![],
                WriteHint::Atomic,
            )
            .await
            .unwrap();
        storage.confirm(&ctx, "a/b", Confirmer::Reader, false).await.unwrap();
        storage.confirm(&ctx, "a/missing", Confirmer::Writer, false).await.unwrap();
        // the in-memory storage answers a held object without a request
        let held = storage.confirm(&ctx, "a/b", Confirmer::Writer, true).await.unwrap();
        assert_eq!(held, Confirmed::AsHeld);
        let confirm = storage.snapshot().per_op["confirm"];
        assert_eq!(confirm.requests, 2);
        assert_eq!(confirm.bytes_read, 5);
    }

    #[cfg(all(feature = "fs", unix))]
    #[tokio::test]
    async fn forwards_sweep_leftovers() {
        use std::{
            fs::File,
            time::{Duration, SystemTime},
        };

        use crate::storage::{logging::LoggingStorage, new_filesystem_storage};

        let dir = tempfile::tempdir().unwrap();
        let leftover = dir.path().join(format!("x.staging.{}", uuid::Uuid::new_v4()));
        std::fs::write(&leftover, b"hello").unwrap();
        File::options()
            .write(true)
            .open(&leftover)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60))
            .unwrap();
        let logging = Arc::new(LoggingStorage::new(
            new_filesystem_storage(dir.path()).await.unwrap(),
        ));
        let storage = MeteringStorage::new(Arc::clone(&logging) as Arc<_>);
        let settings = storage.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);

        let result = storage.sweep_leftovers(&ctx, Utc::now(), false).await.unwrap();
        assert_eq!(result, DeleteObjectsResult { deleted_objects: 1, deleted_bytes: 5 });
        assert!(!leftover.exists());
        assert_eq!(
            logging.fetch_operations(),
            vec![("sweep_leftovers".to_string(), String::new())]
        );
        let sweep = storage.snapshot().per_op["sweep_leftovers"];
        assert_eq!(sweep.requests, 1);
        assert_eq!(sweep.objects_deleted, 1);
    }

    #[test]
    fn classifies_keys_by_their_leading_segments() {
        use crate::format::{
            CHUNKS_FILE_PATH, CONFIG_FILE_PATH, MANIFESTS_FILE_PATH, REPO_INFO_FILE_PATH,
            SNAPSHOTS_FILE_PATH, TRANSACTION_LOGS_FILE_PATH,
            v3::ids::{
                CATALOG_OPS_DIR, CATALOG_SNAPSHOTS_DIR, CHUNK_REFS_DIR, INDEX_BASE_DIR,
                INDEX_DELTA_DIR, NODES_DIR, RECENT, catalog_root_path,
            },
        };
        let cases = [
            (REPO_INFO_FILE_PATH.to_string(), ObjectKind::Repo),
            (CONFIG_FILE_PATH.to_string(), ObjectKind::Config),
            (format!("{SNAPSHOTS_FILE_PATH}/ABC"), ObjectKind::Snapshots),
            (format!("{NODES_DIR}/ab/cd"), ObjectKind::Nodes),
            (format!("{CHUNK_REFS_DIR}/ab/cd"), ObjectKind::ChunkRefs),
            (format!("{INDEX_BASE_DIR}/ab"), ObjectKind::IndexBase),
            (format!("{INDEX_DELTA_DIR}/ab"), ObjectKind::IndexDelta),
            (format!("{CHUNKS_FILE_PATH}/x"), ObjectKind::Chunks),
            (format!("{MANIFESTS_FILE_PATH}/x"), ObjectKind::Manifests),
            (format!("{TRANSACTION_LOGS_FILE_PATH}/x"), ObjectKind::Transactions),
            (RECENT.to_string(), ObjectKind::Recent),
            ("recent/x".to_string(), ObjectKind::Other),
            (catalog_root_path(7), ObjectKind::Catalog),
            (format!("{CATALOG_SNAPSHOTS_DIR}/ab/cd/x"), ObjectKind::Catalog),
            (format!("{CATALOG_OPS_DIR}/ab/cd/x"), ObjectKind::Catalog),
            // list prefixes, with or without the trailing slash
            (format!("{NODES_DIR}/"), ObjectKind::Nodes),
            ("/snapshots".to_string(), ObjectKind::Snapshots),
            ("indexes".to_string(), ObjectKind::Other),
            ("repo/x".to_string(), ObjectKind::Other),
            (String::new(), ObjectKind::Other),
        ];
        for (key, kind) in cases {
            assert_eq!(ObjectKind::of_key(&key), kind, "{key}");
        }
        // the table is indexed by discriminant
        for (i, k) in ObjectKind::ALL.iter().enumerate() {
            assert_eq!(*k as usize, i);
        }
        for (i, o) in OpClass::ALL.iter().enumerate() {
            assert_eq!(*o as usize, i);
        }
    }

    #[tokio::test]
    async fn counts_requests_and_bytes_by_kind_and_op() {
        use tokio::io::AsyncReadExt as _;

        let storage = MeteringStorage::new(new_in_memory_storage().await.unwrap());
        let settings = storage.default_settings().await.unwrap();
        let ctx = StorageContext::unattributed(&settings);
        let put = |path: &'static str, body: &'static [u8]| {
            storage.put_object(
                &ctx,
                path,
                Bytes::from_static(body),
                None,
                vec![],
                WriteHint::Atomic,
            )
        };
        put("snapshots/AAA", b"hello").await.unwrap();
        put("nodes/x/y", b"abc").await.unwrap();
        put("repo", b"info").await.unwrap();

        let stream = storage.get_object_range(&ctx, "snapshots/AAA", None).await.unwrap();
        let _: Vec<Bytes> = stream.try_collect().await.unwrap();
        match storage.get_object_conditional(&ctx, "repo", None).await.unwrap() {
            GetModifiedResult::Modified { mut data, .. } => {
                let mut body = Vec::new();
                data.read_to_end(&mut body).await.unwrap();
                assert_eq!(body, b"info");
            }
            GetModifiedResult::OnLatestVersion => panic!("expected the object"),
        }
        let _: Vec<_> = storage
            .list_objects(&ctx, "nodes/")
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        storage.get_object_last_modified(&ctx, "nodes/x/y").await.unwrap();
        storage.delete_batch(&ctx, "nodes", vec![("x/y".to_string(), 3)]).await.unwrap();

        let t = |requests, bytes| Traffic { requests, bytes };
        let expected = BTreeMap::from([
            ((ObjectKind::Repo, OpClass::Get), t(1, 4)),
            ((ObjectKind::Repo, OpClass::Put), t(1, 4)),
            ((ObjectKind::Snapshots, OpClass::Get), t(1, 5)),
            ((ObjectKind::Snapshots, OpClass::Put), t(1, 5)),
            ((ObjectKind::Nodes, OpClass::Head), t(1, 0)),
            ((ObjectKind::Nodes, OpClass::Put), t(1, 3)),
            ((ObjectKind::Nodes, OpClass::List), t(1, 0)),
            ((ObjectKind::Nodes, OpClass::Delete), t(1, 0)),
        ]);
        assert_eq!(storage.counters(), expected);
        // the bytes of the conditional GET reach the per-method report too
        assert_eq!(storage.snapshot().per_op["get_object_conditional"].bytes_read, 4);

        storage.reset();
        assert!(storage.counters().is_empty());
    }
}
