//! Parallel listing of the typed object ids under a repository prefix.
//!
//! [`list_object_ids`] is the entry point: given a `Storage`, a prefix such as
//! `chunks` and a concurrency, it yields every object under the prefix as a
//! typed [`ListInfo`], unordered. On backends that list id prefixes natively
//! the work fans out over a pool of tasks, one id prefix at a time, so the
//! parsing of listing responses spreads over cores; elsewhere it is one plain
//! listing.

use std::{
    fmt,
    num::NonZeroU16,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_stream::try_stream;
use futures::{
    Stream, StreamExt as _, TryStreamExt as _, future::ready, stream::BoxStream,
};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};
use tokio::sync::mpsc;

use crate::rt::{JoinError, JoinSet};
use tracing::debug;

use crate::{
    Storage,
    format::{
        ChunkId, FileTypeTag, OBJECT_ID_ONE_CHAR_PREFIXES, OBJECT_ID_TWO_CHAR_PREFIXES,
        ObjectId, SnapshotId,
        v3::{
            ids::{
                WriterId, chunk_name, fanout_name, parse_chunk_name, snapshot_fanout_name,
            },
            page::PageId,
        },
    },
    repository::RepositoryResult,
    storage::{self, AttributionLabels, ListInfo, StorageContext},
};

/// About ten listing streams keep one core busy parsing responses, so the
/// default scales with the machine, within [32, 256].
pub fn default_list_concurrency() -> NonZeroU16 {
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
    let n = (cores * 8).clamp(32, 256);
    NonZeroU16::new(n as u16).unwrap_or(NonZeroU16::MIN)
}

/// One S3 page.
const LIST_PAGE_SIZE: usize = 1_000;

/// The single id prefix [`list_object_ids`] probes to size its fan-out: `"00"`,
/// the lexicographically first two-character prefix, which is why the slice is
/// the head of the sorted list.
static PROBE_ID_PREFIX: LazyLock<&'static [String]> =
    LazyLock::new(|| &OBJECT_ID_TWO_CHAR_PREFIXES[..1]);

/// Unordered. Lists id prefixes on `concurrency` tasks.
///
/// A fixed concurrency doesn't work well, if you choose 1024
/// and the repo has < 1k objects, you wasted (and paid) for
/// 1023 request. So we probe with a two character prefix initially,
/// 00, if it comes full, it deserves all the concurrency.
///
/// Dropping the result stream drops all tasks.
pub(crate) async fn list_object_ids<'a, Id>(
    storage: &'a Arc<dyn Storage + Send + Sync>,
    ctx: &StorageContext<'_>,
    prefix: &str,
    concurrency: NonZeroU16,
) -> RepositoryResult<BoxStream<'a, RepositoryResult<ListInfo<Id>>>>
where
    Id: ListedId + Send + fmt::Debug + 'static,
{
    if !storage.lists_id_prefixes_natively() {
        // one pass over the prefix; fanning out would repeat the full listing
        let stream = storage.list_objects(ctx, prefix).await.inject()?;
        return Ok(translate_list_infos(stream.map(|r| r.inject())));
    }

    let probe = storage
        .list_objects_with_id_prefixes(ctx, prefix, *PROBE_ID_PREFIX)
        .await
        .inject()?;
    let probed = probe
        .take(LIST_PAGE_SIZE)
        .try_fold(0usize, |n, _| ready(Ok(n + 1)))
        .await
        .inject()?;
    let prefixes: &'static [String] = if probed >= LIST_PAGE_SIZE {
        OBJECT_ID_TWO_CHAR_PREFIXES.as_slice()
    } else {
        OBJECT_ID_ONE_CHAR_PREFIXES.as_slice()
    };
    debug!(
        prefix,
        probed,
        fan_out = prefixes.len(),
        concurrency = concurrency.get(),
        "listing object ids"
    );

    let storage = Arc::clone(storage);
    let settings = ctx.settings.clone();
    let labels = ctx.attribution.labels.clone();
    let prefix = prefix.to_string();

    let workers_n = (concurrency.get() as usize).min(prefixes.len());
    // room for every worker to have one page queued while it fetches the next
    let (tx, rx) = mpsc::channel::<Vec<ListInfo<Id>>>(2 * workers_n);
    let next = Arc::new(AtomicUsize::new(0));
    let mut workers: JoinSet<RepositoryResult<()>> = JoinSet::new();
    for _ in 0..workers_n {
        workers.spawn(list_prefixes_worker(
            Arc::clone(&storage),
            settings.clone(),
            labels.clone(),
            prefix.clone(),
            prefixes,
            Arc::clone(&next),
            tx.clone(),
        ));
    }
    drop(tx);

    let stream = try_stream! {
        let mut workers = workers;
        let mut rx = rx;
        loop {
            let event = tokio::select! {
                biased;
                Some(joined) = workers.join_next() => ListEvent::Worker(joined),
                page = rx.recv() => ListEvent::Page(page),
            };
            match event {
                // a worker finishing means it ran out of prefixes, unless it failed
                ListEvent::Worker(joined) => { joined.capture()??; }
                ListEvent::Page(Some(page)) => {
                    for info in page {
                        yield info;
                    }
                }
                ListEvent::Page(None) => break,
            }
        }
        while let Some(joined) = workers.join_next().await {
            joined.capture()??;
        }
    };
    Ok(stream.boxed())
}

/// An id read from a listed object name.
pub(crate) trait ListedId: Sized {
    /// `None` unless `name` is exactly the id's canonical encoding: every
    /// listed id is a GC deletion candidate, and GC deletes by the canonical
    /// name, so a lenient parse could delete another object than the one
    /// listed.
    fn from_listed_name(name: &str) -> Option<Self>;
}

impl<const SIZE: usize, T: FileTypeTag> ListedId for ObjectId<SIZE, T> {
    fn from_listed_name(name: &str) -> Option<Self> {
        Self::from_canonical_str(name)
    }
}

/// A snapshot object of spec version 3, listed under `snapshots/`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ListedSnapshot(pub(crate) SnapshotId);

/// A page of spec version 3, listed under its tree's directory.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ListedPage(pub(crate) PageId);

/// A native chunk of spec version 3, listed under `chunks/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ListedChunk {
    pub(crate) writer: WriterId,
    pub(crate) seq: u64,
}

// Each prints its key under the listed directory, `xx/yy/<name>`: the deleter
// deletes what a listed id prints.
impl fmt::Display for ListedSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&snapshot_fanout_name(&self.0))
    }
}

impl fmt::Display for ListedPage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&fanout_name(&self.0.to_string()))
    }
}

impl fmt::Display for ListedChunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&fanout_name(&chunk_name(&self.writer, self.seq)))
    }
}

fn last_segment(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

/// `listed` if `name` is exactly the key it prints.
fn at_its_key<T: fmt::Display>(listed: T, name: &str) -> Option<T> {
    (listed.to_string() == name).then_some(listed)
}

impl ListedId for ListedSnapshot {
    fn from_listed_name(name: &str) -> Option<Self> {
        let id = SnapshotId::from_canonical_str(last_segment(name))?;
        at_its_key(ListedSnapshot(id), name)
    }
}

impl ListedId for ListedPage {
    fn from_listed_name(name: &str) -> Option<Self> {
        let id = PageId::from_canonical_str(last_segment(name))?;
        at_its_key(ListedPage(id), name)
    }
}

impl ListedId for ListedChunk {
    fn from_listed_name(name: &str) -> Option<Self> {
        let (writer, seq) = parse_chunk_name(last_segment(name))?;
        at_its_key(ListedChunk { writer, seq }, name)
    }
}

/// A chunk object listed under `chunks/`: a native chunk of spec version 3, or a
/// chunk Icechunk 2 wrote, which an upgraded repository still references.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum ListedAnyChunk {
    Native(ListedChunk),
    V2(ChunkId),
}

impl fmt::Display for ListedAnyChunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ListedAnyChunk::Native(chunk) => chunk.fmt(f),
            ListedAnyChunk::V2(id) => id.fmt(f),
        }
    }
}

impl ListedId for ListedAnyChunk {
    fn from_listed_name(name: &str) -> Option<Self> {
        // a native chunk is below two directories, an Icechunk 2 chunk is not
        if name.contains('/') {
            ListedChunk::from_listed_name(name).map(ListedAnyChunk::Native)
        } else {
            ChunkId::from_canonical_str(name).map(ListedAnyChunk::V2)
        }
    }
}

pub(crate) fn convert_list_item<Id: ListedId>(
    item: &ListInfo<String>,
) -> Option<ListInfo<Id>> {
    let converted = Id::from_listed_name(item.id.as_str()).map(|id| ListInfo {
        id,
        created_at: item.created_at,
        size_bytes: item.size_bytes,
    });
    if converted.is_none() {
        debug!(list_info = ?item, "Ignoring a listed name that isn't a canonical object id");
    }
    converted
}

pub(crate) fn translate_list_infos<'a, Id>(
    s: impl Stream<Item = RepositoryResult<ListInfo<String>>> + Send + 'a,
) -> BoxStream<'a, RepositoryResult<ListInfo<Id>>>
where
    Id: ListedId + Send + fmt::Debug + 'a,
{
    s.try_filter_map(|info| async move { Ok(convert_list_item(&info)) }).boxed()
}

/// One step of the listing fan-out loop. `select!` arms cannot `yield`, so
/// they hand the outcome to the loop body, which does.
enum ListEvent<T> {
    Worker(Result<RepositoryResult<()>, JoinError>),
    Page(Option<T>),
}

/// Lists one id prefix at a time from the shared queue until it is empty,
/// parsing ids and sending one `Vec` per page. Stops silently when the
/// receiver is gone: the consumer dropped the stream.
async fn list_prefixes_worker<Id>(
    storage: Arc<dyn Storage + Send + Sync>,
    settings: storage::Settings,
    labels: AttributionLabels,
    prefix: String,
    prefixes: &'static [String],
    next: Arc<AtomicUsize>,
    tx: mpsc::Sender<Vec<ListInfo<Id>>>,
) -> RepositoryResult<()>
where
    Id: ListedId + Send + fmt::Debug + 'static,
{
    let ctx = StorageContext::without_node(&settings, &labels);
    loop {
        let i = next.fetch_add(1, Ordering::Relaxed);
        let Some(id_prefix) = prefixes.get(i..=i) else { return Ok(()) };
        let stream = storage
            .list_objects_with_id_prefixes(&ctx, &prefix, id_prefix)
            .await
            .inject()?;
        // the backend yields a whole page at once, so `ready_chunks` groups by page
        let mut pages = stream.ready_chunks(LIST_PAGE_SIZE);
        while let Some(items) = pages.next().await {
            let mut page = Vec::with_capacity(items.len());
            for item in items {
                let item = item.inject()?;
                page.extend(convert_list_item(&item));
            }
            if tx.send(page).await.is_err() {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::{
        Repository,
        asset_manager::AssetManager,
        format::{
            ChunkId, SnapshotId,
            format_constants::SpecVersionBin,
            v3::{
                ids::{WriterId, chunk_name},
                page::PageId,
            },
        },
        storage::{
            latency::LatencyStorage, logging::LoggingStorage, new_in_memory_storage,
        },
    };
    #[cfg(not(feature = "shuttle"))]
    use crate::{
        config::Ic3Config,
        format::{ChunkIndices, Path, manifest::ChunkPayload, snapshot::ArrayShape},
        ic3::{pages::PageDir, test_utils::create_v3},
        storage::{Settings, StorageContext, WriteHint},
    };

    /// A repo with `n` zero-byte chunks whose ids all start with `"0"`, or with
    /// `"00"` when `two_char`, which is the prefix the probe lists: so the probe
    /// page is full when `two_char` and `n >= 1000`.
    #[cfg(not(feature = "shuttle"))]
    async fn repo_with_chunks_under_first_prefix(
        backend: &Arc<dyn Storage + Send + Sync>,
        n: usize,
        two_char: bool,
    ) -> Arc<AssetManager> {
        let repo = Repository::create(Arc::clone(backend)).execute().await.unwrap();
        let am = Arc::clone(repo.asset_manager());
        for _ in 0..n {
            let mut id = ChunkId::random();
            // base32 packs 5 bits per character: the first is byte 0's top 5
            // bits, the second spans byte 0's low 3 and byte 1's top 2
            if two_char {
                id.0[0] = 0;
                id.0[1] &= 0x3F;
            } else {
                id.0[0] &= 0x07;
            }
            am.write_chunk("a", &[0], id, Bytes::new()).await.unwrap();
        }
        am
    }

    #[cfg(not(feature = "shuttle"))]
    fn list_calls(logging: &LoggingStorage) -> usize {
        logging
            .fetch_operations()
            .into_iter()
            .filter(|(op, _)| op == "list_objects_with_id_prefixes")
            .count()
    }

    #[tokio_test]
    async fn small_repo_lists_with_32_prefixes() {
        let backend: Arc<dyn Storage + Send + Sync> =
            new_in_memory_storage().await.unwrap();
        let am = repo_with_chunks_under_first_prefix(&backend, 50, false).await;
        let (logging, lam) = crate::test_utils::fanning_out_logging_asset_manager(
            &backend,
            am.storage_settings().clone(),
            SpecVersionBin::V2,
        );
        let ids: Vec<ChunkId> = lam
            .list_chunks_with_concurrency(NonZeroU16::new(8).unwrap())
            .await
            .unwrap()
            .map_ok(|i| i.id)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(ids.len(), 50);
        assert_eq!(list_calls(&logging), 1 + 32, "probe plus one call per prefix");
    }

    #[tokio_test]
    async fn full_probe_page_lists_with_1024_prefixes() {
        let backend: Arc<dyn Storage + Send + Sync> =
            new_in_memory_storage().await.unwrap();
        let am = repo_with_chunks_under_first_prefix(&backend, 1000, true).await;
        let (logging, lam) = crate::test_utils::fanning_out_logging_asset_manager(
            &backend,
            am.storage_settings().clone(),
            SpecVersionBin::V2,
        );
        let ids: Vec<ChunkId> = lam
            .list_chunks_with_concurrency(NonZeroU16::new(64).unwrap())
            .await
            .unwrap()
            .map_ok(|i| i.id)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(ids.len(), 1000);
        assert_eq!(list_calls(&logging), 1 + 1024);
        // every id exactly once
        let unique: std::collections::HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), 1000);
    }

    #[tokio_test]
    async fn concurrency_does_not_change_the_result() {
        let backend: Arc<dyn Storage + Send + Sync> =
            new_in_memory_storage().await.unwrap();
        let written = repo_with_chunks_under_first_prefix(&backend, 300, false).await;
        let (_logging, am) = crate::test_utils::fanning_out_logging_asset_manager(
            &backend,
            written.storage_settings().clone(),
            SpecVersionBin::V2,
        );
        let one: std::collections::HashSet<ChunkId> = am
            .list_chunks_with_concurrency(NonZeroU16::MIN)
            .await
            .unwrap()
            .map_ok(|i| i.id)
            .try_collect()
            .await
            .unwrap();
        let many: std::collections::HashSet<ChunkId> = am
            .list_chunks_with_concurrency(NonZeroU16::new(64).unwrap())
            .await
            .unwrap()
            .map_ok(|i| i.id)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(one.len(), 300);
        assert_eq!(one, many);
        let default_: std::collections::HashSet<ChunkId> =
            am.list_chunks().await.unwrap().map_ok(|i| i.id).try_collect().await.unwrap();
        assert_eq!(default_, many);
    }

    #[tokio_test]
    async fn dropping_the_stream_stops_the_workers() {
        let backend: Arc<dyn Storage + Send + Sync> =
            new_in_memory_storage().await.unwrap();
        let written = repo_with_chunks_under_first_prefix(&backend, 1000, false).await;
        // an in-memory listing finishes before the first page is consumed, so
        // slow it down: otherwise the workers are already gone and a dropped
        // stream proves nothing
        let slow: Arc<dyn Storage + Send + Sync> =
            Arc::new(LatencyStorage::new(Arc::clone(&backend), 0, 50));
        let (logging, am) = crate::test_utils::fanning_out_logging_asset_manager(
            &slow,
            written.storage_settings().clone(),
            SpecVersionBin::V2,
        );
        // every worker holds a clone of the storage `Arc`, so the count coming
        // back down is the observable proof that they were dropped
        let idle = Arc::strong_count(&logging);
        let mut stream =
            am.list_chunks_with_concurrency(NonZeroU16::new(16).unwrap()).await.unwrap();
        let first = stream.try_next().await.unwrap();
        assert!(first.is_some());
        assert!(
            Arc::strong_count(&logging) > idle,
            "workers should be holding storage clones while listing"
        );
        // the JoinSet lives inside the stream and aborts its tasks on drop, but
        // the runtime drops the aborted futures on its own schedule
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&logging) != idle {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("aborted workers should drop their storage clones");

        let n = am
            .list_chunks()
            .await
            .unwrap()
            .try_fold(0usize, |n, _| async move { Ok(n + 1) })
            .await
            .unwrap();
        assert_eq!(n, 1000);
    }

    /// A backend that only filters a full listing must be listed once, not
    /// once per id prefix: the fan-out would repeat the whole listing.
    #[tokio_test]
    async fn backend_without_native_prefixes_lists_once() {
        let backend: Arc<dyn Storage + Send + Sync> =
            new_in_memory_storage().await.unwrap();
        let written = repo_with_chunks_under_first_prefix(&backend, 50, false).await;
        assert!(
            !backend.lists_id_prefixes_natively(),
            "the in-memory backend filters, it does not list prefixes server side"
        );
        let (logging, am) = crate::test_utils::logging_asset_manager(
            &backend,
            written.storage_settings().clone(),
            SpecVersionBin::V2,
        );
        let ids: Vec<ChunkId> = am
            .list_chunks_with_concurrency(NonZeroU16::new(64).unwrap())
            .await
            .unwrap()
            .map_ok(|i| i.id)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(ids.len(), 50);
        let ops = logging.fetch_operations();
        let plain = ops.iter().filter(|(op, _)| op == "list_objects").count();
        assert_eq!(plain, 1, "exactly one full listing");
        assert_eq!(list_calls(&logging), 0, "no prefixed listing, not even a probe");
    }

    /// The probe must be exactly one prefix, the smallest two-character one,
    /// so that "a full probe page" means every prefix holds at least a page.
    #[test]
    fn probe_prefix_is_the_smallest_two_char_prefix() {
        assert_eq!(*PROBE_ID_PREFIX, ["00".to_string()].as_slice());
        assert_eq!(
            PROBE_ID_PREFIX[0],
            *OBJECT_ID_TWO_CHAR_PREFIXES.iter().min().expect("non-empty table")
        );
        assert!(OBJECT_ID_TWO_CHAR_PREFIXES.is_sorted());
        assert_eq!(
            OBJECT_ID_TWO_CHAR_PREFIXES.len(),
            OBJECT_ID_ONE_CHAR_PREFIXES.len().pow(2)
        );
    }

    #[test]
    fn ic3_names_are_listed_only_at_their_canonical_key() {
        let id = SnapshotId::new([0xAB; 12]);
        let text = id.to_string();
        let key = format!("{}/{}/{text}", &text[10..12], &text[12..14]);
        assert_eq!(
            ListedSnapshot::from_listed_name(&key),
            Some(ListedSnapshot(id.clone()))
        );
        assert_eq!(ListedSnapshot(id).to_string(), key);
        let bad = [
            text.clone(),            // the Icechunk 2 layout
            format!("00/00/{text}"), // another directory
            key.to_lowercase(),
            format!("{key}/x"),
            format!("x/{key}"),
        ];
        for name in &bad {
            assert_eq!(ListedSnapshot::from_listed_name(name), None, "{name}");
        }

        let page = PageId::new([0xCD; 12]);
        let text = page.to_string();
        let key = format!("{}/{}/{text}", &text[0..2], &text[2..4]);
        assert_eq!(ListedPage::from_listed_name(&key), Some(ListedPage(page.clone())));
        assert_eq!(ListedPage(page).to_string(), key);
        for name in [text.clone(), format!("00/00/{text}"), key.to_lowercase()] {
            assert_eq!(ListedPage::from_listed_name(&name), None, "{name}");
        }

        let chunk = ListedChunk { writer: WriterId([0xAB; 16]), seq: 7 };
        let name = chunk_name(&chunk.writer, chunk.seq);
        let key = format!("{}/{}/{name}", &name[0..2], &name[2..4]);
        assert_eq!(ListedChunk::from_listed_name(&key), Some(chunk));
        assert_eq!(chunk.to_string(), key);
        // a name with another hash prefix, in the directories that prefix gives
        let first = if name.starts_with('0') { '1' } else { '0' };
        let forged = format!("{first}{}", &name[1..]);
        let forged_key = format!("{}/{}/{forged}", &forged[0..2], &forged[2..4]);
        for bad in [name.clone(), format!("00/00/{name}"), forged_key] {
            assert_eq!(ListedChunk::from_listed_name(&bad), None, "{bad}");
        }
    }

    #[test]
    fn chunks_of_both_kinds_are_listed_at_their_canonical_key() {
        let native = ListedChunk { writer: WriterId([0xAB; 16]), seq: 7 };
        let name = chunk_name(&native.writer, native.seq);
        let key = format!("{}/{}/{name}", &name[0..2], &name[2..4]);
        assert_eq!(
            ListedAnyChunk::from_listed_name(&key),
            Some(ListedAnyChunk::Native(native))
        );
        assert_eq!(ListedAnyChunk::Native(native).to_string(), key);

        let id = ChunkId::new([0xCD; 12]);
        let text = id.to_string();
        assert_eq!(
            ListedAnyChunk::from_listed_name(&text),
            Some(ListedAnyChunk::V2(id.clone()))
        );
        assert_eq!(ListedAnyChunk::V2(id).to_string(), text);

        let bad = [
            name.clone(),            // a native name outside its directories
            format!("00/00/{name}"), // a native name in other directories
            format!("{}/{}/{text}", &text[0..2], &text[2..4]), // an id in directories
            text.to_lowercase(),
            format!("{text}0"),
            "ZZ/ZZ/NOTACHUNK".to_string(),
            String::new(),
        ];
        for name in &bad {
            assert_eq!(ListedAnyChunk::from_listed_name(name), None, "{name}");
        }
    }

    #[cfg(not(feature = "shuttle"))]
    #[tokio_test]
    async fn ic3_objects_are_listed_through_their_fan_out()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let ic3 = Ic3Config {
            in_record_refs_max_bytes: Some(256),
            chunk_refs_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(1 << 10),
            ..Ic3Config::default()
        };
        let repo = create_v3(&backend, &ic3).await?;
        let mut session = repo.writable_session("main").await?;
        session
            .add_group(
                Path::root(),
                Bytes::from_static(
                    br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#,
                ),
            )
            .await?;
        let path = Path::new("/a")?;
        let meta = serde_json::to_vec(&serde_json::json!({
            "zarr_format": 3, "node_type": "array", "shape": [2000], "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
        }))?;
        let shape = ArrayShape::new([(2000, 2000)]).expect("shape");
        session.add_array(path.clone(), shape, None, meta.into()).await?;
        // one stored chunk, over the inline threshold, and enough refs for
        // chunk-refs pages
        let coords = ChunkIndices(vec![0]);
        let stored =
            session.get_chunk_writer(&path, &coords)?(Bytes::from(vec![7u8; 1024]))
                .await?;
        let ChunkPayload::Native(native) = &stored else { panic!("a native chunk") };
        let native = ListedChunk { writer: native.writer, seq: native.seq };
        session.set_chunk_ref(path.clone(), coords, Some(stored.clone())).await?;
        for i in 1..2000u32 {
            let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
            session
                .set_chunk_ref(path.clone(), ChunkIndices(vec![i]), Some(payload))
                .await?;
        }
        let commit = session.commit("refs").execute().await?;
        let snap = repo.asset_manager().fetch_snapshot_v3(&commit).await?;
        assert!(snap.data.chunk_refs.object_count >= 2);
        // a chunk as Icechunk 2 wrote it, at `chunks/<id>`
        let v2_chunk = ChunkId::random();
        repo.asset_manager()
            .write_chunk("/a", &[1], v2_chunk.clone(), Bytes::from_static(b"icechunk 2"))
            .await?;

        // keys that are not canonical names of their directory
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for stray in [
            format!("snapshots/{commit}"),
            "chunks/ZZ/ZZ/NOTACHUNK".to_string(),
            "chunk-refs/ZZ/ZZ/NOTAPAGE".to_string(),
        ] {
            backend
                .put_object(
                    &ctx,
                    &stray,
                    Bytes::new(),
                    None,
                    Vec::new(),
                    WriteHint::NewObject,
                )
                .await?;
        }

        let concurrency = NonZeroU16::new(8).unwrap();
        let v3 = SpecVersionBin::V3;
        let plain =
            crate::test_utils::logging_asset_manager(&backend, settings.clone(), v3).1;
        let fanned = crate::test_utils::fanning_out_logging_asset_manager(
            &backend,
            settings.clone(),
            v3,
        )
        .1;
        for am in [plain, fanned] {
            let mut snapshots: Vec<SnapshotId> = am
                .list_ic3_snapshots(concurrency)
                .await?
                .map_ok(|info| info.id.0)
                .try_collect()
                .await?;
            snapshots.sort();
            let mut expected = vec![
                repo.lookup_snapshot(&commit).await?.parent_id.unwrap(),
                commit.clone(),
            ];
            expected.sort();
            assert_eq!(snapshots, expected);
            // the public lister reads the same objects
            let mut public: Vec<SnapshotId> =
                am.list_snapshots().await?.map_ok(|info| info.id).try_collect().await?;
            public.sort();
            assert_eq!(public, expected);

            let pages: Vec<ListInfo<ListedPage>> = am
                .list_ic3_pages(PageDir::ChunkRefs, concurrency)
                .await?
                .try_collect()
                .await?;
            assert_eq!(pages.len() as u64, snap.data.chunk_refs.object_count);
            assert!(pages.iter().all(|page| page.size_bytes > 0));
            let nodes: Vec<ListInfo<ListedPage>> = am
                .list_ic3_pages(PageDir::Nodes, concurrency)
                .await?
                .try_collect()
                .await?;
            assert_eq!(nodes.len() as u64, snap.data.nodes.object_count);

            let mut all: Vec<ListedAnyChunk> = am
                .list_all_chunks(concurrency)
                .await?
                .map_ok(|info| info.id)
                .try_collect()
                .await?;
            all.sort_by_key(|chunk| matches!(chunk, ListedAnyChunk::V2(_)));
            assert_eq!(
                all,
                [ListedAnyChunk::Native(native), ListedAnyChunk::V2(v2_chunk.clone())]
            );
        }
        Ok(())
    }

    #[test]
    fn default_list_concurrency_is_clamped() {
        let n = default_list_concurrency().get();
        assert!((32..=256).contains(&n));
    }
}
