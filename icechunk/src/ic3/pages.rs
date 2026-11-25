//! Page directories and the two-tier page cache (format design §9.5, P7).

use std::sync::Arc;

use bytes::Bytes;
use quick_cache::{Weighter, sync::Cache};

use super::snapshot::SnapshotV3;
use crate::format::v3::{
    ids::{CHUNK_REFS_DIR, INDEX_BASE_DIR, INDEX_DELTA_DIR, NODES_DIR, fanout_path},
    page::{Page, PageId},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PageDir {
    Nodes,
    ChunkRefs,
    IndexBase,
    IndexDelta,
}

impl PageDir {
    pub fn prefix(&self) -> &'static str {
        match self {
            PageDir::Nodes => NODES_DIR,
            PageDir::ChunkRefs => CHUNK_REFS_DIR,
            PageDir::IndexBase => INDEX_BASE_DIR,
            PageDir::IndexDelta => INDEX_DELTA_DIR,
        }
    }

    pub fn path(&self, id: &PageId) -> String {
        fanout_path(self.prefix(), &id.to_string())
    }
}

/// An uploaded page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredPage {
    pub id: PageId,
    pub stored_len: u64,
}

/// A decoded object held by the decoded tier.
#[derive(Clone, Debug)]
pub(crate) enum Decoded {
    /// With its stored length.
    Page(Arc<Page>, u64),
    /// With its decoded payload length.
    Snapshot(Arc<SnapshotV3>, u64),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct StoredWeighter;

impl Weighter<PageId, Bytes> for StoredWeighter {
    fn weight(&self, _: &PageId, val: &Bytes) -> u64 {
        val.len() as u64
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct DecodedWeighter;

impl Weighter<PageId, Decoded> for DecodedWeighter {
    fn weight(&self, _: &PageId, val: &Decoded) -> u64 {
        match val {
            Decoded::Page(p, _) => p.decoded_len() as u64,
            Decoded::Snapshot(_, len) => *len,
        }
    }
}

/// Stored objects keyed by id, weighed by their stored length, and decoded pages and
/// snapshots, weighed by their decoded payload length. Page and snapshot ids are
/// random 12-byte ids, so one key space serves both.
pub struct PageCache {
    pub(crate) compressed: Arc<Cache<PageId, Bytes, StoredWeighter>>,
    pub(crate) decoded: Arc<Cache<PageId, Decoded, DecodedWeighter>>,
}

/// Typical stored and decoded sizes, to size the caches' item tables.
const TYPICAL_STORED: u64 = 256 << 10;
const TYPICAL_DECODED: u64 = 1 << 20;

fn estimated_items(capacity: u64, typical: u64) -> usize {
    usize::try_from((capacity / typical).clamp(1, 1 << 20)).unwrap_or(1)
}

impl PageCache {
    pub fn new(compressed_bytes: u64, decoded_bytes: u64) -> Self {
        PageCache {
            compressed: Arc::new(Cache::with_weighter(
                estimated_items(compressed_bytes, TYPICAL_STORED),
                compressed_bytes,
                StoredWeighter,
            )),
            decoded: Arc::new(Cache::with_weighter(
                estimated_items(decoded_bytes, TYPICAL_DECODED),
                decoded_bytes,
                DecodedWeighter,
            )),
        }
    }

    pub fn clear(&self) {
        self.compressed.clear();
        self.decoded.clear();
    }
}

impl std::fmt::Debug for PageCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageCache")
            .field("compressed_bytes", &self.compressed.capacity())
            .field("decoded_bytes", &self.decoded.capacity())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use icechunk_macros::tokio_test;

    use super::PageDir;
    use crate::{
        Storage,
        asset_manager::AssetManager,
        config::Ic3Config,
        format::{
            Path,
            format_constants::SpecVersionBin,
            v3::{
                fields::split_doc,
                keys::node_key,
                page::{LeafEntries, ObjectKind, build_leaf},
                record::{NodeRecord, RecordBody},
            },
        },
        ic3::snapshot::SnapshotV3,
        new_in_memory_storage,
        storage::{Settings, metering::MeteringStorage},
    };

    fn gets(storage: &MeteringStorage) -> u64 {
        storage.snapshot().per_op.get("get_object_range").map_or(0, |s| s.requests)
    }

    fn manager(storage: &Arc<MeteringStorage>, cache: (u64, u64)) -> AssetManager {
        let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(storage) as _;
        AssetManager::new_no_cache(
            storage,
            Settings::default(),
            SpecVersionBin::V3,
            3,
            16,
        )
        .with_ic3_config(Ic3Config {
            page_cache_compressed_bytes: Some(cache.0),
            page_cache_decoded_bytes: Some(cache.1),
            ..Ic3Config::default()
        })
    }

    fn group(path: &str, id: u8) -> NodeRecord {
        NodeRecord {
            key: node_key(&Path::new(path).unwrap()),
            id: crate::format::NodeId::new([id; 16]),
            doc: split_doc(br#"{"zarr_format":3,"node_type":"group"}"#).unwrap(),
            body: RecordBody::Group,
        }
    }

    #[tokio_test]
    async fn pages_are_fetched_once() -> Result<(), Box<dyn std::error::Error>> {
        let storage = Arc::new(MeteringStorage::new(new_in_memory_storage().await?));
        let mut records = vec![group("/a", 1), group("/a/b", 2), group("/c", 3)];
        records.sort_by(|a, b| a.key.cmp(&b.key));
        let payload = build_leaf(&LeafEntries::Node(records.clone()))?;
        let writer = manager(&storage, (1 << 20, 1 << 20));
        let stored =
            writer.write_ic3_page(PageDir::Nodes, ObjectKind::NodeLeaf, payload).await?;
        // The writer keeps the stored object.
        let page = writer
            .fetch_ic3_page(PageDir::Nodes, ObjectKind::NodeLeaf, &stored.id)
            .await?;
        assert_eq!(page.len(), 3);
        assert_eq!(gets(&storage), 0);

        for cache in [(1 << 20, 1 << 20), (1 << 20, 0), (0, 1 << 20)] {
            storage.reset();
            let reader = manager(&storage, cache);
            for _ in 0..2 {
                let page = reader
                    .fetch_ic3_page(PageDir::Nodes, ObjectKind::NodeLeaf, &stored.id)
                    .await?;
                let read: Vec<_> = (0..page.len())
                    .map(|i| page.node_record(i))
                    .collect::<Result<_, _>>()?;
                assert_eq!(read, records);
            }
            assert_eq!(gets(&storage), 1, "cache sizes {cache:?}");
            assert!(
                reader
                    .fetch_ic3_page(PageDir::Nodes, ObjectKind::BTreeLeaf, &stored.id)
                    .await
                    .is_err()
            );
        }

        storage.reset();
        let no_cache = manager(&storage, (0, 0));
        for _ in 0..2 {
            no_cache
                .fetch_ic3_page(PageDir::Nodes, ObjectKind::NodeLeaf, &stored.id)
                .await?;
        }
        assert_eq!(gets(&storage), 2);
        // Another directory holds no such page.
        assert!(
            no_cache
                .fetch_ic3_page(PageDir::ChunkRefs, ObjectKind::NodeLeaf, &stored.id)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio_test]
    async fn snapshots_round_trip_and_are_cached()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = Arc::new(MeteringStorage::new(new_in_memory_storage().await?));
        let mut data = SnapshotV3::initial();
        data.metadata = vec![("author".to_string(), br#""me""#.to_vec())];
        let writer = manager(&storage, (1 << 20, 1 << 20));
        assert_eq!(writer.write_snapshot_v3(&data).await?.data, data);
        // Written again: the existing object is kept.
        assert_eq!(writer.write_snapshot_v3(&data).await?.data, data);
        assert_eq!(writer.fetch_snapshot_v3(&data.id).await?.data, data);
        assert_eq!(gets(&storage), 0);

        storage.reset();
        let reader = manager(&storage, (1 << 20, 1 << 20));
        for _ in 0..2 {
            let snap = reader.fetch_snapshot_v3(&data.id).await?;
            assert_eq!(snap.data, data);
            let info = snap.info(None);
            assert_eq!(info.id, data.id);
            assert_eq!(info.parent_id, None);
            assert_eq!(info.flushed_at, data.flushed_at);
            assert_eq!(info.message, data.message);
            assert_eq!(info.metadata.get("author"), Some(&serde_json::json!("me")));
            assert!(info.pruned_ancestor_tx_logs.is_empty());
        }
        assert_eq!(gets(&storage), 1);
        // A snapshot id is not a page.
        assert!(
            reader
                .fetch_ic3_page(PageDir::Nodes, ObjectKind::NodeLeaf, &data.id)
                .await
                .is_err()
        );

        // Another write under the same id gets the stored snapshot back.
        let mut other = data.clone();
        other.message = "another".to_string();
        assert_eq!(writer.write_snapshot_v3(&other).await?.data, data);
        let fresh = manager(&storage, (0, 0));
        assert_eq!(fresh.write_snapshot_v3(&other).await?.data, data);
        assert_eq!(fresh.fetch_snapshot_v3(&data.id).await?.data, data);
        let mut new_id = other.clone();
        new_id.id = crate::format::SnapshotId::random();
        assert_eq!(fresh.write_snapshot_v3(&new_id).await?.data, new_id);

        let mut bad = SnapshotV3::initial();
        bad.id = crate::format::SnapshotId::random();
        bad.metadata = vec![("x".to_string(), b"not json".to_vec())];
        assert!(writer.write_snapshot_v3(&bad).await.is_err());
        Ok(())
    }
}
