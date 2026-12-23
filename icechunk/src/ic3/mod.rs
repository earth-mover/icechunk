//! Icechunk 3 (spec version 3): page I/O and cache, tree packing, tree reads,
//! copy-on-write tree updates, node reads, commits, index compaction and merges.

pub mod catalog;
pub mod commit;
pub mod compact;
pub(crate) mod convert;
pub mod cow;
pub mod diff;
pub mod index;
pub(crate) mod leaf_run;
pub mod logical;
pub(crate) mod mark;
pub mod merge;
pub mod moves;
pub mod pack;
pub mod pages;
pub mod query;
pub mod read;
#[cfg(test)]
mod request_count_tests;
pub mod snapshot;
pub mod tree;
#[cfg(test)]
mod unsupported_index_tests;

use std::fmt::Display;

use icechunk_types::ICResultExt as _;
use thiserror::Error;

use crate::{
    format::{IcechunkFormatErrorKind, Path, v3::V3Error},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    session::{SessionErrorKind, SessionResult},
};

/// Spec version 3 errors in what the caller passed in, not in stored data.
#[derive(Debug, Error)]
pub enum InvalidInput {
    #[error("invalid metadata of {path}: {message}")]
    Metadata { path: Path, message: String },
    #[error("invalid query: {0}")]
    Query(String),
    #[error("invalid index operation: {0}")]
    IndexOperation(String),
    #[error("strict index violation: {0}")]
    StrictIndex(String),
}

pub(crate) fn invalid_input<T>(input: InvalidInput) -> SessionResult<T> {
    Err(SessionErrorKind::InvalidInput(input)).capture()
}

pub(crate) fn v3_error(e: V3Error) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::FormatError(
        IcechunkFormatErrorKind::V3(e),
    ))
}

pub(crate) fn malformed(m: impl Display) -> RepositoryError {
    v3_error(V3Error::Malformed(m.to_string()))
}

pub(crate) fn invalid(m: impl Display) -> RepositoryError {
    v3_error(V3Error::Invalid(m.to_string()))
}

pub(crate) trait V3ResultExt<T> {
    fn or_repo(self) -> RepositoryResult<T>;
}

impl<T> V3ResultExt<T> for Result<T, V3Error> {
    fn or_repo(self) -> RepositoryResult<T> {
        self.map_err(v3_error)
    }
}

#[cfg(test)]
pub(crate) mod test_utils {
    use std::{
        fmt,
        ops::Range,
        pin::Pin,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::{Stream, stream::BoxStream};

    use super::{
        pack::{ClosePolicy, TreePolicy},
        snapshot::TreeSel,
    };
    use crate::{
        Repository, RepositoryConfig, Storage, StorageError,
        asset_manager::AssetManager,
        config::Ic3Config,
        format::{
            format_constants::SpecVersionBin,
            v3::{
                ids::{CATALOG_ROOTS_DIR, CHUNK_REFS_DIR, RECENT},
                page::{
                    ChildRef, LeafOrInternal, ObjectKind, Page, PageId, TreeRootData,
                },
            },
        },
        new_in_memory_storage,
        storage::{
            self, Confirmed, Confirmer, DeleteObjectsResult, GetModifiedResult, ListInfo,
            PutCondition, Settings, StorageContext, StorageErrorKind, StorageResult,
            VersionedUpdateResult, WriteHint,
            intercepting::{Intercept, InterceptingStorage},
            metering::MeteringStorage,
        },
    };

    type Backend<'a> = &'a (dyn Storage + Send + Sync);

    /// A request a [`Recorder`] sees.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Req {
        List,
        /// A conditional or a ranged GET.
        Get,
        Put,
        /// A conditional PUT.
        Create,
        Delete,
    }

    /// Fails the next `req` whose path starts with `prefix`. With `after`, only a
    /// request that a request matching `after` preceded since the last one.
    #[derive(Debug, Clone, Copy)]
    pub(crate) struct Fault {
        pub req: Req,
        pub prefix: &'static str,
        pub after: Option<(Req, &'static str)>,
    }

    /// Records every request with its path, and the repo-info requests in order; counts
    /// the page reads in flight, each delayed by `read_delay_ms`. Fails requests, hides
    /// objects from GETs and refuses writes on demand.
    #[derive(Default)]
    pub(crate) struct Recorder {
        repo_info: Mutex<Vec<&'static str>>,
        requests: Mutex<Vec<(Req, String)>>,
        /// With whether a request matching `after` came since the last match, and
        /// whether it stays until [`Self::disarm`].
        faults: Mutex<Vec<(Fault, bool, bool)>>,
        /// Paths whose next GET answers not found.
        hidden: Mutex<Vec<String>>,
        read_only: AtomicBool,
        pub read_delay_ms: AtomicU64,
        in_flight: AtomicUsize,
        pub max_in_flight: AtomicUsize,
        pub reads: AtomicUsize,
        pub chunk_refs_puts: AtomicUsize,
    }

    impl fmt::Debug for Recorder {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Recorder")
                .field("requests", &self.requests)
                .field("faults", &self.faults)
                .finish_non_exhaustive()
        }
    }

    impl Recorder {
        fn record(&self, op: &'static str) {
            self.repo_info.lock().expect("poison lock").push(op);
        }

        /// The repo-info requests since the last call.
        pub(crate) fn take(&self) -> Vec<&'static str> {
            std::mem::take(&mut *self.repo_info.lock().expect("poison lock"))
        }

        pub(crate) fn reset_reads(&self) {
            self.max_in_flight.store(0, Ordering::SeqCst);
            self.reads.store(0, Ordering::SeqCst);
        }

        /// Every request since the last call, in order.
        pub(crate) fn take_requests(&self) -> Vec<(Req, String)> {
            std::mem::take(&mut *self.requests.lock().expect("poison lock"))
        }

        pub(crate) fn arm(&self, fault: Fault) {
            self.faults.lock().expect("poison lock").push((fault, false, false));
        }

        /// Fails every request `fault` matches until [`Self::disarm`], as if the
        /// process crashed before them.
        pub(crate) fn crash(&self, fault: Fault) {
            self.faults.lock().expect("poison lock").push((fault, false, true));
        }

        pub(crate) fn disarm(&self) {
            self.faults.lock().expect("poison lock").clear();
        }

        /// The next GET of `path` answers not found.
        pub(crate) fn hide_next_get(&self, path: &str) {
            self.hidden.lock().expect("poison lock").push(path.to_string());
        }

        fn take_hidden(&self, path: &str) -> bool {
            let mut hidden = self.hidden.lock().expect("poison lock");
            match hidden.iter().position(|p| p == path) {
                Some(i) => {
                    hidden.remove(i);
                    true
                }
                None => false,
            }
        }

        pub(crate) fn set_read_only(&self, read_only: bool) {
            self.read_only.store(read_only, Ordering::SeqCst);
        }

        /// Records the request and fails it if a fault says so.
        fn request(&self, req: Req, path: &str) -> StorageResult<()> {
            self.requests.lock().expect("poison lock").push((req, path.to_string()));
            let mut faults = self.faults.lock().expect("poison lock");
            let mut failed = None;
            for (i, (fault, preceded, _)) in faults.iter_mut().enumerate() {
                if fault.after.is_some_and(|(r, p)| r == req && path.starts_with(p)) {
                    *preceded = true;
                }
                if failed.is_none() && fault.req == req && path.starts_with(fault.prefix)
                {
                    if fault.after.is_none() || *preceded {
                        failed = Some(i);
                    } else {
                        *preceded = false;
                    }
                }
            }
            match failed {
                Some(i) => {
                    if !faults[i].2 {
                        faults.remove(i);
                    }
                    Err(StorageError::capture(StorageErrorKind::Other(format!(
                        "injected failure of {req:?} {path}"
                    ))))
                }
                None => Ok(()),
            }
        }
    }

    #[async_trait]
    impl Intercept for Recorder {
        async fn can_write(&self, backend: Backend<'_>) -> StorageResult<bool> {
            Ok(!self.read_only.load(Ordering::SeqCst) && backend.can_write().await?)
        }

        async fn list_objects<'a>(
            &self,
            backend: Backend<'a>,
            ctx: &StorageContext<'_>,
            prefix: &str,
        ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
            self.request(Req::List, prefix)?;
            backend.list_objects(ctx, prefix).await
        }

        async fn get_object_conditional(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            path: &str,
            previous_version: Option<&storage::VersionInfo>,
        ) -> StorageResult<GetModifiedResult> {
            self.request(Req::Get, path)?;
            if path.starts_with(&format!("{CATALOG_ROOTS_DIR}/")) {
                self.record("GET");
            }
            if path == RECENT {
                self.record("GET recent");
            }
            if self.take_hidden(path) {
                return Err(StorageError::capture(StorageErrorKind::ObjectNotFound));
            }
            backend.get_object_conditional(ctx, path, previous_version).await
        }

        /// A confirm of a root that read, as `GET confirm`: the backend's own GET
        /// doesn't come through here.
        async fn confirm(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            path: &str,
            who: Confirmer,
            held: bool,
        ) -> StorageResult<Confirmed> {
            let confirmed = backend.confirm(ctx, path, who, held).await;
            if !matches!(confirmed, Ok(Confirmed::AsHeld))
                && path.starts_with(&format!("{CATALOG_ROOTS_DIR}/"))
            {
                self.record("GET confirm");
            }
            confirmed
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
            self.request(Req::Put, path)?;
            if path == RECENT {
                self.record("PUT recent");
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
            self.request(Req::Create, path)?;
            if path.starts_with(&format!("{CATALOG_ROOTS_DIR}/")) {
                self.record("PUT");
            }
            backend
                .put_object_conditional(
                    ctx,
                    path,
                    bytes,
                    content_type,
                    metadata,
                    condition,
                )
                .await
        }

        async fn delete_batch(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            prefix: &str,
            batch: Vec<(String, u64)>,
        ) -> StorageResult<DeleteObjectsResult> {
            self.request(Req::Delete, prefix)?;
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
            self.request(Req::Get, path)?;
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

    pub(crate) async fn recorded_storage()
    -> (Arc<dyn Storage + Send + Sync>, Arc<Recorder>) {
        let backend = new_in_memory_storage().await.expect("in-memory storage");
        let recorder = Arc::new(Recorder::default());
        let storage: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            backend,
            Arc::clone(&recorder) as Arc<dyn Intercept>,
        );
        (storage, recorder)
    }

    /// The bytes of `recent`.
    pub(crate) async fn recent_bytes(
        storage: &(dyn Storage + Send + Sync),
    ) -> Result<Bytes, Box<dyn std::error::Error>> {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let read = storage.get_object(&ctx, RECENT, None).await?;
        Ok(crate::asset_manager::async_reader_to_bytes(read, 0).await?)
    }

    /// Overwrites `recent` with `bytes`, as a writer whose `recent` write lost or
    /// failed leaves it.
    pub(crate) async fn put_recent(
        storage: &(dyn Storage + Send + Sync),
        bytes: Bytes,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        storage.put_object(&ctx, RECENT, bytes, None, vec![], WriteHint::Atomic).await?;
        Ok(())
    }

    pub(crate) async fn create_v3(
        storage: &Arc<dyn Storage + Send + Sync>,
        ic3: &Ic3Config,
    ) -> Result<Repository, Box<dyn std::error::Error>> {
        let config = RepositoryConfig { ic3: Some(*ic3), ..RepositoryConfig::default() };
        Ok(Repository::create(Arc::clone(storage))
            .spec_version(SpecVersionBin::V3)
            .config(config)
            .execute()
            .await?)
    }

    /// An asset manager over metered in-memory storage, with page caches.
    pub(crate) async fn metered_manager() -> (Arc<MeteringStorage>, AssetManager) {
        let backend = new_in_memory_storage().await.expect("in-memory storage");
        let metered = Arc::new(MeteringStorage::new(backend));
        let storage: Arc<dyn Storage + Send + Sync> = Arc::clone(&metered) as _;
        let am = AssetManager::new_no_cache(
            storage,
            Settings::default(),
            SpecVersionBin::V3,
            3,
            16,
        )
        .with_metadata_page_cache(64 << 20, 64 << 20);
        (metered, am)
    }

    pub(crate) fn tiny_policy(leaf: u64, internal: u64, root_budget: u64) -> TreePolicy {
        let close = |stored_target| ClosePolicy {
            stored_target,
            decoded_cap: 16 << 20,
            zstd_level: 3,
        };
        TreePolicy { leaf: close(leaf), internal: close(internal), root_budget }
    }

    /// A stored tree, walked by [`walk_tree`].
    pub(crate) struct Walked {
        /// In order.
        pub keys: Vec<Vec<u8>>,
        /// In key order.
        pub leaves: Vec<PageId>,
        /// The stored pages, depth first in key order.
        pub pages: Vec<Arc<Page>>,
        pub objects: u64,
        pub stored_bytes: u64,
    }

    /// Walks the stored tree from its root, checking levels, first keys, entry counts,
    /// every child's objects and stored bytes and the root's totals against the stored
    /// pages, and key order.
    pub(crate) async fn walk_tree(
        am: &AssetManager,
        tree: TreeSel,
        root: &TreeRootData,
    ) -> Result<Walked, Box<dyn std::error::Error>> {
        let mut w = Walked {
            keys: Vec::new(),
            leaves: Vec::new(),
            pages: Vec::new(),
            objects: 0,
            stored_bytes: 0,
        };
        let children = match &root.root {
            LeafOrInternal::Leaf(e) => {
                assert_eq!(root.height, 0);
                assert_eq!((root.object_count, root.stored_bytes), (0, 0));
                w.keys.extend((0..e.len()).filter_map(|i| e.key(i).map(<[u8]>::to_vec)));
                return Ok(w);
            }
            LeafOrInternal::Internal { level, children } => {
                assert_eq!(*level, root.height);
                assert!(!children.is_empty());
                children.clone()
            }
        };
        // depth first, in key order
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
                let grandchildren: Vec<ChildRef> =
                    (0..page.len()).map(|i| page.child(i)).collect::<Result<_, _>>()?;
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
            w.pages.push(page);
        }
        assert!(w.keys.windows(2).all(|p| p[0] < p[1]), "keys out of order");
        assert_eq!((root.object_count, root.stored_bytes), (w.objects, w.stored_bytes));
        Ok(w)
    }
}
