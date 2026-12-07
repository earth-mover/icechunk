//! Markers, repo info versions, publishing a version and creating a repository.

use std::{future::ready, sync::Arc, time::Duration};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk_types::error::ICResultCtxExt as _;
use tracing::warn;

use super::RepoInfoV3;
use crate::{
    Storage, StorageError,
    asset_manager::{ic3_plain_metadata, read_all, repo_info_metadata},
    format::{
        format_constants::SpecVersionBin,
        v3::{
            ids::{CATALOG_CREATED, REPO_D_DIR, catalog_root_path},
            page::{ObjectKind, decode_object, encode_object},
            repo_info::{RepoInfoData, decode_repo_info, encode_repo_info},
        },
    },
    ic3::{V3ResultExt as _, malformed},
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    storage::{
        GetModifiedResult, PutCondition, StorageContext, StorageErrorKind, VersionInfo,
        VersionedUpdateResult, WriteHint,
    },
};

const ETAG_PREFIX: &str = "ic3:";

/// Versions are tens of KiB.
const SIZE_HINT: u64 = 64 << 10;

/// How callers see version `n`: the etag `ic3:<n>`.
pub(crate) fn version_info(n: u64) -> VersionInfo {
    VersionInfo::from_etag_only(format!("{ETAG_PREFIX}{n}"))
}

#[cfg_attr(not(test), expect(dead_code, reason = "only tests read a version back"))]
pub(crate) fn version_number(v: &VersionInfo) -> Option<u64> {
    if v.generation.is_some() {
        return None;
    }
    parse_name(v.etag()?.strip_prefix(ETAG_PREFIX)?)
}

/// `n` in canonical decimal.
fn parse_name(name: &str) -> Option<u64> {
    let n: u64 = name.parse().ok()?;
    (n.to_string() == name).then_some(n)
}

pub(crate) fn marker_path(n: u64) -> String {
    format!("{REPO_D_DIR}/{n}")
}

/// The version numbers of the markers in `repo.d/`, unordered. Names that aren't
/// canonical decimal are ignored.
pub(crate) async fn list_markers(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
) -> RepositoryResult<Vec<u64>> {
    let listing = match storage.list_objects(ctx, &format!("{REPO_D_DIR}/")).await {
        Ok(listing) => listing,
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err.inject()),
    };
    listing
        .try_filter_map(|info| ready(Ok(parse_name(&info.id))))
        .try_collect()
        .await
        .inject()
}

/// The stored bytes of a version.
pub(crate) fn encode_version(
    data: &RepoInfoData,
    zstd_level: i32,
) -> RepositoryResult<Bytes> {
    let payload = encode_repo_info(data).or_repo()?;
    Ok(encode_object(ObjectKind::RepoInfo, &payload, zstd_level).or_repo()?.into())
}

fn decode_version(
    n: u64,
    stored: &[u8],
    decoded_cap: usize,
) -> RepositoryResult<RepoInfoV3> {
    let payload = decode_object(ObjectKind::RepoInfo, stored, decoded_cap).or_repo()?;
    Ok(RepoInfoV3 { n, data: decode_repo_info(&payload).or_repo()? })
}

/// Version `n` and its stored bytes; `None` if [`catalog_root_path`] of `n` doesn't exist.
pub(crate) async fn fetch_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    decoded_cap: usize,
) -> RepositoryResult<Option<(Arc<RepoInfoV3>, Bytes)>> {
    let Some(stored) = read_object(storage, ctx, &catalog_root_path(n)).await? else {
        return Ok(None);
    };
    let version = decode_version(n, &stored, decoded_cap)?;
    Ok(Some((Arc::new(version), stored)))
}

async fn read_object(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    path: &str,
) -> RepositoryResult<Option<Bytes>> {
    match storage.get_object_conditional(ctx, path, None).await {
        Ok(GetModifiedResult::Modified { data, .. }) => {
            Ok(Some(Bytes::from(read_all(data, SIZE_HINT).await?)))
        }
        Ok(GetModifiedResult::OnLatestVersion) => {
            Err(RepositoryError::capture(RepositoryErrorKind::Other(
                "storage answered an unconditional GET with no data".to_string(),
            )))
        }
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => Ok(None),
        Err(err) => Err(err.inject()),
    }
}

/// Where the switch of an upgrade to Icechunk 3 is, when `repo` is the object the
/// switch writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplacedRepo {
    /// No marker: the switch stopped half way.
    HalfSwitched,
    /// A marker: the repository is Icechunk 3.
    Switched,
}

/// For a `repo` that is the object an upgrade's switch writes: whether the switch
/// wrote a marker after it.
pub(crate) async fn replaced_repo(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
) -> RepositoryResult<ReplacedRepo> {
    if list_markers(storage, ctx).await?.is_empty() {
        Ok(ReplacedRepo::HalfSwitched)
    } else {
        Ok(ReplacedRepo::Switched)
    }
}

/// LISTs `repo.d/`, takes the highest marker and GETs its version, unless `cached` is
/// at least as new. Also returns the listing. `RepositoryDoesntExist` without a marker.
pub(crate) async fn fetch_latest(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decoded_cap: usize,
    cached: Option<&Arc<RepoInfoV3>>,
) -> RepositoryResult<(Arc<RepoInfoV3>, Vec<u64>)> {
    let listed = list_markers(storage, ctx).await?;
    let Some(&latest) = listed.iter().max() else {
        return Err(RepositoryError::capture(RepositoryErrorKind::RepositoryDoesntExist));
    };
    if let Some(cached) = cached.filter(|cached| cached.n >= latest) {
        return Ok((Arc::clone(cached), listed));
    }
    let (version, _) =
        fetch_version(storage, ctx, latest, decoded_cap).await?.ok_or_else(|| {
            malformed(format!(
                "{} names version {}, which doesn't exist; repositories written by Icechunk 3.0.0-alpha.1 are not supported",
                marker_path(latest),
                catalog_root_path(latest)
            ))
        })?;
    Ok((version, listed))
}

#[derive(Debug)]
pub(crate) enum Published {
    /// [`catalog_root_path`] of `n` holds the given bytes and its marker is written.
    Won,
    /// Another change wrote version `n` first. Its marker is written.
    Lost(Arc<RepoInfoV3>),
}

fn conflict() -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::RepoInfoUpdated)
}

/// Waits before a create-only PUT is sent again after it was refused but no object was
/// there: another writer's upload is in flight, or that writer died mid-upload.
const ABSENT_RETRY_DELAYS_MS: [u64; 3] = [10, 20, 40];

/// A create-only PUT of `path`: `None` if it created the object, else the bytes stored
/// there. A conflict if the PUT stays refused while nothing is stored.
async fn create_or_read(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    path: &str,
    bytes: Bytes,
    metadata: Vec<(String, String)>,
) -> RepositoryResult<Option<Bytes>> {
    let mut delays = ABSENT_RETRY_DELAYS_MS.into_iter();
    loop {
        let created = storage
            .put_object_conditional(
                ctx,
                path,
                bytes.clone(),
                None,
                metadata.clone(),
                PutCondition::Create,
            )
            .await
            .inject()?;
        if let VersionedUpdateResult::Updated { .. } = created {
            return Ok(None);
        }
        if let Some(current) = read_object(storage, ctx, path).await? {
            return Ok(Some(current));
        }
        let Some(delay) = delays.next() else {
            return Err(conflict());
        };
        crate::rt::sleep(Duration::from_millis(delay)).await;
    }
}

/// The create-only PUT of version `n`, the repository's compare-and-swap; on refusal,
/// the bytes stored at version `n`, unless they are `stored` (the reply to our own create
/// was lost). `None` when `stored` is version `n`.
pub(crate) async fn claim_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    stored: Bytes,
) -> RepositoryResult<Option<Bytes>> {
    let metadata = repo_info_metadata(SpecVersionBin::V3);
    let current =
        create_or_read(storage, ctx, &catalog_root_path(n), stored.clone(), metadata)
            .await?;
    Ok(current.filter(|current| *current != stored))
}

pub(crate) async fn write_marker(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
) -> RepositoryResult<()> {
    storage
        .put_object(ctx, &marker_path(n), Bytes::new(), None, vec![], WriteHint::Atomic)
        .await
        .inject()
}

/// Best effort: a failure is logged.
async fn delete_markers(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    markers: &[u64],
) {
    if markers.is_empty() {
        return;
    }
    let batch = markers.iter().map(|n| (n.to_string(), 0)).collect();
    if let Err(err) = storage.delete_batch(ctx, REPO_D_DIR, batch).await {
        warn!(error = %err, "Failed to delete repo.d markers");
    }
}

/// Steps 3 and 4 of the change protocol for version `n`.
pub(crate) async fn publish(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    stored: Bytes,
    stale_markers: &[u64],
    decoded_cap: usize,
) -> RepositoryResult<Published> {
    let (claimed, ()) = futures::join!(
        claim_version(storage, ctx, n, stored),
        delete_markers(storage, ctx, stale_markers),
    );
    let published = match claimed? {
        None => Published::Won,
        Some(current) => {
            Published::Lost(Arc::new(decode_version(n, &current, decoded_cap)?))
        }
    };
    write_marker(storage, ctx, n).await?;
    Ok(published)
}

/// The repository's first version number: `proposed`, unless `catalog/created` already
/// holds one. Every creator uses that number, so a repository has one first version.
pub(crate) async fn reserve_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    proposed: u64,
) -> RepositoryResult<u64> {
    let proposal = Bytes::from(proposed.to_string());
    let Some(stored) =
        create_or_read(storage, ctx, CATALOG_CREATED, proposal, ic3_plain_metadata())
            .await?
    else {
        return Ok(proposed);
    };
    first_version_in(&stored)
}

/// The first version number in `catalog/created`, if one is reserved.
pub(crate) async fn reserved_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
) -> RepositoryResult<Option<u64>> {
    read_object(storage, ctx, CATALOG_CREATED)
        .await?
        .map(|stored| first_version_in(&stored))
        .transpose()
}

fn first_version_in(stored: &Bytes) -> RepositoryResult<u64> {
    std::str::from_utf8(stored).ok().and_then(parse_name).ok_or_else(|| {
        malformed(format!("{CATALOG_CREATED} doesn't hold a version number: {stored:?}"))
    })
}

/// Creates the repository's first version, at `proposed` unless another creator
/// reserved a number first, with the data `build` makes for that number.
pub(crate) async fn create_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    proposed: u64,
    zstd_level: i32,
    build: impl FnOnce(u64) -> RepositoryResult<RepoInfoData>,
) -> RepositoryResult<RepoInfoV3> {
    if !list_markers(storage, ctx).await?.is_empty() {
        return Err(conflict());
    }
    let n = reserve_first(storage, ctx, proposed).await?;
    let data = build(n)?;
    let claimed =
        claim_version(storage, ctx, n, encode_version(&data, zstd_level)?).await?;
    // also when another creator wrote version `n`: it may have crashed before its marker
    write_marker(storage, ctx, n).await?;
    match claimed {
        None => Ok(RepoInfoV3 { n, data }),
        Some(_) => Err(conflict()),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        fmt,
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };

    use async_trait::async_trait;
    use chrono::DateTime;
    use futures::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::BoxStream};
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::{
        format::{
            IcechunkFormatErrorKind, SnapshotId,
            flatbuffers::generated,
            repo_info::StoredRepoStatus,
            v3::{V3Error, ids::CATALOG_ROOTS_DIR},
        },
        ic3::snapshot::TreeSel,
        new_in_memory_storage,
        storage::{
            DeleteObjectsResult, ListInfo, Settings, StorageResult,
            intercepting::{Intercept, InterceptingStorage},
        },
    };

    type Backend<'a> = &'a (dyn Storage + Send + Sync);

    const CAP: usize = 1 << 20;

    /// A minimal version: branch `main` and a tag named `tag`.
    fn data(tag: &str) -> RepoInfoData {
        let snap = SnapshotId::new([1; 12]);
        RepoInfoData {
            nonce: [0; 12],
            status: StoredRepoStatus::for_tests(
                generated::RepoAvailability::Online,
                DateTime::from_timestamp_micros(1_000_000).expect("valid timestamp"),
                None,
            ),
            writer_features: Vec::new(),
            config: None,
            metadata: Default::default(),
            enabled_feature_flags: Vec::new(),
            disabled_feature_flags: Vec::new(),
            branches: [("main".to_string(), snap.clone())].into(),
            tags: [(tag.to_string(), snap)].into(),
            deleted_tags: BTreeSet::new(),
            snapshots: BTreeMap::new(),
            snapshot_tree: TreeSel::CatalogSnapshots.empty_root(),
            ops: BTreeMap::new(),
            ops_tree: TreeSel::CatalogOps.empty_root(),
        }
    }

    fn stored(tag: &str) -> Bytes {
        encode_version(&data(tag), 3).expect("encode a version")
    }

    fn failure(what: &str) -> StorageError {
        StorageError::capture(StorageErrorKind::Other(format!("injected: {what}")))
    }

    type Action = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

    /// Records the requests in order, fails marker PUTs, version creates or deletes on
    /// demand, refuses create-only PUTs of a path without storing anything, and runs an
    /// action right after a given request.
    #[derive(Default)]
    struct Hooks {
        log: Mutex<Vec<String>>,
        fail_marker_puts: AtomicBool,
        fail_root_creates: AtomicBool,
        fail_deletes: AtomicBool,
        /// A path and how many more of its create-only PUTs to refuse.
        refused: Mutex<Option<(String, usize)>>,
        interleaved: Mutex<Option<(String, Action)>>,
    }

    impl fmt::Debug for Hooks {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Hooks").field("log", &self.log).finish_non_exhaustive()
        }
    }

    impl Hooks {
        fn record(&self, op: String) {
            self.log.lock().expect("poison lock").push(op);
        }

        /// The requests since the last call.
        fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.log.lock().expect("poison lock"))
        }

        /// Refuses the next `times` create-only PUTs of `path` and stores nothing.
        fn refuse(&self, path: &str, times: usize) {
            *self.refused.lock().expect("poison lock") = Some((path.to_string(), times));
        }

        fn take_refusal(&self, path: &str) -> bool {
            let mut refused = self.refused.lock().expect("poison lock");
            match refused.as_mut() {
                Some((at, times)) if at == path && *times > 0 => {
                    *times -= 1;
                    true
                }
                _ => false,
            }
        }

        /// Runs `action` once, right after the next request logged as `op`.
        fn interleave(&self, op: &str, action: Action) {
            *self.interleaved.lock().expect("poison lock") =
                Some((op.to_string(), action));
        }

        async fn after(&self, op: &str) {
            let action = {
                let mut interleaved = self.interleaved.lock().expect("poison lock");
                match interleaved.take() {
                    Some((at, action)) if at == op => Some(action),
                    other => {
                        *interleaved = other;
                        None
                    }
                }
            };
            if let Some(action) = action {
                action().await;
            }
        }
    }

    #[async_trait]
    impl Intercept for Hooks {
        async fn list_objects<'a>(
            &self,
            backend: Backend<'a>,
            ctx: &StorageContext<'_>,
            prefix: &str,
        ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
            let op = format!("LIST {prefix}");
            self.record(op.clone());
            let listed: Vec<_> = backend.list_objects(ctx, prefix).await?.collect().await;
            self.after(&op).await;
            Ok(futures::stream::iter(listed).boxed())
        }

        async fn get_object_conditional(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            path: &str,
            previous_version: Option<&VersionInfo>,
        ) -> StorageResult<GetModifiedResult> {
            self.record(format!("GET {path}"));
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
            self.record(format!("PUT {path}"));
            let marker = path.starts_with("repo.d/");
            if marker && self.fail_marker_puts.load(Ordering::SeqCst) {
                return Err(failure("marker PUT"));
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
            let op = format!("CREATE {path}");
            self.record(op.clone());
            if path.starts_with("catalog/roots/")
                && self.fail_root_creates.load(Ordering::SeqCst)
            {
                return Err(failure("version create"));
            }
            if self.take_refusal(path) {
                return Ok(VersionedUpdateResult::NotOnLatestVersion);
            }
            let created = backend
                .put_object_conditional(
                    ctx,
                    path,
                    bytes,
                    content_type,
                    metadata,
                    condition,
                )
                .await?;
            self.after(&op).await;
            Ok(created)
        }

        async fn delete_batch(
            &self,
            backend: Backend<'_>,
            ctx: &StorageContext<'_>,
            prefix: &str,
            batch: Vec<(String, u64)>,
        ) -> StorageResult<DeleteObjectsResult> {
            self.record(format!("DELETE {prefix}"));
            if self.fail_deletes.load(Ordering::SeqCst) {
                return Err(failure("delete_batch"));
            }
            backend.delete_batch(ctx, prefix, batch).await
        }
    }

    async fn hooked() -> (Arc<dyn Storage + Send + Sync>, Arc<Hooks>) {
        let backend = new_in_memory_storage().await.expect("in-memory storage");
        let hooks = Arc::new(Hooks::default());
        let storage: Arc<dyn Storage + Send + Sync> =
            InterceptingStorage::new(backend, Arc::clone(&hooks) as Arc<dyn Intercept>);
        (storage, hooks)
    }

    async fn markers(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
    ) -> RepositoryResult<Vec<u64>> {
        let mut listed = list_markers(storage, ctx).await?;
        listed.sort_unstable();
        Ok(listed)
    }

    /// Writes version `n` without its marker.
    async fn put_version(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        n: u64,
        tag: &str,
    ) -> RepositoryResult<()> {
        match claim_version(storage, ctx, n, stored(tag)).await? {
            None => Ok(()),
            Some(_) => panic!("version {n} exists already"),
        }
    }

    fn is_conflict(err: &RepositoryError) -> bool {
        matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated)
    }

    #[tokio_test]
    async fn version_names_round_trip() {
        assert_eq!(version_number(&version_info(0)), Some(0));
        assert_eq!(version_number(&version_info(42)), Some(42));
        assert_eq!(version_number(&version_info(u64::MAX)), Some(u64::MAX));
        assert_eq!(version_number(&VersionInfo::from_etag_only("12".into())), None);
        assert_eq!(version_number(&VersionInfo::from_etag_only("ic3:012".into())), None);
        assert_eq!(version_number(&VersionInfo::from_etag_only("ic3:+1".into())), None);
        assert_eq!(version_number(&VersionInfo::for_creation()), None);
    }

    #[tokio_test]
    async fn no_marker_is_no_repository() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let err = fetch_latest(storage.as_ref(), &ctx, CAP, None)
            .await
            .expect_err("nothing in repo.d/");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");

        for name in ["x", "07"] {
            storage
                .put_object(
                    &ctx,
                    &format!("repo.d/{name}"),
                    Bytes::new(),
                    None,
                    vec![],
                    WriteHint::Atomic,
                )
                .await?;
        }
        assert!(list_markers(storage.as_ref(), &ctx).await?.is_empty());
        let err = fetch_latest(storage.as_ref(), &ctx, CAP, None)
            .await
            .expect_err("no markers in repo.d/");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn a_marker_without_its_version_is_malformed()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        write_marker(storage.as_ref(), &ctx, 5).await?;
        let err = fetch_latest(storage.as_ref(), &ctx, CAP, None)
            .await
            .expect_err("version 5 doesn't exist");
        match &err.kind {
            RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                V3Error::Malformed(m),
            )) => {
                assert!(m.contains("repo.d/5"), "{m}");
                assert!(m.contains(&catalog_root_path(5)), "{m}");
                assert!(m.contains("3.0.0-alpha.1"), "{m}");
            }
            _ => panic!("expected a malformed repository: {err}"),
        }
        Ok(())
    }

    #[tokio_test]
    async fn the_highest_marker_is_the_latest_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for n in 3..=5 {
            put_version(storage.as_ref(), &ctx, n, &n.to_string()).await?;
        }
        for n in [3, 4] {
            write_marker(storage.as_ref(), &ctx, n).await?;
        }
        let (latest, mut listed) =
            fetch_latest(storage.as_ref(), &ctx, CAP, None).await?;
        listed.sort_unstable();
        assert_eq!(*latest, RepoInfoV3 { n: 4, data: data("4") });
        assert_eq!(listed, vec![3, 4]);
        Ok(())
    }

    #[tokio_test]
    async fn a_cached_version_is_reused_until_a_higher_marker()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_version(storage.as_ref(), &ctx, 1, "1").await?;
        write_marker(storage.as_ref(), &ctx, 1).await?;
        let (cached, _) = fetch_latest(storage.as_ref(), &ctx, CAP, None).await?;

        hooks.take();
        let (again, _) = fetch_latest(storage.as_ref(), &ctx, CAP, Some(&cached)).await?;
        assert!(Arc::ptr_eq(&again, &cached));
        assert_eq!(hooks.take(), vec!["LIST repo.d/"]);

        put_version(storage.as_ref(), &ctx, 2, "2").await?;
        write_marker(storage.as_ref(), &ctx, 2).await?;
        hooks.take();
        let (latest, _) =
            fetch_latest(storage.as_ref(), &ctx, CAP, Some(&cached)).await?;
        assert_eq!(*latest, RepoInfoV3 { n: 2, data: data("2") });
        assert_eq!(
            hooks.take(),
            vec!["LIST repo.d/".to_string(), format!("GET {}", catalog_root_path(2))]
        );
        Ok(())
    }

    #[tokio_test]
    async fn publish_writes_the_version_then_its_marker()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for n in 1..=3 {
            write_marker(storage.as_ref(), &ctx, n).await?;
        }
        hooks.take();
        let published =
            publish(storage.as_ref(), &ctx, 4, stored("4"), &[1, 2], CAP).await?;
        assert!(matches!(published, Published::Won), "{published:?}");

        let log = hooks.take();
        let at = |op: &str| {
            log.iter().position(|o| o == op).unwrap_or_else(|| panic!("{op}: {log:?}"))
        };
        assert!(
            at(&format!("CREATE {}", catalog_root_path(4))) < at("PUT repo.d/4"),
            "{log:?}"
        );
        assert!(at("DELETE repo.d") < at("PUT repo.d/4"), "{log:?}");
        assert_eq!(markers(storage.as_ref(), &ctx).await?, vec![3, 4]);
        let (version, bytes) =
            fetch_version(storage.as_ref(), &ctx, 4, CAP).await?.expect("version 4");
        assert_eq!(*version, RepoInfoV3 { n: 4, data: data("4") });
        assert_eq!(bytes, stored("4"));
        Ok(())
    }

    #[tokio_test]
    async fn racing_publishers_one_wins() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let (a, b) = futures::join!(
            publish(storage.as_ref(), &ctx, 7, stored("a"), &[], CAP),
            publish(storage.as_ref(), &ctx, 7, stored("b"), &[], CAP),
        );
        let (winner, lost) = match (a?, b?) {
            (Published::Won, Published::Lost(lost)) => ("a", lost),
            (Published::Lost(lost), Published::Won) => ("b", lost),
            other => panic!("exactly one publisher must win: {other:?}"),
        };
        assert_eq!(*lost, RepoInfoV3 { n: 7, data: data(winner) });
        assert_eq!(markers(storage.as_ref(), &ctx).await?, vec![7]);
        let (latest, _) = fetch_latest(storage.as_ref(), &ctx, CAP, None).await?;
        assert_eq!(latest.data, data(winner));
        Ok(())
    }

    #[tokio_test]
    async fn a_repeated_publish_wins() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for _ in 0..2 {
            let published =
                publish(storage.as_ref(), &ctx, 3, stored("once"), &[], CAP).await?;
            assert!(matches!(published, Published::Won), "{published:?}");
        }
        assert_eq!(markers(storage.as_ref(), &ctx).await?, vec![3]);
        Ok(())
    }

    #[tokio_test]
    async fn a_lost_publisher_writes_the_marker() -> Result<(), Box<dyn std::error::Error>>
    {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        put_version(storage.as_ref(), &ctx, 9, "first").await?;
        assert!(markers(storage.as_ref(), &ctx).await?.is_empty());

        let published =
            publish(storage.as_ref(), &ctx, 9, stored("second"), &[], CAP).await?;
        match published {
            Published::Lost(winner) => {
                assert_eq!(*winner, RepoInfoV3 { n: 9, data: data("first") });
            }
            Published::Won => panic!("version 9 was written by another change"),
        }
        assert_eq!(markers(storage.as_ref(), &ctx).await?, vec![9]);
        Ok(())
    }

    #[tokio_test]
    async fn a_failed_marker_fails_the_publish() -> Result<(), Box<dyn std::error::Error>>
    {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_marker_puts.store(true, Ordering::SeqCst);
        publish(storage.as_ref(), &ctx, 2, stored("a"), &[], CAP)
            .await
            .expect_err("the marker PUT fails");
        assert!(fetch_version(storage.as_ref(), &ctx, 2, CAP).await?.is_some());
        assert!(markers(storage.as_ref(), &ctx).await?.is_empty());

        hooks.fail_marker_puts.store(false, Ordering::SeqCst);
        let published = publish(storage.as_ref(), &ctx, 2, stored("b"), &[], CAP).await?;
        match published {
            Published::Lost(winner) => assert_eq!(winner.data, data("a")),
            Published::Won => panic!("version 2 holds the first publisher's bytes"),
        }
        assert_eq!(markers(storage.as_ref(), &ctx).await?, vec![2]);
        Ok(())
    }

    #[tokio_test]
    async fn failed_deletes_of_old_markers_are_ignored()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for n in [1, 2] {
            write_marker(storage.as_ref(), &ctx, n).await?;
        }
        hooks.fail_deletes.store(true, Ordering::SeqCst);
        let published =
            publish(storage.as_ref(), &ctx, 3, stored("3"), &[1], CAP).await?;
        assert!(matches!(published, Published::Won), "{published:?}");
        assert!(hooks.take().contains(&"DELETE repo.d".to_string()));
        assert_eq!(markers(storage.as_ref(), &ctx).await?, vec![1, 2, 3]);
        Ok(())
    }

    async fn create(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        proposed: u64,
        tag: &str,
    ) -> RepositoryResult<RepoInfoV3> {
        create_first(storage, ctx, proposed, 3, |_| Ok(data(tag))).await
    }

    type Outcome = Arc<Mutex<Option<RepositoryResult<RepoInfoV3>>>>;

    /// A creation of `tag` at `proposed` that runs right after the request `op`.
    fn rival_after(
        hooks: &Hooks,
        storage: &Arc<dyn Storage + Send + Sync>,
        op: &str,
        proposed: u64,
        tag: &'static str,
    ) -> Outcome {
        let outcome = Outcome::default();
        let (storage, kept) = (Arc::clone(storage), Arc::clone(&outcome));
        hooks.interleave(
            op,
            Box::new(move || {
                async move {
                    let settings = Settings::default();
                    let ctx = StorageContext::unattributed(&settings);
                    let created = create(storage.as_ref(), &ctx, proposed, tag).await;
                    *kept.lock().expect("poison lock") = Some(created);
                }
                .boxed()
            }),
        );
        outcome
    }

    fn outcome(outcome: &Outcome) -> RepositoryResult<RepoInfoV3> {
        outcome.lock().expect("poison lock").take().expect("the rival ran")
    }

    async fn roots(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        Ok(storage
            .list_objects(ctx, &format!("{CATALOG_ROOTS_DIR}/"))
            .await?
            .map_ok(|info| format!("{CATALOG_ROOTS_DIR}/{}", info.id))
            .try_collect()
            .await?)
    }

    /// The repository holds one version, `n`, with `tag`, and its marker.
    async fn only_version(
        storage: &dyn Storage,
        ctx: &StorageContext<'_>,
        n: u64,
        tag: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(roots(storage, ctx).await?, vec![catalog_root_path(n)]);
        assert_eq!(markers(storage, ctx).await?, vec![n]);
        let (latest, _) = fetch_latest(storage, ctx, CAP, None).await?;
        assert_eq!(*latest, RepoInfoV3 { n, data: data(tag) });
        Ok(())
    }

    #[tokio_test]
    async fn creating_twice_fails() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let created = create(storage.as_ref(), &ctx, 5, "first").await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data("first") });
        let err = create(storage.as_ref(), &ctx, 6, "second")
            .await
            .expect_err("the repository exists");
        assert!(is_conflict(&err), "{err}");
        only_version(storage.as_ref(), &ctx, 5, "first").await
    }

    #[tokio_test]
    async fn creators_past_the_marker_check_share_one_number()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // both see no marker before either writes
        let rival = rival_after(&hooks, &storage, "LIST repo.d/", 8, "rival");
        let err = create(storage.as_ref(), &ctx, 5, "mine")
            .await
            .expect_err("the rival created the repository");
        assert!(is_conflict(&err), "{err}");
        assert_eq!(outcome(&rival)?, RepoInfoV3 { n: 8, data: data("rival") });
        only_version(storage.as_ref(), &ctx, 8, "rival").await
    }

    #[tokio_test]
    async fn a_creator_after_the_reservation_takes_its_number()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let rival = rival_after(&hooks, &storage, "CREATE catalog/created", 8, "rival");
        let err = create(storage.as_ref(), &ctx, 5, "mine")
            .await
            .expect_err("the rival created the repository");
        assert!(is_conflict(&err), "{err}");
        assert_eq!(outcome(&rival)?, RepoInfoV3 { n: 5, data: data("rival") });
        only_version(storage.as_ref(), &ctx, 5, "rival").await
    }

    #[tokio_test]
    async fn a_creator_after_the_first_version_loses()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        // the rival comes before the marker of version 5
        let op = format!("CREATE {}", catalog_root_path(5));
        let rival = rival_after(&hooks, &storage, &op, 8, "rival");
        let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data("mine") });
        let err = outcome(&rival).expect_err("version 5 is the first creator's");
        assert!(is_conflict(&err), "{err}");
        only_version(storage.as_ref(), &ctx, 5, "mine").await
    }

    #[tokio_test]
    async fn a_refused_create_of_nothing_is_tried_again()
    -> Result<(), Box<dyn std::error::Error>> {
        for path in [CATALOG_CREATED.to_string(), catalog_root_path(5)] {
            let (storage, hooks) = hooked().await;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            hooks.refuse(&path, 1);
            let created = create(storage.as_ref(), &ctx, 5, "mine").await?;
            assert_eq!(created, RepoInfoV3 { n: 5, data: data("mine") });
            let creates = hooks
                .take()
                .into_iter()
                .filter(|op| *op == format!("CREATE {path}"))
                .count();
            assert_eq!(creates, 2, "{path}");
            only_version(storage.as_ref(), &ctx, 5, "mine").await?;
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_create_refused_with_nothing_stored_is_a_conflict()
    -> Result<(), Box<dyn std::error::Error>> {
        for path in [CATALOG_CREATED.to_string(), catalog_root_path(5)] {
            let (storage, hooks) = hooked().await;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            hooks.refuse(&path, usize::MAX);
            let err = create(storage.as_ref(), &ctx, 5, "mine")
                .await
                .expect_err("the create stays refused");
            assert!(is_conflict(&err), "{path}: {err}");
            let creates = hooks
                .take()
                .into_iter()
                .filter(|op| *op == format!("CREATE {path}"))
                .count();
            assert_eq!(creates, 1 + ABSENT_RETRY_DELAYS_MS.len(), "{path}");
            assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
            assert!(markers(storage.as_ref(), &ctx).await?.is_empty());
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_crash_after_the_reservation() -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_root_creates.store(true, Ordering::SeqCst);
        create(storage.as_ref(), &ctx, 5, "crashed")
            .await
            .expect_err("the version create fails");
        assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
        assert!(markers(storage.as_ref(), &ctx).await?.is_empty());

        hooks.fail_root_creates.store(false, Ordering::SeqCst);
        let created = create_first(storage.as_ref(), &ctx, 9, 3, |n| {
            assert_eq!(n, 5);
            Ok(data("next"))
        })
        .await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data("next") });
        only_version(storage.as_ref(), &ctx, 5, "next").await
    }

    #[tokio_test]
    async fn a_crash_before_the_first_marker() -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_marker_puts.store(true, Ordering::SeqCst);
        create(storage.as_ref(), &ctx, 5, "crashed")
            .await
            .expect_err("the marker PUT fails");
        assert!(markers(storage.as_ref(), &ctx).await?.is_empty());

        hooks.fail_marker_puts.store(false, Ordering::SeqCst);
        let err = create(storage.as_ref(), &ctx, 9, "next")
            .await
            .expect_err("the crashed creator wrote version 5");
        assert!(is_conflict(&err), "{err}");
        only_version(storage.as_ref(), &ctx, 5, "crashed").await
    }

    #[tokio_test]
    async fn a_lost_reply_to_the_first_version_is_a_win()
    -> Result<(), Box<dyn std::error::Error>> {
        let (storage, hooks) = hooked().await;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        hooks.fail_marker_puts.store(true, Ordering::SeqCst);
        create(storage.as_ref(), &ctx, 5, "mine")
            .await
            .expect_err("the marker PUT fails");

        hooks.fail_marker_puts.store(false, Ordering::SeqCst);
        let created = create(storage.as_ref(), &ctx, 9, "mine").await?;
        assert_eq!(created, RepoInfoV3 { n: 5, data: data("mine") });
        only_version(storage.as_ref(), &ctx, 5, "mine").await
    }

    #[tokio_test]
    async fn a_malformed_reservation_is_malformed()
    -> Result<(), Box<dyn std::error::Error>> {
        let held: [&[u8]; 5] = [b"007", b"+7", b"x", b"", &[0xff, 0xfe]];
        for held in held {
            let storage = new_in_memory_storage().await?;
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            storage
                .put_object(
                    &ctx,
                    CATALOG_CREATED,
                    Bytes::copy_from_slice(held),
                    None,
                    vec![],
                    WriteHint::Atomic,
                )
                .await?;
            let err = create(storage.as_ref(), &ctx, 5, "mine")
                .await
                .expect_err("catalog/created holds no number");
            match &err.kind {
                RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                    V3Error::Malformed(m),
                )) => assert!(m.contains(CATALOG_CREATED), "{m}"),
                _ => panic!("expected a malformed repository for {held:?}: {err}"),
            }
            assert!(roots(storage.as_ref(), &ctx).await?.is_empty());
            assert!(markers(storage.as_ref(), &ctx).await?.is_empty());
        }
        Ok(())
    }
}
