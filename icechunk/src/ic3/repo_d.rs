//! Repo-info versions on object stores: immutable objects `repo.d/<N>`, the
//! current one has the highest `N` (N§10.1, object-store column).

use std::{future::ready, sync::Arc};

use bytes::Bytes;
use futures::TryStreamExt as _;
use icechunk_types::error::ICResultCtxExt as _;
use tokio::sync::Semaphore;
use tracing::{debug, warn};

use crate::{
    Storage, StorageError,
    asset_manager::{checked_header, decode_blocking, read_all, repo_info_metadata},
    format::{
        OVERWRITTEN_FILES_PATH,
        format_constants::{FileTypeBin, SpecVersionBin},
        repo_info::RepoInfo,
        repo_info_file,
        v3::ids::REPO_D_DIR,
    },
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    storage::{
        GetModifiedResult, PutCondition, StorageContext, StorageErrorKind, VersionInfo,
        VersionedUpdateResult, WriteHint,
    },
};

use super::malformed;

const ETAG_PREFIX: &str = "ic3:";

/// A reader gives up after this many listings whose highest version was
/// deleted before it could read it.
const MAX_LISTINGS: usize = 10;

/// Repo-info versions are 1–2 KiB for small repositories.
const SIZE_HINT: u64 = 4 << 10;

/// How callers see version `n` (P4).
pub fn version_info(n: u64) -> VersionInfo {
    VersionInfo::from_etag_only(format!("{ETAG_PREFIX}{n}"))
}

pub fn version_number(v: &VersionInfo) -> Option<u64> {
    if v.generation.is_some() {
        return None;
    }
    parse_name(v.etag()?.strip_prefix(ETAG_PREFIX)?)
}

/// `N` in canonical decimal; `repo.d/` names that aren't are ignored.
fn parse_name(name: &str) -> Option<u64> {
    let n: u64 = name.parse().ok()?;
    (n.to_string() == name).then_some(n)
}

fn version_path(n: u64) -> String {
    format!("{REPO_D_DIR}/{n}")
}

#[derive(Debug, Clone)]
pub struct RepoDVersion {
    pub n: u64,
    pub info: Arc<RepoInfo>,
    /// The stored bytes, copied to `overwritten/` before the next version (P4).
    pub raw: Bytes,
}

/// The version numbers in a listing of `repo.d/`, unordered.
pub async fn list_versions(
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

/// Version `n`, or `None` if it doesn't exist (any more).
pub async fn fetch_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    decode: &Arc<Semaphore>,
) -> RepositoryResult<Option<RepoDVersion>> {
    let Some((info, raw)) = read_info(storage, ctx, &version_path(n), decode).await?
    else {
        return Ok(None);
    };
    if info.spec_version().inject()? != SpecVersionBin::V3 {
        return Err(malformed(format!(
            "{} holds a repo info of another spec version",
            version_path(n)
        )));
    }
    Ok(Some(RepoDVersion { n, info, raw }))
}

async fn read_info(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    path: &str,
    decode: &Arc<Semaphore>,
) -> RepositoryResult<Option<(Arc<RepoInfo>, Bytes)>> {
    let Some(raw) = read_object(storage, ctx, path).await? else {
        return Ok(None);
    };
    checked_header(&raw, FileTypeBin::RepoInfo)?;
    let raw_c = raw.clone();
    let info = decode_blocking(Arc::clone(decode), move || {
        repo_info_file::decode(&raw_c).inject()
    })
    .await?;
    Ok(Some((Arc::new(info), raw)))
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

/// List `repo.d/`, take the highest N, GET it; re-list if it vanished.
/// `RepositoryDoesntExist` if empty.
pub async fn fetch_latest(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decode: &Arc<Semaphore>,
) -> RepositoryResult<RepoDVersion> {
    fetch_latest_listed(storage, ctx, decode, None).await.map(|(latest, _)| latest)
}

/// [`fetch_latest`], also returning the listing it used. `cached` is returned
/// instead of a GET when no listed version is higher.
pub async fn fetch_latest_listed(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decode: &Arc<Semaphore>,
    cached: Option<&RepoDVersion>,
) -> RepositoryResult<(RepoDVersion, Vec<u64>)> {
    fetch_latest_from(storage, ctx, decode, cached, None).await
}

/// [`fetch_latest_listed`], starting from `listing` if it was just taken.
async fn fetch_latest_from(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decode: &Arc<Semaphore>,
    cached: Option<&RepoDVersion>,
    mut listing: Option<Vec<u64>>,
) -> RepositoryResult<(RepoDVersion, Vec<u64>)> {
    for _ in 0..MAX_LISTINGS {
        let listed = match listing.take() {
            Some(listed) => listed,
            None => list_versions(storage, ctx).await?,
        };
        let Some(&latest) = listed.iter().max() else {
            return Err(RepositoryError::capture(
                RepositoryErrorKind::RepositoryDoesntExist,
            ));
        };
        if let Some(cached) = cached.filter(|cached| cached.n >= latest) {
            return Ok((cached.clone(), listed));
        }
        match fetch_version(storage, ctx, latest, decode).await? {
            Some(version) => return Ok((version, listed)),
            // tidied by a change that wrote a higher version
            None => debug!(n = latest, "Listed repo.d version is gone, listing again"),
        }
    }
    Err(RepositoryError::capture(RepositoryErrorKind::Other(format!(
        "{MAX_LISTINGS} listings of {REPO_D_DIR}/ in a row showed only deleted versions"
    ))))
}

fn conflict() -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::RepoInfoUpdated)
}

/// Write `repo.d/<n>` with `PutCondition::Create`; `RepoInfoUpdated` if taken.
/// `backup` = (path, raw bytes of the previous version).
///
/// A change also loses when the version it created is not in the history of
/// the current version: tidy-up makes names reusable, so a slow writer can
/// create `<n>` again after later changes deleted it. Its backup path, unique
/// to the attempt, is in the ops log of every version built on it.
pub async fn write_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    bytes: Bytes,
    backup: Option<(&str, Bytes)>,
    decode: &Arc<Semaphore>,
) -> RepositoryResult<()> {
    let metadata = repo_info_metadata(SpecVersionBin::V3);
    let backup_path = backup.as_ref().map(|(path, _)| *path);
    if let Some((backup_path, raw)) = backup {
        storage
            .put_object(
                ctx,
                &format!("{OVERWRITTEN_FILES_PATH}/{backup_path}"),
                raw,
                None,
                metadata.clone(),
                WriteHint::NewObject,
            )
            .await
            .inject()?;
    }
    let written = storage
        .put_object_conditional(
            ctx,
            &version_path(n),
            bytes.clone(),
            None,
            metadata,
            PutCondition::Create,
        )
        .await
        .inject()?;
    let in_history = match written {
        VersionedUpdateResult::Updated { .. } => None,
        // A retried create whose first reply was lost finds its own bytes,
        // or, once a later change tidied them, its backup path in the ops log.
        VersionedUpdateResult::NotOnLatestVersion => {
            match read_version_bytes(storage, ctx, n).await? {
                Some(stored) if stored == bytes => None,
                // gone, or a slow writer created the tidied name again
                _ => match backup_path {
                    Some(backup_path) => Some(
                        in_current_history(storage, ctx, decode, n, backup_path).await?
                            == Some(true),
                    ),
                    None => Some(false),
                },
            }
        }
    };
    let landed = match (in_history, backup_path) {
        (Some(landed), _) => landed,
        (None, Some(backup_path)) => {
            in_current_history(storage, ctx, decode, n, backup_path).await? != Some(false)
        }
        (None, None) => true,
    };
    if landed { Ok(()) } else { Err(conflict()) }
}

async fn read_version_bytes(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
) -> RepositoryResult<Option<Bytes>> {
    read_object(storage, ctx, &version_path(n)).await
}

/// Whether the change that wrote `repo.d/<n>` with `backup_path` is in the
/// history of the current version; `None` if no version above `n` is listed.
async fn in_current_history(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decode: &Arc<Semaphore>,
    n: u64,
    backup_path: &str,
) -> RepositoryResult<Option<bool>> {
    let listed = list_versions(storage, ctx).await?;
    if !listed.iter().any(|m| *m > n) {
        return Ok(None);
    }
    let (latest, _) = fetch_latest_from(storage, ctx, decode, None, Some(listed)).await?;
    if latest.n <= n {
        return Ok(None);
    }
    // The attempt's backup path is on the ops-log entry of version n - 1,
    // `latest.n - n + 1` entries below the newest one.
    let depth = latest.n - n + 2;
    ops_log_contains(storage, ctx, decode, latest.info, backup_path, depth)
        .await
        .map(Some)
}

/// Whether one of the newest `depth` ops-log entries of `info`, following
/// the log into older files in `overwritten/`, has `backup_path`.
async fn ops_log_contains(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    decode: &Arc<Semaphore>,
    info: Arc<RepoInfo>,
    backup_path: &str,
    mut depth: u64,
) -> RepositoryResult<bool> {
    let mut file = info;
    // the newest entry of an older file has no path: it is the file's own
    let mut file_path: Option<String> = None;
    loop {
        let mut entries = 0;
        for entry in file.latest_updates().inject()? {
            entries += 1;
            let (_, _, path) = entry.inject()?;
            if path.or(file_path.as_deref()) == Some(backup_path) {
                return Ok(true);
            }
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Ok(false);
            }
        }
        if entries == 0 {
            return Err(malformed("a repo info file with an empty ops log"));
        }
        let Some(previous) = file.repo_before_updates().inject()?.map(String::from)
        else {
            return Ok(false);
        };
        let path = format!("{OVERWRITTEN_FILES_PATH}/{previous}");
        file = read_info(storage, ctx, &path, decode)
            .await?
            .ok_or_else(|| malformed(format!("the ops log links to missing {path}")))?
            .0;
        file_path = Some(previous);
    }
}

/// Create the first version, `repo.d/<n>`. Fails with `RepoInfoUpdated` if
/// `repo.d/` holds a version, before or after the write: concurrent creators
/// each delete their own version and fail.
pub async fn create_first(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    bytes: Bytes,
    decode: &Arc<Semaphore>,
) -> RepositoryResult<()> {
    if !list_versions(storage, ctx).await?.is_empty() {
        return Err(conflict());
    }
    write_version(storage, ctx, n, bytes, None, decode).await?;
    if list_versions(storage, ctx).await?.iter().any(|m| *m != n) {
        delete_versions(storage, ctx, &[n]).await;
        return Err(conflict());
    }
    Ok(())
}

/// Delete the listed versions below `below` (best effort, errors logged).
pub async fn tidy(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    below: u64,
    listed: &[u64],
) {
    let below: Vec<_> = listed.iter().copied().filter(|n| *n < below).collect();
    delete_versions(storage, ctx, &below).await;
}

async fn delete_versions(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    versions: &[u64],
) {
    let batch: Vec<_> = versions.iter().map(|n| (n.to_string(), 0)).collect();
    if batch.is_empty() {
        return;
    }
    match storage.delete_batch(ctx, REPO_D_DIR, batch).await {
        Ok(res) => debug!(deleted = res.deleted_objects, "Tidied repo.d"),
        Err(err) => warn!(error = %err, "Failed to delete old repo.d versions"),
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};
    use icechunk_macros::tokio_test;

    use std::{
        collections::BTreeSet,
        sync::atomic::{AtomicBool, Ordering},
    };

    use super::*;
    use crate::{
        asset_manager::AssetManager,
        config::RepoUpdateRetryConfig,
        format::{SnapshotId, snapshot::SnapshotInfo},
        new_in_memory_storage,
        storage::{
            Settings, StorageResult,
            intercepting::{Intercept, InterceptingStorage},
            latency::LatencyStorage,
        },
    };

    fn encoded(message: &str) -> Bytes {
        let info = RepoInfo::initial(
            SpecVersionBin::V3,
            SnapshotInfo {
                id: SnapshotId::random(),
                parent_id: None,
                flushed_at: DateTime::<Utc>::from_timestamp_micros(1_000_000)
                    .expect("valid timestamp"),
                message: message.to_string(),
                metadata: Default::default(),
                pruned_ancestor_tx_logs: vec![],
                merge_source: None,
            },
            100,
            None::<&()>,
            None,
            &[],
        );
        repo_info_file::encode(&info, SpecVersionBin::V3, 3).expect("encode").into()
    }

    static SEM: std::sync::LazyLock<Arc<Semaphore>> =
        std::sync::LazyLock::new(|| Arc::new(Semaphore::new(4)));

    fn sem() -> &'static Arc<Semaphore> {
        &SEM
    }

    #[tokio_test]
    async fn versions_names_round_trip() {
        assert_eq!(version_number(&version_info(0)), Some(0));
        assert_eq!(version_number(&version_info(u64::MAX)), Some(u64::MAX));
        assert_eq!(version_number(&VersionInfo::from_etag_only("12".into())), None);
        assert_eq!(version_number(&VersionInfo::from_etag_only("ic3:012".into())), None);
        assert_eq!(version_number(&VersionInfo::for_creation()), None);
    }

    #[tokio_test]
    async fn empty_prefix_is_no_repository() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let err = fetch_latest(storage.as_ref(), &ctx, sem())
            .await
            .expect_err("nothing in repo.d/");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");

        // names that aren't versions are ignored, never deleted
        storage
            .put_object(
                &ctx,
                "repo.d/x",
                Bytes::from_static(b"x"),
                None,
                vec![],
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "repo.d/07",
                Bytes::from_static(b"x"),
                None,
                vec![],
                WriteHint::Atomic,
            )
            .await?;
        assert!(list_versions(storage.as_ref(), &ctx).await?.is_empty());
        let err = fetch_latest(storage.as_ref(), &ctx, sem())
            .await
            .expect_err("no versions in repo.d/");
        assert!(matches!(err.kind, RepositoryErrorKind::RepositoryDoesntExist), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn racing_writers_one_wins() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let first = encoded("first");
        write_version(storage.as_ref(), &ctx, 7, first.clone(), None, sem()).await?;
        let base = fetch_latest(storage.as_ref(), &ctx, sem()).await?;
        assert_eq!(base.n, 7);
        assert_eq!(base.raw, first);

        let (a, b) = (encoded("a"), encoded("b"));
        let (ra, rb) = tokio::join!(
            write_version(
                storage.as_ref(),
                &ctx,
                8,
                a.clone(),
                Some(("backup-a", base.raw.clone())),
                sem()
            ),
            write_version(
                storage.as_ref(),
                &ctx,
                8,
                b.clone(),
                Some(("backup-b", base.raw.clone())),
                sem()
            ),
        );
        let (winner, loser) = match (ra, rb) {
            (Ok(()), Err(err)) => (a, err),
            (Err(err), Ok(())) => (b, err),
            other => panic!("exactly one writer must win: {other:?}"),
        };
        assert!(matches!(loser.kind, RepositoryErrorKind::RepoInfoUpdated), "{loser}");
        let latest = fetch_latest(storage.as_ref(), &ctx, sem()).await?;
        assert_eq!(latest.n, 8);
        assert_eq!(latest.raw, winner);

        // both backups hold version 7's bytes
        for backup in ["backup-a", "backup-b"] {
            let read = storage
                .get_object(&ctx, &format!("{OVERWRITTEN_FILES_PATH}/{backup}"), None)
                .await?;
            assert_eq!(read_all(read, 0).await?, first.to_vec());
        }
        Ok(())
    }

    #[tokio_test]
    async fn retried_identical_create_is_a_win() -> Result<(), Box<dyn std::error::Error>>
    {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let bytes = encoded("once");
        write_version(storage.as_ref(), &ctx, 1, bytes.clone(), None, sem()).await?;
        write_version(storage.as_ref(), &ctx, 1, bytes, None, sem()).await?;
        let err = write_version(storage.as_ref(), &ctx, 1, encoded("other"), None, sem())
            .await
            .expect_err("another attempt's bytes");
        assert!(matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated), "{err}");
        Ok(())
    }

    #[tokio_test]
    async fn tidy_leaves_only_the_current_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        for n in 10..15 {
            write_version(
                storage.as_ref(),
                &ctx,
                n,
                encoded(&n.to_string()),
                None,
                sem(),
            )
            .await?;
        }
        storage
            .put_object(
                &ctx,
                "repo.d/junk",
                Bytes::from_static(b"x"),
                None,
                vec![],
                WriteHint::Atomic,
            )
            .await?;
        let (latest, listed) =
            fetch_latest_listed(storage.as_ref(), &ctx, sem(), None).await?;
        assert_eq!(latest.n, 14);
        tidy(storage.as_ref(), &ctx, 14, &listed).await;
        assert_eq!(list_versions(storage.as_ref(), &ctx).await?, vec![14]);
        let mut names: Vec<_> = storage
            .list_objects(&ctx, "repo.d/")
            .await?
            .map_ok(|info| info.id)
            .try_collect()
            .await?;
        names.sort();
        assert_eq!(names, vec!["14".to_string(), "junk".to_string()]);
        Ok(())
    }

    #[tokio_test]
    async fn cached_version_is_used_until_a_higher_one_is_listed()
    -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        write_version(storage.as_ref(), &ctx, 1, encoded("1"), None, sem()).await?;
        let (cached, _) =
            fetch_latest_listed(storage.as_ref(), &ctx, sem(), None).await?;
        // the cached version is returned without a GET while it is the latest
        let (again, _) =
            fetch_latest_listed(storage.as_ref(), &ctx, sem(), Some(&cached)).await?;
        assert!(Arc::ptr_eq(&again.info, &cached.info));

        write_version(storage.as_ref(), &ctx, 2, encoded("2"), None, sem()).await?;
        tidy(storage.as_ref(), &ctx, 2, &[1]).await;
        let (latest, _) =
            fetch_latest_listed(storage.as_ref(), &ctx, sem(), Some(&cached)).await?;
        assert_eq!(latest.n, 2);
        assert!(fetch_version(storage.as_ref(), &ctx, 1, sem()).await?.is_none());
        Ok(())
    }

    /// A repo info with snapshot `snap` and no tags, and its bytes.
    fn base_info(snap: &SnapshotId) -> RepoInfo {
        RepoInfo::initial(
            SpecVersionBin::V3,
            SnapshotInfo {
                id: snap.clone(),
                parent_id: None,
                flushed_at: DateTime::<Utc>::from_timestamp_micros(1_000_000)
                    .expect("valid timestamp"),
                message: "initial".to_string(),
                metadata: Default::default(),
                pruned_ancestor_tx_logs: vec![],
                merge_source: None,
            },
            100,
            None::<&()>,
            None,
            &[],
        )
    }

    fn enc(info: &RepoInfo) -> Bytes {
        repo_info_file::encode(info, SpecVersionBin::V3, 3).expect("encode").into()
    }

    /// `bytes` decoded, with tag `name` added by a change backing it up to
    /// `backup_path`.
    fn tagged(bytes: &[u8], snap: &SnapshotId, name: &str, backup_path: &str) -> Bytes {
        let info = repo_info_file::decode(bytes).expect("decode");
        enc(&info.add_tag(SpecVersionBin::V3, name, snap, backup_path, 100).expect("tag"))
    }

    fn tags(version: &RepoDVersion) -> BTreeSet<String> {
        version.info.tag_names().expect("tags").map(String::from).collect()
    }

    /// R15: W reads 7; X writes 8 and Y writes 9, which tidies 7 and 8; W's
    /// create of 8 then succeeds below the current version.
    #[tokio_test]
    async fn recreating_a_tidied_version_loses() -> Result<(), Box<dyn std::error::Error>>
    {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let snap = SnapshotId::random();
        let v7 = enc(&base_info(&snap));
        write_version(storage.as_ref(), &ctx, 7, v7.clone(), None, sem()).await?;

        let x = tagged(&v7, &snap, "x", "x-backup");
        write_version(
            storage.as_ref(),
            &ctx,
            8,
            x.clone(),
            Some(("x-backup", v7.clone())),
            sem(),
        )
        .await?;
        let y = tagged(&x, &snap, "y", "y-backup");
        write_version(storage.as_ref(), &ctx, 9, y, Some(("y-backup", x)), sem()).await?;
        tidy(storage.as_ref(), &ctx, 9, &[7, 8]).await;

        let w = tagged(&v7, &snap, "w", "w-backup");
        let err =
            write_version(storage.as_ref(), &ctx, 8, w, Some(("w-backup", v7)), sem())
                .await
                .expect_err("8 is below the current version and not in its history");
        assert!(matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated), "{err}");
        // the orphan stays until a later change tidies it
        let mut listed = list_versions(storage.as_ref(), &ctx).await?;
        listed.sort();
        assert_eq!(listed, vec![8, 9]);
        let latest = fetch_latest(storage.as_ref(), &ctx, sem()).await?;
        assert_eq!((latest.n, tags(&latest)), (9, ["x", "y"].map(String::from).into()));
        Ok(())
    }

    /// R15 through the update loop: the lost change is retried on top of the
    /// current version.
    #[tokio_test(flavor = "multi_thread")]
    async fn a_lost_change_is_retried_on_top() -> Result<(), Box<dyn std::error::Error>> {
        let storage = new_in_memory_storage().await?;
        let new_manager = || {
            AssetManager::new_no_cache(
                Arc::clone(&storage),
                Settings::default(),
                SpecVersionBin::V3,
                1,
                100,
            )
        };
        let (manager, rival) = (new_manager(), new_manager());
        let snap = SnapshotId::random();
        manager.create_repo_info(Arc::new(base_info(&snap))).await?;
        let first = fetch_latest(
            storage.as_ref(),
            &StorageContext::unattributed(&Settings::default()),
            sem(),
        )
        .await?
        .n;

        // the update closure is sync, so the rival writes from its own runtime
        let rival_tags = |names: [&'static str; 2]| {
            std::thread::scope(|s| {
                s.spawn(|| {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("a runtime for the rival writer");
                    for name in names {
                        rt.block_on(rival.update_repo_info(
                            &RepoUpdateRetryConfig::default(),
                            |ri, backup_path, _| {
                                Ok(Arc::new(
                                    ri.add_tag(
                                        SpecVersionBin::V3,
                                        name,
                                        &snap,
                                        backup_path,
                                        100,
                                    )
                                    .inject()?,
                                ))
                            },
                        ))?;
                    }
                    Ok::<_, RepositoryError>(())
                })
                .join()
                .expect("the rival writer must not panic")
            })
        };
        let mut attempts = 0;
        manager
            .update_repo_info(&RepoUpdateRetryConfig::default(), |ri, backup_path, _| {
                attempts += 1;
                if attempts == 1 {
                    rival_tags(["x", "y"])?;
                }
                Ok(Arc::new(
                    ri.add_tag(SpecVersionBin::V3, "w", &snap, backup_path, 100)
                        .inject()?,
                ))
            })
            .await?;
        assert_eq!(attempts, 2);
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let latest = fetch_latest(storage.as_ref(), &ctx, sem()).await?;
        assert_eq!(latest.n, first + 3);
        assert_eq!(tags(&latest), ["w", "x", "y"].map(String::from).into());
        // the tidy-up runs in the background
        let mut waited = 0;
        while list_versions(storage.as_ref(), &ctx).await? != vec![first + 3] {
            assert!(waited < 500, "repo.d/ is never tidied");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            waited += 1;
        }
        Ok(())
    }

    /// On the first create of `repo.d/8`, a rival tidies 8 and answers like a
    /// storage that retried a create whose reply was lost.
    #[derive(Debug)]
    struct TidiedBeforeTheReply {
        snap: SnapshotId,
        base: Bytes,
        /// whether the intercepted create lands before the rival's changes
        lands: bool,
        /// whether a slow writer creates 8 again after the rival tidied it
        recreated: bool,
        fired: AtomicBool,
    }

    #[async_trait::async_trait]
    impl Intercept for TidiedBeforeTheReply {
        async fn put_object_conditional(
            &self,
            backend: &(dyn Storage + Send + Sync),
            ctx: &StorageContext<'_>,
            path: &str,
            bytes: Bytes,
            content_type: Option<&str>,
            metadata: Vec<(String, String)>,
            condition: PutCondition<'_>,
        ) -> StorageResult<VersionedUpdateResult> {
            if path != "repo.d/8" || self.fired.swap(true, Ordering::SeqCst) {
                return backend
                    .put_object_conditional(
                        ctx,
                        path,
                        bytes,
                        content_type,
                        metadata,
                        condition,
                    )
                    .await;
            }
            let eight = if self.lands {
                backend
                    .put_object_conditional(
                        ctx,
                        path,
                        bytes.clone(),
                        None,
                        vec![],
                        condition,
                    )
                    .await?;
                bytes
            } else {
                let x = tagged(&self.base, &self.snap, "x", "x-backup");
                backend
                    .put_object_conditional(ctx, path, x.clone(), None, vec![], condition)
                    .await?;
                x
            };
            let nine = tagged(&eight, &self.snap, "rival", "rival-backup");
            backend
                .put_object_conditional(
                    ctx,
                    "repo.d/9",
                    nine,
                    None,
                    vec![],
                    PutCondition::Create,
                )
                .await?;
            backend.delete_batch(ctx, REPO_D_DIR, vec![("8".to_string(), 0)]).await?;
            if self.recreated {
                let slow = tagged(&self.base, &self.snap, "s", "s-backup");
                backend
                    .put_object_conditional(ctx, path, slow, None, vec![], condition)
                    .await?;
            }
            Ok(VersionedUpdateResult::NotOnLatestVersion)
        }
    }

    #[tokio_test]
    async fn a_lost_reply_after_tidy_checks_the_ops_log()
    -> Result<(), Box<dyn std::error::Error>> {
        for (lands, recreated) in
            [(true, false), (true, true), (false, false), (false, true)]
        {
            let backend = new_in_memory_storage().await?;
            let snap = SnapshotId::random();
            let v7 = enc(&base_info(&snap));
            let storage = InterceptingStorage::new(
                Arc::clone(&backend),
                Arc::new(TidiedBeforeTheReply {
                    snap: snap.clone(),
                    base: v7.clone(),
                    lands,
                    recreated,
                    fired: AtomicBool::new(false),
                }),
            );
            let settings = Settings::default();
            let ctx = StorageContext::unattributed(&settings);
            write_version(storage.as_ref(), &ctx, 7, v7.clone(), None, sem()).await?;
            let w = tagged(&v7, &snap, "w", "w-backup");
            let res = write_version(
                storage.as_ref(),
                &ctx,
                8,
                w,
                Some(("w-backup", v7)),
                sem(),
            )
            .await;
            let latest = fetch_latest(storage.as_ref(), &ctx, sem()).await?;
            assert_eq!(latest.n, 9);
            let mut listed = list_versions(storage.as_ref(), &ctx).await?;
            listed.sort();
            assert_eq!(listed, if recreated { vec![7, 8, 9] } else { vec![7, 9] });
            if lands {
                res?;
                assert_eq!(tags(&latest), ["rival", "w"].map(String::from).into());
            } else {
                let err = res.expect_err("the rival's 8 isn't this change");
                assert!(
                    matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated),
                    "{err}"
                );
                assert_eq!(tags(&latest), ["rival", "x"].map(String::from).into());
            }
        }
        Ok(())
    }

    /// R16: creators that see each other's first versions both give up.
    #[tokio_test]
    async fn concurrent_creators_never_leave_two_versions()
    -> Result<(), Box<dyn std::error::Error>> {
        let backend = new_in_memory_storage().await?;
        let storage = LatencyStorage::new(Arc::clone(&backend), 2, 2);
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let snap = SnapshotId::random();
        let bytes = enc(&base_info(&snap));
        let (a, b) = tokio::join!(
            create_first(&storage, &ctx, 100, bytes.clone(), sem()),
            create_first(&storage, &ctx, 101, bytes.clone(), sem()),
        );
        let mut won: Vec<_> = [(100, a), (101, b)]
            .into_iter()
            .filter_map(|(n, res)| match res {
                Ok(()) => Some(Ok(n)),
                Err(err) if matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated) => {
                    None
                }
                Err(err) => Some(Err(err)),
            })
            .collect::<Result<_, _>>()?;
        let mut listed = list_versions(backend.as_ref(), &ctx).await?;
        won.sort();
        listed.sort();
        assert!(won.len() <= 1, "{won:?}");
        assert_eq!(listed, won);

        // a single creator wins; creating again fails
        let backend = new_in_memory_storage().await?;
        create_first(backend.as_ref(), &ctx, 5, bytes.clone(), sem()).await?;
        let err = create_first(backend.as_ref(), &ctx, 6, bytes, sem())
            .await
            .expect_err("repo.d/ holds a version");
        assert!(matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated), "{err}");
        assert_eq!(list_versions(backend.as_ref(), &ctx).await?, vec![5]);
        Ok(())
    }
}
