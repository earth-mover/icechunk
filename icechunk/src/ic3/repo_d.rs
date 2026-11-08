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
    let Some(raw) = read_version(storage, ctx, n).await? else {
        return Ok(None);
    };
    checked_header(&raw, FileTypeBin::RepoInfo)?;
    let raw_c = raw.clone();
    let info = decode_blocking(Arc::clone(decode), move || {
        repo_info_file::decode(&raw_c).inject()
    })
    .await?;
    if info.spec_version().inject()? != SpecVersionBin::V3 {
        return Err(malformed(format!(
            "{} holds a repo info of another spec version",
            version_path(n)
        )));
    }
    Ok(Some(RepoDVersion { n, info: Arc::new(info), raw }))
}

async fn read_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
) -> RepositoryResult<Option<Bytes>> {
    match storage.get_object_conditional(ctx, &version_path(n), None).await {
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
    for _ in 0..MAX_LISTINGS {
        let listed = list_versions(storage, ctx).await?;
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

/// Write `repo.d/<n>` with `PutCondition::Create`; `RepoInfoUpdated` if taken.
/// `backup` = (path, raw bytes of the previous version).
pub async fn write_version(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    n: u64,
    bytes: Bytes,
    backup: Option<(&str, Bytes)>,
) -> RepositoryResult<()> {
    let metadata = repo_info_metadata(SpecVersionBin::V3);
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
    match written {
        VersionedUpdateResult::Updated { .. } => Ok(()),
        // A retried create whose first reply was lost finds its own bytes,
        // which are unique to the attempt (its backup path is in the ops log).
        // FIXME(ic3): if a later change already tidied <n>, whether this
        // attempt landed is unknown and it is reported as a conflict.
        VersionedUpdateResult::NotOnLatestVersion => {
            match read_version(storage, ctx, n).await? {
                Some(stored) if stored == bytes => Ok(()),
                _ => Err(RepositoryError::capture(RepositoryErrorKind::RepoInfoUpdated)),
            }
        }
    }
}

/// Delete the listed versions below `below` (best effort, errors logged).
pub async fn tidy(
    storage: &dyn Storage,
    ctx: &StorageContext<'_>,
    below: u64,
    listed: &[u64],
) {
    let batch: Vec<_> =
        listed.iter().filter(|n| **n < below).map(|n| (n.to_string(), 0)).collect();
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

    use super::*;
    use crate::{
        format::{SnapshotId, snapshot::SnapshotInfo},
        new_in_memory_storage,
        storage::Settings,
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
            },
            100,
            None::<&()>,
            None,
            &[],
        );
        repo_info_file::encode(&info, SpecVersionBin::V3, 3).expect("encode").into()
    }

    fn sem() -> Arc<Semaphore> {
        Arc::new(Semaphore::new(4))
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
        let err = fetch_latest(storage.as_ref(), &ctx, &sem())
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
        let err = fetch_latest(storage.as_ref(), &ctx, &sem())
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
        write_version(storage.as_ref(), &ctx, 7, first.clone(), None).await?;
        let base = fetch_latest(storage.as_ref(), &ctx, &sem()).await?;
        assert_eq!(base.n, 7);
        assert_eq!(base.raw, first);

        let (a, b) = (encoded("a"), encoded("b"));
        let (ra, rb) = tokio::join!(
            write_version(
                storage.as_ref(),
                &ctx,
                8,
                a.clone(),
                Some(("backup-a", base.raw.clone()))
            ),
            write_version(
                storage.as_ref(),
                &ctx,
                8,
                b.clone(),
                Some(("backup-b", base.raw.clone()))
            ),
        );
        let (winner, loser) = match (ra, rb) {
            (Ok(()), Err(err)) => (a, err),
            (Err(err), Ok(())) => (b, err),
            other => panic!("exactly one writer must win: {other:?}"),
        };
        assert!(matches!(loser.kind, RepositoryErrorKind::RepoInfoUpdated), "{loser}");
        let latest = fetch_latest(storage.as_ref(), &ctx, &sem()).await?;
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
        write_version(storage.as_ref(), &ctx, 1, bytes.clone(), None).await?;
        write_version(storage.as_ref(), &ctx, 1, bytes, None).await?;
        let err = write_version(storage.as_ref(), &ctx, 1, encoded("other"), None)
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
            write_version(storage.as_ref(), &ctx, n, encoded(&n.to_string()), None)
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
            fetch_latest_listed(storage.as_ref(), &ctx, &sem(), None).await?;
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
        write_version(storage.as_ref(), &ctx, 1, encoded("1"), None).await?;
        let (cached, _) =
            fetch_latest_listed(storage.as_ref(), &ctx, &sem(), None).await?;
        // the cached version is returned without a GET while it is the latest
        let (again, _) =
            fetch_latest_listed(storage.as_ref(), &ctx, &sem(), Some(&cached)).await?;
        assert!(Arc::ptr_eq(&again.info, &cached.info));

        write_version(storage.as_ref(), &ctx, 2, encoded("2"), None).await?;
        tidy(storage.as_ref(), &ctx, 2, &[1]).await;
        let (latest, _) =
            fetch_latest_listed(storage.as_ref(), &ctx, &sem(), Some(&cached)).await?;
        assert_eq!(latest.n, 2);
        assert!(fetch_version(storage.as_ref(), &ctx, 1, &sem()).await?.is_none());
        Ok(())
    }
}
