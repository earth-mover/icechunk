//! The `repo` object: reading it and replacing it.

use std::sync::Arc;

use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};

use crate::{
    Storage, StorageError,
    asset_manager::{read_all, repo_info_metadata},
    format::{
        REPO_INFO_FILE_PATH, format_constants::SpecVersionBin, repo_info::RepoInfo,
        repo_info_file,
    },
    repository::{RepositoryErrorKind, RepositoryResult},
    storage::{
        self, GetModifiedResult, PutCondition, StorageContext, StorageErrorKind,
        VersionedUpdateResult,
    },
};

/// Starting buffer for the `repo` object.
const PREALLOC_BYTES: u64 = 8192;

/// What is at `repo`.
pub(crate) enum RepoObject {
    Missing,
    /// An Icechunk 2 repo info.
    V2 {
        info: Arc<RepoInfo>,
        version: storage::VersionInfo,
    },
    /// The object the switch writes: the last Icechunk 2 repo info under an Icechunk
    /// 3 header.
    Replaced {
        info: Arc<RepoInfo>,
        version: storage::VersionInfo,
    },
}

/// One uncached GET of `repo`.
pub(crate) async fn read_repo_object(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
) -> RepositoryResult<RepoObject> {
    let (data, version) =
        match storage.get_object_conditional(ctx, REPO_INFO_FILE_PATH, None).await {
            Ok(GetModifiedResult::Modified { data, new_version }) => (data, new_version),
            Ok(GetModifiedResult::OnLatestVersion) => {
                return Err(RepositoryErrorKind::Other(
                    "a read of `repo` without a version returned no data".to_string(),
                ))
                .capture();
            }
            Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => {
                return Ok(RepoObject::Missing);
            }
            Err(err) => return Err(err.inject()),
        };
    let bytes = read_all(data, PREALLOC_BYTES).await?;
    match repo_info_file::decode_replaced(&bytes).inject()? {
        Some(info) => Ok(RepoObject::Replaced { info: Arc::new(info), version }),
        None => {
            let info = repo_info_file::decode(&bytes).inject()?;
            Ok(RepoObject::V2 { info: Arc::new(info), version })
        }
    }
}

/// Whether [`replace_repo_object`] wrote.
#[derive(Debug)]
pub(crate) enum Replace {
    /// Written.
    Done,
    /// `repo` is no longer at the expected version. Nothing was written.
    Lost,
}

/// Writes the replaced `repo` object if `repo` is still at `expected`. With settings
/// that disable conditional updates the store writes without the condition, as for
/// every conditional update.
pub(crate) async fn replace_repo_object(
    storage: &(dyn Storage + Send + Sync),
    ctx: &StorageContext<'_>,
    info: &RepoInfo,
    expected: &storage::VersionInfo,
    compression_level: u8,
) -> RepositoryResult<Replace> {
    if !storage.can_write().await.inject()? {
        return Err(RepositoryErrorKind::ReadonlyStorage(
            "Cannot replace the `repo` object".to_string(),
        ))
        .capture();
    }
    let bytes = repo_info_file::encode_replaced(info, compression_level).inject()?;
    match storage
        .put_object_conditional(
            ctx,
            REPO_INFO_FILE_PATH,
            bytes.into(),
            None,
            repo_info_metadata(SpecVersionBin::V3),
            PutCondition::IfVersion(expected),
        )
        .await
        .inject()?
    {
        VersionedUpdateResult::Updated { .. } => Ok(Replace::Done),
        VersionedUpdateResult::NotOnLatestVersion => Ok(Replace::Lost),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use icechunk_macros::tokio_test;

    use super::{Replace, RepoObject, read_repo_object, replace_repo_object};
    use crate::{
        Repository,
        format::format_constants::SpecVersionBin,
        new_in_memory_storage,
        repository::RepositoryErrorKind,
        storage::{Settings, StorageContext, VersionInfo},
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[tokio_test]
    async fn an_empty_storage_has_no_repo_object() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        assert!(matches!(
            read_repo_object(storage.as_ref(), &ctx).await?,
            RepoObject::Missing
        ));
        Ok(())
    }

    #[tokio_test]
    async fn a_replaced_repo_object_keeps_the_repo_info_and_stops_open() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);

        let RepoObject::V2 { info, version } =
            read_repo_object(storage.as_ref(), &ctx).await?
        else {
            return Err("an Icechunk 2 `repo` object".into());
        };
        let (fetched, _) = repo.asset_manager().fetch_repo_info().await?;
        assert_eq!(info.bytes(), fetched.bytes());

        let Replace::Done =
            replace_repo_object(storage.as_ref(), &ctx, &info, &version, 3).await?
        else {
            return Err("nothing else wrote `repo`".into());
        };
        // the version it replaced is gone: the same call loses and writes nothing
        assert!(matches!(
            replace_repo_object(storage.as_ref(), &ctx, &info, &version, 3).await?,
            Replace::Lost
        ));

        let RepoObject::Replaced { info: kept, .. } =
            read_repo_object(storage.as_ref(), &ctx).await?
        else {
            return Err("the replaced `repo` object".into());
        };
        assert_eq!(kept.bytes(), info.bytes());

        // neither version opens: `repo` is replaced and no first root exists
        let err = Repository::open(Arc::clone(&storage))
            .execute()
            .await
            .err()
            .ok_or("open must fail")?;
        assert!(matches!(err.kind, RepositoryErrorKind::UpgradeUnfinished), "{err}");
        let err = Repository::exists(Arc::clone(&storage), None)
            .await
            .err()
            .ok_or("exists must fail")?;
        assert!(matches!(err.kind, RepositoryErrorKind::UpgradeUnfinished), "{err}");
        let text = err.to_string();
        for part in ["upgrade", "`repo`", "storage", "again"] {
            assert!(text.contains(part), "no {part:?} in {text}");
        }
        Ok(())
    }

    #[tokio_test]
    async fn without_conditional_updates_the_replace_is_a_plain_write() -> TestResult {
        let storage = new_in_memory_storage().await?;
        Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        let strict = Settings::default();
        let strict_ctx = StorageContext::unattributed(&strict);
        let RepoObject::V2 { info, .. } =
            read_repo_object(storage.as_ref(), &strict_ctx).await?
        else {
            return Err("an Icechunk 2 `repo` object".into());
        };
        let stale = VersionInfo::from_etag_only("stale".to_string());

        // with the condition, a version that is not the current one loses
        assert!(matches!(
            replace_repo_object(storage.as_ref(), &strict_ctx, &info, &stale, 3).await?,
            Replace::Lost
        ));
        assert!(matches!(
            read_repo_object(storage.as_ref(), &strict_ctx).await?,
            RepoObject::V2 { .. }
        ));

        // settings that disable conditional updates: the store drops the condition
        let loose = Settings {
            unsafe_use_conditional_update: Some(false),
            ..Settings::default()
        };
        let loose_ctx = StorageContext::unattributed(&loose);
        assert!(matches!(
            replace_repo_object(storage.as_ref(), &loose_ctx, &info, &stale, 3).await?,
            Replace::Done
        ));
        assert!(matches!(
            read_repo_object(storage.as_ref(), &strict_ctx).await?,
            RepoObject::Replaced { .. }
        ));
        Ok(())
    }
}
