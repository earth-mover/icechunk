//! Spec version 3 repositories.

use std::{
    collections::BTreeSet,
    num::{NonZeroU16, NonZeroUsize},
    sync::Arc,
};

use futures::TryStreamExt as _;
use icechunk::{
    Repository, RepositoryConfig, Storage,
    format::{
        OVERWRITTEN_FILES_PATH,
        format_constants::SpecVersionBin,
        repo_info::{RepoAvailability, RepoStatus},
        snapshot::SnapshotProperties,
        v3::ids::REPO_D_DIR,
    },
    new_in_memory_storage,
    ops::{
        GCError,
        gc::{GCConfig, garbage_collect},
    },
    repository::RepositoryErrorKind,
    storage::{Settings, StorageContext, latency::LatencyStorage},
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

async fn create_v3(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> Result<Repository, Box<dyn std::error::Error>> {
    Ok(Repository::create(Arc::clone(storage))
        .spec_version(SpecVersionBin::V3)
        .execute()
        .await?)
}

async fn listed(
    storage: &Arc<dyn Storage + Send + Sync>,
    prefix: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    let mut names: Vec<_> = storage
        .list_objects(&ctx, &format!("{prefix}/"))
        .await?
        .map_ok(|info| info.id)
        .try_collect()
        .await?;
    names.sort();
    Ok(names)
}

fn names<const N: usize>(names: [&str; N]) -> BTreeSet<String> {
    names.into_iter().map(String::from).collect()
}

#[tokio_test]
async fn create_and_reopen() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let before = chrono::Utc::now().timestamp_millis() as u64;
    let repo = create_v3(&storage).await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V3);
    assert_eq!(repo.list_branches().await?, names(["main"]));
    assert!(Repository::exists(Arc::clone(&storage), None).await?);

    // the first version is numbered with the creation time in milliseconds
    let versions = listed(&storage, REPO_D_DIR).await?;
    assert_eq!(versions.len(), 1);
    let n: u64 = versions[0].parse()?;
    assert!(n >= before && n <= chrono::Utc::now().timestamp_millis() as u64);
    // no IC2 repo object, no transaction log
    assert!(listed(&storage, "transactions").await?.is_empty());
    let all = listed(&storage, "").await?;
    assert!(!all.contains(&"repo".to_string()), "{all:?}");
    assert!(all.contains(&format!("{REPO_D_DIR}/{n}")), "{all:?}");
    assert!(all.iter().all(|name| !name.starts_with("refs/")), "{all:?}");

    let main = repo.lookup_branch("main").await?;
    let initial = repo.lookup_snapshot(&main).await?;
    assert!(initial.parent_id.is_none());
    assert_eq!(initial.flushed_at.timestamp_subsec_nanos() % 1000, 0);
    assert!(initial.pruned_ancestor_tx_logs.is_empty());

    repo.create_branch("dev", &main).await?;
    repo.create_tag("v1", &main).await?;

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.spec_version(), SpecVersionBin::V3);
    assert_eq!(reopened.list_branches().await?, names(["dev", "main"]));
    assert_eq!(reopened.list_tags().await?, names(["v1"]));
    assert_eq!(reopened.lookup_branch("dev").await?, main);
    assert_eq!(reopened.lookup_tag("v1").await?, main);
    let ancestry: Vec<_> = reopened
        .ancestry(&icechunk::repository::VersionInfo::TagRef("v1".to_string()))
        .await?
        .try_collect()
        .await?;
    assert_eq!(ancestry, vec![initial]);

    // open_or_create opens it
    let again = Repository::open_or_create(Arc::clone(&storage)).execute().await?;
    assert_eq!(again.spec_version(), SpecVersionBin::V3);

    // creating over it fails
    let err = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V3)
        .check_clean_root(false)
        .execute()
        .await
        .expect_err("repo.d/ holds a version");
    assert!(matches!(err.kind, RepositoryErrorKind::RepoInfoUpdated), "{err}");
    Ok(())
}

/// The repo info content keeps working through the update loop: metadata,
/// config, status, feature flags and the ops log over the backups.
#[tokio_test]
async fn repo_info_changes() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let metadata: SnapshotProperties =
        [("team".to_string(), serde_json::json!("ic3"))].into_iter().collect();
    repo.set_metadata(&metadata).await?;
    let repo = repo
        .reopen(
            Some(RepositoryConfig {
                inline_chunk_threshold_bytes: Some(17),
                ..Default::default()
            }),
            None,
        )
        .await?;
    repo.save_config().await?;
    repo.set_feature_flag("create_tag", Some(false)).await?;

    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.get_metadata().await?, metadata);
    assert_eq!(reopened.config().inline_chunk_threshold_bytes(), 17);
    let main = reopened.lookup_branch("main").await?;
    assert!(reopened.create_tag("t", &main).await.is_err());
    reopened.set_feature_flag("create_tag", None).await?;
    reopened.create_tag("t", &main).await?;

    reopened
        .set_status(&RepoStatus {
            availability: RepoAvailability::ReadOnly,
            set_at: chrono::Utc::now(),
            limited_availability_reason: Some("maintenance".to_string()),
        })
        .await?;
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    let status = reopened.get_status().await?;
    assert_eq!(status.availability, RepoAvailability::ReadOnly);
    assert_eq!(status.limited_availability_reason.as_deref(), Some("maintenance"));
    let err = reopened.create_tag("u", &main).await.expect_err("read-only");
    assert!(matches!(err.kind, RepositoryErrorKind::ReadonlyRepository(_)), "{err}");
    reopened
        .set_status(&RepoStatus {
            availability: RepoAvailability::Online,
            set_at: chrono::Utc::now(),
            limited_availability_reason: None,
        })
        .await?;
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.get_status().await?.availability, RepoAvailability::Online);

    let (ops, _, _) = reopened.ops_log().await?;
    let ops: Vec<_> = ops.try_collect().await?;
    // initialization, metadata, config, flag, flag, tag, status, status
    assert_eq!(ops.len(), 8);
    assert_eq!(listed(&storage, REPO_D_DIR).await?.len(), 1);
    Ok(())
}

#[tokio_test]
async fn changes_leave_one_version_and_backups() -> Result<(), Box<dyn std::error::Error>>
{
    let storage = new_in_memory_storage().await?;
    // creation and four changes: five versions
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;
    repo.create_branch("a", &main).await?;
    repo.create_branch("b", &main).await?;
    repo.create_tag("t", &main).await?;
    repo.delete_branch("a").await?;

    assert_eq!(listed(&storage, REPO_D_DIR).await?.len(), 1);
    assert_eq!(listed(&storage, OVERWRITTEN_FILES_PATH).await?.len(), 4);
    assert_eq!(repo.list_branches().await?, names(["b", "main"]));
    Ok(())
}

#[tokio_test]
async fn concurrent_changes_retry() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;
    // Every request waits, so both writers read the same version before
    // either writes it: one of them loses and retries.
    let slow: Arc<dyn Storage + Send + Sync> =
        Arc::new(LatencyStorage::new(Arc::clone(&storage), 5, 5));
    let first = Repository::open(Arc::clone(&slow)).execute().await?;
    let second = Repository::open(Arc::clone(&slow)).execute().await?;
    let (a, b) =
        tokio::join!(first.create_branch("a", &main), second.create_branch("b", &main));
    a?;
    b?;
    let reopened = Repository::open(Arc::clone(&storage)).execute().await?;
    assert_eq!(reopened.list_branches().await?, names(["a", "b", "main"]));
    assert_eq!(listed(&storage, REPO_D_DIR).await?.len(), 1);
    // two winning changes and the attempt that lost
    assert_eq!(listed(&storage, OVERWRITTEN_FILES_PATH).await?.len(), 3);
    Ok(())
}

#[tokio_test]
async fn unsupported_operations() -> Result<(), Box<dyn std::error::Error>> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3(&storage).await?;
    let main = repo.lookup_branch("main").await?;

    let gc = garbage_collect(
        Arc::clone(repo.asset_manager()),
        &GCConfig::clean_all(
            chrono::Utc::now(),
            chrono::Utc::now(),
            None,
            NonZeroU16::MIN,
            NonZeroUsize::MIN,
            NonZeroUsize::MIN,
            NonZeroU16::MIN,
            NonZeroU16::MIN,
            NonZeroU16::MIN,
            None,
            false,
        ),
        None,
        100,
    )
    .await
    .expect_err("no GC in ic3");
    assert!(
        matches!(
            &gc,
            GCError::Repository(err) if matches!(&err.kind, RepositoryErrorKind::Unsupported(_))
        ),
        "{gc}"
    );
    let err = repo.lookup_manifest_files(&main).await.err().expect("no manifests in ic3");
    assert!(matches!(err.kind, RepositoryErrorKind::Unsupported(_)), "{err}");
    let err = repo.rearrange_session("main").await.expect_err("no moves in ic3");
    assert_eq!(err.kind.to_string(), "rearrange sessions is not supported in ic3");
    Ok(())
}

#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn filesystem_storage_is_refused() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let storage = icechunk::storage::new_filesystem_storage(dir.path()).await?;
    let err = Repository::create(storage)
        .spec_version(SpecVersionBin::V3)
        .execute()
        .await
        .expect_err("ic3 refuses filesystem storage");
    assert_eq!(err.kind.to_string(), "filesystem storage is not supported in ic3");
    Ok(())
}
