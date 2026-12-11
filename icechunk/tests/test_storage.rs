use std::{
    collections::{HashMap, HashSet},
    env,
    future::Future,
    num::NonZeroU16,
    pin::Pin,
    sync::{Arc, LazyLock},
};

use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use futures::{StreamExt as _, TryStreamExt as _, stream};
use icechunk::{
    ObjectStorage, Repository, RepositoryConfig, Storage,
    asset_manager::AssetManager,
    config::{
        DEFAULT_MAX_CONCURRENT_REQUESTS, GcsCredentials, S3Credentials, S3Options,
        S3StaticCredentials,
    },
    error::ICError,
    format::{
        CHUNKS_FILE_PATH, ChunkId, MANIFESTS_FILE_PATH, OBJECT_ID_FIRST_CHARS,
        OBJECT_ID_ONE_CHAR_PREFIXES, Path, SNAPSHOTS_FILE_PATH, SnapshotId,
        TRANSACTION_LOGS_FILE_PATH, format_constants::SpecVersionBin, snapshot::Snapshot,
    },
    new_local_filesystem_storage,
    refs::{RefData, RefErrorKind},
    repository::{RepositoryError, RepositoryErrorKind},
    storage::{
        self, Attribution, AttributionLabels, ConcurrencySettings, ETag, Generation,
        PutCondition, RepositoryCreation, RequestAttribution, S3Storage, StorageContext,
        StorageErrorKind, StorageResult, VersionInfo, VersionedUpdateResult, WriteHint,
        mk_client, new_gcs_storage, new_http_storage, new_in_memory_storage,
        new_redirect_storage, new_s3_object_store_storage, new_s3_storage, s3_storage,
    },
};
use icechunk_arrow_object_store::object_store::azure::AzureConfigKey;
use icechunk_macros::tokio_test;
use pretty_assertions::{assert_eq, assert_ne};
use rstest::rstest;
use rstest_reuse::{self, *};
use tempfile::tempdir;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _},
    sync::oneshot,
};
use warp::Filter as _;

use crate::common;
use crate::common::Permission;

/// Every storage call in these tests carries full attribution, so each
/// backend is exercised with the longest header it will see in production.
static LABELS: LazyLock<AttributionLabels> = LazyLock::new(|| {
    #[expect(clippy::expect_used)]
    let attribution = Attribution::new()
        .with_client("storage-tests/1.0")
        .expect("valid client")
        .with_workload("test_storage")
        .expect("valid workload")
        .with_principal("tester")
        .expect("valid principal");
    AttributionLabels::from(&attribution)
});

fn attributed(settings: &storage::Settings) -> StorageContext<'_> {
    StorageContext::new(
        settings,
        RequestAttribution {
            labels: &LABELS,
            array: Some("group/array"),
            chunk: Some(&[1, 2, 3]),
        },
    )
}

#[template]
#[rstest]
#[case::v1(SpecVersionBin::V1)]
#[case::v2(SpecVersionBin::V2)]
#[case::v3(SpecVersionBin::V3)]
fn spec_version_cases(#[case] spec_version: SpecVersionBin) {}

#[template]
#[rstest]
#[case::v2(SpecVersionBin::V2)]
#[case::v3(SpecVersionBin::V3)]
fn v2_and_v3(#[case] spec_version: SpecVersionBin) {}

#[expect(clippy::expect_used)]
async fn mk_s3_storage(
    prefix: &str,
    permission: &Permission,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    let (access_key_id, secret_access_key) = permission.keys();

    let storage: Arc<dyn Storage + Send + Sync> = new_s3_storage(
        S3Options::default()
            .with_region("us-east-1")
            .with_endpoint_url("http://localhost:4200")
            .with_allow_http(true)
            .with_force_path_style(true),
        "testbucket".to_string(),
        Some(prefix.to_string()),
        Some(S3Credentials::Static(S3StaticCredentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
            expires_after: None,
        })),
        Vec::new(),
        Vec::new(),
        None,
    )
    .expect("Creating S3 storage failed");

    Ok(storage)
}

async fn mk_s3_object_store_storage(
    prefix: &str,
    permission: &Permission,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    let (access_key_id, secret_access_key) = permission.keys();

    let storage = Arc::new(
        ObjectStorage::new_s3(
            "testbucket".to_string(),
            Some(prefix.to_string()),
            Some(S3Credentials::Static(S3StaticCredentials {
                access_key_id: access_key_id.into(),
                secret_access_key: secret_access_key.into(),
                session_token: None,
                expires_after: None,
            })),
            Some(
                S3Options::default()
                    .with_region("us-east-1")
                    .with_endpoint_url("http://localhost:4200")
                    .with_allow_http(true)
                    .with_force_path_style(true),
            ),
            Vec::new(),
            Vec::new(),
        )
        .await?,
    );

    Ok(storage)
}

async fn mk_azure_blob_storage(
    prefix: &str,
) -> StorageResult<Arc<dyn Storage + Send + Sync>> {
    let storage = Arc::new(
        ObjectStorage::new_azure(
            "devstoreaccount1".to_string(),
            "testcontainer".to_string(),
            Some(prefix.to_string()),
            None,
            Some(HashMap::from([(AzureConfigKey::UseEmulator, "true".to_string())])),
        )
        .await?,
    );

    Ok(storage)
}

async fn with_storage<F, Fut>(
    permission: Permission,
    f: F,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: Fn(&'static str, Arc<dyn Storage + Send + Sync>) -> Fut,
    Fut: Future<Output = Result<(), Box<dyn std::error::Error>>>,
{
    with_storage_for(None, permission, f).await
}

/// Like [`with_storage`], leaving out the storages that can't hold repositories of
/// `spec_version`.
#[expect(clippy::expect_used)]
async fn with_storage_for<F, Fut>(
    spec_version: impl Into<Option<SpecVersionBin>>,
    permission: Permission,
    f: F,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: Fn(&'static str, Arc<dyn Storage + Send + Sync>) -> Fut,
    Fut: Future<Output = Result<(), Box<dyn std::error::Error>>>,
{
    let spec_version = spec_version.into();
    let s1 =
        mk_s3_storage(common::get_random_prefix("with_storage").as_str(), &permission)
            .await?;
    let s1slash = mk_s3_storage(
        format!("{}/", common::get_random_prefix("with_storage")).as_str(),
        &permission,
    )
    .await?;

    #[expect(clippy::unwrap_used)]
    let s2 = new_in_memory_storage().await.unwrap();
    let s3 = mk_s3_object_store_storage(
        format!("{}_object_store", common::get_random_prefix("with_storage")).as_str(),
        &permission,
    )
    .await?;
    let s3slash = mk_s3_object_store_storage(
        format!("{}_object_store/", common::get_random_prefix("with_storage")).as_str(),
        &permission,
    )
    .await?;
    let s4 =
        mk_azure_blob_storage(common::get_random_prefix("with_storage").as_str()).await?;
    let s4slash = mk_azure_blob_storage(
        format!("{}/", common::get_random_prefix("with_storage")).as_str(),
    )
    .await?;
    let dir = tempdir().expect("cannot create temp dir");
    let s5 = new_local_filesystem_storage(dir.path())
        .await
        .expect("Cannot create local Storage");

    let mut storages: Vec<(&'static str, Arc<dyn Storage + Send + Sync>)> = vec![
        ("in_memory", s2),
        ("local_filesystem", s5),
        ("s3_native", s1),
        ("s3_native_slash", s1slash),
        ("s3_object_store", s3),
        ("s3_object_store_slash", s3slash),
        ("azure_blob", s4),
        ("azure_blob_slash", s4slash),
    ];

    #[cfg(all(feature = "fs", unix))]
    let fs_dir = tempdir().expect("cannot create temp dir");
    // TODO: drop the skip once filesystem storage supports spec version 3.
    #[cfg(all(feature = "fs", unix))]
    if spec_version.is_none_or(|v| v < SpecVersionBin::V3) {
        storages.insert(
            2,
            ("filesystem", storage::new_filesystem_storage(fs_dir.path()).await?),
        );
    }

    if let Ok(e) = env::var("AWS_BUCKET")
        && !e.is_empty()
    {
        let prefix = common::get_random_prefix("with_storage");
        let s = common::make_aws_integration_storage(prefix.clone())?;
        storages.push(("AWS", s));

        let prefix = format!("{}/", common::get_random_prefix("with_storage"));
        let s = common::make_aws_integration_storage(prefix.clone())?;
        storages.push(("AWS_slash", s));
    }
    if let Ok(e) = env::var("R2_BUCKET")
        && !e.is_empty()
    {
        let prefix = common::get_random_prefix("with_storage");
        let s = common::make_r2_integration_storage(prefix.clone())?;
        storages.push(("R2", s));

        let prefix = format!("{}/", common::get_random_prefix("with_storage"));
        let s = common::make_r2_integration_storage(prefix.clone())?;
        storages.push(("R2_slash", s));
    }
    // HF_BUCKET is a repo variable, so Dependabot runs set it without the secret keys.
    if let Ok(e) = env::var("HF_BUCKET")
        && !e.is_empty()
        && env::var("HF_ACCESS_KEY_ID").is_ok_and(|k| !k.is_empty())
    {
        let prefix = common::get_random_prefix("with_storage");
        let s = common::make_hf_integration_storage(prefix.clone())?;
        storages.push(("HF", s));

        let prefix = format!("{}/", common::get_random_prefix("with_storage"));
        let s = common::make_hf_integration_storage(prefix.clone())?;
        storages.push(("HF_slash", s));
    }
    // if let Ok(e) = env::var("TIGRIS_BUCKET") && !e.is_empty() {
    //     let prefix = common::get_random_prefix("with_storage");
    //     let s = common::make_tigris_integration_storage(prefix.clone())?;
    //     storages.push(("Tigris", s));

    //     let prefix = format!("{}/", common::get_random_prefix("with_storage"));
    //     let s = common::make_tigris_integration_storage(prefix.clone())?;
    //     storages.push(("Tigris_slash", s));
    // }

    let futures = storages.into_iter().map(|(name, storage)| {
        println!("Using {name} storage");
        f(name, storage)
    });
    futures::future::try_join_all(futures).await?;

    Ok(())
}

/// The storage's default settings with more patient retries: the cloud buckets used by
/// [`with_storage`] are shared by all concurrent CI runs and can throttle with `SlowDown`.
async fn with_storage_settings(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> StorageResult<storage::Settings> {
    let retries = storage::Settings {
        retries: Some(storage::RetriesSettings {
            max_tries: NonZeroU16::new(16),
            initial_backoff_ms: Some(500),
            max_backoff_ms: Some(30_000),
        }),
        ..Default::default()
    };
    Ok(storage.default_settings().await?.merge(retries))
}

/// A repository config with the [`with_storage_settings`] retries.
async fn with_storage_repo_config(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> StorageResult<RepositoryConfig> {
    Ok(RepositoryConfig {
        storage: Some(with_storage_settings(storage).await?),
        ..Default::default()
    })
}

async fn async_read_to_bytes(
    mut read: Pin<Box<dyn AsyncRead + Send>>,
) -> Result<Vec<u8>, std::io::Error> {
    let mut data = Vec::with_capacity(1_024);
    read.read_to_end(&mut data).await?;
    Ok(data)
}

#[tokio_test]
async fn test_server_time() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        let settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&settings);
        storage
            .put_object(&ctx, "present", Bytes::new(), None, vec![], WriteHint::NewObject)
            .await?;
        // a 404 carries the time too
        for path in ["present", "missing"] {
            let before = Utc::now();
            let time = storage.server_time(&ctx, path).await?;
            let after = Utc::now();
            match name {
                "in_memory" | "local_filesystem" | "filesystem" => assert_eq!(time, None),
                _ => {
                    let time =
                        time.ok_or(format!("{name} reported no time for {path}"))?;
                    let slack = TimeDelta::minutes(1);
                    assert!(
                        time > before - slack && time < after + slack,
                        "{name} {path}: {time}"
                    );
                }
            }
        }
        Ok(())
    })
    .await
}

#[tokio_test]
async fn test_object_write_read() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |_, storage| async move {
        let storage_settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&storage_settings);
        let id = SnapshotId::random();
        let mut bytes: [u8; 1024] = core::array::from_fn(|_| rand::random());
        bytes[42] = 42;
        bytes[43] = 99;

        for dir in [
            SNAPSHOTS_FILE_PATH,
            MANIFESTS_FILE_PATH,
            TRANSACTION_LOGS_FILE_PATH,
            CHUNKS_FILE_PATH,
        ] {
            let path = format!("{dir}/{id}");

            storage
                .put_object(
                    &ctx,
                    path.as_str(),
                    Bytes::copy_from_slice(&bytes[..]),
                    Some("application/foo"),
                    vec![("foo".to_string(), "bar".to_string())],
                    WriteHint::Atomic,
                )
                .await?;

            // check with unknown size
            let read = storage.get_object(&ctx, path.as_str(), None).await?;
            assert_eq!(async_read_to_bytes(read).await?.as_slice(), bytes);

            // check with known size
            let read = storage.get_object(&ctx, path.as_str(), Some(&(0..1024))).await?;
            assert_eq!(async_read_to_bytes(read).await?.as_slice(), bytes);

            // check with small range
            let read = storage.get_object(&ctx, path.as_str(), Some(&(42..44))).await?;
            assert_eq!(
                async_read_to_bytes(read).await?.as_slice(),
                Bytes::copy_from_slice(&[42, 99])
            );
        }
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_tag_write_get(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage_for(spec_version, Permission::Modify, |name, storage| async move {
        // FilesystemStorage refuses IC1 repos
        if name == "filesystem" && spec_version == SpecVersionBin::V1 {
            return Ok(());
        }
        let config = with_storage_repo_config(&storage).await?;
        let repo = Repository::create(storage)
            .config(config)
            .spec_version(spec_version)
            .execute()
            .await?;
        repo.create_tag("mytag", &Snapshot::INITIAL_SNAPSHOT_ID).await?;
        let back = repo.lookup_tag("mytag").await?;
        assert_eq!(Snapshot::INITIAL_SNAPSHOT_ID, back);
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_fetch_non_existing_tag(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage_for(spec_version, Permission::Modify, |name, storage| async move {
        // FilesystemStorage refuses IC1 repos
        if name == "filesystem" && spec_version == SpecVersionBin::V1 {
            return Ok(());
        }
        let config = with_storage_repo_config(&storage).await?;
        let repo = Repository::create(storage)
            .config(config)
            .spec_version(spec_version)
            .execute()
            .await?;
        repo.create_tag("mytag", &Snapshot::INITIAL_SNAPSHOT_ID).await?;
        let back = repo.lookup_tag("non-existing-tag").await;
        assert!(
            matches!(
                back,
                Err(RepositoryError{kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(r)), ..}) if r == "non-existing-tag"
            )
            );

        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_create_existing_tag(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage_for(spec_version, Permission::Modify, |name, storage| async move {
        // FilesystemStorage refuses IC1 repos
        if name == "filesystem" && spec_version == SpecVersionBin::V1 {
            return Ok(());
        }
        let config = with_storage_repo_config(&storage).await?;
        let repo = Repository::create(storage)
            .config(config)
            .spec_version(spec_version)
            .execute()
            .await?;
        repo.create_tag("mytag", &Snapshot::INITIAL_SNAPSHOT_ID).await?;
        let res  = repo.create_tag("mytag", &Snapshot::INITIAL_SNAPSHOT_ID).await;
        assert!(
            matches!(
                res,
                Err(RepositoryError{kind: RepositoryErrorKind::Ref(RefErrorKind::TagAlreadyExists(r)), ..}) if r == "mytag"
            )
            );
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(v2_and_v3)]
async fn check_clean_repo(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        // FIXME(ic3): spec version 2 on filesystem storage, which ic3 doesn't support
        let spec_version =
            if name == "filesystem" { SpecVersionBin::V2 } else { spec_version };
        let config = with_storage_repo_config(&storage).await?;
        let _repo = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .config(config.clone())
            .execute()
            .await?;

        // creating repo with check_clean_repo = true
        // should fail because we wrote data above
        let res = Repository::create(Arc::clone(&storage))
            .spec_version(spec_version)
            .config(config.clone())
            .execute()
            .await;
        assert!(res.is_err());
        assert!(matches!(
            res,
            Err(ICError { kind: RepositoryErrorKind::ParentDirectoryNotClean, .. })
        ),);

        // creating repo with check_clean_repo = false
        // fails because it tries to overwrite a repo info that is not up to date
        let res = Repository::create(storage)
            .spec_version(spec_version)
            .config(config)
            .check_clean_root(false)
            .execute()
            .await;
        assert!(res.is_err());
        assert!(matches!(
            res,
            Err(ICError { kind: RepositoryErrorKind::RepoInfoUpdated, .. })
        ));

        Ok(())
    })
    .await?;
    Ok(())
}

/// Creating a repository at an empty prefix (the bucket/container root) is refused on
/// every cloud object-store backend — native S3 and the `object_store`-based S3,
/// Azure, and GCS — but allowed on in-memory and local-filesystem storage, and via
/// the test-only escape hatch. The gate runs before any network I/O, so this needs
/// no live servers (constructing each backend is lazy and does not connect).
#[tokio_test]
#[apply(v2_and_v3)]
async fn create_refuses_empty_prefix_on_object_store(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    fn s3_creds() -> S3Credentials {
        S3Credentials::Static(S3StaticCredentials {
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            session_token: None,
            expires_after: None,
        })
    }
    fn native_s3(prefix: &str) -> StorageResult<S3Storage> {
        s3_storage(
            S3Options::default().with_region("us-east-1"),
            "testbucket".to_string(),
            Some(prefix.to_string()),
            Some(s3_creds()),
            Vec::new(),
            Vec::new(),
            None,
        )
    }

    // Every create-capable cloud object-store backend, addressed at the bucket /
    // container root. Both `can_create_repository` and the `Repository::create` gate
    // run before any I/O, so none of these need a live server.
    let refused: Vec<(&str, Arc<dyn Storage + Send + Sync>)> = vec![
        ("native_s3", Arc::new(native_s3("")?)),
        ("object_store_s3", mk_s3_object_store_storage("", &Permission::Modify).await?),
        ("object_store_azure", mk_azure_blob_storage("").await?),
        (
            "object_store_gcs",
            Arc::new(ObjectStorage::new_gcs(
                "testbucket".to_string(),
                Some(String::new()),
                None,
                None,
                Vec::new(),
                Vec::new(),
            )?),
        ),
    ];
    for (name, storage) in refused {
        assert_eq!(
            storage.can_create_repository().await?,
            RepositoryCreation::RefusedEmptyPrefix,
            "{name}: empty-prefix creation should be refused at the storage level",
        );
        assert!(
            matches!(
                Repository::create(storage).spec_version(spec_version).execute().await,
                Err(ICError { kind: RepositoryErrorKind::EmptyPrefixCreation, .. })
            ),
            "{name}: Repository::create should fail with EmptyPrefixCreation",
        );
    }

    // Allowed: a non-empty prefix, the escape hatch (on both the native and the
    // object_store backends), and the non-cloud backends even at an empty prefix.
    let dir = tempdir()?;
    let allowed: Vec<(&str, Arc<dyn Storage + Send + Sync>)> = vec![
        ("native_s3_nonempty", Arc::new(native_s3("some/prefix")?)),
        (
            "native_s3_empty_with_hatch",
            Arc::new(native_s3("")?.unsafe_allow_empty_prefix_creation()),
        ),
        (
            "object_store_s3_empty_with_hatch",
            Arc::new(
                ObjectStorage::new_s3(
                    "testbucket".to_string(),
                    Some(String::new()),
                    Some(s3_creds()),
                    Some(S3Options::default().with_region("us-east-1")),
                    Vec::new(),
                    Vec::new(),
                )
                .await?
                .unsafe_allow_empty_prefix_creation(),
            ),
        ),
        ("in_memory", new_in_memory_storage().await?),
        ("local_filesystem", new_local_filesystem_storage(dir.path()).await?),
    ];
    for (name, storage) in allowed {
        assert_eq!(
            storage.can_create_repository().await?,
            RepositoryCreation::Allowed,
            "{name}: creation should be allowed",
        );
    }

    Ok(())
}

#[tokio_test]
async fn test_list_objects() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |_, storage| async move {
        let settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&settings);
        storage
            .put_object(
                &ctx,
                "foo/bar/1",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "foo/bar/2",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "foo/3",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "foo/4",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "5",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "6",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;

        for prefix in ["foo/bar", "foo/bar/"] {
            let mut obs: Vec<_> = storage
                .list_objects(&ctx, prefix)
                .await?
                .map_ok(|li| li.id)
                .try_collect()
                .await?;
            obs.sort();
            assert_eq!(obs, vec!["1".to_string(), "2".to_string()]);
        }

        for prefix in ["foo", "foo/"] {
            let mut obs: Vec<_> = storage
                .list_objects(&ctx, prefix)
                .await?
                .map_ok(|li| li.id)
                .try_collect()
                .await?;
            obs.sort();
            assert_eq!(
                obs,
                vec![
                    "3".to_string(),
                    "4".to_string(),
                    "bar/1".to_string(),
                    "bar/2".to_string()
                ]
            );
        }

        for prefix in ["", "/"] {
            let mut obs: Vec<_> = storage
                .list_objects(&ctx, prefix)
                .await?
                .map_ok(|li| li.id)
                .try_collect()
                .await?;
            obs.sort();
            assert_eq!(
                obs,
                vec![
                    "5".to_string(),
                    "6".to_string(),
                    "foo/3".to_string(),
                    "foo/4".to_string(),
                    "foo/bar/1".to_string(),
                    "foo/bar/2".to_string()
                ]
            );
        }

        Ok(())
    })
    .await?;
    Ok(())
}

fn prefixes(prefixes: &[&str]) -> Vec<String> {
    prefixes.iter().map(|p| (*p).to_string()).collect()
}

#[tokio_test]
async fn test_list_objects_with_id_prefixes() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |_, storage| async move {
        let settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&settings);
        for path in [
            "foo/0a",
            "foo/0b",
            "foo/1a",
            "foo/Za",
            "foo/0abc",
            "foo/0abd",
            "foo/bar/0c",
            "foo0/0d",
            "0e",
        ] {
            storage
                .put_object(
                    &ctx,
                    path,
                    Bytes::new(),
                    None,
                    Default::default(),
                    WriteHint::Atomic,
                )
                .await?;
        }

        for prefix in ["foo", "foo/"] {
            let mut obs: Vec<_> = storage
                .list_objects_with_id_prefixes(&ctx, prefix, &prefixes(&["0", "Z"]))
                .await?
                .map_ok(|li| li.id)
                .try_collect()
                .await?;
            obs.sort();
            assert_eq!(
                obs,
                vec![
                    "0a".to_string(),
                    "0abc".to_string(),
                    "0abd".to_string(),
                    "0b".to_string(),
                    "Za".to_string(),
                ]
            );

            // Prefixes longer than one character. `0ab` is deliberately
            // shorter than every id it matches: an id equal to the prefix
            // falls outside the offset listing the backends use.
            let mut obs: Vec<_> = storage
                .list_objects_with_id_prefixes(&ctx, prefix, &prefixes(&["0ab", "1"]))
                .await?
                .map_ok(|li| li.id)
                .try_collect()
                .await?;
            obs.sort();
            assert_eq!(
                obs,
                vec!["0abc".to_string(), "0abd".to_string(), "1a".to_string()]
            );

            let obs: Vec<_> = storage
                .list_objects_with_id_prefixes(&ctx, prefix, &[])
                .await?
                .map_ok(|li| li.id)
                .try_collect()
                .await?;
            assert!(obs.is_empty(), "empty prefix list returned {obs:?}");
        }

        Ok(())
    })
    .await?;
    Ok(())
}

/// The 1024 two-character prefixes cover the same keys as a plain listing.
#[tokio_test]
async fn test_list_objects_with_all_two_char_id_prefixes()
-> Result<(), Box<dyn std::error::Error>> {
    let two_chars: Vec<String> = {
        let mut chars: Vec<char> = OBJECT_ID_FIRST_CHARS.iter().copied().collect();
        chars.sort_unstable();
        chars.iter().flat_map(|a| chars.iter().map(move |b| format!("{a}{b}"))).collect()
    };
    assert_eq!(two_chars.len(), 1024);

    let in_memory = new_in_memory_storage().await?;
    let s3 = mk_s3_storage(
        common::get_random_prefix("two_char_prefixes").as_str(),
        &Permission::Modify,
    )
    .await?;
    for storage in [in_memory, s3] {
        let settings = storage.default_settings().await?;
        let ctx = attributed(&settings);
        let ids = ["00ABCD", "0ZABCD", "A0ABCD", "MKZZZZ", "Z0ABCD", "ZZABCD"];
        for id in ids {
            storage
                .put_object(
                    &ctx,
                    &format!("{CHUNKS_FILE_PATH}/{id}"),
                    Bytes::new(),
                    None,
                    Default::default(),
                    WriteHint::Atomic,
                )
                .await?;
        }

        let all: HashSet<String> = storage
            .list_objects(&ctx, CHUNKS_FILE_PATH)
            .await?
            .map_ok(|li| li.id)
            .try_collect()
            .await?;
        assert_eq!(all, ids.iter().map(|id| (*id).to_string()).collect());

        let split: HashSet<String> = storage
            .list_objects_with_id_prefixes(&ctx, CHUNKS_FILE_PATH, &two_chars)
            .await?
            .map_ok(|li| li.id)
            .try_collect()
            .await?;
        assert_eq!(split, all);
    }
    Ok(())
}

#[tokio_test]
async fn test_list_objects_with_id_prefixes_at_bucket_root()
-> Result<(), Box<dyn std::error::Error>> {
    let (access_key_id, secret_access_key) = Permission::Modify.keys();
    let storage = ObjectStorage::new_s3(
        "testbucket".to_string(),
        None,
        Some(S3Credentials::Static(S3StaticCredentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
            expires_after: None,
        })),
        Some(
            S3Options::default()
                .with_region("us-east-1")
                .with_endpoint_url("http://localhost:4200")
                .with_allow_http(true)
                .with_force_path_style(true),
        ),
        Vec::new(),
        Vec::new(),
    )
    .await?;
    let settings = storage.default_settings().await?;
    let ctx = attributed(&settings);
    let dir = common::get_random_prefix("root_first_chars");
    for id in ["0a", "1a", "Za"] {
        storage
            .put_object(
                &ctx,
                &format!("{dir}/{id}"),
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
    }

    let mut obs: Vec<_> = storage
        .list_objects_with_id_prefixes(&ctx, &dir, &prefixes(&["0", "Z"]))
        .await?
        .map_ok(|li| li.id)
        .try_collect()
        .await?;
    obs.sort();
    assert_eq!(obs, vec!["0a".to_string(), "Za".to_string()]);
    Ok(())
}

#[tokio_test]
async fn test_gcs_list_objects_with_id_prefixes() -> Result<(), Box<dyn std::error::Error>>
{
    let storage = new_gcs_storage(
        "al-public-test-bucket".to_string(),
        Some("verification-copy".to_string()),
        Some(GcsCredentials::Anonymous),
        None,
        Vec::new(),
        Vec::new(),
    )?;
    // GC fans listings out per id prefix only on backends that list a prefix
    // natively; GCS must be one of them or GC repeats the full listing per prefix
    assert!(storage.lists_id_prefixes_natively());
    let settings = storage.default_settings().await?;
    let ctx = attributed(&settings);
    for prefix in [
        CHUNKS_FILE_PATH,
        MANIFESTS_FILE_PATH,
        SNAPSHOTS_FILE_PATH,
        TRANSACTION_LOGS_FILE_PATH,
    ] {
        let all: HashSet<String> = storage
            .list_objects(&ctx, prefix)
            .await?
            .map_ok(|li| li.id)
            .try_collect()
            .await?;
        assert!(!all.is_empty(), "no objects under {prefix}");
        let split: HashSet<String> = storage
            .list_objects_with_id_prefixes(&ctx, prefix, &OBJECT_ID_ONE_CHAR_PREFIXES)
            .await?
            .map_ok(|li| li.id)
            .try_collect()
            .await?;
        assert_eq!(split, all);

        let first_char =
            all.iter().filter_map(|id| id.chars().next()).min().unwrap_or('0');
        let one_char: HashSet<String> = storage
            .list_objects_with_id_prefixes(
                &ctx,
                prefix,
                &prefixes(&[first_char.to_string().as_str()]),
            )
            .await?
            .map_ok(|li| li.id)
            .try_collect()
            .await?;
        let expected: HashSet<String> =
            all.iter().filter(|id| id.starts_with(first_char)).cloned().collect();
        assert_eq!(one_char, expected);

        // A two-character prefix of one of those ids.
        if let Some(two_chars) = expected
            .iter()
            .find(|id| id.chars().count() > 2)
            .map(|id| id.chars().take(2).collect::<String>())
        {
            let two: HashSet<String> = storage
                .list_objects_with_id_prefixes(
                    &ctx,
                    prefix,
                    &prefixes(&[two_chars.as_str()]),
                )
                .await?
                .map_ok(|li| li.id)
                .try_collect()
                .await?;
            let expected: HashSet<String> = all
                .iter()
                .filter(|id| id.starts_with(two_chars.as_str()))
                .cloned()
                .collect();
            assert_eq!(two, expected);
        }
    }
    Ok(())
}

#[tokio_test]
async fn conditional_create_conflicts_with_existing()
-> Result<(), Box<dyn std::error::Error>> {
    // Exercises the readback's `NotOurWrite` branch (metadata-enabled
    // backends) and the `NotStamped` branch (local_filesystem); both
    // must surface as `NotOnLatestVersion`.
    with_storage(Permission::Modify, |_, storage| async move {
        let settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&settings);
        let path = "conditional-create-conflict";

        storage
            .put_object(
                &ctx,
                path,
                Bytes::from_static(b"first"),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;

        let conditional_res = storage
            .put_object_conditional(
                &ctx,
                path,
                Bytes::from_static(b"second"),
                None,
                Default::default(),
                PutCondition::Create,
            )
            .await?;

        assert!(matches!(conditional_res, VersionedUpdateResult::NotOnLatestVersion));
        Ok(())
    })
    .await?;
    Ok(())
}

/// Deterministic #2099 regression: a conditional create whose response was
/// lost must recover via the write-id readback with a *fresh* etag. We model
/// the retry by seeding the object with a known write-id, then forcing the
/// create to reuse it.
async fn assert_lost_response_recovers_with_fresh_etag(
    label: &str,
    multipart: bool,
    requester_pays: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // rustfs ignores the requester-pays header; setting it only exercises the
    // requester-pays branch of the readback HEAD.
    let (access_key_id, secret_access_key) = Permission::Modify.keys();
    let storage = new_s3_storage(
        S3Options::default()
            .with_region("us-east-1")
            .with_endpoint_url("http://localhost:4200")
            .with_allow_http(true)
            .with_force_path_style(true)
            .with_requester_pays(requester_pays),
        "testbucket".to_string(),
        Some(common::get_random_prefix(label)),
        Some(S3Credentials::Static(S3StaticCredentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
            expires_after: None,
        })),
        Vec::new(),
        Vec::new(),
        None,
    )?;
    let mut settings = storage.default_settings().await?;
    if multipart {
        // Tiny threshold so small writes exercise the multipart path.
        settings.minimum_size_for_multipart_upload = Some(1);
    }
    let ctx = attributed(&settings);
    let key = "lost-response-create";
    let forced = format!("forced-write-id-{label}");

    // The first attempt that landed before its response was lost.
    icechunk_s3::test_util::force_next_write_id(forced.clone());
    let seeded = storage
        .put_object_conditional(
            &ctx,
            key,
            Bytes::from_static(b"v1"),
            None,
            Default::default(),
            PutCondition::Create,
        )
        .await?
        .must_write()?;

    // The retry: same write-id; conditional create 412s, readback recovers it.
    icechunk_s3::test_util::force_next_write_id(forced);
    let recovered = match storage
        .put_object_conditional(
            &ctx,
            key,
            Bytes::from_static(b"v2"),
            None,
            Default::default(),
            PutCondition::Create,
        )
        .await?
    {
        VersionedUpdateResult::Updated { new_version } => new_version,
        VersionedUpdateResult::NotOnLatestVersion => {
            panic!("{label}: lost-response create should recover, got NotOnLatestVersion")
        }
    };
    assert_eq!(recovered.etag(), seeded.etag(), "{label}: recovered a stale etag");

    // Freshness: a stale recovered etag would 412 the follow-on update.
    let follow_on = storage
        .put_object_conditional(
            &ctx,
            key,
            Bytes::from_static(b"v3"),
            None,
            Default::default(),
            PutCondition::IfVersion(&recovered),
        )
        .await?;
    assert!(
        matches!(follow_on, VersionedUpdateResult::Updated { .. }),
        "{label}: recovered etag was stale; follow-on conditional update failed"
    );
    Ok(())
}

#[tokio_test]
async fn lost_response_conditional_create_recovers_single()
-> Result<(), Box<dyn std::error::Error>> {
    assert_lost_response_recovers_with_fresh_etag("lost-response-single", false, false)
        .await
}

#[tokio_test]
async fn lost_response_conditional_create_recovers_multipart()
-> Result<(), Box<dyn std::error::Error>> {
    assert_lost_response_recovers_with_fresh_etag("lost-response-multipart", true, false)
        .await
}

#[tokio_test]
async fn lost_response_conditional_create_recovers_requester_pays()
-> Result<(), Box<dyn std::error::Error>> {
    assert_lost_response_recovers_with_fresh_etag(
        "lost-response-requester-pays",
        false,
        true,
    )
    .await
}

#[tokio_test]
async fn test_delete_objects() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |_, storage| async move {
        let settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&settings);
        storage
            .put_object(
                &ctx,
                "foo/bar/1",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "foo/bar/2",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "foo/3",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "foo/4",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "5",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        storage
            .put_object(
                &ctx,
                "6",
                Bytes::new(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;

        // passing a prefix without slash
        let res = storage
            .delete_objects(&ctx, "foo/bar", stream::iter([("1".to_string(), 1)]).boxed())
            .await?;
        assert_eq!(res.deleted_objects, 1);
        assert_eq!(res.deleted_bytes, 1);

        // passing a prefix with slash
        let res = storage
            .delete_objects(
                &ctx,
                "foo/bar/",
                stream::iter([("2".to_string(), 2)]).boxed(),
            )
            .await?;
        assert_eq!(res.deleted_objects, 1);
        assert_eq!(res.deleted_bytes, 2);

        let mut obs: Vec<_> = storage
            .list_objects(&ctx, "foo/bar")
            .await?
            .map_ok(|li| li.id)
            .try_collect()
            .await?;
        obs.sort();
        assert!(obs.is_empty());

        // passing a prefix without slash
        let res = storage
            .delete_objects(
                &ctx,
                "",
                stream::iter([("foo/3".to_string(), 5), ("foo/4".to_string(), 6)])
                    .boxed(),
            )
            .await?;
        assert_eq!(res.deleted_objects, 2);
        assert_eq!(res.deleted_bytes, 11);

        let mut obs: Vec<_> = storage
            .list_objects(&ctx, "foo")
            .await?
            .map_ok(|li| li.id)
            .try_collect()
            .await?;
        obs.sort();
        assert!(obs.is_empty());

        // deleting a key that isn't there (anymore) succeeds
        let res = storage
            .delete_objects(&ctx, "foo", stream::iter([("3".to_string(), 5)]).boxed())
            .await?;
        assert!(res.deleted_objects <= 1);

        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_fetch_non_existing_branch(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage_for(spec_version, Permission::Modify, |name, storage| async move {
        // FilesystemStorage refuses IC1 repos
        if name == "filesystem" && spec_version == SpecVersionBin::V1 {
            return Ok(());
        }
        let config = with_storage_repo_config(&storage).await?;
        let repo = Repository::create(storage)
            .config(config)
            .spec_version(spec_version)
            .execute()
            .await?;
        let back = repo.lookup_branch("non-existing-branch").await;
        assert!(
            matches!(
                back,
                Err(RepositoryError{kind: RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(r)), ..}) if r == "non-existing-branch"
            )
        );
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_write_config_on_empty(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |_, storage| async move {
        let storage_settings = with_storage_settings(&storage).await?;

        let am = Arc::new(AssetManager::new_no_cache(
            storage,
            storage_settings,
            spec_version,
            1, // we are only reading, compression doesn't matter
            DEFAULT_MAX_CONCURRENT_REQUESTS,
        ));
        let config = RepositoryConfig::default();
        let Some(version) =
            am.try_update_config(&config, &VersionInfo::for_creation(), None).await?
        else {
            panic!()
        };
        assert_ne!(version, VersionInfo::for_creation());
        let res = am.fetch_config().await?;
        match res {
            Some((result, actual_version)) => {
                assert_eq!(result, config);
                assert_eq!(actual_version, version);
            }
            None => panic!("Couldn't get file"),
        }
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_write_config_on_existing(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        // `try_update_config` is the IC1 config path, which FilesystemStorage
        // refuses: it updates only `repo` conditionally.
        if name == "filesystem" {
            return Ok(());
        }
        let am = Arc::new(AssetManager::new_no_cache(
            Arc::clone(&storage),
            with_storage_settings(&storage).await?,
            spec_version,
            1, // we are only reading, compression doesn't matter
            DEFAULT_MAX_CONCURRENT_REQUESTS,
        ));
        let config1 = RepositoryConfig::default();
        let Some(first_version) =
            am.try_update_config(&config1, &VersionInfo::for_creation(), None).await?
        else {
            panic!()
        };
        let config2 =
            RepositoryConfig { inline_chunk_threshold_bytes: Some(42), ..config1 };
        let Some(second_version) =
            am.try_update_config(&config2, &first_version, Some("foo/baz")).await?
        else {
            panic!()
        };
        assert_ne!(second_version, first_version);
        let (fetched_config, fetched_version) = am.fetch_config().await?.unwrap();
        assert_eq!(second_version, fetched_version);
        assert_eq!(config2, fetched_config);
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_write_config_fails_on_bad_version_when_non_existing(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    // FIXME: this test fails in MinIO but seems to work on S3
    let storage = new_in_memory_storage().await.unwrap();
    let storage_settings = storage.default_settings().await?;
    let am = Arc::new(AssetManager::new_no_cache(
        storage,
        storage_settings,
        spec_version,
        1, // we are only reading, compression doesn't matter
        DEFAULT_MAX_CONCURRENT_REQUESTS,
    ));
    let config = RepositoryConfig::default();
    let err = am
        .try_update_config(
            &config,
            &VersionInfo::from_etag_only("00000000000000000000000000000000".to_string()),
            Some("foo/bar"),
        )
        .await;
    assert!(matches!(
        err,
        Err(RepositoryError {
            kind: RepositoryErrorKind::StorageError(StorageErrorKind::ObjectNotFound,),
            ..
        })
    ));
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_write_config_fails_on_bad_version_when_existing(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |storage_type, storage| async move {
        let storage_settings = with_storage_settings(&storage).await?;
        let am = Arc::new(AssetManager::new_no_cache(
            storage,
            storage_settings,
            spec_version,
            1, // we are only reading, compression doesn't matter
            DEFAULT_MAX_CONCURRENT_REQUESTS,
        ));

        let config1 = RepositoryConfig::default();
        let Some(version) =
            am.try_update_config(&config1, &VersionInfo::for_creation(), None).await?
        else {
            panic!()
        };
        let update_res = am
            .try_update_config(
                &config1,
                &VersionInfo {
                    etag: Some(ETag("00000000000000000000000000000000".to_string())),
                    generation: Some(Generation("0".to_string())),
                },
                Some("foo/bar"),
            )
            .await?;

        if storage_type == "local_filesystem" {
            // FIXME: local file system doesn't have conditional updates yet
            assert!(update_res.is_some());
        } else {
            assert!(update_res.is_none());
        }

        let (fetched_config, fetched_version) = am.fetch_config().await?.unwrap();
        if storage_type == "local_filesystem" {
            // FIXME: local file system doesn't have conditional updates yet
            assert_ne!(fetched_version, version);
            assert_eq!(fetched_config, config1);
        } else {
            assert_eq!(fetched_version, version);
            assert_eq!(fetched_config, config1);
        }
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_write_config_can_overwrite_with_unsafe_config(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        let storage_settings = storage::Settings {
            unsafe_use_conditional_update: Some(false),
            unsafe_use_conditional_create: Some(false),
            ..with_storage_settings(&storage).await?
        };
        let am = Arc::new(AssetManager::new_no_cache(
            storage,
            storage_settings,
            spec_version,
            1, // we are only reading, compression doesn't matter
            DEFAULT_MAX_CONCURRENT_REQUESTS,
        ));

        let config1 = RepositoryConfig::default();
        match am.try_update_config(&config1, &VersionInfo::for_creation(), None).await? {
            Some(new_version) => new_version,
            None => panic!(),
        };
        // FilesystemStorage ignores the unsafe settings: updates stay conditional
        let ignores_unsafe_settings = name == "filesystem";
        let config2 = RepositoryConfig {
            inline_chunk_threshold_bytes: Some(0),
            ..Default::default()
        };
        if ignores_unsafe_settings {
            let res = am
                .try_update_config(&config2, &VersionInfo::for_creation(), None)
                .await?;
            assert!(res.is_none(), "{res:?}");
            assert_eq!(am.fetch_config().await?.unwrap().0, config1);
        }

        // a stale version: the write lands only if the condition is skipped
        let update_res = am
            .try_update_config(
                &config2,
                &VersionInfo {
                    etag: Some(ETag("other-bad-etag".to_string())),
                    generation: Some(Generation("55".to_string())),
                },
                Some("foo/bar"),
            )
            .await?;
        let expected = if ignores_unsafe_settings {
            assert!(update_res.is_none(), "{name}: {update_res:?}");
            config1
        } else {
            assert!(update_res.is_some(), "{name}: {update_res:?}");
            config2
        };
        assert_eq!(am.fetch_config().await?.unwrap().0, expected, "{name}");
        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
async fn test_storage_classes() -> Result<(), Box<dyn std::error::Error>> {
    let Some(store) = common::aws_real_store() else {
        return Ok(());
    };
    let prefix = common::get_random_prefix("test_storage_classes");
    let st = common::make_aws_integration_storage(prefix.clone())?;
    check_storage_classes(st, &store, &prefix).await
}

/// Same as [`test_storage_classes`] but through the `object_store` backend.
#[tokio_test]
async fn test_storage_classes_object_store() -> Result<(), Box<dyn std::error::Error>> {
    let Some(store) = common::aws_real_store() else {
        return Ok(());
    };
    let prefix = common::get_random_prefix("test_storage_classes_object_store");
    let st = new_s3_object_store_storage(
        store.options().clone(),
        store.bucket().to_string(),
        Some(prefix.clone()),
        Some(store.credentials().clone()),
        Vec::new(),
        Vec::new(),
    )
    .await?;
    check_storage_classes(st, &store, &prefix).await
}

/// Write two objects as `STANDARD_IA` and one with the default class, then
/// list the prefix with the AWS SDK and check the classes S3 recorded.
async fn check_storage_classes(
    st: Arc<dyn Storage + Send + Sync>,
    store: &common::RealStore,
    prefix: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = mk_client(
        store.options(),
        store.credentials().clone(),
        Vec::new(),
        Vec::new(),
        &storage::Settings::default(),
    )
    .await;

    let ia_settings = storage::Settings {
        storage_class: Some("STANDARD_IA".to_string()),
        ..storage::Settings::default()
    };
    let ia_ctx = attributed(&ia_settings);
    let default_settings = storage::Settings::default();
    let default_ctx = attributed(&default_settings);

    // we write 2 chunks in IA and one in standard, in ascending order of id
    st.put_object(
        &ia_ctx,
        "chunks/000000000000",
        Bytes::new(),
        None,
        Default::default(),
        WriteHint::Atomic,
    )
    .await?;
    st.put_object(
        &ia_ctx,
        "chunks/000000000001",
        Bytes::new(),
        None,
        Default::default(),
        WriteHint::Atomic,
    )
    .await?;
    st.put_object(
        &default_ctx,
        "chunks/000000000002",
        Bytes::new(),
        None,
        Default::default(),
        WriteHint::Atomic,
    )
    .await?;
    let out = client
        .list_objects_v2()
        .bucket(store.bucket())
        .prefix(format!("{prefix}/chunks"))
        .into_paginator()
        .send()
        .collect::<Vec<_>>()
        .await
        .pop()
        .unwrap()
        .unwrap();
    assert_eq!(
        out.contents()
            .iter()
            .map(|o| o.storage_class().unwrap().to_string())
            .collect::<Vec<_>>(),
        vec!["STANDARD_IA", "STANDARD_IA", "STANDARD"]
    );

    Ok(())
}

/// Backends with storage classes accept a valid class and reject a bogus one; a
/// bogus class that writes fine was never sent. Backends without classes accept any.
#[tokio_test]
async fn test_storage_class_reaches_backend() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        let valid_class = match name {
            "in_memory" | "local_filesystem" | "filesystem" => None,
            // rustfs only accepts REDUCED_REDUNDANCY
            n if n.starts_with("s3_") => Some("REDUCED_REDUNDANCY"),
            n if n.starts_with("azure_blob") => Some("Cool"),
            n if n.starts_with("AWS") || n.starts_with("R2") => Some("STANDARD_IA"),
            // the HF gateway's storage class support is unknown
            n if n.starts_with("HF") => return Ok(()),
            _ => panic!("add backend {name} to this test"),
        };
        const BOGUS: &str = "NOT_A_STORAGE_CLASS";
        let settings = with_storage_settings(&storage).await?;
        match valid_class {
            Some(class) => {
                put_with_storage_class(&storage, &settings, class).await?;
                let bogus = put_with_storage_class(&storage, &settings, BOGUS).await;
                assert!(bogus.is_err(), "{name}: storage class was not sent");
            }
            None => {
                put_with_storage_class(&storage, &settings, BOGUS).await?;
            }
        }
        Ok(())
    })
    .await
}

async fn put_with_storage_class(
    storage: &Arc<dyn Storage + Send + Sync>,
    settings: &storage::Settings,
    class: &str,
) -> StorageResult<()> {
    let settings =
        storage::Settings { storage_class: Some(class.to_string()), ..settings.clone() };
    let ctx = attributed(&settings);
    let key = format!("{CHUNKS_FILE_PATH}/{}", ChunkId::random());
    storage
        .put_object(
            &ctx,
            &key,
            Bytes::from_static(b"storage class"),
            None,
            vec![],
            WriteHint::Atomic,
        )
        .await
}

#[tokio::test]
async fn test_write_object_larger_than_multipart_threshold()
-> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |_, storage| async move {
        let custom_settings = storage::Settings {
            minimum_size_for_multipart_upload: Some(100),
            ..with_storage_settings(&storage).await?
        };
        let custom_ctx = attributed(&custom_settings);

        let id = ChunkId::random();
        let path = format!("{MANIFESTS_FILE_PATH}/{id}");
        let bytes = Bytes::copy_from_slice(&[0; 1024]);

        storage
            .put_object(
                &custom_ctx,
                path.as_str(),
                bytes.clone(),
                None,
                Default::default(),
                WriteHint::Atomic,
            )
            .await?;
        let fetched = async_read_to_bytes(
            storage.get_object(&custom_ctx, path.as_str(), Some(&(0..1024))).await?,
        )
        .await?;
        assert_eq!(fetched, bytes);

        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
async fn test_get_object_conditional() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        let storage_settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&storage_settings);
        let id = SnapshotId::random();
        let bytes: [u8; 1024] = core::array::from_fn(|_| rand::random());

        let path = format!("{MANIFESTS_FILE_PATH}/{id}");

        storage
            .put_object(
                &ctx,
                path.as_str(),
                Bytes::copy_from_slice(&bytes[..]),
                Some("application/foo"),
                vec![("foo".to_string(), "bar".to_string())],
                WriteHint::Atomic,
            )
            .await?;

        // get version for existing object
        let storage::GetModifiedResult::Modified { data: read, new_version: version } =
            storage.get_object_conditional(&ctx, path.as_str(), None).await?
        else {
            panic!("Didn't return data");
        };
        assert_eq!(async_read_to_bytes(read).await?.as_slice(), bytes);

        // conditional get, should return OnLatestVersion
        let res =
            storage.get_object_conditional(&ctx, path.as_str(), Some(&version)).await?;
        if name.starts_with("HF") {
            // the Huggin Face gateway ignores If-None-Match on GetObject and re-sends the object
            assert!(matches!(res, storage::GetModifiedResult::Modified { .. }));
        } else {
            assert!(matches!(res, storage::GetModifiedResult::OnLatestVersion));
        }

        // conditional get without a version, should return Modified
        let res = storage.get_object_conditional(&ctx, path.as_str(), None).await?;
        if let storage::GetModifiedResult::Modified { data, .. } = res {
            assert_eq!(async_read_to_bytes(data).await?.as_slice(), bytes);
        } else {
            panic!("Didn't return data");
        }

        // conditional get random etag, should return Modified
        let res = storage
            .get_object_conditional(
                &ctx,
                path.as_str(),
                Some(&VersionInfo::from_etag_only("0xbadc0ffee".to_string())),
            )
            .await?;
        if let storage::GetModifiedResult::Modified { data, .. } = res {
            assert_eq!(async_read_to_bytes(data).await?.as_slice(), bytes);
        } else {
            panic!("Didn't return data");
        }

        Ok(())
    })
    .await?;
    Ok(())
}

#[tokio_test]
async fn test_get_object_range_if_match() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        let settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&settings);
        let path = format!("{MANIFESTS_FILE_PATH}/{}", SnapshotId::random());
        let bytes: Vec<u8> = (0..100).collect();
        storage
            .put_object(&ctx, &path, Bytes::from(bytes), None, vec![], WriteHint::Atomic)
            .await?;
        let range = 10..14;
        let read = |etag: ETag| {
            let storage = Arc::clone(&storage);
            let (path, range) = (path.clone(), range.clone());
            async move {
                storage.get_object_range_if_match(&ctx, &path, Some(&range), &etag).await
            }
        };
        let stale = ETag("0xbadc0ffee".to_string());

        if name == "filesystem" {
            assert!(read(stale).await.is_err());
            return Ok(());
        }

        let storage::GetModifiedResult::Modified { new_version, .. } =
            storage.get_object_conditional(&ctx, &path, None).await?
        else {
            panic!("{name}: didn't return data");
        };
        let etag = new_version.etag.expect("backend without ETags");

        let storage::GetIfMatchResult::Matched(stream) = read(etag.clone()).await? else {
            panic!("{name}: the matching ETag reads as modified");
        };
        let parts: Vec<Bytes> = stream.try_collect().await?;
        assert_eq!(parts.concat(), vec![10, 11, 12, 13], "{name}");

        let quoted = ETag(format!("\"{}\"", storage::strip_quotes(&etag.0)));
        assert!(
            matches!(read(quoted).await?, storage::GetIfMatchResult::Matched(_)),
            "{name}: quotes are not ignored"
        );
        assert!(
            matches!(read(stale).await?, storage::GetIfMatchResult::Modified),
            "{name}: a stale ETag reads as matched"
        );
        Ok(())
    })
    .await?;
    Ok(())
}

/// Versions returned by conditional puts and conditional gets identify the same
/// content, and conditional puts honour them.
#[tokio_test]
async fn test_conditional_write_contract() -> Result<(), Box<dyn std::error::Error>> {
    with_storage(Permission::Modify, |name, storage| async move {
        let settings = with_storage_settings(&storage).await?;
        let ctx = attributed(&settings);
        let empty_root = tempdir()?;
        let (key, missing, missing_storage) =
            conditional_write_contract_keys(name, &storage, empty_root.path()).await?;
        let [first, second, third, fourth, never] =
            conditional_write_contract_contents(name)?;
        let put = |bytes: &Bytes, condition| {
            storage.put_object_conditional(
                &ctx,
                key,
                bytes.clone(),
                None,
                Default::default(),
                condition,
            )
        };
        let get = |version| storage.get_object_conditional(&ctx, key, version);
        // the Hugging Face gateway ignores If-None-Match on GetObject
        let honours_if_none_match = !name.starts_with("HF");

        let VersionedUpdateResult::Updated { new_version: v1 } =
            put(&first, PutCondition::Create).await?
        else {
            panic!("{name}: create on a new key failed");
        };

        let storage::GetModifiedResult::Modified { data, new_version: g1 } =
            get(None).await?
        else {
            panic!("{name}: unconditional get returned no data");
        };
        assert_eq!(async_read_to_bytes(data).await?, first, "{name}");
        if honours_if_none_match {
            for version in [&g1, &v1] {
                let res = get(Some(version)).await?;
                assert!(
                    matches!(res, storage::GetModifiedResult::OnLatestVersion),
                    "{name}: {version:?} is not the latest version: {res:?}"
                );
            }
        }

        let res = put(&second, PutCondition::Create).await?;
        assert!(
            matches!(res, VersionedUpdateResult::NotOnLatestVersion),
            "{name}: create on an existing key: {res:?}"
        );
        let storage::GetModifiedResult::Modified { data, .. } = get(None).await? else {
            panic!("{name}: unconditional get returned no data");
        };
        assert_eq!(async_read_to_bytes(data).await?, first, "{name}");

        // local_filesystem defaults to unsafe_use_conditional_update: Some(false)
        if name == "local_filesystem" {
            return Ok(());
        }

        let res = missing_storage
            .put_object_conditional(
                &ctx,
                missing,
                never,
                None,
                Default::default(),
                PutCondition::IfVersion(&g1),
            )
            .await?;
        assert!(
            matches!(res, VersionedUpdateResult::NotOnLatestVersion),
            "{name}: update on a missing key: {res:?}"
        );
        let res = missing_storage.get_object_conditional(&ctx, missing, None).await;
        assert!(
            matches!(res, Err(ICError { kind: StorageErrorKind::ObjectNotFound, .. })),
            "{name}: update on a missing key created it"
        );

        let VersionedUpdateResult::Updated { new_version: v2 } =
            put(&third, PutCondition::IfVersion(&g1)).await?
        else {
            panic!("{name}: update on the latest version failed");
        };
        let res = put(&fourth, PutCondition::IfVersion(&g1)).await?;
        assert!(
            matches!(res, VersionedUpdateResult::NotOnLatestVersion),
            "{name}: update on a stale version: {res:?}"
        );
        let storage::GetModifiedResult::Modified { data, .. } = get(Some(&g1)).await?
        else {
            panic!("{name}: get on a stale version returned no data");
        };
        assert_eq!(async_read_to_bytes(data).await?, third, "{name}");
        if honours_if_none_match {
            let res = get(Some(&v2)).await?;
            assert!(
                matches!(res, storage::GetModifiedResult::OnLatestVersion),
                "{name}: {v2:?} is not the latest version: {res:?}"
            );
        }

        Ok(())
    })
    .await
}

/// The contents `test_conditional_write_contract` writes, all different.
/// `FilesystemStorage` writes only repo infos that list `filesystem-layout-v1`
/// to `repo`.
fn conditional_write_contract_contents(
    name: &str,
) -> Result<[Bytes; 5], Box<dyn std::error::Error>> {
    #[cfg(all(feature = "fs", unix))]
    if name == "filesystem" {
        use icechunk::format::{
            repo_info::{DEFAULT_NUM_UPDATES_PER_REPO_INFO_FILE, RepoInfo},
            repo_info_file,
            snapshot::SnapshotInfo,
            writer_features::WriterFeature,
        };
        let repo_info = |seq: i64| -> Result<Bytes, Box<dyn std::error::Error>> {
            let time = chrono::DateTime::from_timestamp(1_700_000_000 + seq, 0)
                .ok_or("bad time")?;
            let info = RepoInfo::initial(
                SpecVersionBin::V2,
                SnapshotInfo {
                    id: SnapshotId::random(),
                    parent_id: None,
                    flushed_at: time,
                    message: "initial".to_string(),
                    metadata: Default::default(),
                    pruned_ancestor_tx_logs: vec![],
                    merge_source: None,
                },
                DEFAULT_NUM_UPDATES_PER_REPO_INFO_FILE,
                None::<&()>,
                Some(time),
                &[WriterFeature::FilesystemLayoutV1],
            );
            Ok(repo_info_file::encode(&info, SpecVersionBin::V2, 3)?.into())
        };
        return Ok([
            repo_info(1)?,
            repo_info(2)?,
            repo_info(3)?,
            repo_info(4)?,
            repo_info(5)?,
        ]);
    }
    #[cfg(not(all(feature = "fs", unix)))]
    let _ = name;
    let contents: [&'static [u8]; 5] =
        [b"first", b"second", b"third", b"fourth", b"never"];
    Ok(contents.map(Bytes::from_static))
}

/// The key `test_conditional_write_contract` updates, and its missing key with
/// the storage that lacks it. `FilesystemStorage` updates only `repo`
/// conditionally, and `repo` is missing only from another, empty root.
async fn conditional_write_contract_keys(
    name: &str,
    storage: &Arc<dyn Storage + Send + Sync>,
    empty_root: &std::path::Path,
) -> StorageResult<(&'static str, &'static str, Arc<dyn Storage + Send + Sync>)> {
    #[cfg(all(feature = "fs", unix))]
    if name == "filesystem" {
        return Ok(("repo", "repo", storage::new_filesystem_storage(empty_root).await?));
    }
    #[cfg(not(all(feature = "fs", unix)))]
    let _ = (name, empty_root);
    Ok((
        "conditional-write-contract",
        "conditional-write-contract-missing",
        Arc::clone(storage),
    ))
}

#[tokio::test]
/// Start an HTTP server serving static files from icechunk-python/tests/data/test-repo-v2
/// Create an HTTP storage that hits that server, and call some methods on it
async fn test_http_storage() -> Result<(), Box<dyn std::error::Error>> {
    let repo_path =
        env::current_dir()?.join("../icechunk-python/tests/data/test-repo-v2");
    let route = warp::fs::dir(repo_path.clone());
    let (stop, wait) = oneshot::channel();
    let port = port_check::free_local_ipv4_port_in_range(8000..65000).unwrap();
    let server = warp::serve(route).bind(([127, 0, 0, 1], port)).await.graceful(async {
        let _ = wait.await;
    });

    let join = tokio::task::spawn(server.run());

    let url = format!("http://127.0.0.1:{port}");
    let storage1 = new_http_storage(url.as_str(), None, None)?;
    let storage2 = new_http_storage(url.as_str(), None, None)?;
    for storage in [storage1, storage2] {
        assert!(!storage.can_write().await?);

        let settings = storage.default_settings().await?;
        let ctx = attributed(&settings);
        let mut data = Vec::with_capacity(1_024);

        let mut read = storage.get_object(&ctx, "repo", None).await?;
        read.read_to_end(&mut data).await?;
        let expected = std::fs::metadata(repo_path.join("repo"))?.len();
        assert_eq!(expected, data.len() as u64);

        let mut data = Vec::with_capacity(1_024);
        let conc_settings = storage::Settings {
            concurrency: Some(ConcurrencySettings {
                max_concurrent_requests_for_object: Some(100.try_into()?),
                ideal_concurrent_request_size: Some(10.try_into()?),
            }),
            ..settings.clone()
        };
        let conc_ctx = attributed(&conc_settings);
        let mut read = storage.get_object(&conc_ctx, "repo", Some(&(0..100))).await?;
        read.read_to_end(&mut data).await?;
        assert_eq!(100, data.len() as u64);

        let mut data = Vec::with_capacity(1_024);
        let mut read =
            storage.get_object(&conc_ctx, "snapshots/1CECHNKREP0F1RSTCMT0", None).await?;
        read.read_to_end(&mut data).await?;
        let expected =
            std::fs::metadata(repo_path.join("snapshots/1CECHNKREP0F1RSTCMT0"))?.len();
        assert_eq!(expected, data.len() as u64);

        let lm = storage.get_object_last_modified(&ctx, "repo").await?;
        assert!(lm < Utc::now());
        assert!(storage.server_time(&ctx, "repo").await?.is_some());
    }

    // stop the server
    stop.send(()).unwrap();
    join.await?;

    Ok(())
}

#[tokio::test]
/// Start an HTTP server that requires an Authorization header to serve files.
/// Verify that http storage configured with the matching header can read objects,
/// and that storage without the header is rejected.
async fn test_http_storage_with_auth_header() -> Result<(), Box<dyn std::error::Error>> {
    const EXPECTED_TOKEN: &str = "Bearer test-token";

    let repo_path =
        env::current_dir()?.join("../icechunk-python/tests/data/test-repo-v2");

    // Warp filter: require Authorization header, then serve files
    let route = warp::header::exact("authorization", EXPECTED_TOKEN)
        .and(warp::fs::dir(repo_path.clone()));

    let (stop, wait) = oneshot::channel();
    let port = port_check::free_local_ipv4_port_in_range(8000..65000).unwrap();
    let server = warp::serve(route).bind(([127, 0, 0, 1], port)).await.graceful(async {
        let _ = wait.await;
    });
    let join = tokio::task::spawn(server.run());

    let url = format!("http://127.0.0.1:{port}");

    // With the correct Authorization header – reads should succeed
    let headers =
        HashMap::from([("authorization".to_string(), EXPECTED_TOKEN.to_string())]);
    let storage_with_auth = new_http_storage(url.as_str(), None, Some(headers))?;
    assert!(!storage_with_auth.can_write().await?);
    let settings = storage_with_auth.default_settings().await?;
    let ctx = attributed(&settings);
    let mut data = Vec::with_capacity(1_024);
    storage_with_auth
        .get_object(&ctx, "repo", None)
        .await?
        .read_to_end(&mut data)
        .await?;
    let expected_len = std::fs::metadata(repo_path.join("repo"))?.len();
    assert_eq!(expected_len, data.len() as u64);

    // Without the Authorization header – the server should reject the request
    let storage_no_auth = new_http_storage(url.as_str(), None, None)?;
    let Err(err) = storage_no_auth.get_object(&ctx, "repo", None).await else {
        panic!("expected an error when no Authorization header is provided");
    };
    // The request reached the server and was rejected at the HTTP layer (an
    // object store error), as opposed to a missing file (`ObjectNotFound`) or
    // a configuration/parse error.
    assert!(
        matches!(err.kind, StorageErrorKind::ObjectStore(_)),
        "expected an object store error from the rejected request, got: {err:?}"
    );
    // ...and the rejection is the server refusing the missing-header request,
    // not a transport-level failure.
    let msg = err.to_string();
    assert!(
        msg.contains("non-2xx") && msg.contains("authorization"),
        "expected a non-2xx rejection mentioning the authorization header, got: {err}"
    );

    // stop the server
    stop.send(()).unwrap();
    join.await?;

    Ok(())
}

#[tokio::test]
/// Start a server that after a few redirects returns a redirect to a S3 public repo
/// Build a redirect storage and verify the S3 repo is accessible
async fn test_redirect_storage() -> Result<(), Box<dyn std::error::Error>> {
    let port = port_check::free_local_ipv4_port_in_range(9000..65000).unwrap();
    let route = warp::path::end()
        .map(|| warp::redirect::found(warp::http::Uri::from_static("1")))
        .or(warp::path("1")
            .map(|| warp::redirect::permanent(warp::http::Uri::from_static("/2"))))
        .or(warp::path("2")
            .map(|| warp::redirect::redirect(warp::http::Uri::from_static("/3"))))
        .or(warp::path("3").map(|| {
            warp::redirect::temporary(warp::http::Uri::from_static(
                "s3://icechunk-public-data/v1/era5_weatherbench2?region=us-east-1",
            ))
        }));

    let (stop, wait) = oneshot::channel();
    let server = warp::serve(route).bind(([127, 0, 0, 1], port)).await.graceful(async {
        let _ = wait.await;
    });

    let join = tokio::task::spawn(server.run());
    let url = format!("http://127.0.0.1:{port}");
    let storage = new_redirect_storage(url.as_str())?;
    let mut data = Vec::with_capacity(1_024);
    let settings = storage.default_settings().await?;
    let ctx = attributed(&settings);
    let mut read = storage.get_object(&ctx, "refs/branch.main/ref.json", None).await?;

    // stop the server, because it shouldn't be needed after the first interaction
    stop.send(()).unwrap();
    join.await?;

    read.read_to_end(&mut data).await?;
    let _: RefData = serde_json::from_slice(&data)?;

    let repo = Repository::open(storage).execute().await?;
    let session = repo
        .readonly_session(&icechunk::repository::VersionInfo::BranchTipRef(
            "main".to_string(),
        ))
        .await?;
    assert!(session.list_nodes(&Path::root()).await?.count() >= 8);

    Ok(())
}

#[tokio_test]
#[apply(spec_version_cases)]
async fn test_basic_repo_ops(
    #[case] spec_version: SpecVersionBin,
) -> Result<(), Box<dyn std::error::Error>> {
    with_storage_for(spec_version, Permission::Modify, |name, storage| async move {
        if name == "filesystem" && spec_version == SpecVersionBin::V1 {
            let res = Repository::create(Arc::clone(&storage))
                .spec_version(spec_version)
                .execute()
                .await;
            assert!(
                matches!(
                    res,
                    Err(ICError { kind: RepositoryErrorKind::StorageRefusesIc1, .. })
                ),
                "{:?}",
                res.err()
            );
            assert!(
                res.is_err_and(|e| e
                    .kind
                    .to_string()
                    .contains("local_filesystem_storage"))
            );
            return Ok(());
        }
        let config = with_storage_repo_config(&storage).await?;
        let repo = Repository::create(Arc::clone(&storage))
            .config(config.clone())
            .spec_version(spec_version)
            .execute()
            .await?;

        let branches = repo.list_branches().await?;
        assert!(branches.contains("main"));

        let session = repo
            .readonly_session(&icechunk::repository::VersionInfo::BranchTipRef(
                "main".to_string(),
            ))
            .await?;
        assert_eq!(session.list_nodes(&Path::root()).await?.count(), 0);

        // reopen from storage
        let repo = Repository::open(storage).config(config).execute().await?;

        let branches = repo.list_branches().await?;
        assert!(branches.contains("main"));

        let session = repo
            .readonly_session(&icechunk::repository::VersionInfo::BranchTipRef(
                "main".to_string(),
            ))
            .await?;
        assert_eq!(session.list_nodes(&Path::root()).await?.count(), 0);

        Ok(())
    })
    .await?;
    Ok(())
}

#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn filesystem_storage_refuses_ic1_open() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let options = fs_extra::dir::CopyOptions::new().content_only(true);
    fs_extra::dir::copy(
        env::current_dir()?.join("../icechunk-python/tests/data/test-repo-v1"),
        dir.path(),
        &options,
    )?;

    let res = Repository::open(storage::new_filesystem_storage(dir.path()).await?)
        .execute()
        .await;
    assert!(
        matches!(res, Err(ICError { kind: RepositoryErrorKind::StorageRefusesIc1, .. })),
        "{:?}",
        res.err()
    );
    assert!(res.is_err_and(|e| e.kind.to_string().contains("local_filesystem_storage")));

    let repo = Repository::open(new_local_filesystem_storage(dir.path()).await?)
        .execute()
        .await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V1);
    Ok(())
}

#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn filesystem_storage_refuses_ic1_create() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempdir()?;
    let root = dir.path().join("repo");
    let res = Repository::create(storage::new_filesystem_storage(&root).await?)
        .spec_version(SpecVersionBin::V1)
        .execute()
        .await;
    assert!(
        matches!(res, Err(ICError { kind: RepositoryErrorKind::StorageRefusesIc1, .. })),
        "{:?}",
        res.err()
    );
    assert!(res.is_err_and(|e| e.kind.to_string().contains("local_filesystem_storage")));
    assert!(!root.try_exists()?);
    Ok(())
}

#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn filesystem_storage_creates_and_reopens_v2()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let created = Repository::create(storage::new_filesystem_storage(dir.path()).await?)
        .spec_version(SpecVersionBin::V2)
        .execute()
        .await?;
    assert_eq!(created.spec_version(), SpecVersionBin::V2);

    let opened = Repository::open(storage::new_filesystem_storage(dir.path()).await?)
        .execute()
        .await?;
    assert_eq!(opened.spec_version(), SpecVersionBin::V2);
    assert!(opened.list_branches().await?.contains("main"));
    Ok(())
}

/// A repository created by `new_local_filesystem_storage` must be converted
/// first; then its unsafe settings are ignored: writes stay conditional, and
/// the repository takes changes.
#[cfg(all(feature = "fs", unix))]
#[tokio_test]
async fn filesystem_storage_ignores_unsafe_settings_of_local_filesystem_repos()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let config =
        RepositoryConfig { inline_chunk_threshold_bytes: Some(42), ..Default::default() };
    Repository::create(new_local_filesystem_storage(dir.path()).await?)
        .spec_version(SpecVersionBin::V2)
        .config(config)
        .execute()
        .await?;

    let res = Repository::open(storage::new_filesystem_storage(dir.path()).await?)
        .execute()
        .await;
    assert!(
        res.as_ref()
            .is_err_and(|err| err.to_string().contains("convert_to_filesystem_layout()")),
        "{:?}",
        res.err()
    );
    storage::FilesystemStorage::new(dir.path())?.convert_to_filesystem_layout().await?;

    let repo = Repository::open(storage::new_filesystem_storage(dir.path()).await?)
        .execute()
        .await?;
    let settings = repo.storage_settings();
    assert_eq!(settings.unsafe_use_conditional_update, Some(false));

    let ctx = attributed(settings);
    let put = |bytes: &'static [u8]| {
        repo.storage().put_object_conditional(
            &ctx,
            "unsafe-settings-check",
            Bytes::from_static(bytes),
            None,
            Vec::new(),
            PutCondition::Create,
        )
    };
    let res = put(b"first").await?;
    assert!(matches!(res, VersionedUpdateResult::Updated { .. }), "{res:?}");
    let res = put(b"second").await?;
    assert!(matches!(res, VersionedUpdateResult::NotOnLatestVersion), "{res:?}");

    let mut session = repo.writable_session("main").await?;
    session.add_group(Path::from_trusted("/converted"), Bytes::new()).await?;
    session.commit("after the conversion").execute().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Custom request headers tests.
//
// We tag every write with a custom user-metadata header (`x-amz-meta-...`) via
// the storage's `write_headers`, then read the object back with a *raw* S3
// client and assert the metadata is present.

const WRITE_HEADER_NAME: &str = "x-amz-meta-icechunk-write-header-test";
/// S3 strips the `x-amz-meta-` prefix and lowercases the remainder.
const WRITE_HEADER_META_KEY: &str = "icechunk-write-header-test";
const WRITE_HEADER_VALUE: &str = "present";

fn write_header() -> Vec<(String, String)> {
    vec![(WRITE_HEADER_NAME.to_string(), WRITE_HEADER_VALUE.to_string())]
}

/// Write one object and return its repo-relative key.
async fn put_probe_object(
    storage: &Arc<dyn Storage + Send + Sync>,
) -> Result<String, Box<dyn std::error::Error>> {
    let settings = storage.default_settings().await?;
    let ctx = attributed(&settings);
    let key = format!("{CHUNKS_FILE_PATH}/{}", ChunkId::random());
    storage
        .put_object(
            &ctx,
            &key,
            Bytes::from_static(b"hello write headers"),
            None,
            vec![],
            WriteHint::Atomic,
        )
        .await?;
    Ok(key)
}

/// HEAD `{prefix}/{rel_key}` with a raw S3 client and assert our write header
/// survived as object metadata.
async fn assert_write_header_round_trips(
    label: &str,
    options: &S3Options,
    credentials: S3Credentials,
    bucket: &str,
    prefix: &str,
    rel_key: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let client =
        mk_client(options, credentials, vec![], vec![], &storage::Settings::default())
            .await;
    let full_key = format!("{prefix}/{rel_key}");
    let head = client.head_object().bucket(bucket).key(&full_key).send().await?;
    let got =
        head.metadata().and_then(|m| m.get(WRITE_HEADER_META_KEY)).map(String::as_str);
    assert_eq!(
        got,
        Some(WRITE_HEADER_VALUE),
        "{label}: write header did not round-trip (key={full_key})"
    );
    Ok(())
}

#[tokio_test]
async fn test_write_headers_reach_s3_compatible_storage()
-> Result<(), Box<dyn std::error::Error>> {
    // (label, endpoint, access_key, secret_key); these are the root credentials
    // of each local emulator and have full access to `testbucket`.
    let emulators = [("rustfs", "http://localhost:4200", "test1234", "test1234")];

    for (name, endpoint, access_key_id, secret_access_key) in emulators {
        let options = S3Options::default()
            .with_region("us-east-1")
            .with_endpoint_url(endpoint)
            .with_allow_http(true)
            .with_force_path_style(true);
        let credentials = S3Credentials::Static(S3StaticCredentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
            expires_after: None,
        });

        // native S3
        let prefix = common::get_random_prefix("write_headers_native");
        let native = new_s3_storage(
            options.clone(),
            "testbucket".to_string(),
            Some(prefix.clone()),
            Some(credentials.clone()),
            Vec::new(),
            write_header(),
            None,
        )?;
        let key = put_probe_object(&native).await?;
        assert_write_header_round_trips(
            &format!("{name}/native"),
            &options,
            credentials.clone(),
            "testbucket",
            &prefix,
            &key,
        )
        .await?;

        // object_store S3
        let prefix = common::get_random_prefix("write_headers_object_store");
        let object_store: Arc<dyn Storage + Send + Sync> = Arc::new(
            ObjectStorage::new_s3(
                "testbucket".to_string(),
                Some(prefix.clone()),
                Some(credentials.clone()),
                Some(options.clone()),
                Vec::new(),
                write_header(),
            )
            .await?,
        );
        let key = put_probe_object(&object_store).await?;
        assert_write_header_round_trips(
            &format!("{name}/object_store"),
            &options,
            credentials.clone(),
            "testbucket",
            &prefix,
            &key,
        )
        .await?;
    }
    Ok(())
}

/// Native-S3 header round-trip against a real store, reused by the per-cloud
/// `#[ignore]` tests below.
async fn real_store_write_header_check(
    store: &common::RealStore,
) -> Result<(), Box<dyn std::error::Error>> {
    let prefix = common::get_random_prefix("write_headers_real");
    let storage = store.write_header_storage(prefix.clone(), write_header())?;
    let key = put_probe_object(&storage).await?;
    assert_write_header_round_trips(
        "real",
        store.options(),
        store.credentials().clone(),
        store.bucket(),
        &prefix,
        &key,
    )
    .await
}

#[tokio_test]
#[ignore = "needs credentials from env"]
async fn test_write_headers_reach_aws() -> Result<(), Box<dyn std::error::Error>> {
    let store = common::aws_real_store().expect("AWS_* env vars must be set");
    // native S3
    real_store_write_header_check(&store).await?;

    // object_store S3 (AWS is the only real S3-compatible store with an
    // object_store constructor exposed)
    let prefix = common::get_random_prefix("write_headers_real_object_store");
    let object_store: Arc<dyn Storage + Send + Sync> = Arc::new(
        ObjectStorage::new_s3(
            store.bucket().to_string(),
            Some(prefix.clone()),
            Some(store.credentials().clone()),
            Some(store.options().clone()),
            Vec::new(),
            write_header(),
        )
        .await?,
    );
    let key = put_probe_object(&object_store).await?;
    assert_write_header_round_trips(
        "aws/object_store",
        store.options(),
        store.credentials().clone(),
        store.bucket(),
        &prefix,
        &key,
    )
    .await
}

#[tokio_test]
#[ignore = "needs credentials from env"]
async fn test_write_headers_reach_r2() -> Result<(), Box<dyn std::error::Error>> {
    let store = common::r2_real_store().expect("R2_* env vars must be set");
    real_store_write_header_check(&store).await
}

#[tokio_test]
#[ignore = "needs credentials from env"]
async fn test_write_headers_reach_tigris() -> Result<(), Box<dyn std::error::Error>> {
    // Also verifies a user x-amz-meta-* header coexists with the injected
    // X-Tigris-* consistency headers.
    let store = common::tigris_real_store().expect("TIGRIS_* env vars must be set");
    real_store_write_header_check(&store).await
}

/// A malformed native-S3 header must fail the operation cleanly
#[tokio_test]
async fn test_invalid_native_s3_header_errors_not_panics()
-> Result<(), Box<dyn std::error::Error>> {
    let options = S3Options::default()
        .with_region("us-east-1")
        .with_endpoint_url("http://localhost:4200")
        .with_allow_http(true)
        .with_force_path_style(true);
    let credentials = S3Credentials::Static(S3StaticCredentials {
        access_key_id: "test1234".into(),
        secret_access_key: "test1234".into(),
        session_token: None,
        expires_after: None,
    });
    let storage = new_s3_storage(
        options,
        "testbucket".to_string(),
        Some(common::get_random_prefix("invalid_header")),
        Some(credentials),
        Vec::new(),
        vec![("bad header name".to_string(), "v".to_string())],
        None,
    )?;
    let settings = storage.default_settings().await?;
    let ctx = attributed(&settings);
    let result = storage
        .put_object(
            &ctx,
            "chunks/x",
            Bytes::from_static(b"data"),
            None,
            vec![],
            WriteHint::Atomic,
        )
        .await;
    assert!(result.is_err(), "invalid header should fail the write, not panic");
    Ok(())
}
