//! The feature flags the upgrade disables, and where their earlier values are kept.

use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};
use serde::{Deserialize, Serialize};

use super::Upgrade;
use crate::{
    StorageError,
    feature_flags::{
        EXPIRATION_FLAG, GARBAGE_COLLECTION_FLAG, UPDATE_REPOSITORY_METADATA_FLAG,
    },
    format::{
        repo_info::{RepoAvailability, RepoInfo},
        snapshot::Snapshot,
        v3::ids::snapshot_path,
    },
    migrations::{MigrationErrorKind, MigrationResult},
    storage::StorageErrorKind,
};

/// The repository metadata key that holds [`SavedFlags`] from the first run of an
/// upgrade until the switch.
pub(crate) const UPGRADE_METADATA_KEY: &str = "icechunk_upgrade";

const GARBAGE_COLLECTION: &str = "garbage_collection";
const EXPIRATION: &str = "expiration";

pub(crate) const LOST_SETTINGS_WARNING: &str = "the settings the garbage_collection and expiration feature flags had before the upgrade were lost: the icechunk_upgrade key was removed from the repository metadata. Both will be enabled after the switch. To keep one disabled, call set_feature_flag(\"garbage_collection\", False) or set_feature_flag(\"expiration\", False) after the upgrade";

/// What the two flags were before the upgrade disabled them. Both fields are
/// required and no other is allowed: any other value under the key is not the
/// upgrade's record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SavedFlags {
    #[serde(deserialize_with = "Option::deserialize")]
    pub(crate) garbage_collection: Option<bool>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub(crate) expiration: Option<bool>,
}

/// The settings to restore, read from the metadata of `info`. `None` if no upgrade
/// recorded them.
pub(crate) fn saved_flags(info: &RepoInfo) -> MigrationResult<Option<SavedFlags>> {
    let metadata = info.metadata().inject()?;
    metadata
        .get(UPGRADE_METADATA_KEY)
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|err| MigrationErrorKind::InvalidUpgradeMetadata {
                    reason: err.to_string(),
                    repo_replaced: false,
                })
                .capture()
        })
        .transpose()
}

/// Disables the `garbage_collection` and `expiration` flags, after recording their
/// settings under [`UPGRADE_METADATA_KEY`]. A later run leaves the recorded settings
/// alone and disables the flags again if somebody enabled them. Does nothing while
/// the repository is not online: every change is refused then, these two included.
/// Returns whether both flags are disabled with the settings recorded.
pub(crate) async fn disable_gc_and_expiration(up: &Upgrade) -> MigrationResult<bool> {
    let (info, _) = up.v2.fetch_repo_info().await.inject()?;
    let garbage_collection =
        info.feature_flag_enabled(GARBAGE_COLLECTION_FLAG).inject()?;
    let expiration = info.feature_flag_enabled(EXPIRATION_FLAG).inject()?;
    if info.status().inject()?.availability != RepoAvailability::Online {
        return Ok(saved_flags(&info)?.is_some()
            && garbage_collection == Some(false)
            && expiration == Some(false));
    }

    if saved_flags(&info)?.is_none() {
        let updates_disabled =
            info.feature_flag_enabled(UPDATE_REPOSITORY_METADATA_FLAG).inject()?
                == Some(false);
        if updates_disabled {
            return Err(MigrationErrorKind::MetadataUpdatesDisabled).capture();
        }
        let mut saved = SavedFlags { garbage_collection, expiration };
        let disabled_now = garbage_collection == Some(false) || expiration == Some(false);
        if disabled_now && converted_snapshots_exist(up).await? {
            // an earlier run disabled them, then lost the key
            let unknown = |setting: Option<bool>| setting.filter(|enabled| *enabled);
            saved = SavedFlags {
                garbage_collection: unknown(garbage_collection),
                expiration: unknown(expiration),
            };
            up.progress.warn(LOST_SETTINGS_WARNING.to_string());
        }
        let saved = serde_json::to_value(saved)
            .map_err(|err| MigrationErrorKind::InvalidUpgradeMetadata {
                reason: err.to_string(),
                repo_replaced: false,
            })
            .capture()?;
        // before the flags change: a repo info without the key has the user's settings
        up.repo
            .update_metadata(&[(UPGRADE_METADATA_KEY.to_string(), saved)].into())
            .await
            .inject()?;
    }
    for (name, setting) in
        [(GARBAGE_COLLECTION, garbage_collection), (EXPIRATION, expiration)]
    {
        if setting != Some(false) {
            up.repo.set_feature_flag(name, Some(false)).await.inject()?;
        }
    }
    Ok(true)
}

/// Whether an earlier run converted snapshots: the conversion writes the converted
/// initial snapshot first.
async fn converted_snapshots_exist(up: &Upgrade) -> MigrationResult<bool> {
    let ctx = up.v3.storage_context();
    let path = snapshot_path(&Snapshot::INITIAL_SNAPSHOT_ID);
    // a ranged read, not a HEAD: backends report a missing object as
    // `ObjectNotFound` only on reads
    match up.v3.storage().get_object_range(&ctx, &path, Some(&(0..1))).await {
        Ok(_) => Ok(true),
        Err(StorageError { kind: StorageErrorKind::ObjectNotFound, .. }) => Ok(false),
        Err(err) => Err(err).inject(),
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;
    use serde_json::json;

    use bytes::Bytes;

    use super::{
        LOST_SETTINGS_WARNING, SavedFlags, UPGRADE_METADATA_KEY,
        disable_gc_and_expiration, saved_flags,
    };
    use crate::{
        Repository,
        feature_flags::{EXPIRATION_FLAG, GARBAGE_COLLECTION_FLAG},
        format::{
            format_constants::SpecVersionBin,
            repo_info::{RepoAvailability, RepoStatus, UpdateType},
            snapshot::Snapshot,
            v3::ids::snapshot_path,
        },
        migrations::{
            MigrationErrorKind,
            v2_to_v3::{Upgrade, UpgradeOptions},
        },
        new_in_memory_storage,
        storage::WriteHint,
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    async fn upgrade() -> TestResult<Upgrade> {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(storage)
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        Ok(Upgrade::new(repo, UpgradeOptions::new(false)))
    }

    async fn setting(repo: &Repository, name: &str) -> TestResult<Option<bool>> {
        let flag = repo.feature_flags().await?.find(|flag| flag.name() == name);
        Ok(flag.ok_or("no such flag")?.setting())
    }

    async fn saved(up: &Upgrade) -> TestResult<Option<SavedFlags>> {
        let (info, _) = up.v2.fetch_repo_info().await?;
        Ok(saved_flags(&info)?)
    }

    #[tokio_test]
    async fn flags_are_disabled_and_their_settings_saved() -> TestResult {
        let up = upgrade().await?;
        up.repo.set_feature_flag("expiration", Some(true)).await?;
        up.repo.update_metadata(&[("owner".to_string(), json!("team"))].into()).await?;

        disable_gc_and_expiration(&up).await?;

        assert_eq!(setting(&up.repo, "garbage_collection").await?, Some(false));
        assert_eq!(setting(&up.repo, "expiration").await?, Some(false));
        assert_eq!(
            saved(&up).await?,
            Some(SavedFlags { garbage_collection: None, expiration: Some(true) })
        );
        let metadata = up.repo.get_metadata().await?;
        assert_eq!(metadata["owner"], json!("team"));
        assert_eq!(
            metadata[UPGRADE_METADATA_KEY],
            json!({"garbage_collection": null, "expiration": true})
        );

        // the settings are recorded before the flags change
        let (ops, _) = up.repo.ops_log().await?;
        let kinds: Vec<UpdateType> =
            ops.map_ok(|(_, kind, _)| kind).try_collect().await?;
        assert!(
            matches!(
                &kinds[..3],
                [
                    UpdateType::FeatureFlagChanged {
                        id: EXPIRATION_FLAG,
                        new_value: Some(false)
                    },
                    UpdateType::FeatureFlagChanged {
                        id: GARBAGE_COLLECTION_FLAG,
                        new_value: Some(false)
                    },
                    UpdateType::MetadataChangedUpdate,
                ]
            ),
            "{kinds:?}"
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_second_run_keeps_the_saved_settings() -> TestResult {
        let up = upgrade().await?;
        disable_gc_and_expiration(&up).await?;
        let first = saved(&up).await?;
        assert_eq!(
            first,
            Some(SavedFlags { garbage_collection: None, expiration: None })
        );

        // somebody enabled a flag again
        up.repo.set_feature_flag("garbage_collection", None).await?;
        disable_gc_and_expiration(&up).await?;

        assert_eq!(saved(&up).await?, first);
        assert_eq!(setting(&up.repo, "garbage_collection").await?, Some(false));
        assert_eq!(setting(&up.repo, "expiration").await?, Some(false));
        Ok(())
    }

    #[tokio_test]
    async fn disabled_metadata_updates_are_reported() -> TestResult {
        let up = upgrade().await?;
        up.repo.set_feature_flag("update_repository_metadata", Some(false)).await?;

        let err = disable_gc_and_expiration(&up).await.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::MetadataUpdatesDisabled));
        let text = err.kind.to_string();
        assert!(text.contains("Nothing was changed"), "{text}");
        assert!(text.contains("update_repository_metadata"), "{text}");
        assert_eq!(setting(&up.repo, "garbage_collection").await?, None);
        assert_eq!(saved(&up).await?, None);

        // once the key is recorded, the flag may be disabled again
        up.repo.set_feature_flag("update_repository_metadata", None).await?;
        disable_gc_and_expiration(&up).await?;
        up.repo.set_feature_flag("update_repository_metadata", Some(false)).await?;
        disable_gc_and_expiration(&up).await?;
        Ok(())
    }

    #[tokio_test]
    async fn a_foreign_value_under_the_key_is_an_error() -> TestResult {
        for value in [
            json!("mine"),
            json!({}),
            json!({"garbage_collection": true}),
            json!({"garbage_collection": null, "expiration": true, "owner": "team"}),
        ] {
            let up = upgrade().await?;
            up.repo
                .update_metadata(
                    &[(UPGRADE_METADATA_KEY.to_string(), value.clone())].into(),
                )
                .await?;

            let err = disable_gc_and_expiration(&up).await.err().ok_or("no error")?;
            assert!(
                matches!(err.kind, MigrationErrorKind::InvalidUpgradeMetadata { .. }),
                "{value}: {err}"
            );
            let text = err.kind.to_string();
            assert!(text.contains("still a working Icechunk 2 repository"), "{text}");
            assert_eq!(setting(&up.repo, "garbage_collection").await?, None, "{value}");
        }
        Ok(())
    }

    #[tokio_test]
    async fn lost_settings_after_a_conversion_become_the_defaults() -> TestResult {
        let up = upgrade().await?;
        disable_gc_and_expiration(&up).await?;
        // only its existence is read; the upgrade's tests use a real conversion
        let ctx = up.v3.storage_context();
        up.v3
            .storage()
            .put_object(
                &ctx,
                &snapshot_path(&Snapshot::INITIAL_SNAPSHOT_ID),
                Bytes::from_static(b"converted"),
                None,
                vec![],
                WriteHint::Atomic,
            )
            .await?;
        up.repo.set_metadata(&Default::default()).await?;

        disable_gc_and_expiration(&up).await?;

        assert_eq!(
            saved(&up).await?,
            Some(SavedFlags { garbage_collection: None, expiration: None })
        );
        assert_eq!(setting(&up.repo, "garbage_collection").await?, Some(false));
        let now = up.progress.now();
        assert_eq!(now.warnings, 1);
        assert_eq!(now.latest_warning.as_deref(), Some(LOST_SETTINGS_WARNING));
        Ok(())
    }

    #[tokio_test]
    async fn without_converted_snapshots_the_settings_are_taken_as_they_are() -> TestResult
    {
        let up = upgrade().await?;
        up.repo.set_feature_flag("expiration", Some(false)).await?;

        disable_gc_and_expiration(&up).await?;

        assert_eq!(
            saved(&up).await?,
            Some(SavedFlags { garbage_collection: None, expiration: Some(false) })
        );
        assert_eq!(up.progress.now().warnings, 0);
        Ok(())
    }

    #[tokio_test]
    async fn a_repository_that_is_not_online_keeps_its_flags() -> TestResult {
        let up = upgrade().await?;
        up.repo
            .set_status(&RepoStatus {
                availability: RepoAvailability::ReadOnly,
                set_at: Utc::now(),
                limited_availability_reason: Some("maintenance".to_string()),
            })
            .await?;

        assert!(!disable_gc_and_expiration(&up).await?);

        assert_eq!(setting(&up.repo, "garbage_collection").await?, None);
        assert_eq!(setting(&up.repo, "expiration").await?, None);
        assert_eq!(saved(&up).await?, None);
        Ok(())
    }

    #[tokio_test]
    async fn flags_an_earlier_run_disabled_stay_disabled_while_not_online() -> TestResult
    {
        let up = upgrade().await?;
        assert!(disable_gc_and_expiration(&up).await?);
        up.repo
            .set_status(&RepoStatus {
                availability: RepoAvailability::ReadOnly,
                set_at: Utc::now(),
                limited_availability_reason: Some("maintenance".to_string()),
            })
            .await?;

        assert!(disable_gc_and_expiration(&up).await?);
        assert_eq!(setting(&up.repo, "garbage_collection").await?, Some(false));
        Ok(())
    }
}
