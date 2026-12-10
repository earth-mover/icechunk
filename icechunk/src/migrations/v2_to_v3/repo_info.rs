//! The Icechunk 3 repo info of an Icechunk 2 history.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use chrono::{DateTime, SubsecRound as _, Utc};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};
use rand::RngExt as _;

use super::{
    Generations, Upgrade,
    flags::{UPGRADE_METADATA_KEY, saved_flags},
    history::History,
};
use crate::{
    feature_flags::{EXPIRATION_FLAG, GARBAGE_COLLECTION_FLAG},
    format::{
        IcechunkFormatErrorKind, OVERWRITTEN_FILES_PATH, SnapshotId,
        format_constants::SpecVersionBin,
        repo_info::{RepoInfo, UpdateType},
        snapshot::SnapshotInfo,
        timestamp_after,
        v3::{
            page::{LeafEntries, TreeRootData},
            repo_info::{Op, RepoInfoData, SnapshotEntry, op_key, snapshot_key},
        },
    },
    ic3::{
        V3ResultExt as _, invalid,
        pack::{TreePolicy, build_tree},
        snapshot::TreeSel,
    },
    migrations::{MigrationErrorKind, MigrationResult},
    repository::{RepositoryError, RepositoryErrorKind},
};

/// Everything of the Icechunk 3 repo info that doesn't depend on `N0`.
#[derive(Debug, Clone)]
pub(crate) struct Converted {
    /// The repo info without its ops, its ops tree and its nonce.
    pub(crate) data: RepoInfoData,
    /// The Icechunk 2 ops log, oldest first.
    pub(crate) ops: Vec<Op>,
}

/// The Icechunk 3 form of the repo info of `history`. Writes the pages of the
/// snapshot tree. `generations` must hold every snapshot of `history`.
pub(crate) async fn convert_repo_info(
    up: &Upgrade,
    history: &History,
    generations: &Generations,
) -> MigrationResult<Converted> {
    let info = history.info.as_ref();
    // everything that can fail without a write comes first
    let ops = v2_ops(up, &history.info).await?;
    let saved = saved_flags(info)?;
    let mut metadata = info.metadata().inject()?;
    metadata.remove(UPGRADE_METADATA_KEY);
    let enabled_feature_flags =
        info.enabled_feature_flags().inject()?.map(Iterator::collect).unwrap_or_default();
    let disabled_feature_flags = info
        .disabled_feature_flags()
        .inject()?
        .map(Iterator::collect)
        .unwrap_or_default();
    let branches =
        info.branches().inject()?.map(|(name, id)| (name.to_string(), id)).collect();
    let tags = info.tags().inject()?.map(|(name, id)| (name.to_string(), id)).collect();
    let deleted_tags = info.deleted_tags().inject()?.map(str::to_string).collect();

    let mut data = RepoInfoData {
        nonce: [0; 12],
        status: info.raw_status().inject()?,
        writer_features: info.raw_writer_features().inject()?,
        config: info.config_bytes_raw().inject()?,
        metadata,
        enabled_feature_flags,
        disabled_feature_flags,
        branches,
        tags,
        deleted_tags,
        snapshots: BTreeMap::new(),
        snapshot_tree: snapshot_tree(up, history, generations).await?,
        ops: BTreeMap::new(),
        ops_tree: TreeSel::CatalogOps.empty_root(),
    };
    if let Some(saved) = saved {
        data.set_feature_flag(GARBAGE_COLLECTION_FLAG, saved.garbage_collection);
        data.set_feature_flag(EXPIRATION_FLAG, saved.expiration);
    }
    Ok(Converted { data, ops })
}

fn entry(
    snapshot: &SnapshotInfo,
    generations: &Generations,
) -> MigrationResult<SnapshotEntry> {
    let Some(&generation) = generations.get(&snapshot.id) else {
        return Err(invalid(format!(
            "snapshot {} has no converted form: the upgrade didn't convert it",
            snapshot.id
        )))
        .inject();
    };
    Ok(SnapshotEntry {
        parent_id: snapshot.parent_id.clone(),
        merge_source: None,
        merged_ancestors: Vec::new(),
        // where Icechunk 2 expiration re-attaches a branch
        history_may_be_missing: snapshot
            .parent_id
            .as_ref()
            .is_some_and(SnapshotId::is_initial),
        flushed_at: snapshot.flushed_at,
        generation,
        message: snapshot.message.clone(),
        metadata: snapshot.metadata.clone(),
    })
}

/// Every entry of `history`, packed in one pass.
async fn snapshot_tree(
    up: &Upgrade,
    history: &History,
    generations: &Generations,
) -> MigrationResult<TreeRootData> {
    let mut records = history
        .ordered()
        .iter()
        .map(|snapshot| {
            let value = entry(snapshot, generations)?.encode().or_repo().inject()?;
            Ok((snapshot_key(&snapshot.id), value))
        })
        .collect::<MigrationResult<Vec<_>>>()?;
    records.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let tree = TreeSel::CatalogSnapshots;
    let policy = TreePolicy::for_tree(up.v3.ic3_config(), tree);
    build_tree(&up.v3, tree, LeafEntries::Record(records), &policy).await.inject()
}

/// The complete ops log behind `info`, oldest first: its own updates, then those of
/// each backup its chain names. Icechunk 2 only adds ops after the newest, so the
/// walk stops at the newest op of the log this call read before.
async fn v2_ops(up: &Upgrade, info: &Arc<RepoInfo>) -> MigrationResult<Vec<Op>> {
    let mut known = up.known_ops();
    'walk: loop {
        let mut newer = Vec::new();
        let mut file = Arc::clone(info);
        let mut visited = HashSet::new();
        loop {
            for update in file.latest_updates().inject()? {
                let (update_type, updated_at, _) = update.inject()?;
                let op = Op { updated_at, update_type };
                if let Some(known_ops) = &known
                    && let Some(last) = known_ops.last()
                    && op.updated_at <= last.updated_at
                {
                    if op != *last {
                        // not the log read before: read all of it
                        known = None;
                        continue 'walk;
                    }
                    newer.reverse();
                    let ops: Vec<Op> = known_ops.iter().cloned().chain(newer).collect();
                    up.record_known_ops(Arc::new(ops.clone()));
                    return Ok(ops);
                }
                newer.push(op);
            }
            let Some(previous) = file.repo_before_updates().inject()?.map(str::to_string)
            else {
                break;
            };
            if !visited.insert(previous.clone()) {
                return Err(IcechunkFormatErrorKind::MalformedRepoInfo(format!(
                    "the ops log backups form a cycle at {OVERWRITTEN_FILES_PATH}/{previous}"
                )))
                .capture();
            }
            file = match up.v2.fetch_repo_info_backup(&previous).await {
                Ok((older, _)) => older,
                Err(RepositoryError {
                    kind: RepositoryErrorKind::RepositoryDoesntExist,
                    ..
                }) => {
                    return Err(MigrationErrorKind::MissingOpsLog {
                        object: format!("{OVERWRITTEN_FILES_PATH}/{previous}"),
                        repo_replaced: false,
                    })
                    .capture();
                }
                Err(err) => return Err(err).inject(),
            };
        }
        newer.reverse();
        up.record_known_ops(Arc::new(newer.clone()));
        return Ok(newer);
    }
}

/// The first Icechunk 3 repo info, at version `n0`: the Icechunk 2 ops numbered
/// `n0 − k … n0 − 1` in the ops tree, the migration at `n0` in the repo info, and a
/// fresh nonce. Writes the pages of the ops tree.
pub(crate) async fn first_repo_info(
    up: &Upgrade,
    converted: &Converted,
    n0: u64,
    now: DateTime<Utc>,
) -> MigrationResult<RepoInfoData> {
    let count = converted.ops.len() as u64;
    let Some(first) = n0.checked_sub(count) else {
        return Err(invalid(format!(
            "version {n0} leaves no room for the {count} ops of the Icechunk 2 ops log"
        )))
        .inject();
    };
    let records = converted
        .ops
        .iter()
        .zip(first..)
        .map(|(op, version)| Ok((op_key(version), op.encode().or_repo().inject()?)))
        .collect::<MigrationResult<Vec<_>>>()?;
    let tree = TreeSel::CatalogOps;
    let policy = TreePolicy::for_tree(up.v3.ic3_config(), tree);
    let ops_tree =
        build_tree(&up.v3, tree, LeafEntries::Record(records), &policy).await.inject()?;

    // Icechunk 2 doesn't order its ops by time; a new Icechunk 3 op must be later
    // than the newest one, so this one is later than all of them
    let now = now.trunc_subsecs(6);
    let updated_at = converted
        .ops
        .iter()
        .map(|op| op.updated_at)
        .max()
        .map_or(now, |latest| timestamp_after(now, latest));
    let op = Op {
        updated_at,
        update_type: UpdateType::RepoMigratedUpdate {
            from_version: SpecVersionBin::V2,
            to_version: SpecVersionBin::V3,
        },
    };
    Ok(RepoInfoData {
        nonce: rand::rng().random(),
        ops: [(n0, op)].into(),
        ops_tree,
        ..converted.data.clone()
    })
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::BTreeMap;

    use chrono::{DateTime, Utc};
    use futures::TryStreamExt as _;

    use crate::{
        Repository, RepositoryConfig,
        config::Ic3Config,
        format::{SnapshotId, repo_info::UpdateType},
        migrations::v2_to_v3::{Generations, history::History},
    };

    pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// The generations a conversion gives the snapshots of `history`.
    pub(crate) fn generations_of(history: &History) -> Generations {
        history
            .ordered()
            .iter()
            .filter_map(|snapshot| {
                history.generation(&snapshot.id).map(|g| (snapshot.id.clone(), g))
            })
            .collect()
    }

    /// The ops log of `repo`, newest first, without the backup paths.
    pub(crate) async fn ops_of(
        repo: &Repository,
    ) -> TestResult<Vec<(DateTime<Utc>, UpdateType)>> {
        let (ops, _) = repo.ops_log().await?;
        Ok(ops.map_ok(|(at, kind, _)| (at, kind)).try_collect().await?)
    }

    /// The branches and the tags of `repo`, with their snapshots.
    pub(crate) async fn refs_of(
        repo: &Repository,
    ) -> TestResult<(BTreeMap<String, SnapshotId>, BTreeMap<String, SnapshotId>)> {
        let mut branches = BTreeMap::new();
        for name in repo.list_branches().await? {
            let id = repo.lookup_branch(&name).await?;
            branches.insert(name, id);
        }
        let mut tags = BTreeMap::new();
        for name in repo.list_tags().await? {
            let id = repo.lookup_tag(&name).await?;
            tags.insert(name, id);
        }
        Ok((branches, tags))
    }

    /// A configuration whose repo info trees don't fit the repo info, so a handful of
    /// entries already make pages.
    pub(crate) fn tiny_catalog() -> RepositoryConfig {
        RepositoryConfig {
            ic3: Some(Ic3Config {
                catalog_root_budget_bytes: Some(64),
                catalog_snapshot_leaf_target_bytes: Some(128),
                catalog_ops_leaf_target_bytes: Some(128),
                catalog_internal_target_bytes: Some(128),
                ..Ic3Config::default()
            }),
            ..RepositoryConfig::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
    };

    use bytes::Bytes;
    use chrono::{SubsecRound as _, Utc};
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;
    use serde_json::json;
    use tokio::io::AsyncReadExt as _;

    use super::first_repo_info;
    use super::{
        convert_repo_info,
        test_support::{TestResult, generations_of, ops_of, refs_of, tiny_catalog},
    };
    use crate::{
        Repository, RepositoryConfig, Storage,
        feature_flags::{CREATE_TAG_FLAG, EXPIRATION_FLAG, GARBAGE_COLLECTION_FLAG},
        format::{
            IcechunkFormatErrorKind, OVERWRITTEN_FILES_PATH, REPO_INFO_FILE_PATH,
            SnapshotId,
            format_constants::SpecVersionBin,
            repo_info::UpdateType,
            v3::repo_info::{Op, SnapshotEntry},
        },
        ic3::{
            catalog::{
                RepoInfoV3,
                edit::{OpEffect, op_effect},
                ops::{ops_log, ops_since},
                snapshots::all_entries,
            },
            test_utils::{Req, recorded_storage},
        },
        migrations::{
            MigrationErrorKind,
            v2_to_v3::{
                Upgrade, UpgradeOptions, flags::disable_gc_and_expiration,
                history::History,
            },
        },
        new_in_memory_storage,
        storage::WriteHint,
        test_utils::repo_with_converging_refs,
    };

    /// `repo_with_converging_refs` with a deleted tag, repository metadata, a disabled
    /// flag and the upgrade's own flag changes, opened with `config`.
    async fn fixture(
        storage: &Arc<dyn Storage + Send + Sync>,
        config: RepositoryConfig,
    ) -> TestResult<Upgrade> {
        let created = repo_with_converging_refs(storage).await?;
        let tip = created.lookup_branch("main").await?;
        created.create_tag("gone", &tip).await?;
        created.delete_tag("gone").await?;
        created.update_metadata(&[("owner".to_string(), json!("team"))].into()).await?;
        created.set_feature_flag("create_tag", Some(false)).await?;
        let repo = Repository::open(Arc::clone(storage)).config(config).execute().await?;
        let up = Upgrade::new(repo, UpgradeOptions::new(false));
        disable_gc_and_expiration(&up).await?;
        Ok(up)
    }

    /// Eight ops in repo info files of three.
    async fn paged_ops(storage: &Arc<dyn Storage + Send + Sync>) -> TestResult<Upgrade> {
        let config = RepositoryConfig {
            num_updates_per_repo_info_file: Some(3),
            ..RepositoryConfig::default()
        };
        let repo = Repository::create(Arc::clone(storage))
            .spec_version(SpecVersionBin::V2)
            .config(config)
            .execute()
            .await?;
        let initial = repo.lookup_branch("main").await?;
        for i in 0..7 {
            repo.create_tag(&format!("t{i}"), &initial).await?;
        }
        Ok(Upgrade::new(repo, UpgradeOptions::new(false)))
    }

    #[tokio_test]
    async fn the_repo_info_is_copied() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = fixture(&storage, RepositoryConfig::default()).await?;
        let history = History::read(&up).await?;
        let generations = generations_of(&history);

        let converted = convert_repo_info(&up, &history, &generations).await?;
        let data = &converted.data;

        let (branches, tags) = refs_of(&up.repo).await?;
        assert_eq!(data.branches, branches);
        assert_eq!(data.tags, tags);
        assert_eq!(data.deleted_tags, BTreeSet::from(["gone".to_string()]));
        // without the upgrade's key
        assert_eq!(data.metadata, [("owner".to_string(), json!("team"))].into());
        assert_eq!(data.status, history.info.raw_status()?);
        assert_eq!(data.config, history.info.config_bytes_raw()?);
        assert_eq!(data.writer_features, history.info.raw_writer_features()?);
        // the two flags are back to what they were, the others are copied
        assert_eq!(data.disabled_feature_flags, vec![CREATE_TAG_FLAG]);
        assert!(data.enabled_feature_flags.is_empty());

        // every entry is in the snapshot tree
        assert!(data.snapshots.is_empty());
        assert!(data.ops.is_empty());
        let entries: BTreeMap<SnapshotId, SnapshotEntry> =
            all_entries(Arc::clone(&up.v3), data).try_collect().await?;
        assert_eq!(entries.len(), history.len());
        for snapshot in history.ordered() {
            let entry = &entries[&snapshot.id];
            assert_eq!(entry.parent_id, snapshot.parent_id);
            assert_eq!(entry.generation, generations[&snapshot.id]);
            assert_eq!(entry.flushed_at, snapshot.flushed_at);
            assert_eq!(entry.message, snapshot.message);
            assert_eq!(entry.metadata, snapshot.metadata);
            assert_eq!(
                entry.history_may_be_missing,
                snapshot.parent_id.as_ref().is_some_and(SnapshotId::is_initial)
            );
            assert!(entry.merge_source.is_none());
            assert!(entry.merged_ancestors.is_empty());
        }
        // the first commit of `main`
        assert_eq!(entries.values().filter(|e| e.history_may_be_missing).count(), 1);

        // the whole ops log, oldest first
        let mut expected = ops_of(&up.repo).await?;
        expected.reverse();
        let ops: Vec<_> = converted
            .ops
            .iter()
            .map(|op| (op.updated_at, op.update_type.clone()))
            .collect();
        assert_eq!(ops, expected);
        assert_eq!(ops[0].1, UpdateType::RepoInitializedUpdate);
        Ok(())
    }

    #[tokio_test]
    async fn saved_flag_settings_are_restored() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .execute()
            .await?;
        repo.set_feature_flag("expiration", Some(true)).await?;
        repo.set_feature_flag("garbage_collection", Some(false)).await?;
        let up = Upgrade::new(repo, UpgradeOptions::new(false));
        disable_gc_and_expiration(&up).await?;
        let history = History::read(&up).await?;

        let converted =
            convert_repo_info(&up, &history, &generations_of(&history)).await?;

        assert_eq!(converted.data.enabled_feature_flags, vec![EXPIRATION_FLAG]);
        assert_eq!(converted.data.disabled_feature_flags, vec![GARBAGE_COLLECTION_FLAG]);
        assert!(converted.data.metadata.is_empty());
        Ok(())
    }

    #[tokio_test]
    async fn snapshot_entries_that_do_not_fit_the_repo_info_go_to_pages() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let up = fixture(&storage, tiny_catalog()).await?;
        let history = History::read(&up).await?;
        recorder.take_requests();

        let converted =
            convert_repo_info(&up, &history, &generations_of(&history)).await?;

        let pages = recorder
            .take_requests()
            .into_iter()
            .filter(|(req, path)| {
                *req == Req::Put && path.starts_with("catalog/snapshots/")
            })
            .count();
        assert!(pages > 1, "{pages}");
        let entries: Vec<(SnapshotId, SnapshotEntry)> =
            all_entries(Arc::clone(&up.v3), &converted.data).try_collect().await?;
        assert_eq!(entries.len(), history.len());
        Ok(())
    }

    #[tokio_test]
    async fn the_ops_log_follows_the_backups() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = paged_ops(&storage).await?;
        let history = History::read(&up).await?;

        let converted =
            convert_repo_info(&up, &history, &generations_of(&history)).await?;

        let mut expected = ops_of(&up.repo).await?;
        expected.reverse();
        assert_eq!(expected.len(), 8);
        let ops: Vec<_> = converted
            .ops
            .iter()
            .map(|op| (op.updated_at, op.update_type.clone()))
            .collect();
        assert_eq!(ops, expected);
        Ok(())
    }

    #[tokio_test]
    async fn the_ops_log_backups_are_read_once_per_upgrade() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let up = paged_ops(&storage).await?;
        let backup_reads = || {
            recorder
                .take_requests()
                .into_iter()
                .filter(|(req, path)| {
                    *req == Req::Get && path.starts_with(OVERWRITTEN_FILES_PATH)
                })
                .count()
        };
        let converted_ops = async || -> TestResult<(usize, Vec<_>)> {
            let history = History::read(&up).await?;
            recorder.take_requests();
            let converted =
                convert_repo_info(&up, &history, &generations_of(&history)).await?;
            let ops = converted
                .ops
                .iter()
                .map(|op| (op.updated_at, op.update_type.clone()))
                .collect();
            Ok((backup_reads(), ops))
        };
        let expected = async || -> TestResult<Vec<_>> {
            let mut ops = ops_of(&up.repo).await?;
            ops.reverse();
            Ok(ops)
        };
        let backups = async || -> TestResult<usize> {
            let mut file = History::read(&up).await?.info;
            let mut count = 0;
            while let Some(previous) = file.repo_before_updates()?.map(str::to_string) {
                file = up.v2.fetch_repo_info_backup(&previous).await?.0;
                count += 1;
            }
            Ok(count)
        };

        let before = backups().await?;
        let (first, ops) = converted_ops().await?;
        assert!(before > 1, "{before}");
        assert_eq!(first, before);
        assert_eq!(ops, expected().await?);

        let (again, ops) = converted_ops().await?;
        assert_eq!(again, 0);
        assert_eq!(ops, expected().await?);

        // more ops than the repo info holds: new backups
        let initial = up.repo.lookup_branch("main").await?;
        for i in 7..12 {
            up.repo.create_tag(&format!("t{i}"), &initial).await?;
        }
        let after = backups().await?;
        let (rotated, ops) = converted_ops().await?;
        assert!(after > before + 1, "{after}");
        // three new ops in the repo info, two in the newest backup
        assert_eq!(rotated, 1);
        assert_eq!(ops.len(), 13);
        assert_eq!(ops, expected().await?);
        Ok(())
    }

    #[tokio_test]
    async fn an_ops_log_unlike_the_one_read_before_is_read_whole() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = paged_ops(&storage).await?;
        let history = History::read(&up).await?;
        let newest = history.info.latest_updates()?.next().ok_or("no ops")??.1;
        up.record_known_ops(Arc::new(vec![Op {
            updated_at: newest + chrono::Duration::days(1),
            update_type: UpdateType::RepoInitializedUpdate,
        }]));

        let converted =
            convert_repo_info(&up, &history, &generations_of(&history)).await?;

        let mut expected = ops_of(&up.repo).await?;
        expected.reverse();
        let ops: Vec<_> = converted
            .ops
            .iter()
            .map(|op| (op.updated_at, op.update_type.clone()))
            .collect();
        assert_eq!(ops, expected);
        Ok(())
    }

    #[tokio_test]
    async fn a_missing_ops_log_backup_stops_the_conversion() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = paged_ops(&storage).await?;
        let history = History::read(&up).await?;
        let backup =
            history.info.repo_before_updates()?.ok_or("one repo info file")?.to_string();
        storage
            .delete_batch(
                &up.v2.storage_context(),
                OVERWRITTEN_FILES_PATH,
                vec![(backup.clone(), 0)],
            )
            .await?;

        let err = convert_repo_info(&up, &history, &generations_of(&history))
            .await
            .err()
            .ok_or("no error")?;

        assert!(matches!(
            &err.kind,
            MigrationErrorKind::MissingOpsLog { object, repo_replaced: false }
                if *object == format!("overwritten/{backup}")
        ));
        let text = err.kind.to_string();
        assert!(text.contains("still a working Icechunk 2 repository"), "{text}");
        Ok(())
    }

    #[tokio_test]
    async fn a_cycle_in_the_ops_log_backups_is_a_format_error() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = paged_ops(&storage).await?;
        let history = History::read(&up).await?;
        let backup =
            history.info.repo_before_updates()?.ok_or("one repo info file")?.to_string();
        // the backup now names itself as the file before it
        let ctx = up.v2.storage_context();
        let mut repo_object = Vec::new();
        storage
            .get_object(&ctx, REPO_INFO_FILE_PATH, None)
            .await?
            .read_to_end(&mut repo_object)
            .await?;
        storage
            .put_object(
                &ctx,
                &format!("{OVERWRITTEN_FILES_PATH}/{backup}"),
                Bytes::from(repo_object),
                None,
                Vec::new(),
                WriteHint::Atomic,
            )
            .await?;

        let err = convert_repo_info(&up, &history, &generations_of(&history))
            .await
            .err()
            .ok_or("no error")?;

        assert!(
            matches!(
                &err.kind,
                MigrationErrorKind::FormatError(
                    IcechunkFormatErrorKind::MalformedRepoInfo(_)
                )
            ),
            "{err}"
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_snapshot_without_a_generation_is_an_error() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = fixture(&storage, RepositoryConfig::default()).await?;
        let history = History::read(&up).await?;
        let mut generations = generations_of(&history);
        generations.remove(&up.repo.lookup_branch("main").await?);

        assert!(convert_repo_info(&up, &history, &generations).await.is_err());
        Ok(())
    }

    const N0: u64 = 1_800_000_000_000;

    fn migrated() -> UpdateType {
        UpdateType::RepoMigratedUpdate {
            from_version: SpecVersionBin::V2,
            to_version: SpecVersionBin::V3,
        }
    }

    #[tokio_test]
    async fn the_first_repo_info_reads_like_the_icechunk_2_history() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = fixture(&storage, RepositoryConfig::default()).await?;
        let history = History::read(&up).await?;
        let converted =
            convert_repo_info(&up, &history, &generations_of(&history)).await?;
        let v2_ops = ops_of(&up.repo).await?;
        let now = Utc::now().trunc_subsecs(6);

        let data = first_repo_info(&up, &converted, N0, now).await?;

        // the one op in the repo info is the migration, after every Icechunk 2 op
        assert_eq!(data.ops.len(), 1);
        let (version, newest) = data.newest_op().ok_or("no op")?;
        assert_eq!(version, N0);
        assert_eq!(newest.update_type, migrated());
        assert!(v2_ops.iter().all(|(at, _)| *at < newest.updated_at));
        assert!(matches!(op_effect(&newest.update_type), OpEffect::StartOver));
        assert!(data.snapshots.is_empty());
        assert_eq!(data.snapshot_tree, converted.data.snapshot_tree);
        assert_eq!(data.branches, converted.data.branches);
        let again = first_repo_info(&up, &converted, N0, now).await?;
        assert_ne!(data.nonce, again.nonce);

        let info = Arc::new(RepoInfoV3 { n: N0, data });
        let log: Vec<_> = ops_log(Arc::clone(&up.v3), Arc::clone(&info))
            .map_ok(|(at, kind, _)| (at, kind))
            .try_collect()
            .await?;
        assert_eq!(log[0].1, migrated());
        assert_eq!(log[1..], v2_ops[..]);

        let since = ops_since(&up.v3, &info, N0 - 3).await?;
        let versions: Vec<u64> = since.iter().map(|(version, _)| *version).collect();
        assert_eq!(versions, vec![N0 - 2, N0 - 1, N0]);
        Ok(())
    }

    #[tokio_test]
    async fn ops_that_do_not_fit_the_repo_info_go_to_pages() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let up = fixture(&storage, tiny_catalog()).await?;
        let history = History::read(&up).await?;
        let converted =
            convert_repo_info(&up, &history, &generations_of(&history)).await?;
        let v2_ops = ops_of(&up.repo).await?;
        recorder.take_requests();

        let now = Utc::now().trunc_subsecs(6);
        let data = first_repo_info(&up, &converted, N0, now).await?;

        let pages = recorder
            .take_requests()
            .into_iter()
            .filter(|(req, path)| *req == Req::Put && path.starts_with("catalog/ops/"))
            .count();
        assert!(pages > 1, "{pages}");
        let info = Arc::new(RepoInfoV3 { n: N0, data });
        let log: Vec<_> = ops_log(Arc::clone(&up.v3), info)
            .map_ok(|(at, kind, _)| (at, kind))
            .try_collect()
            .await?;
        assert_eq!(log.len(), v2_ops.len() + 1);
        assert_eq!(log[1..], v2_ops[..]);
        Ok(())
    }

    #[tokio_test]
    async fn a_version_below_the_number_of_ops_is_refused() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = fixture(&storage, RepositoryConfig::default()).await?;
        let history = History::read(&up).await?;
        let converted =
            convert_repo_info(&up, &history, &generations_of(&history)).await?;

        let now = Utc::now().trunc_subsecs(6);
        assert!(first_repo_info(&up, &converted, 2, now).await.is_err());
        Ok(())
    }
}
