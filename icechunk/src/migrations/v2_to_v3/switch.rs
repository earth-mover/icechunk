//! The switch: replacing `repo`, then writing the Icechunk 3 repo info and `recent`.

use chrono::{DateTime, SubsecRound as _, Utc};
use icechunk_types::{ICResultExt as _, error::ICResultCtxExt as _};

use super::{
    Generations, Upgrade,
    history::History,
    repo_info::{Converted, convert_repo_info, first_repo_info},
    repo_object::{Replace, RepoObject, read_repo_object, replace_repo_object},
};
use crate::{
    format::v3::repo_info::RepoInfoData,
    ic3::{catalog::store, invalid},
    migrations::{MigrationError, MigrationErrorKind, MigrationResult},
};

/// Stores without conditional writes: the switch gives up when it started over this
/// many times.
pub(crate) const MAX_UNCONDITIONAL_RETRIES: u32 = 3;

pub(crate) enum Switched {
    /// The repository is Icechunk 3, from version `n0`.
    Done {
        #[cfg_attr(
            not(test),
            expect(dead_code, reason = "the tests check the version written")
        )]
        n0: u64,
    },
    /// `repo` is not what `history` was read from: start over from step 1.
    Retry,
}

/// Whether a write of `repo` fails when another writer got there first.
pub(crate) fn conditional_writes(up: &Upgrade) -> bool {
    up.repo.storage_settings().unsafe_use_conditional_update()
}

/// `ConditionalWritesDisabled` unless the store has conditional writes or the caller
/// said there are no other writers.
pub(crate) fn check_can_switch(up: &Upgrade) -> MigrationResult<()> {
    if conditional_writes(up) || up.options.no_other_writers {
        Ok(())
    } else {
        Err(MigrationErrorKind::ConditionalWritesDisabled).capture()
    }
}

/// What step 5 leaves for step 7.
struct Prepared {
    converted: Converted,
    n0: u64,
    now: DateTime<Utc>,
    info: RepoInfoData,
}

/// Step 5: the pages of the snapshot table and of the ops, and the repo info at the
/// version number step 7 will most likely reserve.
async fn prepare(
    up: &Upgrade,
    history: &History,
    generations: &Generations,
) -> MigrationResult<Prepared> {
    let converted = convert_repo_info(up, history, generations).await?;
    let now = Utc::now().trunc_subsecs(6);
    let ctx = up.v3.storage_context();
    let reserved =
        store::reserved_first(up.v3.storage().as_ref(), &ctx).await.inject()?;
    let n0 = match reserved {
        Some(created) => created.n,
        None => u64::try_from(now.timestamp_millis())
            .map_err(|_| invalid("the clock is before 1970"))
            .inject()?,
    };
    let info = first_repo_info(up, &converted, n0, now).await?;
    Ok(Prepared { converted, n0, now, info })
}

/// Step 7: reserves the first version number, creates that version's root and writes
/// `recent`. Does nothing if the first root exists: another run of the upgrade finished
/// the switch.
async fn publish(up: &Upgrade, prepared: Prepared) -> MigrationResult<u64> {
    let storage = up.v3.storage().as_ref();
    let ctx = up.v3.storage_context();
    let cap = up.v3.ic3_decoded_cap();
    if let Some(n0) = store::first_root_number(storage, &ctx, cap).await.inject()? {
        return Ok(n0);
    }
    let created = store::reserve_first(storage, &ctx, prepared.n0).await.inject()?;
    let info = if created.n == prepared.n0 {
        prepared.info
    } else {
        // another attempt reserved its number first: the ops are numbered from it
        first_repo_info(up, &prepared.converted, created.n, prepared.now).await?
    };
    let zstd_level = up.v3.ic3_config().zstd_level();
    // another run of the upgrade from this replaced `repo` object may have created the
    // first root and stopped before `recent`: that version stands
    let root =
        match store::create_first_root(storage, &ctx, cap, zstd_level, &created, info)
            .await
            .inject()?
        {
            store::Linked::Ours(root) | store::Linked::Theirs(root) => root,
        };
    store::create_recent(storage, &ctx, root.bytes).await;
    Ok(created.n)
}

/// Whether `repo` is still the Icechunk 2 repo info `history` was read from.
async fn still_as_read(up: &Upgrade, history: &History) -> MigrationResult<bool> {
    let ctx = up.v2.storage_context();
    let object = read_repo_object(up.v2.storage().as_ref(), &ctx).await.inject()?;
    Ok(match object {
        RepoObject::V2 { info, .. } => info.bytes() == history.info.bytes(),
        RepoObject::Replaced { .. } | RepoObject::Missing => false,
    })
}

/// Whether `repo` is the replaced object over the repo info of `history`.
async fn still_replaced(up: &Upgrade, history: &History) -> MigrationResult<bool> {
    let ctx = up.v2.storage_context();
    let object = read_repo_object(up.v2.storage().as_ref(), &ctx).await.inject()?;
    Ok(match object {
        RepoObject::Replaced { info, .. } => info.bytes() == history.info.bytes(),
        RepoObject::V2 { .. } | RepoObject::Missing => false,
    })
}

/// Steps 5 to 7 of the switch. `Retry` when `repo` is not what `history` was read
/// from, before or (on a store without conditional writes) after it was replaced.
pub(crate) async fn switch(
    up: &Upgrade,
    history: &History,
    generations: &Generations,
) -> MigrationResult<Switched> {
    check_can_switch(up)?;
    let conditional = conditional_writes(up);
    let prepared = prepare(up, history, generations).await?;

    if !conditional && !still_as_read(up, history).await? {
        return Ok(Switched::Retry);
    }
    let replaced = {
        let ctx = up.v2.storage_context();
        replace_repo_object(
            up.v2.storage().as_ref(),
            &ctx,
            &history.info,
            &history.version,
            up.repo.config().compression().level(),
        )
        .await
        .inject()?
    };
    if matches!(replaced, Replace::Lost) {
        return Ok(Switched::Retry);
    }
    if !conditional {
        // a writer that read `repo` before the replacement may still overwrite it
        crate::rt::sleep(up.options.settle_wait).await;
        if !still_replaced(up, history).await? {
            return Ok(Switched::Retry);
        }
    }

    let n0 = publish(up, prepared).await?;
    Ok(Switched::Done { n0 })
}

/// Steps 5 and 7 for a `repo` that is already replaced. `history` is the repo info
/// inside the replaced object.
pub(crate) async fn finish_switch(
    up: &Upgrade,
    history: &History,
    generations: &Generations,
) -> MigrationResult<u64> {
    let prepared = prepare(up, history, generations).await.map_err(after_replacement)?;
    publish(up, prepared).await
}

/// The errors of the upgrade say the repository is still Icechunk 2; here `repo` is
/// replaced.
pub(crate) fn after_replacement(mut err: MigrationError) -> MigrationError {
    if let MigrationErrorKind::MissingOpsLog { repo_replaced, .. }
    | MigrationErrorKind::InvalidUpgradeMetadata { repo_replaced, .. }
    | MigrationErrorKind::StaleConversion { repo_replaced, .. }
    | MigrationErrorKind::MissingObject { repo_replaced, .. }
    | MigrationErrorKind::DamagedSnapshot { repo_replaced, .. }
    | MigrationErrorKind::InvalidNodeMetadata { repo_replaced, .. }
    | MigrationErrorKind::UpgradeStorageReadOnly { repo_replaced } = &mut err.kind
    {
        *repo_replaced = true;
    }
    err
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    };

    use async_trait::async_trait;
    use bytes::Bytes;

    use crate::{
        Repository, RepositoryConfig, Storage,
        asset_manager::{read_all, repo_info_metadata},
        format::{REPO_INFO_FILE_PATH, format_constants::SpecVersionBin},
        migrations::v2_to_v3::{
            Upgrade, UpgradeOptions,
            repo_info::test_support::{TestResult, tiny_catalog},
        },
        storage::{
            self, GetModifiedResult, PutCondition, StorageContext, StorageResult,
            VersionedUpdateResult, WriteHint, intercepting::Intercept,
        },
        test_utils::repo_with_converging_refs,
    };

    /// `repo_with_converging_refs` on `storage`, opened with `config`.
    pub(crate) async fn upgrade_on(
        storage: &Arc<dyn Storage + Send + Sync>,
        config: RepositoryConfig,
        options: UpgradeOptions,
    ) -> TestResult<Upgrade> {
        repo_with_converging_refs(storage).await?;
        let repo = Repository::open(Arc::clone(storage)).config(config).execute().await?;
        Ok(Upgrade::new(repo, options))
    }

    /// [`tiny_catalog`] on a store told to send plain writes.
    pub(crate) fn without_conditional_writes() -> RepositoryConfig {
        RepositoryConfig {
            storage: Some(storage::Settings {
                unsafe_use_conditional_update: Some(false),
                unsafe_use_conditional_create: Some(false),
                ..storage::Settings::default()
            }),
            ..tiny_catalog()
        }
    }

    /// The stored bytes of `repo`.
    pub(crate) async fn raw_repo_object(up: &Upgrade) -> TestResult<Bytes> {
        let ctx = up.v2.storage_context();
        let got = up
            .v2
            .storage()
            .get_object_conditional(&ctx, REPO_INFO_FILE_PATH, None)
            .await?;
        match got {
            GetModifiedResult::Modified { data, .. } => {
                Ok(Bytes::from(read_all(data, 64 << 10).await?))
            }
            GetModifiedResult::OnLatestVersion => Err("no data".into()),
        }
    }

    /// A stalled Icechunk 2 writer: right after each of the next `times` conditional
    /// writes of `repo`, it overwrites `repo` with the bytes it was armed with.
    #[derive(Debug, Default)]
    pub(crate) struct Rival {
        times: AtomicU32,
        stale: Mutex<Option<Bytes>>,
    }

    impl Rival {
        pub(crate) fn arm(&self, times: u32, stale: Bytes) {
            *self.stale.lock().expect("poison lock") = Some(stale);
            self.times.store(times, Ordering::SeqCst);
        }

        fn fire(&self) -> Option<Bytes> {
            self.times
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .ok()?;
            self.stale.lock().expect("poison lock").clone()
        }
    }

    #[async_trait]
    impl Intercept for Rival {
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
            let result = backend
                .put_object_conditional(
                    ctx,
                    path,
                    bytes,
                    content_type,
                    metadata,
                    condition,
                )
                .await?;
            let stale = if path == REPO_INFO_FILE_PATH { self.fire() } else { None };
            if let Some(stale) = stale {
                backend
                    .put_object(
                        ctx,
                        path,
                        stale,
                        None,
                        repo_info_metadata(SpecVersionBin::V2),
                        WriteHint::Atomic,
                    )
                    .await?;
            }
            Ok(result)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use icechunk_macros::tokio_test;

    use super::{
        Switched, finish_switch, switch,
        test_support::{Rival, raw_repo_object, upgrade_on, without_conditional_writes},
    };
    use crate::{
        Repository, RepositoryConfig, Storage,
        format::{
            OVERWRITTEN_FILES_PATH, Path, format_constants::SpecVersionBin,
            repo_info::UpdateType,
        },
        ic3::{
            catalog::store,
            test_utils::{Fault, Req, recorded_storage},
        },
        migrations::{
            MigrationErrorKind,
            v2_to_v3::{
                Upgrade, UpgradeOptions,
                history::History,
                repo_info::test_support::{
                    TestResult, generations_of, ops_of, refs_of, tiny_catalog,
                },
                repo_object::{RepoObject, read_repo_object},
            },
        },
        new_in_memory_storage,
        repository::RepositoryErrorKind,
        storage::intercepting::{Intercept, InterceptingStorage},
    };

    fn is_write(req: Req) -> bool {
        matches!(req, Req::Put | Req::Create)
    }

    /// The version number in `recent`, if it holds one.
    async fn recent(up: &Upgrade) -> TestResult<Option<u64>> {
        let ctx = up.v3.storage_context();
        let cap = up.v3.ic3_decoded_cap();
        match store::fetch_recent(up.v3.storage().as_ref(), &ctx, cap).await? {
            store::Recent::Found(recent) => Ok(Some(recent.n)),
            store::Recent::Missing => Ok(None),
            store::Recent::Denied(err) => Err(err.into()),
        }
    }

    async fn done(up: &Upgrade, history: &History) -> TestResult<u64> {
        match switch(up, history, &generations_of(history)).await? {
            Switched::Done { n0 } => Ok(n0),
            Switched::Retry => Err("the switch asked to start over".into()),
        }
    }

    async fn commit_to_main(repo: &Repository, group: &str) -> TestResult {
        let mut session = repo.writable_session("main").await?;
        let path: Path = group.try_into()?;
        session.add_group(path, Bytes::new()).await?;
        session.commit("late").max_concurrent_nodes(8).execute().await?;
        Ok(())
    }

    #[tokio_test]
    async fn the_switch_makes_the_repository_icechunk_3() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let up = upgrade_on(&storage, tiny_catalog(), UpgradeOptions::new(false)).await?;
        let refs = refs_of(&up.repo).await?;
        let ops = ops_of(&up.repo).await?;
        let history = History::read(&up).await?;
        recorder.take_requests();

        let n0 = done(&up, &history).await?;

        // pages, then `repo`, then the first version number, the version, `recent`
        let writes: Vec<(Req, String)> = recorder
            .take_requests()
            .into_iter()
            .filter(|(req, _)| is_write(*req))
            .collect();
        let first = |req: Req, prefix: &str| {
            writes
                .iter()
                .position(|(r, path)| *r == req && path.starts_with(prefix))
                .ok_or_else(|| format!("no {req:?} of {prefix} in {writes:?}"))
        };
        let replaced = first(Req::Create, "repo")?;
        assert!(first(Req::Put, "catalog/snapshots/")? < replaced);
        assert!(first(Req::Put, "catalog/ops/")? < replaced);
        let created = first(Req::Create, "catalog/created")?;
        let version = first(Req::Create, "catalog/roots/")?;
        let recent_put = first(Req::Create, "recent")?;
        assert!(replaced < created && created < version && version < recent_put);
        assert_eq!(writes.len(), recent_put + 1);

        assert_eq!(recent(&up).await?, Some(n0));
        let ctx = up.v2.storage_context();
        assert!(matches!(
            read_repo_object(storage.as_ref(), &ctx).await?,
            RepoObject::Replaced { .. }
        ));
        let upgraded = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(refs_of(&upgraded).await?, refs);
        let log = ops_of(&upgraded).await?;
        assert!(matches!(log[0].1, UpdateType::RepoMigratedUpdate { .. }));
        assert_eq!(log[1..], ops[..]);
        Ok(())
    }

    #[tokio_test]
    async fn a_failure_at_any_write_is_finished_by_a_second_run() -> TestResult {
        let faults = [
            (Req::Put, "catalog/snapshots/"),
            (Req::Put, "catalog/ops/"),
            (Req::Create, "repo"),
            (Req::Create, "catalog/created"),
            (Req::Create, "catalog/roots/"),
        ];
        for (req, prefix) in faults {
            let (storage, recorder) = recorded_storage().await;
            let up =
                upgrade_on(&storage, tiny_catalog(), UpgradeOptions::new(false)).await?;
            let refs = refs_of(&up.repo).await?;
            let ops = ops_of(&up.repo).await?;
            let history = History::read(&up).await?;
            let generations = generations_of(&history);

            recorder.crash(Fault { req, prefix, after: None });
            assert!(switch(&up, &history, &generations).await.is_err(), "{prefix}");
            recorder.disarm();
            assert_eq!(recent(&up).await?, None, "{prefix}");

            // the second run, as the upgrade does it
            let ctx = up.v2.storage_context();
            let (n0, was_replaced) = match read_repo_object(storage.as_ref(), &ctx)
                .await?
            {
                RepoObject::V2 { .. } => (done(&up, &history).await?, false),
                RepoObject::Replaced { info, version } => {
                    let opened = Repository::open(Arc::clone(&storage)).execute().await;
                    let err = opened.err().ok_or("a half-done switch opened")?;
                    assert!(
                        matches!(err.kind, RepositoryErrorKind::UpgradeUnfinished),
                        "{prefix}: {err}"
                    );
                    let history = History::from_info(info, version)?;
                    let generations = generations_of(&history);
                    (finish_switch(&up, &history, &generations).await?, true)
                }
                RepoObject::Missing => return Err("`repo` is gone".into()),
            };
            // `repo` is replaced exactly when the failure came after step 6
            let after_step_6 = matches!(prefix, "catalog/created" | "catalog/roots/");
            assert_eq!(was_replaced, after_step_6, "{prefix}");

            assert_eq!(recent(&up).await?, Some(n0), "{prefix}");
            let upgraded = Repository::open(Arc::clone(&storage)).execute().await?;
            assert_eq!(upgraded.spec_version(), SpecVersionBin::V3, "{prefix}");
            assert_eq!(refs_of(&upgraded).await?, refs, "{prefix}");
            let log = ops_of(&upgraded).await?;
            assert!(
                matches!(log[0].1, UpdateType::RepoMigratedUpdate { .. }),
                "{prefix}"
            );
            assert_eq!(log[1..], ops[..], "{prefix}");
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_failed_recent_write_still_switches() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let up = upgrade_on(&storage, tiny_catalog(), UpgradeOptions::new(false)).await?;
        let refs = refs_of(&up.repo).await?;
        let history = History::read(&up).await?;

        recorder.arm(Fault { req: Req::Create, prefix: "recent", after: None });
        done(&up, &history).await?;
        assert_eq!(recent(&up).await?, None);
        let upgraded = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(refs_of(&upgraded).await?, refs);
        Ok(())
    }

    #[tokio_test]
    async fn a_commit_before_the_replacement_makes_the_switch_start_over() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let up = upgrade_on(&storage, tiny_catalog(), UpgradeOptions::new(false)).await?;
        let history = History::read(&up).await?;
        let generations = generations_of(&history);

        // between step 1 and step 6
        commit_to_main(&up.repo, "/late").await?;
        let late = up.repo.lookup_branch("main").await?;

        assert!(matches!(switch(&up, &history, &generations).await?, Switched::Retry));
        assert_eq!(recent(&up).await?, None);
        let still_v2 = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(still_v2.spec_version(), SpecVersionBin::V2);
        assert_eq!(still_v2.lookup_branch("main").await?, late);

        // the next attempt reads the history again
        let history = History::read(&up).await?;
        done(&up, &history).await?;
        let upgraded = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(upgraded.lookup_branch("main").await?, late);
        Ok(())
    }

    #[tokio_test]
    async fn a_store_without_conditional_writes_needs_no_other_writers() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let up = upgrade_on(
            &storage,
            without_conditional_writes(),
            UpgradeOptions::new(false),
        )
        .await?;
        let history = History::read(&up).await?;
        let generations = generations_of(&history);
        recorder.take_requests();

        let err = switch(&up, &history, &generations).await.err().ok_or("no error")?;
        assert!(matches!(err.kind, MigrationErrorKind::ConditionalWritesDisabled));
        assert!(!recorder.take_requests().into_iter().any(|(req, _)| is_write(req)));

        let options = UpgradeOptions {
            no_other_writers: true,
            settle_wait: Duration::from_millis(10),
            ..UpgradeOptions::new(false)
        };
        let up = Upgrade::new(up.repo, options);
        done(&up, &history).await?;
        let upgraded = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        Ok(())
    }

    #[tokio_test]
    async fn a_rival_write_before_the_replacement_is_seen_without_conditional_writes()
    -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let options = UpgradeOptions {
            no_other_writers: true,
            settle_wait: Duration::from_millis(10),
            ..UpgradeOptions::new(false)
        };
        let up = upgrade_on(&storage, without_conditional_writes(), options).await?;
        let history = History::read(&up).await?;
        let generations = generations_of(&history);

        commit_to_main(&up.repo, "/rival").await?;
        let rival = up.repo.lookup_branch("main").await?;
        recorder.take_requests();

        assert!(matches!(switch(&up, &history, &generations).await?, Switched::Retry));
        // the rival's `repo` was not overwritten
        let wrote_repo = recorder
            .take_requests()
            .into_iter()
            .any(|(req, path)| is_write(req) && path == "repo");
        assert!(!wrote_repo);
        let still_v2 = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(still_v2.spec_version(), SpecVersionBin::V2);
        assert_eq!(still_v2.lookup_branch("main").await?, rival);
        Ok(())
    }

    #[tokio_test]
    async fn a_rival_write_after_the_replacement_is_seen_without_conditional_writes()
    -> TestResult {
        let rival = Arc::new(Rival::default());
        let storage: Arc<dyn Storage + Send + Sync> = InterceptingStorage::new(
            new_in_memory_storage().await?,
            Arc::clone(&rival) as Arc<dyn Intercept>,
        );
        let options = UpgradeOptions {
            no_other_writers: true,
            settle_wait: Duration::from_millis(10),
            ..UpgradeOptions::new(false)
        };
        let up = upgrade_on(&storage, without_conditional_writes(), options).await?;
        let refs = refs_of(&up.repo).await?;
        let history = History::read(&up).await?;
        let generations = generations_of(&history);

        rival.arm(1, raw_repo_object(&up).await?);
        assert!(matches!(switch(&up, &history, &generations).await?, Switched::Retry));
        // nothing of step 7 was written
        assert_eq!(recent(&up).await?, None);
        let ctx = up.v3.storage_context();
        assert_eq!(store::reserved_first(storage.as_ref(), &ctx).await?, None);
        let still_v2 = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(still_v2.spec_version(), SpecVersionBin::V2);

        // no rival this time
        let history = History::read(&up).await?;
        done(&up, &history).await?;
        let upgraded = Repository::open(Arc::clone(&storage)).execute().await?;
        assert_eq!(upgraded.spec_version(), SpecVersionBin::V3);
        assert_eq!(refs_of(&upgraded).await?, refs);
        Ok(())
    }

    #[tokio_test]
    async fn an_error_after_the_replacement_says_the_switch_is_half_done() -> TestResult {
        let (storage, recorder) = recorded_storage().await;
        let config = RepositoryConfig {
            num_updates_per_repo_info_file: Some(3),
            ..tiny_catalog()
        };
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V2)
            .config(config)
            .execute()
            .await?;
        let initial = repo.lookup_branch("main").await?;
        for i in 0..7 {
            repo.create_tag(&format!("t{i}"), &initial).await?;
        }
        let up = Upgrade::new(repo, UpgradeOptions::new(false));
        let history = History::read(&up).await?;
        let generations = generations_of(&history);

        recorder.crash(Fault {
            req: Req::Create,
            prefix: "catalog/created",
            after: None,
        });
        assert!(switch(&up, &history, &generations).await.is_err());
        recorder.disarm();
        let ctx = up.v2.storage_context();
        let RepoObject::Replaced { info, version } =
            read_repo_object(storage.as_ref(), &ctx).await?
        else {
            return Err("`repo` was not replaced".into());
        };
        let backup = info.repo_before_updates()?.ok_or("one repo info file")?.to_string();
        storage.delete_batch(&ctx, OVERWRITTEN_FILES_PATH, vec![(backup, 0)]).await?;

        let history = History::from_info(info, version)?;
        // as the call that finishes the upgrade: this one remembers the backup
        let up = Upgrade::new(up.repo, UpgradeOptions::new(false));
        let err = finish_switch(&up, &history, &generations_of(&history))
            .await
            .err()
            .ok_or("no error")?;
        assert!(matches!(
            err.kind,
            MigrationErrorKind::MissingOpsLog { repo_replaced: true, .. }
        ));
        let text = err.kind.to_string();
        assert!(text.contains("stopped half way"), "{text}");
        assert!(!text.contains("still a working Icechunk 2 repository"), "{text}");
        Ok(())
    }

    /// Root `n0` as stored keeps `n0` as its newest inline op, and its whole ops log
    /// (the Icechunk 2 ops below it) reads back from it.
    async fn first_version_is_keyed_n0(up: &Upgrade, n0: u64) -> TestResult {
        let ctx = up.v3.storage_context();
        let (info, _) = store::fetch_version(
            up.v3.storage().as_ref(),
            &ctx,
            n0,
            up.v3.ic3_decoded_cap(),
        )
        .await?
        .ok_or("no root")?;
        assert_eq!(info.n, n0);
        assert_eq!(store::version_of(&info.data), Some(n0));
        assert_eq!(info.data.ops.keys().copied().collect::<Vec<_>>(), [n0]);
        let log: Vec<_> = futures::TryStreamExt::try_collect(
            crate::ic3::catalog::ops::ops_log(Arc::clone(&up.v3), info),
        )
        .await?;
        assert!(log.len() > 1, "{} ops", log.len());
        Ok(())
    }

    #[tokio_test]
    async fn the_first_version_is_keyed_by_its_number() -> TestResult {
        let (storage, _recorder) = recorded_storage().await;
        let up = upgrade_on(&storage, tiny_catalog(), UpgradeOptions::new(false)).await?;
        let history = History::read(&up).await?;
        let n0 = done(&up, &history).await?;
        first_version_is_keyed_n0(&up, n0).await?;
        Ok(())
    }

    #[tokio_test]
    async fn a_first_version_reserved_by_another_attempt_is_keyed_by_it() -> TestResult {
        let (storage, _recorder) = recorded_storage().await;
        let up = upgrade_on(&storage, tiny_catalog(), UpgradeOptions::new(false)).await?;
        let history = History::read(&up).await?;
        let prepared = super::prepare(&up, &history, &generations_of(&history)).await?;
        let proposed = prepared.n0;
        // another attempt reserves a different number between steps 5 and 7
        let ctx = up.v3.storage_context();
        let other = proposed + 1000;
        assert_eq!(
            store::reserve_first(up.v3.storage().as_ref(), &ctx, other).await?.n,
            other
        );
        let n0 = super::publish(&up, prepared).await?;
        assert_eq!(n0, other);
        first_version_is_keyed_n0(&up, n0).await?;
        Ok(())
    }

    #[tokio_test]
    async fn a_first_version_another_attempt_published_after_step_5_is_reported()
    -> TestResult {
        let (storage, _recorder) = recorded_storage().await;
        let up = upgrade_on(&storage, tiny_catalog(), UpgradeOptions::new(false)).await?;
        let history = History::read(&up).await?;
        let generations = generations_of(&history);
        let prepared = super::prepare(&up, &history, &generations).await?;
        // another attempt reserves a different number and publishes it
        let ctx = up.v3.storage_context();
        let other = prepared.n0 + 1000;
        store::reserve_first(up.v3.storage().as_ref(), &ctx, other).await?;
        let theirs = super::prepare(&up, &history, &generations).await?;
        assert_eq!(super::publish(&up, theirs).await?, other);

        assert_eq!(super::publish(&up, prepared).await?, other);
        first_version_is_keyed_n0(&up, other).await?;
        Ok(())
    }
}
