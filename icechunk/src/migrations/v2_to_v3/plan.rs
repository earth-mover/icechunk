//! The survey: which snapshots are converted, stale or pending, and the work left.

use std::collections::HashSet;

use futures::{StreamExt as _, TryStreamExt as _, stream};
use icechunk_types::error::ICResultCtxExt as _;

use super::{
    Generations, Upgrade,
    history::{History, fetch_v2_snapshot},
    other,
};
use crate::{
    compat::maybe_send_boxed,
    format::{ManifestId, SnapshotId},
    migrations::{MigrationError, MigrationResult},
};

pub(crate) struct Stale {
    pub(crate) snapshot: SnapshotId,
    pub(crate) reason: String,
}

pub(crate) struct Survey {
    /// Parent before child.
    pub(crate) pending: Vec<SnapshotId>,
    pub(crate) converted: u64,
    pub(crate) stale: Vec<Stale>,
    pub(crate) refs_to_read: u64,
    pub(crate) manifest_bytes: u64,
}

fn show(id: Option<&SnapshotId>) -> String {
    id.map_or_else(|| "none".to_string(), ToString::to_string)
}

/// Confirms the converted objects of `history` (parent and generation), recording
/// their generations, and measures the work of the rest. Writes nothing. Reads only
/// the converted objects this call hasn't written or read before.
pub(crate) async fn survey(
    up: &Upgrade,
    history: &History,
    generations: &mut Generations,
) -> MigrationResult<Survey> {
    let concurrency = usize::from(up.options.concurrency.get());
    let listed: HashSet<SnapshotId> = up
        .v3
        .list_ic3_snapshots(up.options.concurrency)
        .await
        .inject()?
        .map_ok(|listed| listed.id.0)
        .try_collect()
        .await
        .inject()?;
    // the stream is boxed: its closure over borrowed items makes the caller's
    // future not `Send`
    let stored = stream::iter(history.ordered())
        .map(|entry| {
            let listed = &listed;
            async move {
                if !listed.contains(&entry.id) {
                    return Ok::<_, MigrationError>(None);
                }
                if let Some(known) = up.stored(&entry.id) {
                    return Ok(Some(known));
                }
                let snap = up.v3.fetch_snapshot_v3(&entry.id).await.inject()?;
                let found = (snap.data.parent_id.clone(), snap.data.generation);
                up.record_stored(entry.id.clone(), found.clone());
                Ok(Some(found))
            }
        })
        .buffered(concurrency);
    let stored: Vec<Option<(Option<SnapshotId>, u64)>> =
        maybe_send_boxed!(stored).try_collect().await?;

    let mut pending = Vec::new();
    let mut stale = Vec::new();
    let mut stale_ids = HashSet::new();
    let mut converted = 0u64;
    for (entry, found) in history.ordered().iter().zip(stored) {
        let expected = history
            .generation(&entry.id)
            .ok_or_else(|| other(format!("{} has no generation", entry.id)))?;
        let Some((parent, generation)) = found else {
            pending.push(entry.id.clone());
            continue;
        };
        let reason = if entry.parent_id.as_ref().is_some_and(|p| stale_ids.contains(p)) {
            Some("its parent's conversion no longer matches".to_string())
        } else if parent != entry.parent_id {
            Some(format!(
                "it was converted with parent {}, the repository now gives it parent {}",
                show(parent.as_ref()),
                show(entry.parent_id.as_ref())
            ))
        } else if generation != expected {
            Some(format!(
                "it was converted at generation {generation}, its history now gives generation {expected}"
            ))
        } else {
            None
        };
        up.progress.add_snapshots(1);
        match reason {
            Some(reason) => {
                stale_ids.insert(entry.id.clone());
                stale.push(Stale { snapshot: entry.id.clone(), reason });
            }
            None => {
                generations.insert(entry.id.clone(), generation);
                converted += 1;
            }
        }
    }

    let measured = stream::iter(&pending)
        .map(|id| async move {
            let entry =
                history.get(id).ok_or_else(|| other(format!("{id} left the history")))?;
            let snapshot = fetch_v2_snapshot(up, id).await?;
            let shared: HashSet<ManifestId> = match &entry.parent_id {
                Some(parent) => fetch_v2_snapshot(up, parent)
                    .await?
                    .manifest_files()
                    .map(|m| m.map(|m| m.id))
                    .collect::<Result<_, _>>()
                    .inject()?,
                None => HashSet::new(),
            };
            let (mut refs, mut bytes) = (0u64, 0u64);
            for file in snapshot.manifest_files() {
                let file = file.inject()?;
                if !shared.contains(&file.id) {
                    refs += u64::from(file.num_chunk_refs);
                    bytes += file.size_bytes;
                }
            }
            up.progress.add_snapshots(1);
            Ok::<_, MigrationError>((refs, bytes))
        })
        .buffered(concurrency);
    let measured: Vec<(u64, u64)> = maybe_send_boxed!(measured).try_collect().await?;
    Ok(Survey {
        refs_to_read: measured.iter().map(|(refs, _)| refs).sum(),
        manifest_bytes: measured.iter().map(|(_, bytes)| bytes).sum(),
        pending,
        converted,
        stale,
    })
}

#[cfg(test)]
mod tests {
    use icechunk_macros::tokio_test;

    use super::survey;
    use crate::{
        RepositoryConfig,
        format::{SnapshotId, snapshot::Snapshot},
        ic3::snapshot::SnapshotV3,
        migrations::v2_to_v3::{
            Generations,
            history::{
                History,
                fixtures::{TestResult, commit_chunks, commit_group, upgrade, v2_repo},
            },
        },
        new_in_memory_storage,
    };

    #[tokio_test]
    async fn a_fresh_repository_is_all_pending() -> TestResult {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        let c1 = commit_group(&up.repo, "main", "/g").await?;
        let c2 = commit_chunks(&up.repo, "main", "/a", 4, 0..3).await?;
        let history = History::read(&up).await?;
        let mut generations = Generations::new();
        let survey = survey(&up, &history, &mut generations).await?;
        assert_eq!(
            survey.pending,
            vec![Snapshot::INITIAL_SNAPSHOT_ID, c1.clone(), c2.clone()]
        );
        assert_eq!(survey.converted, 0);
        assert!(survey.stale.is_empty());
        assert_eq!(survey.refs_to_read, 3);
        assert!(survey.manifest_bytes > 0);
        assert!(generations.is_empty());
        Ok(())
    }

    fn converted_as(
        id: &SnapshotId,
        parent: Option<&SnapshotId>,
        generation: u64,
    ) -> crate::format::v3::page::SnapshotData {
        let mut data = SnapshotV3::initial();
        data.id = id.clone();
        data.parent_id = parent.cloned();
        data.generation = generation;
        data
    }

    #[tokio_test]
    async fn a_child_converted_before_its_parent_is_confirmed() -> TestResult {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        let c1 = commit_group(&up.repo, "main", "/g").await?;
        let c2 = commit_group(&up.repo, "main", "/h").await?;
        let initial = Snapshot::INITIAL_SNAPSHOT_ID;
        up.v3.write_converted_snapshot_v3(&converted_as(&c1, Some(&initial), 1)).await?;

        let history = History::read(&up).await?;
        let mut generations = Generations::new();
        let survey = survey(&up, &history, &mut generations).await?;
        assert_eq!(survey.converted, 1);
        assert_eq!(generations.get(&c1), Some(&1));
        assert_eq!(survey.pending, vec![initial, c2]);
        assert!(survey.stale.is_empty());
        Ok(())
    }

    #[tokio_test]
    async fn a_wrong_parent_or_generation_is_stale_and_so_are_its_children() -> TestResult
    {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        let c1 = commit_group(&up.repo, "main", "/g").await?;
        let c2 = commit_group(&up.repo, "main", "/h").await?;
        let c3 = commit_group(&up.repo, "main", "/i").await?;
        let initial = Snapshot::INITIAL_SNAPSHOT_ID;
        up.v3.write_converted_snapshot_v3(&converted_as(&initial, None, 0)).await?;
        // Converted when c1 was attached to the initial snapshot: the wrong parent.
        up.v3.write_converted_snapshot_v3(&converted_as(&c2, Some(&initial), 1)).await?;
        up.v3.write_converted_snapshot_v3(&converted_as(&c3, Some(&c2), 2)).await?;

        let history = History::read(&up).await?;
        let mut generations = Generations::new();
        let survey = survey(&up, &history, &mut generations).await?;
        assert_eq!(survey.converted, 1);
        assert_eq!(generations.get(&initial), Some(&0));
        assert_eq!(survey.pending, vec![c1]);
        let stale: Vec<&SnapshotId> = survey.stale.iter().map(|s| &s.snapshot).collect();
        assert_eq!(stale, vec![&c2, &c3]);
        assert!(survey.stale[0].reason.contains("parent"), "{}", survey.stale[0].reason);
        assert!(
            survey.stale[1].reason.contains("its parent's conversion"),
            "{}",
            survey.stale[1].reason
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_wrong_generation_is_stale() -> TestResult {
        let up = upgrade(
            v2_repo(new_in_memory_storage().await?, RepositoryConfig::default()).await?,
        );
        let initial = Snapshot::INITIAL_SNAPSHOT_ID;
        up.v3.write_converted_snapshot_v3(&converted_as(&initial, None, 5)).await?;
        let history = History::read(&up).await?;
        let survey = survey(&up, &history, &mut Generations::new()).await?;
        assert_eq!(survey.stale.len(), 1);
        assert!(
            survey.stale[0].reason.contains("generation 5"),
            "{}",
            survey.stale[0].reason
        );
        Ok(())
    }
}
