//! The flush rule: moving the oldest entries and ops into the trees.

use std::{collections::BTreeMap, sync::Arc};

use icechunk_types::error::ICResultCtxExt as _;

use crate::{
    asset_manager::AssetManager,
    format::v3::{
        V3Result,
        page::TreeRootData,
        repo_info::{RepoInfoData, op_key, snapshot_key},
    },
    ic3::{
        V3ResultExt as _,
        cow::{self, Mutation},
        malformed,
        pack::TreePolicy,
        snapshot::TreeSel,
        tree::TreeReader,
    },
    repository::{RepositoryResult, session_to_repository_error},
};

type Record = (Vec<u8>, Vec<u8>);

/// One tree's flush.
#[derive(Debug)]
struct Moved {
    before: TreeRootData,
    records: Vec<Record>,
    after: TreeRootData,
}

/// What a flush wrote, for the retry after a lost race.
#[derive(Debug, Default)]
pub(crate) struct FlushMemo {
    snapshots: Option<Moved>,
    ops: Option<Moved>,
}

/// The marks of `tree`, low and high.
fn marks(am: &AssetManager, tree: TreeSel) -> (u64, u64) {
    let cfg = am.ic3_config();
    match tree {
        TreeSel::CatalogOps => {
            (cfg.catalog_ops_low_bytes(), cfg.catalog_ops_high_bytes())
        }
        _ => (cfg.catalog_snapshots_low_bytes(), cfg.catalog_snapshots_high_bytes()),
    }
}

fn size((key, value): &Record) -> u64 {
    (key.len() + value.len()) as u64
}

/// How many of the smallest `records` to move: none at or below the high mark, else
/// the fewest that leave at most the low mark. The newest record always stays.
fn to_move(records: &[Record], low: u64, high: u64) -> usize {
    let total: u64 = records.iter().map(size).sum();
    if total <= high {
        return 0;
    }
    let mut left = total;
    records
        .iter()
        .take_while(|record| {
            let more = left > low;
            left -= size(record);
            more
        })
        .count()
        .min(records.len().saturating_sub(1))
}

/// Moves the smallest of `records` into `tree`, one of the two `trees` (the snapshot
/// tree, then the ops tree): the number moved and the new root, or `None` when
/// nothing moves.
async fn flush_tree(
    am: &Arc<AssetManager>,
    trees: (&TreeRootData, &TreeRootData),
    tree: TreeSel,
    mut records: Vec<Record>,
    memo: &mut Option<Moved>,
) -> RepositoryResult<Option<(usize, TreeRootData)>> {
    let (low, high) = marks(am, tree);
    let count = to_move(&records, low, high);
    if count == 0 {
        return Ok(None);
    }
    records.truncate(count);
    let before = match tree {
        TreeSel::CatalogOps => trees.1,
        _ => trees.0,
    };
    if let Some(moved) =
        memo.as_ref().filter(|m| m.before == *before && m.records == records)
    {
        return Ok(Some((count, moved.after.clone())));
    }
    let muts = records
        .iter()
        .map(|(key, value)| {
            let (shown, value) = (key.clone(), value.clone());
            let update: cow::UpdateFn<Vec<u8>> = Box::new(move |stored| match stored {
                Some(stored) if stored != value => Err(malformed(format!(
                    "{tree:?} already holds a different record for key {shown:?}"
                )))
                .inject(),
                _ => Ok(Some(value)),
            });
            Mutation::Update(key.clone(), update)
        })
        .collect();
    let reader = TreeReader::for_repo_info(Arc::clone(am), trees.0, trees.1);
    let policy = TreePolicy::for_tree(am.ic3_config(), tree);
    let after = cow::apply(&reader, am, tree, muts, &policy)
        .await
        .map_err(session_to_repository_error)?
        .root;
    *memo = Some(Moved { before: before.clone(), records, after: after.clone() });
    Ok(Some((count, after)))
}

fn encoded<K, V>(
    map: &BTreeMap<K, V>,
    key: impl Fn(&K) -> Vec<u8>,
    value: impl Fn(&V) -> V3Result<Vec<u8>>,
) -> RepositoryResult<Vec<Record>> {
    map.iter().map(|(k, v)| Ok((key(k), value(v).or_repo()?))).collect()
}

/// Removes the `count` smallest entries of `map`.
fn drop_first<K: Ord, V>(map: &mut BTreeMap<K, V>, count: usize) {
    for _ in 0..count {
        map.pop_first();
    }
}

/// Applies the flush rule to the snapshot entries and to the ops of `next`, on
/// `next`'s own trees: the edit may have changed them.
pub(crate) async fn flush(
    am: &Arc<AssetManager>,
    next: &mut RepoInfoData,
    memo: &mut FlushMemo,
) -> RepositoryResult<()> {
    let snapshots = encoded(&next.snapshots, snapshot_key, |e| e.encode())?;
    let ops = encoded(&next.ops, |v| op_key(*v), |op| op.encode())?;
    let (snapshot_tree, ops_tree) = (next.snapshot_tree.clone(), next.ops_tree.clone());
    let trees = (&snapshot_tree, &ops_tree);
    let FlushMemo { snapshots: snapshots_memo, ops: ops_memo } = memo;
    let (snapshots, ops) = futures::try_join!(
        flush_tree(am, trees, TreeSel::CatalogSnapshots, snapshots, snapshots_memo),
        flush_tree(am, trees, TreeSel::CatalogOps, ops, ops_memo),
    )?;
    if let Some((count, root)) = snapshots {
        drop_first(&mut next.snapshots, count);
        next.snapshot_tree = root;
    }
    if let Some((count, root)) = ops {
        drop_first(&mut next.ops, count);
        next.ops_tree = root;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use chrono::{SubsecRound as _, TimeDelta, TimeZone as _, Utc};
    use futures::TryStreamExt as _;
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::{
        asset_manager::catalog_tests::{
            Repo, TestResult, child, commit, detached, repo, set_metadata, snapshot,
        },
        config::Ic3Config,
        format::{
            SnapshotId,
            v3::{
                ids::catalog_root_path,
                repo_info::{SnapshotEntry, op_version_of, snapshot_id_of},
            },
        },
        ic3::{
            catalog::{
                RepoInfoV3, ops::ops_log, snapshots::SnapshotTable, store::version_number,
            },
            test_utils::walk_tree,
        },
    };

    /// Marks for snapshot entries and ops, and small pages.
    fn sizes(snapshots: (u64, u64), ops: (u64, u64)) -> Ic3Config {
        Ic3Config {
            catalog_snapshots_low_bytes: Some(snapshots.0),
            catalog_snapshots_high_bytes: Some(snapshots.1),
            catalog_ops_low_bytes: Some(ops.0),
            catalog_ops_high_bytes: Some(ops.1),
            catalog_snapshot_leaf_target_bytes: Some(256),
            catalog_ops_leaf_target_bytes: Some(256),
            catalog_internal_target_bytes: Some(256),
            catalog_root_budget_bytes: Some(256),
            ..Ic3Config::default()
        }
    }

    fn total(records: &[Record]) -> u64 {
        records.iter().map(size).sum()
    }

    fn entries_bytes(info: &RepoInfoV3) -> RepositoryResult<u64> {
        Ok(total(&encoded(&info.data.snapshots, snapshot_key, |e| e.encode())?))
    }

    fn ops_bytes(info: &RepoInfoV3) -> RepositoryResult<u64> {
        Ok(total(&encoded(&info.data.ops, |v| op_key(*v), |op| op.encode())?))
    }

    async fn ids_in_tree(
        repo: &Repo,
        info: &RepoInfoV3,
    ) -> Result<Vec<SnapshotId>, Box<dyn std::error::Error>> {
        let walked =
            walk_tree(&repo.am, TreeSel::CatalogSnapshots, &info.data.snapshot_tree)
                .await?;
        Ok(walked.keys.iter().map(|k| snapshot_id_of(k)).collect::<Result<_, _>>()?)
    }

    /// Commits on `main` until the snapshot tree changes; the last version.
    async fn commit_until_flush(
        repo: &Repo,
        tip: &mut Arc<crate::ic3::snapshot::SnapshotV3>,
    ) -> Result<Arc<RepoInfoV3>, Box<dyn std::error::Error>> {
        let before = repo.latest();
        for _ in 0..100 {
            let snap = child(&repo.am, tip).await?;
            let info = repo.change(commit(&snap, "main", tip.id())).await?;
            *tip = snap;
            if info.data.snapshot_tree != before.data.snapshot_tree {
                return Ok(info);
            }
        }
        Err("no flush".into())
    }

    #[tokio_test]
    async fn entries_flush_between_the_marks() -> TestResult {
        let repo = repo(&sizes((400, 800), (1 << 20, 1 << 20))).await?;
        let mut all: BTreeSet<SnapshotId> = [repo.first.id().clone()].into();
        let mut tip = Arc::clone(&repo.first);
        let mut flushes = 0;
        // ids order by millisecond only: one snapshot per millisecond
        let start = Utc::now().trunc_subsecs(3);
        for i in 0..80 {
            let at = start + TimeDelta::milliseconds(i + 1);
            let snap =
                snapshot(&repo.am, Some(tip.id()), tip.data.generation + 1, at).await?;
            let before = repo.latest();
            let info = repo.change(commit(&snap, "main", tip.id())).await?;
            all.insert(snap.id().clone());
            tip = snap;

            let bytes = entries_bytes(&info)?;
            assert!(bytes <= 800, "{bytes} bytes");
            if info.data.snapshot_tree != before.data.snapshot_tree {
                flushes += 1;
                assert!(bytes <= 400, "{bytes} bytes after a flush");
            }
            let in_tree = ids_in_tree(&repo, &info).await?;
            let in_info: Vec<SnapshotId> = info.data.snapshots.keys().cloned().collect();
            if let (Some(tree_max), Some(info_min)) = (in_tree.last(), in_info.first()) {
                assert!(tree_max < info_min);
            }
            let both: BTreeSet<SnapshotId> = in_tree.into_iter().chain(in_info).collect();
            assert_eq!(both, all);
        }
        assert!(flushes >= 3, "{flushes} flushes");
        assert!(repo.latest().data.snapshot_tree.height >= 1);
        Ok(())
    }

    #[tokio_test]
    async fn ops_flush_between_the_marks() -> TestResult {
        let repo = repo(&sizes((1 << 20, 1 << 20), (400, 800))).await?;
        let n0 = version_number(&repo.created).ok_or("no version number")?;
        let mut flushes = 0;
        for i in 0..80 {
            let before = repo.latest();
            let info = repo.change(set_metadata("i", i)).await?;

            let bytes = ops_bytes(&info)?;
            assert!(bytes <= 800, "{bytes} bytes");
            if info.data.ops_tree != before.data.ops_tree {
                flushes += 1;
                assert!(bytes <= 400, "{bytes} bytes after a flush");
            }
            let walked =
                walk_tree(&repo.am, TreeSel::CatalogOps, &info.data.ops_tree).await?;
            let in_tree: Vec<u64> =
                walked.keys.iter().map(|k| op_version_of(k)).collect::<Result<_, _>>()?;
            let in_info: Vec<u64> = info.data.ops.keys().copied().collect();
            let both: Vec<u64> = in_tree.into_iter().chain(in_info).collect();
            assert_eq!(both, (n0..=info.n).collect::<Vec<_>>());
        }
        assert!(flushes >= 2, "{flushes} flushes");
        let info = repo.latest();
        let log: Vec<_> =
            ops_log(Arc::clone(&repo.am), Arc::clone(&info)).try_collect().await?;
        assert_eq!(log.len(), 81);
        Ok(())
    }

    #[tokio_test]
    async fn a_flush_keeps_the_newest_record() -> TestResult {
        let repo = repo(&sizes((1, 70), (1, 40))).await?;
        let mut tip = Arc::clone(&repo.first);
        for _ in 0..5 {
            let snap = child(&repo.am, &tip).await?;
            let before = repo.latest();
            let info = repo.change(commit(&snap, "main", tip.id())).await?;
            tip = snap;
            assert_ne!(info.data.snapshot_tree, before.data.snapshot_tree);
            assert_ne!(info.data.ops_tree, before.data.ops_tree);

            assert_eq!(info.data.ops.keys().copied().collect::<Vec<_>>(), [info.n]);
            let walked =
                walk_tree(&repo.am, TreeSel::CatalogOps, &info.data.ops_tree).await?;
            assert_eq!(walked.keys.last(), Some(&op_key(info.n - 1)));
            let in_tree = ids_in_tree(&repo, &info).await?;
            let in_info: Vec<&SnapshotId> = info.data.snapshots.keys().collect();
            assert_eq!(in_info.len(), 1);
            assert!(in_tree.last().is_some_and(|max| max < in_info[0]));

            // the newest op's time is still known, so the next op goes after it
            let (_, newest) = info.data.newest_op().ok_or("no op")?;
            let edit = set_metadata("late", 1);
            let next = crate::ic3::catalog::edit::apply(
                &repo.am,
                &info,
                &edit,
                newest.updated_at,
                &mut crate::ic3::catalog::edit::EditMemo::default(),
            )
            .await?;
            let (_, op) = next.newest_op().ok_or("no op")?;
            assert_eq!(op.updated_at, newest.updated_at + TimeDelta::microseconds(1));
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_flush_writes_its_pages_before_the_version() -> TestResult {
        let repo = repo(&sizes((100, 200), (1 << 20, 1 << 20))).await?;
        let mut tip = Arc::clone(&repo.first);
        for _ in 0..80 {
            let snap = child(&repo.am, &tip).await?;
            repo.hooks.take();
            let info = repo.change(commit(&snap, "main", tip.id())).await?;
            tip = snap;
            let log = repo.hooks.take();
            let pages: Vec<usize> = log
                .iter()
                .enumerate()
                .filter(|(_, op)| op.starts_with("PUT catalog/snapshots/"))
                .map(|(i, _)| i)
                .collect();
            if pages.is_empty() {
                continue;
            }
            let version = format!("CREATE {}", catalog_root_path(info.n));
            let at = log.iter().position(|op| *op == version).ok_or("no version")?;
            assert!(pages.iter().all(|p| *p < at), "{log:?}");
            return Ok(());
        }
        Err("no flush wrote a page".into())
    }

    #[tokio_test]
    async fn an_old_id_lands_inside_the_tree() -> TestResult {
        let repo = repo(&sizes((200, 400), (1 << 20, 1 << 20))).await?;
        let mut tip = Arc::clone(&repo.first);
        commit_until_flush(&repo, &mut tip).await?;
        commit_until_flush(&repo, &mut tip).await?;

        let long_ago = Utc.timestamp_opt(978_307_200, 0).single().ok_or("a time")?;
        let parent = tip.id().clone();
        let old =
            snapshot(&repo.am, Some(&parent), tip.data.generation + 1, long_ago).await?;
        let info = repo.change(detached(&old, &parent)).await?;
        assert_eq!(info.data.snapshots.keys().next(), Some(old.id()));
        let info = commit_until_flush(&repo, &mut tip).await?;
        assert!(!info.data.snapshots.contains_key(old.id()));

        let in_tree = ids_in_tree(&repo, &info).await?;
        assert_eq!(in_tree.first(), Some(old.id()));
        assert!(in_tree.len() > 1);
        let mut table = SnapshotTable::new(Arc::clone(&repo.am), &info.data);
        let entry = table.get(old.id()).await?.ok_or("old snapshot not found")?;
        assert_eq!(entry.parent_id, Some(parent));
        assert_eq!(entry.flushed_at, long_ago);
        Ok(())
    }

    /// An edit may change the snapshot tree before the flush runs.
    #[tokio_test]
    async fn a_flush_keeps_the_changes_an_edit_made_to_the_tree() -> TestResult {
        let repo = repo(&sizes((400, 800), (1 << 20, 1 << 20))).await?;
        let mut tip = Arc::clone(&repo.first);
        let base = commit_until_flush(&repo, &mut tip).await?;
        let in_tree = ids_in_tree(&repo, &base).await?;
        let gone = in_tree.first().ok_or("an empty tree")?.clone();

        // what an edit does: `next` is a copy of the base with another tree
        let mut next = base.data.clone();
        let reader = TreeReader::for_repo_info(
            Arc::clone(&repo.am),
            &base.data.snapshot_tree,
            &base.data.ops_tree,
        );
        let policy =
            TreePolicy::for_tree(repo.am.ic3_config(), TreeSel::CatalogSnapshots);
        let muts: Vec<Mutation<Vec<u8>>> = vec![Mutation::Delete(snapshot_key(&gone))];
        next.snapshot_tree =
            cow::apply(&reader, &repo.am, TreeSel::CatalogSnapshots, muts, &policy)
                .await
                .map_err(session_to_repository_error)?
                .root;
        assert_ne!(next.snapshot_tree, base.data.snapshot_tree);

        // enough new entries to pass the high mark
        let mut added = Vec::new();
        for i in 0..20 {
            let at = Utc::now().trunc_subsecs(3) + TimeDelta::milliseconds(i + 1);
            let snap =
                snapshot(&repo.am, Some(tip.id()), tip.data.generation + 1, at).await?;
            let entry = SnapshotEntry {
                parent_id: Some(tip.id().clone()),
                merge_source: None,
                merged_ancestors: Vec::new(),
                history_may_be_missing: false,
                flushed_at: at,
                generation: snap.data.generation,
                message: snap.data.message.clone(),
                metadata: snap.metadata().clone(),
            };
            next.snapshots.insert(snap.id().clone(), entry);
            added.push(snap.id().clone());
            tip = snap;
        }
        let edited_tree = next.snapshot_tree.clone();
        let mut memo = FlushMemo::default();
        flush(&repo.am, &mut next, &mut memo).await?;
        assert_ne!(next.snapshot_tree, edited_tree, "nothing was flushed");

        let after = RepoInfoV3 { n: base.n + 1, data: next };
        let now_in_tree = ids_in_tree(&repo, &after).await?;
        assert!(!now_in_tree.contains(&gone), "the edit's delete was lost");
        let all: BTreeSet<SnapshotId> =
            now_in_tree.into_iter().chain(after.data.snapshots.keys().cloned()).collect();
        let expected: BTreeSet<SnapshotId> = in_tree
            .into_iter()
            .chain(base.data.snapshots.keys().cloned())
            .chain(added)
            .filter(|id| *id != gone)
            .collect();
        assert_eq!(all, expected);
        Ok(())
    }
}
