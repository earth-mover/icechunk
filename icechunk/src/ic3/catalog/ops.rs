//! The ops log over the repo info and the ops tree.

use std::sync::Arc;

use async_stream::try_stream;
use chrono::{DateTime, Utc};
use futures::Stream;

use super::RepoInfoV3;
use crate::{
    asset_manager::AssetManager,
    compat::MaybeSend,
    format::{
        repo_info::UpdateType,
        v3::repo_info::{Op, op_version_of},
    },
    ic3::{
        V3ResultExt as _, malformed,
        snapshot::TreeSel,
        tree::{LeafAt, TreeReader},
    },
    repository::RepositoryResult,
};

/// Checks that `version` comes right below `previous`, the version read before it, or
/// is `n`, the repo info version, if it is the first one read.
fn check_next(n: u64, previous: &mut Option<u64>, version: u64) -> RepositoryResult<()> {
    match *previous {
        None if version != n => {
            return Err(malformed(format!(
                "the ops log of version {n} starts at version {version}"
            )));
        }
        Some(previous) if previous.checked_sub(1) != Some(version) => {
            return Err(malformed(format!(
                "the ops log skips version {} between versions {previous} and {version}",
                previous.saturating_sub(1)
            )));
        }
        _ => {}
    }
    *previous = Some(version);
    Ok(())
}

/// The ops of `info`, newest first; the third item is always `None` (no backup path).
pub(crate) fn ops_log(
    am: Arc<AssetManager>,
    info: Arc<RepoInfoV3>,
) -> impl Stream<Item = RepositoryResult<(DateTime<Utc>, UpdateType, Option<String>)>>
+ MaybeSend
+ use<> {
    try_stream! {
        let mut previous = None;
        for (version, op) in info.data.ops.iter().rev() {
            check_next(info.n, &mut previous, *version)?;
            yield (op.updated_at, op.update_type.clone(), None);
        }

        let max_window = am.ic3_config().scan_read_ahead();
        let reader =
            TreeReader::for_repo_info(am, &info.data.snapshot_tree, &info.data.ops_tree);
        let mut window = 1;
        let mut below: Option<Vec<u8>> = None;
        loop {
            let at = below.as_deref().map_or(LeafAt::Last, LeafAt::Before);
            let leaves = reader.leaves_back(TreeSel::CatalogOps, at, window).await?;
            let Some(lowest) = leaves.last() else { break };
            let lowest_key = lowest.key(0)?;
            window = (window * 2).min(max_window);
            for leaf in &leaves {
                let keys = leaf.keys_in(0..leaf.len())?;
                for (i, key) in keys.iter().enumerate().rev() {
                    check_next(info.n, &mut previous, op_version_of(key).or_repo()?)?;
                    let op = Op::decode(&leaf.record_value(i)?).or_repo()?;
                    yield (op.updated_at, op.update_type, None);
                }
            }
            below = Some(lowest_key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use futures::{StreamExt as _, TryStreamExt as _};
    use icechunk_macros::tokio_test;

    use super::*;
    use crate::{
        format::{
            repo_info::UpdateType,
            v3::{
                V3Error,
                page::LeafEntries,
                repo_info::{Op, op_key},
            },
        },
        ic3::{
            catalog::snapshots::tests::{TestResult, at, gets, info_of, is_malformed},
            pack::build_tree,
            snapshot::TreeSel,
            test_utils::{metered_manager, tiny_policy},
        },
    };

    const FIRST: u64 = 1_000;

    fn op(version: u64) -> Op {
        let update_type = match version {
            FIRST => UpdateType::RepoInitializedUpdate,
            v => UpdateType::BranchCreatedUpdate { name: format!("branch {v}") },
        };
        Op { updated_at: at(version as i64), update_type }
    }

    /// The ops of versions `FIRST..FIRST + count` except `skip`, the newest `in_info`
    /// in the repo info.
    async fn ops_info(
        am: &AssetManager,
        count: u64,
        in_info: u64,
        skip: Option<u64>,
    ) -> Result<RepoInfoV3, Box<dyn std::error::Error>> {
        let versions = (FIRST..FIRST + count).filter(|v| Some(*v) != skip);
        let split = FIRST + count - in_info;
        let records = versions
            .clone()
            .filter(|v| *v < split)
            .map(|v| Ok((op_key(v), op(v).encode()?)))
            .collect::<Result<Vec<_>, V3Error>>()?;
        let ops_tree = build_tree(
            am,
            TreeSel::CatalogOps,
            LeafEntries::Record(records),
            &tiny_policy(256, 256, 256),
        )
        .await?;
        assert!(ops_tree.object_count >= 10, "{} pages", ops_tree.object_count);
        Ok(info_of(
            FIRST + count - 1,
            BTreeMap::new(),
            TreeSel::CatalogSnapshots.empty_root(),
            versions.filter(|v| *v >= split).map(|v| (v, op(v))).collect(),
            ops_tree,
        ))
    }

    #[tokio_test]
    async fn ops_come_newest_first() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let info = Arc::new(ops_info(&am, 300, 40, None).await?);
        am.clear_ic3_page_cache();
        let log: Vec<_> = ops_log(Arc::clone(&am), info).try_collect().await?;
        let expected: Vec<_> = (FIRST..FIRST + 300)
            .rev()
            .map(|v| {
                let op = op(v);
                (op.updated_at, op.update_type, None)
            })
            .collect();
        assert_eq!(log, expected);
        assert_eq!(
            log.last().map(|(_, u, _)| u),
            Some(&UpdateType::RepoInitializedUpdate)
        );
        Ok(())
    }

    #[tokio_test]
    async fn the_ops_in_the_repo_info_need_no_request() -> TestResult {
        let (storage, am) = metered_manager().await;
        let am = Arc::new(am);
        let info = Arc::new(ops_info(&am, 300, 40, None).await?);
        am.clear_ic3_page_cache();
        storage.reset();
        let mut log = std::pin::pin!(ops_log(Arc::clone(&am), info));
        for _ in 0..40 {
            log.try_next().await?;
        }
        assert_eq!(gets(&storage), 0);
        log.try_next().await?;
        assert!(gets(&storage) > 0);
        Ok(())
    }

    #[tokio_test]
    async fn a_log_that_does_not_start_at_the_repo_info_version_is_malformed()
    -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        for in_info in [40, 0] {
            let mut info = ops_info(&am, 300, in_info, None).await?;
            info.n += 1;
            let mut log = std::pin::pin!(ops_log(Arc::clone(&am), Arc::new(info)));
            assert!(is_malformed(log.next().await.ok_or("an empty log")?));
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_skipped_version_is_malformed() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let info = Arc::new(ops_info(&am, 300, 40, Some(FIRST + 100)).await?);
        let mut log: Vec<_> = ops_log(Arc::clone(&am), info).collect().await;
        let last = log.pop().ok_or("an empty log")?;
        assert_eq!(log.len(), 199);
        assert!(log.iter().all(Result::is_ok));
        assert!(is_malformed(last));
        Ok(())
    }
}
