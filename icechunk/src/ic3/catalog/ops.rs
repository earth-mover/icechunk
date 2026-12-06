//! The ops log over the repo info and the ops tree.

use std::{pin::pin, sync::Arc};

use async_stream::try_stream;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt as _};

use super::RepoInfoV3;
use crate::{
    asset_manager::AssetManager,
    compat::MaybeSend,
    format::{
        repo_info::UpdateType,
        v3::repo_info::{Op, op_key, op_version_of},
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

/// The ops of versions `after + 1 ..= info.n`, ascending.
pub(crate) async fn ops_since(
    am: &Arc<AssetManager>,
    info: &RepoInfoV3,
    after: u64,
) -> RepositoryResult<Vec<(u64, Op)>> {
    if after >= info.n {
        return Ok(Vec::new());
    }
    let mut out: Vec<(u64, Op)> = Vec::new();
    let lowest_in_info = info.data.ops.keys().next().copied();
    // the ops below the repo info's are in the tree
    if lowest_in_info.is_none_or(|lowest| lowest > after + 1) {
        let reader = TreeReader::for_repo_info(
            Arc::clone(am),
            &info.data.snapshot_tree,
            &info.data.ops_tree,
        );
        let leaves = reader.scan(
            TreeSel::CatalogOps,
            op_key(after + 1),
            lowest_in_info.map(op_key),
        );
        let mut leaves = pin!(leaves);
        while let Some(next) = leaves.next().await {
            let (leaf, range) = next?;
            let keys = leaf.keys_in(range.clone())?;
            for (key, i) in keys.iter().zip(range) {
                let op = Op::decode(&leaf.record_value(i)?).or_repo()?;
                out.push((op_version_of(key).or_repo()?, op));
            }
        }
    }
    out.extend(info.data.ops.range(after + 1..).map(|(v, op)| (*v, op.clone())));
    if !out.iter().map(|(v, _)| *v).eq(after + 1..=info.n) {
        return Err(malformed(format!(
            "the ops log of version {} doesn't hold every version after {after}",
            info.n
        )));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use futures::TryStreamExt as _;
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

    #[tokio_test]
    async fn ops_since_reads_the_repo_info_and_the_tree() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let info = ops_info(&am, 300, 40, None).await?;
        let last = FIRST + 299;
        for after in [last, last - 1, last - 40, last - 41, last - 200, FIRST - 1] {
            let got = ops_since(&am, &info, after).await?;
            let expected: Vec<(u64, Op)> =
                (after + 1..=last).map(|v| (v, op(v))).collect();
            assert_eq!(got, expected, "after {after}");
        }
        Ok(())
    }

    #[tokio_test]
    async fn ops_since_needs_every_version() -> TestResult {
        let (_, am) = metered_manager().await;
        let am = Arc::new(am);
        let skipped = ops_info(&am, 300, 40, Some(FIRST + 100)).await?;
        assert!(is_malformed(ops_since(&am, &skipped, FIRST + 50).await));
        assert!(ops_since(&am, &skipped, FIRST + 100).await.is_ok());
        Ok(())
    }
}
