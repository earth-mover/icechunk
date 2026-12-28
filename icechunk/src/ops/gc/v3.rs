//! Garbage collection on spec version 3.

use std::{
    collections::{HashMap, HashSet},
    pin::pin,
    sync::Arc,
};

use chrono::{DateTime, Utc};
use futures::{TryStreamExt as _, stream};
use tracing::{debug, info, instrument};

use super::{
    Action, GCConfig, GCRunPhase, GCSummary, created_entirely_before,
    sweep_storage_leftovers,
};
use crate::{
    asset_manager::AssetManager,
    config::RepoUpdateRetryConfig,
    format::{
        SnapshotId,
        v3::{
            ids::{CHUNKS_DIR, SNAPSHOTS_DIR},
            page::PageId,
            repo_info::RepoInfoData,
        },
    },
    ic3::{
        catalog::{
            edit::{OpEffect, Removal, RepoEdit, op_effect},
            ops::ops_since,
            snapshots::all_entries,
            squash::{Entries, Graph, runs_of},
        },
        malformed,
        mark::{MarkLimits, Marked, RetainedChunks, mark},
        pages::PageDir,
    },
    ops::{
        GCError, GCResult,
        deleter::{self, DELETE_BATCH_SIZE, deadline_passed, until_deadline},
        retry_on_repo_info_update,
        sharded_set::ChunkIdSet,
    },
    repository::{RepositoryError, RepositoryErrorKind, RepositoryResult},
    storage::{
        ListInfo,
        listing::{ListedAnyChunk, ListedSnapshot},
    },
};

const PAGE_DIRS: [PageDir; 4] =
    [PageDir::Nodes, PageDir::ChunkRefs, PageDir::IndexBase, PageDir::IndexDelta];

/// `(created_at, size_bytes)` of the snapshot objects in storage.
type Listed = HashMap<SnapshotId, (DateTime<Utc>, u64)>;

/// What a run keeps.
pub(super) struct Plan {
    /// Listed before the scan. `None` when snapshots are kept.
    pub(super) listed: Option<Listed>,
    graph: Graph,
    /// Per row of `graph`.
    live: Vec<bool>,
    /// The entries added between the scan and GC's change, ascending.
    added: Vec<SnapshotId>,
    /// The pages the live trees reach. `None` when pages are kept.
    pub(super) pages: Option<HashSet<PageId>>,
    /// The chunks the live trees reference. `None` when chunks are kept: the leaves
    /// were not read.
    pub(super) chunks: Option<LiveChunks>,
}

/// The chunks the live trees reference, of both kinds.
pub(super) struct LiveChunks {
    pub(super) native: RetainedChunks,
    /// The chunks Icechunk 2 wrote. Empty in a repository that was never upgraded.
    pub(super) v2: ChunkIdSet,
}

impl Plan {
    /// Whether `id` is an entry of the repo info after GC's change. In a dry run,
    /// whether it is live.
    pub(super) fn is_entry(&self, id: &SnapshotId) -> bool {
        self.graph.row_of(id).is_some_and(|row| self.live[row as usize])
            || self.added.binary_search(id).is_ok()
    }
}

/// Plans, makes GC's change, sweeps the storage's leftovers and deletes the garbage.
/// Stops cleanly once `deadline` has passed.
pub(super) async fn garbage_collect(
    asset_manager: &Arc<AssetManager>,
    config: &GCConfig,
    repo_update_retries: &RepoUpdateRetryConfig,
    deadline: Option<tokio::time::Instant>,
) -> GCResult<GCSummary> {
    let deletes_objects = config.deletes_snapshots()
        || config.deletes_manifests()
        || config.deletes_chunks();
    let plan = if deletes_objects {
        match prepare(asset_manager, config, repo_update_retries, deadline).await? {
            Some(plan) => Some(plan),
            None => return Ok(GCSummary::timed_out_finding_retained()),
        }
    } else if deadline_passed(deadline) {
        return Ok(GCSummary::timed_out_finding_retained());
    } else {
        None
    };
    let mut summary = GCSummary::default();
    sweep_storage_leftovers(asset_manager, config, deadline, &mut summary).await?;
    if let Some(plan) = &plan
        && summary.timed_out_phase.is_none()
    {
        let swept = sweep(asset_manager, config, plan, deadline, &mut summary).await;
        if !config.dry_run {
            // deleted snapshots and pages must not be served from memory
            asset_manager.clear_ic3_page_cache();
        }
        swept?;
    }
    Ok(summary)
}

/// Lists `snapshots/`, scans the entries, computes the live set, marks, and makes
/// GC's change unless `config` is a dry run or keeps snapshots. Starts over from the
/// listing when a change that landed in between breaks the plan. `None` if `deadline`
/// passed first; then nothing was changed.
pub(super) async fn prepare(
    asset_manager: &Arc<AssetManager>,
    config: &GCConfig,
    repo_update_retries: &RepoUpdateRetryConfig,
    deadline: Option<tokio::time::Instant>,
) -> GCResult<Option<Plan>> {
    retry_on_repo_info_update(repo_update_retries, "GC", async || {
        one_attempt(asset_manager, config, repo_update_retries, deadline).await
    })
    .await
}

#[instrument(skip_all)]
async fn one_attempt(
    asset_manager: &Arc<AssetManager>,
    config: &GCConfig,
    repo_update_retries: &RepoUpdateRetryConfig,
    deadline: Option<tokio::time::Instant>,
) -> GCResult<Option<Plan>> {
    // the search writes nothing, so dropping it at the deadline is safe
    let found = Box::pin(find_live(asset_manager, config));
    let Some(found) = until_deadline(deadline, found).await else {
        info!("Timed out finding live objects, nothing deleted");
        return Ok(None);
    };
    let (scanned_at, mut plan) = found?;
    if deadline_passed(deadline) {
        info!("Timed out before the repo info write, nothing changed");
        return Ok(None);
    }

    if !config.dry_run && config.deletes_snapshots() {
        let removed: Vec<bool> = plan.live.iter().map(|live| !live).collect();
        let (removed, runs) = runs_of(&plan.graph, &removed);
        info!(snapshots = removed.len(), "Removing snapshot entries");
        let removal = Removal { scanned_at, removed, runs };
        let written = asset_manager
            .update_repo_info_v3_until(
                repo_update_retries,
                &RepoEdit::RemoveSnapshots(Arc::new(removal)),
                deadline,
            )
            .await?;
        let Some(written) = written else {
            info!("Timed out retrying the repo info write, nothing changed");
            return Ok(None);
        };
        // the plan held over these: their entries are kept, their objects too
        plan.added = ops_since(asset_manager, &written, scanned_at)
            .await?
            .iter()
            .filter_map(|(_, op)| match op_effect(&op.update_type) {
                OpEffect::Added(id) => Some(id.clone()),
                OpEffect::StartOver | OpEffect::Neutral => None,
            })
            .collect();
        plan.added.sort_unstable();
    }
    Ok(Some(plan))
}

/// The plan before GC's change, and the number of the version it was made from. Only
/// reads.
async fn find_live(
    asset_manager: &Arc<AssetManager>,
    config: &GCConfig,
) -> GCResult<(u64, Plan)> {
    // Before the repo info is read: an entry whose object the listing lacks is kept,
    // so a commit that lands after the listing is never judged by a stale listing.
    let listed: Option<Listed> = if config.deletes_snapshots() {
        info!("Listing snapshots");
        Some(
            asset_manager
                .list_ic3_snapshots(config.list_concurrency())
                .await?
                .map_ok(|listed| (listed.id.0, (listed.created_at, listed.size_bytes)))
                .try_collect()
                .await?,
        )
    } else {
        None
    };

    let info = asset_manager.fetch_current_repo_info_v3().await?;
    let mut entries = Entries::default();
    {
        let mut scan = pin!(all_entries(Arc::clone(asset_manager), &info.data));
        while let Some((id, entry)) = scan.try_next().await? {
            entries.push(id, &entry, false);
        }
    }
    info!(snapshots = entries.len(), "Snapshot entries scanned");
    let (graph, _) = entries.resolve()?;
    let live = live_set(&graph, &info.data, config, listed.as_ref())?;

    let (pages, chunks) = if config.deletes_manifests() || config.deletes_chunks() {
        let snapshots: Vec<SnapshotId> = graph
            .ids()
            .iter()
            .zip(&live)
            .filter(|(_, live)| **live)
            .map(|(id, _)| id.clone())
            .collect();
        info!(snapshots = snapshots.len(), "Marking the trees of the live snapshots");
        let limits = mark_limits(asset_manager, config);
        let Marked { pages, chunks, v2_chunks } =
            mark(asset_manager, snapshots, config.deletes_chunks(), limits).await?;
        info!(
            pages = pages.len(),
            chunks = chunks.len(),
            v2_chunks = v2_chunks.len(),
            "Live trees marked"
        );
        (
            config.deletes_manifests().then_some(pages),
            config
                .deletes_chunks()
                .then_some(LiveChunks { native: chunks, v2: v2_chunks }),
        )
    } else {
        (None, None)
    };

    Ok((info.n, Plan { listed, graph, live, added: Vec::new(), pages, chunks }))
}

/// The live rows of `graph`: what the refs and the extra roots reach, and what the
/// unreachable entries that are too new to delete reach.
fn live_set(
    graph: &Graph,
    data: &RepoInfoData,
    config: &GCConfig,
    listed: Option<&Listed>,
) -> GCResult<Vec<bool>> {
    let extra_roots: Vec<u32> = config
        .extra_roots
        .iter()
        .map(|id| {
            graph.row_of(id).ok_or_else(|| {
                GCError::Repository(RepositoryError::capture(
                    RepositoryErrorKind::SnapshotNotFound { id: id.clone() },
                ))
            })
        })
        .collect::<GCResult<_>>()?;
    let mut roots: Vec<u32> = data
        .branches
        .iter()
        .map(|(name, id)| ("branch", name, id))
        .chain(data.tags.iter().map(|(name, id)| ("tag", name, id)))
        .map(|(kind, name, id)| {
            graph.row_of(id).ok_or_else(|| {
                malformed(format!(
                    "the {kind} {name} points to snapshot {id}, which is not in the repo info"
                ))
            })
        })
        .collect::<RepositoryResult<_>>()?;
    let Action::DeleteIfCreatedBefore(cutoff) = config.dangling_snapshots else {
        return Ok(vec![true; graph.len()]);
    };
    roots.extend(extra_roots);
    let reached = graph.reached(roots.iter().copied());
    // an object the listing lacks can't be deleted by this run either
    let old = |id: &SnapshotId| {
        listed
            .and_then(|listed| listed.get(id))
            .is_some_and(|(created_at, _)| created_entirely_before(*created_at, cutoff))
    };
    roots.extend(
        (0..graph.len() as u32)
            .zip(graph.ids().iter().zip(&reached))
            .filter(|(_, (id, reached))| !**reached && !old(id))
            .map(|(row, _)| row),
    );
    Ok(graph.reached(roots))
}

/// Pages in flight are bounded by the fetch limit and by each memory limit over the
/// largest size a decoded page read can have.
fn mark_limits(asset_manager: &AssetManager, config: &GCConfig) -> MarkLimits {
    let cap = asset_manager.ic3_decoded_cap().max(1);
    let pages_in_flight = usize::from(config.max_concurrent_manifest_fetches.get())
        .min(config.max_compressed_manifest_mem_bytes.get() / cap)
        .min(config.max_decoded_manifest_mem_bytes.get() / cap)
        .max(1);
    MarkLimits {
        pages_in_flight,
        snapshots_in_flight: usize::from(config.max_snapshots_in_memory.get()),
    }
}

/// Not a closure: with one, the compiler can't prove GC's future `Send`.
fn listed_candidate(
    (id, (created_at, size_bytes)): (&SnapshotId, &(DateTime<Utc>, u64)),
) -> RepositoryResult<ListInfo<ListedSnapshot>> {
    Ok(ListInfo {
        id: ListedSnapshot(id.clone()),
        created_at: *created_at,
        size_bytes: *size_bytes,
    })
}

/// Deletes snapshots, then pages, then chunks: each kind only after the kind that
/// references it, and only if no earlier delete failed.
#[instrument(skip_all)]
async fn sweep(
    asset_manager: &AssetManager,
    config: &GCConfig,
    plan: &Plan,
    deadline: Option<tokio::time::Instant>,
    summary: &mut GCSummary,
) -> GCResult<()> {
    let mut earlier_phase_failed = false;
    info!("Starting deletes");

    if let Some(listed) = &plan.listed {
        if summary.out_of_time(deadline, GCRunPhase::Snapshots) {
            return Ok(());
        }
        debug!("Garbage collecting snapshots");
        let candidates = stream::iter(listed.iter().map(listed_candidate));
        let report = deleter::delete_listed(
            asset_manager,
            config.delete_config(deadline),
            SNAPSHOTS_DIR,
            DELETE_BATCH_SIZE,
            candidates,
            |snapshot| {
                config.dangling_snapshots.deletes(snapshot.created_at)
                    && !plan.is_entry(&snapshot.id.0)
            },
        )
        .await?;
        let timed_out = report.timed_out;
        earlier_phase_failed |= summary.absorb(report, |s| &mut s.snapshots_deleted);
        if timed_out {
            summary.timed_out_phase = Some(GCRunPhase::Snapshots);
            return Ok(());
        }
    }

    if let Some(live) = &plan.pages {
        if earlier_phase_failed {
            summary.skipped_phases.push("pages".to_string());
        } else {
            for dir in PAGE_DIRS {
                if summary.out_of_time(deadline, GCRunPhase::Pages) {
                    return Ok(());
                }
                debug!(dir = dir.prefix(), "Garbage collecting pages");
                let candidates =
                    asset_manager.list_ic3_pages(dir, config.list_concurrency()).await?;
                let report = deleter::delete_listed(
                    asset_manager,
                    config.delete_config(deadline),
                    dir.prefix(),
                    DELETE_BATCH_SIZE,
                    candidates,
                    |page| {
                        config.dangling_manifests.deletes(page.created_at)
                            && !live.contains(&page.id.0)
                    },
                )
                .await?;
                let timed_out = report.timed_out;
                earlier_phase_failed |= summary.absorb(report, |s| &mut s.pages_deleted);
                if timed_out {
                    summary.timed_out_phase = Some(GCRunPhase::Pages);
                    return Ok(());
                }
            }
        }
    }

    if let Some(live) = &plan.chunks {
        if earlier_phase_failed {
            summary.skipped_phases.push("chunks".to_string());
        } else if !summary.out_of_time(deadline, GCRunPhase::Chunks) {
            debug!("Garbage collecting chunks");
            asset_manager.clear_chunk_cache();
            let candidates =
                asset_manager.list_all_chunks(config.list_concurrency()).await?;
            let report = deleter::delete_listed(
                asset_manager,
                config.delete_config(deadline),
                CHUNKS_DIR,
                DELETE_BATCH_SIZE,
                candidates,
                |chunk| {
                    config.dangling_chunks.deletes(chunk.created_at)
                        && match &chunk.id {
                            ListedAnyChunk::Native(native) => {
                                !live.native.contains(&native.writer, native.seq)
                            }
                            ListedAnyChunk::V2(id) => !live.v2.contains(id),
                        }
                },
            )
            .await?;
            if report.timed_out {
                summary.timed_out_phase = Some(GCRunPhase::Chunks);
            }
            summary.absorb(report, |s| &mut s.chunks_deleted);
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        num::{NonZeroU16, NonZeroUsize},
        pin::pin,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use chrono::{DateTime, Utc};
    use icechunk_macros::tokio_test;
    use serde_json::json;

    use super::*;
    use crate::{
        Repository, Storage,
        config::{Freshness, Ic3Config},
        format::{
            ByteRange, ChunkId, ChunkIndices, IcechunkFormatErrorKind, Path,
            format_constants::SpecVersionBin,
            manifest::{ChunkPayload, ChunkRef, NativeChunkRef},
            repo_info::UpdateType,
            snapshot::ArrayShape,
            v3::{
                V3Error,
                ids::{
                    CATALOG_ROOTS_DIR, CHUNK_REFS_DIR, CHUNKS_DIR, INDEX_BASE_DIR,
                    INDEX_DELTA_DIR, NODES_DIR, SNAPSHOTS_DIR, WriterId, chunk_name,
                    fanout_path, snapshot_path,
                },
            },
        },
        ic3::test_utils::{create_v3, put_recent, recent_bytes},
        new_in_memory_storage,
        ops::{
            deleter::{
                DeleteBackoff,
                testing::{FailMode, wrapped_asset_manager},
            },
            gc::garbage_collect,
            testing::{
                Rival, fast_repo_update_retries, rival_asset_manager, rival_commits,
            },
        },
        repository::VersionInfo,
        session::{Session, get_chunk},
        storage::{
            ListInfo, PutCondition, Settings, StorageContext, StorageError,
            StorageErrorKind, StorageResult, VersionedUpdateResult, WriteHint,
            intercepting::{Intercept, InterceptingStorage},
        },
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    /// Enough rows for the chunk-refs tree of `/arr` to have pages below its root.
    const ROWS: u32 = 2_000;

    fn small_pages() -> Ic3Config {
        Ic3Config {
            in_record_refs_max_bytes: Some(256),
            chunk_refs_leaf_target_bytes: Some(1 << 10),
            internal_target_bytes: Some(1 << 10),
            root_budget_bytes: Some(1 << 10),
            ..Ic3Config::default()
        }
    }

    fn arr() -> Path {
        Path::new("/arr").expect("valid path")
    }

    /// A chunk object of its own: above the inline threshold.
    async fn write_chunk(session: &mut Session, row: u32) -> TestResult {
        let coords = ChunkIndices(vec![row]);
        let payload =
            session.get_chunk_writer(&arr(), &coords)?(Bytes::from(vec![7u8; 1024]))
                .await?;
        session.set_chunk_ref(arr(), coords, Some(payload)).await?;
        Ok(())
    }

    async fn commit_chunk(
        repo: &Repository,
        branch: &str,
        row: u32,
    ) -> TestResult<SnapshotId> {
        let mut session = repo.writable_session(branch).await?;
        write_chunk(&mut session, row).await?;
        Ok(session.commit(format!("row {row}")).execute().await?)
    }

    /// A time after the commits so far and before the next ones.
    async fn now_between_commits() -> DateTime<Utc> {
        tokio::time::sleep(Duration::from_millis(2)).await;
        let now = Utc::now();
        tokio::time::sleep(Duration::from_millis(2)).await;
        now
    }

    /// What [`garbage`] builds.
    pub(super) struct Garbage {
        pub(super) storage: Arc<dyn Storage + Send + Sync>,
        pub(super) repo: Repository,
        pub(super) first: SnapshotId,
        pub(super) a: SnapshotId,
        pub(super) b: SnapshotId,
        /// Unreachable, written before `cutoff`.
        pub(super) old: SnapshotId,
        /// Unreachable, written before `cutoff`, the parent of `young`.
        pub(super) kept_by_child: SnapshotId,
        /// Unreachable, written after `cutoff`.
        pub(super) young: SnapshotId,
        pub(super) cutoff: DateTime<Utc>,
    }

    /// `main`: `a` creates `/arr` (rows `8..ROWS` point to chunks that were never
    /// written, rows `0..4` have a chunk object each), `b` overwrites row 3.
    /// Branches `x` and `y` start at `a` and are deleted after their commits: `old`
    /// (row 0) on `x`; `kept_by_child` (row 1) and, after the cutoff, `young` (row 2)
    /// on `y`. Eight chunk objects in all.
    pub(super) async fn garbage() -> TestResult<Garbage> {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = create_v3(&storage, &small_pages()).await?;
        let first = repo.lookup_branch("main").await?;

        let mut session = repo.writable_session("main").await?;
        let meta = serde_json::to_vec(&json!({
            "zarr_format": 3, "node_type": "array", "shape": [ROWS], "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
        }))?;
        let shape = ArrayShape::new([(u64::from(ROWS), ROWS)]).expect("shape");
        session.add_array(arr(), shape, None, meta.into()).await?;
        for row in 8..ROWS {
            let payload = ChunkPayload::Native(NativeChunkRef {
                writer: WriterId([7; 16]),
                seq: u64::from(row),
                offset: 0,
                length: 4,
            });
            session.set_chunk_ref(arr(), ChunkIndices(vec![row]), Some(payload)).await?;
        }
        for row in 0..4 {
            write_chunk(&mut session, row).await?;
        }
        let a = session.commit("a").execute().await?;
        let b = commit_chunk(&repo, "main", 3).await?;

        repo.create_branch("x", &a).await?;
        let old = commit_chunk(&repo, "x", 0).await?;
        repo.delete_branch("x").await?;
        repo.create_branch("y", &a).await?;
        let kept_by_child = commit_chunk(&repo, "y", 1).await?;
        let cutoff = now_between_commits().await;
        let young = commit_chunk(&repo, "y", 2).await?;
        repo.delete_branch("y").await?;
        Ok(Garbage { storage, repo, first, a, b, old, kept_by_child, young, cutoff })
    }

    pub(super) fn config(
        snapshots: Action,
        pages: Action,
        chunks: Action,
        extra_roots: &[&SnapshotId],
        dry_run: bool,
    ) -> GCConfig {
        GCConfig::new(
            extra_roots.iter().map(|id| (*id).clone()).collect(),
            chunks,
            pages,
            Action::Keep,
            Action::Keep,
            snapshots,
            Action::Keep,
            NonZeroU16::new(10).unwrap(),
            NonZeroUsize::new(1 << 30).unwrap(),
            NonZeroUsize::new(4 << 30).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(10).unwrap(),
            NonZeroU16::new(50).unwrap(),
            None,
            dry_run,
        )
    }

    /// Deletes snapshots, pages and chunks created before `cutoff`.
    pub(super) fn delete_all(cutoff: DateTime<Utc>, dry_run: bool) -> GCConfig {
        let delete = || Action::DeleteIfCreatedBefore(cutoff);
        config(delete(), delete(), delete(), &[], dry_run)
    }

    pub(super) async fn entry_ids(repo: &Repository) -> TestResult<HashSet<SnapshotId>> {
        let am = repo.asset_manager();
        let info = am.fetch_repo_info_v3().await?;
        let mut ids = HashSet::new();
        let mut scan = pin!(all_entries(Arc::clone(am), &info.data));
        while let Some((id, _)) = scan.try_next().await? {
            ids.insert(id);
        }
        Ok(ids)
    }

    /// Latest first.
    pub(super) async fn ops(repo: &Repository) -> TestResult<Vec<UpdateType>> {
        let (ops, _) = repo.ops_log().await?;
        Ok(ops.map_ok(|(_, op, _)| op).try_collect().await?)
    }

    async fn plan_for(am: &Arc<AssetManager>, config: &GCConfig) -> GCResult<Plan> {
        let plan = prepare(am, config, &Default::default(), None).await?;
        Ok(plan.expect("there is no deadline to pass"))
    }

    #[tokio_test]
    async fn unreachable_entries_are_removed_by_age() -> TestResult {
        let g = garbage().await?;
        let am = g.repo.asset_manager();
        let before = entry_ids(&g.repo).await?;
        assert_eq!(before.len(), 6);

        let plan = plan_for(am, &delete_all(g.cutoff, false)).await?;
        // `young` is unreachable but too new, and it keeps its parent
        let mut expected = before;
        expected.remove(&g.old);
        assert_eq!(entry_ids(&g.repo).await?, expected);
        assert_eq!(ops(&g.repo).await?[0], UpdateType::GCRanUpdate);
        assert!(!plan.is_entry(&g.old));
        assert!(plan.is_entry(&g.kept_by_child) && plan.is_entry(&g.young));
        assert_eq!(plan.listed.as_ref().map(|listed| listed.len()), Some(6));
        assert!(plan.listed.as_ref().is_some_and(|listed| listed.contains_key(&g.old)));

        // once everything is old only what the refs reach stays
        let later = now_between_commits().await;
        plan_for(am, &delete_all(later, false)).await?;
        let left: HashSet<SnapshotId> = [g.first, g.a, g.b].into();
        assert_eq!(entry_ids(&g.repo).await?, left);
        Ok(())
    }

    #[tokio_test]
    async fn extra_roots_are_live_and_must_be_entries() -> TestResult {
        let g = garbage().await?;
        let am = g.repo.asset_manager();
        let later = now_between_commits().await;
        let delete = || Action::DeleteIfCreatedBefore(later);

        let unknown = SnapshotId::random();
        let missing = config(delete(), delete(), delete(), &[&unknown], false);
        let Err(GCError::Repository(err)) = plan_for(am, &missing).await else {
            panic!("an extra root that is not an entry was accepted");
        };
        assert!(matches!(
            &err.kind,
            RepositoryErrorKind::SnapshotNotFound { id } if *id == unknown
        ));
        assert_eq!(entry_ids(&g.repo).await?.len(), 6);

        // also when snapshots are kept, as on spec version 2
        let ops_before = ops(&g.repo).await?;
        let kept = config(Action::Keep, delete(), delete(), &[&unknown], false);
        let Err(GCError::Repository(err)) = plan_for(am, &kept).await else {
            panic!("an extra root that is not an entry was accepted");
        };
        assert!(matches!(
            &err.kind,
            RepositoryErrorKind::SnapshotNotFound { id } if *id == unknown
        ));
        assert_eq!(ops(&g.repo).await?, ops_before);

        let rooted = config(delete(), delete(), delete(), &[&g.old], false);
        plan_for(am, &rooted).await?;
        let left: HashSet<SnapshotId> = [g.first, g.a, g.b, g.old].into();
        assert_eq!(entry_ids(&g.repo).await?, left);
        Ok(())
    }

    #[tokio_test]
    async fn a_ref_to_a_snapshot_that_is_not_an_entry_is_malformed() -> TestResult {
        let g = garbage().await?;
        let am = g.repo.asset_manager();
        let info = am.fetch_repo_info_v3().await?;
        let mut entries = Entries::default();
        let mut scan = pin!(all_entries(Arc::clone(am), &info.data));
        while let Some((id, entry)) = scan.try_next().await? {
            entries.push(id, &entry, false);
        }
        let (graph, _) = entries.resolve()?;

        let delete = || Action::DeleteIfCreatedBefore(g.cutoff);
        // also when snapshots are kept: pages and chunks are still deleted
        let configs = || {
            [
                delete_all(g.cutoff, false),
                config(Action::Keep, delete(), delete(), &[], false),
            ]
        };
        for (tag, config) in [false, true]
            .into_iter()
            .flat_map(|tag| configs().map(|config| (tag, config)))
        {
            let mut data = info.data.clone();
            let refs = if tag { &mut data.tags } else { &mut data.branches };
            refs.insert("dangling".to_string(), SnapshotId::random());
            let err = live_set(&graph, &data, &config, None)
                .expect_err("a ref to a snapshot that is not an entry was accepted");
            assert!(matches!(
                err,
                GCError::Repository(RepositoryError {
                    kind: RepositoryErrorKind::FormatError(IcechunkFormatErrorKind::V3(
                        V3Error::Malformed(_)
                    )),
                    ..
                })
            ));
        }
        Ok(())
    }

    #[tokio_test]
    async fn a_dry_run_and_kept_snapshots_make_no_change() -> TestResult {
        let g = garbage().await?;
        let am = g.repo.asset_manager();
        let ops_before = ops(&g.repo).await?;
        let later = now_between_commits().await;
        let delete = || Action::DeleteIfCreatedBefore(later);

        let plan = plan_for(am, &delete_all(later, true)).await?;
        assert_eq!(ops(&g.repo).await?, ops_before);
        assert_eq!(entry_ids(&g.repo).await?.len(), 6);
        // the report of what a real run removes
        assert!(plan.is_entry(&g.b));
        assert!(
            [&g.old, &g.kept_by_child, &g.young].into_iter().all(|id| !plan.is_entry(id))
        );

        // with snapshots kept nothing is listed and every entry is live
        let keep = config(Action::Keep, delete(), delete(), &[], false);
        let plan = plan_for(am, &keep).await?;
        assert_eq!(ops(&g.repo).await?, ops_before);
        assert!(plan.listed.is_none());
        assert!([&g.old, &g.young, &g.first].into_iter().all(|id| plan.is_entry(id)));
        Ok(())
    }

    #[tokio_test]
    async fn the_mark_covers_what_the_sweep_deletes() -> TestResult {
        let g = garbage().await?;
        let am = g.repo.asset_manager();
        let later = now_between_commits().await;
        let delete = || Action::DeleteIfCreatedBefore(later);

        // only snapshots: no tree is walked
        let plan = plan_for(am, &config(delete(), Action::Keep, Action::Keep, &[], true))
            .await?;
        assert!(plan.pages.is_none() && plan.chunks.is_none());

        // only pages: the leaves are not read, so no chunk is known
        let plan = plan_for(am, &config(Action::Keep, delete(), Action::Keep, &[], true))
            .await?;
        assert!(plan.pages.as_ref().is_some_and(|pages| !pages.is_empty()));
        assert!(plan.chunks.is_none());

        // chunks: every entry is live here, so all eight chunk objects are retained,
        // with the refs of the rows that were never written
        let plan = plan_for(am, &config(Action::Keep, Action::Keep, delete(), &[], true))
            .await?;
        assert!(plan.pages.is_none());
        let chunks = plan.chunks.as_ref().expect("the leaves were read");
        assert_eq!(chunks.native.len(), u64::from(ROWS - 8) + 8);
        Ok(())
    }

    #[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
    struct Stored {
        snapshots: u64,
        pages: u64,
        chunks: u64,
        bytes: u64,
    }

    /// The keys under `dir`, relative to it.
    async fn keys(
        storage: &Arc<dyn Storage + Send + Sync>,
        dir: &str,
    ) -> TestResult<Vec<String>> {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let mut keys: Vec<String> = storage
            .list_objects(&ctx, &format!("{dir}/"))
            .await?
            .map_ok(|object| object.id)
            .try_collect()
            .await?;
        keys.sort();
        Ok(keys)
    }

    async fn stored(storage: &Arc<dyn Storage + Send + Sync>) -> TestResult<Stored> {
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let mut out = Stored::default();
        for dir in [
            SNAPSHOTS_DIR,
            NODES_DIR,
            CHUNK_REFS_DIR,
            INDEX_BASE_DIR,
            INDEX_DELTA_DIR,
            CHUNKS_DIR,
        ] {
            let listed: Vec<ListInfo<String>> = storage
                .list_objects(&ctx, &format!("{dir}/"))
                .await?
                .try_collect()
                .await?;
            let count = listed.len() as u64;
            out.bytes += listed.iter().map(|object| object.size_bytes).sum::<u64>();
            match dir {
                SNAPSHOTS_DIR => out.snapshots += count,
                CHUNKS_DIR => out.chunks += count,
                _ => out.pages += count,
            }
        }
        Ok(out)
    }

    /// Without caches: what it reads is in storage.
    fn cold_manager(storage: &Arc<dyn Storage + Send + Sync>) -> Arc<AssetManager> {
        Arc::new(AssetManager::new_no_cache(
            Arc::clone(storage),
            Settings::default(),
            SpecVersionBin::V3,
            1,
            100,
        ))
    }

    async fn collect(g: &Garbage, config: &GCConfig) -> TestResult<GCSummary> {
        Ok(garbage_collect(
            Arc::clone(g.repo.asset_manager()),
            config,
            &Default::default(),
            100,
        )
        .await?)
    }

    fn v2_id(n: u8) -> ChunkId {
        ChunkId::new([n; 12])
    }

    /// A chunk object as Icechunk 2 wrote it, at `chunks/<id>`.
    async fn put_v2_chunk(am: &AssetManager, row: u32, id: ChunkId) -> TestResult {
        am.write_chunk("/arr", &[row], id, Bytes::from(vec![9u8; 1024])).await?;
        Ok(())
    }

    /// A chunk object as Icechunk 2 wrote it, and the ref an upgrade gives it.
    async fn write_v2_chunk(
        session: &mut Session,
        am: &AssetManager,
        row: u32,
        id: ChunkId,
    ) -> TestResult {
        put_v2_chunk(am, row, id.clone()).await?;
        let payload = ChunkPayload::Ref(ChunkRef { id, offset: 0, length: 1024 });
        session.set_chunk_ref(arr(), ChunkIndices(vec![row]), Some(payload)).await?;
        Ok(())
    }

    #[tokio_test]
    async fn icechunk_2_chunks_are_swept_like_native_ones() -> TestResult {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = create_v3(&storage, &small_pages()).await?;
        let am = repo.asset_manager();

        // `a` references chunks 1 and 2, `b` replaces 2 with 3: 2 stays live through `a`
        let mut session = repo.writable_session("main").await?;
        let meta = serde_json::to_vec(&json!({
            "zarr_format": 3, "node_type": "array", "shape": [ROWS], "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": 0, "codecs": [{"name": "bytes"}], "attributes": {},
        }))?;
        let shape = ArrayShape::new([(u64::from(ROWS), ROWS)]).expect("shape");
        session.add_array(arr(), shape, None, meta.into()).await?;
        write_v2_chunk(&mut session, am, 0, v2_id(1)).await?;
        write_v2_chunk(&mut session, am, 1, v2_id(2)).await?;
        session.commit("a").execute().await?;
        let mut session = repo.writable_session("main").await?;
        write_v2_chunk(&mut session, am, 1, v2_id(3)).await?;
        session.commit("b").execute().await?;

        // referenced by nothing: an Icechunk 2 chunk, and a native chunk whose session
        // never committed
        put_v2_chunk(am, 2, v2_id(4)).await?;
        let session = repo.writable_session("main").await?;
        let coords = ChunkIndices(vec![3]);
        let orphan =
            session.get_chunk_writer(&arr(), &coords)?(Bytes::from(vec![7u8; 1024]))
                .await?;
        assert!(matches!(orphan, ChunkPayload::Native(_)));
        drop(session);
        let cutoff = now_between_commits().await;
        // referenced by nothing, and too new to delete
        put_v2_chunk(am, 2, v2_id(5)).await?;

        let flat = |ns: &[u8]| {
            let mut ids: Vec<String> = ns.iter().map(|n| v2_id(*n).to_string()).collect();
            ids.sort();
            ids
        };
        let before = keys(&storage, CHUNKS_DIR).await?;
        assert_eq!(before.len(), 6);
        let only_chunks = |dry_run| {
            config(
                Action::Keep,
                Action::Keep,
                Action::DeleteIfCreatedBefore(cutoff),
                &[],
                dry_run,
            )
        };

        // the plan knows the three referenced chunks, and none when chunks are kept
        let plan = plan_for(am, &only_chunks(true)).await?;
        let live = plan.chunks.as_ref().expect("the leaves were read");
        assert_eq!(live.v2.len(), 3);
        assert!(!live.v2.contains(&v2_id(4)));
        let pages_only = config(
            Action::Keep,
            Action::DeleteIfCreatedBefore(cutoff),
            Action::Keep,
            &[],
            true,
        );
        assert!(plan_for(am, &pages_only).await?.chunks.is_none());

        let dry =
            garbage_collect(Arc::clone(am), &only_chunks(true), &Default::default(), 100)
                .await?;
        assert_eq!((dry.chunks_deleted, dry.bytes_deleted), (2, 2048));
        assert_eq!(keys(&storage, CHUNKS_DIR).await?, before);

        let summary = garbage_collect(
            Arc::clone(am),
            &only_chunks(false),
            &Default::default(),
            100,
        )
        .await?;
        assert_eq!((summary.chunks_deleted, summary.bytes_deleted), (2, 2048));
        assert_eq!(keys(&storage, CHUNKS_DIR).await?, flat(&[1, 2, 3, 5]));

        // nothing left to delete before the cutoff
        let again = garbage_collect(
            Arc::clone(am),
            &only_chunks(false),
            &Default::default(),
            100,
        )
        .await?;
        assert_eq!(again.chunks_deleted, 0);
        Ok(())
    }

    #[tokio_test]
    async fn garbage_is_deleted_and_live_objects_stay() -> TestResult {
        let g = garbage().await?;
        let before = stored(&g.storage).await?;
        assert_eq!((before.snapshots, before.chunks), (6, 8));
        assert!(before.pages > 0);

        // a dry run reports what the real run deletes, and deletes nothing
        let dry = collect(&g, &delete_all(g.cutoff, true)).await?;
        assert_eq!(stored(&g.storage).await?, before);
        assert_eq!(entry_ids(&g.repo).await?.len(), 6);

        // only `old` is unreachable and old: its snapshot, the pages only it reaches
        // and the chunk it wrote
        let summary = collect(&g, &delete_all(g.cutoff, false)).await?;
        assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (1, 1));
        assert!(summary.pages_deleted >= 1);
        assert_eq!(
            (
                dry.snapshots_deleted,
                dry.pages_deleted,
                dry.chunks_deleted,
                dry.bytes_deleted
            ),
            (
                summary.snapshots_deleted,
                summary.pages_deleted,
                summary.chunks_deleted,
                summary.bytes_deleted
            )
        );
        assert_eq!(
            (
                summary.manifests_deleted,
                summary.attributes_deleted,
                summary.transaction_logs_deleted,
                summary.objects_failed_to_delete
            ),
            (0, 0, 0, 0)
        );
        assert!(summary.skipped_phases.is_empty());
        let after = stored(&g.storage).await?;
        assert_eq!((after.snapshots, after.chunks), (5, 7));
        assert_eq!(after.pages, before.pages - summary.pages_deleted);
        assert_eq!(after.bytes, before.bytes - summary.bytes_deleted);

        // once everything is old, storage holds exactly what the refs reach
        let later = now_between_commits().await;
        let summary = collect(&g, &delete_all(later, false)).await?;
        assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (2, 2));
        let left = stored(&g.storage).await?;
        let limits = MarkLimits { pages_in_flight: 8, snapshots_in_flight: 2 };
        let live = vec![g.first.clone(), g.a.clone(), g.b.clone()];
        let marked = mark(&cold_manager(&g.storage), live, true, limits).await?;
        assert_eq!(left.snapshots, 3);
        assert_eq!(left.pages, marked.pages.len() as u64);
        // rows 0..4 of `a`, and row 3 of `b`
        assert_eq!(left.chunks, 5);

        // nothing more to delete
        let again = collect(&g, &delete_all(now_between_commits().await, false)).await?;
        assert_eq!(
            (again.snapshots_deleted, again.pages_deleted, again.chunks_deleted),
            (0, 0, 0)
        );
        Ok(())
    }

    #[tokio_test]
    async fn a_stale_recent_doesnt_make_gc_delete_newer_commits() -> TestResult {
        let g = garbage().await?;
        let stale = recent_bytes(g.storage.as_ref()).await?;
        let newest = commit_chunk(&g.repo, "main", 5).await?;
        put_recent(g.storage.as_ref(), stale).await?;
        let recent = Repository::open(Arc::clone(&g.storage))
            .freshness(Freshness::Recent)
            .execute()
            .await?;
        assert_eq!(recent.lookup_branch("main").await?, g.b);

        // everything unreachable is old enough to go; not through `ops::gc`, whose
        // checks read the current version first
        let future = Utc::now() + chrono::Duration::hours(1);
        let config = delete_all(future, false);
        super::garbage_collect(
            recent.asset_manager(),
            &config,
            &Default::default(),
            None,
        )
        .await?;

        let left = stored(&g.storage).await?;
        let limits = MarkLimits { pages_in_flight: 8, snapshots_in_flight: 2 };
        let live = vec![g.first.clone(), g.a.clone(), g.b.clone(), newest.clone()];
        let marked = mark(&cold_manager(&g.storage), live, true, limits).await?;
        assert_eq!(left.snapshots, 4);
        assert_eq!(left.pages, marked.pages.len() as u64);
        // rows 0..4 of `a`, row 3 of `b` and row 5 of `newest`
        assert_eq!(left.chunks, 6);

        let current = Repository::open(Arc::clone(&g.storage)).execute().await?;
        assert_eq!(current.lookup_branch("main").await?, newest);
        let session =
            current.readonly_session(&VersionInfo::BranchTipRef("main".into())).await?;
        let reader = session
            .get_chunk_reader(&arr(), &ChunkIndices(vec![5]), &ByteRange::ALL)
            .await?;
        assert_eq!(get_chunk(reader).await?, Some(Bytes::from(vec![7u8; 1024])));
        Ok(())
    }

    #[tokio_test]
    async fn failed_snapshot_deletes_skip_pages_and_chunks() -> TestResult {
        let g = garbage().await?;
        let before = stored(&g.storage).await?;
        let later = now_between_commits().await;
        let (flaky, _) = wrapped_asset_manager(
            &g.repo,
            &g.storage,
            Some(SNAPSHOTS_DIR),
            FailMode::Always,
        );
        let config = delete_all(later, false).with_delete_backoff(DeleteBackoff {
            base: Duration::from_millis(10),
            cap: Duration::from_millis(40),
        });

        let summary = garbage_collect(flaky, &config, &Default::default(), 100).await?;
        assert_eq!(summary.snapshots_deleted, 0);
        assert_eq!(summary.objects_failed_to_delete, 3);
        assert_eq!(summary.skipped_phases, ["pages", "chunks"]);
        assert_eq!((summary.pages_deleted, summary.chunks_deleted), (0, 0));
        assert_eq!(stored(&g.storage).await?, before);
        // the entries are gone all the same
        assert_eq!(entry_ids(&g.repo).await?.len(), 3);

        // the next run deletes the objects
        let summary = collect(&g, &delete_all(later, false)).await?;
        assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (3, 3));
        assert!(summary.pages_deleted >= 1 && summary.skipped_phases.is_empty());
        Ok(())
    }

    const TIMEOUT: Duration = Duration::from_millis(500);

    fn timed_out_changing_nothing() -> GCSummary {
        GCSummary {
            timed_out_phase: Some(GCRunPhase::FindRetained),
            ..GCSummary::default()
        }
    }

    #[tokio_test]
    async fn timeout_while_finding_live_objects_deletes_nothing() -> TestResult {
        let g = garbage().await?;
        let before = stored(&g.storage).await?;
        let later = now_between_commits().await;
        // the gate stays closed, so the snapshot listing never returns
        let (am, _) =
            wrapped_asset_manager(&g.repo, &g.storage, None, FailMode::GatedListings);
        let config = delete_all(later, false).with_timeout(Some(TIMEOUT));
        let summary = garbage_collect(am, &config, &Default::default(), 100).await?;
        assert_eq!(summary, timed_out_changing_nothing());
        assert_eq!(stored(&g.storage).await?, before);
        assert_eq!(entry_ids(&g.repo).await?.len(), 6);
        Ok(())
    }

    /// The snapshot batch is held in flight past the deadline. It still counts, pages
    /// and chunks stay, and a rerun deletes them.
    #[tokio_test]
    async fn timeout_between_phases_keeps_progress_and_a_rerun_finishes() -> TestResult {
        let g = garbage().await?;
        let before = stored(&g.storage).await?;
        let later = now_between_commits().await;
        let (am, flaky) =
            wrapped_asset_manager(&g.repo, &g.storage, None, FailMode::Gated);
        let config = delete_all(later, false).with_timeout(Some(TIMEOUT));

        let started = std::time::Instant::now();
        let run = tokio::spawn(async move {
            garbage_collect(am, &config, &Default::default(), 100).await
        });
        while flaky.running_deletes() == 0 {
            assert!(!run.is_finished(), "GC sent no delete before the deadline");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(TIMEOUT.saturating_sub(started.elapsed())).await;
        flaky.gate.add_permits(100);
        let summary = run.await??;

        assert_eq!(summary.timed_out_phase, Some(GCRunPhase::Pages));
        assert_eq!(summary.snapshots_deleted, 3);
        assert_eq!((summary.pages_deleted, summary.chunks_deleted), (0, 0));
        let after = stored(&g.storage).await?;
        assert_eq!((after.pages, after.chunks), (before.pages, before.chunks));

        let summary = collect(&g, &delete_all(later, false)).await?;
        assert_eq!(summary.timed_out_phase, None);
        assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (0, 3));
        assert!(summary.pages_deleted >= 1);
        Ok(())
    }

    /// The deadline passes while GC is about to retry a lost repo info write.
    #[tokio_test]
    async fn timeout_while_retrying_the_repo_info_write_changes_nothing() -> TestResult {
        let g = garbage().await?;
        let later = now_between_commits().await;
        let before = entry_ids(&g.repo).await?;
        let made = Arc::new(Mutex::new(Vec::new()));
        let rival_repo =
            Arc::new(Repository::open(Arc::clone(&g.storage)).execute().await?);
        let commit = rival_commits(rival_repo, Arc::clone(&made));
        let rival: Rival = Box::new(move || {
            let committed = commit();
            Box::pin(async move {
                committed.await;
                // GC's deadline started before the rival ran
                tokio::time::sleep(TIMEOUT).await;
            })
        });
        let (am, wrapper) = rival_asset_manager(&g.repo, &g.storage, 1, rival);
        let config = delete_all(later, false).with_timeout(Some(TIMEOUT));

        let summary =
            garbage_collect(am, &config, &fast_repo_update_retries(3), 100).await?;

        assert_eq!(summary, timed_out_changing_nothing());
        assert_eq!(wrapper.repo_info_writes.load(Ordering::SeqCst), 1);
        let mut expected = before;
        expected.extend(made.lock().expect("poison lock").iter().cloned());
        assert_eq!(expected.len(), 7);
        let current = Repository::open(Arc::clone(&g.storage)).execute().await?;
        assert_eq!(entry_ids(&current).await?, expected);
        Ok(())
    }

    /// A commit that beats GC's repo info write is kept without starting over, and GC
    /// gives up after `max_tries` lost writes.
    #[tokio_test]
    async fn gc_retries_a_lost_repo_info_write_as_configured() -> TestResult {
        for (rival_wins, max_tries) in [(1, 3), (usize::MAX, 3)] {
            let g = garbage().await?;
            let later = now_between_commits().await;
            let made = Arc::new(Mutex::new(Vec::new()));
            let rival_repo =
                Arc::new(Repository::open(Arc::clone(&g.storage)).execute().await?);
            let (am, wrapper) = rival_asset_manager(
                &g.repo,
                &g.storage,
                rival_wins,
                rival_commits(rival_repo, Arc::clone(&made)),
            );
            let res = garbage_collect(
                am,
                &delete_all(later, false),
                &fast_repo_update_retries(max_tries),
                100,
            )
            .await;
            assert_eq!(wrapper.listings_of(SNAPSHOTS_DIR), 1, "GC started over");
            let writes = wrapper.repo_info_writes.load(Ordering::SeqCst);
            let current = Repository::open(Arc::clone(&g.storage)).execute().await?;
            let entries = entry_ids(&current).await?;
            if rival_wins == 1 {
                assert_eq!(res?.snapshots_deleted, 3);
                assert_eq!(writes, 2);
                let rival_snap = made.lock().expect("poison lock")[0].clone();
                let kept: HashSet<SnapshotId> =
                    [g.first, g.a, g.b, rival_snap].into_iter().collect();
                assert_eq!(entries, kept);
            } else {
                assert!(
                    matches!(
                        &res,
                        Err(GCError::Repository(RepositoryError {
                            kind: RepositoryErrorKind::RepoUpdateAttemptsLimit(3),
                            ..
                        }))
                    ),
                    "{res:?}"
                );
                assert_eq!(writes, 3);
                assert_eq!(entries.len(), 6 + 3);
            }
        }
        Ok(())
    }

    /// A slow repo info write outlasts the deadline. It landed, so GC says that it
    /// stopped before the next step, also when the store reported the write failed.
    #[tokio_test]
    async fn a_repo_info_write_that_lands_after_the_deadline_is_a_change() -> TestResult {
        for reports_failure in [false, true] {
            let g = garbage().await?;
            let before = stored(&g.storage).await?;
            let later = now_between_commits().await;
            let slow = Arc::new(SlowRootWrite {
                reports_failure: AtomicBool::new(reports_failure),
            });
            let am = AssetManager::new_no_cache(
                InterceptingStorage::new(Arc::clone(&g.storage), slow),
                g.repo.storage_settings().clone(),
                SpecVersionBin::V3,
                1,
                100,
            )
            .with_ic3_config(small_pages());
            let config = delete_all(later, false).with_timeout(Some(TIMEOUT));
            let summary =
                garbage_collect(Arc::new(am), &config, &fast_repo_update_retries(3), 100)
                    .await?;
            assert_eq!(
                summary,
                GCSummary {
                    timed_out_phase: Some(GCRunPhase::Snapshots),
                    ..GCSummary::default()
                }
            );
            assert_eq!(stored(&g.storage).await?, before);
            let current = Repository::open(Arc::clone(&g.storage)).execute().await?;
            let left: HashSet<SnapshotId> = [g.first, g.a, g.b].into();
            assert_eq!(entry_ids(&current).await?, left);
        }
        Ok(())
    }

    /// Repo info writes land, then take `TIMEOUT` to answer.
    #[derive(Debug)]
    struct SlowRootWrite {
        /// Whether the next answer is a failure.
        reports_failure: AtomicBool,
    }

    #[async_trait::async_trait]
    impl Intercept for SlowRootWrite {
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
            let written = backend
                .put_object_conditional(
                    ctx,
                    path,
                    bytes,
                    content_type,
                    metadata,
                    condition,
                )
                .await?;
            if path.starts_with(CATALOG_ROOTS_DIR) {
                tokio::time::sleep(TIMEOUT).await;
                if self.reports_failure.swap(false, Ordering::SeqCst) {
                    return Err(StorageError::capture(StorageErrorKind::Other(
                        "the answer was lost".to_string(),
                    )));
                }
            }
            Ok(written)
        }
    }

    #[tokio_test]
    async fn failed_page_deletes_skip_chunks() -> TestResult {
        let g = garbage().await?;
        let later = now_between_commits().await;
        let (flaky, _) = wrapped_asset_manager(
            &g.repo,
            &g.storage,
            Some(CHUNK_REFS_DIR),
            FailMode::Always,
        );
        let config = delete_all(later, false).with_delete_backoff(DeleteBackoff {
            base: Duration::from_millis(10),
            cap: Duration::from_millis(40),
        });

        let summary = garbage_collect(flaky, &config, &Default::default(), 100).await?;
        assert_eq!(summary.snapshots_deleted, 3);
        assert!(summary.objects_failed_to_delete >= 1);
        assert_eq!(summary.skipped_phases, ["chunks"]);
        assert_eq!(summary.chunks_deleted, 0);
        assert_eq!(stored(&g.storage).await?.chunks, 8);
        Ok(())
    }

    #[tokio_test]
    async fn only_canonical_keys_are_candidates() -> TestResult {
        let g = garbage().await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let page = keys(&g.storage, CHUNK_REFS_DIR).await?.remove(0);
        let chunk = keys(&g.storage, CHUNKS_DIR).await?.remove(0);
        let name = |key: &str| key.rsplit('/').next().expect("a name").to_string();
        // right names at the wrong keys, and names that are not ids
        let strays = [
            format!("{SNAPSHOTS_DIR}/{}", g.old),
            format!("{SNAPSHOTS_DIR}/zz/zz/{}", g.old),
            format!("{CHUNK_REFS_DIR}/{}", name(&page)),
            format!("{NODES_DIR}/ab/cd/not-a-page"),
            format!("{CHUNKS_DIR}/{}", name(&chunk)),
            format!("{CHUNKS_DIR}/zz/zz/{}", name(&chunk)),
            format!("{CHUNKS_DIR}/ab/cd/not-a-chunk"),
        ];
        for key in &strays {
            g.storage
                .put_object(
                    &ctx,
                    key,
                    Bytes::from_static(b"stray"),
                    None,
                    Vec::new(),
                    WriteHint::NewObject,
                )
                .await?;
        }
        let catalog = keys(&g.storage, "catalog").await?;

        let summary =
            collect(&g, &delete_all(now_between_commits().await, false)).await?;
        assert_eq!((summary.snapshots_deleted, summary.chunks_deleted), (3, 3));
        for key in &strays {
            let (dir, rest) = key.split_once('/').expect("a directory");
            assert!(keys(&g.storage, dir).await?.contains(&rest.to_string()), "{key}");
        }
        // nothing under `catalog/` is deleted
        let catalog_after = keys(&g.storage, "catalog").await?;
        assert!(catalog.iter().all(|key| catalog_after.contains(key)));
        Ok(())
    }

    #[tokio_test]
    async fn each_phase_deletes_by_its_own_cutoff() -> TestResult {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let repo = create_v3(&storage, &small_pages()).await?;
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let before = stored(&storage).await?;
        // a snapshot, a page and a chunk that nothing references, at three times with
        // a cutoff after each
        let mut strays = Vec::new();
        let mut cutoffs = Vec::new();
        for seq in 0..3 {
            let time = [
                snapshot_path(&SnapshotId::random()),
                fanout_path(NODES_DIR, &PageId::random().to_string()),
                fanout_path(CHUNKS_DIR, &chunk_name(&WriterId::random(), seq)),
            ];
            for key in &time {
                storage
                    .put_object(
                        &ctx,
                        key,
                        Bytes::from_static(b"stray"),
                        None,
                        Vec::new(),
                        WriteHint::NewObject,
                    )
                    .await?;
            }
            strays.push(time);
            cutoffs.push(now_between_commits().await);
        }
        let at = |i: usize| Action::DeleteIfCreatedBefore(cutoffs[i]);

        let summary = garbage_collect(
            Arc::clone(repo.asset_manager()),
            &config(at(0), at(1), at(2), &[], false),
            &Default::default(),
            100,
        )
        .await?;
        assert_eq!(
            (summary.snapshots_deleted, summary.pages_deleted, summary.chunks_deleted),
            (1, 2, 3)
        );
        let after = stored(&storage).await?;
        assert_eq!(
            (after.snapshots, after.pages, after.chunks),
            (before.snapshots + 2, before.pages + 1, before.chunks)
        );
        // the snapshots of time 0, the pages of times 0 and 1, every chunk
        for (time, keys_at) in strays.iter().enumerate() {
            for (kind, key) in keys_at.iter().enumerate() {
                let (dir, rest) = key.split_once('/').expect("a directory");
                let stays = time > kind;
                assert_eq!(
                    keys(&storage, dir).await?.contains(&rest.to_string()),
                    stays,
                    "{key}"
                );
            }
        }
        Ok(())
    }

    #[tokio_test]
    async fn kept_snapshots_keep_everything_they_reach() -> TestResult {
        let g = garbage().await?;
        // a page and a chunk that no entry reaches
        let settings = Settings::default();
        let ctx = StorageContext::unattributed(&settings);
        let stray_page = fanout_path(NODES_DIR, &PageId::random().to_string());
        let stray_chunk = fanout_path(CHUNKS_DIR, &chunk_name(&WriterId::random(), 0));
        for key in [&stray_page, &stray_chunk] {
            g.storage
                .put_object(
                    &ctx,
                    key,
                    Bytes::from_static(b"stray"),
                    None,
                    Vec::new(),
                    WriteHint::NewObject,
                )
                .await?;
        }
        let before = stored(&g.storage).await?;
        let later = now_between_commits().await;
        let delete = || Action::DeleteIfCreatedBefore(later);
        let ops_before = ops(&g.repo).await?;
        let summary =
            collect(&g, &config(Action::Keep, delete(), delete(), &[], false)).await?;
        // every entry is live, the unreachable ones too
        assert_eq!(summary.snapshots_deleted, 0);
        assert_eq!((summary.pages_deleted, summary.chunks_deleted), (1, 1));
        assert!(summary.skipped_phases.is_empty());
        let after = stored(&g.storage).await?;
        assert_eq!(
            (after.snapshots, after.pages, after.chunks),
            (before.snapshots, before.pages - 1, before.chunks - 1)
        );
        for key in [&stray_page, &stray_chunk] {
            let (dir, rest) = key.split_once('/').expect("a directory");
            assert!(!keys(&g.storage, dir).await?.contains(&rest.to_string()), "{key}");
        }
        assert_eq!(ops(&g.repo).await?, ops_before);
        let limits = MarkLimits { pages_in_flight: 8, snapshots_in_flight: 2 };
        let all: Vec<SnapshotId> = entry_ids(&g.repo).await?.into_iter().collect();
        let marked = mark(&cold_manager(&g.storage), all, true, limits).await?;
        assert_eq!(after.pages, marked.pages.len() as u64);
        Ok(())
    }

    #[tokio_test]
    async fn pages_in_flight_fit_the_memory_limits() -> TestResult {
        let storage: Arc<dyn Storage + Send + Sync> = new_in_memory_storage().await?;
        let manager = |decoded_cap_bytes: u64| {
            AssetManager::new_no_cache(
                Arc::clone(&storage),
                Settings::default(),
                SpecVersionBin::V3,
                1,
                100,
            )
            .with_ic3_config(Ic3Config {
                decoded_cap_bytes: Some(decoded_cap_bytes),
                ..Ic3Config::default()
            })
        };
        let limits_with = |cap: u64, fetches: u16, compressed: usize, decoded: usize| {
            let config = GCConfig::new(
                HashSet::new(),
                Action::Keep,
                Action::Keep,
                Action::Keep,
                Action::Keep,
                Action::Keep,
                Action::Keep,
                NonZeroU16::new(7).unwrap(),
                NonZeroUsize::new(compressed).unwrap(),
                NonZeroUsize::new(decoded).unwrap(),
                NonZeroU16::new(fetches).unwrap(),
                NonZeroU16::new(10).unwrap(),
                NonZeroU16::new(50).unwrap(),
                None,
                true,
            );
            let limits = mark_limits(&manager(cap), &config);
            (limits.pages_in_flight, limits.snapshots_in_flight)
        };
        let limits = |fetches, compressed, decoded| {
            limits_with(16 << 20, fetches, compressed, decoded)
        };
        // the fetch limit, then each memory limit over the largest decoded page
        assert_eq!(limits(10, 1 << 30, 4 << 30), (10, 7));
        assert_eq!(limits(100, 512 << 20, 4 << 30), (32, 7));
        assert_eq!(limits(100, 4 << 30, 64 << 20), (4, 7));
        // never less than one
        assert_eq!(limits(100, 1 << 20, 1 << 20), (1, 7));
        // reads accept pages up to 16 MiB whatever smaller cap writers use
        assert_eq!(limits_with(1 << 20, 100, 512 << 20, 4 << 30), (32, 7));
        assert_eq!(limits_with(1 << 20, 100, 4 << 30, 64 << 20), (4, 7));
        // a larger cap is used as configured
        assert_eq!(limits_with(32 << 20, 100, 512 << 20, 4 << 30), (16, 7));
        Ok(())
    }
}
