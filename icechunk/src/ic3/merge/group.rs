//! Batch merges a group at a time: the members of a group changed no overlapping
//! paths. Every member is classified against the group's starting snapshot, and the
//! plain ones are applied together into one snapshot.

use std::sync::Arc;

use icechunk_types::ICResultExt as _;

use super::{
    Finish, SessionResultExt as _, Snapshots,
    chunks::{self, RefsBatcher},
    indexes::{self, IndexMerge},
    nodes::{self, Classified, Planned, RefsJob},
    path_set::PathSet,
    write_merged,
};
use crate::{
    RepositoryConfig,
    asset_manager::AssetManager,
    format::{
        Path, SnapshotId,
        manifest::ChunkPayload,
        snapshot::SnapshotProperties,
        v3::{
            ids::CommitStamp, keys::path_from_node_key, page::IndexDefData,
            record::NodeRecord,
        },
    },
    ic3::{
        V3ResultExt as _,
        cow::LeafRun,
        diff::Changed,
        index::ensure_indexes_supported,
        invalid,
        snapshot::{SnapshotV3, TreeSel},
        tree::{AbortOnDrop, TreeReader},
    },
    repository::RepositoryResult,
};

pub(crate) use super::chunks::reuse_threshold;

/// Spawned tasks run at once.
pub(crate) const BATCH_TASKS: usize = 16;
/// Node changes at which a group closes.
pub(crate) const GROUP_MAX_CHANGES: usize = 1_000_000;

/// Runs `task` in a spawned task, aborted when the returned future is dropped.
pub(crate) async fn spawned<T: Send + 'static>(
    task: impl Future<Output = RepositoryResult<T>> + Send + 'static,
) -> RepositoryResult<T> {
    let mut handle = AbortOnDrop(crate::rt::spawn(task));
    (&mut handle.0).await.capture()?
}

/// A source with its node changes since the base.
#[derive(Debug)]
pub(crate) struct Member {
    /// Its position in the batch.
    pub index: usize,
    pub source: Arc<SnapshotV3>,
    /// In key order; moved into the member's plans by [`plain_plans`].
    pub changes: Vec<Changed<NodeRecord>>,
    /// The paths of `changes`.
    pub paths: Vec<Path>,
    /// Whether its index definitions differ from the base's.
    pub changes_indexes: bool,
}

/// The member of a source, in a spawned task.
pub(crate) async fn member(
    am: Arc<AssetManager>,
    base: Arc<SnapshotV3>,
    index: usize,
    source: Arc<SnapshotV3>,
) -> RepositoryResult<Member> {
    let changes = nodes::source_diff(&am, &base, &source).await?;
    // from node keys: the normal form `PathSet` compares
    let paths = changes
        .iter()
        .map(|c| path_from_node_key(&c.key).or_repo())
        .collect::<RepositoryResult<_>>()?;
    let changes_indexes = index_defs(&base).ne(index_defs(&source));
    Ok(Member { index, source, changes, paths, changes_indexes })
}

fn index_defs(snap: &SnapshotV3) -> impl Iterator<Item = &IndexDefData> {
    snap.data.indexes.iter().map(|i| &i.def)
}

/// Sources merged in one pass: no changed path of a member equals, is above or is
/// below a changed path of another.
#[derive(Debug, Default)]
pub(crate) struct Group {
    pub members: Vec<Member>,
    paths: PathSet,
    /// The members' node changes.
    changes: usize,
    /// Whether a member changes index definitions.
    indexes: bool,
}

impl Group {
    pub(crate) fn push(&mut self, m: Member) {
        self.paths.extend(&m.paths);
        self.changes = self.changes.saturating_add(m.changes.len());
        self.indexes |= m.changes_indexes;
        self.members.push(m);
    }

    /// The members, in batch order; the group is empty after.
    pub(crate) fn take(&mut self) -> Vec<Member> {
        self.paths.clear();
        self.changes = 0;
        self.indexes = false;
        std::mem::take(&mut self.members)
    }
}

/// Whether `member` starts a new group after `group`.
pub(crate) fn closes(group: &Group, member: &Member) -> bool {
    !group.members.is_empty()
        && (member.changes_indexes
            || group.indexes
            || group.paths.overlaps(&member.paths)
            || group.changes.saturating_add(member.changes.len()) > GROUP_MAX_CHANGES)
}

/// A plain member's plans and its leaf runs.
#[derive(Debug)]
pub(crate) struct Plans {
    planned: Vec<Planned>,
    /// Walked; `None` when the target holds a key in a run's range.
    runs: Option<Vec<LeafRun<ChunkPayload>>>,
}

/// A member's plans against `target`; `None` when it has a conflict, a move
/// conflict, a three-way refs job or an index merge that isn't empty. Its leaf runs
/// keep leaves storing at least `min_stored` bytes by id.
pub(crate) async fn plain_plans(
    am: Arc<AssetManager>,
    base: Arc<SnapshotV3>,
    target: Arc<SnapshotV3>,
    mut member: Member,
    min_stored: u64,
) -> RepositoryResult<(Member, Option<Plans>)> {
    let IndexMerge { ops, adopted, aliases } =
        indexes::merge_index_defs(&base, &target, &member.source)?;
    if !(ops.is_empty() && adopted.is_empty() && aliases.is_empty()) {
        return Ok((member, None));
    }
    let changes = std::mem::take(&mut member.changes);
    let triples = nodes::with_target(&am, &target, changes).await?;
    // before `classify`, which rewrites triples
    let created = chunks::created_in_tree(&base, &triples);
    let snaps =
        Snapshots { am: &am, base: &base, target: &target, source: &member.source };
    let Classified { mut planned, conflicts, moves, .. } =
        nodes::classify(&snaps, triples).await?;
    let plain = conflicts.is_empty()
        && moves.is_empty()
        && planned.iter().all(|plan| plan.job != RefsJob::ThreeWay);
    if !plain {
        return Ok((member, None));
    }
    nodes::check_refs_kept(&planned)?;
    let ranges = chunks::plan_runs(&created, &mut planned);
    let in_target = TreeReader::new(Arc::clone(&am), &target);
    let mut occupied = false;
    for (lo, hi) in &ranges {
        if in_target.count(TreeSel::ChunkRefs, lo, Some(hi)).await? > 0 {
            occupied = true;
            break;
        }
    }
    let runs = match occupied {
        true => None,
        false => Some(chunks::walk_runs(&am, &member.source, ranges, min_stored).await?),
    };
    Ok((member, Some(Plans { planned, runs })))
}

pub(crate) struct ApplyRequest<'a> {
    pub am: &'a Arc<AssetManager>,
    pub config: &'a RepositoryConfig,
    pub base: &'a SnapshotV3,
    /// The snapshot the members' plans were made against: [`plain_plans`] checked
    /// their run ranges against it.
    pub target: &'a SnapshotV3,
    /// The snapshot the result follows in history; its `parent_id`.
    pub parent: &'a SnapshotId,
    pub message: &'a str,
    pub properties: SnapshotProperties,
}

#[derive(Debug)]
pub(crate) struct Applied {
    /// `None` when no member was applied.
    pub snapshot: Option<Arc<SnapshotV3>>,
    /// The sources of the members applied, in batch order.
    pub applied: Vec<SnapshotId>,
    /// Members left to the one-at-a-time merge: the target holds a key in a range of
    /// their runs, or an earlier member writes a chunk-refs key range they write.
    pub left: Vec<Member>,
}

/// Whether two lists of key ranges `[lo, hi)` meet.
fn meet(a: &[(Vec<u8>, Vec<u8>)], b: &[(Vec<u8>, Vec<u8>)]) -> bool {
    a.iter().any(|(lo, hi)| b.iter().any(|(l, h)| lo < h && l < hi))
}

/// One snapshot with the plans of every member applied to `target`, which must be the
/// snapshot the plans were made against, but those of the members left (see
/// [`Applied::left`]). An error may come from any member's pages: the members share
/// one chunk-refs apply.
pub(crate) async fn apply(
    req: ApplyRequest<'_>,
    plans: Vec<(Member, Plans)>,
) -> RepositoryResult<Applied> {
    let ApplyRequest { am, config, base, target, parent, message, properties } = req;
    [base, target]
        .into_iter()
        .chain(plans.iter().map(|(m, _)| m.source.as_ref()))
        .try_for_each(ensure_indexes_supported)
        .or_repository()?;
    let top = plans
        .iter()
        .map(|(m, _)| m.source.data.generation)
        .fold(target.data.generation, u64::max);
    let generation =
        top.checked_add(1).ok_or_else(|| invalid("snapshot generation overflow"))?;
    let stamp = CommitStamp::random(top).or_repo()?;

    let mut batcher = RefsBatcher::new(Arc::clone(am), config, target)?;
    let max_bytes = config.ic3().in_record_refs_max_bytes();
    let mut taken: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut applied = Vec::new();
    let mut left = Vec::new();
    let mut muts = Vec::new();
    for (member, Plans { planned, runs }) in plans {
        let Some(runs) = runs else {
            left.push(member);
            continue;
        };
        let written: Vec<(Vec<u8>, Vec<u8>)> = runs
            .iter()
            .map(|run| (run.lo.clone(), run.hi.clone()))
            .chain(chunks::job_ranges(&planned))
            .collect();
        if meet(&written, &taken) {
            left.push(member);
            continue;
        }
        chunks::push_runs(&mut batcher, runs).await?;
        let snaps = Snapshots { am, base, target, source: &member.source };
        let done =
            chunks::run_plain_jobs(&snaps, &mut batcher, max_bytes, stamp, planned)
                .await?;
        muts.extend(nodes::node_mutations(done));
        taken.extend(written);
        applied.push(member.source.id().clone());
    }
    if applied.is_empty() {
        return Ok(Applied { snapshot: None, applied, left });
    }

    let chunk_refs = batcher.finish().await?;
    muts.sort_by(|a, b| a.key().cmp(b.key()));
    if let Some(w) = muts.windows(2).find(|w| w[0].key() == w[1].key()) {
        return Err(invalid(format!(
            "two node mutations of {:?} in a group",
            w[0].key()
        )));
    }
    let index_merge =
        IndexMerge { ops: Vec::new(), adopted: Vec::new(), aliases: Vec::new() };
    let snapshot = write_merged(Finish {
        am,
        config,
        target,
        parent,
        generation,
        stamp,
        chunk_refs,
        muts,
        index_merge: &index_merge,
        message,
        properties,
    })
    .await?;
    Ok(Applied { snapshot: Some(snapshot), applied, left })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use bytes::Bytes;

    use super::*;
    use crate::{
        Repository,
        config::Ic3Config,
        format::{
            ChunkIndices, format_constants::SpecVersionBin, snapshot::ArrayShape,
            v3::page::SnapshotData,
        },
        ic3::{logical, merge::batch::SkipConflicting, test_utils::walk_tree},
        new_in_memory_storage,
    };

    /// A member changing `paths`.
    fn member(paths: &[&str], changes_indexes: bool) -> Member {
        let source = Arc::new(SnapshotV3::new(SnapshotV3::initial()).expect("snapshot"));
        let paths: Vec<Path> =
            paths.iter().map(|p| Path::new(p).expect("path")).collect();
        let changes = paths
            .iter()
            .map(|_| Changed { key: Vec::new(), old: None, new: None })
            .collect();
        Member { index: 0, source, changes, paths, changes_indexes }
    }

    fn group(members: Vec<Member>) -> Group {
        let mut group = Group::default();
        members.into_iter().for_each(|m| group.push(m));
        group
    }

    #[test]
    fn an_empty_group_takes_any_member() {
        let g = Group::default();
        assert!(!closes(&g, &member(&["/a"], false)));
        assert!(!closes(&g, &member(&["/a"], true)));
    }

    #[test]
    fn overlapping_paths_close_the_group() {
        let g = group(vec![member(&["/a/b"], false), member(&["/c"], false)]);
        assert!(!closes(&g, &member(&["/a/c", "/d"], false)));
        assert!(closes(&g, &member(&["/d", "/a/b"], false)));
        assert!(closes(&g, &member(&["/a"], false)));
        assert!(closes(&g, &member(&["/c/x/y"], false)));
    }

    #[test]
    fn an_index_change_is_a_group_of_its_own() {
        let plain = group(vec![member(&["/a"], false)]);
        assert!(closes(&plain, &member(&["/b"], true)));
        let indexes = group(vec![member(&["/a"], true)]);
        assert!(closes(&indexes, &member(&["/b"], false)));
    }

    #[test]
    fn a_group_closes_at_the_change_cap() {
        let mut g = group(vec![member(&["/a"], false)]);
        g.changes = GROUP_MAX_CHANGES - 2;
        let two = member(&["/b", "/c"], false);
        assert!(!closes(&g, &two));
        g.changes += 1;
        assert!(closes(&g, &two));
    }

    #[test]
    fn take_empties_the_group() {
        let mut g = group(vec![member(&["/a"], true), member(&["/b"], false)]);
        let taken: Vec<Vec<Path>> = g.take().into_iter().map(|m| m.paths).collect();
        assert_eq!(
            taken,
            [vec![Path::new("/a").unwrap()], vec![Path::new("/b").unwrap()]]
        );
        assert!(g.members.is_empty());
        assert_eq!((g.paths.len(), g.changes, g.indexes), (0, 0, false));
        assert!(!closes(&g, &member(&["/a"], false)));
    }

    const ROWS: u32 = 300;

    /// A repository whose `main` is `m` (the root group) then `d` (`/a`, with `ROWS`
    /// in-tree refs).
    async fn with_array()
    -> Result<(Repository, SnapshotId, SnapshotId), Box<dyn std::error::Error>> {
        let repo = Repository::create(new_in_memory_storage().await?)
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let mut s = repo.writable_session("main").await?;
        let group = br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#;
        s.add_group(Path::root(), Bytes::from_static(group)).await?;
        let m = s.commit("m").execute().await?;
        let array = format!(
            r#"{{"zarr_format":3,"node_type":"array","shape":[{ROWS}],"data_type":"int32",
            "chunk_grid":{{"name":"regular","configuration":{{"chunk_shape":[1]}}}},
            "chunk_key_encoding":{{"name":"default","configuration":{{"separator":"/"}}}},
            "fill_value":0,"codecs":[{{"name":"bytes"}}],"attributes":{{}}}}"#
        );
        let mut s = repo.writable_session("main").await?;
        let shape = ArrayShape::new([(u64::from(ROWS), ROWS)]).ok_or("shape")?;
        s.add_array(Path::new("/a")?, shape, None, Bytes::from(array)).await?;
        for i in 0..ROWS {
            s.set_chunk_ref(Path::new("/a")?, ChunkIndices(vec![i]), Some(inline(i)))
                .await?;
        }
        let d = s.commit("d").execute().await?;
        Ok((repo, m, d))
    }

    fn inline(i: u32) -> ChunkPayload {
        ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()))
    }

    /// The member of `source` at `index` and its plans against `target`, which must be
    /// plain.
    async fn plain(
        repo: &Repository,
        base: &Arc<SnapshotV3>,
        target: &Arc<SnapshotV3>,
        index: usize,
        source: &Arc<SnapshotV3>,
    ) -> RepositoryResult<(Member, Plans)> {
        let am = repo.asset_manager();
        let m =
            super::member(Arc::clone(am), Arc::clone(base), index, Arc::clone(source))
                .await?;
        let min_stored = reuse_threshold(repo.config());
        let (m, plans) = plain_plans(
            Arc::clone(am),
            Arc::clone(base),
            Arc::clone(target),
            m,
            min_stored,
        )
        .await?;
        Ok((m, plans.expect("a plain member")))
    }

    fn request<'a>(
        repo: &'a Repository,
        base: &'a SnapshotV3,
        target: &'a SnapshotV3,
        parent: &'a SnapshotId,
    ) -> ApplyRequest<'a> {
        ApplyRequest {
            am: repo.asset_manager(),
            config: repo.config(),
            base,
            target,
            parent,
            message: "group",
            properties: SnapshotProperties::default(),
        }
    }

    /// A member whose run range an earlier member of the apply took, or the target
    /// holds, is left to the one-at-a-time merge.
    #[tokio::test]
    async fn members_with_occupied_run_ranges_are_left()
    -> Result<(), Box<dyn std::error::Error>> {
        let (repo, m, d) = with_array().await?;
        let am = repo.asset_manager();
        let (base, source) =
            (am.fetch_snapshot_v3(&m).await?, am.fetch_snapshot_v3(&d).await?);

        // the second member's range is the first's
        let plans = vec![
            plain(&repo, &base, &base, 0, &source).await?,
            plain(&repo, &base, &base, 1, &source).await?,
        ];
        assert!(plans.iter().all(|(_, p)| p.runs.as_ref().map(Vec::len) == Some(1)));
        let applied = apply(request(&repo, &base, &base, &m), plans).await?;
        assert_eq!(applied.applied, std::slice::from_ref(&d));
        assert_eq!(applied.left.iter().map(|m| m.index).collect::<Vec<_>>(), [1]);
        let snapshot = applied.snapshot.expect("a snapshot");
        assert_eq!(snapshot.data.chunk_refs.entry_count, u64::from(ROWS));
        assert_eq!(snapshot.data.parent_id.as_ref(), Some(&m));

        // the target holds the range: the base's nodes, the source's refs
        let target = Arc::new(SnapshotV3::new(SnapshotData {
            nodes: base.data.nodes.clone(),
            ..source.data.clone()
        })?);
        let plans = vec![plain(&repo, &base, &target, 0, &source).await?];
        assert!(plans[0].1.runs.is_none());
        let applied = apply(request(&repo, &base, &target, &m), plans).await?;
        assert!(applied.applied.is_empty());
        assert_eq!(applied.left.iter().map(|m| m.index).collect::<Vec<_>>(), [0]);
        assert!(applied.snapshot.is_none());
        Ok(())
    }

    /// A member writing the refs of an array whose refs an earlier member of the
    /// apply writes or drops is left to the one-at-a-time merge.
    #[tokio::test]
    async fn members_writing_taken_refs_ranges_are_left()
    -> Result<(), Box<dyn std::error::Error>> {
        let (repo, _, d) = with_array().await?;
        let am = repo.asset_manager();
        let base = am.fetch_snapshot_v3(&d).await?;
        let edit = async |i: u32| {
            let mut s = repo.detached_session(&d).await?;
            s.set_chunk_ref(Path::new("/a")?, ChunkIndices(vec![i]), Some(inline(i + 1)))
                .await?;
            let id = s.write_detached("edit", None).await?;
            Ok::<_, Box<dyn std::error::Error>>(am.fetch_snapshot_v3(&id).await?)
        };
        let (e1, e2) = (edit(0).await?, edit(1).await?);
        let mut s = repo.detached_session(&d).await?;
        s.delete_array(Path::new("/a")?).await?;
        let deleted =
            am.fetch_snapshot_v3(&s.write_detached("delete", None).await?).await?;

        for (first, second) in [(&e1, &e2), (&deleted, &e1)] {
            let plans = vec![
                plain(&repo, &base, &base, 0, first).await?,
                plain(&repo, &base, &base, 1, second).await?,
            ];
            let applied = apply(request(&repo, &base, &base, &d), plans).await?;
            assert_eq!(applied.applied, std::slice::from_ref(first.id()));
            assert_eq!(applied.left.iter().map(|m| m.index).collect::<Vec<_>>(), [1]);
            assert!(applied.snapshot.is_some());
        }
        Ok(())
    }

    /// A grouped batch onto a target whose chunk-refs tree has internal pages keeps
    /// every child's sizes and the root's totals exact, and reuses source leaves.
    #[tokio::test]
    async fn grouped_merges_keep_exact_tree_sizes()
    -> Result<(), Box<dyn std::error::Error>> {
        let config = RepositoryConfig {
            ic3: Some(Ic3Config {
                in_record_refs_max_bytes: Some(64),
                chunk_refs_leaf_target_bytes: Some(256),
                internal_target_bytes: Some(256),
                root_budget_bytes: Some(256),
                ..Ic3Config::default()
            }),
            ..RepositoryConfig::default()
        };
        let repo = Repository::create(new_in_memory_storage().await?)
            .spec_version(SpecVersionBin::V3)
            .config(config)
            .execute()
            .await?;
        let array = |rows: u32| {
            let meta = format!(
                r#"{{"zarr_format":3,"node_type":"array","shape":[{rows}],
                "data_type":"int32",
                "chunk_grid":{{"name":"regular","configuration":{{"chunk_shape":[1]}}}},
                "chunk_key_encoding":{{"name":"default","configuration":{{"separator":"/"}}}},
                "fill_value":0,"codecs":[{{"name":"bytes"}}],"attributes":{{}}}}"#
            );
            let shape = ArrayShape::new([(u64::from(rows), rows)]).ok_or("shape");
            shape.map(|shape| (shape, Bytes::from(meta)))
        };
        let fill = async |s: &mut crate::session::Session, p: &str, n: u32| {
            let (shape, meta) = array(2 * n)?;
            s.add_array(Path::new(p)?, shape, None, meta).await?;
            for i in 0..n {
                s.set_chunk_ref(Path::new(p)?, ChunkIndices(vec![i]), Some(inline(i)))
                    .await?;
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let mut s = repo.writable_session("main").await?;
        let group = br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#;
        s.add_group(Path::root(), Bytes::from_static(group)).await?;
        fill(&mut s, "/t", 1_500).await?;
        let base = s.commit("base").execute().await?;
        let am = repo.asset_manager();
        let target = am.fetch_snapshot_v3(&base).await?;
        assert!(target.data.chunk_refs.height >= 2, "{:?}", target.data.chunk_refs);

        let mut sources = Vec::new();
        let mut source_leaves = HashSet::new();
        let mut top = target.data.generation;
        for n in 0..3 {
            let mut s = repo.detached_session(&base).await?;
            fill(&mut s, &format!("/s{n}"), 300).await?;
            let id = s.write_detached("task", None).await?;
            let snap = am.fetch_snapshot_v3(&id).await?;
            top = top.max(snap.data.generation);
            source_leaves.extend(
                walk_tree(am, TreeSel::ChunkRefs, &snap.data.chunk_refs).await?.leaves,
            );
            sources.push(id);
        }
        let outcome = repo
            .merge_batch("main", &base, &sources, &SkipConflicting, Default::default())
            .await?;
        assert_eq!(outcome.merged, sources);
        let tip = am.fetch_snapshot_v3(&outcome.tip.ok_or("a batch commit")?).await?;
        let root = &tip.data.chunk_refs;
        let walked = walk_tree(am, TreeSel::ChunkRefs, root).await?;
        assert_eq!(walked.keys.len() as u64, root.entry_count);
        assert_eq!(root.entry_count, 1_500 + 3 * 300);
        assert!(walked.leaves.iter().any(|id| source_leaves.contains(id)));
        // one snapshot for the group: one at a time grows the generation per source
        assert_eq!(tip.data.generation, top + 1);
        Ok(())
    }

    /// Two detached snapshots whose commit stamps collide give their new arrays one
    /// id: a batch refuses to copy the second one's refs into the range the first's
    /// took, grouped or one at a time.
    #[tokio::test]
    async fn colliding_stamps_are_refused() -> Result<(), Box<dyn std::error::Error>> {
        let config = RepositoryConfig {
            ic3: Some(Ic3Config {
                in_record_refs_max_bytes: Some(64),
                ..Ic3Config::default()
            }),
            ..RepositoryConfig::default()
        };
        let repo = Repository::create(new_in_memory_storage().await?)
            .spec_version(SpecVersionBin::V3)
            .config(config)
            .execute()
            .await?;
        let meta = br#"{"zarr_format":3,"node_type":"array","shape":[50],
            "data_type":"int32",
            "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},
            "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
            "fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}"#;
        let mut s = repo.writable_session("main").await?;
        let group = br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#;
        s.add_group(Path::root(), Bytes::from_static(group)).await?;
        let base = s.commit("base").execute().await?;
        let am = repo.asset_manager();

        let mut sources = Vec::new();
        let mut ids = Vec::new();
        for p in ["/a", "/b"] {
            let path = Path::new(p)?;
            let mut s = repo.detached_session(&base).await?;
            let shape = ArrayShape::new([(50, 50)]).ok_or("shape")?;
            s.add_array(path.clone(), shape, None, Bytes::from_static(meta)).await?;
            for i in 0..50 {
                s.set_chunk_ref(path.clone(), ChunkIndices(vec![i]), Some(inline(i)))
                    .await?;
            }
            let id = s.write_detached_with_salt("task", 1 << 40).await?;
            let snap = am.fetch_snapshot_v3(&id).await?;
            let rec = crate::ic3::read::existing_record(am, &snap, &path)
                .await?
                .ok_or("the new array")?;
            assert!(logical::in_tree(&rec));
            ids.push(rec.id);
            sources.push(id);
        }
        assert_eq!(ids[0], ids[1]);

        let (policy, opts) = (&SkipConflicting, Default::default);
        let refused = [
            repo.merge_batch("main", &base, &sources, policy, opts()).await,
            repo.merge_batch_one_at_a_time("main", &base, &sources, policy, opts()).await,
        ];
        for res in refused {
            let err = res.err().ok_or("a refused batch")?;
            assert!(
                err.to_string().contains("the tree holds keys in its range"),
                "{err}"
            );
        }
        Ok(())
    }
}
