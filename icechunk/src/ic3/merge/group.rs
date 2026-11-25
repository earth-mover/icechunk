//! Batch merges a group at a time: the members of a group changed no overlapping
//! paths, so the plain ones are classified against the group's starting snapshot and
//! applied together into one snapshot.

use std::sync::Arc;

use icechunk_types::ICResultExt as _;

use super::{
    Finish, Snapshots,
    chunks::{self, RefsBatcher},
    groups::PathSet,
    indexes::{self, IndexMerge},
    nodes::{self, Classified, Planned, RefsJob},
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
        cow::Mutation,
        diff::Changed,
        invalid,
        leaf_run::leaf_run,
        snapshot::{SnapshotV3, TreeSel},
        tree::{AbortOnDrop, TreeReader},
    },
    repository::{RepositoryError, RepositoryResult},
};

/// Spawned tasks run at once.
pub(crate) const BATCH_TASKS: usize = 16;
/// Node changes at which a group closes.
pub(crate) const GROUP_MAX_CHANGES: usize = 1_000_000;

/// Runs `task` in a spawned task, aborted when the returned future is dropped.
pub(crate) async fn spawned<T: Send + 'static>(
    task: impl Future<Output = RepositoryResult<T>> + Send + 'static,
) -> RepositoryResult<T> {
    let mut handle = AbortOnDrop(tokio::spawn(task));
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
    snap.data.indexes.iter().map(|(def, _)| def)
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

/// A plain member's plans, and the key ranges of its leaf runs.
#[derive(Debug)]
pub(crate) struct Plans {
    planned: Vec<Planned>,
    runs: Vec<(Vec<u8>, Vec<u8>)>,
}

/// A member's plans against `target`; `None` when it has a conflict, a move
/// conflict, a three-way refs job or an index merge that isn't empty.
pub(crate) async fn plain_plans(
    am: Arc<AssetManager>,
    base: Arc<SnapshotV3>,
    target: Arc<SnapshotV3>,
    mut member: Member,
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
    let runs = chunks::plan_runs(&created, &mut planned);
    Ok((member, Some(Plans { planned, runs })))
}

pub(crate) struct ApplyRequest<'a> {
    pub am: &'a Arc<AssetManager>,
    pub config: &'a RepositoryConfig,
    pub base: &'a SnapshotV3,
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
    /// Batch positions of the members applied, in batch order.
    pub applied: Vec<usize>,
    /// Members left to the one-at-a-time merge: a run range of theirs is occupied.
    pub left: Vec<Member>,
}

/// An error of one member (`member`: its batch position) or of the group.
#[derive(Debug)]
pub(crate) struct ApplyError {
    pub member: Option<usize>,
    pub error: Box<RepositoryError>,
}

/// One snapshot with the plans of every member applied to `target`, but those of the
/// members whose run ranges are occupied, in `target` or by an earlier member's runs.
pub(crate) async fn apply(
    req: ApplyRequest<'_>,
    plans: Vec<(Member, Plans)>,
) -> Result<Applied, ApplyError> {
    let ApplyRequest { am, config, base, target, parent, message, properties } = req;
    let of_group = |error| ApplyError { member: None, error: Box::new(error) };
    let top = plans
        .iter()
        .map(|(m, _)| m.source.data.generation)
        .fold(target.data.generation, u64::max);
    let generation = top
        .checked_add(1)
        .ok_or_else(|| of_group(invalid("snapshot generation overflow")))?;
    let stamp = CommitStamp::random(top).or_repo().map_err(of_group)?;

    let mut batcher =
        RefsBatcher::new(Arc::clone(am), config, target).map_err(of_group)?;
    let in_target = TreeReader::new(Arc::clone(am), target);
    let min_stored = chunks::reuse_threshold(config);
    let max_bytes = config.ic3().in_record_refs_max_bytes();
    let mut taken: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut applied = Vec::new();
    let mut left = Vec::new();
    let mut muts = Vec::new();
    for (member, Plans { planned, runs }) in plans {
        let index = member.index;
        let of_member =
            move |error| ApplyError { member: Some(index), error: Box::new(error) };
        let mut occupied = false;
        for (lo, hi) in &runs {
            occupied = taken.iter().any(|(l, h)| lo < h && l < hi)
                || in_target
                    .count(TreeSel::ChunkRefs, lo, Some(hi))
                    .await
                    .map_err(of_member)?
                    > 0;
            if occupied {
                break;
            }
        }
        if occupied {
            left.push(member);
            continue;
        }
        let source = TreeReader::new(Arc::clone(am), &member.source);
        for (lo, hi) in &runs {
            let run = leaf_run::<ChunkPayload>(
                &source,
                TreeSel::ChunkRefs,
                lo.clone(),
                hi.clone(),
                min_stored,
            )
            .await
            .map_err(of_member)?;
            batcher.push(Mutation::Run(run)).await.map_err(of_member)?;
        }
        let snaps = Snapshots { am, base, target, source: &member.source };
        let done =
            chunks::run_plain_jobs(&snaps, &mut batcher, max_bytes, stamp, planned)
                .await
                .map_err(of_member)?;
        muts.extend(nodes::node_mutations(done));
        taken.extend(runs);
        applied.push(index);
    }
    if applied.is_empty() {
        return Ok(Applied { snapshot: None, applied, left });
    }

    let chunk_refs = batcher.finish().await.map_err(of_group)?;
    muts.sort_by(|a, b| a.key().cmp(b.key()));
    if let Some(w) = muts.windows(2).find(|w| w[0].key() == w[1].key()) {
        return Err(of_group(invalid(format!(
            "two node mutations of {:?} in a group",
            w[0].key()
        ))));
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
    .await
    .map_err(of_group)?;
    Ok(Applied { snapshot: Some(snapshot), applied, left })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::{
        Repository,
        format::{ChunkIndices, format_constants::SpecVersionBin, snapshot::ArrayShape},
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

    /// A member whose run range an earlier member of the apply took, or the target
    /// holds, is left to the one-at-a-time merge.
    #[tokio::test]
    async fn members_with_occupied_run_ranges_are_left()
    -> Result<(), Box<dyn std::error::Error>> {
        const ROWS: u32 = 300;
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
            let payload = ChunkPayload::Inline(Bytes::from(i.to_be_bytes().to_vec()));
            s.set_chunk_ref(Path::new("/a")?, ChunkIndices(vec![i]), Some(payload))
                .await?;
        }
        let d = s.commit("d").execute().await?;
        let am = repo.asset_manager();
        let (base, source) =
            (am.fetch_snapshot_v3(&m).await?, am.fetch_snapshot_v3(&d).await?);
        let plain = async |index, target: &Arc<SnapshotV3>| {
            let m = super::member(
                Arc::clone(am),
                Arc::clone(&base),
                index,
                Arc::clone(&source),
            )
            .await?;
            let (m, plans) =
                plain_plans(Arc::clone(am), Arc::clone(&base), Arc::clone(target), m)
                    .await?;
            let plans = plans.expect("a plain member");
            assert_eq!(plans.runs.len(), 1);
            RepositoryResult::Ok((m, plans))
        };
        let req = |target| ApplyRequest {
            am,
            config: repo.config(),
            base: &base,
            target,
            parent: &m,
            message: "group",
            properties: SnapshotProperties::default(),
        };
        let to_repo = |e: ApplyError| e.error;

        // the second member's range is the first's
        let plans = vec![plain(0, &base).await?, plain(1, &base).await?];
        let applied = apply(req(&base), plans).await.map_err(to_repo)?;
        assert_eq!(applied.applied, [0]);
        assert_eq!(applied.left.iter().map(|m| m.index).collect::<Vec<_>>(), [1]);
        let snapshot = applied.snapshot.expect("a snapshot");
        assert_eq!(snapshot.data.chunk_refs.entry_count, u64::from(ROWS));
        assert_eq!(snapshot.data.parent_id.as_ref(), Some(&m));

        // the target holds the range
        let plans = vec![plain(0, &base).await?];
        let applied = apply(req(&source), plans).await.map_err(to_repo)?;
        assert!(applied.applied.is_empty());
        assert_eq!(applied.left.iter().map(|m| m.index).collect::<Vec<_>>(), [0]);
        assert!(applied.snapshot.is_none());
        Ok(())
    }
}
