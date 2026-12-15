//! The node phase of a merge: what the source changed since the base, compared three
//! ways with the target, node by node.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map::Entry},
    pin::pin,
    sync::Arc,
};

use futures::{
    FutureExt as _, StreamExt as _, TryStreamExt as _, future, stream, try_join,
};

use super::{
    SessionResultExt as _, Snapshots, chunks::refs_differ, resolver::Cause,
    resolver::Side,
};
use crate::{
    asset_manager::AssetManager,
    format::{
        NodeId, Path,
        v3::{
            keys::{
                chunk_refs_range, group_prefix, node_key, path_from_node_key,
                prefix_successor,
            },
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::{
        V3ResultExt as _,
        cow::Mutation,
        diff::{Changed, diff_trees},
        invalid,
        logical::{Ident, ident, in_tree, meta, same_node, same_stamp},
        moves::{GroupIds, MovedNode, Moves},
        read::{self, record_refs},
        snapshot::{SnapshotV3, TreeSel},
        tree::TreeReader,
    },
    repository::RepositoryResult,
};

/// One node key the source changed since the base, with the record of each side.
#[derive(Clone, Debug)]
pub(super) struct Triple {
    pub key: Vec<u8>,
    pub base: Option<NodeRecord>,
    pub target: Option<NodeRecord>,
    pub source: Option<NodeRecord>,
}

impl Triple {
    fn of(&self, side: Side) -> Option<&NodeRecord> {
        match side {
            Side::Target => self.target.as_ref(),
            Side::Source => self.source.as_ref(),
        }
    }
}

/// The node keys a conflict decides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyScope {
    /// The node's own key.
    Node,
    /// The node and every node under it.
    Subtree,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Conflict {
    pub path: Path,
    pub cause: Cause,
    pub keys: KeyScope,
}

/// What the merge does at one node key.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum NodeAction {
    Keep,
    Delete,
    Put(NodeRecord),
}

/// How an array's refs in the merge are made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RefsJob {
    /// The record's refs are final.
    None,
    /// The source's changes since the base, applied to the target's refs.
    FromSource,
    /// A node new in the merge: the source's in-tree refs, copied; for a record of
    /// another shape than the source's, the source's refs inside its grid.
    CopyAll,
    /// The target's refs replaced by the source's.
    ReplaceWithSource,
    /// Refs changed on both sides.
    ThreeWay,
    /// The target's refs inside the grid of the record's shape.
    Regrid,
    /// The source's refs, copied in a leaf run with its neighbours'.
    InRun,
}

/// The merge's plan for one triple without a conflict.
#[derive(Debug)]
pub(super) struct Planned {
    pub triple: Triple,
    pub action: NodeAction,
    pub job: RefsJob,
    /// An array whose in-tree refs the merge deletes.
    pub drop_refs: Option<NodeId>,
}

/// A move the merge can't take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MoveConflict {
    pub path: Path,
    pub cause: Cause,
    pub target_moved_to: Option<Path>,
    pub source_moved_to: Option<Path>,
}

#[derive(Debug)]
pub(super) struct Classified {
    /// In key order, without the triples a conflict decides.
    pub planned: Vec<Planned>,
    /// Sorted by path, one per path; none under another one's subtree.
    pub conflicts: Vec<Conflict>,
    /// Never resolved: they fail the merge.
    pub moves: Vec<MoveConflict>,
    /// The base records the merge compares with at the keys of the nodes both sides
    /// moved the same way: at the new key the moved node's, at the old key none.
    pub moved_bases: HashMap<Vec<u8>, Option<NodeRecord>>,
}

/// Refs comparisons run at once.
pub(super) const REFS_COMPARISONS: usize = 16;

/// The source's changes since the base, with the target's records at their keys, in
/// key order (M5: in memory).
pub(super) async fn source_changes(
    snaps: &Snapshots<'_>,
) -> RepositoryResult<Vec<Triple>> {
    let changes = source_diff(snaps.am, snaps.base, snaps.source).await?;
    with_target(snaps.am, snaps.target, changes).await
}

/// The source's node changes since the base, in key order. An array whose only change
/// is its in-tree refs is found because commits and merges renew its `refs_stamp`
/// then.
pub(super) async fn source_diff(
    am: &Arc<AssetManager>,
    base: &SnapshotV3,
    source: &SnapshotV3,
) -> RepositoryResult<Vec<Changed<NodeRecord>>> {
    // FIXME(ic3): collected in memory (M5); stream them for huge merges.
    diff_trees::<NodeRecord>(am, base, source, TreeSel::Nodes, Vec::new(), None)
        .try_collect()
        .await
}

/// The changes with the target's records at their keys.
pub(super) async fn with_target(
    am: &Arc<AssetManager>,
    target: &SnapshotV3,
    changes: Vec<Changed<NodeRecord>>,
) -> RepositoryResult<Vec<Triple>> {
    let keys: Vec<Vec<u8>> = changes.iter().map(|c| c.key.clone()).collect();
    let reader = TreeReader::new(Arc::clone(am), target);
    let found = reader.find_many(TreeSel::Nodes, &keys).await?;
    changes
        .into_iter()
        .zip(found)
        .map(|(change, hit)| {
            let target = hit.map(|(leaf, i)| leaf.node_record(i)).transpose()?;
            Ok(Triple { key: change.key, base: change.old, target, source: change.new })
        })
        .collect()
}

/// Whether `r` is another node than `b`, or has other metadata or refs.
async fn touched(
    am: &Arc<AssetManager>,
    r: (&SnapshotV3, &NodeRecord),
    b: (&SnapshotV3, &NodeRecord),
) -> RepositoryResult<bool> {
    Ok(!same_node(r.1, b.1) || meta(r.1) != meta(b.1) || refs_differ(am, r, b).await?)
}

/// A conflict between a group and an array decides the group's subtree too.
fn scope_of(t: &NodeRecord, s: &NodeRecord) -> KeyScope {
    if t.node_type() == s.node_type() { KeyScope::Node } else { KeyScope::Subtree }
}

fn key_order(r: &NodeRecord) -> Option<&[u8]> {
    match &r.body {
        RecordBody::Group => None,
        RecordBody::Array(a) => a.key_order.as_deref(),
    }
}

/// `t` with the metadata of `m` (same node type).
pub(super) fn with_meta(t: &NodeRecord, m: &NodeRecord) -> RepositoryResult<NodeRecord> {
    let body = match (&t.body, &m.body) {
        (RecordBody::Group, RecordBody::Group) => RecordBody::Group,
        (RecordBody::Array(t), RecordBody::Array(m)) => RecordBody::Array(ArrayMeta {
            shape: m.shape.clone(),
            dimension_names: m.dimension_names.clone(),
            key_order: m.key_order.clone(),
            ..t.clone()
        }),
        _ => return Err(invalid(format!("node {} changed its type", t.id))),
    };
    Ok(NodeRecord { key: t.key.clone(), id: t.id.clone(), doc: Arc::clone(&m.doc), body })
}

/// The node of base, target and source at each path.
type Presence = HashMap<Path, [Option<Ident>; 3]>;

/// The presence at `paths` and their ancestors: the paths of `triples` from their
/// records, the others looked up.
async fn presence<'a>(
    snaps: &Snapshots<'_>,
    triples: impl Iterator<Item = (&'a Triple, &'a Path)>,
    paths: impl Iterator<Item = &'a Path>,
) -> RepositoryResult<Presence> {
    let known: HashMap<&Path, &Triple> = triples.map(|(t, p)| (p, t)).collect();
    let (own, ancestors): (BTreeSet<Path>, BTreeSet<Path>) =
        paths.flat_map(|p| p.ancestors()).partition(|p| known.contains_key(p));
    let mut out = looked_up(snaps, ancestors).await?;
    out.extend(own.into_iter().map(|p| {
        let t = known[&p];
        let of = |r: &Option<NodeRecord>| r.as_ref().map(ident);
        (p, [of(&t.base), of(&t.target), of(&t.source)])
    }));
    Ok(out)
}

async fn looked_up(
    snaps: &Snapshots<'_>,
    paths: BTreeSet<Path>,
) -> RepositoryResult<Presence> {
    let paths: Vec<Path> = paths.into_iter().collect();
    let (b, t, s) = try_join!(
        read::existing_records(snaps.am, snaps.base, &paths),
        read::existing_records(snaps.am, snaps.target, &paths),
        read::existing_records(snaps.am, snaps.source, &paths)
    )
    .or_repository()?;
    Ok(paths
        .into_iter()
        .zip(b.into_iter().zip(t).zip(s))
        .map(|(p, ((b, t), s))| {
            (p, [b.as_ref().map(ident), t.as_ref().map(ident), s.as_ref().map(ident)])
        })
        .collect())
}

/// `deleted_above(path, target)`: the topmost ancestor-or-self of `path` where the
/// base has a node and the target hasn't the same one (none, or another type), nor
/// the source's: both sides replacing a node the same way agree. With
/// `kept_by_source`, only the ancestors where the source has a node count.
fn deleted_in_target(
    presence: &Presence,
    path: &Path,
    kept_by_source: bool,
) -> RepositoryResult<Option<Path>> {
    let mut top = None;
    for p in path.ancestors() {
        let [base, target, source] = presence
            .get(&p)
            .ok_or_else(|| invalid(format!("no presence loaded for {p}")))?;
        if base.is_some()
            && base != target
            && target != source
            && (!kept_by_source || source.is_some())
        {
            top = Some(p);
        }
    }
    Ok(top)
}

enum Outcome {
    Plan {
        action: NodeAction,
        job: RefsJob,
        drop_refs: Option<NodeId>,
    },
    Conflict(Conflict),
    /// Raised unless a conflict decides the triple.
    Unsupported(&'static str),
}

impl Outcome {
    fn keep() -> Self {
        Outcome::Plan { action: NodeAction::Keep, job: RefsJob::None, drop_refs: None }
    }

    fn conflict(path: &Path, cause: Cause, keys: KeyScope) -> Self {
        Outcome::Conflict(Conflict { path: path.clone(), cause, keys })
    }
}

pub(super) fn in_tree_id(r: &NodeRecord) -> Option<NodeId> {
    in_tree(r).then(|| r.id.clone())
}

/// Rules 5 and 8: both sides put a new node at the path.
async fn created_on_both(
    snaps: &Snapshots<'_>,
    triple: &Triple,
    path: &Path,
    t: &NodeRecord,
    s: &NodeRecord,
    refless: &HashSet<Vec<u8>>,
) -> RepositoryResult<Outcome> {
    let outcome = if same_node(s, t)
        && meta(s) == meta(t)
        && !refs_differ(snaps.am, (snaps.source, s), (snaps.target, t)).await?
    {
        Outcome::keep()
    } else if refless.contains(&triple.key) {
        // FIXME(ic3): a branch forked from the target before this merge still
        // holds the target's array id; merging it later reports a spurious
        // conflict
        Outcome::Plan {
            action: NodeAction::Put(s.clone()),
            job: RefsJob::None,
            drop_refs: in_tree_id(t),
        }
    } else {
        Outcome::conflict(path, Cause::CreatedOnBoth, scope_of(t, s))
    };
    Ok(outcome)
}

/// The classification table of a triple (`b != s`), for a triple no source-deleted
/// group decides.
async fn classify_one(
    snaps: &Snapshots<'_>,
    triple: &Triple,
    path: &Path,
    presence: &Presence,
    refless: &HashSet<Vec<u8>>,
) -> RepositoryResult<Outcome> {
    use Cause::{DeletedVsChanged, MetadataChangedOnBoth, MetadataVsChunks};
    let deleted_by = |side| DeletedVsChanged { deleted_by: side };
    let am = snaps.am;
    let (base, target, source) = (snaps.base, snaps.target, snaps.source);
    let outcome = match (&triple.base, &triple.target, &triple.source) {
        // 1
        (_, None, None) => Outcome::keep(),
        (None, _, None) => {
            return Err(invalid(format!(
                "the node diff reports {path} absent on both sides"
            )));
        }
        // 2, 3
        (Some(b), Some(t), None) => {
            if touched(am, (target, t), (base, b)).await? {
                // a group of the target's decides its children too
                let keys = match t.body {
                    RecordBody::Group => KeyScope::Subtree,
                    RecordBody::Array(_) => KeyScope::Node,
                };
                Outcome::conflict(path, deleted_by(Side::Source), keys)
            } else {
                Outcome::Plan {
                    action: NodeAction::Delete,
                    job: RefsJob::None,
                    drop_refs: in_tree_id(t),
                }
            }
        }
        // 4
        // a node under an array is found after the table, by `under_array_conflicts`
        (None, None, Some(s)) => match deleted_in_target(presence, path, true)? {
            Some(p) => Outcome::conflict(&p, deleted_by(Side::Target), KeyScope::Subtree),
            None => Outcome::Plan {
                action: NodeAction::Put(s.clone()),
                job: if in_tree(s) { RefsJob::CopyAll } else { RefsJob::None },
                drop_refs: None,
            },
        },
        // 5
        (None, Some(t), Some(s)) => {
            created_on_both(snaps, triple, path, t, s, refless).await?
        }
        // 6
        (Some(b), None, Some(s)) => {
            if touched(am, (source, s), (base, b)).await? {
                let at = deleted_in_target(presence, path, false)?
                    .unwrap_or_else(|| path.clone());
                Outcome::conflict(&at, deleted_by(Side::Target), KeyScope::Subtree)
            } else {
                Outcome::keep()
            }
        }
        (Some(b), Some(t), Some(s)) if !same_node(s, b) => {
            if !touched(am, (target, t), (base, b)).await? {
                // 7: the source replaced the node
                Outcome::Plan {
                    action: NodeAction::Put(s.clone()),
                    job: if in_tree(s) { RefsJob::CopyAll } else { RefsJob::None },
                    drop_refs: in_tree_id(t),
                }
            } else if !same_node(t, b) {
                // 8
                created_on_both(snaps, triple, path, t, s, refless).await?
            } else {
                Outcome::conflict(path, deleted_by(Side::Source), scope_of(t, s))
            }
        }
        // 9
        (Some(b), Some(t), Some(s)) if !same_node(t, b) => {
            if touched(am, (source, s), (base, b)).await? {
                Outcome::conflict(path, deleted_by(Side::Target), KeyScope::Subtree)
            } else {
                Outcome::keep()
            }
        }
        // 10
        (Some(b), Some(t), Some(s)) => {
            let (sm, tm) = (meta(s) != meta(b), meta(t) != meta(b));
            let sr = refs_differ(am, (source, s), (base, b)).await?;
            if !sm && !sr {
                return Ok(Outcome::keep());
            }
            if key_order(s) != key_order(t) {
                // FIXME(ic3): M19, no API sets a key order yet
                return Ok(Outcome::Unsupported(
                    "merging arrays whose chunk key orders differ",
                ));
            }
            if sm && tm && meta(s) != meta(t) {
                return Ok(Outcome::conflict(
                    path,
                    MetadataChangedOnBoth,
                    KeyScope::Node,
                ));
            }
            // without a source metadata change `tr` only picks FromSource over
            // ThreeWay, which gives the same refs when the target's are the base's:
            // in-tree refs count as changed unless their stamps are equal (no I/O)
            let tr = if !sm && in_tree(t) && in_tree(s) && !same_stamp(t, b) {
                true
            } else {
                refs_differ(am, (target, t), (base, b)).await?
            };
            if sm && !tm && tr {
                let cause = MetadataVsChunks { metadata_changed_by: Side::Source };
                Outcome::conflict(path, cause, KeyScope::Node)
            } else if tm && !sm && sr {
                let cause = MetadataVsChunks { metadata_changed_by: Side::Target };
                Outcome::conflict(path, cause, KeyScope::Node)
            } else {
                let rec = with_meta(t, if sm { s } else { t })?;
                let job = match (sr, tr) {
                    (false, _) => RefsJob::None,
                    (true, false) => RefsJob::FromSource,
                    (true, true) => RefsJob::ThreeWay,
                };
                Outcome::Plan { action: NodeAction::Put(rec), job, drop_refs: None }
            }
        }
    };
    Ok(outcome)
}

/// Whether an array has no chunk ref: an empty record, or nothing under its id in
/// the tree.
pub(super) async fn without_refs(
    am: &Arc<AssetManager>,
    snap: &SnapshotV3,
    rec: &NodeRecord,
) -> RepositoryResult<bool> {
    let RecordBody::Array(meta) = &rec.body else { return Ok(false) };
    if !matches!(meta.refs, RecordRefs::InTree) {
        return Ok(record_refs(meta).is_empty());
    }
    let (lo, hi) = chunk_refs_range(&rec.id);
    let reader = TreeReader::new(Arc::clone(am), snap);
    let mut leaves = pin!(reader.scan(TreeSel::ChunkRefs, lo, Some(hi)));
    Ok(leaves.try_next().await?.is_none())
}

/// The keys where both sides created an array (two ids, neither the base's node)
/// with equal metadata and no chunk refs on either side: not a conflict, the
/// source's array is taken.
async fn refless_arrays_on_both(
    snaps: &Snapshots<'_>,
    triples: &[Triple],
) -> RepositoryResult<HashSet<Vec<u8>>> {
    let refless = triples.iter().filter_map(|triple| {
        if let (b, Some(t), Some(s)) = (&triple.base, &triple.target, &triple.source)
            && b.as_ref().is_none_or(|b| !same_node(b, t) && !same_node(b, s))
            && let (RecordBody::Array(_), RecordBody::Array(_)) = (&t.body, &s.body)
            && !same_node(s, t)
            && meta(s) == meta(t)
        {
            Some(
                async move {
                    let refless = without_refs(snaps.am, snaps.target, t).await?
                        && without_refs(snaps.am, snaps.source, s).await?;
                    Ok(refless.then(|| triple.key.clone()))
                }
                .boxed(),
            )
        } else {
            None
        }
    });
    let refless: Vec<_> = refless.collect();
    stream::iter(refless)
        .buffered(REFS_COMPARISONS)
        .try_filter_map(|key| future::ready(Ok(key)))
        .try_collect()
        .await
}

/// What the target deleting a node under a group counts as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TargetDeletions {
    /// Agreement, with a source that deleted the group.
    Agree,
    /// A change, against a source that moved the group.
    Change,
}

/// Whether the target added or changed a node under `group` since the base, or
/// deleted one there when `deletions` count as changes. Arrays whose only change is
/// their in-tree refs show up through their renewed `refs_stamp`.
async fn target_changed_under(
    snaps: &Snapshots<'_>,
    group: &Path,
    deletions: TargetDeletions,
) -> RepositoryResult<bool> {
    let prefix = group_prefix(group);
    let hi = prefix_successor(&prefix);
    let (am, base, target) = (snaps.am, snaps.base, snaps.target);
    // in key order: the first change, or the first error, decides
    let mut changed = pin!(
        diff_trees::<NodeRecord>(am, base, target, TreeSel::Nodes, prefix, hi)
            .map_ok(move |change| match (change.old, change.new) {
                (_, None) => {
                    future::ready(Ok(deletions == TargetDeletions::Change)).boxed()
                }
                (Some(old), Some(new))
                    if same_node(&new, &old) && meta(&new) == meta(&old) =>
                {
                    async move { refs_differ(am, (target, &new), (base, &old)).await }
                        .boxed()
                }
                _ => future::ready(Ok(true)).boxed(),
            })
            .try_buffered(REFS_COMPARISONS)
    );
    while let Some(differs) = changed.try_next().await? {
        if differs {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The conflicts of the groups the source deleted or replaced by an array (topmost
/// only) that the target changed: the group itself, or anything under it.
async fn deleted_group_conflicts(
    snaps: &Snapshots<'_>,
    triples: &[Triple],
    paths: &[Path],
) -> RepositoryResult<Vec<Conflict>> {
    let source_deleted: HashSet<&Path> = triples
        .iter()
        .zip(paths)
        .filter(|(t, _)| {
            t.base.is_some() && t.base.as_ref().map(ident) != t.source.as_ref().map(ident)
        })
        .map(|(_, p)| p)
        .collect();
    let deleted = triples.iter().zip(paths).filter_map(|(triple, path)| {
        let Some(b @ NodeRecord { body: RecordBody::Group, .. }) = &triple.base else {
            return None;
        };
        if matches!(&triple.source, Some(NodeRecord { body: RecordBody::Group, .. }))
            || path.ancestors().skip(1).any(|p| source_deleted.contains(&p))
        {
            return None;
        }
        Some(
            async move {
                let group_touched = match (&triple.target, &triple.source) {
                    (Some(t), None) => {
                        touched(snaps.am, (snaps.target, t), (snaps.base, b)).await?
                    }
                    _ => false,
                };
                let changed = group_touched
                    || target_changed_under(snaps, path, TargetDeletions::Agree).await?;
                let cause = Cause::DeletedVsChanged { deleted_by: Side::Source };
                Ok(changed.then(|| Conflict {
                    path: path.clone(),
                    cause,
                    keys: KeyScope::Subtree,
                }))
            }
            .boxed(),
        )
    });
    let deleted: Vec<_> = deleted.collect();
    stream::iter(deleted)
        .buffered(REFS_COMPARISONS)
        .try_filter_map(|conflict| future::ready(Ok(conflict)))
        .try_collect()
        .await
}

/// The keys the kept conflicts decide.
#[derive(Default)]
struct Decided {
    subtrees: HashSet<Path>,
    nodes: HashSet<Path>,
}

impl Decided {
    fn covers(&self, p: &Path) -> bool {
        self.nodes.contains(p) || p.ancestors().any(|a| self.subtrees.contains(&a))
    }

    fn subtrees(roots: impl IntoIterator<Item = Path>) -> Self {
        Self { subtrees: roots.into_iter().collect(), nodes: HashSet::new() }
    }
}

/// One conflict per path, none inside another's subtree; a subtree wins over a node
/// at the same path.
fn dedup(mut conflicts: Vec<Conflict>) -> (Vec<Conflict>, Decided) {
    conflicts.sort_by(|a, b| {
        (&a.path, a.keys != KeyScope::Subtree)
            .cmp(&(&b.path, b.keys != KeyScope::Subtree))
    });
    let mut decided = Decided::default();
    let mut kept = Vec::new();
    for c in conflicts {
        if decided.covers(&c.path) {
            continue;
        }
        match c.keys {
            KeyScope::Node => decided.nodes.insert(c.path.clone()),
            KeyScope::Subtree => decided.subtrees.insert(c.path.clone()),
        };
        kept.push(c);
    }
    (kept, decided)
}

/// Whether the target has a node under `path` that isn't in `deleted`.
async fn target_keeps_under(
    snaps: &Snapshots<'_>,
    path: &Path,
    deleted: &HashSet<&[u8]>,
) -> RepositoryResult<bool> {
    let prefix = group_prefix(path);
    let hi = prefix_successor(&prefix);
    // the root's prefix is empty: its own key leads the scan
    let own = node_key(path);
    let reader = TreeReader::new(Arc::clone(snaps.am), snaps.target);
    let mut leaves = pin!(reader.scan(TreeSel::Nodes, prefix, hi));
    while let Some((leaf, range)) = leaves.try_next().await? {
        for i in range {
            let key = leaf.key(i)?;
            if key != own && !deleted.contains(key.as_slice()) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// The conflicts that keep the merge from leaving a node under an array, which the
/// table misses when a parent group has no record: at the topmost array of the merge
/// above a node new to the target or above a conflict (its resolution can put the
/// source's nodes there), and at a source's array put over nodes of the target the
/// merge doesn't delete. A key a conflict decides may stay as on the target.
async fn under_array_conflicts(
    snaps: &Snapshots<'_>,
    triples: &[Triple],
    paths: &[Path],
    outcomes: &[Outcome],
    presence: &Presence,
    kept: &[Conflict],
    decided: &Decided,
) -> RepositoryResult<Vec<Conflict>> {
    let undecided = || {
        triples
            .iter()
            .zip(paths)
            .zip(outcomes)
            .filter(|((_, p), _)| !decided.covers(p))
            .filter_map(|((t, p), o)| match o {
                Outcome::Plan { action, .. } => Some((t, p, action)),
                _ => None,
            })
    };
    let actions: HashMap<&Path, &NodeAction> =
        undecided().map(|(_, p, action)| (p, action)).collect();
    let array_after = |p: &Path| -> RepositoryResult<bool> {
        match actions.get(p) {
            Some(NodeAction::Put(r)) => Ok(matches!(r.body, RecordBody::Array(_))),
            Some(NodeAction::Delete) => Ok(false),
            _ => {
                let [_, target, _] = presence
                    .get(p)
                    .ok_or_else(|| invalid(format!("no presence loaded for {p}")))?;
                Ok(matches!(target, Some(Ident::Array(_))))
            }
        }
    };

    let mut out = Vec::new();
    let new_nodes = undecided()
        .filter(|(t, _, action)| {
            t.target.is_none() && matches!(action, NodeAction::Put(_))
        })
        .map(|(_, p, _)| p);
    for p in new_nodes.chain(kept.iter().map(|c| &c.path)) {
        let mut top = None;
        for a in p.ancestors().skip(1) {
            if array_after(&a)? {
                top = Some(a);
            }
        }
        if let Some(a) = top {
            let cause = kept
                .iter()
                .find(|c| c.path == a)
                .map_or(Cause::CreatedOnBoth, |c| c.cause);
            out.push(Conflict { path: a, cause, keys: KeyScope::Subtree });
        }
    }

    let deleted: HashSet<&[u8]> = undecided()
        .filter(|(_, _, action)| matches!(action, NodeAction::Delete))
        .map(|(t, _, _)| t.key.as_slice())
        .collect();
    let new_arrays: Vec<_> = undecided()
        .filter(|(t, _, action)| {
            matches!(
                action,
                NodeAction::Put(NodeRecord { body: RecordBody::Array(_), .. })
            ) && !matches!(t.target, Some(NodeRecord { body: RecordBody::Array(_), .. }))
        })
        .map(|(t, p, _)| {
            let deleted = &deleted;
            async move {
                let keeps = target_keeps_under(snaps, p, deleted).await?;
                let cause = match t.base {
                    None => Cause::CreatedOnBoth,
                    Some(_) => Cause::DeletedVsChanged { deleted_by: Side::Source },
                };
                RepositoryResult::Ok(keeps.then(|| Conflict {
                    path: p.clone(),
                    cause,
                    keys: KeyScope::Subtree,
                }))
            }
        })
        .collect();
    let over: Vec<Option<Conflict>> =
        stream::iter(new_arrays).buffered(REFS_COMPARISONS).try_collect().await?;
    out.extend(over.into_iter().flatten());
    Ok(out)
}

/// The triple at `key`, if the source changed it.
fn find_triple<'a>(triples: &'a [Triple], key: &[u8]) -> Option<&'a Triple> {
    triples
        .binary_search_by(|t| t.key.as_slice().cmp(key))
        .ok()
        .and_then(|i| triples.get(i))
}

/// The triple at `key`, a key the source changed.
fn triple_at<'a>(triples: &'a [Triple], key: &[u8]) -> RepositoryResult<&'a Triple> {
    find_triple(triples, key)
        .ok_or_else(|| invalid(format!("no node change at the moved key {key:?}")))
}

fn is_group(r: &NodeRecord) -> bool {
    matches!(r.body, RecordBody::Group)
}

/// A conflict at the old path of `m`, moved by the source.
fn moved_by_source(m: &MovedNode) -> MoveConflict {
    MoveConflict {
        path: m.from.clone(),
        cause: Cause::MovedVsChanged { moved_by: Side::Source },
        target_moved_to: None,
        source_moved_to: Some(m.to.clone()),
    }
}

/// A conflict at the old path of `m`, moved by the target.
fn moved_by_target(m: &MovedNode) -> MoveConflict {
    MoveConflict {
        path: m.from.clone(),
        cause: Cause::MovedVsChanged { moved_by: Side::Target },
        target_moved_to: Some(m.to.clone()),
        source_moved_to: None,
    }
}

/// A conflict at the old path of `p`, which the source moved to its `to` and the
/// target to `target_to`.
fn moved_on_both(p: &MovedNode, target_to: &Path) -> MoveConflict {
    MoveConflict {
        path: p.from.clone(),
        cause: Cause::MovedOnBoth,
        target_moved_to: Some(target_to.clone()),
        source_moved_to: Some(p.to.clone()),
    }
}

/// The target's moves since the base (design doc 022, "Finding moves"): a diff of
/// the base's and the target's node trees, every page the target changed. A group the
/// target moved and replaced at its old path is a move too.
async fn find_target_moves(snaps: &Snapshots<'_>) -> RepositoryResult<Moves> {
    // FIXME(ic3): collected in memory (M5), as the source's changes are
    let changes: Vec<_> = diff_trees::<NodeRecord>(
        snaps.am,
        snaps.base,
        snaps.target,
        TreeSel::Nodes,
        Vec::new(),
        None,
    )
    .try_collect()
    .await?;
    Moves::pair(
        changes.iter().map(|c| (c.old.as_ref(), c.new.as_ref())),
        GroupIds::Tracked,
    )
}

/// Whether the merge reads the target's moves before classifying: the source changed
/// or moved a node the target doesn't have at its base key, also a group the target has
/// another id for there, which the target may have moved elsewhere.
fn target_moves_needed(triples: &[Triple]) -> bool {
    triples.iter().any(|t| match (&t.base, &t.target) {
        (Some(b), Some(target)) => !same_node(target, b) || target.id != b.id,
        (Some(_), None) => true,
        (None, _) => false,
    })
}

/// The nodes both sides moved from the same path to the same path, by old key: their
/// new key and their base record. An array is matched by node id. A group is matched
/// by path: also when one side has no node with the group's id and created a group at
/// the other side's destination.
#[derive(Default)]
struct SameMoves(HashMap<Vec<u8>, (Vec<u8>, NodeRecord)>);

impl SameMoves {
    fn find(triples: &[Triple], source: &Moves, target: Option<&Moves>) -> Self {
        let Some(target) = target else { return Self::default() };
        let mut same = HashMap::new();
        for p in source.iter() {
            if target
                .of(&p.old.id)
                .is_some_and(|q| q.old.key == p.old.key && q.to == p.to)
            {
                same.insert(p.old.key.clone(), (p.new.key.clone(), p.old.clone()));
            }
        }
        // `m` moved by one side; `other`, the other side's moves
        let by_path = |m: &MovedNode, other: &Moves, side: Side| {
            let record = |key: &[u8]| find_triple(triples, key).map(|t| (t, t.of(side)));
            // no node of the other side has the moved group's id
            let lacks = other.of(&m.old.id).is_none()
                && record(&m.old.key)
                    .is_some_and(|(_, r)| r.is_none_or(|r| r.id != m.old.id));
            // a group the other side created at the destination
            let created = record(&m.new.key).is_some_and(|(t, r)| {
                r.is_some_and(|r| {
                    is_group(r)
                        && t.base.as_ref().is_none_or(|b| b.id != r.id)
                        && other.of(&r.id).is_none()
                })
            });
            is_group(&m.old) && lacks && created
        };
        let found: Vec<&MovedNode> = source
            .iter()
            .filter(|p| by_path(p, target, Side::Target))
            .chain(target.iter().filter(|q| by_path(q, source, Side::Source)))
            .collect();
        for m in found {
            same.entry(m.old.key.clone())
                .or_insert_with(|| (m.new.key.clone(), m.old.clone()));
        }
        Self(same)
    }

    fn has(&self, m: &MovedNode) -> bool {
        self.0.get(&m.old.key).is_some_and(|(new_key, _)| *new_key == m.new.key)
    }

    /// Compares each node at its new key, three ways with its base record. At its old
    /// key the base has nothing as far as the merge is concerned: a triple the source
    /// has no record at is dropped, the others are creations. Returns the base records
    /// given, by key, for the resolver.
    fn compare_at_new_keys(
        &self,
        triples: &mut Vec<Triple>,
    ) -> RepositoryResult<HashMap<Vec<u8>, Option<NodeRecord>>> {
        let at = |triples: &mut Vec<Triple>, key: &[u8], base: Option<&NodeRecord>| {
            let triple = triples
                .binary_search_by(|t| t.key.as_slice().cmp(key))
                .ok()
                .and_then(|i| triples.get_mut(i))
                .ok_or_else(|| {
                    invalid(format!("no node change at the key {key:?} of a same move"))
                })?;
            triple.base = base.cloned();
            RepositoryResult::Ok(())
        };
        let mut given = HashMap::new();
        for old_key in self.0.keys() {
            at(triples, old_key, None)?;
            given.insert(old_key.clone(), None);
        }
        // after the old keys: a node can move to where another one moved from
        for (new_key, base) in self.0.values() {
            at(triples, new_key, Some(base))?;
            given.insert(new_key.clone(), Some(base.clone()));
        }
        triples.retain(|t| t.base.is_some() || t.source.is_some());
        let kept: HashSet<&[u8]> = triples.iter().map(|t| t.key.as_slice()).collect();
        given.retain(|key, _| kept.contains(key.as_slice()));
        Ok(given)
    }
}

/// Whether `m` is a move a conflict is reported at: not one both sides made, and its
/// parent didn't move with it, or moved the same way on both sides.
fn is_unit(moves: &Moves, same: &SameMoves, m: &MovedNode) -> bool {
    !same.has(m) && moves.parent(m).is_none_or(|parent| same.has(parent))
}

/// The move a conflict about `m`, not a same move, is reported at: the topmost one
/// above it that it moved with.
fn unit_of<'a>(moves: &'a Moves, same: &SameMoves, m: &'a MovedNode) -> &'a MovedNode {
    let mut m = m;
    while let Some(parent) = moves.parent(m).filter(|parent| !same.has(parent)) {
        m = parent;
    }
    m
}

/// The move conflicts, one per path: `MovedOnBoth` wins over another cause.
#[derive(Default)]
struct MoveConflicts(BTreeMap<Path, MoveConflict>);

impl MoveConflicts {
    fn add(&mut self, c: MoveConflict) {
        match self.0.entry(c.path.clone()) {
            Entry::Vacant(e) => {
                e.insert(c);
            }
            Entry::Occupied(mut e) => {
                if c.cause == Cause::MovedOnBoth && e.get().cause != Cause::MovedOnBoth {
                    e.insert(c);
                }
            }
        }
    }

    /// The subtrees at the old paths of the moves in conflict.
    fn old_paths(&self) -> Decided {
        Decided::subtrees(self.0.keys().cloned())
    }

    /// The subtrees at the old and the new paths of the moves in conflict.
    fn all_paths(&self) -> Decided {
        Decided::subtrees(self.0.values().flat_map(|c| {
            [Some(c.path.clone()), c.target_moved_to.clone(), c.source_moved_to.clone()]
                .into_iter()
                .flatten()
        }))
    }
}

impl Extend<MoveConflict> for MoveConflicts {
    fn extend<I: IntoIterator<Item = MoveConflict>>(&mut self, iter: I) {
        iter.into_iter().for_each(|c| self.add(c));
    }
}

/// The source's moves whose node the target doesn't have as the base has it: the node,
/// with its id for an array, and for a group everything under it, deletions included.
/// A group at the old path is the moved group whatever its id, unless the target has
/// the moved id elsewhere: that is `moved_on_both_sides`'s.
async fn source_moves_changed_on_target(
    snaps: &Snapshots<'_>,
    triples: &[Triple],
    source: &Moves,
    same: &SameMoves,
    target: Option<&Moves>,
) -> RepositoryResult<Vec<MoveConflict>> {
    let checks: Vec<_> = source
        .iter()
        .filter(|m| is_unit(source, same, m))
        .map(|m| {
            async move {
                let conflict = match &triple_at(triples, &m.old.key)?.target {
                    Some(t) if same_node(t, &m.old) => {
                        if target.is_some_and(|target| target.of(&m.old.id).is_some()) {
                            None
                        } else {
                            let changed = touched(
                                snaps.am,
                                (snaps.target, t),
                                (snaps.base, &m.old),
                            )
                            .await?
                                || is_group(&m.old)
                                    && target_changed_under(
                                        snaps,
                                        &m.from,
                                        TargetDeletions::Change,
                                    )
                                    .await?;
                            changed.then(|| moved_by_source(m))
                        }
                    }
                    // `moved_on_both_sides` finds whether the target moved it
                    _ => Some(moved_by_source(m)),
                };
                RepositoryResult::Ok(conflict)
            }
            .boxed()
        })
        .collect();
    stream::iter(checks)
        .buffered(REFS_COMPARISONS)
        .try_filter_map(|c| future::ready(Ok(c)))
        .try_collect()
        .await
}

/// The nodes both sides moved, to different paths: a conflict at the node's old path,
/// once for the nodes that moved together on both sides.
fn moved_on_both_sides<'a>(
    source: &'a Moves,
    target: &'a Moves,
    same: &'a SameMoves,
) -> impl Iterator<Item = MoveConflict> + 'a {
    source.iter().filter(|p| !same.has(p)).filter_map(|p| {
        let q = target.of(&p.old.id)?;
        // else the parent's conflict covers it
        (source.parent(p).is_none() || target.parent(q).is_none())
            .then(|| moved_on_both(p, &q.to))
    })
}

/// Whether the source changed the node at the triple's key: a group whose only change
/// is its id is the same group.
fn source_changed(t: &Triple) -> bool {
    !matches!(
        (&t.base, &t.source),
        (Some(b), Some(s)) if is_group(b) && is_group(s) && meta(b) == meta(s)
    )
}

/// The target's moves whose node, or a node under it, the source changed.
fn target_moves_touched(
    triples: &[Triple],
    paths: &[Path],
    target: &Moves,
    same: &SameMoves,
) -> Vec<MoveConflict> {
    let units: HashMap<&Path, &MovedNode> = target
        .iter()
        .filter(|q| is_unit(target, same, q))
        .map(|q| (&q.from, q))
        .collect();
    if units.is_empty() {
        return Vec::new();
    }
    let units = &units;
    triples
        .iter()
        .zip(paths)
        .filter(|(t, _)| source_changed(t))
        .flat_map(|(_, path)| {
            path.ancestors().filter_map(move |a| {
                let q = units.get(&a)?;
                (a == *path || is_group(&q.old)).then(|| moved_by_target(q))
            })
        })
        .collect()
}

/// The put of a source's move.
struct MovedPut<'m> {
    moved: &'m MovedNode,
    /// The moved node's three versions: the base's at the old key, the target's at the
    /// old key and the source's at the new key.
    triple: Triple,
    job: RefsJob,
    /// The triples at the old and at the new key.
    at_old: Triple,
    at_new: Triple,
}

/// The puts of the source's moves, all taken, but those the target made too. A moved
/// array's refs are the target's with the source's changes since the base.
async fn moved_puts<'m>(
    snaps: &Snapshots<'_>,
    triples: &[Triple],
    moves: &'m Moves,
    same: &SameMoves,
) -> RepositoryResult<Vec<MovedPut<'m>>> {
    let puts: Vec<_> = moves
        .iter()
        .filter(|p| !same.has(p))
        .map(|p| {
            async move {
                let at_old = triple_at(triples, &p.old.key)?;
                let target = match &at_old.target {
                    Some(t)
                        if same_node(t, &p.old) && (t.id == p.old.id || is_group(t)) =>
                    {
                        t.clone()
                    }
                    _ => {
                        return Err(invalid(format!(
                            "the move of {} is taken without the target's node",
                            p.from
                        )));
                    }
                };
                // the same refs in another placement are rewritten too
                let job = if in_tree(&target) != in_tree(&p.new)
                    || refs_differ(snaps.am, (snaps.source, &p.new), (snaps.base, &p.old))
                        .await?
                {
                    RefsJob::FromSource
                } else {
                    RefsJob::None
                };
                let triple = Triple {
                    key: p.new.key.clone(),
                    base: Some(p.old.clone()),
                    target: Some(target),
                    source: Some(p.new.clone()),
                };
                let at_new = triple_at(triples, &p.new.key)?.clone();
                Ok(MovedPut { moved: p, triple, job, at_old: at_old.clone(), at_new })
            }
            .boxed()
        })
        .collect();
    stream::iter(puts).buffered(REFS_COMPARISONS).try_collect().await
}

/// Replaces the plan at `plan`'s key, or adds it; `planned` stays in key order.
fn upsert(planned: &mut Vec<Planned>, plan: Planned) {
    match planned.binary_search_by(|p| p.triple.key.cmp(&plan.triple.key)) {
        Ok(i) => planned[i] = plan,
        Err(i) => planned.insert(i, plan),
    }
}

/// Takes the source's moves: nothing deletes a moved array's refs; the new key gets the
/// moved node, with its three versions and its id (a group with the metadata the table
/// merged there); the old key ends as on the source.
fn take_moves(
    puts: Vec<MovedPut<'_>>,
    planned: &mut Vec<Planned>,
) -> RepositoryResult<()> {
    let ids: HashSet<NodeId> = puts.iter().map(|put| put.moved.new.id.clone()).collect();
    for plan in planned.iter_mut() {
        if plan.drop_refs.as_ref().is_some_and(|id| ids.contains(id)) {
            plan.drop_refs = None;
        }
    }
    for put in puts {
        let p = put.moved;
        let missing = || {
            invalid(format!("the move of {} to {} has no put of the node", p.from, p.to))
        };
        let at = planned
            .binary_search_by(|plan| plan.triple.key.cmp(&p.new.key))
            .ok()
            .and_then(|i| planned.get_mut(i));
        match at {
            Some(plan) => {
                let rec = match &plan.action {
                    NodeAction::Put(r) if *r == p.new => p.new.clone(),
                    NodeAction::Put(r) if is_group(r) && is_group(&p.new) => {
                        NodeRecord { id: p.new.id.clone(), ..r.clone() }
                    }
                    _ => return Err(missing()),
                };
                plan.action = NodeAction::Put(rec);
                plan.triple = put.triple;
                plan.job = put.job;
            }
            None if is_group(&p.new) => {
                let rec = match (&put.at_new.base, &put.at_new.target) {
                    // the target created the group there, with the moved group's metadata
                    (None, Some(t)) if is_group(t) => None,
                    (_, Some(t)) if is_group(t) => {
                        Some(NodeRecord { id: p.new.id.clone(), ..t.clone() })
                    }
                    (_, None) => Some(p.new.clone()),
                    _ => return Err(missing()),
                };
                if let Some(rec) = rec {
                    let plan = Planned {
                        triple: put.triple,
                        action: NodeAction::Put(rec),
                        job: RefsJob::None,
                        drop_refs: None,
                    };
                    upsert(planned, plan);
                }
            }
            None => return Err(missing()),
        }

        // a node the source has at the old key, not another moved one: the table put it,
        // but for a group in place of a group, which it reads as one group
        if let Some(s) = put.at_old.source.clone()
            && !ids.contains(&s.id)
        {
            let put_there = planned
                .binary_search_by(|plan| plan.triple.key.cmp(&s.key))
                .ok()
                .and_then(|i| planned.get(i))
                .is_some_and(|plan| plan.action == NodeAction::Put(s.clone()));
            if !put_there {
                if !(is_group(&s) && is_group(&p.old)) {
                    return Err(invalid(format!(
                        "the move of {} leaves the source's node at its old path",
                        p.from
                    )));
                }
                let plan = Planned {
                    triple: put.at_old,
                    action: NodeAction::Put(s),
                    job: RefsJob::None,
                    drop_refs: None,
                };
                upsert(planned, plan);
            }
        }
    }
    Ok(())
}

/// Fails if a plan deletes the in-tree refs of an array that a plan puts: the refs
/// jobs would put refs inside a range they delete.
pub(super) fn check_refs_kept(planned: &[Planned]) -> RepositoryResult<()> {
    let put: HashSet<&NodeId> = planned
        .iter()
        .filter_map(|p| match &p.action {
            NodeAction::Put(r @ NodeRecord { body: RecordBody::Array(_), .. }) => {
                Some(&r.id)
            }
            _ => None,
        })
        .collect();
    match planned.iter().find_map(|p| p.drop_refs.as_ref().filter(|id| put.contains(id)))
    {
        Some(id) => {
            Err(invalid(format!("the merge deletes the refs of array {id} and puts it")))
        }
        None => Ok(()),
    }
}

/// The node mutations of finished plans.
pub(super) fn node_mutations(planned: Vec<Planned>) -> Vec<Mutation<NodeRecord>> {
    planned
        .into_iter()
        .filter_map(|plan| match plan.action {
            NodeAction::Keep => None,
            NodeAction::Put(rec) if plan.triple.target.as_ref() == Some(&rec) => None,
            NodeAction::Put(rec) => Some(Mutation::Put(plan.triple.key, rec)),
            NodeAction::Delete => Some(Mutation::Delete(plan.triple.key)),
        })
        .collect()
}

/// Classifies every triple (design doc 021): the source-deleted
/// groups first, then the table, then nodes under arrays. A conflict decides the
/// triples in its scope. Then the moves (design doc 022): a node moved the same way
/// on both sides is compared at its new key; a move of the source's is taken when the
/// target left the moved nodes alone and no conflict's scope has their paths; a move
/// of the target's is left alone when the source didn't touch the moved nodes and no
/// conflict's scope has their paths. Any other move fails the merge.
pub(super) async fn classify(
    snaps: &Snapshots<'_>,
    mut triples: Vec<Triple>,
) -> RepositoryResult<Classified> {
    let source_moves = Moves::pair(
        triples.iter().map(|t| (t.base.as_ref(), t.source.as_ref())),
        GroupIds::Tracked,
    )?;
    // read only when a move of the target's can meet the source's changes
    let mut target_moves = match target_moves_needed(&triples) {
        true => Some(find_target_moves(snaps).await?),
        false => None,
    };
    let same = SameMoves::find(&triples, &source_moves, target_moves.as_ref());
    let moved_bases = same.compare_at_new_keys(&mut triples)?;
    let paths: Vec<Path> = triples
        .iter()
        .map(|t| path_from_node_key(&t.key).or_repo())
        .collect::<Result<_, _>>()?;

    let mut conflicts = deleted_group_conflicts(snaps, &triples, &paths).await?;

    // rules 4 and 6 look for deleted ancestors in the target
    let wanted = triples
        .iter()
        .zip(&paths)
        .filter(|(t, _)| t.source.is_some() && t.target.is_none())
        .map(|(_, p)| p);
    let mut presence = presence(snaps, triples.iter().zip(&paths), wanted).await?;
    let refless = refless_arrays_on_both(snaps, &triples).await?;

    let classified: Vec<_> = triples
        .iter()
        .zip(&paths)
        .map(|(triple, path)| {
            classify_one(snaps, triple, path, &presence, &refless).boxed()
        })
        .collect();
    let outcomes: Vec<Outcome> =
        stream::iter(classified).buffered(REFS_COMPARISONS).try_collect().await?;
    conflicts.extend(outcomes.iter().filter_map(|o| match o {
        Outcome::Conflict(c) => Some(c.clone()),
        _ => None,
    }));

    // only these resolutions can put or delete a node where the target moved one
    let mut can_meet_target_moves = conflicts.iter().any(|c| {
        matches!(c.cause, Cause::DeletedVsChanged { .. } | Cause::CreatedOnBoth)
    });

    let mut moves = MoveConflicts::default();
    moves.extend(
        source_moves_changed_on_target(
            snaps,
            &triples,
            &source_moves,
            &same,
            target_moves.as_ref(),
        )
        .await?,
    );
    // the table read these moves' keys as deletes and creates: its conflicts there
    // are not asked about
    let read_as_moved = moves.old_paths();
    conflicts.retain(|c| !read_as_moved.covers(&c.path));
    let (mut kept, mut decided) = dedup(conflicts);

    // the arrays above the conflicts
    let above_conflicts: BTreeSet<Path> = kept
        .iter()
        .flat_map(|c| c.path.ancestors().skip(1))
        .filter(|p| !presence.contains_key(p))
        .collect();
    presence.extend(looked_up(snaps, above_conflicts).await?);
    let under_arrays: Vec<Conflict> = under_array_conflicts(
        snaps, &triples, &paths, &outcomes, &presence, &kept, &decided,
    )
    .await?;
    can_meet_target_moves |= !under_arrays.is_empty();
    let under_arrays: Vec<Conflict> =
        under_arrays.into_iter().filter(|c| !read_as_moved.covers(&c.path)).collect();
    if !under_arrays.is_empty() {
        for c in under_arrays {
            match kept.iter_mut().find(|k| k.path == c.path) {
                Some(k) => k.keys = KeyScope::Subtree,
                None => kept.push(c),
            }
        }
        (kept, decided) = dedup(kept);
    }

    // the resolution of a conflict can put the source's nodes where the target moved
    // them from, or delete where it moved them to
    if target_moves.is_none() && can_meet_target_moves {
        target_moves = Some(find_target_moves(snaps).await?);
    }
    if let Some(target) = &target_moves {
        moves.extend(moved_on_both_sides(&source_moves, target, &same));
        let touched = target_moves_touched(&triples, &paths, target, &same);
        if !touched.is_empty() {
            moves.extend(touched);
            // as for the source's moves: the table's conflicts there are not asked about
            let read_as_moved = moves.old_paths();
            kept.retain(|c| !read_as_moved.covers(&c.path));
            (kept, decided) = dedup(kept);
        }
    }

    // a move with a path in a conflict's scope fails too
    for p in source_moves.iter().filter(|p| !same.has(p)) {
        if decided.covers(&p.from) || decided.covers(&p.to) {
            moves.add(moved_by_source(unit_of(&source_moves, &same, p)));
        }
    }
    if let Some(target) = &target_moves {
        for q in target.iter().filter(|q| !same.has(q)) {
            if decided.covers(&q.from) || decided.covers(&q.to) {
                moves.add(moved_by_target(unit_of(target, &same, q)));
            }
        }
    }
    let moved_keys = moves.all_paths();
    // a failing move fails the merge: the other moves are not taken either
    let puts = match moves.0.is_empty() {
        true => Some(moved_puts(snaps, &triples, &source_moves, &same).await?),
        false => None,
    };

    let mut planned = Vec::new();
    for ((triple, path), outcome) in triples.into_iter().zip(&paths).zip(outcomes) {
        if decided.covers(path) || moved_keys.covers(path) {
            continue;
        }
        match outcome {
            Outcome::Plan { action: NodeAction::Keep, drop_refs: None, .. } => {}
            Outcome::Plan { action, job, drop_refs } => {
                planned.push(Planned { triple, action, job, drop_refs });
            }
            Outcome::Conflict(c) => {
                return Err(invalid(format!("the conflict at {} was lost", c.path)));
            }
            Outcome::Unsupported(what) => {
                return crate::repository::unsupported_in_ic3(what);
            }
        }
    }
    if let Some(puts) = puts {
        take_moves(puts, &mut planned)?;
    }
    Ok(Classified {
        planned,
        conflicts: kept,
        moves: moves.0.into_values().collect(),
        moved_bases,
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::{
        Repository,
        format::{format_constants::SpecVersionBin, snapshot::ArrayShape},
        new_in_memory_storage,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn group_json() -> Bytes {
        Bytes::from_static(br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#)
    }

    /// A group against an array at one path decides the group's children too: the
    /// source's new children under it are not planned.
    #[tokio::test]
    async fn group_against_array_decides_the_subtree() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(storage)
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let mut s = repo.writable_session("main").await?;
        s.add_group(Path::new("/g")?, group_json()).await?;
        let m = s.commit("m").execute().await?;
        repo.create_branch("dev", &m).await?;

        let array =
            br#"{"zarr_format":3,"node_type":"array","shape":[2],"data_type":"int32",
            "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},
            "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
            "fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}"#;
        let mut s = repo.writable_session("main").await?;
        let shape = ArrayShape::new([(2, 1)]).ok_or("shape")?;
        s.add_array(Path::new("/n")?, shape, None, Bytes::from_static(array)).await?;
        let t = s.commit("t").execute().await?;
        let mut s = repo.writable_session("dev").await?;
        for p in ["/n", "/n/c", "/n/c/d"] {
            s.add_group(Path::new(p)?, group_json()).await?;
        }
        let src = s.commit("s").execute().await?;

        let am = repo.asset_manager();
        let (base, target, source) = (
            am.fetch_snapshot_v3(&m).await?,
            am.fetch_snapshot_v3(&t).await?,
            am.fetch_snapshot_v3(&src).await?,
        );
        let snaps = Snapshots { am, base: &base, target: &target, source: &source };
        let triples = source_changes(&snaps).await?;
        assert_eq!(triples.len(), 3);
        let Classified { planned, conflicts, moves, .. } =
            classify(&snaps, triples).await?;
        assert!(moves.is_empty(), "{moves:?}");
        assert_eq!(
            conflicts,
            [Conflict {
                path: Path::new("/n")?,
                cause: Cause::CreatedOnBoth,
                keys: KeyScope::Subtree
            }]
        );
        assert!(planned.is_empty(), "{planned:?}");
        Ok(())
    }

    /// Review 1, F9.1: an array id both deleted and put in one merge is an error, not
    /// a refs-tree batch with a range delete and puts of the same id.
    #[tokio::test]
    async fn an_array_id_deleted_and_put_is_invalid() -> TestResult {
        let storage = new_in_memory_storage().await?;
        let repo = Repository::create(storage)
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await?;
        let array =
            br#"{"zarr_format":3,"node_type":"array","shape":[2],"data_type":"int32",
            "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1]}},
            "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
            "fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}"#;
        let mut s = repo.writable_session("main").await?;
        let shape = ArrayShape::new([(2, 1)]).ok_or("shape")?;
        s.add_array(Path::new("/a")?, shape, None, Bytes::from_static(array)).await?;
        let m = s.commit("m").execute().await?;
        let am = repo.asset_manager();
        let snap = am.fetch_snapshot_v3(&m).await?;
        let at_a =
            read::existing_record(am, &snap, &Path::new("/a")?).await?.ok_or("no /a")?;
        let at_b = NodeRecord { key: node_key(&Path::new("/b")?), ..at_a.clone() };

        let delete = |drop_refs| Planned {
            triple: Triple {
                key: at_a.key.clone(),
                base: Some(at_a.clone()),
                target: Some(at_a.clone()),
                source: None,
            },
            action: NodeAction::Delete,
            job: RefsJob::None,
            drop_refs,
        };
        let put = |rec: &NodeRecord| Planned {
            triple: Triple {
                key: rec.key.clone(),
                base: None,
                target: None,
                source: Some(rec.clone()),
            },
            action: NodeAction::Put(rec.clone()),
            job: RefsJob::CopyAll,
            drop_refs: None,
        };
        let moved = [delete(Some(at_a.id.clone())), put(&at_b)];
        let err = check_refs_kept(&moved).err().ok_or("the plans must be refused")?;
        assert!(
            matches!(
                err.kind,
                crate::repository::RepositoryErrorKind::FormatError(
                    crate::format::IcechunkFormatErrorKind::V3(
                        crate::format::v3::V3Error::Invalid(_)
                    )
                )
            ),
            "{err}"
        );
        // another id, or a delete that keeps the refs, is fine
        let other = NodeRecord { id: NodeId::random(), ..at_b.clone() };
        check_refs_kept(&[delete(Some(at_a.id.clone())), put(&other)])?;
        check_refs_kept(&[delete(None), put(&at_b)])?;
        Ok(())
    }
}
