//! The node phase of a merge: what the source changed since the base, compared three
//! ways with the target, node by node.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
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
        NodeId, NodeType, Path,
        snapshot::{ArrayShape, DimensionName},
        v3::{
            fields::Doc,
            keys::{
                chunk_refs_range, group_prefix, node_key, path_from_node_key,
                prefix_successor,
            },
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    },
    ic3::{
        V3ResultExt as _,
        diff::diff_trees,
        invalid,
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

#[derive(Debug)]
pub(super) struct Classified {
    /// In key order, without the triples a conflict decides.
    pub planned: Vec<Planned>,
    /// Sorted by path, one per path; none under another one's subtree.
    pub conflicts: Vec<Conflict>,
}

/// Refs comparisons run at once.
pub(super) const REFS_COMPARISONS: usize = 16;

/// The source's changes since the base, with the target's records at their keys, in
/// key order (M5: in memory). An array whose only change is its in-tree refs is found
/// because commits and merges renew its `refs_stamp` then.
pub(super) async fn source_changes(
    snaps: &Snapshots<'_>,
) -> RepositoryResult<Vec<Triple>> {
    // FIXME(ic3): collected in memory (M5); stream them for huge merges.
    let changes: Vec<_> = diff_trees::<NodeRecord>(
        snaps.am,
        snaps.base,
        snaps.source,
        TreeSel::Nodes,
        Vec::new(),
        None,
    )
    .try_collect()
    .await?;
    let keys: Vec<Vec<u8>> = changes.iter().map(|c| c.key.clone()).collect();
    let reader = TreeReader::new(Arc::clone(snaps.am), snaps.target);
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

/// The metadata of a record (M6): node type, document, and for arrays shape,
/// dimension names and key order.
#[derive(PartialEq)]
pub(super) struct Meta<'a> {
    node_type: NodeType,
    doc: &'a Doc,
    shape: Option<&'a ArrayShape>,
    dimension_names: Option<&'a Vec<DimensionName>>,
    key_order: Option<&'a Vec<u8>>,
}

pub(super) fn meta(r: &NodeRecord) -> Meta<'_> {
    let array = match &r.body {
        RecordBody::Group => None,
        RecordBody::Array(a) => Some(a),
    };
    Meta {
        node_type: r.node_type(),
        doc: &r.doc,
        shape: array.map(|a| &a.shape),
        dimension_names: array.and_then(|a| a.dimension_names.as_ref()),
        key_order: array.and_then(|a| a.key_order.as_ref()),
    }
}

/// What makes two records the same node: a group is its path, an array its id.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Ident {
    Group,
    Array(NodeId),
}

fn ident(r: &NodeRecord) -> Ident {
    match r.body {
        RecordBody::Group => Ident::Group,
        RecordBody::Array(_) => Ident::Array(r.id.clone()),
    }
}

pub(super) fn same_node(x: &NodeRecord, y: &NodeRecord) -> bool {
    ident(x) == ident(y)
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

pub(super) fn in_tree(r: &NodeRecord) -> bool {
    matches!(&r.body, RecordBody::Array(ArrayMeta { refs: RecordRefs::InTree, .. }))
}

/// Whether two records carry the same `refs_stamp`, which isn't `None`.
pub(super) fn same_stamp(x: &NodeRecord, y: &NodeRecord) -> bool {
    match (&x.body, &y.body) {
        (RecordBody::Array(x), RecordBody::Array(y)) => {
            x.refs_stamp.is_some() && x.refs_stamp == y.refs_stamp
        }
        _ => false,
    }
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

/// Whether the target added or changed a node under `group` since the base; its
/// deletions there agree with a source that deleted the group. Arrays whose only
/// change is their in-tree refs show up through their renewed `refs_stamp`.
async fn target_changed_under(
    snaps: &Snapshots<'_>,
    group: &Path,
) -> RepositoryResult<bool> {
    let prefix = group_prefix(group);
    let hi = prefix_successor(&prefix);
    let (am, base, target) = (snaps.am, snaps.base, snaps.target);
    // in key order: the first change, or the first error, decides
    let mut changed = pin!(
        diff_trees::<NodeRecord>(am, base, target, TreeSel::Nodes, prefix, hi)
            .map_ok(move |change| match (change.old, change.new) {
                (_, None) => future::ready(Ok(false)).boxed(),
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
                let changed = group_touched || target_changed_under(snaps, path).await?;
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

/// Classifies every triple (design doc 021, merge plan Task 6): the source-deleted
/// groups first, then the table, then nodes under arrays. A conflict decides the
/// triples in its scope.
pub(super) async fn classify(
    snaps: &Snapshots<'_>,
    triples: Vec<Triple>,
) -> RepositoryResult<Classified> {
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
    let (mut kept, mut decided) = dedup(conflicts);

    // the arrays above the conflicts
    let above_conflicts: BTreeSet<Path> = kept
        .iter()
        .flat_map(|c| c.path.ancestors().skip(1))
        .filter(|p| !presence.contains_key(p))
        .collect();
    presence.extend(looked_up(snaps, above_conflicts).await?);
    let under_arrays = under_array_conflicts(
        snaps, &triples, &paths, &outcomes, &presence, &kept, &decided,
    )
    .await?;
    if !under_arrays.is_empty() {
        for c in under_arrays {
            match kept.iter_mut().find(|k| k.path == c.path) {
                Some(k) => k.keys = KeyScope::Subtree,
                None => kept.push(c),
            }
        }
        (kept, decided) = dedup(kept);
    }

    let mut planned = Vec::new();
    for ((triple, path), outcome) in triples.into_iter().zip(&paths).zip(outcomes) {
        if decided.covers(path) {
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
    Ok(Classified { planned, conflicts: kept })
}

/// Refuses a merge that deletes the in-tree refs of an array id and puts an array
/// with that id: a node moved on one side, which no API does yet. Its refs jobs would
/// put refs inside a range they delete.
pub(super) fn refuse_moves(planned: &[Planned]) -> RepositoryResult<()> {
    let dropped: HashSet<&NodeId> =
        planned.iter().filter_map(|p| p.drop_refs.as_ref()).collect();
    let moved = planned.iter().any(|p| {
        matches!(
            &p.action,
            NodeAction::Put(r @ NodeRecord { body: RecordBody::Array(_), .. })
                if dropped.contains(&r.id)
        )
    });
    if moved {
        // FIXME(ic3): node moves; keep the refs when the target's are untouched
        return crate::repository::unsupported_in_ic3("merging a moved array");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::{
        Repository, format::format_constants::SpecVersionBin, new_in_memory_storage,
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
        let Classified { planned, conflicts } = classify(&snaps, triples).await?;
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
    async fn an_array_id_deleted_and_put_is_unsupported() -> TestResult {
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
        let err = refuse_moves(&moved).err().ok_or("a move must be refused")?;
        assert!(
            matches!(err.kind, crate::repository::RepositoryErrorKind::Unsupported(_)),
            "{err}"
        );
        // another id, or a delete that keeps the refs, is fine
        let other = NodeRecord { id: NodeId::random(), ..at_b.clone() };
        refuse_moves(&[delete(Some(at_a.id.clone())), put(&other)])?;
        refuse_moves(&[delete(None), put(&at_b)])?;
        Ok(())
    }
}
