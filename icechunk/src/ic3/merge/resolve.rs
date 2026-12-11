//! Conflict resolutions (design doc 021, "Conflicts"): asking the resolver, and the
//! plans its answers for node conflicts give.

use std::collections::{BTreeMap, HashMap};

use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream, try_join};

use super::{
    SessionResultExt as _, Snapshots,
    chunks::refs_differ,
    nodes::{
        Conflict, KeyScope, NodeAction, Planned, REFS_COMPARISONS, RefsJob, Triple,
        in_tree_id, with_meta, without_refs,
    },
    resolver::{
        ArrayRef, Cause, ChunkCollision, ChunkResolution, ChunksConflict,
        ChunksResolution, MergeConflictResolver, MetadataConflict, MetadataResolution,
        NodeConflict, NodeMetadata, NodeResolution, SolverContext, SolverError,
        UnresolvedConflict,
    },
};
use crate::{
    format::{
        Path,
        snapshot::ArrayShape,
        v3::{
            fields::split_doc,
            keys::node_key,
            record::{ArrayMeta, NodeRecord, RecordBody},
        },
    },
    ic3::{
        invalid,
        logical::{in_tree, meta, same_node},
        read,
    },
    repository::{
        RepositoryError, RepositoryErrorKind, RepositoryResult,
        session_to_repository_error,
    },
    session::SessionError,
    store::parse_zarr_json,
};

/// The resolver of a merge and the node layer's answers so far.
pub(super) struct Resolving<'a> {
    resolver: &'a dyn MergeConflictResolver,
    ctx: &'a SolverContext<'a>,
    /// By node key.
    asked: HashMap<Vec<u8>, NodeResolution>,
}

/// Repository and session errors the resolver passes on keep their kind, so callers
/// can tell transient ones apart; anything else is the resolver's own failure.
fn resolver_error(e: SolverError) -> RepositoryError {
    let e = match e.downcast::<RepositoryError>() {
        Ok(e) => return *e,
        Err(e) => e,
    };
    match e.downcast::<SessionError>() {
        Ok(e) => session_to_repository_error(*e),
        Err(e) => RepositoryError::capture(RepositoryErrorKind::MergeResolverError(
            e.to_string(),
        )),
    }
}

fn invalid_resolution(path: &Path, reason: impl Into<String>) -> RepositoryError {
    RepositoryError::capture(RepositoryErrorKind::InvalidMergeResolution {
        path: path.clone(),
        reason: reason.into(),
    })
}

impl<'a> Resolving<'a> {
    pub(super) fn new(
        resolver: &'a dyn MergeConflictResolver,
        ctx: &'a SolverContext<'a>,
    ) -> Self {
        Self { resolver, ctx, asked: HashMap::new() }
    }

    /// The node layer's answer for the node at `key`, if it was asked.
    pub(super) fn asked(&self, key: &[u8]) -> Option<NodeResolution> {
        self.asked.get(key).copied()
    }

    pub(super) async fn node(
        &mut self,
        key: &[u8],
        conflict: &NodeConflict<'_>,
    ) -> RepositoryResult<NodeResolution> {
        let answer = self
            .resolver
            .resolve_node(self.ctx, conflict)
            .await
            .map_err(resolver_error)?;
        self.asked.insert(key.to_vec(), answer);
        Ok(answer)
    }

    pub(super) async fn metadata(
        &self,
        conflict: &MetadataConflict<'_>,
    ) -> RepositoryResult<MetadataResolution> {
        self.resolver.resolve_metadata(self.ctx, conflict).await.map_err(resolver_error)
    }

    pub(super) async fn chunks(
        &self,
        conflict: ChunksConflict<'_>,
    ) -> RepositoryResult<ChunksResolution> {
        self.resolver.resolve_chunks(self.ctx, conflict).await.map_err(resolver_error)
    }

    pub(super) async fn chunk(
        &self,
        array: &ArrayRef<'_>,
        collision: &ChunkCollision,
    ) -> RepositoryResult<ChunkResolution> {
        self.resolver
            .resolve_chunk(self.ctx, array, collision)
            .await
            .map_err(resolver_error)
    }
}

/// A conflict of the node phase with the records at its path.
struct At {
    conflict: Conflict,
    key: Vec<u8>,
    base: Option<NodeRecord>,
    target: Option<NodeRecord>,
    source: Option<NodeRecord>,
}

/// Asks the resolver about the node conflicts and adds the plans of their resolutions,
/// for the keys they decide, to `planned`, which stays in key order. Returns the
/// conflicts left unresolved. `moved_bases`: the base records the classification
/// compared with in place of the base snapshot's (nodes both sides moved the same way).
pub(super) async fn node_conflicts(
    snaps: &Snapshots<'_>,
    resolving: &mut Resolving<'_>,
    conflicts: Vec<Conflict>,
    moved_bases: &HashMap<Vec<u8>, Option<NodeRecord>>,
    planned: &mut Vec<Planned>,
) -> RepositoryResult<Vec<UnresolvedConflict>> {
    let paths: Vec<Path> = conflicts.iter().map(|c| c.path.clone()).collect();
    let (bases, targets, sources) = try_join!(
        read::existing_records(snaps.am, snaps.base, &paths),
        read::existing_records(snaps.am, snaps.target, &paths),
        read::existing_records(snaps.am, snaps.source, &paths)
    )
    .or_repository()?;
    let mut unresolved = Vec::new();
    for (conflict, ((base, target), source)) in
        conflicts.into_iter().zip(bases.into_iter().zip(targets).zip(sources))
    {
        let key = node_key(&conflict.path);
        let base = moved_bases.get(&key).cloned().unwrap_or(base);
        let at = At { conflict, key, base, target, source };
        match resolve(snaps, resolving, &at).await? {
            Some(plans) => planned.extend(plans),
            None => unresolved.push(UnresolvedConflict {
                path: at.conflict.path,
                cause: at.conflict.cause,
                chunks: None,
                target_moved_to: None,
                source_moved_to: None,
            }),
        }
    }
    // a conflict's scope holds no planned key
    planned.sort_by(|a, b| a.triple.key.cmp(&b.triple.key));
    if let Some(w) = planned.windows(2).find(|w| w[0].triple.key == w[1].triple.key) {
        let path = &w[0].triple.key;
        return Err(invalid(format!("two plans for the node key {path:?}")));
    }
    Ok(unresolved)
}

/// The plans of one conflict, `None` if it is left unresolved.
async fn resolve(
    snaps: &Snapshots<'_>,
    resolving: &mut Resolving<'_>,
    at: &At,
) -> RepositoryResult<Option<Vec<Planned>>> {
    let (path, cause) = (&at.conflict.path, at.conflict.cause);
    if matches!(cause, Cause::MovedVsChanged { .. } | Cause::MovedOnBoth) {
        return Err(invalid(format!("the move conflict at {path} reached the resolver")));
    }
    let node = NodeConflict {
        path,
        cause,
        base: at.base.as_ref().map(NodeRecord::node_type),
        target: at.target.as_ref().map(NodeRecord::node_type),
        source: at.source.as_ref().map(NodeRecord::node_type),
    };
    let answer = match resolving.node(&at.key, &node).await? {
        NodeResolution::Fail => return Ok(None),
        NodeResolution::TakeTarget => return Ok(Some(Vec::new())),
        NodeResolution::TakeSource => return as_on_source(snaps, at).await.map(Some),
        NodeResolution::Inspect => {
            if !metadata_layer_applies(snaps, at).await? {
                return Ok(None);
            }
            let [base, target, source] = [&at.base, &at.target, &at.source]
                .map(|r| r.as_ref().map(NodeMetadata::of));
            let conflict = MetadataConflict {
                path,
                cause,
                base: base.as_ref(),
                target: target.as_ref(),
                source: source.as_ref(),
            };
            resolving.metadata(&conflict).await?
        }
    };
    let plans = match (cause, answer) {
        (_, MetadataResolution::Fail) => return Ok(None),
        (Cause::MetadataChangedOnBoth | Cause::MetadataVsChunks { .. }, answer) => {
            let (Some(b), Some(t), Some(s)) = (&at.base, &at.target, &at.source) else {
                return Err(invalid(format!(
                    "a metadata conflict at {path} without a node"
                )));
            };
            let rec = match answer {
                MetadataResolution::TakeSource => with_meta(t, s)?,
                MetadataResolution::Replace(m) => with_metadata(path, t, &m)?,
                _ => t.clone(),
            };
            vec![blend(snaps, at, (b, t, s), rec).await?]
        }
        (Cause::CreatedOnBoth, MetadataResolution::TakeTarget) => Vec::new(),
        (Cause::CreatedOnBoth, MetadataResolution::TakeSource) => {
            as_on_source(snaps, at).await?
        }
        (Cause::CreatedOnBoth, MetadataResolution::Replace(m)) => match &at.target {
            Some(t @ NodeRecord { body: RecordBody::Group, .. })
                if matches!(
                    &at.source,
                    Some(NodeRecord { body: RecordBody::Group, .. })
                ) =>
            {
                vec![put(at, with_metadata(path, t, &m)?, RefsJob::None)]
            }
            _ => {
                return Err(invalid_resolution(
                    path,
                    "a replaced metadata for nodes created on both sides needs two groups",
                ));
            }
        },
        (
            Cause::DeletedVsChanged { .. }
            | Cause::SameChunks
            | Cause::MovedVsChanged { .. }
            | Cause::MovedOnBoth,
            _,
        ) => {
            return Err(invalid(format!(
                "the metadata layer answered for {path}, whose cause it can't resolve"
            )));
        }
    };
    Ok(Some(plans))
}

/// Whether the metadata layer is asked after `Inspect`: only where the answer can't
/// decide chunks. For arrays created on both sides with chunks, and for a deleted node,
/// it would decide them too, so such conflicts stay unresolved.
async fn metadata_layer_applies(
    snaps: &Snapshots<'_>,
    at: &At,
) -> RepositoryResult<bool> {
    let path = &at.conflict.path;
    match at.conflict.cause {
        Cause::MetadataChangedOnBoth | Cause::MetadataVsChunks { .. } => Ok(true),
        Cause::DeletedVsChanged { .. } => Ok(false),
        Cause::CreatedOnBoth => match (&at.target, &at.source) {
            (
                Some(NodeRecord { body: RecordBody::Group, .. }),
                Some(NodeRecord { body: RecordBody::Group, .. }),
            ) => Ok(true),
            (
                Some(t @ NodeRecord { body: RecordBody::Array(_), .. }),
                Some(s @ NodeRecord { body: RecordBody::Array(_), .. }),
            ) => Ok(without_refs(snaps.am, snaps.target, t).await?
                && without_refs(snaps.am, snaps.source, s).await?),
            _ => Ok(false),
        },
        Cause::SameChunks => {
            Err(invalid(format!("a chunks conflict at {path} in the node phase")))
        }
        Cause::MovedVsChanged { .. } | Cause::MovedOnBoth => {
            Err(invalid(format!("the move conflict at {path} reached the resolver")))
        }
    }
}

fn shape_of(rec: &NodeRecord) -> Option<&ArrayShape> {
    match &rec.body {
        RecordBody::Group => None,
        RecordBody::Array(a) => Some(&a.shape),
    }
}

fn put(at: &At, rec: NodeRecord, job: RefsJob) -> Planned {
    Planned {
        triple: Triple {
            key: at.key.clone(),
            base: at.base.clone(),
            target: at.target.clone(),
            source: at.source.clone(),
        },
        action: NodeAction::Put(rec),
        job,
        drop_refs: None,
    }
}

/// `rec`, the target's node with the merge's metadata, with refs merged as rule 10
/// merges them, for whatever shape the metadata has.
async fn blend(
    snaps: &Snapshots<'_>,
    at: &At,
    (b, t, s): (&NodeRecord, &NodeRecord, &NodeRecord),
    rec: NodeRecord,
) -> RepositoryResult<Planned> {
    if !same_node(t, s) || !same_node(t, b) {
        return Err(invalid(format!(
            "a metadata conflict at {} of two nodes",
            at.conflict.path
        )));
    }
    let job = match shape_of(&rec) {
        None => RefsJob::None,
        Some(shape) => {
            let (sr, tr) = try_join!(
                refs_differ(snaps.am, (snaps.source, s), (snaps.base, b)),
                refs_differ(snaps.am, (snaps.target, t), (snaps.base, b))
            )?;
            if !sr {
                if Some(shape) == shape_of(t) { RefsJob::None } else { RefsJob::Regrid }
            } else if !tr && Some(shape) == shape_of(s) {
                RefsJob::FromSource
            } else {
                RefsJob::ThreeWay
            }
        }
    };
    Ok(put(at, rec, job))
}

/// The node `rec` with the metadata `m`, which must have its type, and a shape for an
/// array.
fn with_metadata(
    path: &Path,
    rec: &NodeRecord,
    m: &NodeMetadata,
) -> RepositoryResult<NodeRecord> {
    if m.node_type != rec.node_type() {
        return Err(invalid_resolution(
            path,
            format!("metadata of a {:?} for a {:?}", m.node_type, rec.node_type()),
        ));
    }
    let (declared, array) = parse_zarr_json(&m.zarr_json)
        .map_err(|e| invalid_resolution(path, format!("zarr.json: {e}")))?;
    if declared != m.node_type {
        return Err(invalid_resolution(
            path,
            format!("zarr.json of a {declared:?} for metadata of a {:?}", m.node_type),
        ));
    }
    if let Some((shape, dimension_names)) = array
        && (m.shape.as_ref() != Some(&shape) || m.dimension_names != dimension_names)
    {
        return Err(invalid_resolution(
            path,
            "the shape or dimension names differ from the zarr.json's",
        ));
    }
    let doc = split_doc(&m.zarr_json)
        .map_err(|e| invalid_resolution(path, format!("zarr.json: {e}")))?;
    let body = match &rec.body {
        RecordBody::Group => RecordBody::Group,
        RecordBody::Array(a) => {
            let shape = m.shape.clone().ok_or_else(|| {
                invalid_resolution(path, "array metadata without a shape")
            })?;
            RecordBody::Array(ArrayMeta {
                shape,
                dimension_names: m.dimension_names.clone(),
                ..a.clone()
            })
        }
    };
    Ok(NodeRecord { key: rec.key.clone(), id: rec.id.clone(), doc, body })
}

/// Node layer `TakeSource`: every key the conflict decides as on the source, its
/// records and their refs.
async fn as_on_source(snaps: &Snapshots<'_>, at: &At) -> RepositoryResult<Vec<Planned>> {
    let (targets, sources) = match at.conflict.keys {
        KeyScope::Node
            if matches!(&at.target, Some(NodeRecord { body: RecordBody::Group, .. }))
                && !matches!(
                    &at.source,
                    Some(NodeRecord { body: RecordBody::Group, .. })
                ) =>
        {
            return Err(invalid(format!(
                "the conflict at {} would leave the target's children without a group",
                at.conflict.path
            )));
        }
        KeyScope::Node => {
            (at.target.iter().cloned().collect(), at.source.iter().cloned().collect())
        }
        KeyScope::Subtree => {
            let p = &at.conflict.path;
            try_join!(
                read::existing_descendants(snaps.am, snaps.target, p),
                read::existing_descendants(snaps.am, snaps.source, p)
            )
            .or_repository()?
        }
    };
    let mut sides: BTreeMap<Vec<u8>, (Option<NodeRecord>, Option<NodeRecord>)> =
        BTreeMap::new();
    for t in targets {
        let key = t.key.clone();
        sides.entry(key).or_default().0 = Some(t);
    }
    for s in sources {
        let key = s.key.clone();
        sides.entry(key).or_default().1 = Some(s);
    }
    let plans: Vec<_> = sides
        .into_iter()
        .map(|(key, (t, s))| from_source(snaps, key, t, s).boxed())
        .collect();
    stream::iter(plans)
        .buffered(REFS_COMPARISONS)
        .try_filter_map(|plan| futures::future::ready(Ok(plan)))
        .try_collect()
        .await
}

/// The plan that makes `key` as on the source; `None` if it already is. The plan's
/// jobs don't read the base, which it doesn't carry.
async fn from_source(
    snaps: &Snapshots<'_>,
    key: Vec<u8>,
    target: Option<NodeRecord>,
    source: Option<NodeRecord>,
) -> RepositoryResult<Option<Planned>> {
    let (action, job, drop_refs) = match (&target, &source) {
        (None, None) => return Ok(None),
        (Some(t), None) => (NodeAction::Delete, RefsJob::None, in_tree_id(t)),
        (Some(t), Some(s)) if same_node(t, s) => {
            if meta(t) == meta(s)
                && !refs_differ(snaps.am, (snaps.target, t), (snaps.source, s)).await?
            {
                return Ok(None);
            }
            match s.body {
                // groups are identified by path: the target's id stays
                RecordBody::Group => (
                    NodeAction::Put(NodeRecord { id: t.id.clone(), ..s.clone() }),
                    RefsJob::None,
                    None,
                ),
                RecordBody::Array(_) => {
                    (NodeAction::Put(s.clone()), RefsJob::ReplaceWithSource, None)
                }
            }
        }
        (t, Some(s)) => (
            NodeAction::Put(s.clone()),
            if in_tree(s) { RefsJob::CopyAll } else { RefsJob::None },
            t.as_ref().and_then(in_tree_id),
        ),
    };
    let triple = Triple { key, base: None, target, source };
    Ok(Some(Planned { triple, action, job, drop_refs }))
}
