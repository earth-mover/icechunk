//! The merge conflict resolver interface and the basic resolver.

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use serde_json::{Map, Value};

use crate::{
    format::{
        ChunkIndices, NodeId, NodeType, Path,
        manifest::ChunkPayload,
        snapshot::{ArrayShape, DimensionName},
        v3::record::{NodeRecord, RecordBody},
    },
    session::Session,
    store::parse_zarr_json,
};

pub type SolverError = Box<dyn std::error::Error + Send + Sync + 'static>;
pub type SolverResult<T> = Result<T, SolverError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Side {
    Target,
    Source,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Cause {
    /// Both sides changed the node's metadata, with different results.
    MetadataChangedOnBoth,
    /// Both sides created a node at this path. An array deleted and created again
    /// counts as created, so the base can have a node at this path.
    CreatedOnBoth,
    /// One side deleted the node; the other changed it or something under it.
    /// Reported once, at the topmost deleted node. An array deleted and created
    /// again at the same path counts as deleted, so all three sides can have a node
    /// at this path.
    DeletedVsChanged { deleted_by: Side },
    /// One side changed the array's metadata; the other wrote chunks to it.
    MetadataVsChunks { metadata_changed_by: Side },
    /// Both sides wrote the same chunk.
    SameChunks,
    /// One side moved the node; the other changed or deleted it, or changed
    /// something under it. Never passed to a resolver.
    MovedVsChanged { moved_by: Side },
    /// Both sides moved the node, to different paths. Never passed to a resolver.
    MovedOnBoth,
}

/// Read-only sessions on the three snapshots.
#[derive(Clone, Copy, Debug)]
pub struct SolverContext<'a> {
    pub base: &'a Session,
    pub target: &'a Session,
    pub source: &'a Session,
}

// `None` in a conflict: nothing on that side.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeConflict<'a> {
    pub path: &'a Path,
    pub cause: Cause,
    pub base: Option<NodeType>,
    pub target: Option<NodeType>,
    pub source: Option<NodeType>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeResolution {
    /// The node is exactly as on that side: its metadata and all its chunks.
    TakeTarget,
    TakeSource,
    /// Decide in more detail: the solver is asked about the node's metadata
    /// and about its conflicting chunks, separately. A conflict whose metadata
    /// can't be decided apart from its chunks stays unresolved (see
    /// `resolve_metadata`).
    Inspect,
    /// Leave the conflict unresolved.
    Fail,
}

/// The user-visible metadata of a node: no chunk refs.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeMetadata {
    pub node_type: NodeType,
    pub zarr_json: Bytes,
    /// Arrays only.
    pub shape: Option<ArrayShape>,
    pub dimension_names: Option<Vec<DimensionName>>,
}

impl NodeMetadata {
    pub(crate) fn of(rec: &NodeRecord) -> Self {
        let (shape, dimension_names) = match &rec.body {
            RecordBody::Group => (None, None),
            RecordBody::Array(meta) => {
                (Some(meta.shape.clone()), meta.dimension_names.clone())
            }
        };
        Self {
            node_type: rec.node_type(),
            zarr_json: Bytes::from(rec.zarr_json()),
            shape,
            dimension_names,
        }
    }

    /// The metadata a `zarr.json` document declares: its node type and, for an
    /// array, its shape and dimension names.
    pub fn from_zarr_json(zarr_json: Bytes) -> Result<Self, String> {
        let (node_type, array) = parse_zarr_json(&zarr_json)?;
        let (shape, dimension_names) = match array {
            Some((shape, dimension_names)) => (Some(shape), dimension_names),
            None => (None, None),
        };
        Ok(Self { node_type, zarr_json, shape, dimension_names })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct MetadataConflict<'a> {
    pub path: &'a Path,
    pub cause: Cause,
    pub base: Option<&'a NodeMetadata>,
    pub target: Option<&'a NodeMetadata>,
    pub source: Option<&'a NodeMetadata>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum MetadataResolution {
    TakeTarget,
    TakeSource,
    Replace(NodeMetadata),
    Fail,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkCollision {
    pub coords: ChunkIndices,
    // FIXME: these are encoded chunks
    pub base: Option<ChunkPayload>,
    pub target: Option<ChunkPayload>,
    pub source: Option<ChunkPayload>,
}

/// The array a chunk collision belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArrayRef<'a> {
    pub path: &'a Path,
    pub node_id: &'a NodeId,
}

pub struct ChunksConflict<'a> {
    pub path: &'a Path,
    pub node_id: &'a NodeId,
    /// Every conflicting chunk of the array, read lazily.
    pub collisions: BoxStream<'a, SolverResult<ChunkCollision>>,
}

impl std::fmt::Debug for ChunksConflict<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunksConflict")
            .field("path", self.path)
            .field("node_id", self.node_id)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunksResolution {
    /// That side's version of every conflicting chunk of the array. Chunks
    /// without a conflict are not affected.
    TakeTarget,
    TakeSource,
    /// Decide chunk by chunk: the solver is asked once for each conflicting
    /// chunk of the array.
    PerChunk,
    /// Leave the conflict unresolved.
    Fail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkResolution {
    TakeTarget,
    TakeSource,
    Fail,
}

#[async_trait]
pub trait MergeConflictResolver: Send + Sync {
    /// Once per conflicting node.
    async fn resolve_node(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        Ok(NodeResolution::Inspect)
    }

    /// After `Inspect`, for `MetadataChangedOnBoth`, `MetadataVsChunks`, and
    /// `CreatedOnBoth` of two groups or of two arrays without chunks. For the
    /// other conflicts the answer would decide chunks too: they are resolved only
    /// by `resolve_node`, and stay unresolved after `Inspect`.
    async fn resolve_metadata(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        Ok(MetadataResolution::Fail)
    }

    /// After `Inspect`, once per array with conflicting chunks.
    async fn resolve_chunks(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        Ok(ChunksResolution::Fail)
    }

    /// After `PerChunk`, once per conflicting chunk of the array.
    async fn resolve_chunk(
        &self,
        _ctx: &SolverContext<'_>,
        _array: &ArrayRef<'_>,
        _collision: &ChunkCollision,
    ) -> SolverResult<ChunkResolution> {
        Ok(ChunkResolution::Fail)
    }
}

/// The chunks of an array conflict that was left unresolved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkConflicts {
    pub count: u64,
    /// At most [`ChunkConflicts::MAX_FIRST`] coordinates.
    pub first: Vec<ChunkIndices>,
}

impl ChunkConflicts {
    pub const MAX_FIRST: usize = 10;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnresolvedConflict {
    /// For a move conflict: where the base has the moved root.
    pub path: Path,
    pub cause: Cause,
    pub chunks: Option<ChunkConflicts>,
    pub target_moved_to: Option<Path>,
    pub source_moved_to: Option<Path>,
}

/// Where a move conflict's sides moved the node, for error messages: `moved to /b by
/// the target and to /c by the source`; `None` when neither side moved it.
pub fn moves_description(
    target_moved_to: Option<impl std::fmt::Display>,
    source_moved_to: Option<impl std::fmt::Display>,
) -> Option<String> {
    match (target_moved_to, source_moved_to) {
        (Some(target), Some(source)) => {
            Some(format!("moved to {target} by the target and to {source} by the source"))
        }
        (Some(target), None) => Some(format!("moved to {target} by the target")),
        (None, Some(source)) => Some(format!("moved to {source} by the source")),
        (None, None) => None,
    }
}

/// Fails every conflict: the four default methods.
#[derive(Clone, Copy, Debug, Default)]
pub struct Strict;

impl MergeConflictResolver for Strict {}

/// Resolves the conflicts that have an obvious answer; fails all others.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BasicMergeConflictResolver {
    /// Merge `attributes` changes of both sides when nothing else in the metadata
    /// conflicts, and take an attributes-only metadata change against chunk writes.
    pub merge_attributes: bool,
    /// That side's ref for every colliding chunk.
    pub on_chunk_conflict: Option<Side>,
}

#[async_trait]
impl MergeConflictResolver for BasicMergeConflictResolver {
    async fn resolve_metadata(
        &self,
        _ctx: &SolverContext<'_>,
        conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        if !self.merge_attributes {
            return Ok(MetadataResolution::Fail);
        }
        let resolution =
            match (conflict.cause, conflict.base, conflict.target, conflict.source) {
                (
                    Cause::MetadataChangedOnBoth,
                    Some(base),
                    Some(target),
                    Some(source),
                ) => {
                    match merge_attributes(
                        &base.zarr_json,
                        &target.zarr_json,
                        &source.zarr_json,
                    ) {
                        Some(doc) => MetadataResolution::Replace(NodeMetadata {
                            zarr_json: Bytes::from(doc),
                            ..target.clone()
                        }),
                        None => MetadataResolution::Fail,
                    }
                }
                (
                    Cause::MetadataVsChunks { metadata_changed_by },
                    Some(base),
                    target,
                    source,
                ) => {
                    let (changed, take) = match metadata_changed_by {
                        Side::Target => (target, MetadataResolution::TakeTarget),
                        Side::Source => (source, MetadataResolution::TakeSource),
                    };
                    match changed {
                        Some(changed)
                            if same_outside_attributes(
                                &base.zarr_json,
                                &changed.zarr_json,
                            ) =>
                        {
                            take
                        }
                        _ => MetadataResolution::Fail,
                    }
                }
                _ => MetadataResolution::Fail,
            };
        Ok(resolution)
    }

    async fn resolve_chunks(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        Ok(match self.on_chunk_conflict {
            Some(Side::Target) => ChunksResolution::TakeTarget,
            Some(Side::Source) => ChunksResolution::TakeSource,
            None => ChunksResolution::Fail,
        })
    }
}

const ATTRIBUTES: &str = "attributes";

/// A zarr.json document split into its `attributes` (`{}` when absent) and the rest.
fn split_attributes(doc: &[u8]) -> Option<(Map<String, Value>, Map<String, Value>)> {
    let Value::Object(mut rest) = serde_json::from_slice(doc).ok()? else {
        return None;
    };
    let attributes = match rest.remove(ATTRIBUTES) {
        None => Map::new(),
        Some(Value::Object(attributes)) => attributes,
        Some(_) => return None,
    };
    Some((rest, attributes))
}

/// The zarr.json document with `attributes` merged from both sides; `None` if a top-level key was
/// changed differently on both sides, or if anything outside `attributes` differs between the three
/// documents.
pub(crate) fn merge_attributes(
    base: &[u8],
    target: &[u8],
    source: &[u8],
) -> Option<Vec<u8>> {
    let (base_rest, base_attrs) = split_attributes(base)?;
    let (target_rest, target_attrs) = split_attributes(target)?;
    let (source_rest, source_attrs) = split_attributes(source)?;
    if base_rest != target_rest || base_rest != source_rest {
        return None;
    }

    let mut merged = target_attrs.clone();
    for key in base_attrs.keys().chain(target_attrs.keys()).chain(source_attrs.keys()) {
        let (b, t, s) =
            (base_attrs.get(key), target_attrs.get(key), source_attrs.get(key));
        if s == b || s == t {
            continue;
        }
        if t != b {
            return None;
        }
        match s {
            Some(s) => merged.insert(key.clone(), s.clone()),
            None => merged.remove(key),
        };
    }

    let mut doc = target_rest;
    doc.insert(ATTRIBUTES.to_string(), Value::Object(merged));
    serde_json::to_vec(&Value::Object(doc)).ok()
}

/// Whether two zarr.json documents are equal outside `attributes`.
pub(crate) fn same_outside_attributes(a: &[u8], b: &[u8]) -> bool {
    match (split_attributes(a), split_attributes(b)) {
        (Some((a, _)), Some((b, _))) => a == b,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::StreamExt as _;
    use icechunk_macros::tokio_test;
    use serde_json::{Value, json};

    use super::*;
    use crate::{
        Repository, format::format_constants::SpecVersionBin, new_in_memory_storage,
        repository::VersionInfo,
    };

    fn doc(v: &Value) -> Vec<u8> {
        serde_json::to_vec(v).unwrap()
    }

    fn array(attributes: Value) -> Value {
        let mut doc = json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [10, 10],
            "fill_value": 0,
        });
        doc["attributes"] = attributes;
        doc
    }

    fn merged(base: &Value, target: &Value, source: &Value) -> Option<Value> {
        merge_attributes(&doc(base), &doc(target), &doc(source))
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
    }

    #[test]
    fn disjoint_keys_merge() {
        let base = array(json!({"a": 1}));
        let target = array(json!({"a": 1, "t": "x"}));
        let source = array(json!({"a": 1, "s": [1, 2]}));
        assert_eq!(
            merged(&base, &target, &source),
            Some(array(json!({"a": 1, "t": "x", "s": [1, 2]})))
        );
    }

    #[test]
    fn key_removed_on_one_side_is_removed() {
        let base = array(json!({"a": 1, "b": 2}));
        let target = array(json!({"a": 1, "b": 2, "t": 0}));
        let source = array(json!({"b": 2}));
        assert_eq!(merged(&base, &target, &source), Some(array(json!({"b": 2, "t": 0}))));
        assert_eq!(merged(&base, &source, &target), Some(array(json!({"b": 2, "t": 0}))));
    }

    #[test]
    fn same_change_on_both_sides_merges() {
        let base = array(json!({"a": 1}));
        let target = array(json!({"a": {"x": [1, 2]}, "t": 1}));
        let source = array(json!({"a": {"x": [1, 2]}}));
        assert_eq!(
            merged(&base, &target, &source),
            Some(array(json!({"a": {"x": [1, 2]}, "t": 1})))
        );
        let removed = array(json!({}));
        assert_eq!(merged(&base, &removed, &removed), Some(removed.clone()));
    }

    #[test]
    fn different_changes_to_the_same_key_fail() {
        let base = array(json!({"a": 1}));
        assert_eq!(merged(&base, &array(json!({"a": 2})), &array(json!({"a": 3}))), None);
        // added on both sides with different values
        assert_eq!(
            merged(
                &base,
                &array(json!({"a": 1, "n": 1})),
                &array(json!({"a": 1, "n": 2}))
            ),
            None
        );
    }

    #[test]
    fn removed_on_one_side_and_changed_on_the_other_fails() {
        let base = array(json!({"a": 1}));
        assert_eq!(merged(&base, &array(json!({})), &array(json!({"a": 2}))), None);
        assert_eq!(merged(&base, &array(json!({"a": 2})), &array(json!({}))), None);
    }

    #[test]
    fn differences_outside_attributes_fail() {
        let base = array(json!({"a": 1}));
        let mut shape = array(json!({"a": 1, "x": 1}));
        shape["shape"] = json!([20, 10]);
        let mut fill = array(json!({"a": 1}));
        fill["fill_value"] = json!(1);
        let plain = array(json!({"a": 1, "y": 1}));
        for (b, t, s) in [
            (&base, &shape, &plain),
            (&base, &plain, &shape),
            (&shape, &plain, &plain),
            (&base, &fill, &plain),
            (&base, &plain, &fill),
            (&fill, &plain, &plain),
        ] {
            assert_eq!(merged(b, t, s), None);
        }
    }

    #[test]
    fn missing_attributes_are_empty() {
        let mut base = array(json!({}));
        base.as_object_mut().unwrap().remove("attributes");
        let target = array(json!({"t": 1}));
        let source = array(json!({"s": 1}));
        assert_eq!(merged(&base, &target, &source), Some(array(json!({"t": 1, "s": 1}))));
        let mut empty = array(json!({}));
        empty.as_object_mut().unwrap().remove("attributes");
        assert_eq!(merged(&base, &empty, &source), Some(array(json!({"s": 1}))));
        assert!(same_outside_attributes(&doc(&base), &doc(&array(json!({})))));
    }

    #[test]
    fn unparseable_documents_fail() {
        let base = doc(&array(json!({})));
        assert_eq!(merge_attributes(b"{", &base, &base), None);
        assert_eq!(merge_attributes(&base, b"[]", &base), None);
        assert!(!same_outside_attributes(b"{", &base));
        let bad_attributes = doc(&array(json!([1])));
        assert_eq!(merge_attributes(&base, &bad_attributes, &base), None);
    }

    #[test]
    fn node_metadata_from_zarr_json() {
        let group = Bytes::from_static(br#"{"zarr_format":3,"node_type":"group"}"#);
        assert_eq!(
            NodeMetadata::from_zarr_json(group.clone()),
            Ok(NodeMetadata {
                node_type: NodeType::Group,
                zarr_json: group,
                shape: None,
                dimension_names: None,
            })
        );

        let array = Bytes::from(doc(&json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [10, 4],
            "data_type": "int32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [5, 4]}},
            "chunk_key_encoding": {"name": "default"},
            "fill_value": 0,
            "codecs": [{"name": "bytes"}],
            "dimension_names": ["x", null],
        })));
        assert_eq!(
            NodeMetadata::from_zarr_json(array.clone()),
            Ok(NodeMetadata {
                node_type: NodeType::Array,
                zarr_json: array,
                shape: ArrayShape::new([(10, 2), (4, 1)]),
                dimension_names: Some(vec![
                    DimensionName::Name("x".to_string()),
                    DimensionName::NotSpecified
                ]),
            })
        );

        for bad in [&b"{"[..], br#"{"node_type":"nope"}"#, br#"{"node_type":"array"}"#] {
            assert!(NodeMetadata::from_zarr_json(Bytes::copy_from_slice(bad)).is_err());
        }
    }

    #[test]
    fn same_outside_attributes_ignores_key_order_and_attributes() {
        let a = br#"{"zarr_format":3,"node_type":"array","shape":[1,2],"fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little","x":1}}],"attributes":{"a":1}}"#;
        let b = br#"{"attributes":{"b":2},"codecs":[{"configuration":{"x":1,"endian":"little"},"name":"bytes"}],"fill_value":0,"shape":[1,2],"node_type":"array","zarr_format":3}"#;
        assert!(same_outside_attributes(a, b));
        let c = br#"{"zarr_format":3,"node_type":"array","shape":[2,1],"fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little","x":1}}]}"#;
        assert!(!same_outside_attributes(a, c));
    }

    fn metadata(v: &Value) -> NodeMetadata {
        NodeMetadata {
            node_type: NodeType::Array,
            zarr_json: Bytes::from(doc(v)),
            shape: None,
            dimension_names: None,
        }
    }

    async fn session() -> Session {
        let storage = new_in_memory_storage().await.unwrap();
        let repo = Repository::create(Arc::clone(&storage))
            .spec_version(SpecVersionBin::V3)
            .execute()
            .await
            .unwrap();
        repo.readonly_session(&VersionInfo::BranchTipRef("main".to_string()))
            .await
            .unwrap()
    }

    static NODE_ID: std::sync::LazyLock<NodeId> =
        std::sync::LazyLock::new(NodeId::random);

    fn array_ref(path: &Path) -> ArrayRef<'_> {
        ArrayRef { path, node_id: &NODE_ID }
    }

    fn no_chunks(path: &Path) -> ChunksConflict<'_> {
        ChunksConflict {
            path,
            node_id: &NODE_ID,
            collisions: futures::stream::empty().boxed(),
        }
    }

    #[tokio_test]
    async fn strict_and_default_basic_fail_everything() {
        let session = session().await;
        let ctx = SolverContext { base: &session, target: &session, source: &session };
        let path = Path::root();
        let base = metadata(&array(json!({})));
        let target = metadata(&array(json!({"t": 1})));
        let source = metadata(&array(json!({"s": 1})));
        let node = NodeConflict {
            path: &path,
            cause: Cause::MetadataChangedOnBoth,
            base: Some(NodeType::Array),
            target: Some(NodeType::Array),
            source: Some(NodeType::Array),
        };
        let meta = MetadataConflict {
            path: &path,
            cause: Cause::MetadataChangedOnBoth,
            base: Some(&base),
            target: Some(&target),
            source: Some(&source),
        };
        let collision = ChunkCollision {
            coords: ChunkIndices(vec![0]),
            base: None,
            target: None,
            source: None,
        };
        let resolvers: [&dyn MergeConflictResolver; 2] =
            [&Strict, &BasicMergeConflictResolver::default()];
        for resolver in resolvers {
            assert_eq!(
                resolver.resolve_node(&ctx, &node).await.unwrap(),
                NodeResolution::Inspect
            );
            assert_eq!(
                resolver.resolve_metadata(&ctx, &meta).await.unwrap(),
                MetadataResolution::Fail
            );
            assert_eq!(
                resolver.resolve_chunks(&ctx, no_chunks(&path)).await.unwrap(),
                ChunksResolution::Fail
            );
            assert_eq!(
                resolver
                    .resolve_chunk(&ctx, &array_ref(&path), &collision)
                    .await
                    .unwrap(),
                ChunkResolution::Fail
            );
        }
    }

    #[tokio_test]
    async fn basic_merges_attributes() {
        let session = session().await;
        let ctx = SolverContext { base: &session, target: &session, source: &session };
        let resolver =
            BasicMergeConflictResolver { merge_attributes: true, ..Default::default() };
        let path = Path::root();
        let base = metadata(&array(json!({"a": 1})));
        let target = NodeMetadata {
            dimension_names: Some(vec![DimensionName::NotSpecified]),
            ..metadata(&array(json!({"a": 1, "t": 1})))
        };
        let source = metadata(&array(json!({"a": 1, "s": 1})));
        let conflict = |cause, base, target, source| MetadataConflict {
            path: &path,
            cause,
            base,
            target,
            source,
        };

        let resolution = resolver
            .resolve_metadata(
                &ctx,
                &conflict(
                    Cause::MetadataChangedOnBoth,
                    Some(&base),
                    Some(&target),
                    Some(&source),
                ),
            )
            .await
            .unwrap();
        let MetadataResolution::Replace(replaced) = resolution else {
            panic!("expected Replace, got {resolution:?}");
        };
        assert_eq!(
            serde_json::from_slice::<Value>(&replaced.zarr_json).unwrap(),
            array(json!({"a": 1, "t": 1, "s": 1}))
        );
        assert_eq!(replaced.dimension_names, target.dimension_names);

        let clash = metadata(&array(json!({"a": 2})));
        let clash_target = metadata(&array(json!({"a": 3})));
        let missing_base =
            conflict(Cause::MetadataChangedOnBoth, None, Some(&target), Some(&source));
        let other_cause =
            conflict(Cause::CreatedOnBoth, Some(&base), Some(&target), Some(&source));
        for failing in [
            conflict(
                Cause::MetadataChangedOnBoth,
                Some(&base),
                Some(&clash_target),
                Some(&clash),
            ),
            missing_base,
            other_cause,
        ] {
            assert_eq!(
                resolver.resolve_metadata(&ctx, &failing).await.unwrap(),
                MetadataResolution::Fail
            );
        }
    }

    #[tokio_test]
    async fn basic_takes_attributes_change_against_chunks() {
        let session = session().await;
        let ctx = SolverContext { base: &session, target: &session, source: &session };
        let resolver =
            BasicMergeConflictResolver { merge_attributes: true, ..Default::default() };
        let path = Path::root();
        let base = metadata(&array(json!({"a": 1})));
        let attrs = metadata(&array(json!({"a": 2})));
        let mut resized_doc = array(json!({"a": 1}));
        resized_doc["shape"] = json!([20, 10]);
        let resized = metadata(&resized_doc);
        let vs_chunks = |side, target, source| MetadataConflict {
            path: &path,
            cause: Cause::MetadataVsChunks { metadata_changed_by: side },
            base: Some(&base),
            target,
            source,
        };
        for (conflict, expected) in [
            (
                vs_chunks(Side::Target, Some(&attrs), Some(&base)),
                MetadataResolution::TakeTarget,
            ),
            (
                vs_chunks(Side::Source, Some(&base), Some(&attrs)),
                MetadataResolution::TakeSource,
            ),
            (
                vs_chunks(Side::Target, Some(&resized), Some(&base)),
                MetadataResolution::Fail,
            ),
            (
                vs_chunks(Side::Source, Some(&base), Some(&resized)),
                MetadataResolution::Fail,
            ),
        ] {
            assert_eq!(
                resolver.resolve_metadata(&ctx, &conflict).await.unwrap(),
                expected
            );
        }
    }

    #[tokio_test]
    async fn basic_takes_chunks_of_the_configured_side() {
        let session = session().await;
        let ctx = SolverContext { base: &session, target: &session, source: &session };
        let path = Path::root();
        for (side, expected) in [
            (Some(Side::Target), ChunksResolution::TakeTarget),
            (Some(Side::Source), ChunksResolution::TakeSource),
            (None, ChunksResolution::Fail),
        ] {
            let resolver = BasicMergeConflictResolver {
                merge_attributes: false,
                on_chunk_conflict: side,
            };
            assert_eq!(
                resolver.resolve_chunks(&ctx, no_chunks(&path)).await.unwrap(),
                expected
            );
            let collision = ChunkCollision {
                coords: ChunkIndices(vec![0]),
                base: None,
                target: None,
                source: None,
            };
            assert_eq!(
                resolver
                    .resolve_chunk(&ctx, &array_ref(&path), &collision)
                    .await
                    .unwrap(),
                ChunkResolution::Fail
            );
        }
    }
}
