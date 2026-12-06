//! A model-based test of strict merges: random histories on a small pool of paths,
//! merged by the engine and, independently, by a model of the merge rules (design doc
//! 021, with the rulings taken during their implementation).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use bytes::Bytes;
use icechunk::{
    Repository,
    config::Ic3Config,
    format::{
        NodeId, Path, SnapshotId, manifest::ChunkPayload, snapshot::NodeData,
        v3::refs::packed_block_size,
    },
    ic3::merge::resolver::{Cause, ChunkConflicts, Side, UnresolvedConflict},
    new_in_memory_storage,
    repository::{MergeOptions, MergeOutcome, RepositoryErrorKind, VersionInfo},
    session::{Session, SessionErrorKind},
};
use proptest::{prelude::*, sample::Index, test_runner::TestCaseError};

use crate::test_ic3::{
    array_meta, chunk_coords, coords, create_v3_with, dims, group_meta, json, path,
    read_chunk, shape, small_tree_config, write_chunk,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATHS: [&str; 7] = ["/p", "/q", "/r", "/p/x", "/p/y", "/q/x", "/p/x/z"];
const ATTRS: [&str; 2] = ["a", "b"];
const GRID: [u64; 2] = [8, 8];
/// Distinct chunk values.
const VALUES: u8 = 3;
/// The most colliding coordinates a conflict lists.
const FIRST: usize = 10;

type Attrs = BTreeMap<String, i64>;
type Chunks = BTreeMap<(u32, u32), u8>;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Node {
    Group {
        attrs: Attrs,
    },
    /// `id` tells apart arrays created at the same path. `stamp` changes in every
    /// commit with a chunk op on the array, as `refs_stamp` does: it only decides
    /// whether the merge's node diff sees the array.
    Array {
        id: u64,
        attrs: Attrs,
        chunks: Chunks,
        stamp: u64,
    },
}

type Model = BTreeMap<String, Node>;

/// Model array ids → the engine's node ids, read back after each commit.
type NodeIds = HashMap<u64, NodeId>;

impl Node {
    fn attrs(&self) -> &Attrs {
        match self {
            Node::Group { attrs } | Node::Array { attrs, .. } => attrs,
        }
    }

    fn chunks(&self) -> Option<&Chunks> {
        match self {
            Node::Group { .. } => None,
            Node::Array { chunks, .. } => Some(chunks),
        }
    }

    fn doc(&self) -> Bytes {
        let attrs = serde_json::json!(self.attrs());
        match self {
            Node::Group { .. } => group_meta(&attrs),
            Node::Array { .. } => array_meta(&GRID, &attrs),
        }
    }
}

/// An operation on the node or chunk an `Index` picks among the valid ones; skipped
/// when there is none.
#[derive(Clone, Debug)]
enum Op {
    /// At a free path whose parent is a group; a group (`false`) or an array (`true`).
    Add(Index, bool, i64),
    /// Deletes a node and creates a group (`false`) or an array (`true`) there.
    Replace(Index, bool, i64),
    Delete(Index),
    SetAttr(Index, usize, i64),
    /// A chunk of an array, also to the value it has.
    WriteChunk(Index, (u32, u32), u8),
    /// One of an array's chunks.
    DeleteChunk(Index, Index),
    /// One of an array's chunks, written again with the value it has.
    RewriteChunk(Index, Index),
}

fn op() -> impl Strategy<Value = Op> {
    let at = any::<Index>();
    // a corner of the grid, so both sides often touch the same chunks
    let c = (0u32..3, 0u32..3);
    prop_oneof![
        6 => (at.clone(), any::<bool>(), 0i64..2).prop_map(|(i, a, v)| Op::Add(i, a, v)),
        3 => (at.clone(), any::<bool>(), 0i64..2).prop_map(|(i, a, v)| Op::Replace(i, a, v)),
        1 => at.clone().prop_map(Op::Delete),
        2 => (at.clone(), 0..ATTRS.len(), 0i64..3).prop_map(|(i, k, v)| Op::SetAttr(i, k, v)),
        6 => (at.clone(), c, 0..VALUES).prop_map(|(i, c, v)| Op::WriteChunk(i, c, v)),
        2 => (at.clone(), at.clone()).prop_map(|(i, c)| Op::DeleteChunk(i, c)),
        2 => (at.clone(), at).prop_map(|(i, c)| Op::RewriteChunk(i, c)),
    ]
}

/// The packed size of one one-byte inline ref: it fits the record, two don't.
fn one_ref_bytes() -> u64 {
    let one = ChunkPayload::Inline(Bytes::from_static(&[0]));
    let size = |n| packed_block_size(&vec![&one; n]).expect("inline refs pack") as u64;
    assert!(size(2) > size(1));
    size(1)
}

fn under(q: &str, p: &str) -> bool {
    q.strip_prefix(p).is_some_and(|rest| rest.starts_with('/'))
}

/// The ancestors of `p` and `p` itself, top-down, without the root.
fn lineage(p: &str) -> impl Iterator<Item = &str> {
    p.match_indices('/').skip(1).map(|(i, _)| &p[..i]).chain([p])
}

/// One branch's commit in the making: the session and the model it must match.
struct Commit<'a> {
    session: Session,
    model: Model,
    /// Arrays whose stamp this commit renewed.
    renewed: HashSet<u64>,
    /// Source of model array ids and stamps.
    counter: &'a mut u64,
}

impl Commit<'_> {
    fn fresh(&mut self) -> u64 {
        *self.counter += 1;
        *self.counter
    }

    async fn add(&mut self, p: &str, array: bool, v: i64) -> TestResult {
        let attrs = Attrs::from([(ATTRS[0].to_string(), v)]);
        let node = if array {
            let (id, stamp) = (self.fresh(), self.fresh());
            Node::Array { id, attrs, chunks: Chunks::new(), stamp }
        } else {
            Node::Group { attrs }
        };
        match &node {
            Node::Group { .. } => self.session.add_group(path(p), node.doc()).await?,
            Node::Array { .. } => {
                self.session.add_array(path(p), shape(&GRID), dims(), node.doc()).await?;
            }
        }
        self.model.insert(p.to_string(), node);
        Ok(())
    }

    async fn delete(&mut self, p: &str) -> TestResult {
        match &self.model[p] {
            Node::Group { .. } => self.session.delete_group(path(p)).await?,
            Node::Array { .. } => self.session.delete_array(path(p)).await?,
        }
        self.model.retain(|q, _| q != p && !under(q, p));
        Ok(())
    }

    /// The chunks of the array at `p`, about to change; renews its stamp once.
    fn chunk_op(&mut self, p: &str) -> &mut Chunks {
        let fresh = self.fresh();
        let Some(Node::Array { id, chunks, stamp, .. }) = self.model.get_mut(p) else {
            unreachable!("{p} is an array")
        };
        if self.renewed.insert(*id) {
            *stamp = fresh;
        }
        chunks
    }

    /// One of the paths that satisfy `valid`, if any.
    fn pick(
        &self,
        i: &Index,
        valid: impl Fn(&str, Option<&Node>) -> bool,
    ) -> Option<&'static str> {
        let paths: Vec<&'static str> =
            PATHS.into_iter().filter(|p| valid(p, self.model.get(*p))).collect();
        (!paths.is_empty()).then(|| *i.get(&paths))
    }

    async fn apply(&mut self, op: &Op) -> TestResult {
        let exists = |_: &str, n: Option<&Node>| n.is_some();
        let is_array = |_: &str, n: Option<&Node>| matches!(n, Some(Node::Array { .. }));
        match op {
            Op::Add(i, array, v) => {
                let free = |p: &str, n: Option<&Node>| {
                    n.is_none()
                        && p.rsplit_once('/').is_some_and(|(parent, _)| {
                            parent.is_empty()
                                || matches!(
                                    self.model.get(parent),
                                    Some(Node::Group { .. })
                                )
                        })
                };
                if let Some(p) = self.pick(i, free) {
                    self.add(p, *array, *v).await?;
                }
            }
            Op::Replace(i, array, v) => {
                if let Some(p) = self.pick(i, exists) {
                    self.delete(p).await?;
                    self.add(p, *array, *v).await?;
                }
            }
            Op::Delete(i) => {
                if let Some(p) = self.pick(i, exists) {
                    self.delete(p).await?;
                }
            }
            Op::SetAttr(i, k, v) => {
                let Some(p) = self.pick(i, exists) else { return Ok(()) };
                let mut node = self.model[p].clone();
                match &mut node {
                    Node::Group { attrs } | Node::Array { attrs, .. } => {
                        attrs.insert(ATTRS[*k].to_string(), *v)
                    }
                };
                match &node {
                    Node::Group { .. } => {
                        self.session.update_group(&path(p), node.doc()).await?;
                    }
                    Node::Array { .. } => {
                        self.session
                            .update_array(&path(p), shape(&GRID), dims(), node.doc())
                            .await?;
                    }
                }
                self.model.insert(p.to_string(), node);
            }
            Op::WriteChunk(i, c, v) => {
                let Some(p) = self.pick(i, is_array) else { return Ok(()) };
                self.chunk_op(p).insert(*c, *v);
                write_chunk(&mut self.session, p, &[c.0, c.1], Bytes::from(vec![*v]))
                    .await?;
            }
            Op::DeleteChunk(i, c) | Op::RewriteChunk(i, c) => {
                let has_chunks = |_: &str, n: Option<&Node>| {
                    n.and_then(Node::chunks).is_some_and(|c| !c.is_empty())
                };
                let Some(p) = self.pick(i, has_chunks) else { return Ok(()) };
                let chunks = self.chunk_op(p);
                let all: Vec<(u32, u32)> = chunks.keys().copied().collect();
                let c = *c.get(&all);
                if matches!(op, Op::DeleteChunk(..)) {
                    chunks.remove(&c);
                    self.session
                        .set_chunk_ref(path(p), coords(&[c.0, c.1]), None)
                        .await?;
                } else {
                    let bytes = Bytes::from(vec![chunks[&c]]);
                    write_chunk(&mut self.session, p, &[c.0, c.1], bytes).await?;
                }
            }
        }
        Ok(())
    }
}

/// Commits `ops` on `branch`, whose tip matches `model`. Returns the new model and
/// whether a commit was made.
async fn build(
    repo: &Repository,
    branch: &str,
    model: &Model,
    ops: &[Op],
    counter: &mut u64,
    node_ids: &mut NodeIds,
) -> TestResult<(Model, bool)> {
    let session = repo.writable_session(branch).await?;
    let mut commit =
        Commit { session, model: model.clone(), renewed: HashSet::new(), counter };
    for op in ops {
        commit.apply(op).await?;
    }
    if !commit.session.has_uncommitted_changes() {
        return Ok((model.clone(), false));
    }
    let snap = match commit.session.commit("change").execute().await {
        Ok(snap) => snap,
        Err(e) if matches!(e.kind, SessionErrorKind::NoChangesToCommit) => {
            return Ok((model.clone(), false));
        }
        Err(e) => return Err(e.into()),
    };
    let mut out = commit.model;
    read_back(repo, &snap, &mut out, node_ids).await?;
    Ok((out, true))
}

/// Reads each array's node id from the commit.
async fn read_back(
    repo: &Repository,
    snap: &SnapshotId,
    model: &mut Model,
    node_ids: &mut NodeIds,
) -> TestResult {
    let session = repo.readonly_session(&VersionInfo::SnapshotId(snap.clone())).await?;
    for (p, node) in model.iter_mut() {
        if let Node::Array { id, .. } = node {
            let engine = session.get_node(&path(p)).await?.id;
            let known = node_ids.entry(*id).or_insert_with(|| engine.clone());
            assert_eq!(*known, engine, "{p} kept its node id");
        }
    }
    Ok(())
}

// The model of the merge rules.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ident {
    /// Groups are identified by their path.
    Group,
    Array(u64),
}

fn ident(n: Option<&Node>) -> Option<Ident> {
    n.map(|n| match n {
        Node::Group { .. } => Ident::Group,
        Node::Array { id, .. } => Ident::Array(*id),
    })
}

fn same(x: &Node, y: &Node) -> bool {
    ident(Some(x)) == ident(Some(y))
}

/// Node type and document.
fn meta(n: &Node) -> (bool, &Attrs) {
    (matches!(n, Node::Array { .. }), n.attrs())
}

/// M6: logical refs, whatever their placement.
fn refs_differ(x: &Node, y: &Node) -> bool {
    match (x, y) {
        (Node::Array { chunks: a, .. }, Node::Array { chunks: b, .. }) => a != b,
        _ => false,
    }
}

fn touched(r: &Node, b: &Node) -> bool {
    !same(r, b) || meta(r) != meta(b) || refs_differ(r, b)
}

/// Whether the node diff finds `r` changed from `b`: its record differs, through its
/// metadata or a renewed refs stamp (in-record refs only change with the stamp).
fn seen(r: &Node, b: &Node) -> bool {
    let stamp = |n: &Node| match n {
        Node::Group { .. } => None,
        Node::Array { stamp, .. } => Some(*stamp),
    };
    !same(r, b) || meta(r) != meta(b) || stamp(r) != stamp(b)
}

/// `KeyScope` of a conflict: the node only, or the node and everything under it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Scope {
    Subtree,
    Node,
}

fn scope_of(t: &Node, s: &Node) -> Scope {
    if meta(t).0 == meta(s).0 { Scope::Node } else { Scope::Subtree }
}

enum Action {
    Keep,
    Delete,
    Put(Node),
    Conflict(String, Cause, Scope),
    /// An array whose chunks changed on both sides and collide at these coordinates.
    Collide(Vec<(u32, u32)>),
}

fn deleted_by(side: Side) -> Cause {
    Cause::DeletedVsChanged { deleted_by: side }
}

struct Sides<'a> {
    b: &'a Model,
    t: &'a Model,
    s: &'a Model,
    /// The merge's stamp, for refs it changes.
    fresh: u64,
}

impl Sides<'_> {
    /// The topmost ancestor-or-self of `p` that the base has and the target deleted
    /// or replaced by another node, unless the source replaced it the same way.
    fn deleted_in_target(&self, p: &str) -> Option<String> {
        lineage(p)
            .find(|q| {
                let (b, t, s) =
                    (ident(self.b.get(*q)), ident(self.t.get(*q)), ident(self.s.get(*q)));
                b.is_some() && b != t && t != s
            })
            .map(str::to_string)
    }

    fn deleted_in_source(&self, q: &str) -> bool {
        let b = ident(self.b.get(q));
        b.is_some() && b != ident(self.s.get(q))
    }

    /// Whether the target added or changed a node strictly under `p`.
    fn target_changed_under(&self, p: &str) -> bool {
        self.t
            .iter()
            .filter(|(q, _)| under(q, p))
            .any(|(q, t)| self.b.get(q).is_none_or(|b| touched(t, b)))
    }

    /// Rules 5 and 8: a new node at `p` on both sides.
    fn created_on_both(&self, p: &str, t: &Node, s: &Node) -> Action {
        let empty = |n: &Node| n.chunks().is_some_and(Chunks::is_empty);
        if same(t, s) && meta(t) == meta(s) && !refs_differ(t, s) {
            Action::Keep
        } else if !same(t, s) && meta(t) == meta(s) && empty(t) && empty(s) {
            Action::Put(s.clone())
        } else {
            Action::Conflict(p.to_string(), Cause::CreatedOnBoth, scope_of(t, s))
        }
    }

    fn classify(&self, p: &str) -> Action {
        let conflict =
            |at: &str, cause, scope| Action::Conflict(at.to_string(), cause, scope);
        match (self.b.get(p), self.t.get(p), self.s.get(p)) {
            (_, None, None) => Action::Keep,
            (None, Some(_), None) => unreachable!("{p} is not a source change"),
            (Some(b), Some(t), None) => {
                if touched(t, b) {
                    conflict(p, deleted_by(Side::Source), Scope::Node)
                } else {
                    Action::Delete
                }
            }
            (None, None, Some(s)) => match self.deleted_in_target(p) {
                Some(q) if self.s.contains_key(&q) => {
                    conflict(&q, deleted_by(Side::Target), Scope::Subtree)
                }
                _ => Action::Put(s.clone()),
            },
            (None, Some(t), Some(s)) => self.created_on_both(p, t, s),
            (Some(b), None, Some(s)) => {
                if touched(s, b) {
                    let at = self.deleted_in_target(p).unwrap_or_else(|| p.to_string());
                    conflict(&at, deleted_by(Side::Target), Scope::Subtree)
                } else {
                    Action::Keep
                }
            }
            (Some(b), Some(t), Some(s)) if !same(s, b) => {
                if !touched(t, b) {
                    Action::Put(s.clone())
                } else if !same(t, b) {
                    self.created_on_both(p, t, s)
                } else {
                    conflict(p, deleted_by(Side::Source), scope_of(t, s))
                }
            }
            (Some(b), Some(t), Some(s)) if !same(t, b) => {
                if touched(s, b) {
                    conflict(p, deleted_by(Side::Target), Scope::Subtree)
                } else {
                    Action::Keep
                }
            }
            (Some(b), Some(t), Some(s)) => {
                let (sm, tm) = (meta(s) != meta(b), meta(t) != meta(b));
                let (sr, tr) = (refs_differ(s, b), refs_differ(t, b));
                if !sm && !sr {
                    Action::Keep
                } else if sm && tm && meta(s) != meta(t) {
                    conflict(p, Cause::MetadataChangedOnBoth, Scope::Node)
                } else if sm && !tm && tr {
                    let cause =
                        Cause::MetadataVsChunks { metadata_changed_by: Side::Source };
                    conflict(p, cause, Scope::Node)
                } else if tm && !sm && sr {
                    let cause =
                        Cause::MetadataVsChunks { metadata_changed_by: Side::Target };
                    conflict(p, cause, Scope::Node)
                } else {
                    let attrs = if sm { s.attrs() } else { t.attrs() }.clone();
                    let merged = match (b, t, s) {
                        (
                            Node::Array { chunks: bc, .. },
                            Node::Array { chunks: tc, .. },
                            Node::Array { chunks: sc, .. },
                        ) => match (sr, tr) {
                            (false, _) => Ok(tc.clone()),
                            (true, false) => Ok(sc.clone()),
                            (true, true) => merge_chunks(bc, tc, sc),
                        },
                        _ => return Action::Put(Node::Group { attrs }),
                    };
                    match (merged, t) {
                        (Ok(chunks), Node::Array { id, stamp, chunks: tc, .. }) => {
                            let stamp = if chunks == *tc { *stamp } else { self.fresh };
                            Action::Put(Node::Array { id: *id, attrs, chunks, stamp })
                        }
                        (Err(collisions), _) => Action::Collide(collisions),
                        (Ok(_), Node::Group { .. }) => unreachable!("{p} is an array"),
                    }
                }
            }
        }
    }
}

/// The target's chunks with every chunk the source changed and the target didn't;
/// the coordinates both changed differently, in key order, if any.
fn merge_chunks(b: &Chunks, t: &Chunks, s: &Chunks) -> Result<Chunks, Vec<(u32, u32)>> {
    let mut out = t.clone();
    let mut collisions = Vec::new();
    let coords: BTreeSet<_> = b.keys().chain(s.keys()).collect();
    for c in coords {
        let (bv, tv, sv) = (b.get(c), t.get(c), s.get(c));
        if sv == bv || tv == sv {
            continue;
        }
        if tv != bv {
            collisions.push(*c);
            continue;
        }
        match sv {
            Some(v) => out.insert(*c, *v),
            None => out.remove(c),
        };
    }
    if collisions.is_empty() { Ok(out) } else { Err(collisions) }
}

/// The merge of `dev` (source) into `main` (target) by the rules: the merged model, or
/// every conflict sorted by path.
fn model_merge(
    b: &Model,
    t: &Model,
    s: &Model,
    fresh: u64,
) -> Result<Model, Vec<UnresolvedConflict>> {
    let sides = Sides { b, t, s, fresh };
    let changed: Vec<&String> = {
        let mut paths: Vec<&String> = b.keys().chain(s.keys()).collect();
        paths.sort();
        paths.dedup();
        paths.retain(|p| match (b.get(*p), s.get(*p)) {
            (Some(bn), Some(sn)) => {
                assert!(!touched(sn, bn) || seen(sn, bn), "{p} changed unseen");
                seen(sn, bn)
            }
            _ => true,
        });
        paths
    };

    let mut conflicts: Vec<(String, Cause, Scope)> = Vec::new();
    // groups the source deleted or replaced by an array (topmost only), changed by
    // the target at the group or under it
    for p in &changed {
        let (Some(b @ Node::Group { .. }), sn) = (b.get(*p), s.get(*p)) else { continue };
        if matches!(sn, Some(Node::Group { .. }))
            || lineage(p).any(|q| q != p.as_str() && sides.deleted_in_source(q))
        {
            continue;
        }
        let at_group = matches!((t.get(*p), sn), (Some(tn), None) if touched(tn, b));
        if at_group || sides.target_changed_under(p) {
            conflicts.push(((*p).clone(), deleted_by(Side::Source), Scope::Subtree));
        }
    }
    let actions: Vec<(&String, Action)> =
        changed.iter().map(|p| (*p, sides.classify(p))).collect();
    for (_, action) in &actions {
        if let Action::Conflict(at, cause, scope) = action {
            conflicts.push((at.clone(), *cause, *scope));
        }
    }

    // one per path, none in another's subtree
    conflicts.sort_by(|x, y| (&x.0, x.2).cmp(&(&y.0, y.2)));
    let mut kept: Vec<(String, Cause, Scope)> = Vec::new();
    let decided = |kept: &[(String, Cause, Scope)], p: &str| {
        kept.iter()
            .any(|(q, _, scope)| q == p || (*scope == Scope::Subtree && under(p, q)))
    };
    for c in conflicts {
        if !decided(&kept, &c.0) {
            kept.push(c);
        }
    }

    let mut out = t.clone();
    let mut unresolved: Vec<UnresolvedConflict> = kept
        .iter()
        .map(|(p, cause, _)| UnresolvedConflict {
            path: path(p),
            cause: *cause,
            chunks: None,
            target_moved_to: None,
            source_moved_to: None,
        })
        .collect();
    for (p, action) in actions {
        if decided(&kept, p) {
            continue;
        }
        match action {
            Action::Keep => {}
            Action::Delete => {
                out.remove(p);
            }
            Action::Put(node) => {
                out.insert(p.clone(), node);
            }
            Action::Collide(collisions) => unresolved.push(UnresolvedConflict {
                path: path(p),
                cause: Cause::SameChunks,
                chunks: Some(ChunkConflicts {
                    count: collisions.len() as u64,
                    first: collisions
                        .iter()
                        .take(FIRST)
                        .map(|c| coords(&[c.0, c.1]))
                        .collect(),
                }),
                target_moved_to: None,
                source_moved_to: None,
            }),
            Action::Conflict(..) => unreachable!("a conflict decides its own path"),
        }
    }
    if unresolved.is_empty() {
        Ok(out)
    } else {
        unresolved.sort_by_key(|c| c.path.to_string());
        Err(unresolved)
    }
}

// Running the engine.

/// Per path: whether the node is an array, its attributes, its chunks and, for an
/// array, its node id.
type View = BTreeMap<String, (bool, serde_json::Value, Chunks, Option<NodeId>)>;

#[derive(Debug, PartialEq)]
enum Outcome {
    Merged(View),
    Failed(Vec<UnresolvedConflict>),
    NothingToMerge,
}

fn view(model: &Model, node_ids: &NodeIds) -> View {
    model
        .iter()
        .map(|(p, n)| {
            let attrs = serde_json::json!(n.attrs());
            let id = ident(Some(n)).and_then(|i| match i {
                Ident::Group => None,
                Ident::Array(id) => Some(node_ids[&id].clone()),
            });
            (p.clone(), (meta(n).0, attrs, n.chunks().cloned().unwrap_or_default(), id))
        })
        .collect()
}

async fn observe(repo: &Repository) -> TestResult<View> {
    let session =
        repo.readonly_session(&VersionInfo::BranchTipRef("main".into())).await?;
    let nodes: Vec<_> =
        session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    let ids: HashSet<&NodeId> = nodes.iter().map(|node| &node.id).collect();
    if ids.len() != nodes.len() {
        let paths: Vec<_> = nodes.iter().map(|node| (&node.path, &node.id)).collect();
        return Err(format!("two nodes share a node id: {paths:?}").into());
    }
    let mut out = View::new();
    for node in nodes {
        let p = node.path.to_string();
        if p == "/" {
            continue;
        }
        let doc = json(&node.user_data);
        let attrs =
            doc.get("attributes").cloned().unwrap_or_else(|| serde_json::json!({}));
        let is_array = matches!(node.node_data, NodeData::Array { .. });
        let mut chunks = Chunks::new();
        if is_array {
            for c in chunk_coords(&session, &p).await? {
                let bytes = read_chunk(&session, &p, &c).await?.expect("a listed chunk");
                let [x, y] = c[..] else { panic!("{p}: coordinates {c:?}") };
                let [v] = bytes[..] else { panic!("{p}: chunk {c:?} is {bytes:?}") };
                chunks.insert((x, y), v);
            }
        }
        out.insert(p, (is_array, attrs, chunks, is_array.then_some(node.id)));
    }
    Ok(out)
}

/// The engine's outcome and the model's.
async fn run(
    base: &[Op],
    target: &[Op],
    source: &[Op],
) -> TestResult<(Outcome, Outcome)> {
    let storage = new_in_memory_storage().await?;
    let config = Ic3Config {
        in_record_refs_max_bytes: Some(one_ref_bytes()),
        ..small_tree_config()
    };
    let repo = create_v3_with(&storage, &config).await?;
    let (mut counter, mut node_ids) = (0, NodeIds::new());
    let (b, _) =
        build(&repo, "main", &Model::new(), base, &mut counter, &mut node_ids).await?;
    repo.create_branch("dev", &repo.lookup_branch("main").await?).await?;
    let (t, _) = build(&repo, "main", &b, target, &mut counter, &mut node_ids).await?;
    let (s, committed) =
        build(&repo, "dev", &b, source, &mut counter, &mut node_ids).await?;

    let expected = if committed {
        match model_merge(&b, &t, &s, counter + 1) {
            Ok(merged) => Outcome::Merged(view(&merged, &node_ids)),
            Err(conflicts) => Outcome::Failed(conflicts),
        }
    } else {
        Outcome::NothingToMerge
    };

    let (main_tip, dev_tip) =
        (repo.lookup_branch("main").await?, repo.lookup_branch("dev").await?);
    let source_ref = VersionInfo::BranchTipRef("dev".into());
    let observed = match repo.merge(&source_ref, "main", MergeOptions::default()).await {
        Ok(MergeOutcome::Merged(x)) => {
            assert_eq!(repo.lookup_branch("main").await?, x);
            Outcome::Merged(observe(&repo).await?)
        }
        Ok(MergeOutcome::NothingToMerge) => Outcome::NothingToMerge,
        Err(e) => match e.kind {
            RepositoryErrorKind::MergeFailed { mut conflicts, .. } => {
                conflicts.sort_by_key(|c| c.path.to_string());
                Outcome::Failed(conflicts)
            }
            _ => return Err(e.into()),
        },
    };
    if !matches!(observed, Outcome::Merged(_)) {
        assert_eq!(repo.lookup_branch("main").await?, main_tip, "main moved");
    }
    assert_eq!(repo.lookup_branch("dev").await?, dev_tip, "dev moved");
    Ok((observed, expected))
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

    #[test]
    fn strict_merges_follow_the_rules(
        base in prop::collection::vec(op(), 0..=8),
        target in prop::collection::vec(op(), 1..=6),
        source in prop::collection::vec(op(), 1..=6),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        let (observed, expected) = rt
            .block_on(run(&base, &target, &source))
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(observed, expected);
    }
}
