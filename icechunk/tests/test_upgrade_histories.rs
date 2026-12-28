//! Random Icechunk 2 histories built through the session API, upgraded with every
//! snapshot checked. Every snapshot then reads through Icechunk 3 as it read through
//! Icechunk 2, and every tip reads the same when Icechunk 2 expiration first
//! re-attached it to the initial snapshot (a build from scratch).

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::TryStreamExt as _;
use icechunk::{
    Repository, RepositoryConfig, Storage,
    config::{
        Ic3Config, ManifestConfig, ManifestSplitCondition, ManifestSplitDim,
        ManifestSplitDimCondition, ManifestSplittingConfig,
    },
    format::{
        Path, SnapshotId,
        format_constants::SpecVersionBin,
        manifest::{ChunkPayload, VirtualChunkLocation, VirtualChunkRef},
        snapshot::{NodeData, NodeSnapshot},
    },
    migrations::v2_to_v3::{CheckScope, UpgradeOutcome, migrate_2_to_3},
    new_in_memory_storage,
    ops::{expiration::expire, gc::ExpiredRefAction, manifests::rewrite_manifests},
    repository::VersionInfo,
    session::{CommitMethod, Session},
    storage::{Settings, StorageContext, WriteHint},
};
use pretty_assertions::assert_eq;
use proptest::{prelude::*, sample::Index, test_runner::TestCaseError};
use serde_json::json;
use tokio::io::AsyncReadExt as _;

use crate::{
    test_ic3::{
        array_meta, chunk_bytes, chunk_coords, coords, dims, group_meta, listed, path,
        shape, small_tree_config, write_chunk,
    },
    test_ic3_merge::{TestResult, ancestry},
    test_upgrade::{View, options, refs, snapshot_ids, view, views_at},
};

const PATHS: [&str; 7] = ["/a", "/b", "/c", "/a/x", "/a/y", "/b/x", "/c/z"];
/// Swaps go through this path; nothing else uses it.
const TEMP: &str = "/swap";
const SHAPES: [[u64; 2]; 4] = [[3, 3], [2, 3], [4, 2], [5, 4]];
const MAX_BRANCHES: usize = 4;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Native,
    Inline,
    Virtual,
}

/// A change in a writable session, on the node an `Index` picks among the valid ones.
#[derive(Clone, Debug)]
enum Edit {
    /// At a free path whose parent is a group.
    AddGroup(Index),
    AddArray(Index, usize),
    SetAttr(Index, i64),
    /// At a coordinate inside the array's shape.
    Write(Index, (Index, Index), Kind),
    /// Several writes to one array.
    Fill(Index, Vec<(Index, Index)>, Kind),
    DeleteChunk(Index, Index),
    Delete(Index),
    /// Deletes a node and creates a group (`false`) or an array (`true`) at its path.
    Recreate(Index, bool),
    Resize(Index, usize),
}

#[derive(Clone, Debug)]
enum Step {
    /// One commit on the current branch; amends the tip when `true` and Icechunk 2
    /// allows it.
    Commit(Vec<Edit>, bool),
    /// A node moved to a free path, in a rearrange session.
    Move(Index, Index, bool),
    /// Two nodes swapped through `TEMP`, in a rearrange session.
    Swap(Index, Index, bool),
    /// A new branch at a snapshot of the current branch, the initial one included.
    Branch(Index),
    Checkout(Index),
    DeleteBranch(Index),
    /// The current branch reset to one of its ancestors.
    Reset(Index),
    Tag(Index),
    RewriteManifests,
    /// Icechunk 2 expiration, with the time after one of the commits as cutoff.
    Expire(Index),
}

fn edit() -> impl Strategy<Value = Edit> {
    let at = any::<Index>();
    let kind = prop_oneof![Just(Kind::Native), Just(Kind::Inline), Just(Kind::Virtual)];
    prop_oneof![
        3 => at.clone().prop_map(Edit::AddGroup),
        4 => (at.clone(), 0..SHAPES.len()).prop_map(|(i, s)| Edit::AddArray(i, s)),
        2 => (at.clone(), 0i64..3).prop_map(|(i, v)| Edit::SetAttr(i, v)),
        8 => (at.clone(), (at.clone(), at.clone()), kind.clone())
            .prop_map(|(i, c, k)| Edit::Write(i, c, k)),
        4 => (at.clone(), prop::collection::vec((at.clone(), at.clone()), 1..=8), kind)
            .prop_map(|(i, cs, k)| Edit::Fill(i, cs, k)),
        2 => (at.clone(), at.clone()).prop_map(|(i, c)| Edit::DeleteChunk(i, c)),
        1 => at.clone().prop_map(Edit::Delete),
        2 => (at.clone(), any::<bool>()).prop_map(|(i, a)| Edit::Recreate(i, a)),
        3 => (at, 0..SHAPES.len()).prop_map(|(i, s)| Edit::Resize(i, s)),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    let at = any::<Index>();
    let amend = prop::bool::weighted(0.2);
    prop_oneof![
        20 => (prop::collection::vec(edit(), 1..=4), amend)
            .prop_map(|(e, a)| Step::Commit(e, a)),
        2 => (at.clone(), at.clone(), amend).prop_map(|(i, j, a)| Step::Move(i, j, a)),
        1 => (at.clone(), at.clone(), amend).prop_map(|(i, j, a)| Step::Swap(i, j, a)),
        2 => at.clone().prop_map(Step::Branch),
        2 => at.clone().prop_map(Step::Checkout),
        1 => at.clone().prop_map(Step::DeleteBranch),
        1 => at.clone().prop_map(Step::Reset),
        1 => at.clone().prop_map(Step::Tag),
        1 => Just(Step::RewriteManifests),
        1 => at.prop_map(Step::Expire),
    ]
}

/// Manifest splitting: none, every chunk, two chunks, or two rows of `/a…` only.
fn config(split: usize, small_trees: bool) -> RepositoryConfig {
    let splitting = match split {
        0 => None,
        1 => Some(ManifestSplittingConfig::with_size(1)),
        2 => Some(ManifestSplittingConfig::with_size(2)),
        _ => Some(ManifestSplittingConfig {
            split_sizes: Some(vec![(
                ManifestSplitCondition::PathMatches { regex: "^/a".to_string() },
                vec![ManifestSplitDim {
                    condition: ManifestSplitDimCondition::Axis(0),
                    num_chunks: 2,
                }],
            )]),
        }),
    };
    let ic3 = if small_trees {
        Ic3Config { in_record_refs_max_bytes: Some(96), ..small_tree_config() }
    } else {
        Ic3Config::default()
    };
    RepositoryConfig {
        ic3: Some(ic3),
        manifest: splitting
            .map(|s| ManifestConfig { splitting: Some(s), ..ManifestConfig::default() }),
        ..RepositoryConfig::default()
    }
}

fn under(q: &str, p: &str) -> bool {
    q.strip_prefix(p).is_some_and(|rest| rest.starts_with('/'))
}

fn inside(lens: &[u64], (r, c): &(Index, Index)) -> [u32; 2] {
    [r.index(lens[0] as usize) as u32, c.index(lens[1] as usize) as u32]
}

fn pick<'a>(candidates: &[&'a str], i: &Index) -> Option<&'a str> {
    (!candidates.is_empty()).then(|| *i.get(candidates))
}

type Nodes = BTreeMap<String, NodeSnapshot>;

async fn nodes(s: &Session) -> TestResult<Nodes> {
    let listed: Vec<NodeSnapshot> =
        s.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    Ok(listed.into_iter().map(|n| (n.path.to_string(), n)).collect())
}

fn is_array(nodes: &Nodes, p: &str) -> bool {
    matches!(nodes.get(p).map(|n| &n.node_data), Some(NodeData::Array { .. }))
}

fn is_group(nodes: &Nodes, p: &str) -> bool {
    matches!(nodes.get(p).map(|n| &n.node_data), Some(NodeData::Group))
}

/// Free, with a group as parent.
fn free(nodes: &Nodes, p: &str) -> bool {
    let parent = match p.rsplit_once('/') {
        Some(("", _)) | None => "/",
        Some((parent, _)) => parent,
    };
    !nodes.contains_key(p) && is_group(nodes, parent)
}

/// The array's lengths and attributes, from its `zarr.json`.
fn array_doc(node: &NodeSnapshot) -> TestResult<(Vec<u64>, serde_json::Value)> {
    let doc: serde_json::Value = serde_json::from_slice(&node.user_data)?;
    let lens = doc["shape"]
        .as_array()
        .ok_or("an array shape")?
        .iter()
        .map(|n| n.as_u64().ok_or("a length"))
        .collect::<Result<_, _>>()?;
    Ok((lens, doc["attributes"].clone()))
}

struct Builder {
    repo: Repository,
    initial: SnapshotId,
    branch: String,
    branches: Vec<String>,
    /// Commits of rearrange sessions: an edit session can't amend them.
    moves: HashSet<SnapshotId>,
    /// One instant after each commit, for expiration cutoffs.
    times: Vec<DateTime<Utc>>,
    /// Source of distinct names, chunk data and attribute values.
    counter: u64,
}

impl Builder {
    /// Commits the root group on `main`.
    async fn start(repo: Repository) -> TestResult<Self> {
        let initial = repo.lookup_branch("main").await?;
        let mut b = Builder {
            repo,
            initial,
            branch: "main".to_string(),
            branches: vec!["main".to_string()],
            moves: HashSet::new(),
            times: Vec::new(),
            counter: 0,
        };
        let mut s = b.repo.writable_session("main").await?;
        s.add_group(Path::root(), group_meta(&json!({}))).await?;
        let id = s.commit("root").execute().await?;
        b.committed(id, false).await;
        Ok(b)
    }

    fn fresh(&mut self) -> u64 {
        self.counter += 1;
        self.counter
    }

    async fn committed(&mut self, id: SnapshotId, rearranged: bool) {
        if rearranged {
            self.moves.insert(id);
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        self.times.push(Utc::now());
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    async fn tip(&self) -> TestResult<SnapshotId> {
        Ok(self.repo.lookup_branch(&self.branch).await?)
    }

    async fn edit(&mut self, s: &mut Session, e: &Edit) -> TestResult {
        let nodes = nodes(s).await?;
        let free_paths: Vec<&str> =
            PATHS.into_iter().filter(|p| free(&nodes, p)).collect();
        let arrays: Vec<&str> =
            PATHS.into_iter().filter(|p| is_array(&nodes, p)).collect();
        let existing: Vec<&str> =
            PATHS.into_iter().filter(|p| nodes.contains_key(*p)).collect();
        match e {
            Edit::AddGroup(i) => {
                if let Some(p) = pick(&free_paths, i) {
                    s.add_group(path(p), group_meta(&json!({}))).await?;
                }
            }
            Edit::AddArray(i, k) => {
                if let Some(p) = pick(&free_paths, i) {
                    let lens = SHAPES[*k];
                    s.add_array(
                        path(p),
                        shape(&lens),
                        dims(),
                        array_meta(&lens, &json!({})),
                    )
                    .await?;
                }
            }
            Edit::SetAttr(i, v) => {
                if let Some(p) = pick(&existing, i) {
                    let attrs = json!({"v": v});
                    if is_array(&nodes, p) {
                        let (lens, _) = array_doc(&nodes[p])?;
                        s.update_array(
                            &path(p),
                            shape(&lens),
                            dims(),
                            array_meta(&lens, &attrs),
                        )
                        .await?;
                    } else {
                        s.update_group(&path(p), group_meta(&attrs)).await?;
                    }
                }
            }
            Edit::Write(i, c, kind) => {
                if let Some(p) = pick(&arrays, i) {
                    let (lens, _) = array_doc(&nodes[p])?;
                    self.write(s, p, &inside(&lens, c), *kind).await?;
                }
            }
            Edit::Fill(i, cs, kind) => {
                if let Some(p) = pick(&arrays, i) {
                    let (lens, _) = array_doc(&nodes[p])?;
                    for c in cs {
                        self.write(s, p, &inside(&lens, c), *kind).await?;
                    }
                }
            }
            Edit::DeleteChunk(i, j) => {
                if let Some(p) = pick(&arrays, i) {
                    let (lens, _) = array_doc(&nodes[p])?;
                    let written: Vec<Vec<u32>> = chunk_coords(s, p)
                        .await?
                        .into_iter()
                        .filter(|c| {
                            c.len() == 2
                                && u64::from(c[0]) < lens[0]
                                && u64::from(c[1]) < lens[1]
                        })
                        .collect();
                    if !written.is_empty() {
                        let c = j.get(&written);
                        s.set_chunk_ref(path(p), coords(c), None).await?;
                    }
                }
            }
            Edit::Delete(i) => {
                if let Some(p) = pick(&existing, i) {
                    if is_array(&nodes, p) {
                        s.delete_array(path(p)).await?;
                    } else {
                        s.delete_group(path(p)).await?;
                    }
                }
            }
            Edit::Recreate(i, as_array) => {
                if let Some(p) = pick(&existing, i) {
                    if is_array(&nodes, p) {
                        s.delete_array(path(p)).await?;
                    } else {
                        s.delete_group(path(p)).await?;
                    }
                    if *as_array {
                        let lens = SHAPES[0];
                        s.add_array(
                            path(p),
                            shape(&lens),
                            dims(),
                            array_meta(&lens, &json!({})),
                        )
                        .await?;
                    } else {
                        s.add_group(path(p), group_meta(&json!({}))).await?;
                    }
                }
            }
            Edit::Resize(i, k) => {
                if let Some(p) = pick(&arrays, i) {
                    let (_, attrs) = array_doc(&nodes[p])?;
                    let lens = SHAPES[*k];
                    s.update_array(
                        &path(p),
                        shape(&lens),
                        dims(),
                        array_meta(&lens, &attrs),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    async fn write(
        &mut self,
        s: &mut Session,
        p: &str,
        c: &[u32],
        kind: Kind,
    ) -> TestResult {
        let n = self.fresh();
        match kind {
            Kind::Native => {
                write_chunk(s, p, c, chunk_bytes(n as usize)).await?;
            }
            Kind::Inline => {
                write_chunk(s, p, c, Bytes::from(format!("inline {n}"))).await?;
            }
            Kind::Virtual => {
                let payload = ChunkPayload::Virtual(VirtualChunkRef {
                    location: VirtualChunkLocation::from_url(&format!(
                        "s3://bucket/data/file{n}.nc"
                    ))?,
                    offset: n * 100,
                    length: 100,
                    checksum: None,
                });
                s.set_chunk_ref(path(p), coords(c), Some(payload)).await?;
            }
        }
        Ok(())
    }

    /// Commits a rearrange session's moves, amending a move commit when asked.
    async fn commit_moves(&mut self, mut s: Session, amend: bool) -> TestResult {
        if !s.has_uncommitted_changes() {
            return Ok(());
        }
        let amend = amend && self.moves.contains(&self.tip().await?);
        let message = format!("m{}", self.fresh());
        let mut commit = s.commit(&message);
        if amend {
            commit = commit.amend();
        }
        let id = commit.execute().await?;
        self.committed(id, true).await;
        Ok(())
    }

    async fn step(&mut self, step: &Step) -> TestResult {
        match step {
            Step::Commit(edits, amend) => {
                let mut s = self.repo.writable_session(&self.branch).await?;
                for e in edits {
                    self.edit(&mut s, e).await?;
                }
                if !s.has_uncommitted_changes() {
                    return Ok(());
                }
                let tip = self.tip().await?;
                // Icechunk 2 amends neither the initial commit nor a move commit
                // from an edit session
                let amend = *amend && tip != self.initial && !self.moves.contains(&tip);
                let message = format!("c{}", self.fresh());
                let mut commit = s.commit(&message);
                if amend {
                    commit = commit.amend();
                }
                let id = commit.execute().await?;
                self.committed(id, false).await;
            }
            Step::Move(i, j, amend) => {
                let mut s = self.repo.rearrange_session(&self.branch).await?;
                let nodes = nodes(&s).await?;
                let existing: Vec<&str> =
                    PATHS.into_iter().filter(|p| nodes.contains_key(*p)).collect();
                if let Some(from) = pick(&existing, i) {
                    let to: Vec<&str> = PATHS
                        .into_iter()
                        .filter(|p| free(&nodes, p) && !under(p, from))
                        .collect();
                    if let Some(to) = pick(&to, j) {
                        s.move_node(path(from), path(to)).await?;
                    }
                }
                self.commit_moves(s, *amend).await?;
            }
            Step::Swap(i, j, amend) => {
                let mut s = self.repo.rearrange_session(&self.branch).await?;
                let nodes = nodes(&s).await?;
                let existing: Vec<&str> =
                    PATHS.into_iter().filter(|p| nodes.contains_key(*p)).collect();
                if let Some(p) = pick(&existing, i) {
                    let others: Vec<&str> = existing
                        .into_iter()
                        .filter(|q| *q != p && !under(q, p) && !under(p, q))
                        .collect();
                    if let Some(q) = pick(&others, j) {
                        s.move_node(path(p), path(TEMP)).await?;
                        s.move_node(path(q), path(p)).await?;
                        s.move_node(path(TEMP), path(q)).await?;
                    }
                }
                self.commit_moves(s, *amend).await?;
            }
            Step::Branch(i) => {
                if self.branches.len() < MAX_BRANCHES {
                    let history = ancestry(&self.repo, &self.branch).await?;
                    let at = i.get(&history).clone();
                    let name = format!("b{}", self.fresh());
                    self.repo.create_branch(&name, &at).await?;
                    self.branches.push(name);
                }
            }
            Step::Checkout(i) => self.branch = i.get(&self.branches).clone(),
            Step::DeleteBranch(i) => {
                let others: Vec<String> =
                    self.branches.iter().filter(|b| *b != "main").cloned().collect();
                if !others.is_empty() {
                    let name = i.get(&others).clone();
                    self.repo.delete_branch(&name).await?;
                    self.branches.retain(|b| *b != name);
                    if self.branch == name {
                        self.branch = "main".to_string();
                    }
                }
            }
            Step::Reset(i) => {
                let history = ancestry(&self.repo, &self.branch).await?;
                let to = i.get(&history).clone();
                self.repo.reset_branch(&self.branch, &to, None).await?;
            }
            Step::Tag(i) => {
                let history = ancestry(&self.repo, &self.branch).await?;
                let at = i.get(&history).clone();
                let name = format!("t{}", self.fresh());
                self.repo.create_tag(&name, &at).await?;
            }
            Step::RewriteManifests => {
                if self.tip().await? != self.initial {
                    let id = rewrite_manifests(
                        &self.repo,
                        &self.branch,
                        "rewrite manifests",
                        None,
                        None,
                        CommitMethod::NewCommit,
                    )
                    .await?;
                    self.committed(id, false).await;
                }
            }
            Step::Expire(i) => {
                let cutoff = *i.get(&self.times);
                expire_icechunk_2(&self.repo, cutoff).await?;
            }
        }
        Ok(())
    }
}

async fn expire_icechunk_2(repo: &Repository, cutoff: DateTime<Utc>) -> TestResult {
    let ignore = ExpiredRefAction::Ignore;
    expire(
        Arc::clone(repo.asset_manager()),
        cutoff,
        ignore,
        ignore,
        &Default::default(),
        100,
    )
    .await?;
    Ok(())
}

/// The parent of each snapshot.
async fn parents(
    repo: &Repository,
    ids: &[SnapshotId],
) -> TestResult<BTreeMap<SnapshotId, Option<SnapshotId>>> {
    let mut out = BTreeMap::new();
    for id in ids {
        let mut history =
            Box::pin(repo.ancestry(&VersionInfo::SnapshotId(id.clone())).await?);
        let info = history.try_next().await?.ok_or("a snapshot")?;
        out.insert(id.clone(), info.parent_id);
    }
    Ok(out)
}

/// A new in-memory storage holding a copy of every object of `from`.
async fn copy_storage(
    from: &Arc<dyn Storage + Send + Sync>,
) -> TestResult<Arc<dyn Storage + Send + Sync>> {
    let to = new_in_memory_storage().await?;
    let settings = Settings::default();
    let ctx = StorageContext::unattributed(&settings);
    for key in listed(from, "").await? {
        let mut data = Vec::new();
        from.get_object(&ctx, &key, None).await?.read_to_end(&mut data).await?;
        to.put_object(&ctx, &key, Bytes::from(data), None, Vec::new(), WriteHint::Atomic)
            .await?;
    }
    Ok(to)
}

async fn run(split: usize, small_trees: bool, steps: &[Step]) -> TestResult {
    let storage = new_in_memory_storage().await?;
    let config = config(split, small_trees);
    let repo = Repository::create(Arc::clone(&storage))
        .spec_version(SpecVersionBin::V2)
        .config(config.clone())
        .execute()
        .await?;
    let mut b = Builder::start(repo).await?;
    for step in steps {
        b.step(step).await?;
    }
    let repo = b.repo;
    let ids = snapshot_ids(&repo).await?;
    let expected = views_at(&repo, &ids).await?;
    let tips = refs(&repo).await?;
    let links = parents(&repo, &ids).await?;
    let copy = copy_storage(&storage).await?;

    let report = migrate_2_to_3(repo, options(CheckScope::All)).await?;
    assert_eq!(report.outcome, UpgradeOutcome::Switched);
    assert_eq!(report.snapshots, ids.len() as u64);
    assert_eq!(report.snapshots_checked, report.snapshots);
    let repo = Repository::open(storage).config(config.clone()).execute().await?;
    assert_eq!(repo.spec_version(), SpecVersionBin::V3);
    assert_eq!(views_at(&repo, &ids).await?, expected);
    assert_eq!(refs(&repo).await?, tips);
    assert_eq!(parents(&repo, &ids).await?, links);

    // the same tips, each built from the initial snapshot
    let scratch =
        Repository::open(Arc::clone(&copy)).config(config.clone()).execute().await?;
    tokio::time::sleep(Duration::from_millis(2)).await;
    expire_icechunk_2(&scratch, Utc::now()).await?;
    let report = migrate_2_to_3(scratch, options(CheckScope::All)).await?;
    assert_eq!(report.outcome, UpgradeOutcome::Switched);
    assert_eq!(report.snapshots_checked, report.snapshots);
    let scratch = Repository::open(copy).config(config).execute().await?;
    assert_eq!(scratch.spec_version(), SpecVersionBin::V3);
    for (name, id) in &tips {
        let seen: View = view(&scratch, &VersionInfo::SnapshotId(id.clone())).await?;
        assert_eq!(seen, expected[id], "{name}");
    }
    Ok(())
}

proptest! {
    // overrides PROPTEST_CASES: edit the number to hunt
    #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]

    #[test]
    fn upgraded_histories_read_as_before(
        split in 0usize..4,
        small_trees in any::<bool>(),
        steps in prop::collection::vec(step(), 1..=20),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        rt.block_on(run(split, small_trees, &steps))
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
    }
}
