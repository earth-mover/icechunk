//! Randomized histories on three branches with repeated merges in every direction,
//! checked against path-based oracles of the merge rules (design doc 021).
//!
//! Every test runs a fixed set of seeds. `ICECHUNK_MERGE_HISTORIES=<n>` runs `n`
//! histories per test instead, `ICECHUNK_MERGE_HISTORY_SEED=<seed>` only that one.
//! A failing history prints its seed and its steps.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use icechunk::{
    Repository,
    config::Ic3Config,
    format::{
        NodeId, Path, SnapshotId, repo_info::MergeBase, snapshot::NodeData,
        v3::record::RecordRefs,
    },
    ic3::merge::resolver::{
        ArrayRef, BasicMergeConflictResolver, Cause, ChunkCollision, ChunkResolution,
        ChunksConflict, ChunksResolution, MergeConflictResolver, MetadataConflict,
        MetadataResolution, NodeConflict, NodeResolution, Side, SolverContext,
        SolverResult, UnresolvedConflict,
    },
    new_in_memory_storage,
    ops::gc::ExpiredRefAction,
    repository::{MergeOptions, MergeOutcome, RepositoryErrorKind, VersionInfo},
    session::Session,
};
use icechunk_macros::tokio_test;
use pretty_assertions::assert_eq;

use crate::{
    test_ic3::{
        add_array, array_meta, chunk_bytes, coords, create_v3_with, dims, group_meta,
        path, record_at, shape, small_tree_config, write_chunk,
    },
    test_ic3_gc::{collect, expire_before},
    test_ic3_merge::{
        State, TestResult, ancestry, branch, commit, snapshot_state, state, state_at,
    },
};

pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    pub(crate) fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn env_u64(name: &str) -> Option<u64> {
    let v = std::env::var(name).ok()?;
    Some(v.parse().unwrap_or_else(|_| panic!("{name}={v} is not a number")))
}

/// `default` seeds, or the ones the environment asks for (see the module doc).
pub(crate) fn seeds(default: u64) -> std::ops::Range<u64> {
    match env_u64("ICECHUNK_MERGE_HISTORY_SEED") {
        Some(seed) => seed..seed + 1,
        None => 0..env_u64("ICECHUNK_MERGE_HISTORIES").unwrap_or(default),
    }
}

/// The steps of one history, printed with its seed unless the history finishes.
pub(crate) struct Steps {
    test: &'static str,
    seed: u64,
    steps: Vec<(usize, String)>,
    finished: bool,
}

impl Steps {
    pub(crate) fn new(test: &'static str, seed: u64) -> Self {
        Self { test, seed, steps: Vec::new(), finished: false }
    }

    pub(crate) fn push(&mut self, step: usize, what: String) {
        self.steps.push((step, what));
    }

    pub(crate) fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for Steps {
    fn drop(&mut self) {
        if !self.finished {
            eprintln!(
                "{} failed at seed {} (replay with ICECHUNK_MERGE_HISTORY_SEED={}); steps:",
                self.test, self.seed, self.seed
            );
            for (step, what) in &self.steps {
                eprintln!("  step {step}: {what}");
            }
        }
    }
}

/// Histories per test by default (about 3 s each).
const HISTORIES: u64 = 80;

const BRANCHES: [&str; 3] = ["main", "dev", "feat"];

pub(crate) fn history_config() -> Ic3Config {
    Ic3Config { in_record_refs_max_bytes: Some(96), ..small_tree_config() }
}

/// Commits `change` on `main` and branches `dev` and `feat` from it.
async fn start(
    config: &Ic3Config,
    change: impl AsyncFnOnce(&mut Session) -> TestResult,
) -> TestResult<Repository> {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, config).await?;
    let m = commit(&repo, "main", change).await?;
    repo.create_branch("dev", &m).await?;
    repo.create_branch("feat", &m).await?;
    Ok(repo)
}

/// A source and a different target.
fn pick_merge(rng: &mut Rng) -> Option<(&'static str, &'static str)> {
    let source = BRANCHES[rng.below(3) as usize];
    let target = BRANCHES[rng.below(3) as usize];
    (source != target).then_some((source, target))
}

/// The source's tip and the base of merging `source` into `target`, before the merge.
async fn base_of(
    repo: &Repository,
    source: &str,
    target: &str,
) -> TestResult<(SnapshotId, MergeBase)> {
    let (tip, src) =
        (repo.lookup_branch(target).await?, repo.lookup_branch(source).await?);
    let base = repo.merge_base(&tip, &src).await?;
    Ok((src, base))
}

fn snap(id: &SnapshotId) -> VersionInfo {
    VersionInfo::SnapshotId(id.clone())
}

fn failed_conflicts(kind: &RepositoryErrorKind) -> Option<&[UnresolvedConflict]> {
    match kind {
        RepositoryErrorKind::MergeFailed { conflicts, .. } => Some(conflicts),
        _ => None,
    }
}

fn basic_source_wins() -> MergeOptions {
    let resolver = BasicMergeConflictResolver {
        merge_attributes: false,
        on_chunk_conflict: Some(Side::Source),
    };
    MergeOptions { resolver: Some(Arc::new(resolver)), ..MergeOptions::default() }
}

/// Answers each layer with a fixed answer and counts the calls. `PerChunk`
/// alternates between the source's and the target's chunk.
struct Fixed {
    node: NodeResolution,
    metadata: MetadataResolution,
    chunks: ChunksResolution,
    calls: AtomicUsize,
}

impl Fixed {
    fn new(
        node: NodeResolution,
        metadata: MetadataResolution,
        chunks: ChunksResolution,
    ) -> Self {
        Self { node, metadata, chunks, calls: AtomicUsize::new(0) }
    }

    fn call(&self) -> usize {
        self.calls.fetch_add(1, Ordering::Relaxed)
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl MergeConflictResolver for Fixed {
    async fn resolve_node(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: &NodeConflict<'_>,
    ) -> SolverResult<NodeResolution> {
        self.call();
        Ok(self.node)
    }

    async fn resolve_metadata(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: &MetadataConflict<'_>,
    ) -> SolverResult<MetadataResolution> {
        self.call();
        Ok(self.metadata.clone())
    }

    async fn resolve_chunks(
        &self,
        _ctx: &SolverContext<'_>,
        _conflict: ChunksConflict<'_>,
    ) -> SolverResult<ChunksResolution> {
        self.call();
        Ok(self.chunks)
    }

    async fn resolve_chunk(
        &self,
        _ctx: &SolverContext<'_>,
        _array: &ArrayRef<'_>,
        _collision: &ChunkCollision,
    ) -> SolverResult<ChunkResolution> {
        Ok(if self.call().is_multiple_of(2) {
            ChunkResolution::TakeSource
        } else {
            ChunkResolution::TakeTarget
        })
    }
}

fn with_resolver(resolver: &Arc<Fixed>) -> MergeOptions {
    MergeOptions {
        resolver: Some(Arc::<Fixed>::clone(resolver)),
        ..MergeOptions::default()
    }
}

fn side_answers(side: Side) -> (MetadataResolution, ChunksResolution) {
    match side {
        Side::Source => (MetadataResolution::TakeSource, ChunksResolution::TakeSource),
        Side::Target => (MetadataResolution::TakeTarget, ChunksResolution::TakeTarget),
    }
}

// ---- chunk writes, deletes, resizes and metadata changes on three fixed arrays ----

const ARRAYS: [&str; 3] = ["/small", "/mid", "/big"];
const SHAPES: [[u64; 2]; 3] = [[6, 6], [4, 6], [6, 3]];

fn shape_of(json: &serde_json::Value) -> [u64; 2] {
    let s = json["shape"].as_array().expect("shape");
    [s[0].as_u64().unwrap(), s[1].as_u64().unwrap()]
}

/// The three-way merge of one array that changed on both sides, `Err` for a
/// conflict. `meta_side` answers a metadata conflict, `chunk_side` a chunk
/// collision; `None` fails them.
fn merge_array(
    p: &str,
    (b, t, s): (&Node, &Node, &Node),
    meta_side: Option<Side>,
    chunk_side: Option<Side>,
) -> Result<Node, String> {
    let (sm, tm) = (s.0 != b.0, t.0 != b.0);
    let (sr, tr) = (s.1 != b.1, t.1 != b.1);
    let meta_conflict =
        (sm && tm && s.0 != t.0) || (sm && !tm && tr) || (tm && !sm && sr);
    let meta = match (meta_conflict, meta_side) {
        (true, None) => return Err(format!("{p}: metadata conflict")),
        (true, Some(Side::Source)) => s.0.clone(),
        (true, Some(Side::Target)) => t.0.clone(),
        (false, _) if sm => s.0.clone(),
        (false, _) => t.0.clone(),
    };
    let grid = shape_of(&meta);
    let inside = |c: &Vec<u32>| u64::from(c[0]) < grid[0] && u64::from(c[1]) < grid[1];
    let mut chunks = t.1.clone();
    chunks.retain(|c, _| inside(c));
    let coords: BTreeSet<&Vec<u32>> = b.1.keys().chain(s.1.keys()).collect();
    for c in coords.into_iter().filter(|c| inside(c)) {
        let (bb, tt, ss) = (b.1.get(c), t.1.get(c), s.1.get(c));
        if ss == bb || ss == tt {
            continue;
        }
        if tt != bb {
            match chunk_side {
                None => return Err(format!("{p}: chunk {c:?} on both")),
                Some(Side::Target) => continue,
                Some(Side::Source) => {}
            }
        }
        match ss {
            Some(bytes) => chunks.insert(c.clone(), bytes.clone()),
            None => chunks.remove(c),
        };
    }
    Ok((meta, chunks))
}

type Node = (serde_json::Value, BTreeMap<Vec<u32>, bytes::Bytes>);

/// The merge of states of arrays that are never created or deleted.
fn arrays_oracle(
    base: &State,
    target: &State,
    source: &State,
    meta_side: Option<Side>,
    chunk_side: Option<Side>,
) -> Result<State, String> {
    target
        .keys()
        .map(|p| {
            let (b, t, s) = (&base[p], &target[p], &source[p]);
            let node = if s == b || s == t {
                t.clone()
            } else if t == b {
                s.clone()
            } else {
                merge_array(p, (b, t, s), meta_side, chunk_side)?
            };
            Ok((p.clone(), node))
        })
        .collect()
}

async fn random_commit(
    repo: &Repository,
    on: &str,
    lane: u64,
    rng: &mut Rng,
    counter: &mut usize,
) -> TestResult<Vec<String>> {
    let current = state(repo, on).await?;
    let mut session = repo.writable_session(on).await?;
    let mut ops = Vec::new();
    let mut resized: BTreeSet<&str> = BTreeSet::new();
    for _ in 0..1 + rng.below(3) {
        let p = ARRAYS[rng.below(3) as usize];
        let (meta, chunks) = &current[p];
        let grid = shape_of(meta);
        match rng.below(60) {
            0..=40 => {
                if resized.contains(p) {
                    continue;
                }
                // mostly the branch's own columns, so collisions are rare
                let col = if rng.below(12) == 0 {
                    rng.below(grid[1])
                } else {
                    (lane * 2 + rng.below(2)) % grid[1]
                };
                let c = vec![rng.below(grid[0]) as u32, col as u32];
                *counter += 1;
                ops.push(format!("write {p} {c:?} #{counter}"));
                write_chunk(&mut session, p, &c, chunk_bytes(*counter)).await?;
            }
            41..=54 => {
                if resized.contains(p) || chunks.is_empty() {
                    continue;
                }
                let c =
                    chunks.keys().nth(rng.below(chunks.len() as u64) as usize).unwrap();
                ops.push(format!("delete chunk {p} {c:?}"));
                session.delete_chunks(&path(p), [coords(c)]).await?;
            }
            55..=56 => {
                let lens = SHAPES[rng.below(3) as usize];
                ops.push(format!("resize {p} {lens:?}"));
                let doc = array_meta(&lens, &meta["attributes"]);
                session.update_array(&path(p), shape(&lens), dims(), doc).await?;
                resized.insert(p);
            }
            _ => {
                let lens = shape_of(meta);
                let k = rng.below(3);
                ops.push(format!("attributes {p} k={k}"));
                let doc = array_meta(&lens, &serde_json::json!({"k": k}));
                session.update_array(&path(p), shape(&lens), dims(), doc).await?;
                resized.insert(p);
            }
        }
    }
    if session.has_uncommitted_changes() {
        session.commit("random").execute().await?;
    }
    Ok(ops)
}

async fn arrays_start(config: &Ic3Config, counter: &mut usize) -> TestResult<Repository> {
    let repo = start(config, async |s| {
        for p in ARRAYS {
            add_array(s, p, &[6, 6]).await?;
        }
        for i in 0..30u32 {
            *counter += 1;
            write_chunk(s, "/big", &[i / 6, i % 6], chunk_bytes(*counter)).await?;
        }
        for i in 0..4u32 {
            *counter += 1;
            write_chunk(s, "/mid", &[i, i], chunk_bytes(*counter)).await?;
        }
        Ok(())
    })
    .await?;
    let m = repo.lookup_branch("main").await?;
    assert!(matches!(record_at(&repo, &m, "/big").await?.refs, RecordRefs::InTree));
    assert!(!matches!(record_at(&repo, &m, "/mid").await?.refs, RecordRefs::InTree));
    Ok(repo)
}

#[derive(Debug, Default)]
struct ArraysStats {
    merged: usize,
    conflicts: usize,
    ambiguous: usize,
    nothing: usize,
}

#[derive(Debug, Default)]
struct MaintenanceStats {
    expirations: usize,
    released: usize,
    collections: usize,
    snapshots_deleted: u64,
    pages_deleted: u64,
    chunks_deleted: u64,
}

/// The merge base of every ordered pair of branch tips.
async fn bases(repo: &Repository) -> TestResult<Vec<MergeBase>> {
    let mut out = Vec::new();
    for target in BRANCHES {
        for source in BRANCHES {
            if target != source {
                let tip = repo.lookup_branch(target).await?;
                let src = repo.lookup_branch(source).await?;
                out.push(repo.merge_base(&tip, &src).await?);
            }
        }
    }
    Ok(out)
}

/// Expires or collects with a cutoff some step recorded, or now. Then checks what
/// neither may change: the merge base of every pair of branches, and the contents of
/// every snapshot the branches reach.
async fn maintain(
    repo: &Repository,
    rng: &mut Rng,
    times: &[DateTime<Utc>],
    contents: &BTreeMap<SnapshotId, State>,
    stats: &mut MaintenanceStats,
) -> TestResult<String> {
    let bases_before = bases(repo).await?;
    let cutoff = match rng.below(3) {
        0 => Utc::now(),
        _ => times[rng.below(times.len() as u64) as usize],
    };
    let what = if rng.below(2) == 0 {
        let ignore = ExpiredRefAction::Ignore;
        let result = expire_before(repo, cutoff, ignore, ignore).await?;
        stats.expirations += 1;
        stats.released += result.released_snapshots.len();
        format!(
            "expire: {} released, {} kept as merge base",
            result.released_snapshots.len(),
            result.kept_as_merge_base.len()
        )
    } else {
        let summary = collect(repo, cutoff, false).await?;
        assert!(summary.skipped_phases.is_empty(), "{summary:?}");
        stats.collections += 1;
        stats.snapshots_deleted += summary.snapshots_deleted;
        stats.pages_deleted += summary.pages_deleted;
        stats.chunks_deleted += summary.chunks_deleted;
        format!(
            "gc: {} snapshots, {} pages, {} chunks",
            summary.snapshots_deleted, summary.pages_deleted, summary.chunks_deleted
        )
    };
    assert_eq!(bases(repo).await?, bases_before, "{what}");
    // through a repository that has nothing in memory
    let cold = Repository::open(Arc::clone(repo.storage())).execute().await?;
    for name in BRANCHES {
        for id in ancestry(&cold, name).await? {
            let want =
                contents.get(&id).unwrap_or_else(|| panic!("{what}: unknown {id}"));
            assert_eq!(&snapshot_state(&cold, &id).await?, want, "{what}: {id}");
        }
    }
    Ok(what)
}

/// Strict merges, or with the basic resolver taking the source's chunks. With
/// `maintenance`, one step in eight expires or collects garbage.
async fn arrays_history(
    config: &Ic3Config,
    seed: u64,
    steps: usize,
    source_wins: bool,
    stats: &mut ArraysStats,
    mut maintenance: Option<&mut MaintenanceStats>,
) -> TestResult {
    let mut log = Steps::new("arrays_history", seed);
    let mut rng = Rng(seed);
    let mut counter = 0usize;
    let repo = arrays_start(config, &mut counter).await?;
    // the state of every snapshot, by id, and a time per step
    let mut contents: BTreeMap<SnapshotId, State> = BTreeMap::new();
    let mut times: Vec<DateTime<Utc>> = Vec::new();
    if maintenance.is_some() {
        let history = ancestry(&repo, "main").await?;
        contents.insert(history[0].clone(), state(&repo, "main").await?);
        contents.insert(history[history.len() - 1].clone(), State::new());
    }
    for step in 0..steps {
        if let Some(stats) = maintenance.as_deref_mut() {
            times.push(Utc::now());
            if rng.below(8) == 0 {
                let what = maintain(&repo, &mut rng, &times, &contents, stats).await?;
                log.push(step, what);
                continue;
            }
        }
        if rng.below(10) < 6 {
            let lane = rng.below(3);
            let on = BRANCHES[lane as usize];
            let ops = random_commit(&repo, on, lane, &mut rng, &mut counter).await?;
            log.push(
                step,
                format!("commit on {on}: {}", ops.join("; ")).trim_end().to_string(),
            );
            if maintenance.is_some() {
                contents.insert(repo.lookup_branch(on).await?, state(&repo, on).await?);
            }
            continue;
        }
        let Some((source, target)) = pick_merge(&mut rng) else { continue };
        let ctx = format!("seed {seed} step {step}: {source} -> {target}");
        let (src, base) = base_of(&repo, source, target).await?;
        let before = state(&repo, target).await?;
        let options =
            if source_wins { basic_source_wins() } else { MergeOptions::default() };
        let result = repo.merge(&branch(source), target, options).await;
        log.push(
            step,
            format!(
                "merge {source} -> {target}: {:?}",
                result.as_ref().map_err(|e| e.kind.to_string())
            ),
        );
        match base {
            MergeBase::AlreadyMerged => {
                stats.nothing += 1;
                assert_eq!(result?, MergeOutcome::NothingToMerge, "{ctx}");
            }
            MergeBase::Ambiguous(_) => {
                stats.ambiguous += 1;
                let err = result.expect_err(&ctx);
                assert!(
                    matches!(err.kind, RepositoryErrorKind::MergeBaseAmbiguous { .. }),
                    "{ctx}: {err}"
                );
            }
            MergeBase::Unique(base) => {
                let want = arrays_oracle(
                    &snapshot_state(&repo, &base).await?,
                    &before,
                    &state_at(&repo, &snap(&src)).await?,
                    None,
                    source_wins.then_some(Side::Source),
                );
                match (want, result) {
                    (Ok(want), Ok(MergeOutcome::Merged(id))) => {
                        stats.merged += 1;
                        assert_eq!(state(&repo, target).await?, want, "{ctx}");
                        contents.insert(id, want);
                    }
                    (Err(_), Err(err)) => {
                        stats.conflicts += 1;
                        assert!(failed_conflicts(&err.kind).is_some(), "{ctx}: {err}");
                        assert_eq!(state(&repo, target).await?, before, "{ctx}");
                    }
                    (want, result) => panic!(
                        "{ctx}: oracle {:?}, engine {:?}",
                        want.map(|_| "merges"),
                        result.map_err(|e| e.kind.to_string())
                    ),
                }
            }
        }
    }
    log.finish();
    Ok(())
}

async fn arrays_histories(config: &Ic3Config, default_seeds: u64) -> TestResult {
    let mut stats = ArraysStats::default();
    for seed in seeds(default_seeds) {
        arrays_history(config, seed, 60, seed % 2 == 0, &mut stats, None).await?;
    }
    println!("{stats:?}");
    assert!(stats.merged > 0 && stats.conflicts > 0, "{stats:?}");
    Ok(())
}

#[tokio_test]
async fn random_array_histories() -> TestResult {
    arrays_histories(&history_config(), HISTORIES).await
}

#[tokio_test]
async fn random_array_histories_with_expiration_and_gc() -> TestResult {
    let mut stats = ArraysStats::default();
    let mut maintenance = MaintenanceStats::default();
    for seed in seeds(HISTORIES / 2) {
        arrays_history(
            &history_config(),
            seed,
            60,
            seed % 2 == 0,
            &mut stats,
            Some(&mut maintenance),
        )
        .await?;
    }
    println!("{stats:?} {maintenance:?}");
    assert!(stats.merged > 0 && stats.conflicts > 0, "{stats:?}");
    assert!(
        maintenance.expirations > 0
            && maintenance.collections > 0
            && maintenance.released > 0
            && maintenance.snapshots_deleted > 0
            && maintenance.pages_deleted > 0
            && maintenance.chunks_deleted > 0,
        "{maintenance:?}"
    );
    Ok(())
}

// ---- the same arrays, every merge with a resolver that answers each layer with a
// fixed side: the result must be the three-way merge with those answers ----

async fn layered_history(
    config: &Ic3Config,
    seed: u64,
    steps: usize,
    resolved: &mut usize,
) -> TestResult {
    let mut log = Steps::new("layered_history", seed);
    let mut rng = Rng(seed.wrapping_mul(31_337).wrapping_add(5));
    let mut counter = 0usize;
    let repo = arrays_start(config, &mut counter).await?;
    for step in 0..steps {
        if rng.below(10) < 6 {
            // lane 0 for everyone: collisions are common
            let on = BRANCHES[rng.below(3) as usize];
            let ops = random_commit(&repo, on, 0, &mut rng, &mut counter).await?;
            log.push(
                step,
                format!("commit on {on}: {}", ops.join("; ")).trim_end().to_string(),
            );
            continue;
        }
        let Some((source, target)) = pick_merge(&mut rng) else { continue };
        let side = |n: u64| if n == 0 { Side::Source } else { Side::Target };
        let (meta_side, chunk_side) = (side(rng.below(2)), side(rng.below(2)));
        let ctx = format!(
            "seed {seed} step {step}: {source} -> {target}, metadata {meta_side:?}, chunks {chunk_side:?}"
        );
        let (src, MergeBase::Unique(base)) = base_of(&repo, source, target).await? else {
            continue;
        };
        let before = state(&repo, target).await?;
        let resolver = Arc::new(Fixed::new(
            NodeResolution::Inspect,
            side_answers(meta_side).0,
            side_answers(chunk_side).1,
        ));
        let want = arrays_oracle(
            &snapshot_state(&repo, &base).await?,
            &before,
            &state_at(&repo, &snap(&src)).await?,
            Some(meta_side),
            Some(chunk_side),
        )?;
        let result = repo.merge(&branch(source), target, with_resolver(&resolver)).await;
        log.push(
            step,
            format!(
                "merge {source} -> {target} ({meta_side:?}, {chunk_side:?}): {:?}",
                result.as_ref().map_err(|e| e.kind.to_string())
            ),
        );
        match result {
            Ok(_) => {
                *resolved += usize::from(resolver.calls() > 0);
                assert_eq!(state(&repo, target).await?, want, "{ctx}");
            }
            Err(err) => panic!("{ctx}: {err}"),
        }
    }
    log.finish();
    Ok(())
}

async fn layered_histories(config: &Ic3Config, default_seeds: u64) -> TestResult {
    let mut resolved = 0;
    for seed in seeds(default_seeds) {
        layered_history(config, seed, 60, &mut resolved).await?;
    }
    println!("merges with resolver calls: {resolved}");
    assert!(resolved > 0);
    Ok(())
}

#[tokio_test]
async fn random_layered_histories() -> TestResult {
    layered_histories(&history_config(), HISTORIES).await
}

// ---- node creates, deletes and replacements on a small pool of paths ----

const POOL: [&str; 8] = ["/g", "/g/x", "/g/h", "/g/h/y", "/a", "/n", "/n/c", "/g/z"];

fn parent_of(p: &str) -> Option<&str> {
    let i = p.rfind('/').unwrap();
    (i > 0).then(|| &p[..i])
}

fn is_group(node: Option<&Node>) -> bool {
    node.is_some_and(|n| n.0["node_type"] == "group")
}

fn is_array(node: Option<&Node>) -> bool {
    node.is_some_and(|n| n.0["node_type"] == "array")
}

/// `p` is strictly under `g`.
fn under(g: &str, p: &str) -> bool {
    p.len() > g.len() && p.starts_with(g) && p.as_bytes()[g.len()] == b'/'
}

/// The path-based three-way merge of strict merges: a node is its metadata and
/// chunks, wherever it came from; `Err` names the first conflict.
fn tree_oracle(base: &State, target: &State, source: &State) -> Result<State, String> {
    let paths: BTreeSet<&String> =
        base.keys().chain(target.keys()).chain(source.keys()).collect();
    // a group one side deleted or replaced, with additions or changes under it on
    // the other side
    for (x, y, who) in [(source, target, "source"), (target, source, "target")] {
        for g in base.keys().filter(|g| is_group(base.get(*g))) {
            // kept, or replaced the same way on both sides
            if is_group(x.get(g)) || x.get(g) == y.get(g) {
                continue;
            }
            if let Some(q) = paths.iter().find(|q| {
                under(g, q) && y.get(**q).is_some() && y.get(**q) != base.get(**q)
            }) {
                return Err(format!("{who} deleted {g}, the other changed {q}"));
            }
        }
    }
    let mut out = State::new();
    for p in paths {
        let (b, t, s) = (base.get(p), target.get(p), source.get(p));
        let node = if s == b || s == t {
            t.cloned()
        } else if t == b {
            s.cloned()
        } else {
            let (Some(b), Some(t), Some(s)) = (b, t, s) else {
                return Err(format!("{p}: created, deleted or replaced on both"));
            };
            Some(merge_array(p, (b, t, s), None, None)?)
        };
        if let Some(node) = node {
            out.insert(p.clone(), node);
        }
    }
    // the merged hierarchy must be one a session could have written: in particular
    // never a node under an array
    if let Some(p) =
        out.keys().find(|p| parent_of(p).is_some_and(|q| !is_group(out.get(q))))
    {
        return Err(format!("{p} without a parent group"));
    }
    Ok(out)
}

pub(crate) async fn random_tree_commit(
    repo: &Repository,
    on: &str,
    lane: u64,
    rng: &mut Rng,
    counter: &mut usize,
) -> TestResult<Vec<String>> {
    let mut current = state(repo, on).await?;
    let mut session = repo.writable_session(on).await?;
    let mut ops = Vec::new();
    // one op per path and commit keeps the model of the session trivial
    let mut used: BTreeSet<&str> = BTreeSet::new();
    for _ in 0..1 + rng.below(3) {
        let p = POOL[rng.below(POOL.len() as u64) as usize];
        if used.iter().any(|u| *u == p || under(u, p) || under(p, u)) {
            continue;
        }
        let parent_ok = parent_of(p).is_none_or(|q| is_group(current.get(q)));
        let node = current.get(p).cloned();
        let roll = rng.below(100);
        match node {
            None if parent_ok => {
                used.insert(p);
                if roll < 50 {
                    add_array(&mut session, p, &[6, 6]).await?;
                    let mut written = Vec::new();
                    if roll < 30 {
                        for _ in 0..1 + rng.below(9) {
                            *counter += 1;
                            let c = vec![
                                rng.below(6) as u32,
                                (lane * 2 + rng.below(2)) as u32,
                            ];
                            written.push(c.clone());
                            write_chunk(&mut session, p, &c, chunk_bytes(*counter))
                                .await?;
                        }
                    }
                    ops.push(format!("add array {p} with {written:?}"));
                } else {
                    let attrs = serde_json::json!({"v": rng.below(2)});
                    ops.push(format!("add group {p} {attrs}"));
                    session.add_group(path(p), group_meta(&attrs)).await?;
                }
                current.remove(p);
            }
            None => {}
            Some((meta, chunks)) if meta["node_type"] == "array" => {
                used.insert(p);
                match roll {
                    0..=54 => {
                        let mut written = Vec::new();
                        for _ in 0..1 + rng.below(4) {
                            *counter += 1;
                            let col = if rng.below(10) == 0 {
                                rng.below(6)
                            } else {
                                lane * 2 + rng.below(2)
                            };
                            let c = vec![rng.below(6) as u32, col as u32];
                            written.push(c.clone());
                            write_chunk(&mut session, p, &c, chunk_bytes(*counter))
                                .await?;
                        }
                        ops.push(format!("write {p} {written:?}"));
                    }
                    55..=69 => {
                        if let Some(c) = chunks
                            .keys()
                            .nth(rng.below(chunks.len().max(1) as u64) as usize)
                        {
                            ops.push(format!("delete chunk {p} {c:?}"));
                            session.delete_chunks(&path(p), [coords(c)]).await?;
                        }
                    }
                    70..=79 => {
                        ops.push(format!("delete array {p}"));
                        session.delete_array(path(p)).await?;
                    }
                    80..=89 => {
                        session.delete_array(path(p)).await?;
                        add_array(&mut session, p, &[6, 6]).await?;
                        if roll < 85 {
                            *counter += 1;
                            let c = vec![rng.below(6) as u32, (lane * 2) as u32];
                            ops.push(format!("replace array {p} with {c:?}"));
                            write_chunk(&mut session, p, &c, chunk_bytes(*counter))
                                .await?;
                        } else {
                            ops.push(format!("replace array {p}, empty"));
                        }
                    }
                    90..=94 => {
                        ops.push(format!("replace array {p} by a group"));
                        session.delete_array(path(p)).await?;
                        session
                            .add_group(path(p), group_meta(&serde_json::json!({})))
                            .await?;
                    }
                    _ => {
                        let k = rng.below(2);
                        ops.push(format!("attributes {p} k={k}"));
                        let doc = array_meta(&[6, 6], &serde_json::json!({"k": k}));
                        session
                            .update_array(&path(p), shape(&[6, 6]), dims(), doc)
                            .await?;
                    }
                }
            }
            Some(_) => {
                used.insert(p);
                match roll {
                    0..=29 => {
                        let attrs = serde_json::json!({"v": rng.below(3)});
                        ops.push(format!("update group {p} {attrs}"));
                        session.update_group(&path(p), group_meta(&attrs)).await?;
                    }
                    30..=49 => {
                        ops.push(format!("delete group {p}"));
                        session.delete_group(path(p)).await?;
                        current.retain(|q, _| !under(p, q));
                    }
                    50..=59 => {
                        ops.push(format!("replace group {p}"));
                        session.delete_group(path(p)).await?;
                        current.retain(|q, _| !under(p, q));
                        session
                            .add_group(path(p), group_meta(&serde_json::json!({})))
                            .await?;
                    }
                    60..=69 => {
                        ops.push(format!("replace group {p} by an array"));
                        session.delete_group(path(p)).await?;
                        current.retain(|q, _| !under(p, q));
                        add_array(&mut session, p, &[6, 6]).await?;
                    }
                    _ => {}
                }
            }
        }
    }
    if session.has_uncommitted_changes() {
        session.commit("random").execute().await?;
    }
    Ok(ops)
}

pub(crate) async fn tree_start(
    config: &Ic3Config,
    counter: &mut usize,
    x_chunk: bool,
) -> TestResult<Repository> {
    start(config, async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
        s.add_group(path("/g/h"), group_meta(&serde_json::json!({}))).await?;
        add_array(s, "/a", &[6, 6]).await?;
        add_array(s, "/g/x", &[6, 6]).await?;
        for i in 0..24u32 {
            *counter += 1;
            write_chunk(s, "/a", &[i / 6, i % 6], chunk_bytes(*counter)).await?;
        }
        if x_chunk {
            *counter += 1;
            write_chunk(s, "/g/x", &[0, 0], chunk_bytes(*counter)).await?;
        }
        Ok(())
    })
    .await
}

/// Array ids by path.
type Ids = BTreeMap<String, NodeId>;

async fn array_ids(repo: &Repository, version: &VersionInfo) -> TestResult<Ids> {
    let session = repo.readonly_session(version).await?;
    let nodes: Vec<_> =
        session.list_nodes(&Path::root()).await?.collect::<Result<_, _>>()?;
    Ok(nodes
        .into_iter()
        .filter(|n| matches!(n.node_data, NodeData::Array { .. }))
        .map(|n| (n.path.to_string(), n.id))
        .collect())
}

/// Where the engine may refuse a merge the path-based oracle accepts, because it
/// tells arrays apart by id (review 1, F5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stricter {
    /// A side deleted the base's array and created another one at the same path.
    Recreated,
    /// Both sides created (or replaced) an array at the same path, and one of them
    /// has chunks.
    CreatedOnBothWithChunks,
}

/// The three sides' states and array ids.
struct Sides<'a> {
    states: [&'a State; 3],
    ids: [&'a Ids; 3],
}

impl Sides<'_> {
    fn stricter_at(&self, p: &str) -> Option<Stricter> {
        let [bi, ti, si] = self.ids;
        let new = |ids: &Ids| ids.get(p).is_some_and(|id| bi.get(p) != Some(id));
        let chunks = |st: &State| st.get(p).is_some_and(|n| !n.1.is_empty());
        if new(ti) && new(si) && (chunks(self.states[1]) || chunks(self.states[2])) {
            Some(Stricter::CreatedOnBothWithChunks)
        } else if bi.contains_key(p) && (new(ti) || new(si)) {
            Some(Stricter::Recreated)
        } else {
            None
        }
    }

    /// A conflict at `p` the oracle doesn't have: explained if one of the classes
    /// holds at `p` or, for a subtree-scoped conflict, under it.
    fn explain(&self, p: &str) -> Option<Stricter> {
        let paths: BTreeSet<&String> =
            self.states.iter().flat_map(|s| s.keys()).collect();
        paths
            .into_iter()
            .filter(|q| q.as_str() == p || under(p, q))
            .find_map(|q| self.stricter_at(q))
    }
}

#[derive(Debug, Default)]
struct TreeStats {
    merged: usize,
    conflicts: usize,
    nothing: usize,
    ambiguous: usize,
    /// Refused merges the oracle accepts, by class and cause.
    stricter: BTreeMap<(Stricter, String), usize>,
}

async fn tree_history(
    config: &Ic3Config,
    seed: u64,
    steps: usize,
    stats: &mut TreeStats,
) -> TestResult {
    let mut log = Steps::new("tree_history", seed);
    let mut rng = Rng(seed.wrapping_mul(7919).wrapping_add(13));
    let mut counter = 0usize;
    let repo = tree_start(config, &mut counter, true).await?;
    for step in 0..steps {
        if rng.below(10) < 6 {
            let lane = rng.below(3);
            let on = BRANCHES[lane as usize];
            let ops = random_tree_commit(&repo, on, lane, &mut rng, &mut counter).await?;
            log.push(
                step,
                format!("commit on {on}: {}", ops.join("; ")).trim_end().to_string(),
            );
            continue;
        }
        let Some((source, target)) = pick_merge(&mut rng) else { continue };
        let ctx = format!("seed {seed} step {step}: {source} -> {target}");
        let (src, base) = base_of(&repo, source, target).await?;
        let before = state(&repo, target).await?;
        let target_ids = array_ids(&repo, &branch(target)).await?;
        let result = repo.merge(&branch(source), target, MergeOptions::default()).await;
        log.push(
            step,
            format!(
                "merge {source} -> {target}: {:?}",
                result.as_ref().map_err(|e| e.kind.to_string())
            ),
        );
        let base = match base {
            MergeBase::AlreadyMerged => {
                stats.nothing += 1;
                assert_eq!(result?, MergeOutcome::NothingToMerge, "{ctx}");
                continue;
            }
            MergeBase::Ambiguous(_) => {
                stats.ambiguous += 1;
                let err = result.expect_err(&ctx);
                assert!(
                    matches!(err.kind, RepositoryErrorKind::MergeBaseAmbiguous { .. }),
                    "{ctx}: {err}"
                );
                continue;
            }
            MergeBase::Unique(base) => base,
        };
        let base_state = snapshot_state(&repo, &base).await?;
        let source_state = state_at(&repo, &snap(&src)).await?;
        match (tree_oracle(&base_state, &before, &source_state), result) {
            (Ok(want), Ok(MergeOutcome::Merged(_))) => {
                stats.merged += 1;
                assert_eq!(state(&repo, target).await?, want, "{ctx}");
            }
            (Err(_), Err(err)) => {
                stats.conflicts += 1;
                assert!(failed_conflicts(&err.kind).is_some(), "{ctx}: {err}");
                assert_eq!(state(&repo, target).await?, before, "{ctx}");
            }
            (Ok(_), Err(err)) => {
                let conflicts =
                    failed_conflicts(&err.kind).unwrap_or_else(|| panic!("{ctx}: {err}"));
                assert_eq!(state(&repo, target).await?, before, "{ctx}");
                let base_ids = array_ids(&repo, &snap(&base)).await?;
                let source_ids = array_ids(&repo, &snap(&src)).await?;
                let sides = Sides {
                    states: [&base_state, &before, &source_state],
                    ids: [&base_ids, &target_ids, &source_ids],
                };
                for c in conflicts {
                    let p = c.path.to_string();
                    let class = sides.explain(&p).unwrap_or_else(|| {
                        panic!(
                            "{ctx}: conflict {c:?} where the oracle merges\nbase {:?}\ntarget {:?}\nsource {:?}",
                            base_state.get(&p),
                            before.get(&p),
                            source_state.get(&p)
                        )
                    });
                    assert!(
                        matches!(
                            (class, c.cause),
                            (
                                Stricter::Recreated,
                                Cause::DeletedVsChanged { .. } | Cause::CreatedOnBoth
                            ) | (Stricter::CreatedOnBothWithChunks, Cause::CreatedOnBoth)
                        ),
                        "{ctx}: {c:?} is not reported as {class:?}"
                    );
                    *stats
                        .stricter
                        .entry((class, format!("{:?}", c.cause)))
                        .or_default() += 1;
                }
            }
            (Ok(_), Ok(MergeOutcome::NothingToMerge)) => {
                panic!("{ctx}: nothing to merge with a unique base")
            }
            (Err(why), Ok(out)) => {
                panic!(
                    "{ctx}: MISSED CONFLICT, the oracle says {why}; engine {out:?}\nbase {:?}\ntarget {:?}\nsource {:?}\nmerged {:?}",
                    base_state.keys().collect::<Vec<_>>(),
                    before.keys().collect::<Vec<_>>(),
                    source_state.keys().collect::<Vec<_>>(),
                    state(&repo, target).await?.keys().collect::<Vec<_>>(),
                );
            }
        }
    }
    log.finish();
    Ok(())
}

async fn tree_histories(config: &Ic3Config, default_seeds: u64) -> TestResult {
    let mut stats = TreeStats::default();
    for seed in seeds(default_seeds) {
        tree_history(config, seed, 60, &mut stats).await?;
    }
    println!("{stats:?}");
    assert!(stats.merged > 0 && stats.conflicts > 0, "{stats:?}");
    Ok(())
}

/// The engine may be stricter than the oracle only in the [`Stricter`] classes.
#[tokio_test]
async fn random_tree_histories() -> TestResult {
    tree_histories(&history_config(), HISTORIES).await
}

// ---- the tree histories, every merge with a resolver that answers all conflicts at
// one layer or another ----

/// Mode 0 and 1 answer at the node layer, the others at the metadata and chunk
/// layers.
fn resolver_of(mode: u64) -> Fixed {
    use ChunksResolution as C;
    use MetadataResolution as M;
    use NodeResolution as N;
    match mode {
        0 => Fixed::new(N::TakeSource, M::Fail, C::Fail),
        1 => Fixed::new(N::TakeTarget, M::Fail, C::Fail),
        2 => Fixed::new(N::Inspect, M::TakeSource, C::TakeSource),
        3 => Fixed::new(N::Inspect, M::TakeTarget, C::TakeTarget),
        4 => Fixed::new(N::Inspect, M::TakeSource, C::PerChunk),
        _ => Fixed::new(N::Inspect, M::TakeTarget, C::TakeSource),
    }
}

/// The merge is a valid hierarchy, every node is one side's or blends both sides'
/// chunks, and a side whose answers were taken keeps its changes.
fn check_resolved(
    ctx: &str,
    mode: u64,
    base: &State,
    target: &State,
    source: &State,
    merged: &State,
) {
    let keys = |st: &State| st.keys().cloned().collect::<Vec<_>>();
    let all = format!(
        "base {:?}\ntarget {:?}\nsource {:?}\nmerged {:?}",
        keys(base),
        keys(target),
        keys(source),
        keys(merged)
    );
    for p in merged.keys() {
        if let Some(parent) = parent_of(p) {
            assert!(
                is_group(merged.get(parent)),
                "{ctx}: {p} without a parent group\n{all}"
            );
        }
    }
    let paths: BTreeSet<&String> = base
        .keys()
        .chain(target.keys())
        .chain(source.keys())
        .chain(merged.keys())
        .collect();
    for p in paths {
        let (b, t, s, r) = (base.get(p), target.get(p), source.get(p), merged.get(p));
        let from_a_side = r == t
            || r == s
            || match (t, s, r) {
                (Some(t), Some(s), Some(r)) => {
                    (r.0 == t.0 || r.0 == s.0)
                        && r.1
                            .iter()
                            .all(|(c, v)| t.1.get(c) == Some(v) || s.1.get(c) == Some(v))
                        && t.1.keys().chain(s.1.keys()).all(|c| {
                            r.1.contains_key(c)
                                || !t.1.contains_key(c)
                                || !s.1.contains_key(c)
                                || b.is_some_and(|b| b.1.contains_key(c))
                        })
                }
                _ => false,
            };
        let detail = format!("base {b:?}\ntarget {t:?}\nsource {s:?}\nmerged {r:?}");
        assert!(from_a_side, "{ctx}: {p} is neither side's\n{detail}");
        match mode {
            0 | 2 | 4 if t == b => {
                assert!(r == s, "{ctx}: {p} lost the source's change\n{detail}");
            }
            1 | 3 if s == b => {
                assert!(r == t, "{ctx}: {p} lost the target's change\n{detail}");
            }
            _ => {}
        }
    }
}

/// A conflict that only the node layer resolves (review 1, F6): a metadata answer
/// would decide chunks too.
fn needs_a_node_answer(c: &UnresolvedConflict, target: &State, source: &State) -> bool {
    let p = c.path.to_string();
    let (t, s) = (target.get(&p), source.get(&p));
    let refless = |n: Option<&Node>| is_array(n) && n.is_some_and(|n| n.1.is_empty());
    match c.cause {
        Cause::DeletedVsChanged { .. } => true,
        Cause::CreatedOnBoth => {
            !((is_group(t) && is_group(s)) || (refless(t) && refless(s)))
        }
        _ => false,
    }
}

#[derive(Debug, Default)]
struct ResolvedStats {
    merged: usize,
    with_resolver_calls: usize,
    /// Merges refused because only the node layer could answer a conflict.
    needs_a_node_answer: usize,
    skipped: usize,
}

async fn resolved_history(
    config: &Ic3Config,
    seed: u64,
    steps: usize,
    stats: &mut ResolvedStats,
) -> TestResult {
    let mut log = Steps::new("resolved_history", seed);
    let mut rng = Rng(seed.wrapping_mul(104_729).wrapping_add(7));
    let mut counter = 0usize;
    let repo = tree_start(config, &mut counter, false).await?;
    for step in 0..steps {
        if rng.below(10) < 6 {
            // every lane writes the same columns: chunk collisions are common
            let on = BRANCHES[rng.below(3) as usize];
            let ops = random_tree_commit(&repo, on, 0, &mut rng, &mut counter).await?;
            log.push(
                step,
                format!("commit on {on}: {}", ops.join("; ")).trim_end().to_string(),
            );
            continue;
        }
        let Some((source, target)) = pick_merge(&mut rng) else { continue };
        let mode = rng.below(6);
        let ctx = format!("seed {seed} step {step} mode {mode}: {source} -> {target}");
        let (src, MergeBase::Unique(base)) = base_of(&repo, source, target).await? else {
            stats.skipped += 1;
            continue;
        };
        let before = state(&repo, target).await?;
        let resolver = Arc::new(resolver_of(mode));
        let result = repo.merge(&branch(source), target, with_resolver(&resolver)).await;
        log.push(
            step,
            format!(
                "merge {source} -> {target} (mode {mode}): {:?}",
                result.as_ref().map_err(|e| e.kind.to_string())
            ),
        );
        let source_state = state_at(&repo, &snap(&src)).await?;
        match result {
            Ok(_) => {
                stats.merged += 1;
                stats.with_resolver_calls += usize::from(resolver.calls() > 0);
                check_resolved(
                    &ctx,
                    mode,
                    &snapshot_state(&repo, &base).await?,
                    &before,
                    &source_state,
                    &state(&repo, target).await?,
                );
            }
            Err(err) => {
                let conflicts =
                    failed_conflicts(&err.kind).unwrap_or_else(|| panic!("{ctx}: {err}"));
                assert!(
                    mode >= 2
                        && conflicts.iter().all(|c| needs_a_node_answer(
                            c,
                            &before,
                            &source_state
                        )),
                    "{ctx}: {err}"
                );
                assert_eq!(state(&repo, target).await?, before, "{ctx}");
                stats.needs_a_node_answer += 1;
            }
        }
    }
    log.finish();
    Ok(())
}

async fn resolved_histories(config: &Ic3Config, default_seeds: u64) -> TestResult {
    let mut stats = ResolvedStats::default();
    for seed in seeds(default_seeds) {
        resolved_history(config, seed, 60, &mut stats).await?;
    }
    println!("{stats:?}");
    assert!(stats.with_resolver_calls > 0, "{stats:?}");
    Ok(())
}

#[tokio_test]
async fn random_resolved_histories() -> TestResult {
    resolved_histories(&history_config(), HISTORIES).await
}

// ---- batch sizes ----

/// In-tree arrays changed on both sides, new ones from the source and one deleted by
/// the source: a strict merge of many arrays whose refs are blended in the tree.
async fn multi_array_in_tree_merge(config: &Ic3Config) -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(&storage, config).await?;
    let arrays: Vec<String> = (0..6).map(|i| format!("/g/a{i}")).collect();
    let mut counter = 0usize;
    let m = commit(&repo, "main", async |s| {
        s.add_group(path("/g"), group_meta(&serde_json::json!({}))).await?;
        for p in &arrays {
            add_array(s, p, &[8, 8]).await?;
            for i in 0..20u32 {
                counter += 1;
                write_chunk(s, p, &[i / 8, i % 8], chunk_bytes(counter)).await?;
            }
        }
        Ok(())
    })
    .await?;
    repo.create_branch("dev", &m).await?;
    for (b, col) in [("main", 4u32), ("dev", 6)] {
        commit(&repo, b, async |s| {
            for p in &arrays[..5] {
                for r in 0..8u32 {
                    counter += 1;
                    write_chunk(s, p, &[r, col], chunk_bytes(counter)).await?;
                }
                s.delete_chunks(&path(p), [coords(&[0, col - 4])]).await?;
            }
            Ok(())
        })
        .await?;
    }
    commit(&repo, "dev", async |s| {
        s.delete_array(path(&arrays[5])).await?;
        for p in ["/g/new0", "/g/new1"] {
            add_array(s, p, &[8, 8]).await?;
            for i in 0..20u32 {
                counter += 1;
                write_chunk(s, p, &[i / 8, i % 8], chunk_bytes(counter)).await?;
            }
        }
        Ok(())
    })
    .await?;
    let want = tree_oracle(
        &snapshot_state(&repo, &m).await?,
        &state(&repo, "main").await?,
        &state(&repo, "dev").await?,
    )?;
    let out = repo.merge(&branch("dev"), "main", MergeOptions::default()).await?;
    let MergeOutcome::Merged(merged) = out else { panic!("a merge commit expected") };
    assert_eq!(state(&repo, "main").await?, want);
    for p in arrays[..5].iter().map(String::as_str).chain(["/g/new0", "/g/new1"]) {
        assert!(
            matches!(record_at(&repo, &merged, p).await?.refs, RecordRefs::InTree),
            "{p}"
        );
    }
    Ok(())
}

#[tokio_test]
async fn many_in_tree_arrays_merge() -> TestResult {
    multi_array_in_tree_merge(&history_config()).await
}

/// Batches of chunk-refs mutations and of target lookups are crossed in most merges.
#[tokio_test]
async fn tiny_merge_batches() -> TestResult {
    let config = Ic3Config {
        merge_refs_batch: Some(5),
        merge_lookup_batch: Some(3),
        ..history_config()
    };
    multi_array_in_tree_merge(&config).await?;
    arrays_histories(&config, 10).await?;
    layered_histories(&config, 10).await?;
    tree_histories(&config, 10).await?;
    resolved_histories(&config, 10).await
}
