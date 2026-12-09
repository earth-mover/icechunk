//! Index queries (N§9.4): predicates over named indexes become key ranges of the
//! index trees, evaluated by scan or probe into sorted, distinct node keys, then
//! counted, turned into paths, or into records read from the node tree.

use std::{collections::BTreeMap, ops::Range, pin::pin, sync::LazyLock};

use bytes::Bytes;
use futures::{TryStreamExt as _, future::BoxFuture, future::try_join_all};
use icechunk_types::error::ICResultCtxExt as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::debug;

use super::{
    V3ResultExt as _,
    index::{
        IndexDefinition, IndexKind, btree_data,
        delta::{overlapping_deltas, visible_entries},
        maintain::def_entries,
        spatial::{BBox, RANGE_BUDGET, intersects, parse_box},
    },
    invalid, malformed,
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    format::{
        Path, SnapshotId,
        v3::{
            fields::reassemble,
            ids::IndexId,
            keys::{node_key, path_from_node_key, prefix_successor},
            record::NodeRecord,
            values::{
                IndexValue, MISSING_PREFIX, PRESENT_PREFIX, ValueType, split_index_key,
                value_prefix,
            },
        },
    },
    session::SessionResult,
};

/// A query over named indexes. JSON form: `{"eq": {"index": "tile", "value": "T01"}}`,
/// `{"range": {"index": "cloud", "lo": 0, "hi": 10}}` (`lo ≤ v < hi`, an absent
/// bound is open), `{"missing": {"index": "version"}}`,
/// `{"intersects": {"index": "bbox", "bbox": [w, s, e, n]}}` (on an `xz2` index,
/// closed intervals, `w > e` wraps), `{"and": [..]}`, `{"or": [..]}`.
///
/// Query values go through the index's value pipeline, lossy transforms included, so
/// they compare in the index's value space: on an index with `round(floor)`,
/// `Range { hi: 10.5 }` becomes `hi = 10` and excludes 10. A value the pipeline can't
/// convert is an error. `Eq(NaN)` matches NaN entries; `Range` never matches NaN, even
/// with an open upper bound.
///
/// `Missing` is the nodes the index's `where` accepts that have no value in it; the
/// index needs `index_missing`. `Eq` and `Range` never match those nodes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryExpr {
    Eq {
        index: String,
        value: Value,
    },
    Range {
        index: String,
        #[serde(default)]
        lo: Option<Value>,
        #[serde(default)]
        hi: Option<Value>,
    },
    Missing {
        index: String,
    },
    /// The nodes whose box intersects `bbox`, on an index with an `xz2` transform.
    Intersects {
        index: String,
        bbox: Value,
    },
    And(Vec<QueryExpr>),
    Or(Vec<QueryExpr>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryOutput {
    Count,
    Paths,
    Records,
}

/// Results in node-key order, after the `after` path of the query if any. `limit`
/// applies to paths and records, never to `Count`.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryResult {
    Count(u64),
    Paths(Vec<Path>),
    /// Path and `zarr.json`.
    Records(Vec<(Path, Bytes)>),
}

/// How a top-level `And` is evaluated; anything else is always scanned.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QueryStrategy {
    /// Probe when the smallest estimate is at most 1/8 of the next, else scan.
    #[default]
    Auto,
    Scan,
    /// Probe with child `driver` of the `And` as the driver; the smallest estimate
    /// when `None`.
    Probe {
        driver: Option<usize>,
    },
}

/// Sorted, distinct node keys.
type Keys = Vec<Vec<u8>>;

/// The most values a `Range` probe enumerates.
const MAX_PROBE_VALUES: i128 = 1024;
/// The most keys one probe looks up; beyond, the predicate is scanned.
const MAX_PROBE_KEYS: usize = 1 << 20;
/// A limited query is walked in node-key order (`walk`) when it expects to read at
/// most 1/`WALK_RATIO` of the index keys a scan would.
const WALK_RATIO: u128 = 16;
/// The fewest and the most node records a walk reads before it gives up and the query
/// is scanned instead (it reads 8× the records it expects, within these bounds).
const WALK_MIN_NODES: u128 = 4096;
const WALK_MAX_NODES: u128 = 1 << 16;
/// A non-probed child of an `And` is left to the residual filter instead of scanned
/// when its estimate is at least `DEFER_RATIO` times the smallest child's, and that
/// one's is at most `DEFER_MAX_CANDIDATES`. A record read costs far more than an index
/// key scanned: on Sentinel-2 (26M granules), testing 7k bbox candidates' records beat
/// scanning 6.4M cloud-cover keys, but lost to scanning 400k keys of a month.
const DEFER_RATIO: u128 = 256;
const DEFER_MAX_CANDIDATES: u64 = 1 << 18;
/// Above this least estimate, an `And`'s children are counted exactly before planning
/// (`refine_estimate`): a few boundary leaves each, against a scan of that many keys.
const REFINE_ABOVE: u64 = 4096;

/// A leaf predicate: the index keys in `[lo, hi)` (`hi` `None`: unbounded); keys
/// carry the presence tag.
#[derive(Debug)]
struct Leaf {
    /// Position in the snapshot's index list.
    pos: usize,
    vt: ValueType,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
    /// The encoded values a probe looks up, ascending; `None`: not enumerable.
    values: Option<Vec<Vec<u8>>>,
    /// An `Eq` or a `Missing`: each node has at most one entry in the range.
    eq: bool,
}

#[derive(Debug)]
enum Pred {
    Leaf(Leaf),
    /// The code ranges of an `intersects`, one leaf each: a superset of the matches,
    /// until the residual filter.
    Intersects {
        pos: usize,
        bbox: BBox,
        ranges: Vec<Leaf>,
    },
    And(Vec<Pred>),
    Or(Vec<Pred>),
}

impl Pred {
    fn has_intersects(&self) -> bool {
        match self {
            Pred::Leaf(_) => false,
            Pred::Intersects { .. } => true,
            Pred::And(children) | Pred::Or(children) => {
                children.iter().any(Pred::has_intersects)
            }
        }
    }

    fn positions(&self, out: &mut Vec<usize>) {
        match self {
            Pred::Leaf(l) => out.push(l.pos),
            Pred::Intersects { pos, .. } => out.push(*pos),
            Pred::And(children) | Pred::Or(children) => {
                children.iter().for_each(|c| c.positions(out));
            }
        }
    }
}

fn invalid_query<T>(m: impl std::fmt::Display) -> SessionResult<T> {
    Err(invalid(format!("query: {m}"))).inject()
}

/// The nodes matching `expr`, after `after` in node-key order (exclusive), then the
/// first `limit` of them.
pub async fn run_query(
    reader: &TreeReader<'_>,
    expr: &QueryExpr,
    output: QueryOutput,
    limit: Option<u64>,
    after: Option<&Path>,
) -> SessionResult<QueryResult> {
    run_query_with(reader, expr, output, limit, after, QueryStrategy::Auto).await
}

/// [`run_query`] with a strategy for a top-level `And`.
#[doc(hidden)]
pub async fn run_query_with(
    reader: &TreeReader<'_>,
    expr: &QueryExpr,
    output: QueryOutput,
    limit: Option<u64>,
    after: Option<&Path>,
    strategy: QueryStrategy,
) -> SessionResult<QueryResult> {
    let pred = compile(reader.snap, expr)?;
    // Entry counts are node counts only where a node has at most one entry in range:
    // an `Eq`, since a record's values are distinct, or any range of an index this
    // client has seen to be single-valued in this snapshot (`learn_single_valued`).
    let counted_leaf = match (output, &pred, after) {
        (QueryOutput::Count, Pred::Leaf(l), None) if deltas(reader, l)?.is_empty() => {
            Some(l)
        }
        _ => None,
    };
    if let Some(l) = counted_leaf
        && (l.eq || single_valued(reader.snap, l.pos))
    {
        debug!(index = l.pos, "query plan: count from entry counts");
        let n =
            reader.count(TreeSel::Index(l.pos), &l.lo, l.hi.as_deref()).await.inject()?;
        return Ok(QueryResult::Count(n));
    }
    if strategy == QueryStrategy::Auto
        && output != QueryOutput::Count
        && let Some(result) = walk_if_cheaper(reader, &pred, output, limit, after).await?
    {
        return Ok(result);
    }
    let (mut keys, deferred) = match (&pred, strategy) {
        (Pred::And(children), QueryStrategy::Auto | QueryStrategy::Probe { .. }) => {
            evaluate_and(reader, children, strategy).await?
        }
        _ => {
            debug!("query plan: scan");
            (scan(reader, &pred).await?, false)
        }
    };
    if let Some(after) = after {
        let after = node_key(after);
        keys.drain(..keys.partition_point(|k| *k <= after));
    }
    let take =
        |n: usize| limit.map_or(n, |l| n.min(usize::try_from(l).unwrap_or(usize::MAX)));
    if pred.has_intersects() || deferred {
        debug!(candidates = keys.len(), "query plan: residual filter");
        let defs = definitions(reader, &pred)?;
        let docs = output == QueryOutput::Records;
        // with a limit, candidates are filtered in growing batches until it is reached;
        // a batch holds every node leaf it touches, so batches stay under
        // `RESIDUAL_BATCH` keys whatever the candidates or the limit
        let want = (output != QueryOutput::Count).then(|| take(keys.len()));
        let mut matched = Vec::new();
        let mut counted = 0u64;
        let (mut start, mut batch) =
            (0, want.map_or(RESIDUAL_BATCH, |n| n.clamp(64, RESIDUAL_BATCH)));
        while start < keys.len() && want.is_none_or(|n| matched.len() < n) {
            let end = keys.len().min(start.saturating_add(batch));
            let found = residual(reader, &pred, &keys[start..end], &defs, docs).await?;
            if output == QueryOutput::Count {
                counted += found.len() as u64;
            } else {
                matched.extend(found);
            }
            (start, batch) = (end, batch.saturating_mul(2).min(RESIDUAL_BATCH));
        }
        if output == QueryOutput::Count {
            return Ok(QueryResult::Count(counted));
        }
        matched.truncate(take(matched.len()));
        return Ok(match output {
            QueryOutput::Records => QueryResult::Records(
                matched
                    .into_iter()
                    .map(|(p, doc)| (p, doc.unwrap_or_default()))
                    .collect(),
            ),
            _ => QueryResult::Paths(matched.into_iter().map(|(p, _)| p).collect()),
        });
    }
    if let Some(l) = counted_leaf {
        learn_single_valued(reader, l, keys.len() as u64).await?;
    }
    let first = &keys[..take(keys.len())];
    match output {
        QueryOutput::Count => Ok(QueryResult::Count(keys.len() as u64)),
        QueryOutput::Paths => first
            .iter()
            .map(|k| path_from_node_key(k).or_repo().inject())
            .collect::<SessionResult<_>>()
            .map(QueryResult::Paths),
        QueryOutput::Records => records(reader, first).await.map(QueryResult::Records),
    }
}

fn compile(snap: &SnapshotV3, e: &QueryExpr) -> SessionResult<Pred> {
    let index = |name: &str| -> SessionResult<(usize, IndexDefinition)> {
        match snap.index_by_name(name) {
            Some((pos, _)) => {
                Ok((pos, IndexDefinition::from_entry(&snap.data.indexes[pos])?))
            }
            None => invalid_query(format!("unknown index {name:?}")),
        }
    };
    let convert = |def: &IndexDefinition, v: &Value| -> SessionResult<IndexValue> {
        let IndexKind::BTree(b) = &def.kind;
        match b.pipeline.convert(b.value_type, v)? {
            Some(converted) => Ok(converted),
            None => invalid_query(format!(
                "value {v} doesn't convert to {:?} for index {:?}",
                b.value_type, def.name
            )),
        }
    };
    let value_type = |def: &IndexDefinition| {
        let IndexKind::BTree(b) = &def.kind;
        b.value_type
    };
    let xz2 = |def: &IndexDefinition| {
        let IndexKind::BTree(b) = &def.kind;
        b.pipeline.xz2(b.value_type)
    };
    let not_spatial = |name: &str, def: &IndexDefinition| -> SessionResult<()> {
        if xz2(def)?.is_some() {
            return invalid_query(format!(
                "index {name:?} holds xz2 codes: query it with intersects"
            ));
        }
        Ok(())
    };
    match e {
        QueryExpr::Eq { index: name, value } => {
            let (pos, def) = index(name)?;
            not_spatial(name, &def)?;
            let enc = value_prefix(&convert(&def, value)?);
            Ok(Pred::Leaf(Leaf {
                pos,
                vt: value_type(&def),
                hi: prefix_successor(&enc),
                lo: enc.clone(),
                values: Some(vec![enc]),
                eq: true,
            }))
        }
        QueryExpr::Range { index: name, lo, hi } => {
            let (pos, def) = index(name)?;
            not_spatial(name, &def)?;
            let lo = lo.as_ref().map(|v| convert(&def, v)).transpose()?;
            let hi = hi.as_ref().map(|v| convert(&def, v)).transpose()?;
            Ok(Pred::Leaf(range_leaf(pos, value_type(&def), lo.as_ref(), hi.as_ref())))
        }
        QueryExpr::Missing { index: name } => {
            let (pos, def) = index(name)?;
            let IndexKind::BTree(b) = &def.kind;
            if !b.index_missing {
                return invalid_query(format!(
                    "index {name:?} doesn't index missing values"
                ));
            }
            Ok(Pred::Leaf(Leaf {
                pos,
                vt: b.value_type,
                lo: MISSING_PREFIX.to_vec(),
                hi: Some(PRESENT_PREFIX.to_vec()),
                values: Some(vec![MISSING_PREFIX.to_vec()]),
                eq: true,
            }))
        }
        QueryExpr::Intersects { index: name, bbox } => {
            let (pos, def) = index(name)?;
            let Some(grid) = xz2(&def)? else {
                return invalid_query(format!("index {name:?} has no xz2 transform"));
            };
            let Some(bbox) = parse_box(bbox) else {
                return invalid_query(format!("bbox {bbox} is not a box"));
            };
            let vt = value_type(&def);
            let ranges = grid
                .ranges(&bbox, RANGE_BUDGET)
                .into_iter()
                .map(|(lo, hi)| Leaf {
                    pos,
                    vt,
                    lo: value_prefix(&IndexValue::Int64(lo)),
                    hi: Some(value_prefix(&IndexValue::Int64(hi.saturating_add(1)))),
                    values: None,
                    eq: false,
                })
                .collect();
            Ok(Pred::Intersects { pos, bbox, ranges })
        }
        QueryExpr::And(children) | QueryExpr::Or(children) => {
            if children.is_empty() {
                return invalid_query("an empty and/or");
            }
            let children = children
                .iter()
                .map(|c| compile(snap, c))
                .collect::<SessionResult<Vec<_>>>()?;
            Ok(match e {
                QueryExpr::And(_) => Pred::And(children),
                _ => Pred::Or(children),
            })
        }
    }
}

fn range_leaf(
    pos: usize,
    vt: ValueType,
    lo: Option<&IndexValue>,
    hi: Option<&IndexValue>,
) -> Leaf {
    let empty = Leaf {
        pos,
        vt,
        lo: Vec::new(),
        hi: Some(Vec::new()),
        values: Some(Vec::new()),
        eq: false,
    };
    let is_nan =
        |v: Option<&IndexValue>| matches!(v, Some(IndexValue::Float64(f)) if f.is_nan());
    // no value compares with NaN
    if is_nan(lo) || is_nan(hi) {
        return empty;
    }
    let lo_enc = lo.map_or_else(|| PRESENT_PREFIX.to_vec(), value_prefix);
    let hi_enc = match (hi, vt) {
        (Some(v), _) => Some(value_prefix(v)),
        // canonical NaN sorts after every other float64
        (None, ValueType::Float64) => Some(value_prefix(&IndexValue::Float64(f64::NAN))),
        (None, _) => None,
    };
    if hi_enc.as_ref().is_some_and(|hi| *hi <= lo_enc) {
        return empty;
    }
    let values = match (lo, hi) {
        (Some(IndexValue::Int64(a)), Some(IndexValue::Int64(b)))
            if i128::from(*b) - i128::from(*a) <= MAX_PROBE_VALUES =>
        {
            Some((*a..*b).map(|v| value_prefix(&IndexValue::Int64(v))).collect())
        }
        _ if vt == ValueType::Bool => Some(
            [false, true]
                .map(|b| value_prefix(&IndexValue::Bool(b)))
                .into_iter()
                .filter(|v| *v >= lo_enc && hi_enc.as_ref().is_none_or(|hi| v < hi))
                .collect(),
        ),
        _ => None,
    };
    Leaf { pos, vt, lo: lo_enc, hi: hi_enc, values, eq: false }
}

/// The deltas of the predicate's index overlapping its range, oldest first.
fn deltas(reader: &TreeReader<'_>, l: &Leaf) -> SessionResult<Vec<TreeSel>> {
    let btree = btree_data(reader.snap, l.pos)?;
    Ok(overlapping_deltas(l.pos, &btree.deltas, &l.lo, l.hi.as_deref()))
}

/// Without reads: a leaf's from its embedded root and its overlapping deltas' put
/// counts, an `Or`'s the sum of its children's, an `And`'s their least.
fn estimate_pred(reader: &TreeReader<'_>, p: &Pred) -> SessionResult<u64> {
    match p {
        Pred::Leaf(l) => estimate(reader, l),
        Pred::Intersects { ranges, .. } => ranges
            .iter()
            .try_fold(0u64, |acc, l| Ok(acc.saturating_add(estimate(reader, l)?))),
        Pred::Or(children) => children
            .iter()
            .try_fold(0u64, |acc, c| Ok(acc.saturating_add(estimate_pred(reader, c)?))),
        Pred::And(children) => children
            .iter()
            .try_fold(u64::MAX, |acc, c| Ok(acc.min(estimate_pred(reader, c)?))),
    }
}

/// `coarse`, made exact for a leaf and an `intersects` (the index entries in range,
/// from the trees' entry counts: boundary leaves only, plus the deltas' puts); an `And`
/// or `Or` keeps its estimate.
async fn refine_estimate(
    reader: &TreeReader<'_>,
    p: &Pred,
    coarse: u64,
) -> SessionResult<u64> {
    let exact = async |l: &Leaf| -> SessionResult<u64> {
        let base =
            reader.count(TreeSel::Index(l.pos), &l.lo, l.hi.as_deref()).await.inject()?;
        deltas(reader, l)?.into_iter().try_fold(base, |acc, sel| {
            Ok(acc.saturating_add(delta_data(reader, sel)?.puts))
        })
    };
    match p {
        Pred::Leaf(l) => exact(l).await,
        Pred::Intersects { ranges, .. } => Ok(try_join_all(ranges.iter().map(exact))
            .await?
            .into_iter()
            .fold(0u64, u64::saturating_add)),
        Pred::And(_) | Pred::Or(_) => Ok(coarse),
    }
}

fn estimate(reader: &TreeReader<'_>, l: &Leaf) -> SessionResult<u64> {
    let base =
        reader.root_estimate(TreeSel::Index(l.pos), &l.lo, l.hi.as_deref()).inject()?;
    deltas(reader, l)?.into_iter().try_fold(base, |acc, sel| {
        let puts = delta_data(reader, sel)?.puts;
        match acc.checked_add(puts) {
            Some(n) => Ok(n),
            None => Err(malformed("delta puts overflow")).inject(),
        }
    })
}

fn delta_data<'a>(
    reader: &TreeReader<'a>,
    sel: TreeSel,
) -> SessionResult<&'a crate::format::v3::page::BTreeDeltaData> {
    let found = match sel {
        TreeSel::Delta { index, delta } => {
            reader.snap.btree(index).and_then(|b| b.deltas.get(delta))
        }
        _ => None,
    };
    match found {
        Some(d) => Ok(d),
        None => Err(invalid(format!("{sel:?} is not a delta"))).inject(),
    }
}

/// Every leaf predicate scanned, concurrently; `And` intersects, `Or` unites.
fn scan<'a>(
    reader: &'a TreeReader<'_>,
    p: &'a Pred,
) -> BoxFuture<'a, SessionResult<Keys>> {
    Box::pin(async move {
        match p {
            Pred::Leaf(l) => scan_leaf(reader, l).await,
            Pred::Intersects { ranges, .. } => {
                let lists =
                    try_join_all(ranges.iter().map(|l| scan_leaf(reader, l))).await?;
                Ok(unite(lists))
            }
            Pred::And(children) => {
                let lists =
                    try_join_all(children.iter().map(|c| scan(reader, c))).await?;
                Ok(intersect_all(lists))
            }
            Pred::Or(children) => {
                let lists =
                    try_join_all(children.iter().map(|c| scan(reader, c))).await?;
                Ok(unite(lists))
            }
        }
    })
}

/// The node keys of the visible index entries in the predicate's range.
/// Most candidates whose node records a residual filter reads at once: a batch holds
/// every node leaf its keys fall in.
const RESIDUAL_BATCH: usize = 16_384;

/// (snapshot, index) pairs whose index this client has seen to be single-valued: every
/// node has at most one entry, so the entry count of any key range is its node count.
/// Snapshots are immutable, so an entry never goes stale. Client-side only: the format
/// records no such property.
static SINGLE_VALUED: LazyLock<quick_cache::sync::Cache<(SnapshotId, IndexId), ()>> =
    LazyLock::new(|| quick_cache::sync::Cache::new(SINGLE_VALUED_ENTRIES));
const SINGLE_VALUED_ENTRIES: usize = 4096;

fn single_valued_key(snap: &SnapshotV3, pos: usize) -> Option<(SnapshotId, IndexId)> {
    snap.data.indexes.get(pos).map(|i| (snap.id().clone(), i.def.id))
}

fn single_valued(snap: &SnapshotV3, pos: usize) -> bool {
    single_valued_key(snap, pos).is_some_and(|k| SINGLE_VALUED.get(&k).is_some())
}

/// After a count of `nodes` matches by scanning leaf `l` of an index without deltas:
/// when the range holds every entry of the index and as many nodes as entries, no
/// node has two entries, and later range counts of the index in this snapshot can use
/// entry counts (`TreeReader::count`, which reads only boundary leaves).
async fn learn_single_valued(
    reader: &TreeReader<'_>,
    l: &Leaf,
    nodes: u64,
) -> SessionResult<()> {
    if l.eq || single_valued(reader.snap, l.pos) {
        return Ok(());
    }
    let total = btree_data(reader.snap, l.pos)?.tree.entry_count;
    if nodes != total {
        return Ok(());
    }
    let in_range =
        reader.count(TreeSel::Index(l.pos), &l.lo, l.hi.as_deref()).await.inject()?;
    if in_range == total
        && let Some(key) = single_valued_key(reader.snap, l.pos)
    {
        debug!(index = l.pos, entries = total, "index is single-valued");
        SINGLE_VALUED.insert(key, ());
    }
    Ok(())
}

async fn scan_leaf(reader: &TreeReader<'_>, l: &Leaf) -> SessionResult<Keys> {
    let mut out = Vec::new();
    let mut entries = pin!(visible_entries(reader, l.pos, l.lo.clone(), l.hi.clone()));
    while let Some(key) = entries.try_next().await? {
        let (_, node_key) = split_index_key(l.vt, &key).or_repo().inject()?;
        out.push(node_key.to_vec());
    }
    // within one value the node keys ascend; a node with several values in range
    // repeats
    if !out.is_sorted_by(|a, b| a < b) {
        out.sort_unstable();
        out.dedup();
    }
    Ok(out)
}

fn unite(lists: Vec<Keys>) -> Keys {
    let mut keys: Keys = lists.into_iter().flatten().collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// The elements of `x` in `y`, both sorted.
fn intersect(mut x: Keys, y: &[Vec<u8>]) -> Keys {
    let mut rest = y;
    x.retain(|k| {
        rest = &rest[rest.partition_point(|q| q < k)..];
        rest.first() == Some(k)
    });
    x
}

/// Smallest first.
fn intersect_all(mut lists: Vec<Keys>) -> Keys {
    lists.sort_by_key(Vec::len);
    let mut lists = lists.into_iter();
    let first = lists.next().unwrap_or_default();
    lists.fold(first, |acc, l| intersect(acc, &l))
}

/// A top-level `And`, planned from estimates without reads. With a driver (by
/// `strategy`, or one with at most 1/8 of the next smallest estimate), the driver's
/// node keys are the candidates that each other child narrows, by probe where its
/// values are enumerable; the children that can't be probed are scanned together with
/// the driver, then the probes of the others run together. Without a driver every
/// child is scanned and the lists intersect.
///
/// With `Auto`, a non-probed child far larger than the smallest child (`DEFER_RATIO`)
/// is not evaluated here: the result is then a superset, and `true` says the residual
/// filter must test every candidate's record against the whole query.
async fn evaluate_and(
    reader: &TreeReader<'_>,
    children: &[Pred],
    strategy: QueryStrategy,
) -> SessionResult<(Keys, bool)> {
    let mut estimates = children
        .iter()
        .map(|c| estimate_pred(reader, c))
        .collect::<SessionResult<Vec<_>>>()?;
    if strategy == QueryStrategy::Auto
        && estimates.iter().min().is_some_and(|&least| least > REFINE_ABOVE)
    {
        // the root's estimates count whole subtrees: too coarse to tell a small child
        // (a bbox's few cells) from a large one, so count the leaves exactly
        estimates = try_join_all(
            children.iter().zip(&estimates).map(|(c, &e)| refine_estimate(reader, c, e)),
        )
        .await?;
    }
    let mut order: Vec<usize> = (0..children.len()).collect();
    order.sort_by_key(|&i| (estimates[i], i));
    let probeable =
        |i: usize| matches!(&children[i], Pred::Leaf(l) if l.values.is_some());
    let deferred: Vec<usize> = match (strategy, order.first()) {
        (QueryStrategy::Auto, Some(&least))
            if estimates[least] <= DEFER_MAX_CANDIDATES =>
        {
            let floor = u128::from(estimates[least]).max(1) * DEFER_RATIO;
            order[1..]
                .iter()
                .copied()
                .filter(|&i| !probeable(i) && u128::from(estimates[i]) >= floor)
                .collect()
        }
        _ => Vec::new(),
    };
    if !deferred.is_empty() {
        debug!(?estimates, ?deferred, "query plan: children left to the residual filter");
        order.retain(|i| !deferred.contains(i));
    }
    let deferring = !deferred.is_empty();
    let probe = match strategy {
        QueryStrategy::Probe { driver: Some(d) } => {
            let Some(at) = order.iter().position(|&i| i == d) else {
                return invalid_query(format!(
                    "driver {d} of an and with {} children",
                    children.len()
                ));
            };
            let d = order.remove(at);
            order.insert(0, d);
            true
        }
        QueryStrategy::Probe { driver: None } => true,
        QueryStrategy::Auto => match order.as_slice() {
            [first, next, ..] => {
                u128::from(estimates[*first]) * 8 <= u128::from(estimates[*next])
            }
            _ => false,
        },
        QueryStrategy::Scan => false,
    };
    let Some((&driver, rest)) = order.split_first().filter(|_| probe) else {
        debug!(?estimates, "query plan: scan every child of the and");
        let lists =
            try_join_all(order.iter().map(|&i| scan(reader, &children[i]))).await?;
        return Ok((intersect_all(lists), deferring));
    };
    debug!(?estimates, driver, ?order, "query plan: probe");
    let scanned: Vec<usize> = rest.iter().copied().filter(|&i| !probeable(i)).collect();
    let (mut candidates, lists) = futures::try_join!(
        scan(reader, &children[driver]),
        try_join_all(scanned.iter().map(|&i| scan(reader, &children[i]))),
    )?;
    for keys in &lists {
        candidates = intersect(candidates, keys);
    }
    if candidates.is_empty() {
        return Ok((candidates, false));
    }
    let probes = rest.iter().filter_map(|&i| match &children[i] {
        Pred::Leaf(l) => l.values.as_ref().map(|values| (l, values)),
        Pred::Intersects { .. } | Pred::And(_) | Pred::Or(_) => None,
    });
    let lists = try_join_all(probes.map(|(l, values)| {
        let candidates = &candidates;
        async move {
            if values.len().saturating_mul(candidates.len()) <= MAX_PROBE_KEYS {
                probe_leaf(reader, l, values, candidates.clone()).await
            } else {
                scan_leaf(reader, l).await
            }
        }
    }))
    .await?;
    for keys in &lists {
        candidates = intersect(candidates, keys);
    }
    Ok((candidates, deferring))
}

/// The candidates with a visible entry `p ‖ k` for some key prefix `p` of `values`
/// (a tagged value, or the missing prefix): the keys are looked
/// up in the index tree and its overlapping deltas together, one round per level,
/// and the newest delta holding a key decides.
async fn probe_leaf(
    reader: &TreeReader<'_>,
    l: &Leaf,
    values: &[Vec<u8>],
    candidates: Keys,
) -> SessionResult<Keys> {
    // values ascend and are prefix-free, candidates ascend: so do the keys
    let keys: Vec<Vec<u8>> = values
        .iter()
        .flat_map(|v| candidates.iter().map(move |c| [v.as_slice(), c].concat()))
        .collect();
    let in_delta = |sel: TreeSel| -> SessionResult<Range<usize>> {
        let d = delta_data(reader, sel)?;
        let first = keys.partition_point(|k| *k < d.min_key);
        let end = keys.partition_point(|k| *k <= d.max_key);
        Ok(first..end.max(first))
    };
    let overlapping = deltas(reader, l)?
        .into_iter()
        .map(|sel| Ok((sel, in_delta(sel)?)))
        .collect::<SessionResult<Vec<_>>>()?;
    let tree = async { reader.find_many(TreeSel::Index(l.pos), &keys).await.inject() };
    let deltas = try_join_all(overlapping.into_iter().map(|(sel, range)| {
        let keys = &keys[range.clone()];
        async move {
            let found = reader.find_many(sel, keys).await.inject()?;
            let mut puts = Vec::new();
            for (j, f) in range.zip(found) {
                if let Some((leaf, i)) = f {
                    puts.push((j, leaf.delta_put(i).inject()?));
                }
            }
            SessionResult::Ok(puts)
        }
    }));
    let (tree, deltas) = futures::try_join!(tree, deltas)?;
    let mut visible: Vec<bool> = tree.iter().map(Option::is_some).collect();
    // oldest first: newer deltas overwrite
    for (j, put) in deltas.into_iter().flatten() {
        visible[j] = put;
    }
    let mut keep = vec![false; candidates.len()];
    for (j, v) in visible.into_iter().enumerate() {
        if v {
            keep[j % candidates.len()] = true;
        }
    }
    Ok(candidates.into_iter().zip(keep).filter_map(|(c, k)| k.then_some(c)).collect())
}

/// A limited query answered by reading node records in node-key order from `after`
/// and testing each against `pred` (`record_matches`), when that is expected to read
/// far fewer records than the index keys a scan would: a query matching a large share
/// of the nodes, whose scan reads every match to return the first few. `None` when
/// not cheaper, or when the walk read its budget without reaching the limit (the
/// matches lie further along in node-key order than the estimate suggests).
async fn walk_if_cheaper(
    reader: &TreeReader<'_>,
    pred: &Pred,
    output: QueryOutput,
    limit: Option<u64>,
    after: Option<&Path>,
) -> SessionResult<Option<QueryResult>> {
    let Some(limit) = limit.filter(|&l| l > 0) else {
        return Ok(None);
    };
    // an `intersects`' matches spread over node-key order wherever the nodes are, and its
    // estimate counts whole cells: a walk would read its budget for nothing
    if pred.has_intersects() {
        return Ok(None);
    }
    let mut matches = estimate_pred(reader, pred)?;
    if let Pred::And(children) = pred
        && matches > REFINE_ABOVE
    {
        // as `evaluate_and`: the root's estimates are too coarse for the least child
        let refined = try_join_all(children.iter().map(|c| async move {
            refine_estimate(reader, c, estimate_pred(reader, c)?).await
        }))
        .await?;
        matches = refined.into_iter().min().unwrap_or(matches);
    }
    let matches = u128::from(matches);
    if matches == 0 {
        return Ok(None);
    }
    let nodes = u128::from(reader.root_estimate(TreeSel::Nodes, &[], None).inject()?);
    let expect = u128::from(limit).saturating_mul(nodes) / matches;
    if expect.saturating_mul(WALK_RATIO) > matches || expect * 8 > WALK_MAX_NODES {
        return Ok(None);
    }
    let budget = (expect * 8).clamp(WALK_MIN_NODES, WALK_MAX_NODES) as u64;
    let defs = definitions(reader, pred)?;
    let docs = output == QueryOutput::Records;
    let want = usize::try_from(limit).unwrap_or(usize::MAX);
    let lo = after.map(|a| [node_key(a).as_slice(), &[0]].concat()).unwrap_or_default();
    debug!(?expect, budget, "query plan: walk in node-key order");
    let mut leaves = pin!(reader.scan(TreeSel::Nodes, lo, None));
    let (mut out, mut read) = (Vec::new(), 0u64);
    while let Some((leaf, range)) = leaves.try_next().await.inject()? {
        for i in range {
            if read == budget {
                debug!(read, found = out.len(), "query plan: walk gave up");
                return Ok(None);
            }
            read += 1;
            let path = path_from_node_key(&leaf.key(i).inject()?).or_repo().inject()?;
            let rec = leaf.node_record(i).inject()?;
            if record_matches(pred, &rec, &path, &defs)? {
                out.push((path, docs.then(|| Bytes::from(reassemble(&rec.doc)))));
                if out.len() == want {
                    return Ok(Some(walked(output, out)));
                }
            }
        }
    }
    Ok(Some(walked(output, out)))
}

fn walked(output: QueryOutput, found: Vec<(Path, Option<Bytes>)>) -> QueryResult {
    match output {
        QueryOutput::Records => QueryResult::Records(
            found.into_iter().map(|(p, doc)| (p, doc.unwrap_or_default())).collect(),
        ),
        _ => QueryResult::Paths(found.into_iter().map(|(p, _)| p).collect()),
    }
}

/// The definitions of the indexes in `pred`, by position.
fn definitions(
    reader: &TreeReader<'_>,
    pred: &Pred,
) -> SessionResult<BTreeMap<usize, IndexDefinition>> {
    let mut positions = Vec::new();
    pred.positions(&mut positions);
    let mut defs = BTreeMap::new();
    for pos in positions {
        if let Some(entry) = reader.snap.data.indexes.get(pos) {
            defs.insert(pos, IndexDefinition::from_entry(entry)?);
        }
    }
    Ok(defs)
}

/// The candidates whose record matches `pred`, with their path and, with `docs`, their
/// `zarr.json`; records in one node leaf share one read.
async fn residual(
    reader: &TreeReader<'_>,
    pred: &Pred,
    keys: &[Vec<u8>],
    defs: &BTreeMap<usize, IndexDefinition>,
    docs: bool,
) -> SessionResult<Vec<(Path, Option<Bytes>)>> {
    let found = reader.find_many(TreeSel::Nodes, keys).await.inject()?;
    let mut out = Vec::new();
    for (key, f) in keys.iter().zip(found) {
        let path = path_from_node_key(key).or_repo().inject()?;
        let Some((leaf, i)) = f else {
            return Err(malformed(format!("index entry of a missing node {path}")))
                .inject();
        };
        let rec = leaf.node_record(i).inject()?;
        if record_matches(pred, &rec, &path, defs)? {
            let doc = docs.then(|| Bytes::from(reassemble(&rec.doc)));
            out.push((path, doc));
        }
    }
    Ok(out)
}

/// Whether a record matches `pred`: a leaf as its index holds it (the definition's
/// `where` and pipeline, keys in the leaf's range, the missing key included), an
/// `intersects` by the exact box test.
fn record_matches(
    pred: &Pred,
    rec: &NodeRecord,
    path: &Path,
    defs: &BTreeMap<usize, IndexDefinition>,
) -> SessionResult<bool> {
    let def = |pos: &usize| match defs.get(pos) {
        Some(d) => Ok(d),
        None => Err(invalid(format!("no index at position {pos}"))).inject(),
    };
    match pred {
        Pred::Leaf(l) => {
            let mut hit = false;
            def_entries(def(&l.pos)?, rec, path, false, |key| {
                hit |= key >= l.lo && l.hi.as_ref().is_none_or(|hi| key < *hi);
            })?;
            Ok(hit)
        }
        Pred::Intersects { pos, bbox, .. } => {
            let IndexKind::BTree(b) = &def(pos)?.kind;
            if let Some(w) = &b.r#where
                && !w.eval(rec, path)?
            {
                return Ok(false);
            }
            Ok(b.pipeline
                .select(rec)?
                .as_ref()
                .and_then(parse_box)
                .is_some_and(|x| intersects(&x, bbox)))
        }
        Pred::And(children) => {
            for c in children {
                if !record_matches(c, rec, path, defs)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Pred::Or(children) => {
            for c in children {
                if record_matches(c, rec, path, defs)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }
}

/// Path and `zarr.json` of each node key, from the node tree: records in one leaf
/// share one read.
async fn records(
    reader: &TreeReader<'_>,
    keys: &[Vec<u8>],
) -> SessionResult<Vec<(Path, Bytes)>> {
    let found = reader.find_many(TreeSel::Nodes, keys).await.inject()?;
    keys.iter()
        .zip(found)
        .map(|(key, f)| {
            let path = path_from_node_key(key).or_repo().inject()?;
            let Some((leaf, i)) = f else {
                return Err(malformed(format!("index entry of a missing node {path}")))
                    .inject();
            };
            let rec = leaf.node_record(i).inject()?;
            Ok((path, Bytes::from(reassemble(&rec.doc))))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(v: i64) -> Option<IndexValue> {
        Some(IndexValue::Int64(v))
    }

    fn float(v: f64) -> Option<IndexValue> {
        Some(IndexValue::Float64(v))
    }

    fn in_range(l: &Leaf, v: &IndexValue) -> bool {
        let k = value_prefix(v);
        k >= l.lo && l.hi.as_ref().is_none_or(|hi| k < *hi)
    }

    #[icechunk_macros::test]
    fn ranges_and_enumerable_values() {
        let leaf = |vt, lo: Option<IndexValue>, hi: Option<IndexValue>| {
            range_leaf(0, vt, lo.as_ref(), hi.as_ref())
        };

        let l = leaf(ValueType::Int64, int(-2), int(3));
        let values: Vec<Vec<u8>> =
            (-2..3).map(|v| value_prefix(&IndexValue::Int64(v))).collect();
        assert_eq!(l.values, Some(values));
        assert!(
            in_range(&l, &IndexValue::Int64(-2)) && !in_range(&l, &IndexValue::Int64(3))
        );
        assert_eq!(
            leaf(ValueType::Int64, int(0), int(1024)).values.map(|v| v.len()),
            Some(1024)
        );
        assert_eq!(leaf(ValueType::Int64, int(0), int(1025)).values, None);
        assert_eq!(leaf(ValueType::Int64, None, int(5)).values, None);
        assert_eq!(leaf(ValueType::Int64, int(i64::MIN), int(i64::MAX)).values, None);
        // empty
        assert_eq!(leaf(ValueType::Int64, int(5), int(5)).values, Some(vec![]));
        assert_eq!(leaf(ValueType::Int64, int(6), int(5)).hi, Some(vec![]));

        let bools = |lo, hi| leaf(ValueType::Bool, lo, hi).values.map(|v| v.len());
        assert_eq!(bools(None, None), Some(2));
        assert_eq!(bools(Some(IndexValue::Bool(true)), None), Some(1));
        assert_eq!(bools(None, Some(IndexValue::Bool(true))), Some(1));

        // NaN: an open upper bound stops below it, a NaN bound matches nothing
        let nan = IndexValue::Float64(f64::NAN);
        let open = leaf(ValueType::Float64, None, None);
        assert!(!in_range(&open, &nan));
        assert!(in_range(&open, &IndexValue::Float64(f64::INFINITY)));
        assert!(in_range(&open, &IndexValue::Float64(f64::NEG_INFINITY)));
        assert!(!in_range(&leaf(ValueType::Float64, float(0.0), None), &nan));
        for (lo, hi) in [(float(f64::NAN), None), (None, float(f64::NAN))] {
            let l = leaf(ValueType::Float64, lo, hi);
            assert!(!in_range(&l, &nan) && !in_range(&l, &IndexValue::Float64(1.0)));
        }
        assert_eq!(open.values, None);

        // an open lower bound starts after the missing entries
        let open_lo = leaf(ValueType::Int64, None, int(5));
        assert_eq!(open_lo.lo, PRESENT_PREFIX.to_vec());
        assert!(MISSING_PREFIX.to_vec() < open_lo.lo);
        assert!(value_prefix(&IndexValue::Int64(i64::MIN)) >= open_lo.lo);
    }

    #[icechunk_macros::test]
    fn intersections() {
        let keys = |v: &[u8]| -> Keys { v.iter().map(|b| vec![*b]).collect() };
        assert_eq!(
            intersect(keys(&[1, 3, 5, 7]), &keys(&[0, 3, 4, 7, 9])),
            keys(&[3, 7])
        );
        assert_eq!(
            intersect_all(vec![keys(&[1, 2, 3, 4]), keys(&[2, 4]), keys(&[0, 2, 3, 4])]),
            keys(&[2, 4])
        );
        assert!(intersect(keys(&[1]), &[]).is_empty());
    }

    #[icechunk_macros::test]
    fn json_form() {
        let e: QueryExpr = serde_json::from_value(serde_json::json!({"and": [
            {"eq": {"index": "tile", "value": "T01"}},
            {"range": {"index": "cloud", "hi": 10}},
        ]}))
        .unwrap();
        assert_eq!(
            e,
            QueryExpr::And(vec![
                QueryExpr::Eq { index: "tile".into(), value: "T01".into() },
                QueryExpr::Range { index: "cloud".into(), lo: None, hi: Some(10.into()) },
            ])
        );
        let m: QueryExpr =
            serde_json::from_value(serde_json::json!({"missing": {"index": "version"}}))
                .unwrap();
        assert_eq!(m, QueryExpr::Missing { index: "version".into() });
    }
}
