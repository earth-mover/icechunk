//! Index queries (N§9.4): predicates over named indexes become key ranges of the
//! index trees, evaluated by scan or probe into sorted, distinct node keys, then
//! counted, turned into paths, or into records read from the node tree.

use std::{
    ops::{Bound, Range},
    pin::pin,
};

use bytes::Bytes;
use futures::{TryStreamExt as _, future::BoxFuture, future::try_join_all};
use icechunk_types::error::ICResultCtxExt as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::debug;

use super::{
    V3ResultExt as _,
    index::{
        IndexDefinition,
        delta::{overlapping_parts, visible_entries},
    },
    invalid, malformed,
    snapshot::{SnapshotV3, TreeSel},
    tree::TreeReader,
};
use crate::{
    format::{
        Path,
        v3::{
            fields::reassemble,
            ids::IndexId,
            keys::{path_from_node_key, prefix_successor},
            values::{IndexValue, ValueType, split_index_key},
        },
    },
    session::SessionResult,
};

/// A query over named indexes. JSON form: `{"eq": {"index": "tile", "value": "T01"}}`,
/// `{"range": {"index": "cloud", "lo": 0, "hi": 10}}` (`lo ≤ v < hi`, an absent
/// bound is open), `{"and": [..]}`, `{"or": [..]}`.
///
/// Query values go through the index's value pipeline, lossy transforms included, so
/// they compare in the index's value space: on an index with `round(floor)`,
/// `Range { hi: 10.5 }` becomes `hi = 10` and excludes 10. A value the pipeline can't
/// convert is an error. `Eq(NaN)` matches NaN entries; `Range` never matches NaN, even
/// with an open upper bound.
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

/// Results in node-key order. `limit` applies to paths and records, never to `Count`.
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

/// A leaf predicate: the index keys in `[lo, hi)` (`hi` `None`: unbounded).
#[derive(Debug)]
struct Leaf {
    /// Position in the snapshot's index list.
    pos: usize,
    id: IndexId,
    vt: ValueType,
    lo: Vec<u8>,
    hi: Option<Vec<u8>>,
    /// The encoded values a probe looks up, ascending; `None`: not enumerable.
    values: Option<Vec<Vec<u8>>>,
    /// An `Eq`: each node has at most one entry in the range.
    eq: bool,
}

#[derive(Debug)]
enum Pred {
    Leaf(Leaf),
    And(Vec<Pred>),
    Or(Vec<Pred>),
}

fn invalid_query<T>(m: impl std::fmt::Display) -> SessionResult<T> {
    Err(invalid(format!("query: {m}"))).inject()
}

fn encode(v: &IndexValue) -> Vec<u8> {
    let mut out = Vec::new();
    v.encode(&mut out);
    out
}

pub async fn run_query(
    reader: &TreeReader<'_>,
    expr: &QueryExpr,
    output: QueryOutput,
    limit: Option<u64>,
) -> SessionResult<QueryResult> {
    run_query_with(reader, expr, output, limit, QueryStrategy::Auto).await
}

/// [`run_query`] with a strategy for a top-level `And`.
#[doc(hidden)]
pub async fn run_query_with(
    reader: &TreeReader<'_>,
    expr: &QueryExpr,
    output: QueryOutput,
    limit: Option<u64>,
    strategy: QueryStrategy,
) -> SessionResult<QueryResult> {
    let pred = compile(reader.snap, expr)?;
    // Entry counts are node counts only where a node has at most one entry in range:
    // an `Eq`, since a record's values are distinct. FIXME(ic3): a per-index
    // single-valued flag would allow `Range` too.
    if let (QueryOutput::Count, Pred::Leaf(l)) = (output, &pred)
        && l.eq
        && parts(reader, l).is_empty()
    {
        debug!(index = l.pos, "query plan: count from entry counts");
        let n =
            reader.count(TreeSel::Index(l.pos), &l.lo, l.hi.as_deref()).await.inject()?;
        return Ok(QueryResult::Count(n));
    }
    let keys = match (&pred, strategy) {
        (Pred::And(children), QueryStrategy::Auto | QueryStrategy::Probe { .. }) => {
            evaluate_and(reader, children, strategy).await?
        }
        _ => {
            debug!("query plan: scan");
            scan(reader, &pred).await?
        }
    };
    let first = limit
        .map_or(keys.len(), |l| keys.len().min(usize::try_from(l).unwrap_or(usize::MAX)));
    let first = &keys[..first];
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

fn resolve_index(
    snap: &SnapshotV3,
    name: &str,
) -> SessionResult<(usize, IndexId, IndexDefinition)> {
    match snap.index_by_name(name) {
        Some((pos, d)) => Ok((pos, d.id, IndexDefinition::from_data(d)?)),
        None => invalid_query(format!("unknown index {name:?}")),
    }
}

fn convert_value(def: &IndexDefinition, v: &Value) -> SessionResult<IndexValue> {
    match def.pipeline.convert(def.value_type, v)? {
        Some(converted) => Ok(converted),
        None => invalid_query(format!(
            "value {v} doesn't convert to {:?} for index {:?}",
            def.value_type, def.name
        )),
    }
}

/// A named index with the key bounds of a half-open value range.
#[derive(Clone, Debug)]
pub struct IndexRange {
    pub name: String,
    pub pos: usize,
    pub vt: ValueType,
    pub lo: Vec<u8>,
    /// `None`: unbounded. `Some(empty)`: an empty range.
    pub hi: Option<Vec<u8>>,
}

/// Resolves `name` in `snap` and compiles the bounds `[lo, hi)` to index keys.
pub fn index_range(
    snap: &SnapshotV3,
    name: &str,
    lo: Option<&Value>,
    hi: Option<&Value>,
) -> SessionResult<IndexRange> {
    let (pos, _, def) = resolve_index(snap, name)?;
    let lo = lo.map(|v| convert_value(&def, v)).transpose()?;
    let hi = hi.map(|v| convert_value(&def, v)).transpose()?;
    let (lo, hi) = table_bounds(def.value_type, lo.as_ref(), hi.as_ref());
    Ok(IndexRange { name: def.name, pos, vt: def.value_type, lo, hi })
}

/// Resolves `name` in `snap` and compiles the bounds to index keys; the values are
/// the stored ones, with no index pipeline. An open upper bound includes NaN rows:
/// no `Range` NaN rule applies.
pub fn index_range_raw(
    snap: &SnapshotV3,
    name: &str,
    lo: Bound<&Value>,
    hi: Bound<&Value>,
) -> SessionResult<IndexRange> {
    let (pos, _, def) = resolve_index(snap, name)?;
    let vt = def.value_type;
    let raw = |b: Bound<&Value>| match b {
        Bound::Included(v) => raw_value(vt, v).map(Bound::Included),
        Bound::Excluded(v) => raw_value(vt, v).map(Bound::Excluded),
        Bound::Unbounded => Ok(Bound::Unbounded),
    };
    let (lo, hi) = (raw(lo)?, raw(hi)?);
    let (lo, hi) = key_bounds(lo.as_ref(), hi.as_ref())
        .unwrap_or_else(|| (Vec::new(), Some(Vec::new())));
    Ok(IndexRange { name: def.name, pos, vt, lo, hi })
}

/// The stored value of type `vt` for a JSON value: timestamps are integer
/// nanoseconds since the epoch.
pub fn raw_value(vt: ValueType, v: &Value) -> SessionResult<IndexValue> {
    let value = match (vt, v) {
        (ValueType::Int64, Value::Number(n)) => n.as_i64().map(IndexValue::Int64),
        (ValueType::Float64, Value::Number(n)) => n.as_f64().map(IndexValue::Float64),
        (ValueType::Timestamp, Value::Number(n)) => {
            n.as_i64().map(|ns| IndexValue::Timestamp {
                secs: ns.div_euclid(1_000_000_000),
                nanos: ns.rem_euclid(1_000_000_000) as u32,
            })
        }
        (ValueType::Bool, Value::Bool(b)) => Some(IndexValue::Bool(*b)),
        (ValueType::String, Value::String(s)) => Some(IndexValue::String(s.clone())),
        _ => None,
    };
    match value {
        Some(value) => Ok(value),
        None => invalid_query(format!("value {v} is not a stored {vt:?} value")),
    }
}

/// Key bounds for a full table scan: unbounded when both bounds are absent.
fn table_bounds(
    vt: ValueType,
    lo: Option<&IndexValue>,
    hi: Option<&IndexValue>,
) -> (Vec<u8>, Option<Vec<u8>>) {
    if lo.is_none() && hi.is_none() {
        return (Vec::new(), None);
    }
    range_keys(vt, lo, hi).unwrap_or_else(|| (Vec::new(), Some(Vec::new())))
}

fn compile(snap: &SnapshotV3, e: &QueryExpr) -> SessionResult<Pred> {
    match e {
        QueryExpr::Eq { index: name, value } => {
            let (pos, id, def) = resolve_index(snap, name)?;
            let enc = encode(&convert_value(&def, value)?);
            Ok(Pred::Leaf(Leaf {
                pos,
                id,
                vt: def.value_type,
                hi: prefix_successor(&enc),
                lo: enc.clone(),
                values: Some(vec![enc]),
                eq: true,
            }))
        }
        QueryExpr::Range { index: name, lo, hi } => {
            let (pos, id, def) = resolve_index(snap, name)?;
            let lo = lo.as_ref().map(|v| convert_value(&def, v)).transpose()?;
            let hi = hi.as_ref().map(|v| convert_value(&def, v)).transpose()?;
            Ok(Pred::Leaf(range_leaf(pos, id, def.value_type, lo.as_ref(), hi.as_ref())))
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

/// Encoded `[lo, hi)` key bounds of a value range. `None`: the range is empty.
fn range_keys(
    vt: ValueType,
    lo: Option<&IndexValue>,
    hi: Option<&IndexValue>,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let is_nan =
        |v: Option<&IndexValue>| matches!(v, Some(IndexValue::Float64(f)) if f.is_nan());
    // no value compares with NaN
    if is_nan(lo) || is_nan(hi) {
        return None;
    }
    // canonical NaN sorts after every other float64
    let nan = IndexValue::Float64(f64::NAN);
    let hi = match (hi, vt) {
        (Some(v), _) => Bound::Excluded(v),
        (None, ValueType::Float64) => Bound::Excluded(&nan),
        (None, _) => Bound::Unbounded,
    };
    key_bounds(lo.map_or(Bound::Unbounded, Bound::Included), hi)
}

/// Encoded key bounds; `None`: the range is empty.
pub(crate) fn key_bounds(
    lo: Bound<&IndexValue>,
    hi: Bound<&IndexValue>,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let lo_enc = match lo {
        Bound::Included(v) => encode(v),
        Bound::Excluded(v) => prefix_successor(&encode(v))?,
        Bound::Unbounded => Vec::new(),
    };
    let hi_enc = match hi {
        Bound::Excluded(v) => Some(encode(v)),
        Bound::Included(v) => prefix_successor(&encode(v)),
        Bound::Unbounded => None,
    };
    if hi_enc.as_ref().is_some_and(|hi| *hi <= lo_enc) {
        return None;
    }
    Some((lo_enc, hi_enc))
}

fn range_leaf(
    pos: usize,
    id: IndexId,
    vt: ValueType,
    lo: Option<&IndexValue>,
    hi: Option<&IndexValue>,
) -> Leaf {
    let Some((lo_enc, hi_enc)) = range_keys(vt, lo, hi) else {
        return Leaf {
            pos,
            id,
            vt,
            lo: Vec::new(),
            hi: Some(Vec::new()),
            values: Some(Vec::new()),
            eq: false,
        };
    };
    let values = match (lo, hi) {
        (Some(IndexValue::Int64(a)), Some(IndexValue::Int64(b)))
            if i128::from(*b) - i128::from(*a) <= MAX_PROBE_VALUES =>
        {
            Some((*a..*b).map(|v| encode(&IndexValue::Int64(v))).collect())
        }
        _ if vt == ValueType::Bool => Some(
            [false, true]
                .map(|b| encode(&IndexValue::Bool(b)))
                .into_iter()
                .filter(|v| *v >= lo_enc && hi_enc.as_ref().is_none_or(|hi| v < hi))
                .collect(),
        ),
        _ => None,
    };
    Leaf { pos, id, vt, lo: lo_enc, hi: hi_enc, values, eq: false }
}

/// The delta parts overlapping the predicate's range, oldest first.
fn parts(reader: &TreeReader<'_>, l: &Leaf) -> Vec<TreeSel> {
    overlapping_parts(&reader.snap.data.deltas, &l.id, &l.lo, l.hi.as_deref())
}

/// Without reads: a leaf's from its embedded root and its overlapping parts' put
/// counts, an `Or`'s the sum of its children's, an `And`'s their least.
fn estimate_pred(reader: &TreeReader<'_>, p: &Pred) -> SessionResult<u64> {
    match p {
        Pred::Leaf(l) => estimate(reader, l),
        Pred::Or(children) => children
            .iter()
            .try_fold(0u64, |acc, c| Ok(acc.saturating_add(estimate_pred(reader, c)?))),
        Pred::And(children) => children
            .iter()
            .try_fold(u64::MAX, |acc, c| Ok(acc.min(estimate_pred(reader, c)?))),
    }
}

fn estimate(reader: &TreeReader<'_>, l: &Leaf) -> SessionResult<u64> {
    let base =
        reader.root_estimate(TreeSel::Index(l.pos), &l.lo, l.hi.as_deref()).inject()?;
    parts(reader, l).into_iter().try_fold(base, |acc, sel| {
        let puts = part_data(reader, sel)?.puts;
        match acc.checked_add(puts) {
            Some(n) => Ok(n),
            None => Err(malformed("delta part puts overflow")).inject(),
        }
    })
}

fn part_data<'a>(
    reader: &TreeReader<'a>,
    sel: TreeSel,
) -> SessionResult<&'a crate::format::v3::page::DeltaPartData> {
    let deltas = &reader.snap.data.deltas;
    let found = match sel {
        TreeSel::DeltaPart { delta, part } => {
            deltas.get(delta).and_then(|d| d.parts.get(part))
        }
        _ => None,
    };
    match found {
        Some(p) => Ok(p),
        None => Err(invalid(format!("{sel:?} is not a delta part"))).inject(),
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
            Pred::And(children) => {
                let lists =
                    try_join_all(children.iter().map(|c| scan(reader, c))).await?;
                Ok(intersect_all(lists))
            }
            Pred::Or(children) => {
                let lists =
                    try_join_all(children.iter().map(|c| scan(reader, c))).await?;
                let mut keys: Keys = lists.into_iter().flatten().collect();
                keys.sort_unstable();
                keys.dedup();
                Ok(keys)
            }
        }
    })
}

/// The node keys of the visible index entries in the predicate's range.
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
async fn evaluate_and(
    reader: &TreeReader<'_>,
    children: &[Pred],
    strategy: QueryStrategy,
) -> SessionResult<Keys> {
    let estimates = children
        .iter()
        .map(|c| estimate_pred(reader, c))
        .collect::<SessionResult<Vec<_>>>()?;
    let mut order: Vec<usize> = (0..children.len()).collect();
    order.sort_by_key(|&i| (estimates[i], i));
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
        let lists = try_join_all(children.iter().map(|c| scan(reader, c))).await?;
        return Ok(intersect_all(lists));
    };
    debug!(?estimates, driver, ?order, "query plan: probe");
    let probed = |i: usize| matches!(&children[i], Pred::Leaf(l) if l.values.is_some());
    let scanned: Vec<usize> = rest.iter().copied().filter(|&i| !probed(i)).collect();
    let (mut candidates, lists) = futures::try_join!(
        scan(reader, &children[driver]),
        try_join_all(scanned.iter().map(|&i| scan(reader, &children[i]))),
    )?;
    for keys in &lists {
        candidates = intersect(candidates, keys);
    }
    if candidates.is_empty() {
        return Ok(candidates);
    }
    let probes = rest.iter().filter_map(|&i| match &children[i] {
        Pred::Leaf(l) => l.values.as_ref().map(|values| (l, values)),
        Pred::And(_) | Pred::Or(_) => None,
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
    Ok(candidates)
}

/// The candidates with a visible entry `v ‖ k` for some value `v`: the keys are looked
/// up in the index tree and the overlapping delta parts together, one round per
/// level, and the newest part holding a key decides.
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
    let in_part = |sel: TreeSel| -> SessionResult<Range<usize>> {
        let p = part_data(reader, sel)?;
        let first = keys.partition_point(|k| *k < p.min_key);
        let end = keys.partition_point(|k| *k <= p.max_key);
        Ok(first..end.max(first))
    };
    let parts = parts(reader, l)
        .into_iter()
        .map(|sel| Ok((sel, in_part(sel)?)))
        .collect::<SessionResult<Vec<_>>>()?;
    let tree = async { reader.find_many(TreeSel::Index(l.pos), &keys).await.inject() };
    let deltas = try_join_all(parts.into_iter().map(|(sel, range)| {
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
    // oldest first: newer parts overwrite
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
        let k = encode(v);
        k >= l.lo && l.hi.as_ref().is_none_or(|hi| k < *hi)
    }

    #[icechunk_macros::test]
    fn table_bounds_cover_the_range() {
        let e = |v: IndexValue| encode(&v);
        assert_eq!(table_bounds(ValueType::Int64, None, None), (vec![], None));
        assert_eq!(table_bounds(ValueType::Float64, None, None), (vec![], None));
        assert_eq!(
            table_bounds(ValueType::Float64, float(1.0).as_ref(), None),
            (e(IndexValue::Float64(1.0)), Some(e(IndexValue::Float64(f64::NAN))))
        );
        assert_eq!(
            table_bounds(ValueType::Int64, int(1).as_ref(), int(9).as_ref()),
            (e(IndexValue::Int64(1)), Some(e(IndexValue::Int64(9))))
        );
        assert_eq!(
            table_bounds(ValueType::Int64, int(5).as_ref(), int(5).as_ref()),
            (vec![], Some(vec![]))
        );
    }

    #[icechunk_macros::test]
    fn key_bounds_matches_range_keys() {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let nan = IndexValue::Float64(f64::NAN);
        let cases = [
            (ValueType::Int64, None, None),
            (ValueType::Int64, int(1), int(9)),
            (ValueType::Int64, int(5), int(5)),
            (ValueType::Int64, int(9), int(1)),
            (ValueType::Int64, int(1), None),
            (ValueType::Int64, None, int(9)),
            (ValueType::Float64, float(1.0), None),
        ];
        for (vt, lo, hi) in cases {
            let lo_bound = lo.as_ref().map_or(Unbounded, Included);
            // an open float64 upper bound is capped at the canonical NaN
            let hi_bound = match (&hi, vt) {
                (Some(v), _) => Excluded(v),
                (None, ValueType::Float64) => Excluded(&nan),
                (None, _) => Unbounded,
            };
            assert_eq!(
                key_bounds(lo_bound, hi_bound),
                range_keys(vt, lo.as_ref(), hi.as_ref()),
                "{lo:?} {hi:?}"
            );
        }
    }

    #[icechunk_macros::test]
    fn raw_value_types() {
        use serde_json::json;
        let raw = |vt, v: Value| raw_value(vt, &v).ok();
        assert_eq!(raw(ValueType::Int64, json!(3)), int(3));
        assert_eq!(raw(ValueType::Float64, json!(2)), float(2.0));
        assert_eq!(
            raw(ValueType::Timestamp, json!(1751414400000000001_i64)),
            Some(IndexValue::Timestamp { secs: 1751414400, nanos: 1 })
        );
        assert_eq!(
            raw(ValueType::Timestamp, json!(-1)),
            Some(IndexValue::Timestamp { secs: -1, nanos: 999_999_999 })
        );
        assert_eq!(raw(ValueType::Bool, json!(true)), Some(IndexValue::Bool(true)));
        assert_eq!(
            raw(ValueType::String, json!("x")),
            Some(IndexValue::String("x".into()))
        );
        assert!(raw_value(ValueType::Int64, &json!("x")).is_err());
    }

    #[icechunk_macros::test]
    fn ranges_and_enumerable_values() {
        let id = IndexId([1; 16]);
        let leaf = |vt, lo: Option<IndexValue>, hi: Option<IndexValue>| {
            range_leaf(0, id, vt, lo.as_ref(), hi.as_ref())
        };

        let l = leaf(ValueType::Int64, int(-2), int(3));
        let values: Vec<Vec<u8>> =
            (-2..3).map(|v| encode(&IndexValue::Int64(v))).collect();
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
    }
}
