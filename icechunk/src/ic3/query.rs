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
        IndexDefinition, IndexKind, btree_data,
        delta::{overlapping_deltas, visible_entries},
    },
    invalid, malformed,
    snapshot::{SnapshotV3, TreeSel},
    tree::{TreeReader, one_range},
};
use crate::ic3::{InvalidInput, invalid_input};
use crate::{
    format::{
        Path,
        v3::{
            fields::reassemble,
            keys::{path_from_node_key, prefix_successor},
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
/// bound is open; `lo_inclusive` and `hi_inclusive` change `≤` and `<`),
/// `{"missing": {"index": "version"}}`, `{"and": [..]}`, `{"or": [..]}`.
///
/// JSON query values go through the index's value pipeline, lossy transforms included,
/// so they compare in the index's value space: on an index with `round(floor)`,
/// `Range { hi: 10.5 }` becomes `hi = 10` and excludes 10. A value the pipeline can't
/// convert is an error. `Eq(NaN)` matches NaN entries; `Range` never matches NaN, even
/// with an open upper bound.
///
/// `Missing` is the nodes the index's `where` accepts that have no value in it; the
/// index needs `index_missing`. `Eq` and `Range` never match those nodes.
///
/// In a table filter, `{"arrow": i}` is entry `i` of a separate list of Arrow literals.
/// It is a table value with no pipeline and no NaN rule. A leaf can't mix JSON and
/// Arrow values. A query has no Arrow literals.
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
        #[serde(default = "yes")]
        lo_inclusive: bool,
        #[serde(default)]
        hi_inclusive: bool,
    },
    Missing {
        index: String,
    },
    And(Vec<QueryExpr>),
    Or(Vec<QueryExpr>),
}

fn yes() -> bool {
    true
}

/// An Arrow literal of a query: one non-null value.
#[cfg(feature = "arrow")]
pub type ArrowLiteral = arrow_array::ArrayRef;
/// Without feature `arrow` no Arrow literal exists.
#[cfg(not(feature = "arrow"))]
pub type ArrowLiteral = std::convert::Infallible;

/// What a leaf that doesn't apply to its index gives: an Arrow literal of another type,
/// an Arrow NaN, or a JSON value the pipeline can't convert.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterMode {
    /// An error that names the leaf.
    Exact,
    /// All rows, or no row for a null Arrow literal. With no negation in `QueryExpr`,
    /// the result is a superset.
    Superset,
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
    And(Vec<Pred>),
    Or(Vec<Pred>),
}

fn invalid_query<T>(m: impl std::fmt::Display) -> SessionResult<T> {
    invalid_input(InvalidInput::Query(m.to_string()))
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
    let pred = compile(reader.snapshot().inject()?, expr)?;
    // Entry counts are node counts only where a node has at most one entry in range:
    // an `Eq`, since a record's values are distinct. FIXME(ic3): a per-index
    // single-valued flag would allow `Range` too.
    if let (QueryOutput::Count, Pred::Leaf(l)) = (output, &pred)
        && l.eq
        && deltas(reader, l)?.is_empty()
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
) -> SessionResult<(usize, IndexDefinition)> {
    match snap.index_by_name(name) {
        Some((pos, _)) => {
            Ok((pos, IndexDefinition::from_entry(&snap.data.indexes[pos])?))
        }
        None => invalid_query(format!("unknown index {name:?}")),
    }
}

#[cfg(feature = "arrow")]
/// A named index with the key ranges of a scan.
#[derive(Clone, Debug)]
pub(crate) struct IndexRange {
    pub(crate) name: String,
    pub(crate) pos: usize,
    pub(crate) vt: ValueType,
    /// The index can hold missing entries: rows with a null value.
    pub(crate) index_missing: bool,
    pub(crate) ranges: std::sync::Arc<[super::tree::KeyRange]>,
}

#[cfg(feature = "arrow")]
/// Sorted, disjoint key ranges of one index; `hi` `None`: unbounded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyRanges(Vec<(Vec<u8>, Option<Vec<u8>>)>);

#[cfg(feature = "arrow")]
/// The upper end of a range as a sortable key: `None` is above every key.
fn upper(hi: &Option<Vec<u8>>) -> (bool, &[u8]) {
    (hi.is_none(), hi.as_deref().unwrap_or_default())
}

#[cfg(feature = "arrow")]
impl KeyRanges {
    /// No keys.
    pub(crate) fn empty() -> Self {
        Self(Vec::new())
    }

    /// Every key.
    pub(crate) fn all() -> Self {
        Self(vec![(Vec::new(), None)])
    }

    /// The keys in `[lo, hi)`; empty when `hi <= lo`.
    pub(crate) fn range(lo: Vec<u8>, hi: Option<Vec<u8>>) -> Self {
        if hi.as_ref().is_some_and(|hi| *hi <= lo) {
            return Self::empty();
        }
        Self(vec![(lo, hi)])
    }

    /// The keys in both.
    pub(crate) fn intersect(&self, other: &Self) -> Self {
        let (a, b) = (&self.0, &other.0);
        let (mut i, mut j, mut out) = (0, 0, Vec::new());
        while i < a.len() && j < b.len() {
            let lo = a[i].0.as_slice().max(b[j].0.as_slice()).to_vec();
            let a_first = upper(&a[i].1) <= upper(&b[j].1);
            let hi = if a_first { a[i].1.clone() } else { b[j].1.clone() };
            if hi.as_ref().is_none_or(|hi| lo < *hi) {
                out.push((lo, hi));
            }
            if a_first {
                i += 1;
            } else {
                j += 1;
            }
        }
        Self(out)
    }

    /// The keys in any of `parts`; touching ranges merge.
    pub(crate) fn union(parts: impl IntoIterator<Item = Self>) -> Self {
        let mut all: Vec<_> = parts.into_iter().flat_map(|p| p.0).collect();
        all.sort_by(|x, y| x.0.cmp(&y.0));
        let mut out: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::with_capacity(all.len());
        for (lo, hi) in all {
            match out.last_mut() {
                Some(last) if last.1.as_ref().is_none_or(|end| lo <= *end) => {
                    if upper(&hi) > upper(&last.1) {
                        last.1 = hi;
                    }
                }
                _ => out.push((lo, hi)),
            }
        }
        Self(out)
    }
}

fn compile(snap: &SnapshotV3, e: &QueryExpr) -> SessionResult<Pred> {
    match e {
        QueryExpr::Eq { index: name, .. }
        | QueryExpr::Range { index: name, .. }
        | QueryExpr::Missing { index: name } => {
            let (pos, def) = resolve_index(snap, name)?;
            compile_leaf(pos, &def, e, &[], FilterMode::Exact).map(Pred::Leaf)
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

#[cfg(feature = "arrow")]
/// The table scan of index `index`. It has the key ranges of the rows that `filter`
/// matches, or every key when `filter` is `None`. Each leaf must be on `index`.
pub(crate) fn index_ranges(
    snap: &SnapshotV3,
    index: &str,
    filter: Option<&QueryExpr>,
    literals: &[ArrowLiteral],
    mode: FilterMode,
) -> SessionResult<IndexRange> {
    let (pos, def) = resolve_index(snap, index)?;
    let ranges = match filter {
        None => KeyRanges::all(),
        Some(e) => expr_ranges(pos, &def, e, literals, mode)?,
    };
    let IndexKind::BTree(b) = &def.kind;
    Ok(IndexRange {
        vt: b.value_type,
        index_missing: b.index_missing,
        name: def.name,
        pos,
        ranges: ranges.0.into(),
    })
}

#[cfg(feature = "arrow")]
/// A leaf is one range, `And` intersects, `Or` unites.
fn expr_ranges(
    pos: usize,
    def: &IndexDefinition,
    e: &QueryExpr,
    literals: &[ArrowLiteral],
    mode: FilterMode,
) -> SessionResult<KeyRanges> {
    match e {
        QueryExpr::Eq { index, .. }
        | QueryExpr::Range { index, .. }
        | QueryExpr::Missing { index } => {
            if *index != def.name {
                return invalid_query(format!(
                    "{}: a leaf on index {index:?} in a filter of index {:?}",
                    leaf_json(e),
                    def.name
                ));
            }
            let l = compile_leaf(pos, def, e, literals, mode)?;
            Ok(KeyRanges::range(l.lo, l.hi))
        }
        QueryExpr::And(children) | QueryExpr::Or(children) => {
            if children.is_empty() {
                return invalid_query("an empty and/or");
            }
            let ranges = children
                .iter()
                .map(|c| expr_ranges(pos, def, c, literals, mode))
                .collect::<SessionResult<Vec<_>>>()?;
            Ok(match e {
                QueryExpr::And(_) => {
                    ranges.iter().fold(KeyRanges::all(), |acc, r| acc.intersect(r))
                }
                _ => KeyRanges::union(ranges),
            })
        }
    }
}

/// A leaf `Eq`, `Range` or `Missing` on index `def`.
fn compile_leaf(
    pos: usize,
    def: &IndexDefinition,
    e: &QueryExpr,
    literals: &[ArrowLiteral],
    mode: FilterMode,
) -> SessionResult<Leaf> {
    let IndexKind::BTree(b) = &def.kind;
    let vt = b.value_type;
    let (raw, flags) = match e {
        QueryExpr::Missing { index } => {
            if !b.index_missing {
                return invalid_query(format!(
                    "index {index:?} doesn't index missing values"
                ));
            }
            return Ok(Leaf {
                pos,
                vt,
                lo: MISSING_PREFIX.to_vec(),
                hi: Some(PRESENT_PREFIX.to_vec()),
                values: Some(vec![MISSING_PREFIX.to_vec()]),
                eq: true,
            });
        }
        QueryExpr::Eq { value, .. } => (vec![Some(value)], None),
        QueryExpr::Range { lo, hi, lo_inclusive, hi_inclusive, .. } => {
            (vec![lo.as_ref(), hi.as_ref()], Some((*lo_inclusive, *hi_inclusive)))
        }
        QueryExpr::And(_) | QueryExpr::Or(_) => return invalid_query("not a leaf"),
    };
    let (values, arrow) = match stored_values(def, e, &raw, literals, mode)? {
        LeafValues::Stored { values, arrow } => (values, arrow),
        LeafValues::All => {
            return Ok(Leaf {
                pos,
                vt,
                lo: Vec::new(),
                hi: None,
                values: None,
                eq: false,
            });
        }
        LeafValues::Empty => return Ok(empty_leaf(pos, vt)),
    };
    let (values, flags) = if arrow && vt == ValueType::Timestamp {
        shown_as_micros(values, flags)
    } else {
        (values, flags)
    };
    match (values.as_slice(), flags) {
        ([Some(v)], None) => {
            let enc = value_prefix(v);
            Ok(Leaf {
                pos,
                vt,
                hi: prefix_successor(&enc),
                lo: enc.clone(),
                values: Some(vec![enc]),
                eq: true,
            })
        }
        ([lo, hi], Some((lo_inclusive, hi_inclusive))) => {
            fn bound(v: Option<&IndexValue>, inclusive: bool) -> Bound<&IndexValue> {
                match v {
                    None => Bound::Unbounded,
                    Some(v) if inclusive => Bound::Included(v),
                    Some(v) => Bound::Excluded(v),
                }
            }
            let (lo, hi) =
                (bound(lo.as_ref(), lo_inclusive), bound(hi.as_ref(), hi_inclusive));
            Ok(range_leaf(pos, vt, lo, hi, !arrow))
        }
        _ => invalid_query(format!("{}: malformed leaf", leaf_json(e))),
    }
}

/// The `Range` over the stored timestamps that a table shows in the range of a leaf's
/// microsecond literals: a table rounds down, so `L` stands for `[L, L + 1 µs)`.
fn shown_as_micros(
    mut values: Vec<Option<IndexValue>>,
    flags: Option<(bool, bool)>,
) -> (Vec<Option<IndexValue>>, Option<(bool, bool)>) {
    let next = |v| match v {
        IndexValue::Timestamp { secs, nanos: 999_999_000.. } => {
            IndexValue::Timestamp { secs: secs + 1, nanos: 0 }
        }
        IndexValue::Timestamp { secs, nanos } => {
            IndexValue::Timestamp { secs, nanos: nanos + 1000 }
        }
        v => v,
    };
    let hi = values.pop().flatten();
    // an `Eq` has one literal
    let lo = if flags.is_none() { hi.clone() } else { values.pop().flatten() };
    let (lo_inclusive, hi_inclusive) = flags.unwrap_or((true, true));
    let lo = if lo_inclusive { lo } else { lo.map(next) };
    let hi = if hi_inclusive { hi.map(next) } else { hi };
    (vec![lo, hi], Some((true, false)))
}

fn leaf_json(e: &QueryExpr) -> String {
    serde_json::to_string(e).unwrap_or_else(|_| format!("{e:?}"))
}

/// A query literal: a JSON value or an Arrow literal.
#[derive(Clone, Copy)]
enum Literal<'a> {
    Json(&'a Value),
    Arrow(&'a ArrowLiteral),
}

impl Literal<'_> {
    /// An Arrow literal of one null row.
    fn is_null(self) -> bool {
        match self {
            Literal::Json(_) => false,
            #[cfg(feature = "arrow")]
            Literal::Arrow(a) => a.len() == 1 && a.logical_null_count() == 1,
            #[cfg(not(feature = "arrow"))]
            Literal::Arrow(a) => match *a {},
        }
    }
}

/// What the literals of a leaf give.
enum LeafValues {
    /// The stored values (`None`: absent), and whether they are Arrow literals.
    Stored { values: Vec<Option<IndexValue>>, arrow: bool },
    /// `Superset` mode and a literal that doesn't apply: all rows.
    All,
    /// `Superset` mode and a null Arrow literal: no row.
    Empty,
}

/// `v`, or the Arrow literal it refers to as `{"arrow": i}`.
fn literal<'a>(v: &'a Value, literals: &'a [ArrowLiteral]) -> SessionResult<Literal<'a>> {
    let Some(i) = v.as_object().filter(|o| o.len() == 1).and_then(|o| o.get("arrow"))
    else {
        return Ok(Literal::Json(v));
    };
    match i.as_u64().and_then(|i| literals.get(usize::try_from(i).ok()?)) {
        Some(a) => Ok(Literal::Arrow(a)),
        None if cfg!(feature = "arrow") => {
            invalid_query(format!("Arrow literal {i} is not in the literal list"))
        }
        None => invalid_query(format!("Arrow literal {i} needs feature arrow")),
    }
}

/// The stored values of a leaf's literals. A literal that doesn't apply is an error in
/// `Exact` mode.
fn stored_values(
    def: &IndexDefinition,
    leaf: &QueryExpr,
    raw: &[Option<&Value>],
    literals: &[ArrowLiteral],
    mode: FilterMode,
) -> SessionResult<LeafValues> {
    let lits = raw
        .iter()
        .map(|v| v.map(|v| literal(v, literals)).transpose())
        .collect::<SessionResult<Vec<_>>>()?;
    let arrow = lits.iter().flatten().any(|l| matches!(l, Literal::Arrow(_)));
    if arrow && lits.iter().flatten().any(|l| matches!(l, Literal::Json(_))) {
        return invalid_query(format!(
            "{} mixes JSON and Arrow literals",
            leaf_json(leaf)
        ));
    }
    // a comparison with null keeps no row
    if mode == FilterMode::Superset && lits.iter().flatten().any(|l| l.is_null()) {
        return Ok(LeafValues::Empty);
    }
    let IndexKind::BTree(b) = &def.kind;
    let vt = b.value_type;
    let mut out = Vec::with_capacity(lits.len());
    for lit in lits {
        let Some(lit) = lit else {
            out.push(None);
            continue;
        };
        let value = match lit {
            Literal::Json(v) => b.pipeline.convert(vt, v)?,
            #[cfg(feature = "arrow")]
            Literal::Arrow(a) => arrow_value(vt, a.as_ref()),
            #[cfg(not(feature = "arrow"))]
            Literal::Arrow(a) => match *a {},
        };
        if value.is_some() {
            out.push(value);
            continue;
        }
        if mode == FilterMode::Superset {
            return Ok(LeafValues::All);
        }
        let reason = match lit {
            Literal::Json(v) => {
                format!("value {v} doesn't convert to {vt:?} for index {:?}", def.name)
            }
            #[cfg(feature = "arrow")]
            Literal::Arrow(a) => format!(
                "an Arrow literal of type {} with {} doesn't give one {vt:?} value \
                 for index {:?}",
                a.data_type(),
                match a.len() {
                    0 => "no row",
                    1 => "one row",
                    _ => "more than one row",
                },
                def.name
            ),
            #[cfg(not(feature = "arrow"))]
            Literal::Arrow(a) => match *a {},
        };
        return invalid_query(format!("{}: {reason}", leaf_json(leaf)));
    }
    Ok(LeafValues::Stored { values: out, arrow })
}

/// The stored value of an Arrow literal for `vt`; `None`: not applicable. It must hold
/// exactly one non-null value of a type that converts exactly; a NaN never applies.
#[cfg(feature = "arrow")]
fn arrow_value(vt: ValueType, literal: &dyn arrow_array::Array) -> Option<IndexValue> {
    use arrow_array::cast::AsArray as _;
    use arrow_schema::{DataType, TimeUnit};

    if literal.len() != 1 || literal.is_null(0) {
        return None;
    }
    match (vt, literal.data_type()) {
        (ValueType::Int64, _) => {
            arrow_int(literal).and_then(|n| i64::try_from(n).ok()).map(IndexValue::Int64)
        }
        (ValueType::Float64, DataType::Float16) => Some(
            literal.as_primitive::<arrow_array::types::Float16Type>().value(0).to_f64(),
        )
        .filter(|f| !f.is_nan())
        .map(IndexValue::Float64),
        (ValueType::Float64, DataType::Float32) => Some(f64::from(
            literal.as_primitive::<arrow_array::types::Float32Type>().value(0),
        ))
        .filter(|f| !f.is_nan())
        .map(IndexValue::Float64),
        (ValueType::Float64, DataType::Float64) => {
            Some(literal.as_primitive::<arrow_array::types::Float64Type>().value(0))
                .filter(|f| !f.is_nan())
                .map(IndexValue::Float64)
        }
        // integers to 2^53 are exact in f64
        (ValueType::Float64, _) => arrow_int(literal)
            .filter(|n| n.unsigned_abs() <= 1 << 53)
            .map(|n| IndexValue::Float64(n as f64)),
        (ValueType::Timestamp, DataType::Timestamp(unit, Some(_))) => {
            use arrow_array::types::{TimestampMicrosecondType, TimestampNanosecondType};
            let us = match unit {
                TimeUnit::Microsecond => {
                    literal.as_primitive::<TimestampMicrosecondType>().value(0)
                }
                TimeUnit::Nanosecond => {
                    let ns = literal.as_primitive::<TimestampNanosecondType>().value(0);
                    (ns % 1000 == 0).then_some(ns / 1000)?
                }
                _ => return None,
            };
            Some(IndexValue::Timestamp {
                secs: us.div_euclid(1_000_000),
                nanos: u32::try_from(us.rem_euclid(1_000_000) * 1000).ok()?,
            })
        }
        (ValueType::Bool, DataType::Boolean) => {
            Some(IndexValue::Bool(literal.as_boolean().value(0)))
        }
        (ValueType::String, DataType::Utf8) => {
            Some(IndexValue::String(literal.as_string::<i32>().value(0).to_string()))
        }
        (ValueType::String, DataType::LargeUtf8) => {
            Some(IndexValue::String(literal.as_string::<i64>().value(0).to_string()))
        }
        (ValueType::String, DataType::Utf8View) => {
            Some(IndexValue::String(literal.as_string_view().value(0).to_string()))
        }
        _ => None,
    }
}

/// The first value of an integer array.
#[cfg(feature = "arrow")]
fn arrow_int(a: &dyn arrow_array::Array) -> Option<i128> {
    use arrow_array::{cast::AsArray as _, types::*};
    use arrow_schema::DataType;

    Some(match a.data_type() {
        DataType::Int8 => a.as_primitive::<Int8Type>().value(0).into(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(0).into(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(0).into(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(0).into(),
        DataType::UInt8 => a.as_primitive::<UInt8Type>().value(0).into(),
        DataType::UInt16 => a.as_primitive::<UInt16Type>().value(0).into(),
        DataType::UInt32 => a.as_primitive::<UInt32Type>().value(0).into(),
        DataType::UInt64 => a.as_primitive::<UInt64Type>().value(0).into(),
        _ => return None,
    })
}

/// Encoded key bounds of a value range with the `Range` NaN rules: a NaN bound gives
/// an empty range, an open float64 upper end stops below the canonical NaN.
fn range_keys(
    vt: ValueType,
    lo: Bound<&IndexValue>,
    hi: Bound<&IndexValue>,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let is_nan = |b: Bound<&IndexValue>| match b {
        Bound::Included(IndexValue::Float64(f))
        | Bound::Excluded(IndexValue::Float64(f)) => f.is_nan(),
        _ => false,
    };
    // no value compares with NaN
    if is_nan(lo) || is_nan(hi) {
        return None;
    }
    // canonical NaN sorts after every other float64
    let nan = IndexValue::Float64(f64::NAN);
    let hi = match (hi, vt) {
        (Bound::Unbounded, ValueType::Float64) => Bound::Excluded(&nan),
        (hi, _) => hi,
    };
    key_bounds(lo, hi)
}

/// Encoded key bounds over the entries with a value; `None`: the range is empty.
pub(crate) fn key_bounds(
    lo: Bound<&IndexValue>,
    hi: Bound<&IndexValue>,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    // The first key after the entries with `v`; `None`: no value is above `v`.
    let after = |v: &IndexValue| {
        prefix_successor(&value_prefix(v)).filter(|k| k.starts_with(&PRESENT_PREFIX))
    };
    let lo_enc = match lo {
        Bound::Included(v) => value_prefix(v),
        Bound::Excluded(v) => after(v)?,
        // an open lower bound starts after the missing entries
        Bound::Unbounded => PRESENT_PREFIX.to_vec(),
    };
    let hi_enc = match hi {
        Bound::Excluded(v) => Some(value_prefix(v)),
        Bound::Included(v) => after(v),
        Bound::Unbounded => None,
    };
    if hi_enc.as_ref().is_some_and(|hi| *hi <= lo_enc) {
        return None;
    }
    Some((lo_enc, hi_enc))
}

/// A leaf that no key matches.
fn empty_leaf(pos: usize, vt: ValueType) -> Leaf {
    Leaf {
        pos,
        vt,
        lo: Vec::new(),
        hi: Some(Vec::new()),
        values: Some(Vec::new()),
        eq: false,
    }
}

/// A `Range` leaf; `nan_rule`: with the `Range` NaN rules of [`range_keys`].
fn range_leaf(
    pos: usize,
    vt: ValueType,
    lo: Bound<&IndexValue>,
    hi: Bound<&IndexValue>,
    nan_rule: bool,
) -> Leaf {
    let keys = if nan_rule { range_keys(vt, lo, hi) } else { key_bounds(lo, hi) };
    let Some((lo_enc, hi_enc)) = keys else {
        return empty_leaf(pos, vt);
    };
    // the int64 values in `[start, end)`; an inclusive upper end at `i64::MAX` is
    // scanned
    let start = match lo {
        Bound::Included(IndexValue::Int64(a)) => Some(i128::from(*a)),
        Bound::Excluded(IndexValue::Int64(a)) => Some(i128::from(*a) + 1),
        _ => None,
    };
    let end = match hi {
        Bound::Excluded(IndexValue::Int64(b)) => Some(i128::from(*b)),
        Bound::Included(IndexValue::Int64(b)) if *b < i64::MAX => {
            Some(i128::from(*b) + 1)
        }
        _ => None,
    };
    let values = match (start, end) {
        (Some(a), Some(b)) if b - a <= MAX_PROBE_VALUES => Some(
            (a..b)
                .filter_map(|v| i64::try_from(v).ok())
                .map(|v| value_prefix(&IndexValue::Int64(v)))
                .collect(),
        ),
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
    let btree = btree_data(reader.snapshot().inject()?, l.pos)?;
    Ok(overlapping_deltas(l.pos, &btree.deltas, &l.lo, l.hi.as_deref()))
}

/// Without reads: a leaf's from its embedded root and its overlapping deltas' put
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
            reader.snapshot().inject()?.btree(index).and_then(|b| b.deltas.get(delta))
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
    let range = one_range(l.lo.clone(), l.hi.clone());
    let mut entries = pin!(visible_entries(reader, l.pos, range));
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
            let lo = lo.as_ref().map_or(Bound::Unbounded, Bound::Included);
            range_leaf(
                0,
                vt,
                lo,
                hi.as_ref().map_or(Bound::Unbounded, Bound::Excluded),
                true,
            )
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

    #[cfg(feature = "arrow")]
    #[icechunk_macros::test]
    fn key_ranges_algebra() {
        let r = |lo: &str, hi: Option<&str>| {
            KeyRanges::range(lo.as_bytes().to_vec(), hi.map(|h| h.as_bytes().to_vec()))
        };
        let (a, b, c, d) = (Some("a"), Some("b"), Some("c"), Some("d"));
        assert_eq!(KeyRanges::union([r("a", c), r("b", d)]), r("a", d));
        assert_eq!(KeyRanges::union([r("b", d), r("a", c)]), r("a", d));
        assert_eq!(KeyRanges::union([r("a", b), r("b", c)]), r("a", c));
        let gap = KeyRanges::union([r("a", b), r("c", d)]);
        assert_eq!(gap.0.len(), 2);
        assert_eq!(KeyRanges::union([gap.clone(), r("b", c)]), r("a", d));
        assert_eq!(r("a", b).intersect(&r("c", d)), KeyRanges::empty());
        assert_eq!(r("a", b).intersect(&r("b", c)), KeyRanges::empty());
        assert_eq!(r("a", c).intersect(&r("b", d)), r("b", c));
        assert_eq!(gap.intersect(&KeyRanges::all()), gap);
        assert_eq!(KeyRanges::all().intersect(&gap), gap);
        assert_eq!(gap.intersect(&r("a", None)), gap);
        // an unbounded `hi` is +inf
        assert_eq!(KeyRanges::union([r("c", None), r("a", d)]), r("a", None));
        assert_eq!(r("c", None).intersect(&r("a", d)), r("c", d));
        assert_eq!(r("", None), KeyRanges::all());
        assert_eq!(r("b", b), KeyRanges::empty());
        assert_eq!(r("c", a), KeyRanges::empty());
        assert_eq!(KeyRanges::union([KeyRanges::empty(), gap.clone()]), gap);
        assert_eq!(KeyRanges::union([gap.clone(), KeyRanges::all()]), KeyRanges::all());
        assert_eq!(KeyRanges::union([r("c", d), r("a", b), r("b", c)]), r("a", d));
        assert_eq!(KeyRanges::union([]), KeyRanges::empty());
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
                QueryExpr::Range {
                    index: "cloud".into(),
                    lo: None,
                    hi: Some(10.into()),
                    lo_inclusive: true,
                    hi_inclusive: false,
                },
            ])
        );
        let m: QueryExpr =
            serde_json::from_value(serde_json::json!({"missing": {"index": "version"}}))
                .unwrap();
        assert_eq!(m, QueryExpr::Missing { index: "version".into() });
    }

    #[icechunk_macros::test]
    fn range_flags_round_trip() {
        use serde_json::json;
        let e: QueryExpr =
            serde_json::from_value(json!({"range": {"index": "a", "lo": 1}})).unwrap();
        assert_eq!(
            e,
            QueryExpr::Range {
                index: "a".into(),
                lo: Some(1.into()),
                hi: None,
                lo_inclusive: true,
                hi_inclusive: false,
            }
        );
        assert_eq!(
            serde_json::to_value(&e).unwrap(),
            json!({"range": {"index": "a", "lo": 1, "hi": null,
                "lo_inclusive": true, "hi_inclusive": false}})
        );
        let flipped = json!({"range": {"index": "a", "lo": 1, "hi": 2,
            "lo_inclusive": false, "hi_inclusive": true}});
        let e: QueryExpr = serde_json::from_value(flipped.clone()).unwrap();
        assert_eq!(serde_json::to_value(&e).unwrap(), flipped);
    }

    #[icechunk_macros::test]
    fn range_flags_probe_values() {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let (a, b) = (IndexValue::Int64(2), IndexValue::Int64(5));
        let ints = |r: Range<i64>| -> Option<Vec<Vec<u8>>> {
            Some(r.map(|v| value_prefix(&IndexValue::Int64(v))).collect())
        };
        let values = |lo, hi| range_leaf(0, ValueType::Int64, lo, hi, true).values;
        assert_eq!(values(Included(&a), Excluded(&b)), ints(2..5));
        assert_eq!(values(Excluded(&a), Excluded(&b)), ints(3..5));
        assert_eq!(values(Included(&a), Included(&b)), ints(2..6));
        assert_eq!(values(Excluded(&a), Included(&b)), ints(3..6));
        assert_eq!(values(Excluded(&a), Excluded(&IndexValue::Int64(3))), ints(0..0));

        // extremes: an exclusive lower bound at the maximum is empty, an inclusive
        // upper bound at the maximum is scanned
        let (max, near) = (IndexValue::Int64(i64::MAX), IndexValue::Int64(i64::MAX - 3));
        let l = range_leaf(0, ValueType::Int64, Excluded(&max), Unbounded, true);
        assert_eq!((l.hi, l.values), (Some(vec![]), Some(vec![])));
        let l = range_leaf(0, ValueType::Int64, Included(&near), Included(&max), true);
        assert_eq!(l.values, None);
        assert!(in_range(&l, &max) && in_range(&l, &near));
        assert_eq!(values(Included(&near), Excluded(&max)), ints(i64::MAX - 3..i64::MAX));

        // an Arrow leaf has no NaN rule: an open float64 upper end includes NaN
        let nan = IndexValue::Float64(f64::NAN);
        let one = IndexValue::Float64(1.0);
        let l = range_leaf(0, ValueType::Float64, Included(&one), Unbounded, false);
        assert!(in_range(&l, &nan));
        let l = range_leaf(0, ValueType::Float64, Included(&one), Unbounded, true);
        assert!(!in_range(&l, &nan));
        let l = range_leaf(0, ValueType::Float64, Excluded(&one), Included(&one), true);
        assert_eq!(l.hi, Some(vec![]));
    }

    #[cfg(feature = "arrow")]
    #[icechunk_macros::test]
    fn arrow_literal_type_table() {
        use std::sync::Arc;

        use arrow_array::{
            ArrayRef, ArrowNativeTypeOp, BooleanArray, Date32Array, DictionaryArray,
            Float16Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
            Int64Array, LargeStringArray, StringArray, StringViewArray,
            TimestampMicrosecondArray, TimestampMillisecondArray,
            TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
            types::UInt32Type,
        };

        use ValueType::{Bool, Float64, Int64, String, Timestamp};
        let v = |vt, a: ArrayRef| arrow_value(vt, a.as_ref());
        let s = |x: &str| Some(IndexValue::String(x.into()));
        let two53 = 1_i64 << 53;

        // int64
        assert_eq!(v(Int64, Arc::new(Int8Array::from(vec![-3]))), int(-3));
        assert_eq!(v(Int64, Arc::new(Int16Array::from(vec![-3]))), int(-3));
        assert_eq!(v(Int64, Arc::new(Int32Array::from(vec![3]))), int(3));
        assert_eq!(v(Int64, Arc::new(Int64Array::from(vec![i64::MIN]))), int(i64::MIN));
        assert_eq!(v(Int64, Arc::new(UInt8Array::from(vec![3]))), int(3));
        assert_eq!(v(Int64, Arc::new(UInt16Array::from(vec![3]))), int(3));
        assert_eq!(
            v(Int64, Arc::new(UInt32Array::from(vec![u32::MAX]))),
            int(u32::MAX.into())
        );
        assert_eq!(
            v(Int64, Arc::new(UInt64Array::from(vec![1_u64 << 62]))),
            int(1 << 62)
        );
        assert_eq!(v(Int64, Arc::new(UInt64Array::from(vec![1_u64 << 63]))), None);
        assert_eq!(v(Int64, Arc::new(Float64Array::from(vec![3.0]))), None);
        assert_eq!(v(Int64, Arc::new(StringArray::from(vec!["3"]))), None);

        // float64
        assert_eq!(
            v(
                Float64,
                Arc::new(Float16Array::from_iter_values([ArrowNativeTypeOp::ONE]))
            ),
            float(1.0)
        );
        assert_eq!(
            v(Float64, Arc::new(Float32Array::from(vec![0.1_f32]))),
            float(f64::from(0.1_f32))
        );
        assert_eq!(v(Float64, Arc::new(Float64Array::from(vec![-0.5]))), float(-0.5));
        assert_eq!(v(Float64, Arc::new(Float64Array::from(vec![f64::NAN]))), None);
        assert_eq!(v(Float64, Arc::new(Int32Array::from(vec![-7]))), float(-7.0));
        assert_eq!(
            v(Float64, Arc::new(Int64Array::from(vec![-two53]))),
            float(-(2f64.powi(53)))
        );
        assert_eq!(v(Float64, Arc::new(Int64Array::from(vec![two53 + 1]))), None);
        assert_eq!(
            v(Float64, Arc::new(UInt64Array::from(vec![1_u64 << 53]))),
            float(2f64.powi(53))
        );
        assert_eq!(v(Float64, Arc::new(UInt64Array::from(vec![u64::MAX]))), None);

        // timestamp
        let us =
            |us| Arc::new(TimestampMicrosecondArray::from(vec![us]).with_timezone("UTC"));
        let ns = |ns| {
            Arc::new(TimestampNanosecondArray::from(vec![ns]).with_timezone("+01:00"))
        };
        let stamp = |secs, nanos| Some(IndexValue::Timestamp { secs, nanos });
        assert_eq!(v(Timestamp, us(1)), stamp(0, 1000));
        assert_eq!(v(Timestamp, us(-1)), stamp(-1, 999_999_000));
        assert_eq!(v(Timestamp, ns(-1000)), stamp(-1, 999_999_000));
        assert_eq!(v(Timestamp, ns(-1)), None);
        let naive = TimestampMicrosecondArray::from(vec![1]);
        assert_eq!(v(Timestamp, Arc::new(naive)), None);
        let ms = TimestampMillisecondArray::from(vec![1]).with_timezone("UTC");
        assert_eq!(v(Timestamp, Arc::new(ms)), None);
        assert_eq!(v(Timestamp, Arc::new(Date32Array::from(vec![1]))), None);
        assert_eq!(v(Timestamp, Arc::new(Int64Array::from(vec![1]))), None);

        // bool
        assert_eq!(
            v(Bool, Arc::new(BooleanArray::from(vec![true]))),
            Some(IndexValue::Bool(true))
        );
        assert_eq!(v(Bool, Arc::new(Int8Array::from(vec![1]))), None);

        // string
        assert_eq!(v(String, Arc::new(StringArray::from(vec!["a"]))), s("a"));
        assert_eq!(v(String, Arc::new(LargeStringArray::from(vec!["a"]))), s("a"));
        assert_eq!(v(String, Arc::new(StringViewArray::from(vec!["b"]))), s("b"));
        let dict: DictionaryArray<UInt32Type> = DictionaryArray::new(
            vec![0_u32].into(),
            Arc::new(StringViewArray::from(vec!["b"])),
        );
        assert_eq!(v(String, Arc::new(dict)), None);
        assert_eq!(v(String, Arc::new(Int32Array::from(vec![1]))), None);

        // one non-null value only
        assert_eq!(v(Int64, Arc::new(Int64Array::from(vec![1, 2]))), None);
        assert_eq!(v(Int64, Arc::new(Int64Array::from(Vec::<i64>::new()))), None);
        assert_eq!(v(Int64, Arc::new(Int64Array::from(vec![None::<i64>]))), None);
        assert_eq!(v(String, Arc::new(StringViewArray::from(vec![None::<&str>]))), None);
    }
}
