//! An index as Arrow record batches: one `(value, path)` row for each index entry,
//! in key order.

use std::{pin::pin, sync::Arc};

use arrow_array::{
    ArrayRef, RecordBatch,
    builder::{
        ArrayBuilder as _, BooleanBuilder, Float64Builder, Int64Builder,
        StringViewBuilder, TimestampNanosecondBuilder,
    },
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use async_stream::try_stream;
use futures::{StreamExt as _, TryStreamExt as _, stream::BoxStream};
use icechunk_types::error::ICResultCtxExt as _;

use super::delta::visible_entries;
use crate::{
    asset_manager::AssetManager,
    format::v3::{
        keys::path_from_node_key,
        values::{IndexValue, ValueType, split_index_key},
    },
    ic3::{
        V3ResultExt as _, invalid, malformed, query::IndexRange, snapshot::SnapshotV3,
        tree::TreeReader,
    },
    session::SessionResult,
};

/// Rows in a full batch.
#[doc(hidden)]
pub const BATCH_ROWS: usize = 8192;

/// The key ranges of a table read whose scans run at one time: the range that the
/// reader consumes, and the next ranges.
pub const RANGE_READ_AHEAD: usize = 4;

const NANOS_PER_SEC: i128 = 1_000_000_000;

/// Nanoseconds since the epoch; `None` outside the `i64` range.
fn timestamp_nanos(secs: i64, nanos: u32) -> Option<i64> {
    i64::try_from(i128::from(secs) * NANOS_PER_SEC + i128::from(nanos)).ok()
}

fn value_type(vt: ValueType) -> DataType {
    match vt {
        ValueType::Int64 => DataType::Int64,
        ValueType::Float64 => DataType::Float64,
        ValueType::Timestamp => {
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        }
        ValueType::Bool => DataType::Boolean,
        ValueType::String => DataType::Utf8View,
    }
}

/// The schema of an index with values of type `vt`: `value` and `path`, both not null.
fn index_schema(vt: ValueType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("value", value_type(vt), false),
        Field::new("path", DataType::Utf8View, false),
    ]))
}

enum ValueColumn {
    Int64(Int64Builder),
    Float64(Float64Builder),
    Timestamp(TimestampNanosecondBuilder),
    Bool(BooleanBuilder),
    String(StringRuns),
}

/// String values. Each run of equal values stores its bytes once.
struct StringRuns {
    builder: StringViewBuilder,
    run: Option<(String, usize)>,
}

impl StringRuns {
    fn push(&mut self, value: String) -> SessionResult<()> {
        match &mut self.run {
            Some((v, n)) if *v == value => *n += 1,
            _ => {
                self.flush()?;
                self.run = Some((value, 1));
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> SessionResult<()> {
        if let Some((v, n)) = self.run.take() {
            self.builder.try_append_value_n(v, n).map_err(malformed).inject()?;
        }
        Ok(())
    }
}

impl ValueColumn {
    fn new(vt: ValueType, batch_rows: usize) -> Self {
        match vt {
            ValueType::Int64 => Self::Int64(Int64Builder::with_capacity(batch_rows)),
            ValueType::Float64 => {
                Self::Float64(Float64Builder::with_capacity(batch_rows))
            }
            ValueType::Timestamp => Self::Timestamp(
                TimestampNanosecondBuilder::with_capacity(batch_rows)
                    .with_timezone("UTC"),
            ),
            ValueType::Bool => Self::Bool(BooleanBuilder::with_capacity(batch_rows)),
            ValueType::String => Self::String(StringRuns {
                builder: StringViewBuilder::with_capacity(batch_rows),
                run: None,
            }),
        }
    }

    fn push(&mut self, value: IndexValue, index: &str, path: &str) -> SessionResult<()> {
        match (self, value) {
            (Self::Int64(b), IndexValue::Int64(v)) => b.append_value(v),
            (Self::Float64(b), IndexValue::Float64(v)) => b.append_value(v),
            (Self::Timestamp(b), IndexValue::Timestamp { secs, nanos }) => {
                let nanos = timestamp_nanos(secs, nanos)
                    .ok_or_else(|| {
                        invalid(format!(
                            "index {index:?}: timestamp at {path} is outside the nanosecond range"
                        ))
                    })
                    .inject()?;
                b.append_value(nanos);
            }
            (Self::Bool(b), IndexValue::Bool(v)) => b.append_value(v),
            (Self::String(b), IndexValue::String(v)) => b.push(v)?,
            (_, v) => {
                return Err(malformed(format!(
                    "index {index:?}: unexpected value {v:?}"
                )))
                .inject();
            }
        }
        Ok(())
    }

    fn finish(mut self) -> SessionResult<ArrayRef> {
        Ok(match &mut self {
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Timestamp(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::String(b) => {
                b.flush()?;
                Arc::new(b.builder.finish())
            }
        })
    }
}

struct RowBuilder {
    schema: SchemaRef,
    values: ValueColumn,
    paths: StringViewBuilder,
}

impl RowBuilder {
    fn new(vt: ValueType, batch_rows: usize) -> Self {
        Self {
            schema: index_schema(vt),
            values: ValueColumn::new(vt, batch_rows),
            paths: StringViewBuilder::with_capacity(batch_rows),
        }
    }

    fn finish(mut self) -> SessionResult<RecordBatch> {
        let columns = vec![self.values.finish()?, Arc::new(self.paths.finish())];
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map_err(malformed)
            .inject()
    }
}

/// An owned index scan that restarts on each [`IndexTableSource::stream`] call.
#[derive(Clone, Debug)]
pub struct IndexTableSource {
    pub(crate) asset_manager: Arc<AssetManager>,
    pub(crate) snapshot: Arc<SnapshotV3>,
    pub(crate) range: IndexRange,
    pub(crate) batch_rows: usize,
}

impl IndexTableSource {
    /// The same scan in batches of `batch_rows` rows.
    #[doc(hidden)]
    pub fn with_batch_rows(self, batch_rows: usize) -> Self {
        Self { batch_rows, ..self }
    }

    /// The schema of each batch.
    pub fn schema(&self) -> SchemaRef {
        index_schema(self.range.vt)
    }

    /// A new scan on each call, in batches of `batch_rows` rows; only the last can
    /// have fewer.
    pub fn stream(&self) -> BoxStream<'static, SessionResult<RecordBatch>> {
        let Self { asset_manager, snapshot, range, batch_rows } = self.clone();
        try_stream! {
            let reader = TreeReader::new(asset_manager, &snapshot);
            // The builder of a batch starts at its first row, after the previous batch yields.
            let mut rows: Option<RowBuilder> = None;
            // A peek starts the scan of a range. Its reads continue in the background.
            let scans = futures::stream::iter(range.ranges.ranges().iter().cloned())
                .map(|(lo, hi)| {
                    let keys = visible_entries(&reader, range.pos, lo, hi).peekable();
                    let mut keys = Box::pin(keys);
                    async move {
                        keys.as_mut().peek().await;
                        keys
                    }
                })
                .buffered(RANGE_READ_AHEAD);
            let mut scans = pin!(scans);
            // disjoint ranges in key order keep rows in key order, each once
            while let Some(mut keys) = scans.next().await {
                while let Some(key) = keys.try_next().await? {
                    let (value, node_key) =
                        split_index_key(range.vt, &key).or_repo().inject()?;
                    let path = path_from_node_key(node_key).or_repo().inject()?.to_string();
                    let b =
                        rows.get_or_insert_with(|| RowBuilder::new(range.vt, batch_rows));
                    b.values.push(value, &range.name, &path)?;
                    b.paths.append_value(path);
                    if b.paths.len() >= batch_rows
                        && let Some(full) = rows.take()
                    {
                        yield full.finish()?;
                    }
                }
            }
            if let Some(rest) = rows {
                yield rest.finish()?;
            }
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::timestamp_nanos;

    #[test]
    fn timestamp_nanos_range_edges() {
        assert_eq!(timestamp_nanos(-9_223_372_037, 145_224_192), Some(i64::MIN));
        assert_eq!(timestamp_nanos(-9_223_372_037, 145_224_191), None);
        assert_eq!(timestamp_nanos(9_223_372_036, 854_775_807), Some(i64::MAX));
        assert_eq!(timestamp_nanos(9_223_372_036, 854_775_808), None);
        assert_eq!(timestamp_nanos(0, 0), Some(0));
    }
}
