//! Indexes: definitions (N§8.1), the where predicate over a node record and the
//! value pipeline (N§8.2) that turns a record into typed index values; deltas
//! (N§8.4) and index maintenance at commit (N§8.7, N§11.1).

pub mod def;
pub mod delta;
pub mod maintain;
pub mod pipeline;
pub mod predicate;
#[cfg(feature = "arrow")]
pub mod table;

use std::fmt::Display;

use icechunk_types::error::ICResultCtxExt as _;
use serde_json::Value;

use super::invalid;
use crate::{
    format::{
        IcechunkFormatErrorKind,
        v3::{
            V3Error,
            fields::{Scope, attribute},
            record::NodeRecord,
        },
    },
    session::{SessionError, SessionErrorKind, SessionResult},
};

pub use def::{IndexDefinition, IndexOp};
pub use pipeline::{Extracted, MetaField, Pipeline, RoundMode, Selector, Transform};
pub use predicate::{AttrTest, Predicate};

pub(crate) fn invalid_def<T>(m: impl Display) -> SessionResult<T> {
    Err(invalid(format!("index definition: {m}"))).inject()
}

pub(crate) fn malformed_err(m: impl Display) -> SessionError {
    SessionError::capture(SessionErrorKind::FormatError(IcechunkFormatErrorKind::V3(
        V3Error::Malformed(m.to_string()),
    )))
}

/// Checks a JSON Pointer into the attributes: it names at least one segment and
/// every `~` starts `~0` or `~1`.
pub(crate) fn check_pointer(pointer: &str) -> SessionResult<()> {
    let Some(rest) = pointer.strip_prefix('/') else {
        return invalid_def(format!("JSON Pointer {pointer:?} must start with `/`"));
    };
    let mut chars = rest.chars();
    while let Some(c) = chars.next() {
        if c == '~' && !matches!(chars.next(), Some('0' | '1')) {
            return invalid_def(format!("JSON Pointer {pointer:?}: bad `~` escape"));
        }
    }
    Ok(())
}

/// The value at `pointer` in the record's attributes; only the top-level
/// attribute named by the first segment is parsed.
pub(crate) fn attr_value(
    rec: &NodeRecord,
    pointer: &str,
) -> SessionResult<Option<Value>> {
    check_pointer(pointer)?;
    let rest = &pointer[1..];
    let (first, tail) = rest.find('/').map_or((rest, ""), |i| rest.split_at(i));
    let name = first.replace("~1", "/").replace("~0", "~");
    let Some(bytes) = attribute(&rec.doc, &name) else {
        return Ok(None);
    };
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|e| malformed_err(format!("attribute {name:?}: {e}")))?;
    Ok(value.pointer(tail).cloned())
}

/// A document-scope field of the record's `zarr.json`, parsed.
pub(crate) fn doc_field(rec: &NodeRecord, name: &str) -> SessionResult<Option<Value>> {
    let encoded = serde_json::to_vec(name).map_err(|e| malformed_err(e.to_string()))?;
    rec.doc
        .iter()
        .find(|f| f.scope == Scope::Document && *f.name == *encoded)
        .map(|f| {
            serde_json::from_slice(&f.value)
                .map_err(|e| malformed_err(format!("zarr.json field {name:?}: {e}")))
        })
        .transpose()
}

#[cfg(test)]
pub(crate) mod test_utils {
    use crate::format::{
        NodeId, Path,
        snapshot::{ArrayShape, DimensionName},
        v3::{
            fields::split_doc,
            keys::node_key,
            record::{ArrayMeta, NodeRecord, RecordBody, RecordRefs},
        },
    };

    pub(crate) fn group(path: &str, attrs: serde_json::Value) -> NodeRecord {
        let mut json = serde_json::json!({"zarr_format": 3, "node_type": "group"});
        json["attributes"] = attrs;
        NodeRecord {
            key: node_key(&Path::new(path).unwrap()),
            id: NodeId::random(),
            doc: split_doc(&serde_json::to_vec(&json).unwrap()).unwrap(),
            body: RecordBody::Group,
        }
    }

    pub(crate) fn array(
        path: &str,
        dtype: &str,
        shape: &[u64],
        dims: Option<Vec<Option<&str>>>,
        attrs: serde_json::Value,
    ) -> NodeRecord {
        let mut json = serde_json::json!({
            "zarr_format": 3, "node_type": "array", "data_type": dtype,
            "shape": shape, "dimension_names": dims,
        });
        json["attributes"] = attrs;
        NodeRecord {
            key: node_key(&Path::new(path).unwrap()),
            id: NodeId::random(),
            doc: split_doc(&serde_json::to_vec(&json).unwrap()).unwrap(),
            body: RecordBody::Array(ArrayMeta {
                shape: ArrayShape::new(shape.iter().map(|&n| (n, 1))).unwrap(),
                dimension_names: dims
                    .map(|d| d.into_iter().map(DimensionName::from).collect()),
                key_order: None,
                refs_stamp: None,
                refs: RecordRefs::InTree,
            }),
        }
    }
}
