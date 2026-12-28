//! Python representations of manifest types, e.g. chunk payloads and references.

use std::borrow::Cow;

use crate::display::{PyRepr, ReprMode};
use crate::{errors::PyIcechunkStoreError, impl_pickle_reduce};
use chrono::Utc;
use icechunk::{
    format::{
        ChunkLength, ChunkOffset,
        manifest::{
            Checksum, ChunkPayload, ChunkRef, NativeChunkRef, SecondsSinceEpoch,
            VirtualChunkRef,
        },
        v3::ids::chunk_name,
    },
    storage::ETag,
};
use pyo3::prelude::*;
use serde::{Deserialize, Serialize};

/// A union of types that can be interpreted by icechunk as a checksum
#[derive(
    FromPyObject, IntoPyObject, Clone, Debug, PartialEq, Serialize, Deserialize, Eq, Hash,
)]
pub enum ChecksumArgument {
    #[pyo3(transparent, annotation = "str")]
    String(String),
    #[pyo3(transparent, annotation = "datetime.datetime")]
    Datetime(chrono::DateTime<Utc>),
}

impl From<ChecksumArgument> for Checksum {
    fn from(value: ChecksumArgument) -> Self {
        match value {
            ChecksumArgument::String(etag) => Checksum::ETag(ETag(etag)),
            ChecksumArgument::Datetime(date_time) => {
                Checksum::LastModified(SecondsSinceEpoch(date_time.timestamp() as u32))
            }
        }
    }
}

impl From<Checksum> for ChecksumArgument {
    fn from(value: Checksum) -> Self {
        match value {
            Checksum::ETag(ETag(etag)) => Self::String(etag),
            Checksum::LastModified(SecondsSinceEpoch(ts)) => Self::Datetime(
                chrono::DateTime::from_timestamp(i64::from(ts), 0).unwrap_or_default(),
            ),
        }
    }
}

/// A reference to chunk data stored outside the repository.
#[pyclass(name = "VirtualChunkRef", module = "icechunk", frozen, eq, hash)]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub(crate) struct PyVirtualChunkRef {
    #[pyo3(get)]
    // VirtualChunkRef.location is a ``VirtualChunkLocation`` from the ``icechunk_format`` crate. It does not implement
    // `IntoPyObject``, so we convert it to a String here for the Python representation
    location: String,
    #[pyo3(get)]
    offset: ChunkOffset,
    #[pyo3(get)]
    length: ChunkLength,
    #[pyo3(get)]
    checksum: Option<ChecksumArgument>,
}

impl From<VirtualChunkRef> for PyVirtualChunkRef {
    fn from(v: VirtualChunkRef) -> Self {
        let VirtualChunkRef { location, offset, length, checksum } = v;
        Self {
            location: location.url().to_string(),
            offset,
            length,
            checksum: checksum.map(ChecksumArgument::from),
        }
    }
}

impl_pickle_reduce!(PyVirtualChunkRef);

impl PyRepr for PyVirtualChunkRef {
    const EXECUTABLE: bool = false;
    fn cls_name() -> &'static str {
        "icechunk.VirtualChunkRef"
    }

    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        vec![
            ("location", format!("{:?}", self.location)),
            ("offset", self.offset.to_string()),
            ("length", self.length.to_string()),
            (
                "checksum",
                match &self.checksum {
                    Some(ChecksumArgument::String(s)) => format!("{s:?}"),
                    Some(ChecksumArgument::Datetime(d)) => d.to_rfc3339(),
                    None => "None".to_string(),
                },
            ),
        ]
    }
}

#[pymethods]
impl PyVirtualChunkRef {
    fn __repr__(&self) -> String {
        <Self as PyRepr>::__repr__(self)
    }
    fn __str__(&self) -> String {
        <Self as PyRepr>::__str__(self)
    }
    fn _repr_html_(&self) -> String {
        <Self as PyRepr>::_repr_html_(self)
    }
}

/// A reference to a chunk stored inside the repository.
#[pyclass(name = "ChunkRef", module = "icechunk", frozen, eq, hash)]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub(crate) struct PyChunkRef {
    #[pyo3(get)]
    // ChunkRef.id is a ``ChunkId`` from the ``icechunk_format`` crate. It does not implement
    // `IntoPyObject``, so we convert it to a String here for the Python representation
    id: String,
    #[pyo3(get)]
    offset: ChunkOffset,
    #[pyo3(get)]
    length: ChunkLength,
}

impl From<ChunkRef> for PyChunkRef {
    fn from(c: ChunkRef) -> Self {
        let ChunkRef { ref id, offset, length } = c;
        Self { id: id.to_string(), offset, length }
    }
}

/// Spec version 3 chunks have a writer and a sequence number instead of an id. The
/// name both make identifies the chunk object.
impl From<NativeChunkRef> for PyChunkRef {
    fn from(c: NativeChunkRef) -> Self {
        let NativeChunkRef { writer, seq, offset, length } = c;
        Self { id: chunk_name(&writer, seq), offset, length }
    }
}

impl_pickle_reduce!(PyChunkRef);

impl PyRepr for PyChunkRef {
    const EXECUTABLE: bool = false;
    fn cls_name() -> &'static str {
        "icechunk.ChunkRef"
    }

    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        vec![
            ("id", format!("{:?}", self.id)),
            ("offset", self.offset.to_string()),
            ("length", self.length.to_string()),
        ]
    }
}

#[pymethods]
impl PyChunkRef {
    fn __repr__(&self) -> String {
        <Self as PyRepr>::__repr__(self)
    }
    fn __str__(&self) -> String {
        <Self as PyRepr>::__str__(self)
    }
    fn _repr_html_(&self) -> String {
        <Self as PyRepr>::_repr_html_(self)
    }
}

#[derive(IntoPyObject)]
pub(crate) enum PyChunkPayload {
    // Converted to a Python `bytes`, which copies.
    Inline(Cow<'static, [u8]>),
    Native(PyChunkRef),
    Virtual(PyVirtualChunkRef),
}

// Fallible: the `icechunk_format` crate might define new ChunkPayload variants
// which this routine as written would not handle.
impl TryFrom<ChunkPayload> for PyChunkPayload {
    type Error = PyIcechunkStoreError;
    fn try_from(p: ChunkPayload) -> Result<Self, Self::Error> {
        match p {
            ChunkPayload::Inline(b) => Ok(Self::Inline(Cow::Owned(b.to_vec()))),
            ChunkPayload::Ref(r) => Ok(Self::Native(r.into())),
            ChunkPayload::Native(r) => Ok(Self::Native(r.into())),
            ChunkPayload::Virtual(v) => Ok(Self::Virtual(v.into())),
            _ => {
                let msg = format!(
                    "Unsupported chunk payload type: {p:?}. Expected one of: (bytes, chunk reference, virtual chunk reference).",
                );
                Err(PyIcechunkStoreError::PyValueError(msg))
            }
        }
    }
}
