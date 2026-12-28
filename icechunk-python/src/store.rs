use std::{borrow::Cow, sync::Arc};

use async_stream::try_stream;
use bytes::Bytes;
use chrono::Utc;
use futures::{StreamExt as _, TryStreamExt as _};
use icechunk::{
    Store,
    format::{
        ChunkIndices, ChunkLength, ChunkOffset, Path,
        manifest::{
            Checksum, ChunkPayload, ChunkRef, NativeChunkRef, SecondsSinceEpoch,
            VirtualChunkLocation, VirtualChunkRef,
        },
        v3::ids::{WriterId, chunk_name},
    },
    session::{SessionError, SessionErrorKind},
    storage::ETag,
    store::{SetVirtualRefsResult, StoreError, StoreErrorKind},
};
use itertools::Itertools as _;
use numpy::{IntoPyArray as _, PyArrayMethods as _, PyReadonlyArray1};
use pyo3::{
    conversion::IntoPyObjectExt as _,
    exceptions::{PyKeyError, PyValueError},
    prelude::*,
    types::{PyBytes as PyBytesType, PyDict, PyList, PyTuple, PyType},
};
use pyo3_bytes::PyBytes;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::manifest::ChecksumArgument;
use crate::{
    display::{PyRepr, ReprMode, py_bool},
    errors::{PyIcechunkStoreError, PyIcechunkStoreResult},
    impl_pickle,
    session::{ChunkType, PySession},
    streams::PyAsyncCloseableIterator,
    virtualrefs::{build_vrefs_from_arrays, do_set_virtual_refs, vrefs_result_to_py},
};

type KeyRanges = Vec<(String, (Option<ChunkOffset>, Option<ChunkOffset>))>;

/// Normalize a user-supplied zarr array path string into an icechunk [`Path`].
///
/// Prepends a leading `/` if missing (icechunk paths are absolute), then runs
/// the standard path validator. Used by every `PyStore` method that takes a
/// caller-supplied array path.
pub(crate) fn parse_array_path(path: String) -> PyResult<Path> {
    let path = if path.starts_with('/') { path } else { format!("/{path}") };
    Path::try_from(path)
        .map_err(|e| PyValueError::new_err(format!("Invalid array path: {e}")))
}

#[pyclass(from_py_object, module = "icechunk")]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct VirtualChunkSpec {
    #[pyo3(get)]
    index: Vec<u32>,
    #[pyo3(get)]
    location: String,
    #[pyo3(get)]
    offset: ChunkOffset,
    #[pyo3(get)]
    length: ChunkLength,
    #[pyo3(get)]
    etag_checksum: Option<String>,
    #[pyo3(get)]
    last_updated_at_checksum: Option<chrono::DateTime<Utc>>,
}

impl VirtualChunkSpec {
    fn checksum(&self) -> Option<Checksum> {
        self.etag_checksum
            .as_ref()
            .map(|etag| Checksum::ETag(ETag(etag.clone())))
            .or(self
                .last_updated_at_checksum
                .map(|t| Checksum::LastModified(SecondsSinceEpoch(t.timestamp() as u32))))
    }
}

#[pymethods]
impl VirtualChunkSpec {
    #[new]
    #[pyo3(signature = (index, location, offset, length, etag_checksum = None, last_updated_at_checksum = None))]
    fn new(
        index: Vec<u32>,
        location: String,
        offset: ChunkOffset,
        length: ChunkLength,
        etag_checksum: Option<String>,
        last_updated_at_checksum: Option<chrono::DateTime<Utc>>,
    ) -> Self {
        Self { index, location, offset, length, etag_checksum, last_updated_at_checksum }
    }
}

impl_pickle!(VirtualChunkSpec);

/// A native chunk ref (spec version 3) for `set_native_refs_unchecked`.
#[pyclass(from_py_object, module = "icechunk")]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct NativeChunkSpec {
    #[pyo3(get)]
    index: Vec<u32>,
    writer: [u8; 16],
    #[pyo3(get)]
    seq: u64,
    #[pyo3(get)]
    offset: ChunkOffset,
    #[pyo3(get)]
    length: ChunkLength,
}

#[pymethods]
impl NativeChunkSpec {
    #[new]
    fn new(
        index: Vec<u32>,
        writer: Vec<u8>,
        seq: u64,
        offset: ChunkOffset,
        length: ChunkLength,
    ) -> PyResult<Self> {
        let writer = writer.try_into().map_err(|w: Vec<u8>| {
            PyValueError::new_err(format!("writer must be 16 bytes, got {}", w.len()))
        })?;
        Ok(Self { index, writer, seq, offset, length })
    }

    #[getter]
    fn writer<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytesType> {
        PyBytesType::new(py, &self.writer)
    }
}

impl_pickle!(NativeChunkSpec);

fn native_refs(chunks: Vec<NativeChunkSpec>) -> Vec<(ChunkIndices, NativeChunkRef)> {
    chunks
        .into_iter()
        .map(|c| {
            let r = NativeChunkRef {
                writer: WriterId(c.writer),
                seq: c.seq,
                offset: c.offset,
                length: c.length,
            };
            (ChunkIndices(c.index), r)
        })
        .collect()
}

async fn set_native_refs_unchecked(
    store: Arc<Store>,
    array_path: String,
    chunks: Vec<NativeChunkSpec>,
) -> PyResult<()> {
    let path = parse_array_path(array_path)?;
    let refs = native_refs(chunks);
    store
        .session()
        .write()
        .await
        .set_native_refs_unchecked(&path, refs)
        .await
        .map_err(PyIcechunkStoreError::SessionError)?;
    Ok(())
}

#[pyclass(name = "PyStore")]
#[derive(Clone, Debug)]
pub struct PyStore(pub Arc<Store>);

impl PyRepr for PyStore {
    const EXECUTABLE: bool = false;

    fn cls_name() -> &'static str {
        "icechunk.IcechunkStore"
    }

    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        let session = self.0.session();
        let session_guard = session.blocking_read();
        let branch = session_guard
            .branch()
            .map(|b| b.to_string())
            .unwrap_or_else(|| "None".to_string());
        vec![
            ("read_only", py_bool(session_guard.read_only())),
            ("snapshot_id", session_guard.snapshot_id().to_string()),
            ("branch", branch),
        ]
    }
}

#[pymethods]
impl PyStore {
    #[classmethod]
    fn from_bytes(
        _cls: Bound<'_, PyType>,
        py: Python<'_>,
        bytes: PyBytes,
    ) -> PyResult<Self> {
        // This is a compute intensive task, we need to release the Gil
        py.detach(move || {
            let bytes = bytes.into_inner();
            let store = Store::from_bytes(&bytes).map_err(|e| {
                PyValueError::new_err(format!(
                    "Failed to deserialize store from bytes: {e}"
                ))
            })?;
            Ok(Self(Arc::new(store)))
        })
    }

    fn __eq__(&self, other: &PyStore) -> bool {
        // If the stores were created from the same session they are equal
        Arc::ptr_eq(&self.0.session(), &other.0.session())
    }

    // The session lock holder may need the GIL, so wait for it detached.
    pub(crate) fn __repr__(&self, py: Python<'_>) -> String {
        py.detach(|| <Self as PyRepr>::__repr__(self))
    }

    pub(crate) fn __str__(&self, py: Python<'_>) -> String {
        py.detach(|| <Self as PyRepr>::__str__(self))
    }

    pub(crate) fn _repr_html_(&self, py: Python<'_>) -> String {
        py.detach(|| <Self as PyRepr>::_repr_html_(self))
    }

    #[getter]
    fn read_only(&self, py: Python<'_>) -> PyIcechunkStoreResult<bool> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let read_only = self.0.read_only().await;
                Ok(read_only)
            })
        })
    }

    fn as_bytes(&self, py: Python<'_>) -> PyResult<Cow<'_, [u8]>> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let serialized =
                    self.0.as_bytes().await.map_err(PyIcechunkStoreError::from)?;
                Ok(Cow::Owned(serialized.to_vec()))
            })
        })
    }

    #[getter]
    fn session(&self) -> PyResult<PySession> {
        let session = self.0.session();
        Ok(PySession(session))
    }

    fn is_empty<'py>(
        &'py self,
        py: Python<'py>,
        prefix: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let is_empty =
                store.is_empty(&prefix).await.map_err(PyIcechunkStoreError::from)?;
            Ok(is_empty)
        })
    }

    fn clear<'py>(&'py self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store.clear().await.map_err(PyIcechunkStoreError::from)?;
            Ok(())
        })
    }

    fn sync_clear(&self, py: Python<'_>) -> PyIcechunkStoreResult<()> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let store = Arc::clone(&self.0);
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                store.clear().await.map_err(PyIcechunkStoreError::from)?;
                Ok(())
            })
        })
    }

    #[pyo3(signature = (key, byte_range = None))]
    fn get<'py>(
        &'py self,
        py: Python<'py>,
        key: String,
        byte_range: Option<(Option<ChunkOffset>, Option<ChunkOffset>)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let byte_range = byte_range.unwrap_or((None, None)).into();
            let data = store.get(&key, &byte_range).await;
            // We need to distinguish the "safe" case of trying to fetch an uninitialized key
            // from other types of errors, we use PyKeyError exception for that
            match data {
                Ok(data) => Ok(PyBytes::new(data)),
                Err(StoreError { kind: StoreErrorKind::NotFound(_), .. }) => {
                    Err(PyKeyError::new_err(key))
                }
                Err(err) => Err(PyIcechunkStoreError::StoreError(err).into()),
            }
        })
    }

    fn get_partial_values<'py>(
        &'py self,
        py: Python<'py>,
        key_ranges: KeyRanges,
    ) -> PyResult<Bound<'py, PyAny>> {
        let iter = key_ranges.into_iter().map(|r| (r.0, r.1.into()));
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let partial_values_stream = store
                .get_partial_values(iter)
                .await
                .map_err(PyIcechunkStoreError::StoreError)?;

            // FIXME: this processing is hiding errors in certain keys
            let result = partial_values_stream
                .into_iter()
                // If we want to error instead of returning None we can collect into
                // a Result<Vec<_>, _> and short circuit
                .map(|x| x.map(Vec::from).ok())
                .collect::<Vec<_>>();

            Ok(result)
        })
    }

    fn exists<'py>(
        &'py self,
        py: Python<'py>,
        key: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let exists = store.exists(&key).await.map_err(PyIcechunkStoreError::from)?;
            Ok(exists)
        })
    }

    #[getter]
    fn supports_consolidated_metadata(&self) -> PyIcechunkStoreResult<bool> {
        let supports = self.0.supports_consolidated_metadata()?;
        Ok(supports)
    }

    #[getter]
    fn supports_deletes(&self) -> PyIcechunkStoreResult<bool> {
        let supports_deletes = self.0.supports_deletes()?;
        Ok(supports_deletes)
    }

    #[getter]
    fn supports_writes(&self) -> PyIcechunkStoreResult<bool> {
        let supports_writes = self.0.supports_writes()?;
        Ok(supports_writes)
    }

    fn set<'py>(
        &'py self,
        py: Python<'py>,
        key: String,
        value: PyBytes,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);

        // Most of our async functions use structured coroutines so they can be called directly from
        // the python event loop, but in this case downstream objectstore crate  calls tokio::spawn
        // when emplacing chunks into its storage backend. Calling tokio::spawn requires an active
        // tokio runtime so we use the pyo3_async_runtimes::tokio helper to do this
        // In the future this will hopefully not be necessary,
        // see this tracking issue: https://github.com/PyO3/pyo3/issues/1632
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store
                .set(&key, value.into_inner())
                .await
                .map_err(PyIcechunkStoreError::from)?;
            Ok(())
        })
    }

    fn set_if_not_exists<'py>(
        &'py self,
        py: Python<'py>,
        key: String,
        value: PyBytes,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store
                .set_if_not_exists(&key, value.into_inner())
                .await
                .map_err(PyIcechunkStoreError::from)?;
            Ok(())
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn set_virtual_ref(
        &self,
        py: Python<'_>,
        key: String,
        location: String,
        offset: ChunkOffset,
        length: ChunkLength,
        checksum: Option<ChecksumArgument>,
        validate_container: bool,
    ) -> PyIcechunkStoreResult<()> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let store = Arc::clone(&self.0);

            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let location = VirtualChunkLocation::from_url(location.as_str())
                    .map_err(PyIcechunkStoreError::from)?;
                let virtual_ref = VirtualChunkRef {
                    location,
                    offset,
                    length,
                    checksum: checksum.map(|cs| cs.into()),
                };
                store
                    .set_virtual_ref(&key, virtual_ref, validate_container)
                    .await
                    .map_err(PyIcechunkStoreError::from)?;
                Ok(())
            })
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn set_virtual_ref_async<'py>(
        &'py self,
        py: Python<'py>,
        key: String,
        location: String,
        offset: ChunkOffset,
        length: ChunkLength,
        checksum: Option<ChecksumArgument>,
        validate_container: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let location = VirtualChunkLocation::from_url(location.as_str())
                .map_err(PyIcechunkStoreError::from)?;
            let virtual_ref = VirtualChunkRef {
                location,
                offset,
                length,
                checksum: checksum.map(|cs| cs.into()),
            };
            store
                .set_virtual_ref(&key, virtual_ref, validate_container)
                .await
                .map_err(PyIcechunkStoreError::from)?;
            Ok(())
        })
    }

    fn set_virtual_refs(
        &self,
        py: Python<'_>,
        array_path: String,
        chunks: Vec<VirtualChunkSpec>,
        validate_containers: bool,
    ) -> PyIcechunkStoreResult<Option<Vec<Py<PyTuple>>>> {
        py.detach(move || {
            let store = Arc::clone(&self.0);

            let res = pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let vrefs: Vec<(ChunkIndices, VirtualChunkRef)> = chunks
                    .into_iter()
                    .map(|vcs| {
                        let checksum = vcs.checksum();
                        let index = ChunkIndices(vcs.index);
                        let location =
                            VirtualChunkLocation::from_url(vcs.location.as_str())
                                .map_err(PyIcechunkStoreError::from)?;
                        let vref = VirtualChunkRef {
                            offset: vcs.offset,
                            length: vcs.length,
                            location,
                            checksum,
                        };
                        Ok::<_, PyIcechunkStoreError>((index, vref))
                    })
                    .try_collect()?;

                let path = parse_array_path(array_path.clone())?;

                let res = store
                    .set_virtual_refs(&path, validate_containers, vrefs)
                    .await
                    .map_err(PyIcechunkStoreError::from)?;
                Ok::<_, PyIcechunkStoreError>(res)
            })?;

            match res {
                SetVirtualRefsResult::Done => Ok(None),
                SetVirtualRefsResult::FailedRefs(vec) => Python::attach(|py| {
                    let res = vec
                        .into_iter()
                        .map(|ci| PyTuple::new(py, ci.0).map(|tup| tup.unbind()))
                        .try_collect()?;

                    Ok(Some(res))
                }),
            }
        })
    }

    fn set_virtual_refs_async<'py>(
        &'py self,
        py: Python<'py>,
        array_path: String,
        chunks: Vec<VirtualChunkSpec>,
        validate_containers: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py::<_, Option<Vec<Py<PyTuple>>>>(
            py,
            async move {
                let vrefs: Vec<(ChunkIndices, VirtualChunkRef)> = chunks
                    .into_iter()
                    .map(|vcs| {
                        let checksum = vcs.checksum();
                        let index = ChunkIndices(vcs.index);
                        let location =
                            VirtualChunkLocation::from_url(vcs.location.as_str())
                                .map_err(PyIcechunkStoreError::from)?;
                        let vref = VirtualChunkRef {
                            offset: vcs.offset,
                            length: vcs.length,
                            location,
                            checksum,
                        };
                        Ok::<_, PyIcechunkStoreError>((index, vref))
                    })
                    .try_collect()?;

                let path = parse_array_path(array_path.clone())?;

                let res = store
                    .set_virtual_refs(&path, validate_containers, vrefs)
                    .await
                    .map_err(PyIcechunkStoreError::from)?;

                match res {
                    SetVirtualRefsResult::Done => Ok(None),
                    SetVirtualRefsResult::FailedRefs(vec) => Python::attach(|py| {
                        let res = vec
                            .into_iter()
                            .map(|ci| PyTuple::new(py, ci.0).map(|tup| tup.unbind()))
                            .try_collect()?;

                        Ok(Some(res))
                    }),
                }
            },
        )
    }

    fn set_native_refs_unchecked(
        &self,
        py: Python<'_>,
        array_path: String,
        chunks: Vec<NativeChunkSpec>,
    ) -> PyResult<()> {
        let store = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(set_native_refs_unchecked(store, array_path, chunks))
        })
    }

    fn set_native_refs_unchecked_async<'py>(
        &'py self,
        py: Python<'py>,
        array_path: String,
        chunks: Vec<NativeChunkSpec>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            set_native_refs_unchecked(store, array_path, chunks),
        )
    }

    /// Set virtual references from columnar data (list of locations + numpy arrays).
    ///
    /// More efficient than `set_virtual_refs` as it avoids creating per-chunk
    /// Python `VirtualChunkSpec` objects.
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (array_path, chunk_grid_shape, locations, offsets, lengths, *, validate_containers = true, arr_offset = None, checksum = None))]
    fn set_virtual_refs_arr(
        &self,
        py: Python<'_>,
        array_path: String,
        chunk_grid_shape: Vec<u32>,
        locations: &Bound<'_, PyList>,
        offsets: PyReadonlyArray1<'_, u64>,
        lengths: PyReadonlyArray1<'_, u64>,
        validate_containers: bool,
        arr_offset: Option<Vec<u32>>,
        checksum: Option<ChecksumArgument>,
    ) -> PyResult<Option<Vec<Py<PyTuple>>>> {
        let vrefs = build_vrefs_from_arrays(
            locations,
            offsets.as_slice().map_err(|e| {
                PyValueError::new_err(format!("offsets array must be contiguous: {e}"))
            })?,
            lengths.as_slice().map_err(|e| {
                PyValueError::new_err(format!("lengths array must be contiguous: {e}"))
            })?,
            &chunk_grid_shape,
            arr_offset.as_deref(),
            checksum.map(|c| c.into()),
        )?;

        let store = Arc::clone(&self.0);
        py.detach(move || {
            let res = pyo3_async_runtimes::tokio::get_runtime().block_on(
                do_set_virtual_refs(store, array_path, validate_containers, vrefs),
            )?;
            vrefs_result_to_py(res)
        })
    }

    /// Async variant of `set_virtual_refs_arr`.
    ///
    /// The vref construction still requires the GIL (to borrow strings from
    /// the Python list), but the store insertion releases it. Use
    /// `asyncio.gather()` to overlap vref building for one array with store
    /// insertion for another.
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (array_path, chunk_grid_shape, locations, offsets, lengths, *, validate_containers = true, arr_offset = None, checksum = None))]
    fn set_virtual_refs_arr_async<'py>(
        &'py self,
        py: Python<'py>,
        array_path: String,
        chunk_grid_shape: Vec<u32>,
        locations: &Bound<'_, PyList>,
        offsets: PyReadonlyArray1<'_, u64>,
        lengths: PyReadonlyArray1<'_, u64>,
        validate_containers: bool,
        arr_offset: Option<Vec<u32>>,
        checksum: Option<ChecksumArgument>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let vrefs = build_vrefs_from_arrays(
            locations,
            offsets.as_slice().map_err(|e| {
                PyValueError::new_err(format!("offsets array must be contiguous: {e}"))
            })?,
            lengths.as_slice().map_err(|e| {
                PyValueError::new_err(format!("lengths array must be contiguous: {e}"))
            })?,
            &chunk_grid_shape,
            arr_offset.as_deref(),
            checksum.map(|c| c.into()),
        )?;

        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py::<_, Option<Vec<Py<PyTuple>>>>(
            py,
            async move {
                let res =
                    do_set_virtual_refs(store, array_path, validate_containers, vrefs)
                        .await?;
                vrefs_result_to_py(res)
            },
        )
    }

    /// Async iterator yielding columnar batches of chunk references for one array.
    ///
    /// Each batch is a 6-tuple; row `i` across the columns describes one
    /// chunk (columns are aligned in lock-step):
    ///
    /// ```text
    ///   coords   : np.ndarray[uint32, (n, ndim)]  chunk grid coordinates
    ///   kinds    : np.ndarray[uint8]              values of icechunk.ChunkType
    ///                                              (native=1, virtual=2, inline=3)
    ///   paths    : list[str]                      URL (virtual) | chunk_id (IC2 native) | chunk name (IC3 native) | "" (inline)
    ///   offsets  : np.ndarray[uint64]             byte offset within the source
    ///                                              URL (virtual) or chunk file
    ///                                              (native); 0 for inline
    ///   lengths  : np.ndarray[uint64]             byte length; equals
    ///                                              len(bytes) for inline
    ///   inlined  : dict[int, bytes]               *Inline rows only*. Keyed by
    ///                                              the row index `i` in this
    ///                                              batch. Rows whose kind is
    ///                                              virtual, native, or missing
    ///                                              are NOT present in this dict.
    /// ```
    ///
    /// With `include_checksums`, each batch is an 8-tuple with two more
    /// columns, in the same row order:
    ///
    /// ```text
    ///   etag_checksum            : list[str | None]    ETag of a virtual row;
    ///                                                   None otherwise
    ///   last_updated_at_checksum : np.ndarray[uint32]  last-modified time of a
    ///                                                   virtual row, in seconds
    ///                                                   since the epoch; 0 otherwise
    /// ```
    ///
    /// A stored last-modified checksum of exactly 0 (1970-01-01) reads the
    /// same as no checksum.
    ///
    /// Native and virtual rows share the same `(path, offset, length)` shape;
    /// the only structural difference is that `paths[i]` holds a bare
    /// `chunk_id` for native rows vs a fully-resolved URL for virtual rows.
    /// Consumers can therefore treat both uniformly as virtual references
    /// after prepending a URL prefix to the `chunk_id`.
    ///
    /// Virtual locations are passed through the session's resolver before
    /// yielding — relative `vcc://name/path` forms expand to absolute URLs;
    /// absolute URLs pass through unchanged. Missing chunks are not yielded.
    fn array_chunk_iterator(
        &self,
        array_path: String,
        batch_size: u32,
        include_checksums: bool,
    ) -> PyResult<PyAsyncCloseableIterator> {
        let store = Arc::clone(&self.0);
        let res = try_stream! {
            let session_lock = store.session();
            let session = session_lock.read_owned().await;
            let path = parse_array_path(array_path).map_err(|e| {
                PyIcechunkStoreError::PyError(e)
            })?;
            let stream = session
                .array_chunk_iterator(&path)
                .await
                .map_err(PyIcechunkStoreError::SessionError)
                .chunks(batch_size as usize);

            for await infos in stream {
                let n = infos.len();
                let mut coords_flat: Vec<u32> = Vec::new();
                let mut kinds: Vec<u8> = Vec::with_capacity(n);
                let mut paths: Vec<String> = Vec::with_capacity(n);
                let mut offsets: Vec<u64> = Vec::with_capacity(n);
                let mut lengths: Vec<u64> = Vec::with_capacity(n);
                let mut inlined: Vec<(usize, Bytes)> = Vec::new();
                let checksum_rows = if include_checksums { n } else { 0 };
                let mut etags: Vec<Option<String>> = Vec::with_capacity(checksum_rows);
                let mut last_updated: Vec<u32> = Vec::with_capacity(checksum_rows);
                let mut ndim: usize = 0;

                for (i, ci_res) in infos.into_iter().enumerate() {
                    let ci = ci_res?;
                    ndim = ci.coord.0.len();
                    coords_flat.extend_from_slice(&ci.coord.0);
                    kinds.push(ChunkType::from(&ci.payload) as u8);
                    match ci.payload {
                        ChunkPayload::Virtual(VirtualChunkRef {
                            location, offset, length, checksum,
                        }) => {
                            if include_checksums {
                                let (etag, secs) = checksum_columns(checksum);
                                etags.push(etag);
                                last_updated.push(secs);
                            }
                            let url = session
                                .resolve_virtual_location(&location)
                                .map_err(|e| {
                                    PyIcechunkStoreError::SessionError(
                                        SessionError::capture(
                                            SessionErrorKind::VirtualReferenceError(e.kind),
                                        ),
                                    )
                                })?;
                            paths.push(url);
                            offsets.push(offset);
                            lengths.push(length);
                        }
                        ChunkPayload::Ref(ChunkRef { id, offset, length }) => {
                            if include_checksums {
                                etags.push(None);
                                last_updated.push(0);
                            }
                            paths.push(format!("{id}"));
                            offsets.push(offset);
                            lengths.push(length);
                        }
                        ChunkPayload::Inline(bytes) => {
                            if include_checksums {
                                etags.push(None);
                                last_updated.push(0);
                            }
                            paths.push(String::new());
                            offsets.push(0);
                            lengths.push(bytes.len() as u64);
                            inlined.push((i, bytes));
                        }
                        ChunkPayload::Native(NativeChunkRef { writer, seq, offset, length }) => {
                            if include_checksums {
                                etags.push(None);
                                last_updated.push(0);
                            }
                            paths.push(chunk_name(&writer, seq));
                            offsets.push(offset);
                            lengths.push(length);
                        }
                        other => {
                            Err(PyIcechunkStoreError::PyValueError(format!(
                                "array_chunk_iterator encountered an unsupported ChunkPayload variant: {other:?}"
                            )))?
                        }
                    }
                }

                let batch = Python::attach(|py| -> PyResult<Py<PyAny>> {
                    let coords_arr = coords_flat
                        .into_pyarray(py)
                        .reshape((n, ndim))?
                        .into_any()
                        .unbind();
                    let kinds_arr = kinds.into_pyarray(py).into_any().unbind();
                    let offsets_arr = offsets.into_pyarray(py).into_any().unbind();
                    let lengths_arr = lengths.into_pyarray(py).into_any().unbind();
                    let paths_list: Py<PyAny> =
                        PyList::new(py, paths)?.into_any().unbind();
                    let inlined_dict = PyDict::new(py);
                    for (i, b) in inlined {
                        let slice: &[u8] = b.as_ref();
                        inlined_dict.set_item(i, PyBytesType::new(py, slice))?;
                    }
                    let mut columns = vec![
                        coords_arr,
                        kinds_arr,
                        paths_list,
                        offsets_arr,
                        lengths_arr,
                        inlined_dict.into_any().unbind(),
                    ];
                    if include_checksums {
                        columns.push(PyList::new(py, etags)?.into_any().unbind());
                        columns.push(last_updated.into_pyarray(py).into_any().unbind());
                    }
                    let tup = PyTuple::new(py, columns)?;
                    Ok(tup.into_any().unbind())
                })?;

                yield batch;
            }
        };
        let prepared = Arc::new(Mutex::new(res.boxed()));
        Ok(PyAsyncCloseableIterator::new(prepared))
    }

    fn delete<'py>(
        &'py self,
        py: Python<'py>,
        key: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store.delete(&key).await.map_err(PyIcechunkStoreError::from)?;
            Ok(())
        })
    }

    fn delete_dir<'py>(
        &'py self,
        py: Python<'py>,
        prefix: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store.delete_dir(&prefix).await.map_err(PyIcechunkStoreError::from)?;
            Ok(())
        })
    }

    #[getter]
    fn supports_partial_writes(&self) -> PyIcechunkStoreResult<bool> {
        let supports_partial_writes = self.0.supports_partial_writes()?;
        Ok(supports_partial_writes)
    }

    fn set_partial_values<'py>(
        &'py self,
        py: Python<'py>,
        key_start_values: Vec<(String, ChunkOffset, PyBytes)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        // We need to get our own copy of the keys to pass to the downstream store function because that
        // function requires a Vec<&str, which we cannot borrow from when we are borrowing from the tuple
        //
        // There is a choice made here, to clone the keys. This is because the keys are small and the
        // alternative is to have to clone the bytes instead of a copy which is usually more expensive
        // depending on the size of the chunk.
        let keys =
            key_start_values.iter().map(|(key, _, _)| key.clone()).collect::<Vec<_>>();

        let store = Arc::clone(&self.0);
        // Most of our async functions use structured coroutines so they can be called directly from
        // the python event loop, but in this case downstream objectstore crate  calls tokio::spawn
        // when emplacing chunks into its storage backend. Calling tokio::spawn requires an active
        // tokio runtime so we use the pyo3_async_runtimes::tokio helper to do this
        // In the future this will hopefully not be necessary,
        // see this tracking issue: https://github.com/PyO3/pyo3/issues/1632
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mapped_to_bytes = key_start_values.into_iter().enumerate().map(
                |(i, (_key, offset, value))| {
                    (keys[i].as_str(), offset, value.into_inner())
                },
            );

            store
                .set_partial_values(mapped_to_bytes)
                .await
                .map_err(PyIcechunkStoreError::from)?;
            Ok(())
        })
    }

    #[getter]
    fn supports_listing(&self) -> PyIcechunkStoreResult<bool> {
        let supports_listing = self.0.supports_listing()?;
        Ok(supports_listing)
    }

    fn list(&self, py: Python<'_>) -> PyIcechunkStoreResult<PyAsyncCloseableIterator> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let store = Arc::clone(&self.0);

            let list = pyo3_async_runtimes::tokio::get_runtime()
                .block_on(async move { store.list().await })?
                .map_err(PyIcechunkStoreError::StoreError)
                .and_then(|s| {
                    futures::future::ready(Python::attach(|py| {
                        s.into_py_any(py).map_err(PyIcechunkStoreError::PyError)
                    }))
                })
                .err_into();

            let prepared_list = Arc::new(Mutex::new(list.boxed()));
            Ok(PyAsyncCloseableIterator::new(prepared_list))
        })
    }

    fn list_prefix(
        &self,
        py: Python<'_>,
        prefix: String,
    ) -> PyIcechunkStoreResult<PyAsyncCloseableIterator> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let store = Arc::clone(&self.0);

            let list = pyo3_async_runtimes::tokio::get_runtime()
                .block_on(async move { store.list_prefix(prefix.as_str()).await })?
                .map_err(PyIcechunkStoreError::StoreError)
                .and_then(|s| {
                    futures::future::ready(Python::attach(|py| {
                        s.into_py_any(py).map_err(PyIcechunkStoreError::PyError)
                    }))
                })
                .err_into();
            let prepared_list = Arc::new(Mutex::new(list.boxed()));
            Ok(PyAsyncCloseableIterator::new(prepared_list))
        })
    }

    fn list_dir(
        &self,
        py: Python<'_>,
        prefix: String,
    ) -> PyIcechunkStoreResult<PyAsyncCloseableIterator> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let store = Arc::clone(&self.0);

            let list = pyo3_async_runtimes::tokio::get_runtime()
                .block_on(async move { store.list_dir(prefix.as_str()).await })?
                .map_err(PyIcechunkStoreError::StoreError)
                .and_then(|s| {
                    futures::future::ready(Python::attach(|py| {
                        s.into_py_any(py).map_err(PyIcechunkStoreError::PyError)
                    }))
                })
                .err_into();
            let prepared_list = Arc::new(Mutex::new(list.boxed()));
            Ok(PyAsyncCloseableIterator::new(prepared_list))
        })
    }

    fn getsize<'py>(
        &'py self,
        py: Python<'py>,
        key: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let size = store.getsize(&key).await.map_err(PyIcechunkStoreError::from)?;
            Ok(size)
        })
    }

    fn getsize_prefix<'py>(
        &self,
        py: Python<'py>,
        prefix: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let size = store
                .getsize_prefix(prefix.as_str())
                .await
                .map_err(PyIcechunkStoreError::from)?;
            Ok(size)
        })
    }
}

/// A virtual ref's checksum as the two `array_chunk_iterator` checksum
/// columns: (`ETag` or None, last-modified seconds or 0).
fn checksum_columns(checksum: Option<Checksum>) -> (Option<String>, u32) {
    match checksum {
        Some(Checksum::ETag(ETag(etag))) => (Some(etag), 0),
        Some(Checksum::LastModified(SecondsSinceEpoch(secs))) => (None, secs),
        None => (None, 0),
    }
}
