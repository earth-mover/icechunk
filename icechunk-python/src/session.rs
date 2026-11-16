use std::{borrow::Cow, ops::Deref as _, sync::Arc};

use arrow_array::{
    ArrayReader as _, ArrayRef, ffi_stream::ArrayStreamReader, new_null_array,
};
use async_stream::try_stream;
use futures::{StreamExt as _, TryStreamExt as _};
use icechunk::{
    Store,
    format::{
        ChunkIndices, IcechunkFormatErrorKind, Path,
        manifest::{ChunkPayload, ChunkRef, NativeChunkRef, VirtualChunkRef},
        v3::{
            V3Error,
            ids::{IndexId, chunk_name},
            page::TreeRootData,
        },
    },
    ic3::{
        index::IndexDefinition,
        query::{FilterMode, QueryExpr, QueryOutput, QueryResult},
        snapshot::SnapshotV3,
    },
    session::{
        ReindexMapping, ReindexOperationResult, Session, SessionError, SessionErrorKind,
        SessionMode,
    },
    store::{StoreError, StoreErrorKind},
};
use pyo3::{
    IntoPyObjectExt as _,
    exceptions::PyValueError,
    prelude::*,
    types::{PyBytes, PyCapsule, PyDict, PyFunction, PyList, PyType},
};
use tokio::sync::{Mutex, RwLock};

use crate::{
    config::PyRepositoryConfig,
    conflicts::PyConflictSolver,
    display::{PyRepr, ReprMode, py_bool},
    errors::{PyIcechunkStoreError, PyIcechunkStoreResult},
    index_table::PyIndexTable,
    repository::{PyDiff, PySnapshotProperties},
    store::{PyStore, parse_array_path},
    streams::PyAsyncCloseableIterator,
};

#[pyclass]
#[derive(Clone, Debug)]
pub struct PySession(pub Arc<RwLock<Session>>);

#[pyclass(eq, eq_int, rename_all = "snake_case")]
#[derive(Debug, PartialEq)]
pub enum ChunkType {
    Uninitialized = 0,
    Native = 1,
    Virtual = 2,
    Inline = 3,
}

impl From<&ChunkPayload> for ChunkType {
    fn from(payload: &ChunkPayload) -> Self {
        match payload {
            ChunkPayload::Inline(_) => ChunkType::Inline,
            ChunkPayload::Virtual(_) => ChunkType::Virtual,
            ChunkPayload::Ref(_) | ChunkPayload::Native(_) => ChunkType::Native,
            // ChunkPayload is non_exhaustive; unknown future variants are
            // classified as Uninitialized for now.
            _ => ChunkType::Uninitialized,
        }
    }
}

/// The mode of a session, determining what operations are allowed.
#[pyclass(name = "SessionMode", module = "icechunk", eq, rename_all = "snake_case")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PySessionMode {
    Readonly,
    Writable,
    Rearrange,
}

impl From<SessionMode> for PySessionMode {
    fn from(mode: SessionMode) -> Self {
        match mode {
            SessionMode::Readonly => PySessionMode::Readonly,
            SessionMode::Writable => PySessionMode::Writable,
            SessionMode::Rearrange => PySessionMode::Rearrange,
        }
    }
}

impl PyRepr for PySession {
    const EXECUTABLE: bool = false;

    fn cls_name() -> &'static str {
        "icechunk.session.Session"
    }

    fn fields(&self, _mode: ReprMode) -> Vec<(&str, String)> {
        let session = self.0.blocking_read();
        let mut fields = vec![
            ("read_only", py_bool(session.read_only())),
            ("snapshot_id", session.snapshot_id().to_string()),
        ];
        // Only show branch and uncommitted changes for writable sessions
        if !session.read_only() {
            let branch = session
                .branch()
                .map(|b| b.to_string())
                .unwrap_or_else(|| "None".to_string());
            fields.push(("branch", branch));
            fields.push((
                "has_uncommitted_changes",
                py_bool(session.has_uncommitted_changes()),
            ));
        }
        fields
    }
}

#[pymethods]
/// Most functions in this class block, so they need to `detach` so other
/// python threads can make progress
impl PySession {
    pub(crate) fn __repr__(&self) -> String {
        <Self as PyRepr>::__repr__(self)
    }

    pub(crate) fn __str__(&self) -> String {
        <Self as PyRepr>::__str__(self)
    }

    pub(crate) fn _repr_html_(&self) -> String {
        <Self as PyRepr>::_repr_html_(self)
    }

    #[classmethod]
    fn from_bytes(
        _cls: Bound<'_, PyType>,
        py: Python<'_>,
        bytes: Vec<u8>,
    ) -> PyResult<Self> {
        // This is a compute intensive task, we need to release the Gil
        py.detach(move || {
            let session = Session::from_bytes(&bytes)
                .map_err(PyIcechunkStoreError::SessionError)?;
            Ok(Self(Arc::new(RwLock::new(session))))
        })
    }

    fn __eq__(&self, other: &PySession) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn as_bytes(&self, py: Python<'_>) -> PyIcechunkStoreResult<Cow<'_, [u8]>> {
        // This is a compute intensive task, we need to release the Gil
        py.detach(move || {
            let bytes =
                self.0.blocking_read().as_bytes().map_err(PyIcechunkStoreError::from)?;
            Ok(Cow::Owned(bytes))
        })
    }

    fn fork(&self, py: Python<'_>) -> PyResult<Self> {
        py.detach(move || {
            // the fork's snapshot can give ids to this session's new nodes
            let mut session = self.0.blocking_write();
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let forked =
                    session.fork().await.map_err(PyIcechunkStoreError::SessionError)?;
                Ok(Self(Arc::new(RwLock::new(forked))))
            })
        })
    }

    #[getter]
    pub fn read_only(&self, py: Python<'_>) -> bool {
        // This is blocking function, we need to release the Gil
        py.detach(move || self.0.blocking_read().read_only())
    }

    #[getter]
    pub fn is_fork(&self, py: Python<'_>) -> bool {
        py.detach(move || self.0.blocking_read().is_fork())
    }

    #[getter]
    pub fn mode(&self, py: Python<'_>) -> PySessionMode {
        // This is blocking function, we need to release the Gil
        py.detach(move || self.0.blocking_read().mode().into())
    }

    #[getter]
    pub fn snapshot_id(&self, py: Python<'_>) -> String {
        // This is blocking function, we need to release the Gil
        py.detach(move || self.0.blocking_read().snapshot_id().to_string())
    }

    #[getter]
    pub fn branch(&self, py: Python<'_>) -> Option<String> {
        // This is blocking function, we need to release the Gil
        py.detach(move || self.0.blocking_read().branch().map(|b| b.to_string()))
    }

    #[getter]
    pub fn has_uncommitted_changes(&self, py: Python<'_>) -> bool {
        // This is blocking function, we need to release the Gil
        py.detach(move || self.0.blocking_read().has_uncommitted_changes())
    }

    pub fn status(&self, py: Python<'_>) -> PyResult<PyDiff> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let session = self.0.blocking_read();

            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let res =
                    session.status().await.map_err(PyIcechunkStoreError::SessionError)?;
                Ok(res.into())
            })
        })
    }

    pub fn discard_changes(&self, py: Python<'_>) -> PyResult<()> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            self.0
                .blocking_write()
                .discard_changes()
                .map_err(PyIcechunkStoreError::SessionError)
        })?;
        Ok(())
    }

    pub fn move_node(
        &self,
        py: Python<'_>,
        from_path: String,
        to_path: String,
    ) -> PyResult<()> {
        let from = Path::new(from_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        let to = Path::new(to_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let mut session = self.0.write().await;
                session
                    .move_node(from, to)
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)
            })
        })?;
        Ok(())
    }

    pub fn move_node_async<'py>(
        &'py self,
        py: Python<'py>,
        from_path: String,
        to_path: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let from = Path::new(from_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        let to = Path::new(to_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut session = session.write().await;
            session
                .move_node(from, to)
                .await
                .map_err(PyIcechunkStoreError::SessionError)?;
            Ok(())
        })
    }

    /// Return the node ID for the node at the given path.
    pub fn get_node_id(&self, py: Python<'_>, path: String) -> PyResult<String> {
        let path = Path::new(path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let session = self.0.read().await;
                let node = session
                    .get_node(&path)
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(node.id.to_display_string())
            })
        })
    }

    /// Return the node ID for the node at the given path.
    pub fn get_node_id_async<'py>(
        &'py self,
        py: Python<'py>,
        path: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let path = Path::new(path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let session = session.read().await;
            let node = session
                .get_node(&path)
                .await
                .map_err(PyIcechunkStoreError::SessionError)?;
            Ok(node.id.to_display_string())
        })
    }

    #[pyo3(signature = (array_path, forward, backward=None))]
    pub fn reindex_array<'py>(
        &mut self,
        py: Python<'py>,
        array_path: String,
        forward: Bound<'py, PyFunction>,
        backward: Option<Bound<'py, PyFunction>>,
        //TODO: add a backwards shift as an option
    ) -> PyResult<()> {
        let array_path = Path::new(array_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        fn make_py_reindex_closure<'py>(
            py: Python<'py>,
            func: Bound<'py, PyFunction>,
        ) -> Box<dyn Fn(&ChunkIndices) -> ReindexOperationResult + 'py> {
            Box::new(move |idx: &ChunkIndices| {
                let python_index = idx.0.clone().into_pyobject(py).map_err(|e| {
                    SessionError::capture(SessionErrorKind::Other(Box::new(e)))
                })?;
                let new_index = func.call1((python_index,)).map_err(|e| {
                    SessionError::capture(SessionErrorKind::Other(Box::new(e)))
                })?;
                if new_index.is_none() {
                    Ok(None)
                } else {
                    let new_index: Vec<u32> = new_index.extract().map_err(|e| {
                        SessionError::capture(SessionErrorKind::Other(Box::new(e)))
                    })?;
                    Ok(Some(ChunkIndices(new_index)))
                }
            })
        }

        let forward = make_py_reindex_closure(py, forward);
        let mapping = match backward {
            Some(backward) => ReindexMapping::ForwardBackward {
                forward,
                backward: make_py_reindex_closure(py, backward),
            },
            None => ReindexMapping::ForwardOnly(forward),
        };
        // TODO: detach
        pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
            let mut session = self.0.write().await;
            session
                .reindex_array(&array_path, mapping)
                .await
                .map_err(PyIcechunkStoreError::SessionError)?;
            Ok(())
        })
    }

    pub fn shift_array(
        &mut self,
        array_path: String,
        chunk_offset: Vec<i64>,
    ) -> PyResult<()> {
        let array_path = Path::new(array_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;

        // TODO: detach
        pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
            let mut session = self.0.write().await;
            session
                .shift_array(&array_path, chunk_offset.as_slice())
                .await
                .map_err(PyIcechunkStoreError::SessionError)?;
            Ok(())
        })
    }

    #[getter]
    pub fn store(&self, py: Python<'_>) -> PyResult<PyStore> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let session = self.0.blocking_read();
            let conc = session.config().get_partial_values_concurrency();
            let store = Store::from_session_and_config(Arc::clone(&self.0), conc);

            let store = Arc::new(store);
            Ok(PyStore(store))
        })
    }

    #[getter]
    pub fn config(&self, py: Python<'_>) -> PyResult<PyRepositoryConfig> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let session = self.0.blocking_read();
            let config = session.config().clone().into();
            Ok(config)
        })
    }

    pub fn all_virtual_chunk_locations(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let session = self.0.blocking_read();

            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let res = session
                    .all_virtual_chunk_locations()
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?
                    .try_collect()
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;

                Ok(res)
            })
        })
    }

    pub fn all_virtual_chunk_locations_async<'py>(
        &'py self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py::<_, Vec<String>>(py, async move {
            let session = session.read().await;
            let res = session
                .all_virtual_chunk_locations()
                .await
                .map_err(PyIcechunkStoreError::SessionError)?
                .try_collect()
                .await
                .map_err(PyIcechunkStoreError::SessionError)?;

            Ok(res)
        })
    }

    /// Return vectors of coordinates, up to `batch_size` in length.
    ///
    /// We batch the results to make it faster.
    pub fn chunk_coordinates(
        &self,
        array_path: String,
        batch_size: u32,
    ) -> PyResult<PyAsyncCloseableIterator> {
        // This is blocking function, we need to release the Gil
        let session = Arc::clone(&self.0);
        let res = try_stream! {
            let session = session.read_owned().await;
            let array_path = array_path.try_into().map_err(|e| PyIcechunkStoreError::PyValueError(format!("Invalid path: {e}")))?;

            let stream = session
                .chunk_coordinates(&array_path)
                .await
                .map_err(PyIcechunkStoreError::SessionError)?
                .map_err(PyIcechunkStoreError::SessionError)
                .chunks(batch_size as usize);

            for await coords_vec in stream {
                let vec = coords_vec
                    .into_iter()
                    .map(|maybe_coord| {
                        maybe_coord.and_then(|coord| {
                            Python::attach(|py| {
                                coord.0.into_pyobject(py)
                                    .map(|obj| obj.unbind())
                                    .map_err(PyIcechunkStoreError::PyError)
                            })
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;

                let vec = Python::attach(|py| {
                    vec.into_pyobject(py)
                        .map(|obj| obj.unbind())
                        .map_err(PyIcechunkStoreError::PyError)
                })?;
                yield vec
            }
        };

        let prepared_list = Arc::new(Mutex::new(res.boxed()));
        Ok(PyAsyncCloseableIterator::new(prepared_list))
    }

    pub fn chunk_type(
        &self,
        array_path: String,
        coords: Vec<u32>,
    ) -> PyResult<ChunkType> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::get_runtime()
            .block_on(Self::chunk_type_inner(session, array_path, coords))
    }

    pub fn chunk_type_async<'py>(
        &'py self,
        py: Python<'py>,
        array_path: String,
        coords: Vec<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py::<_, ChunkType>(
            py,
            Self::chunk_type_inner(session, array_path, coords),
        )
    }

    pub fn merge(&self, other: &PySession, py: Python<'_>) -> PyResult<()> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            // TODO: bad clone
            let other = other.0.blocking_read().deref().clone();

            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                self.0
                    .write()
                    .await
                    .merge(other)
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(())
            })
        })
    }

    pub fn merge_async<'py>(
        &'py self,
        other: &PySession,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        let other = Arc::clone(&other.0);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut session = session.write().await;
            let other = other.read().await.deref().clone();
            session.merge(other).await.map_err(PyIcechunkStoreError::SessionError)?;
            Ok(())
        })
    }

    #[pyo3(signature = (message, metadata=None, rebase_with=None, rebase_tries=1_000, allow_empty=false))]
    pub fn commit(
        &self,
        py: Python<'_>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
        rebase_with: Option<PyConflictSolver>,
        rebase_tries: Option<u16>,
        allow_empty: bool,
    ) -> PyResult<String> {
        let metadata = metadata.map(|m| m.into());
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let mut session = self.0.write().await;
                let snapshot_id = if let Some(solver) = &rebase_with {
                    let mut builder = session
                        .commit(message)
                        .allow_empty(allow_empty)
                        .rebase(solver.as_ref(), rebase_tries.unwrap_or(1_000));
                    if let Some(props) = metadata {
                        builder = builder.properties(props);
                    }
                    builder.execute().await
                } else {
                    let mut builder = session.commit(message).allow_empty(allow_empty);
                    if let Some(props) = metadata {
                        builder = builder.properties(props);
                    }
                    builder.execute().await
                }
                .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(snapshot_id.to_string())
            })
        })
    }

    #[pyo3(signature = (message, metadata=None, rebase_with=None, rebase_tries=1_000, allow_empty=false))]
    pub fn commit_async<'py>(
        &'py self,
        py: Python<'py>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
        rebase_with: Option<PyConflictSolver>,
        rebase_tries: Option<u16>,
        allow_empty: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        let message = message.to_owned();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let metadata = metadata.map(|m| m.into());
            let mut session = session.write().await;
            let snapshot_id = if let Some(solver) = &rebase_with {
                let mut builder = session
                    .commit(&message)
                    .allow_empty(allow_empty)
                    .rebase(solver.as_ref(), rebase_tries.unwrap_or(1_000));
                if let Some(props) = metadata {
                    builder = builder.properties(props);
                }
                builder.execute().await
            } else {
                let mut builder = session.commit(&message).allow_empty(allow_empty);
                if let Some(props) = metadata {
                    builder = builder.properties(props);
                }
                builder.execute().await
            }
            .map_err(PyIcechunkStoreError::SessionError)?;
            Ok(snapshot_id.to_string())
        })
    }

    #[pyo3(signature = (message, metadata=None, allow_empty=false))]
    pub fn amend(
        &self,
        py: Python<'_>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
        allow_empty: bool,
    ) -> PyResult<String> {
        let metadata = metadata.map(|m| m.into());
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let mut session = self.0.write().await;
                let mut builder =
                    session.commit(message).amend().allow_empty(allow_empty);
                if let Some(props) = metadata {
                    builder = builder.properties(props);
                }
                let snapshot_id = builder
                    .execute()
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(snapshot_id.to_string())
            })
        })
    }

    #[pyo3(signature = (message, metadata=None, allow_empty=false))]
    pub fn amend_async<'py>(
        &'py self,
        py: Python<'py>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
        allow_empty: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        let message = message.to_owned();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let metadata = metadata.map(|m| m.into());
            let mut session = session.write().await;
            let mut builder = session.commit(&message).amend().allow_empty(allow_empty);
            if let Some(props) = metadata {
                builder = builder.properties(props);
            }
            let snapshot_id =
                builder.execute().await.map_err(PyIcechunkStoreError::SessionError)?;
            Ok(snapshot_id.to_string())
        })
    }

    #[pyo3(signature = (message, metadata=None))]
    pub fn flush(
        &self,
        py: Python<'_>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
    ) -> PyResult<String> {
        let metadata = metadata.map(|m| m.into());
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let mut session = self.0.write().await;
                let mut builder = session.commit(message).anonymous();
                if let Some(props) = metadata {
                    builder = builder.properties(props);
                }
                let snapshot_id = builder
                    .execute()
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(snapshot_id.to_string())
            })
        })
    }

    pub fn flush_async<'py>(
        &'py self,
        py: Python<'py>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        let message = message.to_owned();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let metadata = metadata.map(|m| m.into());
            let mut session = session.write().await;
            let mut builder = session.commit(&message).anonymous();
            if let Some(props) = metadata {
                builder = builder.properties(props);
            }
            let snapshot_id =
                builder.execute().await.map_err(PyIcechunkStoreError::SessionError)?;
            Ok(snapshot_id.to_string())
        })
    }

    pub fn rebase(&self, solver: PyConflictSolver, py: Python<'_>) -> PyResult<()> {
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            let solver = solver.as_ref();
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                self.0
                    .write()
                    .await
                    .rebase(solver)
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(())
            })
        })
    }

    pub fn rebase_async<'py>(
        &'py self,
        py: Python<'py>,
        solver: PyConflictSolver,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut session = session.write().await;
            let solver = solver.as_ref();
            session.rebase(solver).await.map_err(PyIcechunkStoreError::SessionError)?;
            Ok(())
        })
    }

    pub fn create_index(&self, py: Python<'_>, definition_json: String) -> PyResult<()> {
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::create_index_inner(session, definition_json))
        })
    }

    pub fn create_index_async<'py>(
        &'py self,
        py: Python<'py>,
        definition_json: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            Self::create_index_inner(session, definition_json),
        )
    }

    pub fn drop_index(&self, py: Python<'_>, name: String) -> PyResult<()> {
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::drop_index_inner(session, name))
        })
    }

    pub fn drop_index_async<'py>(
        &'py self,
        py: Python<'py>,
        name: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            Self::drop_index_inner(session, name),
        )
    }

    pub fn rename_index(&self, py: Python<'_>, old: String, new: String) -> PyResult<()> {
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::rename_index_inner(session, old, new))
        })
    }

    pub fn rename_index_async<'py>(
        &'py self,
        py: Python<'py>,
        old: String,
        new: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            Self::rename_index_inner(session, old, new),
        )
    }

    pub fn list_indexes(&self, py: Python<'_>) -> PyResult<Vec<(String, String)>> {
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::list_indexes_inner(session))
        })
    }

    pub fn list_indexes_async<'py>(
        &'py self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, Self::list_indexes_inner(session))
    }

    /// A literal `{"arrow": i}` in `query_json` is `literals[i]`, an object with
    /// `__arrow_c_stream__`.
    #[pyo3(signature = (query_json, literals, output, limit=None))]
    pub fn query(
        &self,
        py: Python<'_>,
        query_json: String,
        literals: Vec<Bound<'_, PyAny>>,
        output: &str,
        limit: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let output = parse_query_output(output)?;
        let literals = import_literals(&literals)?;
        let session = Arc::clone(&self.0);
        let res = py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::query_inner(session, query_json, literals, output, limit))
        })?;
        query_result_to_py(py, res)
    }

    #[pyo3(signature = (query_json, literals, output, limit=None))]
    pub fn query_async<'py>(
        &'py self,
        py: Python<'py>,
        query_json: String,
        literals: Vec<Bound<'py, PyAny>>,
        output: &str,
        limit: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let output = parse_query_output(output)?;
        let literals = import_literals(&literals)?;
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let res =
                Self::query_inner(session, query_json, literals, output, limit).await?;
            Python::attach(|py| query_result_to_py(py, res))
        })
    }

    /// `where_json` keeps the rows it matches, within the bounds; its literals are as
    /// in `query`. `superset` makes a leaf that doesn't apply "all rows", not an error.
    #[pyo3(signature = (name, lo_json, hi_json, where_json=None, literals=Vec::new(), superset=false))]
    #[expect(clippy::too_many_arguments)]
    pub fn index_table(
        &self,
        py: Python<'_>,
        name: String,
        lo_json: Option<String>,
        hi_json: Option<String>,
        where_json: Option<String>,
        literals: Vec<Bound<'_, PyAny>>,
        superset: bool,
    ) -> PyResult<PyIndexTable> {
        let filter = table_filter(where_json, &literals, superset)?;
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(Self::index_table_inner(
                session, name, lo_json, hi_json, filter,
            ))
        })
    }

    /// The bounds are JSON stored index values. `None` is unbounded.
    pub fn index_table_bounded(
        &self,
        py: Python<'_>,
        name: String,
        lo_json: Option<String>,
        lo_inclusive: bool,
        hi_json: Option<String>,
        hi_inclusive: bool,
    ) -> PyResult<PyIndexTable> {
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(
                Self::index_table_bounded_inner(
                    session,
                    name,
                    (lo_json, lo_inclusive),
                    (hi_json, hi_inclusive),
                ),
            )
        })
    }

    #[pyo3(signature = (name, lo_json, hi_json, where_json=None, literals=Vec::new(), superset=false))]
    #[expect(clippy::too_many_arguments)]
    pub fn index_table_async<'py>(
        &'py self,
        py: Python<'py>,
        name: String,
        lo_json: Option<String>,
        hi_json: Option<String>,
        where_json: Option<String>,
        literals: Vec<Bound<'py, PyAny>>,
        superset: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let filter = table_filter(where_json, &literals, superset)?;
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            Self::index_table_inner(session, name, lo_json, hi_json, filter),
        )
    }

    pub fn index_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let session = Arc::clone(&self.0);
        let snap = py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::snapshot_v3_inner(session))
        })?;
        index_stats_to_py(py, &snap)
    }

    pub fn index_stats_async<'py>(
        &'py self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let snap = Self::snapshot_v3_inner(session).await?;
            Python::attach(|py| index_stats_to_py(py, &snap))
        })
    }

    pub fn resolve_chunk_refs(
        &self,
        py: Python<'_>,
        array_path: String,
        coords: Vec<Vec<u32>>,
    ) -> PyResult<Py<PyAny>> {
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::resolve_chunk_refs_inner(session, array_path, coords))
        })
    }

    pub fn resolve_chunk_refs_async<'py>(
        &'py self,
        py: Python<'py>,
        array_path: String,
        coords: Vec<Vec<u32>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            Self::resolve_chunk_refs_inner(session, array_path, coords),
        )
    }
}

fn json_bound(
    v: Option<&serde_json::Value>,
    inclusive: bool,
) -> std::ops::Bound<&serde_json::Value> {
    match v {
        None => std::ops::Bound::Unbounded,
        Some(v) if inclusive => std::ops::Bound::Included(v),
        Some(v) => std::ops::Bound::Excluded(v),
    }
}

/// A table filter: `where` JSON, its Arrow literals, and the mode.
type TableFilter = (String, Vec<ArrayRef>, FilterMode);

fn table_filter(
    where_json: Option<String>,
    literals: &[Bound<'_, PyAny>],
    superset: bool,
) -> PyResult<Option<TableFilter>> {
    let mode = if superset { FilterMode::Superset } else { FilterMode::Exact };
    where_json.map(|w| Ok((w, import_literals(literals)?, mode))).transpose()
}

fn import_literals(literals: &[Bound<'_, PyAny>]) -> PyResult<Vec<ArrayRef>> {
    literals.iter().map(import_literal).collect()
}

/// The array of an object with `__arrow_c_stream__`. Chunks with more or less than one
/// row in total give a null array of that length: it is not applicable, as a concat is.
fn import_literal(obj: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let capsule = obj.call_method0("__arrow_c_stream__")?.cast_into::<PyCapsule>()?;
    let stream = capsule.pointer_checked(Some(c"arrow_array_stream"))?;
    // SAFETY: the capsule name gives the type; `from_raw` moves the stream out and
    // leaves a released one for the capsule destructor.
    #[expect(unsafe_code)]
    let reader = unsafe { ArrayStreamReader::from_raw(stream.cast().as_ptr()) }
        .map_err(|e| PyValueError::new_err(format!("Arrow literal: {e}")))?;
    let data_type = reader.field().data_type().clone();
    let chunks = reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| PyValueError::new_err(format!("Arrow literal: {e}")))?;
    let len: usize = chunks.iter().map(|a| a.len()).sum();
    match chunks.into_iter().find(|a| !a.is_empty()) {
        Some(one) if len == 1 => Ok(one),
        _ => Ok(new_null_array(&data_type, len)),
    }
}

fn parse_json(
    what: &str,
    json: Option<String>,
) -> Result<Option<serde_json::Value>, PyIcechunkStoreError> {
    json.map(|j| serde_json::from_str(&j)).transpose().map_err(|e| invalid_json(what, e))
}

fn invalid_json(what: &str, e: serde_json::Error) -> PyIcechunkStoreError {
    PyIcechunkStoreError::SessionError(SessionError::capture(
        SessionErrorKind::FormatError(IcechunkFormatErrorKind::V3(V3Error::Invalid(
            format!("{what}: {e}"),
        ))),
    ))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn query_result_to_py(py: Python<'_>, res: QueryResult) -> PyResult<Py<PyAny>> {
    match res {
        QueryResult::Count(n) => n.into_py_any(py),
        QueryResult::Paths(paths) => {
            paths.into_iter().map(|p| p.to_string()).collect::<Vec<_>>().into_py_any(py)
        }
        QueryResult::Records(records) => {
            let list = PyList::empty(py);
            for (path, doc) in records {
                list.append((path.to_string(), PyBytes::new(py, &doc)))?;
            }
            Ok(list.into_any().unbind())
        }
    }
}

fn tree_stats<'py>(py: Python<'py>, t: &TreeRootData) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("entries", t.entry_count)?;
    d.set_item("height", t.height)?;
    d.set_item("objects", t.object_count)?;
    d.set_item("stored_bytes", t.stored_bytes)?;
    Ok(d)
}

fn index_stats_to_py(py: Python<'_>, snap: &SnapshotV3) -> PyResult<Py<PyAny>> {
    let data = &snap.data;
    let name_of = |id: &IndexId| {
        data.indexes.iter().find(|(d, _)| d.id == *id).map(|(d, _)| d.name.clone())
    };
    let indexes = PyList::empty(py);
    for (def, tree) in &data.indexes {
        let d = tree_stats(py, tree)?;
        d.set_item("name", &def.name)?;
        d.set_item("id", hex(&def.id.0))?;
        let vt = serde_json::to_value(def.value_type)
            .map_err(|e| invalid_json("value type", e))?;
        d.set_item("value_type", vt.as_str().unwrap_or_default())?;
        indexes.append(d)?;
    }
    let deltas = PyList::empty(py);
    for delta in &data.deltas {
        let parts = PyList::empty(py);
        for part in &delta.parts {
            let p = tree_stats(py, &part.tree)?;
            p.set_item("index", name_of(&part.index))?;
            p.set_item("index_id", hex(&part.index.0))?;
            p.set_item("puts", part.puts)?;
            p.set_item("tombstones", part.tombstones)?;
            parts.append(p)?;
        }
        let d = PyDict::new(py);
        d.set_item("id", delta.id.to_string())?;
        d.set_item("tier", delta.tier)?;
        d.set_item("parts", parts)?;
        deltas.append(d)?;
    }
    let out = PyDict::new(py);
    out.set_item("indexes", indexes)?;
    out.set_item("deltas", deltas)?;
    Ok(out.into_any().unbind())
}

/// One dict per ref, `None` for a missing chunk; virtual locations go through the
/// session's resolver.
fn chunk_refs_to_py(
    py: Python<'_>,
    session: &Session,
    refs: Vec<Option<ChunkPayload>>,
) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for r in refs {
        let Some(payload) = r else {
            list.append(py.None())?;
            continue;
        };
        let d = PyDict::new(py);
        match payload {
            ChunkPayload::Native(NativeChunkRef { writer, seq, offset, length }) => {
                d.set_item("kind", "native")?;
                d.set_item("writer", hex(&writer.0))?;
                d.set_item("seq", seq)?;
                d.set_item("chunk_name", chunk_name(&writer, seq))?;
                d.set_item("offset", offset)?;
                d.set_item("length", length)?;
            }
            ChunkPayload::Ref(ChunkRef { id, offset, length }) => {
                d.set_item("kind", "native")?;
                d.set_item("chunk_id", id.to_string())?;
                d.set_item("offset", offset)?;
                d.set_item("length", length)?;
            }
            ChunkPayload::Virtual(VirtualChunkRef {
                location, offset, length, ..
            }) => {
                let url = session.resolve_virtual_location(&location).map_err(|e| {
                    PyIcechunkStoreError::SessionError(SessionError::capture(
                        SessionErrorKind::VirtualReferenceError(e.kind),
                    ))
                })?;
                d.set_item("kind", "virtual")?;
                d.set_item("url", url)?;
                d.set_item("offset", offset)?;
                d.set_item("length", length)?;
            }
            ChunkPayload::Inline(bytes) => {
                d.set_item("kind", "inline")?;
                d.set_item("length", bytes.len())?;
            }
            other => {
                return Err(PyIcechunkStoreError::PyValueError(format!(
                    "unsupported chunk payload: {other:?}"
                ))
                .into());
            }
        }
        list.append(d)?;
    }
    Ok(list.into_any().unbind())
}

fn parse_query_output(output: &str) -> PyResult<QueryOutput> {
    match output {
        "count" => Ok(QueryOutput::Count),
        "paths" => Ok(QueryOutput::Paths),
        "records" => Ok(QueryOutput::Records),
        other => Err(PyIcechunkStoreError::PyValueError(format!(
            "output must be \"paths\", \"count\" or \"records\", not {other:?}"
        ))
        .into()),
    }
}

impl PySession {
    async fn create_index_inner(
        session: Arc<RwLock<Session>>,
        definition_json: String,
    ) -> PyResult<()> {
        let def: IndexDefinition = serde_json::from_str(&definition_json)
            .map_err(|e| invalid_json("index definition", e))?;
        session
            .write()
            .await
            .create_index(def)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        Ok(())
    }

    async fn drop_index_inner(
        session: Arc<RwLock<Session>>,
        name: String,
    ) -> PyResult<()> {
        session
            .write()
            .await
            .drop_index(&name)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        Ok(())
    }

    async fn rename_index_inner(
        session: Arc<RwLock<Session>>,
        old: String,
        new: String,
    ) -> PyResult<()> {
        session
            .write()
            .await
            .rename_index(&old, &new)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        Ok(())
    }

    /// `(id as hex, definition JSON)` per index, in id order.
    async fn list_indexes_inner(
        session: Arc<RwLock<Session>>,
    ) -> PyResult<Vec<(String, String)>> {
        let defs = session
            .read()
            .await
            .list_indexes()
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        defs.into_iter()
            .map(|(id, def)| {
                let json = serde_json::to_string(&def)
                    .map_err(|e| invalid_json("index definition", e))?;
                Ok((hex(&id.0), json))
            })
            .collect()
    }

    async fn query_inner(
        session: Arc<RwLock<Session>>,
        query_json: String,
        literals: Vec<ArrayRef>,
        output: QueryOutput,
        limit: Option<u64>,
    ) -> PyResult<QueryResult> {
        let expr: QueryExpr =
            serde_json::from_str(&query_json).map_err(|e| invalid_json("query", e))?;
        Ok(session
            .read()
            .await
            .query_with_literals(&expr, &literals, output, limit)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?)
    }

    async fn index_table_inner(
        session: Arc<RwLock<Session>>,
        name: String,
        lo_json: Option<String>,
        hi_json: Option<String>,
        filter: Option<TableFilter>,
    ) -> PyResult<PyIndexTable> {
        let lo = parse_json("lower bound", lo_json)?;
        let hi = parse_json("upper bound", hi_json)?;
        let session = session.read().await;
        let source = match filter {
            None => session.index_table_source(&name, lo.as_ref(), hi.as_ref()).await,
            Some((where_json, literals, mode)) => {
                let expr: QueryExpr = serde_json::from_str(&where_json)
                    .map_err(|e| invalid_json("where", e))?;
                let expr = if lo.is_none() && hi.is_none() {
                    expr
                } else {
                    let bounds = QueryExpr::Range {
                        index: name.clone(),
                        lo,
                        hi,
                        lo_inclusive: true,
                        hi_inclusive: false,
                    };
                    QueryExpr::And(vec![bounds, expr])
                };
                session.index_table_where(&name, &expr, &literals, mode).await
            }
        }
        .map_err(PyIcechunkStoreError::SessionError)?;
        Ok(PyIndexTable(source))
    }

    async fn index_table_bounded_inner(
        session: Arc<RwLock<Session>>,
        name: String,
        (lo_json, lo_inclusive): (Option<String>, bool),
        (hi_json, hi_inclusive): (Option<String>, bool),
    ) -> PyResult<PyIndexTable> {
        let lo = parse_json("lower bound", lo_json)?;
        let hi = parse_json("upper bound", hi_json)?;
        let source = session
            .read()
            .await
            .index_table_source_raw(
                &name,
                json_bound(lo.as_ref(), lo_inclusive),
                json_bound(hi.as_ref(), hi_inclusive),
            )
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        Ok(PyIndexTable(source))
    }

    async fn snapshot_v3_inner(
        session: Arc<RwLock<Session>>,
    ) -> PyResult<Arc<SnapshotV3>> {
        Ok(session
            .read()
            .await
            .snapshot_v3()
            .await
            .map_err(PyIcechunkStoreError::SessionError)?)
    }

    async fn resolve_chunk_refs_inner(
        session: Arc<RwLock<Session>>,
        array_path: String,
        coords: Vec<Vec<u32>>,
    ) -> PyResult<Py<PyAny>> {
        let path = parse_array_path(array_path)?;
        let coords: Vec<ChunkIndices> = coords.into_iter().map(ChunkIndices).collect();
        let session = session.read().await;
        let refs = session
            .get_chunk_refs(&path, &coords)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        Python::attach(|py| chunk_refs_to_py(py, &session, refs))
    }

    async fn chunk_type_inner(
        session: Arc<RwLock<Session>>,
        array_path: String,
        coords: Vec<u32>,
    ) -> PyResult<ChunkType> {
        let session = session.read().await;
        let array_path = Path::new(array_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        let res = session
            .get_chunk_ref(&array_path, &ChunkIndices(coords))
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;

        Ok(res.as_ref().map(ChunkType::from).unwrap_or(ChunkType::Uninitialized))
    }
}
