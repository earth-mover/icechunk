use std::{borrow::Cow, ops::Deref as _, sync::Arc};

use async_stream::try_stream;
use futures::{StreamExt as _, TryStreamExt as _};
use icechunk::{
    Storage, Store,
    format::{ChunkIndices, Path, manifest::ChunkPayload},
    session::{
        ReindexMapping, ReindexOperationResult, Session, SessionError, SessionErrorKind,
        SessionMode,
    },
    store::{StoreError, StoreErrorKind},
};
use pyo3::{
    prelude::*,
    types::{PyFunction, PyType},
};
use tokio::sync::{Mutex, RwLock};

use crate::{
    config::PyRepositoryConfig,
    conflicts::PyConflictSolver,
    display::{PyRepr, ReprMode, py_bool},
    errors::{PyIcechunkStoreError, PyIcechunkStoreResult},
    repository::{PyDiff, PySnapshotProperties},
    store::PyStore,
    streams::PyAsyncCloseableIterator,
};

#[pyclass]
#[derive(Clone, Debug)]
pub struct PySession(pub Arc<RwLock<Session>>);

/// An immutable, process-local reference to an existing chunk in a storage handle.
#[pyclass(from_py_object, frozen, name = "ChunkReference", module = "icechunk")]
#[derive(Clone, Debug)]
pub struct PyChunkReference {
    payload: ChunkPayload,
    storage: Arc<dyn Storage + Send + Sync>,
}

#[pymethods]
impl PyChunkReference {
    fn __eq__(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.storage, &other.storage) && self.payload == other.payload
    }
}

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
            ChunkPayload::Ref(_) => ChunkType::Native,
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
            let session = self.0.blocking_read();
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
                Ok(node.id.to_string())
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
            Ok(node.id.to_string())
        })
    }

    #[pyo3(signature = (array_path, forward, backward=None))]
    pub fn reindex_array<'py>(
        &self,
        py: Python<'py>,
        array_path: String,
        forward: Bound<'py, PyFunction>,
        backward: Option<Bound<'py, PyFunction>>,
        //TODO: add a backwards shift as an option
    ) -> PyResult<()> {
        let array_path = Path::new(array_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        fn make_py_reindex_closure(
            func: Py<PyFunction>,
        ) -> Box<dyn Fn(&ChunkIndices) -> ReindexOperationResult> {
            Box::new(move |idx: &ChunkIndices| {
                Python::attach(|py| {
                    let python_index = idx.0.clone().into_pyobject(py).map_err(|e| {
                        SessionError::capture(SessionErrorKind::Other(Box::new(e)))
                    })?;
                    let new_index =
                        func.bind(py).call1((python_index,)).map_err(|e| {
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
            })
        }

        let forward = forward.unbind();
        let backward = backward.map(Bound::unbind);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let forward = make_py_reindex_closure(forward);
                let mapping = match backward {
                    Some(backward) => ReindexMapping::ForwardBackward {
                        forward,
                        backward: make_py_reindex_closure(backward),
                    },
                    None => ReindexMapping::ForwardOnly(forward),
                };
                let mut session = self.0.write().await;
                session
                    .reindex_array(&array_path, mapping)
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(())
            })
        })
    }

    pub fn shift_array(
        &self,
        py: Python<'_>,
        array_path: String,
        chunk_offset: Vec<i64>,
    ) -> PyResult<()> {
        let array_path = Path::new(array_path.as_str())
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;

        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async move {
                let mut session = self.0.write().await;
                session
                    .shift_array(&array_path, chunk_offset.as_slice())
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(())
            })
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

    pub fn get_chunk_refs(
        &self,
        py: Python<'_>,
        array_path: String,
        coordinates: Vec<Vec<u32>>,
    ) -> PyResult<Vec<Option<PyChunkReference>>> {
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(
                Self::get_chunk_refs_inner(Arc::clone(&self.0), array_path, coordinates),
            )
        })
    }

    pub fn get_chunk_refs_async<'py>(
        &self,
        py: Python<'py>,
        array_path: String,
        coordinates: Vec<Vec<u32>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            Self::get_chunk_refs_inner(Arc::clone(&self.0), array_path, coordinates),
        )
    }

    pub fn set_chunk_refs(
        &self,
        py: Python<'_>,
        array_path: String,
        updates: Vec<(Vec<u32>, Option<PyChunkReference>)>,
    ) -> PyResult<()> {
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(
                Self::set_chunk_refs_inner(Arc::clone(&self.0), array_path, updates),
            )
        })
    }

    pub fn set_chunk_refs_async<'py>(
        &self,
        py: Python<'py>,
        array_path: String,
        updates: Vec<(Vec<u32>, Option<PyChunkReference>)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            Self::set_chunk_refs_inner(Arc::clone(&self.0), array_path, updates),
        )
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
        py: Python<'_>,
        array_path: String,
        coords: Vec<u32>,
    ) -> PyResult<ChunkType> {
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::chunk_type_inner(session, array_path, coords))
        })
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
            // release the read lock before the write lock: other can be this session
            let other = other.read().await.deref().clone();
            let mut session = session.write().await;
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
}

impl PySession {
    async fn get_chunk_refs_inner(
        session: Arc<RwLock<Session>>,
        array_path: String,
        coordinates: Vec<Vec<u32>>,
    ) -> PyResult<Vec<Option<PyChunkReference>>> {
        let array_path = Path::new(&array_path)
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        let coordinates = coordinates.into_iter().map(ChunkIndices).collect::<Vec<_>>();
        let session = session.read().await;
        let references = session
            .get_chunk_refs(&array_path, &coordinates)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        Ok(references
            .into_iter()
            .map(|reference| {
                reference.map(|payload| PyChunkReference {
                    payload,
                    storage: Arc::clone(session.storage()),
                })
            })
            .collect())
    }

    async fn set_chunk_refs_inner(
        session: Arc<RwLock<Session>>,
        array_path: String,
        updates: Vec<(Vec<u32>, Option<PyChunkReference>)>,
    ) -> PyResult<()> {
        let array_path = Path::new(&array_path)
            .map_err(|e| StoreError::capture(StoreErrorKind::PathError(e)))
            .map_err(PyIcechunkStoreError::StoreError)?;
        let mut session = session.write().await;
        for (_, reference) in &updates {
            if let Some(reference) = reference
                && !Arc::ptr_eq(&reference.storage, session.storage())
            {
                return Err(PyIcechunkStoreError::PyValueError(
                    "Chunk references must use the same repository storage handle; \
                     cross-repository and independently opened storage handles are not supported"
                        .to_string(),
                )
                .into());
            }
        }
        let updates = updates
            .into_iter()
            .map(|(coords, reference)| {
                (ChunkIndices(coords), reference.map(|reference| reference.payload))
            })
            .collect();
        session
            .set_chunk_refs(&array_path, updates)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        Ok(())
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
