use std::{borrow::Cow, ops::Deref as _, sync::Arc};

use arrow_array::{
    ArrayReader as _, ArrayRef, ffi_stream::ArrayStreamReader, new_null_array,
};
use async_stream::try_stream;
use chrono::{DateTime, Utc};
use futures::{StreamExt as _, TryStreamExt as _};
use icechunk::{
    Store,
    format::{
        ChunkIndices, IcechunkFormatErrorKind, Path,
        manifest::{
            Checksum, ChunkPayload, ChunkRef, NativeChunkRef, SecondsSinceEpoch,
            VirtualChunkRef,
        },
        snapshot::SnapshotProperties,
        v3::{
            V3Error,
            ids::chunk_name,
            page::{IndexData, IndexEntryData, TreeRootData},
        },
    },
    ic3::{
        index::{IndexDefinition, IndexKind, IndexListing},
        merge::resolver::MergeConflictResolver,
        query::{FilterMode, QueryExpr, QueryOutput, QueryResult},
        snapshot::SnapshotV3,
    },
    session::{
        CommitBuilder, ReindexMapping, ReindexOperationResult, Session, SessionError,
        SessionErrorKind, SessionMode,
    },
    storage::ETag,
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
    merge::{CustomResolver, PySide, RepositoryId, resolver_from_args},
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

/// A commit of `session` that rebases with `rebase_with` (Icechunk 2) or
/// `resolver` (Icechunk 3) if the branch moved.
fn commit_builder<'a>(
    session: &'a mut Session,
    message: &str,
    metadata: Option<SnapshotProperties>,
    rebase_with: Option<&'a PyConflictSolver>,
    resolver: Option<&'a dyn MergeConflictResolver>,
    rebase_tries: Option<u16>,
    allow_empty: bool,
) -> CommitBuilder<'a> {
    let tries = rebase_tries.unwrap_or(1_000);
    let mut builder = session.commit(message).allow_empty(allow_empty);
    if let Some(solver) = rebase_with {
        builder = builder.rebase(solver.as_ref(), tries);
    }
    if let Some(resolver) = resolver {
        builder = builder.rebase_with_resolver(resolver, tries);
    }
    if let Some(props) = metadata {
        builder = builder.properties(props);
    }
    builder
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
            let mut session = session.write().await;
            let other = other.read().await.deref().clone();
            session.merge(other).await.map_err(PyIcechunkStoreError::SessionError)?;
            Ok(())
        })
    }

    #[pyo3(signature = (message, metadata=None, rebase_with=None, basic_resolver=None, custom_resolver=None, rebase_tries=1_000, allow_empty=false))]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn commit(
        &self,
        py: Python<'_>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
        rebase_with: Option<PyConflictSolver>,
        basic_resolver: Option<(bool, Option<PySide>)>,
        custom_resolver: Option<CustomResolver>,
        rebase_tries: Option<u16>,
        allow_empty: bool,
    ) -> PyResult<String> {
        let metadata = metadata.map(|m| m.into());
        // FIXME(ic3): a Python resolver that uses this Session deadlocks (the commit holds its lock)
        let resolver = resolver_from_args(
            basic_resolver,
            custom_resolver,
            RepositoryId::of(&self.0),
        )?;
        // This is blocking function, we need to release the Gil; Python resolvers
        // run during the commit
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let mut session = self.0.write().await;
                let snapshot_id = commit_builder(
                    &mut session,
                    message,
                    metadata,
                    rebase_with.as_ref(),
                    resolver.as_deref(),
                    rebase_tries,
                    allow_empty,
                )
                .execute()
                .await
                .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(snapshot_id.to_string())
            })
        })
    }

    #[pyo3(signature = (message, metadata=None, rebase_with=None, basic_resolver=None, custom_resolver=None, rebase_tries=1_000, allow_empty=false))]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn commit_async<'py>(
        &'py self,
        py: Python<'py>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
        rebase_with: Option<PyConflictSolver>,
        basic_resolver: Option<(bool, Option<PySide>)>,
        custom_resolver: Option<CustomResolver>,
        rebase_tries: Option<u16>,
        allow_empty: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        let message = message.to_owned();
        // FIXME(ic3): a Python resolver that uses this Session deadlocks (the commit holds its lock)
        let resolver = resolver_from_args(
            basic_resolver,
            custom_resolver,
            RepositoryId::of(&self.0),
        )?;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let metadata = metadata.map(|m| m.into());
            let mut session = session.write().await;
            let snapshot_id = commit_builder(
                &mut session,
                &message,
                metadata,
                rebase_with.as_ref(),
                resolver.as_deref(),
                rebase_tries,
                allow_empty,
            )
            .execute()
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
            Ok(snapshot_id.to_string())
        })
    }

    #[pyo3(signature = (message, metadata=None))]
    pub fn write_detached(
        &self,
        py: Python<'_>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
    ) -> PyResult<String> {
        let metadata = metadata.map(|m| m.into());
        // This is blocking function, we need to release the Gil
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let snapshot_id = self
                    .0
                    .write()
                    .await
                    .write_detached(message, metadata)
                    .await
                    .map_err(PyIcechunkStoreError::SessionError)?;
                Ok(snapshot_id.to_string())
            })
        })
    }

    #[pyo3(signature = (message, metadata=None))]
    pub fn write_detached_async<'py>(
        &self,
        py: Python<'py>,
        message: &str,
        metadata: Option<PySnapshotProperties>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session = Arc::clone(&self.0);
        let message = message.to_owned();
        let metadata = metadata.map(|m| m.into());
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let snapshot_id = session
                .write()
                .await
                .write_detached(&message, metadata)
                .await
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

    #[pyo3(signature = (query_json, output, limit=None))]
    pub fn query(
        &self,
        py: Python<'_>,
        query_json: String,
        output: &str,
        limit: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let output = parse_query_output(output)?;
        let session = Arc::clone(&self.0);
        let res = py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::query_inner(session, query_json, output, limit))
        })?;
        query_result_to_py(py, res)
    }

    #[pyo3(signature = (query_json, output, limit=None))]
    pub fn query_async<'py>(
        &'py self,
        py: Python<'py>,
        query_json: String,
        output: &str,
        limit: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let output = parse_query_output(output)?;
        let session = Arc::clone(&self.0);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let res = Self::query_inner(session, query_json, output, limit).await?;
            Python::attach(|py| query_result_to_py(py, res))
        })
    }

    /// `where_json` keeps the rows it matches. A literal `{"arrow": i}` in it is
    /// `literals[i]`, an object with `__arrow_c_stream__`.
    /// `superset` makes a leaf that doesn't apply "all rows", not an error.
    #[pyo3(signature = (name, where_json=None, literals=Vec::new(), superset=false))]
    pub fn index_table(
        &self,
        py: Python<'_>,
        name: String,
        where_json: Option<String>,
        literals: Vec<Bound<'_, PyAny>>,
        superset: bool,
    ) -> PyResult<PyIndexTable> {
        let filter = table_filter(where_json, &literals, superset)?;
        let session = Arc::clone(&self.0);
        py.detach(move || {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(Self::index_table_inner(session, name, filter))
        })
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

/// The array of an object with `__arrow_c_stream__`. A stream with no row, or with more
/// than one, gives a null array, which is not applicable. The read stops at row two.
fn import_literal(obj: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let capsule = obj.call_method0("__arrow_c_stream__")?.cast_into::<PyCapsule>()?;
    let stream = capsule.pointer_checked(Some(c"arrow_array_stream"))?;
    // SAFETY: the capsule name gives the type; `from_raw` moves the stream out and
    // leaves a released one for the capsule destructor.
    #[expect(unsafe_code)]
    let reader = unsafe { ArrayStreamReader::from_raw(stream.cast().as_ptr()) }
        .map_err(|e| PyValueError::new_err(format!("Arrow literal: {e}")))?;
    let data_type = reader.field().data_type().clone();
    let (mut one, mut len) = (None, 0);
    for chunk in reader {
        let chunk =
            chunk.map_err(|e| PyValueError::new_err(format!("Arrow literal: {e}")))?;
        len += chunk.len();
        if len > 1 {
            break;
        }
        if !chunk.is_empty() {
            one = Some(chunk);
        }
    }
    match one {
        Some(one) if len == 1 => Ok(one),
        _ => Ok(new_null_array(&data_type, len.min(2))),
    }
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
    let indexes = PyList::empty(py);
    for entry in &snap.data.indexes {
        let IndexEntryData { def, data } = entry;
        let d = match data {
            IndexData::BTree(btree) => {
                let d = tree_stats(py, &btree.tree)?;
                let deltas = PyList::empty(py);
                for delta in &btree.deltas {
                    let s = tree_stats(py, &delta.tree)?;
                    s.set_item("id", delta.id.to_string())?;
                    s.set_item("tier", delta.tier)?;
                    s.set_item("puts", delta.puts)?;
                    s.set_item("tombstones", delta.tombstones)?;
                    deltas.append(s)?;
                }
                d.set_item("deltas", deltas)?;
                d
            }
            IndexData::Unsupported => PyDict::new(py),
        };
        d.set_item("name", &def.name)?;
        d.set_item("id", hex(&def.id.0))?;
        d.set_item("kind", &def.kind)?;
        d.set_item("kind_version", def.kind_version)?;
        match IndexListing::from_entry(entry).map_err(PyIcechunkStoreError::from)? {
            IndexListing::Supported(def) => {
                d.set_item("unsupported", false)?;
                let IndexKind::BTree(b) = def.kind;
                let vt = serde_json::to_value(b.value_type)
                    .map_err(|e| invalid_json("value type", e))?;
                if let Some(vt) = vt.as_str() {
                    d.set_item("value_type", vt)?;
                }
            }
            IndexListing::Unsupported { .. } => d.set_item("unsupported", true)?,
        }
        indexes.append(d)?;
    }
    let out = PyDict::new(py);
    out.set_item("indexes", indexes)?;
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
        match r {
            None => list.append(py.None())?,
            Some(payload) => list.append(chunk_ref_to_py(py, session, payload)?)?,
        }
    }
    Ok(list.into_any().unbind())
}

/// A chunk ref as a dict, as `Session.resolve_chunk_refs` returns it.
pub(crate) fn chunk_ref_to_py<'py>(
    py: Python<'py>,
    session: &Session,
    payload: ChunkPayload,
) -> PyResult<Bound<'py, PyDict>> {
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
        ChunkPayload::Virtual(VirtualChunkRef { location, offset, length, checksum }) => {
            let url = session.resolve_virtual_location(&location).map_err(|e| {
                PyIcechunkStoreError::SessionError(SessionError::capture(
                    SessionErrorKind::VirtualReferenceError(e.kind),
                ))
            })?;
            d.set_item("kind", "virtual")?;
            d.set_item("url", url)?;
            d.set_item("offset", offset)?;
            d.set_item("length", length)?;
            match checksum {
                Some(Checksum::ETag(ETag(etag))) => d.set_item("etag_checksum", etag)?,
                Some(Checksum::LastModified(SecondsSinceEpoch(secs))) => {
                    let at = DateTime::<Utc>::from_timestamp(i64::from(secs), 0)
                        .ok_or_else(|| {
                            PyIcechunkStoreError::PyValueError(format!(
                                "invalid virtual chunk timestamp: {secs}"
                            ))
                        })?;
                    d.set_item("last_updated_at_checksum", at)?;
                }
                None => {}
            }
        }
        // inline chunks are small and already in memory: their bytes tell them apart
        ChunkPayload::Inline(bytes) => {
            d.set_item("kind", "inline")?;
            d.set_item("length", bytes.len())?;
            d.set_item("data", PyBytes::new(py, &bytes))?;
        }
        other => {
            return Err(PyIcechunkStoreError::PyValueError(format!(
                "unsupported chunk payload: {other:?}"
            ))
            .into());
        }
    }
    Ok(d)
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

    /// `(id as hex, JSON)` per index, in id order: the definition of one this client
    /// understands; for another its name, kind, kind version, `"unsupported": true`,
    /// the `reason` and the stored definition as `definition`.
    async fn list_indexes_inner(
        session: Arc<RwLock<Session>>,
    ) -> PyResult<Vec<(String, String)>> {
        let listed = session
            .read()
            .await
            .list_indexes()
            .await
            .map_err(PyIcechunkStoreError::SessionError)?;
        listed
            .into_iter()
            .map(|(id, listing)| {
                let json = match listing {
                    IndexListing::Supported(def) => serde_json::to_string(&def),
                    IndexListing::Unsupported {
                        name,
                        kind,
                        kind_version,
                        definition,
                        reason,
                    } => serde_json::to_string(&serde_json::json!({
                        "name": name,
                        "kind": kind,
                        "kind_version": kind_version,
                        "unsupported": true,
                        "reason": reason,
                        "definition": String::from_utf8_lossy(&definition),
                    })),
                }
                .map_err(|e| invalid_json("index definition", e))?;
                Ok((hex(&id.0), json))
            })
            .collect()
    }

    async fn query_inner(
        session: Arc<RwLock<Session>>,
        query_json: String,
        output: QueryOutput,
        limit: Option<u64>,
    ) -> PyResult<QueryResult> {
        let expr: QueryExpr =
            serde_json::from_str(&query_json).map_err(|e| invalid_json("query", e))?;
        Ok(session
            .read()
            .await
            .query(&expr, output, limit)
            .await
            .map_err(PyIcechunkStoreError::SessionError)?)
    }

    async fn index_table_inner(
        session: Arc<RwLock<Session>>,
        name: String,
        filter: Option<TableFilter>,
    ) -> PyResult<PyIndexTable> {
        let (expr, literals, mode) = match filter {
            None => (None, Vec::new(), FilterMode::Exact),
            Some((where_json, literals, mode)) => {
                let expr: QueryExpr = serde_json::from_str(&where_json)
                    .map_err(|e| invalid_json("where", e))?;
                (Some(expr), literals, mode)
            }
        };
        let source = session
            .read()
            .await
            .index_table_source(&name, expr.as_ref(), &literals, mode)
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
