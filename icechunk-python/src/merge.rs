//! Branch merges of spec version 3 repositories: the resolution values and the
//! glue between `Repository.merge` and the Rust merge.

use std::{cell::Cell, num::NonZeroU16, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt as _;
use icechunk::{
    Repository,
    format::{
        NodeType, SnapshotId, format_constants::SpecVersionBin, manifest::ChunkPayload,
    },
    ic3::merge::batch::{
        AbortOnConflict, BatchConflictPolicy, BatchOutcome, MergeBatchOptions,
        SkipConflicting,
    },
    ic3::merge::resolver::{
        self as resolver, ArrayRef, BasicMergeConflictResolver, ChunkCollision,
        ChunksConflict, MetadataConflict, NodeConflict, NodeMetadata, SolverContext,
        SolverError, SolverResult,
    },
    repository::{MergeOptions, MergeOutcome, RepositoryError, RepositoryErrorKind},
    session::Session,
};
use pyo3::{
    IntoPyObjectExt as _,
    exceptions::{PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyDict, PyTuple},
};
use tokio::{
    sync::RwLock,
    task::{JoinError, JoinHandle},
};

use crate::{
    errors::{IcechunkError, PyIcechunkStoreError, codes, unresolved_merge_conflict},
    repository::PySnapshotProperties,
    session::{PySession, chunk_ref_to_py},
};

#[pyclass(from_py_object, name = "Side", module = "icechunk", eq, eq_int, frozen, hash)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PySide {
    Target = 0,
    Source = 1,
}

impl From<PySide> for resolver::Side {
    fn from(value: PySide) -> Self {
        match value {
            PySide::Target => resolver::Side::Target,
            PySide::Source => resolver::Side::Source,
        }
    }
}

impl From<resolver::Side> for PySide {
    fn from(value: resolver::Side) -> Self {
        match value {
            resolver::Side::Target => PySide::Target,
            resolver::Side::Source => PySide::Source,
        }
    }
}

#[pymethods]
impl PySide {
    // the enum has no constructor, so pickle looks the member up by name
    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let name = match self {
            PySide::Target => "Target",
            PySide::Source => "Source",
        };
        by_name::<Self>(py, name)
    }
}

#[pyclass(from_py_object, name = "Cause", module = "icechunk", eq, eq_int, frozen, hash)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PyCause {
    MetadataChangedOnBoth = 0,
    CreatedOnBoth = 1,
    DeletedVsChanged = 2,
    MetadataVsChunks = 3,
    SameChunks = 4,
    MovedVsChanged = 5,
    MovedOnBoth = 6,
}

#[pymethods]
impl PyCause {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let name = match self {
            PyCause::MetadataChangedOnBoth => "MetadataChangedOnBoth",
            PyCause::CreatedOnBoth => "CreatedOnBoth",
            PyCause::DeletedVsChanged => "DeletedVsChanged",
            PyCause::MetadataVsChunks => "MetadataVsChunks",
            PyCause::SameChunks => "SameChunks",
            PyCause::MovedVsChanged => "MovedVsChanged",
            PyCause::MovedOnBoth => "MovedOnBoth",
        };
        by_name::<Self>(py, name)
    }
}

/// The Python view of a cause: the plain cause and the side it names, if any.
pub(crate) fn split_cause(cause: resolver::Cause) -> (PyCause, Option<PySide>) {
    use resolver::Cause as C;
    match cause {
        C::MetadataChangedOnBoth => (PyCause::MetadataChangedOnBoth, None),
        C::CreatedOnBoth => (PyCause::CreatedOnBoth, None),
        C::DeletedVsChanged { deleted_by } => {
            (PyCause::DeletedVsChanged, Some(deleted_by.into()))
        }
        C::MetadataVsChunks { metadata_changed_by } => {
            (PyCause::MetadataVsChunks, Some(metadata_changed_by.into()))
        }
        C::SameChunks => (PyCause::SameChunks, None),
        C::MovedVsChanged { moved_by } => {
            (PyCause::MovedVsChanged, Some(moved_by.into()))
        }
        C::MovedOnBoth => (PyCause::MovedOnBoth, None),
    }
}

fn by_name<T: pyo3::PyTypeInfo>(
    py: Python<'_>,
    name: &str,
) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
    let getattr = py.import("builtins")?.getattr("getattr")?.unbind();
    let args = (py.get_type::<T>(), name).into_py_any(py)?;
    Ok((getattr, args))
}

#[pyclass(
    from_py_object,
    name = "NodeResolution",
    module = "icechunk",
    eq,
    eq_int,
    frozen,
    hash
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PyNodeResolution {
    TakeTarget = 0,
    TakeSource = 1,
    Inspect = 2,
    Fail = 3,
}

#[pyclass(
    from_py_object,
    name = "ChunksResolution",
    module = "icechunk",
    eq,
    eq_int,
    frozen,
    hash
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PyChunksResolution {
    TakeTarget = 0,
    TakeSource = 1,
    PerChunk = 2,
    Fail = 3,
}

#[pyclass(
    from_py_object,
    name = "ChunkResolution",
    module = "icechunk",
    eq,
    eq_int,
    frozen,
    hash
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PyChunkResolution {
    TakeTarget = 0,
    TakeSource = 1,
    Fail = 2,
}

#[derive(Debug)]
enum MetadataAnswer {
    TakeTarget,
    TakeSource,
    Fail,
    /// The replacement `zarr.json` document.
    Replace(Py<PyDict>),
}

#[pyclass(frozen, name = "MetadataResolution", module = "icechunk")]
#[derive(Debug)]
pub(crate) struct PyMetadataResolution(MetadataAnswer);

#[pymethods]
impl PyMetadataResolution {
    #[classattr]
    #[pyo3(name = "TakeTarget")]
    fn take_target() -> Self {
        Self(MetadataAnswer::TakeTarget)
    }

    #[classattr]
    #[pyo3(name = "TakeSource")]
    fn take_source() -> Self {
        Self(MetadataAnswer::TakeSource)
    }

    #[classattr]
    #[pyo3(name = "Fail")]
    fn fail() -> Self {
        Self(MetadataAnswer::Fail)
    }

    #[staticmethod]
    fn replace(zarr_json: Bound<'_, PyDict>) -> PyResult<Self> {
        Ok(Self(MetadataAnswer::Replace(zarr_json.copy()?.unbind())))
    }

    #[getter]
    fn document(&self, py: Python<'_>) -> Option<Py<PyDict>> {
        match &self.0 {
            MetadataAnswer::Replace(doc) => Some(doc.clone_ref(py)),
            _ => None,
        }
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let py = other.py();
        let Ok(other) = other.cast::<Self>() else {
            return Ok(py.NotImplemented());
        };
        let equal = match (&self.0, &other.get().0) {
            (MetadataAnswer::TakeTarget, MetadataAnswer::TakeTarget)
            | (MetadataAnswer::TakeSource, MetadataAnswer::TakeSource)
            | (MetadataAnswer::Fail, MetadataAnswer::Fail) => true,
            (MetadataAnswer::Replace(a), MetadataAnswer::Replace(b)) => {
                a.bind(py).eq(b.bind(py))?
            }
            _ => false,
        };
        equal.into_py_any(py)
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        Ok(match &self.0 {
            MetadataAnswer::TakeTarget => "MetadataResolution.TakeTarget".to_string(),
            MetadataAnswer::TakeSource => "MetadataResolution.TakeSource".to_string(),
            MetadataAnswer::Fail => "MetadataResolution.Fail".to_string(),
            MetadataAnswer::Replace(doc) => {
                format!("MetadataResolution.replace({})", doc.bind(py).repr()?)
            }
        })
    }
}

/// The merge options from the arguments of `PyRepository.merge`.
/// `basic_resolver`: the options of a `BasicMergeConflictResolver`;
/// `custom_resolver`: any other resolver; neither for a strict merge.
/// `repository`: the [`RepositoryId`] of the repository being merged.
pub(crate) fn merge_options(
    message: Option<String>,
    metadata: Option<PySnapshotProperties>,
    basic_resolver: Option<(bool, Option<PySide>)>,
    custom_resolver: Option<CustomResolver>,
    tries: u16,
    repository: RepositoryId,
) -> PyResult<MergeOptions> {
    let tries = NonZeroU16::new(tries)
        .ok_or_else(|| PyValueError::new_err("tries must be at least 1"))?;
    let resolver = resolver_from_args(basic_resolver, custom_resolver, repository)?;
    Ok(MergeOptions { message, properties: metadata.map(Into::into), resolver, tries })
}

/// The resolver from the arguments of `PyRepository.merge` or `PySession.commit`.
/// `basic_resolver`: the options of a `BasicMergeConflictResolver`;
/// `custom_resolver`: any other resolver; neither for no resolver.
pub(crate) fn resolver_from_args(
    basic_resolver: Option<(bool, Option<PySide>)>,
    custom_resolver: Option<CustomResolver>,
    repository: RepositoryId,
) -> PyResult<Option<Arc<dyn resolver::MergeConflictResolver>>> {
    let resolver: Option<Arc<dyn resolver::MergeConflictResolver>> =
        match (basic_resolver, custom_resolver) {
            (Some(_), Some(_)) => {
                return Err(PyValueError::new_err(
                    "basic_resolver and custom_resolver exclude each other",
                ));
            }
            (Some((merge_attributes, on_chunk_conflict)), None) => {
                Some(Arc::new(BasicMergeConflictResolver {
                    merge_attributes,
                    on_chunk_conflict: on_chunk_conflict.map(Into::into),
                }))
            }
            (None, Some((solver, (node, metadata, chunks, chunk)))) => {
                Some(Arc::new(PyMergeConflictResolver {
                    solver: Arc::new(solver),
                    overrides: Overrides { node, metadata, chunks, chunk },
                    repository,
                    calls: tokio::sync::Mutex::new(()),
                }))
            }
            (None, None) => None,
        };
    Ok(resolver)
}

/// What `Repository.merge_batch` does with a source that keeps conflicts after the
/// resolver.
#[pyclass(
    from_py_object,
    name = "BatchConflictPolicy",
    module = "icechunk",
    eq,
    eq_int,
    frozen,
    hash
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PyBatchConflictPolicy {
    Skip = 0,
    Abort = 1,
}

#[pymethods]
impl PyBatchConflictPolicy {
    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let name = match self {
            PyBatchConflictPolicy::Skip => "Skip",
            PyBatchConflictPolicy::Abort => "Abort",
        };
        by_name::<Self>(py, name)
    }
}

impl PyBatchConflictPolicy {
    fn policy(self) -> &'static dyn BatchConflictPolicy {
        match self {
            PyBatchConflictPolicy::Skip => &SkipConflicting,
            PyBatchConflictPolicy::Abort => &AbortOnConflict,
        }
    }
}

/// The merge batch options from the arguments of `PyRepository.merge_batch`; see
/// [`merge_options`].
pub(crate) fn merge_batch_options(
    message: Option<String>,
    metadata: Option<PySnapshotProperties>,
    basic_resolver: Option<(bool, Option<PySide>)>,
    custom_resolver: Option<CustomResolver>,
    tries: u16,
    repository: RepositoryId,
) -> PyResult<MergeBatchOptions> {
    let MergeOptions { message, properties, resolver, tries } = merge_options(
        message,
        metadata,
        basic_resolver,
        custom_resolver,
        tries,
        repository,
    )?;
    Ok(MergeBatchOptions { message, properties, resolver, tries })
}

pub(crate) fn parse_snapshot_id(id: &str) -> Result<SnapshotId, PyIcechunkStoreError> {
    SnapshotId::try_from(id).map_err(|_| {
        RepositoryError::capture(RepositoryErrorKind::InvalidSnapshotId(id.to_owned()))
            .into()
    })
}

/// Merges the detached snapshots `sources`, written on `base`, into the branch
/// `into`.
pub(crate) async fn merge_batch(
    repository: &Repository,
    into: &str,
    base: &str,
    sources: &[String],
    policy: PyBatchConflictPolicy,
    options: MergeBatchOptions,
) -> Result<BatchOutcome, PyIcechunkStoreError> {
    let base = parse_snapshot_id(base)?;
    let sources =
        sources.iter().map(|id| parse_snapshot_id(id)).collect::<Result<Vec<_>, _>>()?;
    Ok(repository.merge_batch(into, &base, &sources, policy.policy(), options).await?)
}

/// The arguments of `icechunk.merge.MergeBatchResult`: the batch commit, the merged
/// sources and the skipped sources with their `UnresolvedMergeConflict`s.
pub(crate) fn batch_outcome_to_py(
    py: Python<'_>,
    outcome: BatchOutcome,
) -> PyResult<Py<PyAny>> {
    let skipped = outcome
        .skipped
        .iter()
        .map(|(id, conflicts)| {
            let conflicts = conflicts
                .iter()
                .map(|c| unresolved_merge_conflict(py, c))
                .collect::<PyResult<Vec<_>>>()?;
            Ok((id.to_string(), conflicts))
        })
        .collect::<PyResult<Vec<_>>>()?;
    (
        outcome.tip.map(|id| id.to_string()),
        outcome.merged.iter().map(ToString::to_string).collect::<Vec<_>>(),
        skipped,
    )
        .into_py_any(py)
}

/// Fails with `RequiresSpecVersion3` for `operation` unless `repository` is of spec
/// version 3.
pub(crate) fn require_spec_version_3(
    repository: &Repository,
    operation: &str,
) -> Result<(), PyIcechunkStoreError> {
    if repository.spec_version() < SpecVersionBin::V3 {
        return Err(RepositoryError::capture(
            RepositoryErrorKind::RequiresSpecVersion3 {
                operation: operation.to_string(),
                version: repository.spec_version() as u8,
            },
        )
        .into());
    }
    Ok(())
}

/// Merges the version `source` names into the branch `into`; `None` when there
/// was nothing to merge.
pub(crate) async fn merge_named(
    repository: &Repository,
    source: &str,
    into: &str,
    options: MergeOptions,
) -> Result<Option<String>, PyIcechunkStoreError> {
    // before resolving `source`: an unknown name must not hide the refusal
    require_spec_version_3(repository, "merge")?;
    let version = repository.version_named(source).await?;
    Ok(match repository.merge(&version, into, options).await? {
        MergeOutcome::Merged(id) => Some(id.to_string()),
        MergeOutcome::NothingToMerge => None,
    })
}

impl From<PyNodeResolution> for resolver::NodeResolution {
    fn from(value: PyNodeResolution) -> Self {
        match value {
            PyNodeResolution::TakeTarget => Self::TakeTarget,
            PyNodeResolution::TakeSource => Self::TakeSource,
            PyNodeResolution::Inspect => Self::Inspect,
            PyNodeResolution::Fail => Self::Fail,
        }
    }
}

impl From<PyChunksResolution> for resolver::ChunksResolution {
    fn from(value: PyChunksResolution) -> Self {
        match value {
            PyChunksResolution::TakeTarget => Self::TakeTarget,
            PyChunksResolution::TakeSource => Self::TakeSource,
            PyChunksResolution::PerChunk => Self::PerChunk,
            PyChunksResolution::Fail => Self::Fail,
        }
    }
}

impl From<PyChunkResolution> for resolver::ChunkResolution {
    fn from(value: PyChunkResolution) -> Self {
        match value {
            PyChunkResolution::TakeTarget => Self::TakeTarget,
            PyChunkResolution::TakeSource => Self::TakeSource,
            PyChunkResolution::Fail => Self::Fail,
        }
    }
}

/// A Python `MergeConflictResolver` subclass and whether its class overrides
/// `resolve_node`, `resolve_metadata`, `resolve_chunks` and `resolve_chunk`.
pub(crate) type CustomResolver = (Py<PyAny>, (bool, bool, bool, bool));

/// Runs the methods of a Python `MergeConflictResolver` subclass through the bridge
/// functions of `icechunk.merge`. A method the class doesn't override answers its
/// default without calling Python.
struct PyMergeConflictResolver {
    solver: Arc<Py<PyAny>>,
    overrides: Overrides,
    repository: RepositoryId,
    /// Held for the duration of each Python call: they are made one at a time.
    calls: tokio::sync::Mutex<()>,
}

/// Which methods of `MergeConflictResolver` the Python class overrides.
#[derive(Clone, Copy, Debug)]
struct Overrides {
    node: bool,
    metadata: bool,
    chunks: bool,
    chunk: bool,
}

/// Identifies a `PyRepository` or `PySession` by its shared lock. For a session commit
/// `raise_if_resolving` never matches: only repository methods call it (a Python
/// resolver using the committing session deadlocks, see the FIXME in session.rs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RepositoryId(usize);

impl RepositoryId {
    pub(crate) fn of<T>(lock: &Arc<T>) -> Self {
        Self(Arc::as_ptr(lock) as *const () as usize)
    }
}

thread_local! {
    /// The repository whose merge runs a Python resolver call on this thread.
    static RESOLVING_FOR: Cell<Option<RepositoryId>> = const { Cell::new(None) };
}

/// Marks the current thread as running a resolver call of a merge of `repository`.
struct ResolvingFor(Option<RepositoryId>);

impl ResolvingFor {
    fn enter(repository: RepositoryId) -> Self {
        Self(RESOLVING_FOR.replace(Some(repository)))
    }
}

impl Drop for ResolvingFor {
    fn drop(&mut self) {
        RESOLVING_FOR.set(self.0);
    }
}

/// An error instead of a deadlock: a resolver of a merge of `repository` would wait
/// forever for a write lock the merge's read lock blocks.
pub(crate) fn raise_if_resolving(
    py: Python<'_>,
    repository: RepositoryId,
    operation: &str,
) -> PyResult<()> {
    if RESOLVING_FOR.get() != Some(repository) {
        return Ok(());
    }
    let message = format!(
        "{operation} can't be called by a merge conflict resolver on the repository being merged; read through the ctx sessions"
    );
    let error = py
        .get_type::<IcechunkError>()
        .call1((message, Some(codes::MERGE_RESOLVER_FAILED)))?;
    Err(PyErr::from_value(error))
}

/// Clones of the three read-only sessions of a merge.
#[derive(Clone)]
struct Sessions {
    base: Session,
    target: Session,
    source: Session,
}

impl Sessions {
    fn of(ctx: &SolverContext<'_>) -> Self {
        Self {
            base: ctx.base.clone(),
            target: ctx.target.clone(),
            source: ctx.source.clone(),
        }
    }

    fn to_py(
        &self,
        py: Python<'_>,
    ) -> PyResult<(Py<PySession>, Py<PySession>, Py<PySession>)> {
        let session =
            |s: &Session| Py::new(py, PySession(Arc::new(RwLock::new(s.clone()))));
        Ok((session(&self.base)?, session(&self.target)?, session(&self.source)?))
    }
}

fn node_type_name(node_type: &NodeType) -> &'static str {
    match node_type {
        NodeType::Group => "group",
        NodeType::Array => "array",
    }
}

/// `(coords, base, target, source)`, the arguments of the Python `ChunkCollision`.
fn collision_to_py<'py>(
    py: Python<'py>,
    sessions: &Sessions,
    collision: ChunkCollision,
) -> PyResult<Bound<'py, PyTuple>> {
    let ChunkCollision { coords, base, target, source } = collision;
    let side = |session: &Session, payload: Option<ChunkPayload>| {
        payload.map(|p| chunk_ref_to_py(py, session, p)).transpose()
    };
    (
        PyTuple::new(py, coords.0)?,
        side(&sessions.base, base)?,
        side(&sessions.target, target)?,
        side(&sessions.source, source)?,
    )
        .into_pyobject(py)
}

type Collision = Option<SolverResult<ChunkCollision>>;

/// The collisions of a `ChunksConflict` for Python, read on request from the stream
/// the merge keeps while `resolve_chunks` runs.
#[pyclass(name = "ChunkCollisions", module = "icechunk.merge", frozen)]
struct PyChunkCollisions {
    sessions: Sessions,
    requests: tokio::sync::mpsc::UnboundedSender<()>,
    replies: std::sync::Mutex<std::sync::mpsc::Receiver<Collision>>,
}

#[pymethods]
impl PyChunkCollisions {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        let reply = py.detach(|| {
            self.requests.send(()).ok()?;
            self.replies.lock().ok()?.recv().ok()
        });
        match reply {
            None => Err(PyRuntimeError::new_err(
                "the collisions of a ChunksConflict can only be read while resolve_chunks runs",
            )),
            Some(None) => Ok(None),
            Some(Some(Ok(collision))) => {
                collision_to_py(py, &self.sessions, collision).map(Some)
            }
            Some(Some(Err(e))) => Err(match e.downcast::<RepositoryError>() {
                Ok(e) => PyIcechunkStoreError::RepositoryError(*e).into(),
                Err(e) => PyIcechunkStoreError::UnkownError(e.to_string()).into(),
            }),
        }
    }
}

type Call<T> = JoinHandle<Result<T, String>>;

impl PyMergeConflictResolver {
    /// Calls `f` with the GIL on a blocking thread, with the `icechunk.merge` module
    /// and the solver.
    fn spawn<T: Send + 'static>(
        &self,
        f: impl for<'py> FnOnce(
            Python<'py>,
            &Bound<'py, PyModule>,
            &Bound<'py, PyAny>,
        ) -> PyResult<T>
        + Send
        + 'static,
    ) -> Call<T> {
        let solver = Arc::clone(&self.solver);
        let repository = self.repository;
        tokio::task::spawn_blocking(move || {
            let _resolving = ResolvingFor::enter(repository);
            Python::attach(|py| {
                py.import("icechunk.merge")
                    .and_then(|bridge| f(py, &bridge, solver.bind(py)))
                    .map_err(|e| error_text(py, &e))
            })
        })
    }

    async fn call<T: Send + 'static>(
        &self,
        f: impl for<'py> FnOnce(
            Python<'py>,
            &Bound<'py, PyModule>,
            &Bound<'py, PyAny>,
        ) -> PyResult<T>
        + Send
        + 'static,
    ) -> SolverResult<T> {
        let _one_at_a_time = self.calls.lock().await;
        finish(self.spawn(f).await)
    }
}

/// The exception with its traceback, as Python prints it.
pub(crate) fn error_text(py: Python<'_>, error: &PyErr) -> String {
    let formatted = py
        .import("traceback")
        .and_then(|tb| tb.call_method1("format_exception", (error.value(py),)))
        .and_then(|lines| lines.extract::<Vec<String>>());
    match formatted {
        Ok(lines) => lines.concat().trim_end().to_string(),
        Err(_) => error.to_string(),
    }
}

fn finish<T>(joined: Result<Result<T, String>, JoinError>) -> SolverResult<T> {
    match joined {
        Ok(answer) => answer.map_err(SolverError::from),
        Err(e) => Err(SolverError::from(format!("the resolver call failed: {e}"))),
    }
}

#[async_trait]
impl resolver::MergeConflictResolver for PyMergeConflictResolver {
    async fn resolve_node(
        &self,
        ctx: &SolverContext<'_>,
        conflict: &NodeConflict<'_>,
    ) -> SolverResult<resolver::NodeResolution> {
        if !self.overrides.node {
            return Ok(resolver::NodeResolution::Inspect);
        }
        let sessions = Sessions::of(ctx);
        let path = conflict.path.to_string();
        let (cause, side) = split_cause(conflict.cause);
        let [base, target, source] = [&conflict.base, &conflict.target, &conflict.source]
            .map(|t| t.as_ref().map(node_type_name));
        let answer = self
            .call(move |py, bridge, solver| {
                let answer = bridge.getattr("call_resolve_node")?.call1((
                    solver,
                    sessions.to_py(py)?,
                    path,
                    cause,
                    side,
                    base,
                    target,
                    source,
                ))?;
                Ok(answer.extract::<PyNodeResolution>()?)
            })
            .await?;
        Ok(answer.into())
    }

    async fn resolve_metadata(
        &self,
        ctx: &SolverContext<'_>,
        conflict: &MetadataConflict<'_>,
    ) -> SolverResult<resolver::MetadataResolution> {
        if !self.overrides.metadata {
            return Ok(resolver::MetadataResolution::Fail);
        }
        let sessions = Sessions::of(ctx);
        let path = conflict.path.to_string();
        let (cause, side) = split_cause(conflict.cause);
        let [base, target, source] = [conflict.base, conflict.target, conflict.source]
            .map(|m| m.map(|m| m.zarr_json.clone()));
        // a replacement that doesn't parse goes to the merge as this type of node, which
        // rejects it as an invalid resolution
        let node_type = [conflict.target, conflict.source, conflict.base]
            .into_iter()
            .flatten()
            .map(|m| m.node_type.clone())
            .next();
        self.call(move |py, bridge, solver| {
            let docs = [&base, &target, &source].map(|d| d.as_deref());
            let (answer, replacement) = bridge
                .getattr("call_resolve_metadata")?
                .call1((
                    solver,
                    sessions.to_py(py)?,
                    path,
                    cause,
                    side,
                    docs[0],
                    docs[1],
                    docs[2],
                ))?
                .extract::<(Bound<'_, PyMetadataResolution>, Option<String>)>()?;
            Ok(match (&answer.get().0, replacement) {
                (MetadataAnswer::TakeTarget, _) => {
                    resolver::MetadataResolution::TakeTarget
                }
                (MetadataAnswer::TakeSource, _) => {
                    resolver::MetadataResolution::TakeSource
                }
                (MetadataAnswer::Fail, _) => resolver::MetadataResolution::Fail,
                (MetadataAnswer::Replace(_), Some(doc)) => {
                    let doc = Bytes::from(doc);
                    let metadata =
                        match (NodeMetadata::from_zarr_json(doc.clone()), node_type) {
                            (Ok(metadata), _) => metadata,
                            (Err(_), Some(node_type)) => NodeMetadata {
                                node_type,
                                zarr_json: doc,
                                shape: None,
                                dimension_names: None,
                            },
                            (Err(e), None) => {
                                return Err(PyValueError::new_err(format!(
                                    "MetadataResolution.replace: invalid zarr.json: {e}"
                                )));
                            }
                        };
                    resolver::MetadataResolution::Replace(metadata)
                }
                (MetadataAnswer::Replace(_), None) => {
                    return Err(PyValueError::new_err(
                        "MetadataResolution.replace without its serialized document",
                    ));
                }
            })
        })
        .await
    }

    async fn resolve_chunks(
        &self,
        ctx: &SolverContext<'_>,
        conflict: ChunksConflict<'_>,
    ) -> SolverResult<resolver::ChunksResolution> {
        if !self.overrides.chunks {
            return Ok(resolver::ChunksResolution::Fail);
        }
        let _one_at_a_time = self.calls.lock().await;
        let sessions = Sessions::of(ctx);
        let path = conflict.path.to_string();
        let (requests, mut requested) = tokio::sync::mpsc::unbounded_channel();
        let (reply, replies) = std::sync::mpsc::channel::<Collision>();
        let collisions = PyChunkCollisions {
            sessions: sessions.clone(),
            requests,
            replies: std::sync::Mutex::new(replies),
        };
        let mut call = self.spawn(move |py, bridge, solver| {
            let answer = bridge.getattr("call_resolve_chunks")?.call1((
                solver,
                sessions.to_py(py)?,
                path,
                Py::new(py, collisions)?,
            ))?;
            Ok(answer.extract::<PyChunksResolution>()?)
        });
        // the stream can't move to Python: serve its items here until the call returns
        let mut stream = conflict.collisions;
        let (mut listening, mut ended) = (true, false);
        // fails the merge whatever Python answers
        let mut failed = None;
        let joined = loop {
            tokio::select! {
                joined = &mut call => break joined,
                request = requested.recv(), if listening => match request {
                    Some(()) => {
                        let next = if ended { None } else { stream.next().await };
                        ended = !matches!(next, Some(Ok(_)));
                        if let Some(Err(e)) = &next {
                            failed = Some(e.to_string());
                        }
                        // fails only if Python dropped the iterator meanwhile
                        let _ = reply.send(next);
                    }
                    // the iterator is gone
                    None => listening = false,
                },
            }
        };
        let answer = finish(joined);
        match failed {
            Some(e) => Err(SolverError::from(format!(
                "reading the chunk collisions failed: {e}"
            ))),
            None => answer.map(Into::into),
        }
    }

    async fn resolve_chunk(
        &self,
        ctx: &SolverContext<'_>,
        array: &ArrayRef<'_>,
        collision: &ChunkCollision,
    ) -> SolverResult<resolver::ChunkResolution> {
        if !self.overrides.chunk {
            return Ok(resolver::ChunkResolution::Fail);
        }
        let sessions = Sessions::of(ctx);
        let path = array.path.to_string();
        let node_id = array.node_id.to_string();
        let collision = collision.clone();
        let answer = self
            .call(move |py, bridge, solver| {
                let collision = collision_to_py(py, &sessions, collision)?;
                let answer = bridge.getattr("call_resolve_chunk")?.call1((
                    solver,
                    sessions.to_py(py)?,
                    path,
                    node_id,
                    collision,
                ))?;
                Ok(answer.extract::<PyChunkResolution>()?)
            })
            .await?;
        Ok(answer.into())
    }
}
