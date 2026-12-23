use std::sync::Arc;

use crate::{errors::PyIcechunkStoreError, streams::PyAsyncCloseableIterator};
use arrow_array::{
    RecordBatch, RecordBatchIterator, RecordBatchReader, ffi_stream::FFI_ArrowArrayStream,
};
use arrow_schema::{ArrowError, ffi::FFI_ArrowSchema};
use futures::{StreamExt as _, stream::BoxStream};
use icechunk::{
    ic3::index::table::IndexTableSource,
    session::{SessionError, SessionErrorKind, SessionResult},
};
use pyo3::{
    IntoPyObjectExt as _, exceptions::PyValueError, prelude::*, types::PyCapsule,
};
use tokio::sync::Mutex;

/// An index as an Arrow table with the columns `value` and `path`.
/// It exports through the Arrow `PyCapsule` stream interface.
#[pyclass(name = "IndexTable", module = "icechunk", frozen)]
#[derive(Debug)]
pub struct PyIndexTable(pub IndexTableSource);

#[pymethods]
impl PyIndexTable {
    /// The table schema, with no scan.
    fn __arrow_c_schema__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let schema = FFI_ArrowSchema::try_from(self.0.schema().as_ref())
            .map_err(|e| PyValueError::new_err(format!("Arrow schema: {e}")))?;
        PyCapsule::new_with_value(py, schema, c"arrow_schema")
    }

    /// Each call starts a new scan. The producer ignores `requested_schema`.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let mut stream = self.0.stream();
        let batches = std::iter::from_fn(move || {
            // A consumer can hold the GIL here, and the scan can call Python for credentials.
            // `try_attach` gives `None` at interpreter shutdown. The read then keeps its state.
            Python::try_attach(|py| py.detach(|| next_batch(&mut stream)))
                .unwrap_or_else(|| next_batch(&mut stream))
                .map(|r| r.map_err(|e| ArrowError::ExternalError(Box::new(e))))
        });
        stream_capsule(py, RecordBatchIterator::new(batches, self.0.schema()))
    }

    /// Each call starts a new scan. The iterator gives one `IndexBatch` for each batch.
    fn _batches(&self) -> PyAsyncCloseableIterator {
        let batches = self.0.stream().map(|batch| {
            let batch = PyIndexBatch(batch.map_err(PyIcechunkStoreError::SessionError)?);
            Python::attach(|py| batch.into_py_any(py))
        });
        PyAsyncCloseableIterator::new(Arc::new(Mutex::new(batches.boxed())))
    }
}

/// One record batch of an index table.
/// It exports through the Arrow `PyCapsule` stream interface.
#[pyclass(name = "IndexBatch", module = "icechunk", frozen)]
#[derive(Debug)]
pub(crate) struct PyIndexBatch(RecordBatch);

#[pymethods]
impl PyIndexBatch {
    /// The producer ignores `requested_schema`.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let reader = RecordBatchIterator::new(vec![Ok(self.0.clone())], self.0.schema());
        stream_capsule(py, reader)
    }
}

fn stream_capsule<'py>(
    py: Python<'py>,
    reader: impl RecordBatchReader + Send + 'static,
) -> PyResult<Bound<'py, PyCapsule>> {
    let stream = FFI_ArrowArrayStream::new(Box::new(reader));
    PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
}

/// Blocks on the shared tokio runtime for the next batch. It never touches the GIL.
fn next_batch(
    stream: &mut BoxStream<'static, SessionResult<RecordBatch>>,
) -> Option<SessionResult<RecordBatch>> {
    // `block_on` panics on a thread that runs a tokio runtime.
    if tokio::runtime::Handle::try_current().is_ok() {
        Some(Err(SessionError::capture(SessionErrorKind::Other(
            "index table read from inside a tokio runtime".into(),
        ))))
    } else {
        pyo3_async_runtimes::tokio::get_runtime().block_on(stream.next())
    }
}
