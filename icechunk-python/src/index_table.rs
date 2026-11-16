use std::sync::{Arc, Mutex};

use crate::errors::PyIcechunkStoreError;
use arrow_array::{
    RecordBatch, RecordBatchIterator, RecordBatchReader, ffi_stream::FFI_ArrowArrayStream,
};
use arrow_schema::{ArrowError, SchemaRef, ffi::FFI_ArrowSchema};
use futures::{StreamExt as _, stream::BoxStream};
use icechunk::{
    ic3::index::table::IndexTableSource,
    session::{SessionError, SessionErrorKind, SessionResult},
};
use pyo3::{
    exceptions::{PyStopIteration, PyValueError},
    prelude::*,
    types::PyCapsule,
};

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
        let reader =
            IndexBatchReader { schema: self.0.schema(), stream: self.0.stream() };
        stream_capsule(py, reader)
    }

    /// Each call starts a new scan.
    fn batches(&self) -> PyIndexBatches {
        PyIndexBatches(Mutex::new(self.0.stream()))
    }
}

/// An iterator over the record batches of one scan.
/// The `Mutex` lets a frozen class advance its stream.
#[pyclass(name = "IndexBatches", module = "icechunk", frozen)]
pub(crate) struct PyIndexBatches(Mutex<BoxStream<'static, SessionResult<RecordBatch>>>);

#[pymethods]
impl PyIndexBatches {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<PyIndexBatch> {
        let next = py.detach(|| {
            // A panic left the stream in an unknown state.
            let Ok(mut stream) = self.0.lock() else {
                return Some(Err(SessionError::capture(SessionErrorKind::Other(
                    "index batch iterator is poisoned by an earlier panic".into(),
                ))));
            };
            next_batch(&mut stream)
        });
        match next {
            Some(Ok(batch)) => Ok(PyIndexBatch(batch)),
            Some(Err(e)) => Err(PyIcechunkStoreError::SessionError(e).into()),
            None => Err(PyStopIteration::new_err(())),
        }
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

/// Reads the batches of one scan through `next_batch`.
struct IndexBatchReader {
    schema: SchemaRef,
    stream: BoxStream<'static, SessionResult<RecordBatch>>,
}

impl Iterator for IndexBatchReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        // A consumer can hold the GIL here, and the scan can call Python for credentials.
        // `try_attach` gives `None` at interpreter shutdown. The read then keeps its state.
        Python::try_attach(|py| py.detach(|| next_batch(&mut self.stream)))
            .unwrap_or_else(|| next_batch(&mut self.stream))
            .map(|r| r.map_err(|e| ArrowError::ExternalError(Box::new(e))))
    }
}

impl RecordBatchReader for IndexBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
