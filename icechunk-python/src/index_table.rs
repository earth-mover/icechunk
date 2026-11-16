use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{
    RecordBatch, RecordBatchIterator, RecordBatchReader, ffi_stream::FFI_ArrowArrayStream,
};
use arrow_schema::{ArrowError, SchemaRef};
use futures::{StreamExt as _, stream::BoxStream};
use icechunk::{ic3::index::table::IndexTableSource, session::SessionResult};
use pyo3::{
    exceptions::{PyRuntimeError, PyStopIteration},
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
            let mut stream = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            next_batch(&mut stream)
        });
        match next {
            Some(Ok(batch)) => Ok(PyIndexBatch(batch)),
            Some(Err(e)) => Err(PyRuntimeError::new_err(e.to_string())),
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
) -> Option<Result<RecordBatch, ArrowError>> {
    // `block_on` panics on a thread that runs a tokio runtime.
    if tokio::runtime::Handle::try_current().is_ok() {
        Some(Err(ArrowError::ExternalError(
            "index table read from inside a tokio runtime".into(),
        )))
    } else {
        pyo3_async_runtimes::tokio::get_runtime()
            .block_on(stream.next())
            .map(|r| r.map_err(|e| ArrowError::ExternalError(Box::new(e))))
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
        next_batch(&mut self.stream)
    }
}

impl RecordBatchReader for IndexBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
