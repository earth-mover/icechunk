use std::sync::Arc;

use arrow_array::{
    RecordBatch, RecordBatchReader, ffi::FFI_ArrowSchema,
    ffi_stream::FFI_ArrowArrayStream,
};
use arrow_schema::{ArrowError, SchemaRef};
use futures::{StreamExt as _, stream::BoxStream};
use icechunk::{ic3::index::table::IndexTableSource, session::SessionResult};
use pyo3::{exceptions::PyValueError, prelude::*, types::PyCapsule};

/// An index as an Arrow table with the columns `value` and `path`.
/// It exports through the Arrow `PyCapsule` stream interface.
#[pyclass(name = "IndexTable", module = "icechunk", frozen)]
#[derive(Debug)]
pub struct PyIndexTable(IndexTableSource);

impl PyIndexTable {
    pub fn new(source: IndexTableSource) -> Self {
        Self(source)
    }
}

#[pymethods]
impl PyIndexTable {
    fn __arrow_c_schema__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let schema = FFI_ArrowSchema::try_from(self.0.schema().as_ref())
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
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
        let reader = IndexBatchReader {
            schema: self.0.schema(),
            stream: self.0.stream(),
            done: false,
        };
        let stream = FFI_ArrowArrayStream::new(Box::new(reader));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

/// Blocks on the shared tokio runtime for each batch. It never touches the GIL.
struct IndexBatchReader {
    schema: SchemaRef,
    stream: BoxStream<'static, SessionResult<RecordBatch>>,
    done: bool,
}

impl Iterator for IndexBatchReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        // `block_on` panics on a thread that runs a tokio runtime.
        let item = if tokio::runtime::Handle::try_current().is_ok() {
            Some(Err(ArrowError::ExternalError(
                "index table read from inside a tokio runtime".into(),
            )))
        } else {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(self.stream.next())
                .map(|r| r.map_err(|e| ArrowError::ExternalError(Box::new(e))))
        };
        self.done = !matches!(item, Some(Ok(_)));
        item
    }
}

impl RecordBatchReader for IndexBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
