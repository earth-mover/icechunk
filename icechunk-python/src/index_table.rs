use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use pyo3_arrow::PyTable;

/// An index as an Arrow table with the columns `value` and `path`.
/// It exports through the Arrow `PyCapsule` stream interface.
#[pyclass(name = "IndexTable", module = "icechunk", frozen)]
#[derive(Debug)]
pub struct PyIndexTable(Py<PyTable>);

impl PyIndexTable {
    pub fn new(py: Python<'_>, table: PyTable) -> PyResult<Self> {
        Ok(Self(Py::new(py, table)?))
    }
}

// `PyTable` keeps its dunder methods private, so these call them on the Python object.
#[pymethods]
impl PyIndexTable {
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.0.bind(py).call_method0("__arrow_c_schema__")
    }

    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.0.bind(py).call_method1("__arrow_c_stream__", (requested_schema,))
    }
}
