# Locate a Python interpreter with icechunk, zarr and numpy installed.
# Set ICECHUNK_R_PYTHON to choose one explicitly.
find_python <- function() {
  candidates <- c(Sys.getenv("ICECHUNK_R_PYTHON"), Sys.which(c("python3", "python")))
  candidates <- unique(candidates[nzchar(candidates)])
  for (py in candidates) {
    ok <- suppressWarnings(system2(
      py, c("-c", shQuote("import icechunk, zarr, numpy")),
      stdout = FALSE, stderr = FALSE
    ))
    if (identical(ok, 0L)) return(py)
  }
  NULL
}

skip_if_no_python_icechunk <- function() {
  py <- find_python()
  if (is.null(py)) {
    testthat::skip("Python with icechunk, zarr and numpy not found (set ICECHUNK_R_PYTHON)")
  }
  py
}

python_script <- function(name) {
  normalizePath(testthat::test_path("python", name))
}
