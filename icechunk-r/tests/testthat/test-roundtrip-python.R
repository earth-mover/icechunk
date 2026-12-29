skip_if_not_installed("pizzarr")

test_that("data written from R is read by icechunk-python, and back", {
  py <- skip_if_no_python_icechunk()
  script <- python_script("roundtrip_check.py")
  dir <- withr::local_tempdir()
  path <- file.path(dir, "repo")

  repo <- create_repository(local_filesystem_storage(path))
  session <- repo$writable_session("main")
  store <- as_pizzarr_store(session)
  g <- pizzarr::zarr_create_group(store, zarr_format = 3L)
  g$get_attrs()$set_item("source", "R")
  x <- array(as.double(1:24), dim = c(2, 3, 4))
  g$create_dataset("values",
    data = x, shape = dim(x), chunks = c(1L, 3L, 2L), dtype = "<f8",
    dimension_names = c("a", "b", "c")
  )
  id <- session$commit("written by R", metadata = list(author = "R"))

  out <- system2(py, c(shQuote(script), shQuote(path), id, shQuote("written by R")),
    stdout = TRUE, stderr = TRUE
  )
  status <- attr(out, "status")
  expect_true(is.null(status) || status == 0L, info = paste(out, collapse = "\n"))

  # Python's commit on branch from-python is visible from R
  repo2 <- open_repository(local_filesystem_storage(path))
  expect_true("from-python" %in% repo2$list_branches())
  py_id <- repo2$lookup_branch("from-python")
  expect_equal(py_id, tail(out, 1))
  expect_equal(repo2$ancestry(branch = "from-python")$message[1], "from python")
  from_python <- repo2$readonly_session(branch = "from-python")
  g2 <- pizzarr::zarr_open_group(as_pizzarr_store(from_python), mode = "r")
  expect_equal(
    g2$get_item("int_values")$get_item("...")$data,
    matrix(0:5, nrow = 2, byrow = TRUE),
    ignore_attr = TRUE
  )
  expect_equal(g2$get_item("values")$get_item("...")$data, x, ignore_attr = TRUE)
})
