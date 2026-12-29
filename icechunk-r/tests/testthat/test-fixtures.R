# The fixture repository is written by tools/make_fixtures.py with icechunk-python and
# xarray: two commits on main, tag v1 and branch dev at the first commit.

test_that("the fixture opens with the expected refs and history", {
  repo <- fixture_repo()
  expect_equal(repo$list_branches(), c("dev", "main"))
  expect_equal(repo$list_tags(), "v1")
  history <- repo$ancestry(branch = "main")
  expect_equal(history$message, c("second commit", "first commit", "Repository initialized"))
  expect_equal(repo$lookup_tag("v1"), history$id[2])
  expect_equal(repo$lookup_branch("dev"), history$id[2])
  expect_equal(repo$lookup_branch("main"), history$id[1])
  expect_equal(history$metadata[[2]]$author, "make_fixtures.py")
})

test_that("fixture keys and listings", {
  kv <- fixture_repo()$readonly_session(tag = "v1")$store
  expect_true(kv$read_only)
  expect_setequal(kv$list_dir(""), c("lat", "lon", "temperature", "time", "zarr.json"))
  expect_equal(kv$list_dir("temperature"), c("c", "zarr.json"))
  expect_equal(
    kv$list_prefix("temperature"),
    c("temperature/c/0/0/0", "temperature/c/1/0/0", "temperature/zarr.json")
  )
  # icechunk only lists prefixes that name a group or array
  expect_error(kv$list_prefix("temperature/c"), class = "icechunk_error")
  meta <- jsonlite::fromJSON(rawToChar(kv$get("temperature/zarr.json")))
  expect_equal(meta$shape, c(4, 3, 5))
  expect_equal(meta$data_type, "float32")
  expect_equal(meta$dimension_names, c("time", "lat", "lon"))
  root <- jsonlite::fromJSON(rawToChar(kv$get("zarr.json")))
  expect_equal(root$attributes$version, 1)
})

test_that("main and v1 differ by the second commit", {
  repo <- fixture_repo()
  v1 <- jsonlite::fromJSON(rawToChar(repo$readonly_session(tag = "v1")$store$get("zarr.json")))
  kv <- repo$readonly_session(branch = "main")$store
  main <- jsonlite::fromJSON(rawToChar(kv$get("zarr.json")))
  expect_equal(v1$attributes$version, 1)
  expect_equal(main$attributes$version, 2)
})
