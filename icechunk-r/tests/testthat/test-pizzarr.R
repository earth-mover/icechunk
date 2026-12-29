skip_if_not_installed("pizzarr")

test_that("pizzarr reads the Python-written fixture with matching values", {
  repo <- fixture_repo()
  store <- as_pizzarr_store(repo$readonly_session(tag = "v1"))
  expect_s3_class(store, "Store")
  expect_s3_class(store, "IcechunkPizzarrStore")
  expect_null(store$get_store_identifier())
  expect_false(store$is_writeable())

  g <- pizzarr::zarr_open_group(store, mode = "r")
  attrs <- g$get_attrs()$to_list()
  expect_equal(attrs$title, "icechunk-r fixture")
  expect_equal(attrs$version, 1)

  temp <- g$get_item("temperature")
  expect_equal(temp$get_shape(), c(4, 3, 5))
  values <- temp$get_item("...")$data
  expect_equal(values, fixture_temperature(), ignore_attr = TRUE)
  expect_equal(values[4, 3, 5], 29.5)
  expect_equal(g$get_item("lat")$get_item("...")$data, c(10, 20, 30), ignore_attr = TRUE)
  expect_equal(g$get_item("lon")$get_item("...")$data, c(0, 2, 4, 6, 8), ignore_attr = TRUE)
})

test_that("pizzarr sees the second commit on main", {
  repo <- fixture_repo()
  main <- repo$readonly_session(branch = "main")
  g <- pizzarr::zarr_open_group(as_pizzarr_store(main), mode = "r")
  expect_equal(g$get_attrs()$to_list()$version, 2)
  values <- g$get_item("temperature")$get_item("...")$data
  expected <- fixture_temperature()
  expected[1, 1, 1] <- -1
  expect_equal(values, expected, ignore_attr = TRUE)
})

test_that("store contract: KeyError, contains_item, listdir, rmdir", {
  repo <- fixture_repo()
  store <- as_pizzarr_store(repo$readonly_session(branch = "main"))
  expect_error(store$get_item("nope/zarr.json"), "KeyError: nope/zarr.json")
  expect_true(store$contains_item("temperature/zarr.json"))
  expect_false(store$contains_item("temperature/.zarray"))
  expect_false(store$contains_item("nope"))
  expect_equal(store$listdir(), c("lat", "lon", "temperature", "time", "zarr.json"))
  expect_equal(store$listdir(""), store$listdir(NA))
  expect_equal(store$listdir("temperature"), c("c", "zarr.json"))
})

test_that("pizzarr writes through a writable session and commits", {
  repo <- create_repository(in_memory_storage())
  session <- repo$writable_session("main")
  store <- as_pizzarr_store(session)
  expect_true(store$is_writeable())

  g <- pizzarr::zarr_create_group(store, zarr_format = 3L)
  g$get_attrs()$set_item("source", "R")
  x <- array(as.double(1:24), dim = c(2, 3, 4))
  g$create_dataset("values",
    data = x, shape = dim(x), chunks = c(1L, 3L, 2L), dtype = "<f8",
    dimension_names = c("a", "b", "c")
  )
  expect_true(session$has_uncommitted_changes)
  id <- session$commit("from pizzarr")

  old <- repo$readonly_session(snapshot_id = id)
  g2 <- pizzarr::zarr_open_group(as_pizzarr_store(old), mode = "r")
  expect_equal(g2$get_attrs()$to_list()$source, "R")
  expect_equal(g2$get_item("values")$get_item("...")$data, x, ignore_attr = TRUE)
  kv <- repo$readonly_session(branch = "main")$store
  meta <- jsonlite::fromJSON(rawToChar(kv$get("values/zarr.json")))
  expect_equal(meta$dimension_names, c("a", "b", "c"))
})

test_that("overwriting an array goes through rmdir and delete", {
  repo <- create_repository(in_memory_storage())
  session <- repo$writable_session("main")
  store <- as_pizzarr_store(session)
  pizzarr::zarr_create_group(store, zarr_format = 3L)
  pizzarr::zarr_create_array(
    data = array(1:4, dim = 4), shape = 4L, chunks = 2L, dtype = "<i4",
    store = store, path = "a", zarr_format = 3L
  )
  pizzarr::zarr_create_array(
    data = array(5:10, dim = 6), shape = 6L, chunks = 3L, dtype = "<i4",
    store = store, path = "a", zarr_format = 3L, overwrite = TRUE
  )
  session$commit("overwrite")
  main <- repo$readonly_session(branch = "main")
  a <- pizzarr::zarr_open_array(as_pizzarr_store(main), path = "a", mode = "r")
  expect_equal(a$get_item("...")$data, 5:10, ignore_attr = TRUE)
  expect_equal(main$store$list_prefix("a"), c("a/c/0", "a/c/1", "a/zarr.json"))
})

test_that("Zarr v2 writes fail with a clear message", {
  repo <- create_repository(in_memory_storage())
  store <- as_pizzarr_store(repo$writable_session("main"))
  expect_error(
    pizzarr::zarr_create(shape = 4L, chunks = 2L, dtype = "<i4", store = store, path = "v2"),
    "zarr_format = 3L"
  )
})

test_that("as_pizzarr_store accepts sessions and stores only", {
  repo <- memory_repo()
  expect_s3_class(as_pizzarr_store(repo$readonly_session(branch = "main")$store), "Store")
  expect_error(as_pizzarr_store(repo), "IcechunkSession or IcechunkStore")
})

test_that("pizzarr store writes text, deletes items and refuses renames", {
  store <- as_pizzarr_store(memory_repo()$writable_session("main"))
  store$set_item("g/zarr.json", c('{"zarr_format":3,', '"node_type":"group","attributes":{}}'))
  expect_true(store$contains_item("g/zarr.json"))
  store$delete_item("g/zarr.json")
  expect_false(store$contains_item("g/zarr.json"))
  expect_error(store$rename("a", "b"), "do not support rename")
  expect_null(store$close())
})

test_that("optional packages are checked before use", {
  expect_error(icechunk:::check_installed("notapackage", "f()"), "f\\(\\) needs the notapackage")
})

test_that("pizzarr decodes the public ERA5 sample repository (network)", {
  skip_without_network()
  repo <- open_repository(s3_storage(
    bucket = "icechunk-public-data", prefix = "v1/era5_weatherbench2",
    region = "us-east-1", anonymous = TRUE
  ))
  session <- repo$readonly_session(branch = "main")
  g <- pizzarr::zarr_open_group(as_pizzarr_store(session), path = "1x721x1440", mode = "r")
  lat <- g$get_item("latitude")$get_item("...")$data
  expect_equal(range(lat), c(-90, 90))
})
