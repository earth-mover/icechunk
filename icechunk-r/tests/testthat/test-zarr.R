skip_if_not_installed("zarr")

test_that("the zarr package reads the Python-written fixture", {
  skip_if_not_installed("bit64") # the fixture's int64 `time` coordinate
  repo <- fixture_repo()
  store <- as_zarr_store(repo$readonly_session(tag = "v1"))
  expect_s3_class(store, "zarr_store")
  expect_true(store$read_only)
  expect_false(store$supports_writes)

  z <- zarr::zarr$new(store)
  temp <- z[["/temperature"]]
  expect_equal(temp[], fixture_temperature(), ignore_attr = TRUE)
  expect_equal(temp[2:3, 1, 1:2], fixture_temperature()[2:3, 1, 1:2], ignore_attr = TRUE)
  expect_equal(z[["/lat"]][], c(10, 20, 30), ignore_attr = TRUE)

  main <- zarr::zarr$new(as_zarr_store(repo$readonly_session(branch = "main")))
  expect_equal(main[["/temperature"]][][1, 1, 1], -1)
})

test_that("zarr_store methods map onto the Icechunk store", {
  store <- as_zarr_store(fixture_repo()$readonly_session(branch = "main"))
  expect_equal(store$get_metadata("/")$attributes$title, "icechunk-r fixture")
  expect_equal(store$get_metadata("temperature/")$shape, c(4L, 3L, 5L))
  expect_null(store$get_metadata("nope/"))
  expect_setequal(store$list_dir(""), c("lat", "lon", "temperature", "time", "zarr.json"))
  expect_equal(store$list_chunks("temperature/"), c("temperature/c/0/0/0", "temperature/c/1/0/0"))
  full <- store$get("temperature/zarr.json")
  expect_equal(store$get("temperature/zarr.json", byte_range = c(2, 10)), full[3:10])
  expect_equal(store$get("temperature/zarr.json", byte_range = 5), full[6:length(full)])
  expect_equal(store$get("temperature/zarr.json", byte_range = -3), tail(full, 3))
  expect_length(store$get_many(c("zarr.json", "nope/zarr.json")), 2)
  expect_true(store$exists("zarr.json"))
  expect_equal(store$getsize("temperature/zarr.json"), length(full))
  expect_error(as_zarr_store(1), "IcechunkSession or IcechunkStore")
})

test_that("zarr_store listing methods and fields", {
  store <- as_zarr_store(fixture_repo()$readonly_session(branch = "main")$store)
  expect_true("temperature/zarr.json" %in% store$list())
  expect_true("temperature/c/0/0/0" %in% store$list_prefix("temperature"))
  expect_equal(store$friendlyClassName, "Icechunk session (read-only)")
  expect_equal(store$separator, "/")
})
