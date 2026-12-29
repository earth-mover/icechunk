test_that("set, get, exists, getsize and delete", {
  repo <- memory_repo()
  kv <- repo$writable_session("main")$store
  expect_s3_class(kv, "IcechunkStore")
  expect_false(kv$read_only)
  meta <- charToRaw(paste0(
    '{"zarr_format":3,"node_type":"array","shape":[4],"data_type":"uint8",',
    '"chunk_grid":{"name":"regular","configuration":{"chunk_shape":[4]}},',
    '"chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},',
    '"fill_value":0,"codecs":[{"name":"bytes"}],"attributes":{}}'
  ))
  kv$set("a/zarr.json", meta)
  kv$set("a/c/0", as.raw(1:4))
  expect_true(kv$exists("a/c/0"))
  expect_false(kv$exists("a/c/1"))
  expect_equal(kv$get("a/c/0"), as.raw(1:4))
  expect_null(kv$get("a/c/1"))
  expect_null(kv$get("missing/zarr.json"))
  expect_equal(kv$getsize("a/c/0"), 4)
  expect_equal(rawToChar(kv$get("a/zarr.json")), rawToChar(meta))
  kv$delete("a/c/0")
  expect_false(kv$exists("a/c/0"))
  expect_silent(kv$delete("a/c/0"))
})

test_that("byte-range reads", {
  repo <- memory_repo()
  kv <- repo$writable_session("main")$store
  # inline chunks and metadata are both byte-addressable; use metadata
  kv$set("g/zarr.json", group_json('{"padding":"0123456789"}'))
  full <- kv$get("g/zarr.json")
  n <- length(full)
  expect_equal(kv$get("g/zarr.json", offset = 2, length = 5), full[3:7])
  expect_equal(kv$get("g/zarr.json", offset = 10), full[11:n])
  expect_equal(kv$get("g/zarr.json", suffix = 4), full[(n - 3):n])
  expect_equal(kv$get("g/zarr.json", offset = -4), full[(n - 3):n])
  expect_equal(kv$get("g/zarr.json", length = 3), full[1:3])
  expect_error(kv$get("g/zarr.json", offset = 1, suffix = 2), "suffix")
  expect_error(kv$get("g/zarr.json", offset = 1.5), "whole number")
})

test_that("get_many returns values and NULLs by key", {
  repo <- memory_repo()
  kv <- repo$writable_session("main")$store
  kv$set("g/zarr.json", group_json())
  out <- kv$get_many(c("zarr.json", "g/zarr.json", "nope/zarr.json"))
  expect_named(out, c("zarr.json", "g/zarr.json", "nope/zarr.json"))
  expect_equal(out[["g/zarr.json"]], group_json())
  expect_null(out[["nope/zarr.json"]])
})

test_that("listing keys, prefixes and directories", {
  repo <- memory_repo()
  kv <- repo$writable_session("main")$store
  kv$set("a/zarr.json", group_json())
  kv$set("a/b/zarr.json", group_json())
  kv$set("c/zarr.json", group_json())
  expect_equal(kv$list(), c("a/b/zarr.json", "a/zarr.json", "c/zarr.json", "zarr.json"))
  expect_equal(kv$list_prefix("a"), c("a/b/zarr.json", "a/zarr.json"))
  expect_false(kv$exists("a"))
  expect_equal(kv$list_dir(""), c("a", "c", "zarr.json"))
  expect_equal(kv$list_dir("a"), c("b", "zarr.json"))
  kv$delete_dir("a")
  expect_equal(kv$list(), c("c/zarr.json", "zarr.json"))
})

test_that("invalid input is rejected", {
  repo <- memory_repo()
  kv <- repo$writable_session("main")$store
  expect_error(kv$set("g/zarr.json", "not raw"), "raw vector")
  expect_error(kv$set("g/zarr.json", charToRaw("{not json")), class = "icechunk_error")
  expect_error(kv$set(".zgroup", charToRaw("{}")), class = "icechunk_error")
  expect_error(kv$get(c("a", "b")), "single string")
  expect_error(kv$get_many(1), "character vector")
})

test_that("set_if_not_exists does not overwrite", {
  repo <- memory_repo()
  kv <- repo$writable_session("main")$store
  kv$set_if_not_exists("g/zarr.json", group_json('{"v":1}'))
  kv$set_if_not_exists("g/zarr.json", group_json('{"v":2}'))
  expect_match(rawToChar(kv$get("g/zarr.json")), '"v":1')
})

test_that("stores print", {
  repo <- memory_repo()
  expect_output(print(repo$readonly_session(branch = "main")$store), "read-only")
})

test_that("store errors other than a missing key are signalled", {
  kv <- memory_repo()$writable_session("main")$store
  expect_error(kv$get("not-a-zarr-key"), class = "icechunk_error")
  expect_error(kv$get_many(c("zarr.json", "not-a-zarr-key")), class = "icechunk_error")
  expect_error(kv$exists("c/0"), class = "icechunk_error")
  expect_error(kv$get("zarr.json", offset = -1, length = 2), "non-negative")
  expect_error(kv$set_if_not_exists("zarr.json", "text"), "raw vector")
})

test_that("stores print their mode, or that they are closed", {
  repo <- memory_repo()
  expect_output(print(repo$readonly_session(branch = "main")$store), "read-only")
  kv <- repo$writable_session("main")$store
  expect_output(print(kv), "writable")
  kv$close()
  expect_output(print(kv), "closed")
})
