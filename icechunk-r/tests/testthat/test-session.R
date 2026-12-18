test_that("writable sessions track changes and commit", {
  repo <- memory_repo()
  s <- repo$writable_session("main")
  expect_false(s$read_only)
  expect_equal(s$branch, "main")
  expect_false(s$has_uncommitted_changes)
  s$store$set("g/zarr.json", group_json())
  expect_true(s$has_uncommitted_changes)
  before <- s$snapshot_id
  id <- s$commit("add g", metadata = list(author = "me"))
  expect_match(id, "^[0-9A-Z]{20}$")
  expect_false(identical(id, before))
  expect_equal(s$snapshot_id, id)
  expect_false(s$has_uncommitted_changes)
  expect_equal(repo$lookup_branch("main"), id)
  # icechunk makes a session read-only once it has committed
  expect_true(s$read_only)
  expect_error(s$store$set("h/zarr.json", group_json()), class = "icechunk_error")
})

test_that("empty commits are rejected unless allowed", {
  repo <- memory_repo()
  s <- repo$writable_session("main")
  expect_error(s$commit("nothing"), class = "icechunk_error")
  s2 <- repo$writable_session("main")
  expect_type(s2$commit("nothing", allow_empty = TRUE), "character")
})

test_that("discard_changes drops uncommitted writes", {
  repo <- memory_repo()
  s <- repo$writable_session("main")
  kv <- s$store
  kv$set("g/zarr.json", group_json())
  s$discard_changes()
  expect_false(s$has_uncommitted_changes)
  expect_false(kv$exists("g/zarr.json"))
})

test_that("read-only sessions cannot write or commit", {
  repo <- memory_repo()
  s <- repo$readonly_session(branch = "main")
  expect_true(s$read_only)
  expect_error(s$store$set("g/zarr.json", group_json()), class = "icechunk_error")
  expect_error(s$commit("x"), class = "icechunk_error")
})

test_that("commit validates its arguments", {
  repo <- memory_repo()
  s <- repo$writable_session("main")
  expect_error(s$commit(1), "single string")
  expect_error(s$commit("x", metadata = list(1, 2)), "named list")
  expect_error(s$commit("x", allow_empty = NA), "TRUE or FALSE")
})

test_that("sessions print", {
  repo <- memory_repo()
  expect_output(print(repo$writable_session("main")), "writable")
  expect_output(print(repo$readonly_session(branch = "main")), "read-only")
})

test_that("an empty metadata list commits as an empty object", {
  repo <- memory_repo()
  s <- repo$writable_session("main")
  s$store$set("g/zarr.json", group_json())
  s$commit("no metadata", metadata = list())
  expect_equal(repo$ancestry(branch = "main")$metadata[[1]], setNames(list(), character()))
})

test_that("a closed session prints as closed", {
  s <- memory_repo()$readonly_session(branch = "main")
  s$close()
  expect_output(print(s), "closed")
})
