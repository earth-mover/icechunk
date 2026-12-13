test_that("create, open, open_or_create and exists", {
  dir <- withr::local_tempdir()
  path <- file.path(dir, "repo")
  expect_false(repository_exists(local_filesystem_storage(path)))
  repo <- create_repository(local_filesystem_storage(path))
  expect_s3_class(repo, "IcechunkRepository")
  expect_true(repository_exists(local_filesystem_storage(path)))
  expect_equal(open_repository(local_filesystem_storage(path))$list_branches(), "main")
  expect_equal(open_or_create_repository(local_filesystem_storage(path))$list_branches(), "main")
  expect_equal(open_or_create_repository(in_memory_storage())$list_branches(), "main")
  expect_error(create_repository(local_filesystem_storage(path)), class = "icechunk_error")
  expect_error(create_repository("not storage"), "IcechunkStorage")
})

test_that("repository config round-trips", {
  cfg <- repository_config(
    inline_chunk_threshold_bytes = 64, get_partial_values_concurrency = 4,
    max_concurrent_requests = 16, compression_level = 5
  )
  expect_s3_class(cfg, "icechunk_repository_config")
  repo <- create_repository(in_memory_storage(), config = cfg)
  expect_equal(unclass(repo$config), list(
    inline_chunk_threshold_bytes = 64L, get_partial_values_concurrency = 4L,
    max_concurrent_requests = 16L, compression_level = 5L
  ))
  defaults <- create_repository(in_memory_storage())$config
  expect_s3_class(defaults, "icechunk_repository_config")
  expect_named(defaults, names(cfg))
  expect_error(repository_config(compression_level = "x"), "whole number")
  # values outside icechunk's ranges are rejected when the config is used
  expect_error(
    create_repository(in_memory_storage(), config = repository_config(compression_level = -1)),
    "invalid repository config"
  )
  expect_error(create_repository(in_memory_storage(), config = list(a = 1)), "repository_config")
})

test_that("branches can be listed, created, reset and deleted", {
  repo <- memory_repo()
  tip <- repo$lookup_branch("main")
  expect_match(tip, "^[0-9A-Z]{20}$")
  repo$create_branch("dev", tip)
  expect_equal(repo$list_branches(), c("dev", "main"))
  expect_equal(repo$lookup_branch("dev"), tip)

  s <- repo$writable_session("dev")
  s$store$set("x/zarr.json", group_json())
  new <- s$commit("on dev")
  expect_equal(repo$lookup_branch("dev"), new)
  repo$reset_branch("dev", tip)
  expect_equal(repo$lookup_branch("dev"), tip)
  # with from_snapshot_id, a reset only applies if the branch has not moved
  expect_error(
    repo$reset_branch("dev", new, from_snapshot_id = new),
    class = "icechunk_conflict_error"
  )
  repo$reset_branch("dev", new, from_snapshot_id = tip)
  expect_equal(repo$lookup_branch("dev"), new)

  repo$delete_branch("dev")
  expect_equal(repo$list_branches(), "main")
  expect_error(repo$delete_branch("main"), class = "icechunk_error")
  expect_error(repo$create_branch("bad", "not-a-snapshot-id"), "snapshot id")
  expect_error(repo$lookup_branch("dev"), class = "icechunk_not_found_error")
})

test_that("tags can be listed, created and deleted", {
  repo <- memory_repo()
  tip <- repo$lookup_branch("main")
  expect_equal(repo$list_tags(), character(0))
  repo$create_tag("v1", tip)
  repo$create_tag("v0", tip)
  expect_equal(repo$list_tags(), c("v0", "v1"))
  expect_equal(repo$lookup_tag("v1"), tip)
  expect_error(repo$create_tag("v1", tip), class = "icechunk_error")
  repo$delete_tag("v0")
  expect_equal(repo$list_tags(), "v1")
  expect_error(repo$lookup_tag("v0"), class = "icechunk_not_found_error")
})

test_that("ancestry returns a data.frame newest first", {
  repo <- memory_repo()
  s <- repo$writable_session("main")
  s$store$set("g/zarr.json", group_json())
  id <- s$commit("second", metadata = list(author = "me", n = 2))
  history <- repo$ancestry(branch = "main")
  expect_s3_class(history, "data.frame")
  expect_named(history, c("id", "parent_id", "message", "written_at", "metadata"))
  expect_equal(nrow(history), 3)
  expect_equal(history$id[1], id)
  expect_equal(history$parent_id[1], history$id[2])
  expect_true(is.na(history$parent_id[3]))
  expect_equal(history$message[1:2], c("second", "root group"))
  expect_s3_class(history$written_at, "POSIXct")
  expect_equal(history$metadata[[1]], list(author = "me", n = 2L))
  expect_equal(nrow(repo$ancestry(snapshot_id = history$id[2])), 2)
  expect_error(repo$ancestry(), "exactly one")
})

test_that("read-only sessions open at a branch, tag, snapshot or time", {
  repo <- memory_repo()
  first <- repo$lookup_branch("main")
  repo$create_tag("t", first)
  s <- repo$writable_session("main")
  s$store$set("g/zarr.json", group_json())
  second <- s$commit("second")

  expect_equal(repo$readonly_session(branch = "main")$snapshot_id, second)
  expect_equal(repo$readonly_session(tag = "t")$snapshot_id, first)
  expect_equal(repo$readonly_session(snapshot_id = first)$snapshot_id, first)
  expect_false(repo$readonly_session(tag = "t")$store$exists("g/zarr.json"))
  expect_true(repo$readonly_session(branch = "main")$store$exists("g/zarr.json"))
  # read-only sessions are detached from refs, even when opened at a branch
  expect_null(repo$readonly_session(tag = "t")$branch)
  expect_null(repo$readonly_session(branch = "main")$branch)
  expect_error(repo$readonly_session(tag = "nope"), class = "icechunk_not_found_error")
  expect_error(repo$readonly_session(), "exactly one")
  expect_error(repo$readonly_session(branch = "main", tag = "t"), "exactly one")
  expect_error(repo$readonly_session(tag = "t", as_of = Sys.time()), "as_of")
})

test_that("a read-only session opens a branch as of a time", {
  repo <- memory_repo()
  first <- repo$lookup_branch("main")
  Sys.sleep(0.05)
  between <- Sys.time()
  Sys.sleep(0.05)
  s <- repo$writable_session("main")
  s$store$set("g/zarr.json", group_json())
  s$commit("second")
  expect_equal(repo$readonly_session(branch = "main", as_of = between)$snapshot_id, first)
})

test_that("printing a repository lists branches and tags", {
  repo <- memory_repo()
  repo$create_tag("v1", repo$lookup_branch("main"))
  expect_output(print(repo), "branches: main")
  expect_output(print(repo), "tags: +v1")
})

test_that("open and open_or_create accept a repository config", {
  st <- in_memory_storage()
  create_repository(st)
  cfg <- repository_config(inline_chunk_threshold_bytes = 128)
  expect_equal(open_repository(st, config = cfg)$config$inline_chunk_threshold_bytes, 128L)
  expect_equal(
    open_or_create_repository(st, config = cfg)$config$inline_chunk_threshold_bytes,
    128L
  )
  expect_error(open_repository(st, config = "x"), "repository_config")
})
