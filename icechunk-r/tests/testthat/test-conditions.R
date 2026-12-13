test_that("errors carry the icechunk class hierarchy", {
  repo <- memory_repo()
  err <- expect_error(repo$lookup_branch("missing"), class = "icechunk_not_found_error")
  expect_s3_class(err, "icechunk_error")
  expect_s3_class(err, "error")
  expect_match(conditionMessage(err), "missing")
  expect_no_match(conditionMessage(err), "context:")
})

test_that("opening a missing repository is a not-found error", {
  dir <- withr::local_tempdir()
  expect_error(open_repository(local_filesystem_storage(dir)), class = "icechunk_not_found_error")
})

test_that("a Rust panic becomes an icechunk_error and R keeps running", {
  err <- expect_error(test_hook("ic_debug_panic")("kaboom"), class = "icechunk_error")
  expect_match(conditionMessage(err), "kaboom")
  err <- expect_error(
    test_hook("ic_debug_panic_async")(),
    class = "icechunk_error"
  )
  expect_match(conditionMessage(err), "async panic")
  # still alive and working
  expect_true(memory_repo()$is_open())
})

test_that("use after close raises icechunk_closed_handle_error for every class", {
  storage <- in_memory_storage()
  repo <- create_repository(storage)
  session <- repo$readonly_session(branch = "main")
  store <- session$store

  store$close()
  expect_false(store$is_open())
  expect_error(store$list(), class = "icechunk_closed_handle_error")

  session$close()
  expect_error(session$snapshot_id, class = "icechunk_closed_handle_error")
  expect_error(session$commit("x"), class = "icechunk_closed_handle_error")

  repo$close()
  expect_error(repo$list_branches(), class = "icechunk_closed_handle_error")

  storage$close()
  expect_error(open_repository(storage), class = "icechunk_closed_handle_error")

  # closing twice is fine, and printing a closed object does not error
  expect_silent(repo$close())
  expect_output(print(repo), "closed")
})

test_that("closing a parent does not invalidate children", {
  storage <- in_memory_storage()
  repo <- create_repository(storage)
  storage$close()
  expect_equal(repo$list_branches(), "main")
  session <- repo$writable_session("main")
  store <- session$store
  repo$close()
  session$close()
  store$set("zarr.json", group_json())
  expect_true(store$exists("zarr.json"))
})

test_that("handles restored from a saved session are reported as closed", {
  repo <- memory_repo()
  path <- withr::local_tempfile(fileext = ".rds")
  saveRDS(repo, path)
  restored <- readRDS(path)
  expect_error(restored$list_branches(), class = "icechunk_closed_handle_error")
})

test_that("concurrent commits on one branch raise icechunk_conflict_error", {
  repo <- memory_repo()
  a <- repo$writable_session("main")
  b <- repo$writable_session("main")
  a$store$set("a/zarr.json", group_json())
  b$store$set("b/zarr.json", group_json())
  a$commit("first writer")
  err <- expect_error(b$commit("second writer"), class = "icechunk_conflict_error")
  expect_s3_class(err, "icechunk_error")
  # the loser can discard and retry on a fresh session
  b$discard_changes()
  c <- repo$writable_session("main")
  c$store$set("b/zarr.json", group_json())
  expect_type(c$commit("retry"), "character")
})

test_that("conditions can be caught by the root class", {
  repo <- memory_repo()
  caught <- tryCatch(repo$lookup_tag("nope"), icechunk_error = function(e) "caught")
  expect_equal(caught, "caught")
})

test_that("futures built before entering the runtime still find a reactor", {
  # Regression: a Tokio timer built in argument position used to panic with
  # "no reactor running" on the first call in a fresh process.
  expect_true(test_hook("ic_debug_sleep")(0.01))
})

test_that("committing to a branch deleted meanwhile is a not-found error", {
  repo <- memory_repo()
  repo$create_branch("dev", repo$lookup_branch("main"))
  s <- repo$writable_session("dev")
  s$store$set("g/zarr.json", group_json())
  repo$delete_branch("dev")
  expect_error(s$commit("too late"), class = "icechunk_not_found_error")
})

test_that("a storage failure during commit is a storage error", {
  skip_on_os("windows") # directory permissions
  skip_if(identical(Sys.info()[["effective_user"]], "root"), "root ignores permissions")
  dir <- withr::local_tempdir()
  repo <- create_repository(local_filesystem_storage(dir))
  s <- repo$writable_session("main")
  s$store$set("g/zarr.json", group_json())
  dirs <- c(dir, file.path(dir, list.dirs(dir, full.names = FALSE, recursive = FALSE)))
  Sys.chmod(dirs, "0500")
  withr::defer(Sys.chmod(dirs, "0755"))
  expect_error(s$commit("read-only disk"), class = "icechunk_storage_error")
})

test_that("conditions mirror icechunk-python's error classes and codes", {
  repo <- memory_repo()
  tip <- repo$lookup_branch("main")
  expect_condition_kind <- function(expr, class, kind) {
    err <- expect_error(expr, class = class)
    expect_s3_class(err, "icechunk_error")
    expect_equal(err$kind, kind)
    expect_true(kind %in% icechunk_error_kinds())
    invisible(err)
  }
  expect_condition_kind(
    repo$lookup_branch("nope"), "icechunk_ref_not_found_error", "ref-not-found"
  )
  repo$create_branch("dev", tip)
  expect_condition_kind(
    repo$create_branch("dev", tip), "icechunk_already_exists_error", "branch-already-exists"
  )
  repo$create_tag("v1", tip)
  expect_condition_kind(
    repo$create_tag("v1", tip), "icechunk_already_exists_error", "tag-already-exists"
  )
  expect_condition_kind(
    repo$delete_branch("main"), "icechunk_session_state_error", "cannot-delete-main"
  )
  expect_condition_kind(
    repo$create_branch("x", "not-an-id"), "icechunk_invalid_input_error", "invalid-snapshot-id"
  )
  expect_condition_kind(
    repo$readonly_session(snapshot_id = "AAAAAAAAAAAAAAAAAAAA"),
    "icechunk_snapshot_not_found_error", "snapshot-not-found"
  )
  expect_condition_kind(
    open_repository(in_memory_storage()),
    "icechunk_repository_not_found_error", "repository-not-found"
  )
  ro <- repo$readonly_session(branch = "main")
  expect_condition_kind(
    ro$store$set("zarr.json", group_json()), "icechunk_read_only_error", "read-only-store"
  )
  expect_condition_kind(
    ro$commit("no"), "icechunk_session_state_error", "commit-not-allowed"
  )
  kv <- repo$writable_session("main")$store
  expect_condition_kind(
    kv$get("not-a-zarr-key"), "icechunk_invalid_input_error", "invalid-key"
  )
  expect_condition_kind(
    kv$getsize("nope/zarr.json"), "icechunk_node_not_found_error", "node-not-found"
  )
  expect_condition_kind(
    repo$reset_branch("dev", tip, from_snapshot_id = "AAAAAAAAAAAAAAAAAAAA"),
    "icechunk_conflict_error", "branch-update-conflict"
  )
})

test_that("a commit conflict carries the snapshot ids", {
  repo <- memory_repo()
  a <- repo$writable_session("main")
  b <- repo$writable_session("main")
  a$store$set("a/zarr.json", group_json())
  b$store$set("b/zarr.json", group_json())
  first <- a$commit("first")
  err <- expect_error(b$commit("second"), class = "icechunk_conflict_error")
  expect_equal(err$kind, "commit-conflict")
  expect_equal(err$actual_parent, first)
  expect_match(err$expected_parent, "^[0-9A-Z]{20}$")
})

test_that("icechunk_error_kinds() lists Python's codes and the R-only ones", {
  kinds <- icechunk_error_kinds()
  expect_type(kinds, "character")
  expect_true(all(c("commit-conflict", "unknown", "closed-handle", "write-cancelled") %in% kinds))
  expect_false(anyDuplicated(kinds) > 0)
})
