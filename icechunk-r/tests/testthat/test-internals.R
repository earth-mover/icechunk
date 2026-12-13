# Checks of the Rust layer's own validation, reached through the internal `ic_*` functions
# with arguments that the exported R functions never pass, and of interrupt handling.

ic <- function(f, ...) icechunk:::.ic(f(...))
ptr <- function(x) x$.__enclos_env__$private$ptr

test_that("icechunk_versions() reports the R package and the icechunk crate", {
  v <- icechunk_versions()
  expect_named(v, c("icechunk_r", "icechunk"))
  expect_equal(v$icechunk_r, as.character(utils::packageVersion("icechunk")))
  expect_match(v$icechunk, "^[0-9]+[.][0-9]+[.][0-9]+")
})

test_that("objects of the wrong kind are rejected, not misread", {
  st <- in_memory_storage()
  create_repository(st)
  expect_error(ic(icechunk:::ic_repo_list_branches, 1), "expected an icechunk repository")
  expect_error(
    ic(icechunk:::ic_repo_list_branches, st$pointer()),
    "expected an icechunk repository"
  )
  expect_error(ic(icechunk:::ic_repo_close, st$pointer()), "expected an icechunk repository")
  expect_false(icechunk:::ic_repo_is_open(st$pointer()))
})

test_that("closing an object restored from a saved session is a no-op", {
  repo <- memory_repo()
  path <- withr::local_tempfile(fileext = ".rds")
  saveRDS(repo, path)
  restored <- readRDS(path)
  expect_false(restored$is_open())
  expect_silent(restored$close())
})

test_that("version and byte-range arguments are validated in Rust too", {
  repo <- memory_repo()
  open_session <- icechunk:::ic_repo_readonly_session
  expect_error(
    ic(open_session, ptr(repo), "branch", "main", "yesterday"),
    "invalid as_of timestamp"
  )
  expect_error(
    ic(open_session, ptr(repo), "tag", "v1", "2026-01-01T00:00:00Z"),
    "only be combined"
  )
  expect_error(ic(open_session, ptr(repo), "bogus", "x", ""), "unknown version kind")
  expect_error(
    ic(icechunk:::ic_repo_reset_branch, ptr(repo), "main", repo$lookup_branch("main"), "x"),
    "invalid snapshot id"
  )

  kv <- repo$readonly_session(branch = "main")$store
  get <- icechunk:::ic_store_get
  expect_error(ic(get, ptr(kv), "zarr.json", "bounded", -1, 2), "non-negative whole number")
  expect_error(ic(get, ptr(kv), "zarr.json", "nope", 0, 0), "unknown byte range kind")
  wkv <- repo$writable_session("main")$store
  expect_error(ic(icechunk:::ic_store_set, ptr(wkv), "zarr.json", 1), "raw vector")
  expect_error(
    ic(icechunk:::ic_store_set_if_not_exists, ptr(wkv), "zarr.json", 1),
    "raw vector"
  )
})

test_that("invalid JSON from R is reported, not trusted", {
  expect_error(ic(icechunk:::ic_storage_new, "{"), "invalid storage spec JSON")
  st <- in_memory_storage()
  expect_error(
    ic(icechunk:::ic_repo_create, st$pointer(), "{not json"),
    "invalid repository config JSON"
  )
  s <- create_repository(st)$writable_session("main")
  expect_error(
    ic(icechunk:::ic_session_commit, ptr(s), "m", "[1]", FALSE),
    "invalid commit metadata JSON"
  )
})

test_that("only functions can be registered as credential callbacks", {
  expect_error(ic(icechunk:::ic_callback_register, 1), "must be a function")
})

test_that("the I/O worker count can be set with ICECHUNK_R_WORKER_THREADS", {
  skip_on_cran()
  rscript <- file.path(R.home("bin"), "Rscript")
  code <- "cat(icechunk::create_repository(icechunk::in_memory_storage())$list_branches())"
  out <- system2(rscript, c("-e", shQuote(code)),
    stdout = TRUE, stderr = TRUE,
    env = c(
      paste0("R_LIBS=", paste(.libPaths(), collapse = .Platform$path.sep)),
      "ICECHUNK_R_WORKER_THREADS=2"
    )
  )
  expect_equal(tail(out, 1), "main")
})

test_that("a forked child gets a clear error instead of a hang", {
  skip_on_os("windows")
  skip_on_cran()
  memory_repo() # make sure this process has started the I/O runtime
  job <- parallel::mcparallel(
    tryCatch(memory_repo(), icechunk_error = conditionMessage)
  )
  result <- parallel::mccollect(job, wait = TRUE)[[1]]
  expect_match(result, "forked process")
})

# Ctrl-C is simulated by a test hook that raises R's interrupt flag from another thread, as
# R's SIGINT handler does; a real signal is not used because a test runner may ignore it.
# interrupted() returns "completed", the `kind` of an icechunk_interrupted_error, or
# "interrupted by R" for R's own interrupt (handled after a call returned).
interrupted <- function(expr) {
  tryCatch(
    {
      force(expr)
      # let R notice a pending interrupt that arrived while the call ran to completion
      for (i in 1:50) Sys.sleep(0.01)
      "completed"
    },
    interrupt = function(e) {
      if (inherits(e, "icechunk_interrupted_error")) e$kind else "interrupted by R"
    }
  )
}

# Collect the warnings of `expr` and return its value.
with_warnings <- function(expr) {
  warnings <- character()
  value <- withCallingHandlers(expr, warning = function(w) {
    warnings <<- c(warnings, conditionMessage(w))
    invokeRestart("muffleWarning")
  })
  list(value = value, warnings = warnings)
}

test_that("Ctrl-C cancels a call that only reads", {
  interrupt_after <- test_hook("ic_debug_interrupt_after")
  sleep <- test_hook("ic_debug_sleep")
  interrupt_after(0.3, 1L)
  expect_equal(interrupted(sleep(30)), "interrupted")
})

test_that("cancellation is an interrupt: try() does not swallow it", {
  interrupt_after <- test_hook("ic_debug_interrupt_after")
  sleep <- test_hook("ic_debug_sleep")
  interrupt_after(0.3, 1L)
  expect_equal(interrupted(try(sleep(30), silent = TRUE)), "interrupted")
  interrupt_after(0.3, 1L)
  caught <- tryCatch(sleep(30), error = function(e) "error", icechunk_error = function(e) e$kind)
  expect_equal(caught, "interrupted")
})

test_that("Ctrl-C does not cancel a call that runs to completion", {
  # commit, branch/tag changes, discard and store writes use this mode (runtime.rs)
  interrupt_after <- test_hook("ic_debug_interrupt_after")
  sleep_to_completion <- test_hook("ic_debug_sleep_to_completion")
  interrupt_after(0.1, 1L)
  start <- Sys.time()
  # the operation finishes, then R handles the interrupt
  expect_equal(interrupted(sleep_to_completion(0.5)), "interrupted by R")
  expect_gte(as.numeric(Sys.time() - start, units = "secs"), 0.5)
})

test_that("interrupts suspended by R are left to R", {
  interrupt_after <- test_hook("ic_debug_interrupt_after")
  sleep <- test_hook("ic_debug_sleep")
  result <- interrupted(suspendInterrupts({
    interrupt_after(0.1, 1L)
    sleep(0.5)
  }))
  expect_equal(result, "interrupted by R")
})

test_that("a second Ctrl-C cancels a write, with a warning", {
  interrupt_after <- test_hook("ic_debug_interrupt_after")
  sleep_to_completion <- test_hook("ic_debug_sleep_to_completion")
  # two Ctrl-C, 0.6 s apart (three polls of the call), well before the write ends; if a slow
  # runner merged them, the write would complete after 4 s and the test fail, not hang
  interrupt_after(0.6, 2L)
  result <- with_warnings(interrupted(sleep_to_completion(4)))
  expect_equal(result$value, "write-cancelled")
  expect_match(result$warnings, "unreferenced objects")
})

test_that("ICECHUNK_R_INTERRUPT_TIMEOUT cancels a write after a first Ctrl-C", {
  interrupt_after <- test_hook("ic_debug_interrupt_after")
  sleep_to_completion <- test_hook("ic_debug_sleep_to_completion")
  withr::local_envvar(ICECHUNK_R_INTERRUPT_TIMEOUT = "0.3")
  interrupt_after(0.1, 1L)
  result <- with_warnings(interrupted(sleep_to_completion(4)))
  expect_equal(result$value, "write-cancelled")
})

test_that("an invalid ICECHUNK_R_INTERRUPT_TIMEOUT is ignored with a warning", {
  sleep_to_completion <- test_hook("ic_debug_sleep_to_completion")
  withr::local_envvar(ICECHUNK_R_INTERRUPT_TIMEOUT = "soon")
  expect_warning(sleep_to_completion(0.01), "ignoring ICECHUNK_R_INTERRUPT_TIMEOUT")
})
