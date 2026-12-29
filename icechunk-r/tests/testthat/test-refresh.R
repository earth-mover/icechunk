fixed_s3 <- function(key = "AKIAEXAMPLE", secret = "secret", expires_after = NULL) {
  s3_static_credentials(key, secret, expires_after = expires_after)
}

# Signal an interrupt condition, as Ctrl-C does, without a real signal.
signal_interrupt <- function() {
  signalCondition(structure(class = c("interrupt", "condition"), list()))
}

test_that("refreshable credential constructors validate and print", {
  creds <- s3_refreshable_credentials(function() fixed_s3())
  expect_s3_class(creds, "icechunk_s3_credentials")
  expect_equal(creds$type, "refreshable")
  expect_null(creds$initial)
  expect_output(print(creds), "refreshable")
  expect_error(s3_refreshable_credentials("not a function"), "must be a function")
  expect_error(
    s3_refreshable_credentials(function() 1, scatter_initial_credentials = TRUE),
    "s3_static_credentials"
  )
  scattered <- s3_refreshable_credentials(function() fixed_s3(), scatter_initial_credentials = TRUE)
  expect_equal(scattered$initial$access_key_id, "AKIAEXAMPLE")

  g <- gcs_refreshable_credentials(function() "token", scatter_initial_credentials = TRUE)
  expect_s3_class(g, "icechunk_gcs_credentials")
  expect_equal(g$initial, list(bearer = "token", expires_after = NULL))
  expect_output(print(g), "refreshable")
  expect_error(
    gcs_refreshable_credentials(function() 1, scatter_initial_credentials = TRUE),
    "bearer"
  )
  g2 <- gcs_refreshable_credentials(
    function() gcs_bearer_credential("token"),
    scatter_initial_credentials = TRUE
  )
  expect_equal(g2$initial$bearer, "token")
})

test_that("the callback helpers encode credentials and never signal", {
  run <- icechunk:::.ic_run_callback
  ok <- run(function() fixed_s3(expires_after = as.POSIXct("2030-01-01", tz = "UTC")), "s3")
  expect_named(ok, "json")
  expect_equal(
    jsonlite::fromJSON(ok$json)[c("access_key_id", "expires_after")],
    list(access_key_id = "AKIAEXAMPLE", expires_after = "2030-01-01T00:00:00Z")
  )
  expect_equal(jsonlite::fromJSON(run(function() "tok", "gcs")$json)$bearer, "tok")
  expect_error(run(function() list(), "s3"), "s3_static_credentials")

  call <- icechunk:::.ic_call_callback
  expect_equal(call(function() list(json = "{}")), list(json = "{}"))
  bad <- call(function() stop("vault is sealed"))
  expect_named(bad, "message")
  expect_match(bad$message, "vault is sealed")
  expect_match(call(signal_interrupt)$message, "interrupted")
})

test_that("storage accepts refreshable credentials without calling them", {
  calls <- 0
  get_keys <- function() {
    calls <<- calls + 1
    fixed_s3()
  }
  expect_equal(s3_storage("bucket", region = "us-east-1", get_credentials = get_keys)$kind, "s3")
  expect_equal(gcs_storage("bucket", get_credentials = function() "tok")$kind, "gcs")
  expect_equal(calls, 0)
})

test_that("callbacks are released when nothing uses them", {
  count <- test_hook("ic_callback_count")
  gc()
  n0 <- count()
  creds <- s3_refreshable_credentials(function() fixed_s3())
  expect_equal(count(), n0 + 1)
  st <- IcechunkStorage$new(list(
    type = "s3", bucket = "bucket", prefix = NULL, region = "us-east-1",
    endpoint_url = NULL, allow_http = FALSE, anonymous = FALSE, force_path_style = FALSE,
    requester_pays = FALSE, credentials = icechunk:::credentials_spec(creds)
  ))
  rm(creds)
  gc()
  # the storage still holds the function
  expect_equal(count(), n0 + 1)
  st$close()
  rm(st)
  gc()
  expect_equal(count(), n0)
})

# Credentials are fetched before a request is signed, so a closed local port is enough to
# see how failures of the callback itself are reported.
unreachable_storage <- function(credentials) {
  IcechunkStorage$new(list(
    type = "s3", bucket = "bucket", prefix = NULL, region = "us-east-1",
    endpoint_url = "http://127.0.0.1:9", allow_http = TRUE, anonymous = FALSE,
    force_path_style = TRUE, requester_pays = FALSE,
    credentials = credentials
  ))
}

# A spec for a function registered without the wrapper that s3_refreshable_credentials()
# adds, or for a callback id that was never registered.
raw_callback <- function(fetch = NULL, id = NULL) {
  if (is.null(id)) id <- icechunk:::.ic(icechunk:::ic_callback_register(fetch))$id
  list(type = "refreshable", callback_id = id, initial = NULL)
}

test_that("failures of the callback itself become icechunk errors", {
  expect_callback_error <- function(credentials, pattern) {
    err <- expect_error(
      repository_exists(unreachable_storage(credentials)),
      class = "icechunk_error"
    )
    expect_match(conditionMessage(err), pattern)
  }
  failing <- s3_refreshable_credentials(function() stop("token service is down"))
  expect_callback_error(icechunk:::credentials_spec(failing), "token service is down")
  expect_callback_error(raw_callback(function() stop("raw failure")), "raw failure")
  expect_callback_error(raw_callback(function() 1), "invalid value")
  expect_callback_error(raw_callback(function() list(json = "{}")), "invalid credentials")
  expect_callback_error(
    raw_callback(function() invokeRestart("abort")),
    "calling the R credentials callback failed"
  )
  expect_callback_error(raw_callback(id = 1e9), "not registered")
})

# --- against an S3-compatible emulator (opt-in, see helper-s3.R) --------------------------

test_that("S3 emulator: the callback supplies credentials and is cached until expiry", {
  skip_without_emulator()
  calls <- 0
  get_keys <- function() {
    calls <<- calls + 1
    good_keys(expires_after = Sys.time() + 3600)
  }
  repo <- create_repository(emulator_storage(unique_prefix(), get_credentials = get_keys))
  s <- repo$writable_session("main")
  s$store$set("g/zarr.json", group_json())
  s$commit("with refreshed credentials")
  expect_equal(repo$list_branches(), "main")
  expect_gte(calls, 1)
  expect_lte(calls, 2)
  before <- calls
  for (i in 1:3) repo$readonly_session(branch = "main")$store$list()
  expect_equal(calls, before)
})

test_that("S3 emulator: expired credentials are fetched again", {
  skip_without_emulator()
  calls <- 0
  get_keys <- function() {
    calls <<- calls + 1
    good_keys(expires_after = Sys.time() + 30) # inside the 2-minute refresh margin
  }
  prefix <- unique_prefix()
  create_repository(emulator_storage(prefix, from_env = TRUE))
  st <- emulator_storage(prefix, get_credentials = get_keys)
  open_repository(st)
  first <- calls
  Sys.sleep(1)
  open_repository(st)$list_branches()
  expect_gt(calls, first)
})

test_that("S3 emulator: credentials without an expiry are fetched once", {
  skip_without_emulator()
  calls <- 0
  get_keys <- function() {
    calls <<- calls + 1
    good_keys()
  }
  repo <- create_repository(emulator_storage(unique_prefix(), get_credentials = get_keys))
  for (i in 1:3) repo$list_branches()
  expect_equal(calls, 1)
})

test_that("S3 emulator: scattered initial credentials avoid a later call", {
  skip_without_emulator()
  calls <- 0
  get_keys <- function() {
    calls <<- calls + 1
    good_keys(expires_after = Sys.time() + 3600)
  }
  st <- emulator_storage(unique_prefix(),
    get_credentials = get_keys, scatter_initial_credentials = TRUE
  )
  expect_equal(calls, 1)
  expect_false(repository_exists(st))
  expect_equal(calls, 1)
})

test_that("S3 emulator: wrong keys and failing callbacks become icechunk errors", {
  skip_without_emulator()
  wrong <- function() s3_static_credentials("wrong", "wrong")
  expect_error(
    create_repository(emulator_storage(unique_prefix(), get_credentials = wrong)),
    class = "icechunk_error"
  )
  failing <- function() stop("token service is down")
  err <- expect_error(
    create_repository(emulator_storage(unique_prefix(), get_credentials = failing)),
    class = "icechunk_error"
  )
  expect_match(conditionMessage(err), "token service is down")
})

test_that("GCS: the callback runs when icechunk talks to GCS (network)", {
  skip_without_network()
  calls <- 0
  token <- function() {
    calls <<- calls + 1
    gcs_bearer_credential("not-a-real-token", expires_after = Sys.time() + 3600)
  }
  st <- gcs_storage("gcp-public-data-landsat", prefix = "LC08/01/044/034", get_credentials = token)
  # GCS rejects the fake token or ignores it on a public bucket; either way the callback ran
  try(repository_exists(st), silent = TRUE)
  expect_gte(calls, 1)

  # fresh scattered credentials are used without calling the function again
  calls <- 0
  st <- gcs_storage("gcp-public-data-landsat",
    prefix = "LC08/01/044/034",
    get_credentials = token, scatter_initial_credentials = TRUE
  )
  try(repository_exists(st), silent = TRUE)
  expect_equal(calls, 1)
})
