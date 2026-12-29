test_that("in-memory and local storage print and close", {
  st <- in_memory_storage()
  expect_s3_class(st, "IcechunkStorage")
  expect_equal(st$kind, "in_memory")
  expect_output(print(st), "IcechunkStorage")
  expect_true(st$is_open())
  st$close()
  expect_false(st$is_open())
  expect_output(print(st), "closed")

  dir <- withr::local_tempdir()
  lst <- local_filesystem_storage(file.path(dir, "repo"))
  expect_equal(lst$kind, "local_filesystem")
  expect_output(print(lst), "IcechunkStorage")
})

test_that("local storage expands and normalises the path", {
  dir <- withr::local_tempdir()
  st <- local_filesystem_storage(file.path(dir, "a", "..", "repo"))
  create_repository(st)
  expect_true(dir.exists(file.path(dir, "repo")))
  expect_true(repository_exists(local_filesystem_storage(file.path(dir, "repo"))))
})

test_that("s3_storage builds without touching the network", {
  st <- s3_storage("bucket", prefix = "p", region = "us-east-1", anonymous = TRUE)
  expect_equal(st$kind, "s3")
  expect_output(print(st), "bucket")
  st <- s3_storage(
    "bucket",
    access_key_id = "AKIA", secret_access_key = "SECRET", session_token = "tok",
    endpoint_url = "http://localhost:9000", allow_http = TRUE, force_path_style = TRUE,
    region = "us-east-1", requester_pays = TRUE
  )
  expect_equal(st$kind, "s3")
  expect_equal(s3_storage("bucket", region = "us-east-1", from_env = TRUE)$kind, "s3")
  expect_equal(s3_storage("bucket", region = "us-east-1")$kind, "s3")
})

test_that("s3_credentials() picks the credential type like icechunk-python", {
  expect_equal(s3_credentials()$type, "from_env")
  expect_equal(s3_credentials(from_env = TRUE)$type, "from_env")
  expect_equal(s3_credentials(anonymous = TRUE)$type, "anonymous")
  expect_equal(s3_credentials(access_key_id = "a", secret_access_key = "b")$type, "static")
  expect_equal(s3_credentials(get_credentials = function() NULL)$type, "refreshable")
  expect_error(s3_credentials(anonymous = TRUE, from_env = TRUE), "conflicting")
  expect_error(s3_credentials(access_key_id = "a"), "conflicting")
  expect_equal(unclass(s3_anonymous_credentials()), list(type = "anonymous"))
  expect_equal(unclass(s3_from_env_credentials()), list(type = "from_env"))
  cr <- s3_static_credentials("a", "b", expires_after = as.POSIXct("2030-01-01", tz = "UTC"))
  expect_equal(cr$keys$expires_after, "2030-01-01T00:00:00Z")
  expect_output(print(cr), "static")
})

test_that("gcs credentials from key files, keys, tokens and the environment", {
  key <- gcs_static_credentials(service_account_file = "key.json")
  expect_equal(key$type, "service_account_file")
  expect_match(key$path, "key[.]json$")
  expect_equal(gcs_static_credentials(service_account_key = "{}")$type, "service_account_key")
  expect_equal(
    gcs_static_credentials(application_credentials = "adc.json")$type,
    "application_credentials"
  )
  g <- gcs_static_credentials(bearer_token = "tok")
  expect_equal(g$token$bearer, "tok")
  expect_output(print(g), "bearer_token")
  expect_error(gcs_static_credentials(), "exactly one")
  expect_error(
    gcs_static_credentials(service_account_file = "a", bearer_token = "b"),
    "exactly one"
  )
  expect_equal(gcs_credentials()$type, "from_env")
  expect_equal(gcs_credentials(anonymous = TRUE)$type, "anonymous")
  expect_equal(gcs_credentials(bearer_token = "tok")$type, "bearer_token")
  expect_equal(gcs_credentials(get_credentials = function() "tok")$type, "refreshable")
  expect_error(gcs_credentials(from_env = FALSE), "conflicting")
  expect_equal(unclass(gcs_anonymous_credentials()), list(type = "anonymous"))
  expect_equal(unclass(gcs_from_env_credentials()), list(type = "from_env"))
  b <- gcs_bearer_credential("tok", expires_after = as.POSIXct("2030-01-01", tz = "UTC"))
  expect_equal(b$expires_after, "2030-01-01T00:00:00Z")
  expect_output(print(b), "bearer credential")
})

test_that("gcs_storage builds with each kind of credentials", {
  expect_equal(gcs_storage("bucket", prefix = "p", anonymous = TRUE)$kind, "gcs")
  expect_equal(gcs_storage("bucket", bearer_token = "tok")$kind, "gcs")
  expect_equal(gcs_storage("bucket", service_account_file = "key.json")$kind, "gcs")
  expect_equal(gcs_storage("bucket", service_account_key = "{}")$kind, "gcs")
  expect_equal(gcs_storage("bucket", application_credentials = "adc.json")$kind, "gcs")
  st <- gcs_storage("bucket", anonymous = TRUE, config = list(google_skip_signature = TRUE))
  expect_equal(st$kind, "gcs")
})

test_that("storage constructors validate their arguments", {
  expect_error(local_filesystem_storage(1), "single string")
  expect_error(s3_storage(c("a", "b")), "single string")
  expect_error(s3_storage("b", allow_http = NA), "TRUE or FALSE")
  expect_error(s3_storage("b", access_key_id = "a"), "conflicting")
  expect_error(gcs_storage("b", config = list("x")), "named list")
})

test_that("an S3 configuration icechunk rejects is a storage error", {
  expect_error(
    s3_storage("bucket", endpoint_url = "https://fly.storage.tigris.dev"),
    class = "icechunk_storage_error"
  )
})

test_that("a local path that is a file is a storage error", {
  path <- withr::local_tempfile()
  writeLines("not a directory", path)
  expect_error(
    create_repository(local_filesystem_storage(path)),
    class = "icechunk_storage_error"
  )
})

test_that("credential dispatchers agree with icechunk-python on every combination", {
  # Results of icechunk-python 2.4's s3_credentials() and gcs_credentials() for
  # anonymous x from_env x (keys or token) x get_credentials; "error" is its
  # "Conflicting arguments" ValueError.
  python <- read.table(header = TRUE, stringsAsFactors = FALSE, text = "
    anonymous from_env keys get   s3          gcs
    NA        NA       FALSE FALSE from_env    from_env
    NA        NA       FALSE TRUE  refreshable from_env
    NA        NA       TRUE  FALSE static      bearer_token
    NA        NA       TRUE  TRUE  error       bearer_token
    NA        TRUE     FALSE FALSE from_env    from_env
    NA        TRUE     FALSE TRUE  error       from_env
    NA        TRUE     TRUE  FALSE error       error
    NA        TRUE     TRUE  TRUE  error       refreshable
    NA        FALSE    FALSE FALSE error       error
    NA        FALSE    FALSE TRUE  refreshable refreshable
    NA        FALSE    TRUE  FALSE static      bearer_token
    NA        FALSE    TRUE  TRUE  error       bearer_token
    TRUE      NA       FALSE FALSE anonymous   anonymous
    TRUE      NA       FALSE TRUE  error       anonymous
    TRUE      NA       TRUE  FALSE error       anonymous
    TRUE      NA       TRUE  TRUE  error       anonymous
    TRUE      TRUE     FALSE FALSE error       anonymous
    TRUE      TRUE     FALSE TRUE  error       anonymous
    TRUE      TRUE     TRUE  FALSE error       anonymous
    TRUE      TRUE     TRUE  TRUE  error       anonymous
    TRUE      FALSE    FALSE FALSE anonymous   anonymous
    TRUE      FALSE    FALSE TRUE  error       anonymous
    TRUE      FALSE    TRUE  FALSE error       anonymous
    TRUE      FALSE    TRUE  TRUE  error       anonymous
    FALSE     NA       FALSE FALSE from_env    from_env
    FALSE     NA       FALSE TRUE  refreshable from_env
    FALSE     NA       TRUE  FALSE static      bearer_token
    FALSE     NA       TRUE  TRUE  error       bearer_token
    FALSE     TRUE     FALSE FALSE from_env    from_env
    FALSE     TRUE     FALSE TRUE  error       from_env
    FALSE     TRUE     TRUE  FALSE error       error
    FALSE     TRUE     TRUE  TRUE  error       refreshable
    FALSE     FALSE    FALSE FALSE error       error
    FALSE     FALSE    FALSE TRUE  refreshable refreshable
    FALSE     FALSE    TRUE  FALSE static      bearer_token
    FALSE     FALSE    TRUE  TRUE  error       bearer_token
  ")
  na_null <- function(x) if (is.na(x)) NULL else x
  type_of <- function(f) tryCatch(f()$type, error = function(e) "error")
  get <- function() "token"
  for (i in seq_len(nrow(python))) {
    row <- python[i, ]
    args <- list(anonymous = na_null(row$anonymous), from_env = na_null(row$from_env))
    if (row$get) args$get_credentials <- get
    keys <- if (row$keys) list(access_key_id = "a", secret_access_key = "b")
    s3 <- type_of(function() do.call(s3_credentials, c(args, keys)))
    gcs <- type_of(function() {
      do.call(gcs_credentials, c(args, if (row$keys) list(bearer_token = "t")))
    })
    expect_equal(s3, row$s3, info = paste("s3 row", i))
    # icechunk-python ignores get_credentials when `from_env` is unset or TRUE and no static
    # credentials are given; R uses it (see gcs_credentials()).
    python_ignores_get <- row$get && !isFALSE(row$from_env) && !row$keys &&
      !isTRUE(row$anonymous)
    expected <- if (python_ignores_get) "refreshable" else row$gcs
    expect_equal(gcs, expected, info = paste("gcs row", i))
  }
  # as in Python, an empty key is not a key
  expect_error(s3_credentials(access_key_id = "", secret_access_key = "b"), "conflicting")
})
