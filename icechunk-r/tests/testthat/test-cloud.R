# Cloud tests are opt-in; see helper-s3.R.

era5_storage <- function() {
  s3_storage(
    bucket = "icechunk-public-data", prefix = "v1/era5_weatherbench2",
    region = "us-east-1", anonymous = TRUE
  )
}

test_that("anonymous S3: read the public ERA5 sample repository", {
  skip_without_network()
  st <- era5_storage()
  expect_true(repository_exists(st))
  repo <- open_repository(st)
  expect_true("main" %in% repo$list_branches())
  kv <- repo$readonly_session(branch = "main")$store
  expect_true(kv$exists("zarr.json"))
  group <- kv$list_dir("")[1]
  lat_meta <- jsonlite::fromJSON(rawToChar(kv$get(paste0(group, "/latitude/zarr.json"))))
  expect_equal(lat_meta$shape, 721)
})

test_that("S3-compatible emulator: create, write, commit, reopen", {
  skip_without_emulator()
  prefix <- unique_prefix()
  repo <- create_repository(emulator_storage(prefix,
    access_key_id = Sys.getenv("AWS_ACCESS_KEY_ID"),
    secret_access_key = Sys.getenv("AWS_SECRET_ACCESS_KEY")
  ))
  s <- repo$writable_session("main")
  s$store$set("g/zarr.json", group_json('{"from":"R"}'))
  id <- s$commit("on s3")

  # environment credentials (AWS_* variables) reach the same repository
  repo2 <- open_repository(emulator_storage(prefix, from_env = TRUE))
  expect_equal(repo2$lookup_branch("main"), id)
  kv <- repo2$readonly_session(branch = "main")$store
  expect_match(rawToChar(kv$get("g/zarr.json")), '"from":"R"')

  # wrong credentials surface as an icechunk error, not a crash
  bad <- emulator_storage(prefix, access_key_id = "wrong", secret_access_key = "wrong")
  expect_error(open_repository(bad), class = "icechunk_error")
})
