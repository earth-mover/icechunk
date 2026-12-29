# Tests that need S3 or the network are opt-in:
#
# * ICECHUNK_R_TEST_S3_ENDPOINT, for example http://localhost:4200 for the RustFS emulator
#   that `just rustfs-up` starts from the repository's compose.yaml, runs the S3 tests
#   against an S3-compatible service. ICECHUNK_R_TEST_S3_BUCKET names the bucket (default
#   "testbucket") and AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY hold its keys. `just r-test`
#   sets all of these when the emulator is running.
# * ICECHUNK_R_TEST_NETWORK=true reads public data from AWS S3 and Google Cloud Storage.

skip_without_emulator <- function() {
  testthat::skip_if(Sys.getenv("ICECHUNK_R_TEST_S3_ENDPOINT") == "", "no S3 emulator configured")
}

skip_without_network <- function() {
  testthat::skip_if_not(
    identical(Sys.getenv("ICECHUNK_R_TEST_NETWORK"), "true"),
    "network tests not enabled"
  )
}

# S3 storage on the emulator; `...` takes the credential arguments of s3_storage().
emulator_storage <- function(prefix, ...) {
  s3_storage(
    bucket = Sys.getenv("ICECHUNK_R_TEST_S3_BUCKET", "testbucket"),
    prefix = prefix, region = "us-east-1",
    endpoint_url = Sys.getenv("ICECHUNK_R_TEST_S3_ENDPOINT"),
    allow_http = TRUE, force_path_style = TRUE,
    ...
  )
}

# The emulator's keys, as s3_static_credentials() for a get_credentials function.
good_keys <- function(expires_after = NULL) {
  s3_static_credentials(Sys.getenv("AWS_ACCESS_KEY_ID"), Sys.getenv("AWS_SECRET_ACCESS_KEY"),
    expires_after = expires_after
  )
}

unique_prefix <- function() {
  paste0("icechunk-r-test/", format(Sys.time(), "%Y%m%d%H%M%OS6"), "-", sample.int(1e6, 1))
}
