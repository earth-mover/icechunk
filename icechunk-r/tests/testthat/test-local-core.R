# tools/local-core.R is a build script; it is tested from a source checkout only (it is not
# installed with the package).
local_core_script <- function() {
  path <- testthat::test_path("..", "..", "tools", "local-core.R")
  testthat::skip_if_not(file.exists(path), "tools/local-core.R is not available")
  env <- new.env()
  sys.source(path, envir = env)
  env
}

fake_checkout <- function(dir) {
  dir.create(file.path(dir, "icechunk"))
  writeLines(c("[package]", 'name = "icechunk"'), file.path(dir, "icechunk", "Cargo.toml"))
  writeLines(c("[workspace]", 'members = ["icechunk"]'), file.path(dir, "Cargo.toml"))
  rust <- file.path(dir, "icechunk-r", "src", "rust")
  dir.create(rust, recursive = TRUE)
  writeLines(c(
    "[package]", 'name = "icechunk_r"', "", "[lib]", 'name = "icechunk_r"', "",
    "[[bin]]", 'name = "document"', 'path = "document.rs"', "", "[dependencies]",
    'icechunk = { version = "2.4.2", default-features = false, features = ["s3"] }'
  ), file.path(rust, "Cargo.toml"))
  writeLines("committed v1", file.path(rust, "Cargo.lock"))
  file.path(dir, "icechunk-r")
}

test_that("the local manifest points at the in-repo crate, whatever its version", {
  tools <- local_core_script()
  dir <- withr::local_tempdir()
  pkg <- fake_checkout(dir)
  core <- tools$local_core_dir(pkg)
  expect_equal(core, normalizePath(file.path(dir, "icechunk"), winslash = "/"))
  manifest <- readLines(tools$write_local_manifest(core, pkg))
  expect_true(any(grepl(sprintf('icechunk = { path = "%s"', core), manifest, fixed = TRUE)))
  expect_false(any(grepl('version = "2.4.2"', manifest, fixed = TRUE)))
  expect_true('path = "../src/lib.rs"' %in% manifest)
  expect_true('build = "../build.rs"' %in% manifest)
  expect_null(tools$local_core_dir(file.path(dir, "elsewhere")))
})

test_that("the local lock file is seeded again when the committed one changes", {
  tools <- local_core_script()
  dir <- withr::local_tempdir()
  pkg <- fake_checkout(dir)
  core <- tools$local_core_dir(pkg)
  local_lock <- file.path(pkg, "src", "rust", "local", "Cargo.lock")

  tools$write_local_manifest(core, pkg)
  expect_equal(readLines(local_lock), "committed v1")
  # cargo's own edits are kept while the committed lock file is unchanged
  writeLines("resolved by cargo", local_lock)
  tools$write_local_manifest(core, pkg)
  expect_equal(readLines(local_lock), "resolved by cargo")
  # a new committed lock file replaces them
  writeLines("committed v2", file.path(pkg, "src", "rust", "Cargo.lock"))
  tools$write_local_manifest(core, pkg)
  expect_equal(readLines(local_lock), "committed v2")
})

test_that("a manifest the script cannot rewrite is an error", {
  tools <- local_core_script()
  dir <- withr::local_tempdir()
  pkg <- fake_checkout(dir)
  writeLines("[package]", file.path(pkg, "src", "rust", "Cargo.toml"))
  expect_error(tools$write_local_manifest(tools$local_core_dir(pkg), pkg), "cannot rewrite")
})
