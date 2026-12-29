fixture_path <- function() {
  testthat::test_path("fixtures", "repo")
}

fixture_repo <- function() {
  open_repository(local_filesystem_storage(fixture_path()))
}

# A fresh repository in memory with one committed group.
memory_repo <- function() {
  repo <- create_repository(in_memory_storage())
  s <- repo$writable_session("main")
  s$store$set("zarr.json", charToRaw('{"zarr_format":3,"node_type":"group","attributes":{}}'))
  s$commit("root group")
  repo
}

group_json <- function(attrs = "{}") {
  charToRaw(sprintf('{"zarr_format":3,"node_type":"group","attributes":%s}', attrs))
}

# Values written by tools/make_fixtures.py
fixture_temperature <- function() {
  # numpy C-order arange(60).reshape(4, 3, 5) * 0.5, as an R array indexed [t, lat, lon]
  v <- aperm(array(seq(0, 59) * 0.5, dim = c(5, 3, 4)), c(3, 2, 1))
  v
}

# A test-only entry point of the Rust library (feature `test-hooks`), as an R function that
# signals like the package's own calls. Skips when the package was built without them.
test_hook <- function(name) {
  symbol <- paste0("wrap__", name)
  ns <- asNamespace("icechunk")
  if (!exists(symbol, envir = ns, inherits = FALSE)) {
    testthat::skip("built without test hooks (set ICECHUNK_R_TEST_HOOKS=true when installing)")
  }
  routine <- get(symbol, envir = ns)
  function(...) icechunk:::.ic(.Call(routine, ...))
}
