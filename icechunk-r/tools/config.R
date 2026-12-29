# Writes src/Makevars (or src/Makevars.win) from its .in template. Run by `configure`.

source("tools/msrv.R")
source("tools/local-core.R")

# `NOT_CRAN=false` (which some tools set) must not count as true.
as_flag <- function(x) nzchar(x) && !tolower(x) %in% c("false", "0", "no")

is_debug <- as_flag(Sys.getenv("DEBUG"))
is_not_cran <- as_flag(Sys.getenv("NOT_CRAN")) || is_debug
with_test_hooks <- as_flag(Sys.getenv("ICECHUNK_R_TEST_HOOKS"))

# Inside an icechunk checkout, build against the in-repo icechunk crate (see
# tools/local-core.R); a source tarball, or a copy of the package made by R CMD build, has no
# such neighbour and builds against crates.io with the committed Cargo.lock.
# ICECHUNK_R_USE_CRATES_IO=true forces the crates.io build inside a checkout too.
core <- if (as_flag(Sys.getenv("ICECHUNK_R_USE_CRATES_IO"))) NULL else local_core_dir()
manifest <- if (is.null(core)) {
  message("Building against the icechunk crate from crates.io (Cargo.lock, --locked)")
  "--manifest-path=./rust/Cargo.toml --locked"
} else {
  message("Building against the in-repo icechunk crate in ", core)
  local <- write_local_manifest(core)
  sprintf("--manifest-path='%s'", local)
}

cargo_args <- c(
  manifest,
  if (!is_debug) "--release",
  if (with_test_hooks) "--features test-hooks"
)

# Keep the cargo target directory between development builds inside a checkout, so that
# rebuilding does not recompile icechunk from scratch. Elsewhere (R CMD check of a tarball)
# remove it: a left-over target directory would be scanned by the check.
clean_target <- if (is_not_cran && !is.null(core)) "@true" else "rm -Rf $(TARGET_DIR)"

# macOS: frameworks needed by the TLS/proxy stack of the AWS and GCS clients.
pkg_libs_extra <- if (Sys.info()[["sysname"]] == "Darwin") {
  "-framework Security -framework CoreFoundation -framework SystemConfiguration"
} else {
  ""
}

# macOS: build the C code of dependencies (aws-lc-sys, ...) for the same minimum macOS as the
# Rust code. Without MACOSX_DEPLOYMENT_TARGET, cc targets the SDK version, which can be newer
# than the version R links for; the linker then warns, which R CMD check reports.
cargo_env <- ""
if (Sys.info()[["sysname"]] == "Darwin" && !nzchar(Sys.getenv("MACOSX_DEPLOYMENT_TARGET"))) {
  target <- tryCatch(
    suppressWarnings(
      system2("rustc", c("--print", "deployment-target"), stdout = TRUE, stderr = FALSE)
    ),
    error = function(e) character()
  )
  target <- grep("^MACOSX_DEPLOYMENT_TARGET=[0-9.]+$", target, value = TRUE)
  if (length(target) > 0L) cargo_env <- paste0("export ", target[[1L]], " && ")
}

is_windows <- .Platform[["OS.type"]] == "windows"
template <- if (is_windows) "src/Makevars.win.in" else "src/Makevars.in"
output <- if (is_windows) "src/Makevars.win" else "src/Makevars"

makevars <- readLines(template)
makevars <- gsub("@CARGO_ARGS@", paste(cargo_args, collapse = " "), makevars, fixed = TRUE)
makevars <- gsub("@PROFILE_DIR@", if (is_debug) "debug" else "release", makevars, fixed = TRUE)
makevars <- gsub("@CLEAN_TARGET@", clean_target, makevars, fixed = TRUE)
makevars <- gsub("@PKG_LIBS_EXTRA@", pkg_libs_extra, makevars, fixed = TRUE)
makevars <- gsub("@CARGO_ENV@", cargo_env, makevars, fixed = TRUE)

con <- file(output, open = "wb")
writeLines(makevars, con, sep = "\n")
close(con)
message("Wrote ", output)
