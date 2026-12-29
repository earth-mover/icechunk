# icechunk (R)

> [!WARNING]
> **Experimental prototype.** These R bindings are not ready for production use. The API
> can change in any release without notice, the package is not on CRAN or r-universe, and
> it has not been tested at scale. Please try it and
> [report what you find](https://github.com/earth-mover/icechunk/issues).

R bindings for [Icechunk](https://icechunk.io), a transactional storage engine for
[Zarr](https://zarr.dev) data. Icechunk keeps a Zarr hierarchy on object storage or a local
disk with **commits, branches and tags**, so many writers can update the same dataset safely
and readers can go back to any earlier version.

## How it works

- **It binds the Icechunk Rust library.** The package compiles the `icechunk` Rust crate
  with [extendr](https://extendr.rs). Data written from R is ordinary Icechunk data;
  the tests check that icechunk-python reads what R writes, and that R reads what
  icechunk-python writes.
- **Names follow icechunk-python.** Functions, methods and arguments mirror the Python
  library's (`local_filesystem_storage()`, `s3_storage()`, `repo$writable_session()`,
  `session$commit()`, ...), with R conventions where Python uses classes and properties.
- **Calls block.** Every function waits until Icechunk has finished, then returns. Network
  I/O runs on a small pool of background threads that never touch R. Ctrl-C cancels a call
  that only reads; a call that changes the repository (a commit, a branch or tag change, a
  write) finishes first, and a second Ctrl-C cancels it. Commits and ref updates are atomic,
  so a cancelled write leaves at most unreferenced objects behind.
- **Credentials can be static or refreshed by R.** Pass explicit keys, use the usual
  environment variables and config files, use anonymous access, or give an R function that
  returns short-lived credentials (`get_credentials`); Icechunk calls it whenever the
  previous credentials are about to expire.
- **Repositories open as sessions.** A *repository* holds the history: snapshots, branches
  and tags. To read or write, open a *session* on a branch, tag or snapshot. A read-only
  session never changes. A writable session collects your changes privately.
- **A session becomes a Zarr store.** `as_pizzarr_store(session)` returns a store that the
  [pizzarr](https://cran.r-project.org/package=pizzarr) package reads and writes, and
  `as_zarr_store(session)` a read-only store for the
  [zarr](https://cran.r-project.org/package=zarr) package. Those packages decode the arrays;
  this package only moves bytes.
- **Commits make writes visible.** Nothing you write is seen by anyone else until you call
  `session$commit()`. If someone else committed to the same branch first, you get an
  `icechunk_conflict_error` and can retry.

Icechunk stores **Zarr version 3** only. When creating arrays or groups with pizzarr, pass
`zarr_format = 3L`.

## Install

You need R (>= 4.2) and a Rust toolchain (rustc >= 1.95, from <https://rustup.rs>). The
first build compiles Icechunk and its dependencies and takes several minutes.

```r
# install.packages("remotes")
remotes::install_github("earth-mover/icechunk", subdir = "icechunk-r")
install.packages("pizzarr") # to decode arrays
```

## Quick start

### Write and commit

```r
library(icechunk)

repo <- create_repository(local_filesystem_storage("my-repo"))

session <- repo$writable_session("main")
store <- as_pizzarr_store(session)
root <- pizzarr::zarr_create_group(store, zarr_format = 3L)
root$create_dataset(
  "temperature",
  data = array(rnorm(24), dim = c(2, 3, 4)),
  shape = c(2L, 3L, 4L), chunks = c(1L, 3L, 4L), dtype = "<f8",
  dimension_names = c("time", "lat", "lon")
)
snapshot <- session$commit("add temperature")

repo$create_tag("v1", snapshot)
repo$ancestry(branch = "main")[, c("id", "message", "written_at")]
```

### Read a public repository

```r
storage <- s3_storage(
  bucket = "icechunk-public-data",
  prefix = "v1/era5_weatherbench2",
  region = "us-east-1",
  anonymous = TRUE
)
repo <- open_repository(storage)
session <- repo$readonly_session(branch = "main")
group <- pizzarr::zarr_open_group(as_pizzarr_store(session), path = "1x721x1440", mode = "r")
range(group$get_item("latitude")$get_item("...")$data)
#> [1] -90  90
```

More in `vignette("icechunk")` and in the
R page of the Icechunk docs (`icechunk-python/docs/docs/reference/icechunk-r.md` in the
Icechunk repository).

## Storage

| Constructor                  | Where                                 |
|------------------------------|---------------------------------------|
| `local_filesystem_storage()` | a local directory                     |
| `in_memory_storage()`        | memory                                |
| `s3_storage()`               | Amazon S3 or an S3-compatible service |
| `gcs_storage()`              | Google Cloud Storage                  |

Credentials are arguments of `s3_storage()` and `gcs_storage()`, as in icechunk-python: none
(the environment), `anonymous = TRUE`, explicit keys or tokens, or `get_credentials`, an R
function that returns `s3_static_credentials()` or `gcs_bearer_credential()`.

## Errors

Errors are R conditions named after icechunk-python's exception classes, under
`icechunk_error`: `icechunk_conflict_error`, `icechunk_not_found_error` (with
`icechunk_ref_not_found_error`, `icechunk_snapshot_not_found_error`, ...),
`icechunk_already_exists_error`, `icechunk_read_only_error`, `icechunk_invalid_input_error`,
`icechunk_storage_error` and more (`?icechunk_conditions`). Each carries Python's error code
in `kind`.

```r
tryCatch(
  session$commit("my change"),
  icechunk_conflict_error = function(e) message("someone else committed first; retry")
)
```

## Differences from icechunk-python

The R package follows icechunk-python's names and arguments. Where it differs:

- **Constructors are functions.** `create_repository()`, `open_repository()`,
  `open_or_create_repository()` and `repository_exists()` stand for `Repository.create()`,
  `Repository.open()`, `Repository.open_or_create()` and `Repository.exists()`. Python
  properties are R6 active fields (`repo$config`, `session$store`, `session$branch`,
  `session$has_uncommitted_changes`).
- **Reading several keys.** `IcechunkStore$get_many(keys)` reads whole values concurrently
  and returns a named list (`NULL` for missing keys); Python's `get_partial_values()` takes
  (key, byte range) pairs.
- **Byte ranges** are arguments of `IcechunkStore$get()`: `offset` and `length`, `offset`
  alone (to the end), or `suffix` (the last bytes), instead of zarr's `ByteRequest` objects.
- **Repository settings.** `repository_config()` covers `inline_chunk_threshold_bytes`,
  `get_partial_values_concurrency`, `max_concurrent_requests` and the metadata
  `compression_level`; caching, storage settings, manifest settings and virtual chunk
  containers are not exposed.
- **History** is a data frame (`repo$ancestry()`), not an iterator of `SnapshotInfo`;
  `list_branches()` and `list_tags()` return sorted character vectors, not sets.
- **Credentials refreshed by R** (`get_credentials`) run on the R thread and are not
  serialised (Python pickles the function). `gcs_credentials()` and `gcs_storage()` use
  `get_credentials` when `from_env` is unset or `TRUE` and no static credentials are given;
  Python returns environment credentials in that case.
- **Errors** are condition classes named after Python's exception classes, with the same
  `kind` codes (see `?icechunk_conditions`).
- **Calls block**; there is no async API. Commits have no `rebase_with` or amend.

## Not supported yet

- Virtual chunk references, garbage collection, snapshot expiration, rebase, moving nodes,
  Azure and HTTP storage.
- Async APIs. Every call blocks.
- Zarr version 2. This is an Icechunk limitation.
- Windows is not tested yet.

## Development

The package lives in the Icechunk repository, next to the Rust crates it binds. The recipes
in the repository's `Justfile` build and check it:

```bash
just r-deps      # install the R packages needed to build, test and check
just r-install   # build and install the package (with its test hooks)
just rustfs-up   # optional: start the S3 emulator, so the S3 tests run too
just r-test      # install and run the testthat suite
just r-lint      # lintr, rustfmt, clippy and cargo-deny
just r-check     # R CMD check --as-cran on the source tarball
just r-coverage  # R and Rust line coverage (R tests and Rust unit tests)
just r-document  # regenerate R/extendr-wrappers.R, man/ and NAMESPACE
```

Two builds, one source:

- **Inside a checkout**, `tools/config.R` (run by `configure`) builds against the in-repo
  `icechunk` crate, whatever its version: `tools/local-core.R` writes
  `src/rust/local/Cargo.toml`, a copy of the manifest with a path dependency, and its own
  `Cargo.lock`. Both are untracked, so builds never change tracked files.
- **A source tarball** (`R CMD build`, `remotes::install_github()`) has no in-repo crate
  next to it, and builds `src/rust/Cargo.toml` against the `icechunk` release on crates.io,
  with `--locked` and the committed `src/rust/Cargo.lock`. `ICECHUNK_R_USE_CRATES_IO=true`
  forces this inside a checkout too.

The Rust crate is its own Cargo workspace (it links against R and is built by
`R CMD INSTALL`), so `cargo` commands on the Icechunk workspace do not build it.
`ICECHUNK_R_TEST_HOOKS=true` at install time adds the test-only entry points the R tests
use; `just r-install` sets it.

The R package is versioned on its own while it is a prototype; it is not part of the
lockstep Rust, Python and JavaScript releases. Its changes are listed in `NEWS.md`.

## License

Apache License 2.0, like Icechunk.
