---
title: R
---

# Icechunk R

!!! warning "Experimental prototype"

    The R package is a prototype and is not ready for production use. Its API can change
    in any release without notice, it is not published on CRAN or r-universe, and it has
    not been tested at scale. Please try it and
    [report what you find](https://github.com/earth-mover/icechunk/issues).

The `icechunk` R package binds the Icechunk Rust library with [extendr](https://extendr.rs).
It lives in the [`icechunk-r`](https://github.com/earth-mover/icechunk/tree/main/icechunk-r)
directory of the Icechunk repository. Data written from R is ordinary Icechunk data; its tests
check that icechunk-python reads what R writes, and that R reads what icechunk-python writes.
Function, method and argument names follow icechunk-python.

The package moves bytes. To decode Zarr arrays, use it with
[pizzarr](https://cran.r-project.org/package=pizzarr) (read and write) or
[zarr](https://cran.r-project.org/package=zarr) (read only).

## Installation

You need R 4.2 or later and a Rust toolchain (rustc 1.95 or later, from
[rustup.rs](https://rustup.rs)). The first build compiles Icechunk and its dependencies and
takes several minutes.

```r
# install.packages("remotes")
remotes::install_github("earth-mover/icechunk", subdir = "icechunk-r")
install.packages("pizzarr")
```

## Quick start

### Create a repository and write data

```r
library(icechunk)

repo <- create_repository(local_filesystem_storage("my-repo"))

# Changes stay private to the session until it commits
session <- repo$writable_session("main")
store <- as_pizzarr_store(session)

# Icechunk stores Zarr version 3 only: pass zarr_format = 3L to pizzarr
root <- pizzarr::zarr_create_group(store, zarr_format = 3L)
root$create_dataset(
  "temperature",
  data = array(rnorm(24), dim = c(2, 3, 4)),
  shape = c(2L, 3L, 4L), chunks = c(1L, 3L, 4L), dtype = "<f8",
  dimension_names = c("time", "lat", "lon")
)
snapshot_id <- session$commit("Add temperature")
```

### Read data

```r
session <- repo$readonly_session(branch = "main")
group <- pizzarr::zarr_open_group(as_pizzarr_store(session), mode = "r")
group$get_item("temperature")$get_item("...")$data

# or with the zarr package, which reads through a read-only adapter
z <- zarr::zarr$new(as_zarr_store(session))
z[["/temperature"]][1, , ]
```

## Version control

```r
repo$create_tag("v1", snapshot_id)
repo$create_branch("experiment", snapshot_id)
repo$list_branches()

# History of a branch, newest first, as a data frame
repo$ancestry(branch = "main")[, c("id", "message", "written_at")]

# Read-only sessions at a tag, a snapshot, or a branch as of a time
repo$readonly_session(tag = "v1")
repo$readonly_session(snapshot_id = snapshot_id)
repo$readonly_session(branch = "main", as_of = Sys.time() - 3600)
```

Two sessions that start from the same snapshot and both commit to the same branch conflict.
The second commit signals an `icechunk_conflict_error`; open a new session and apply the
change again:

```r
tryCatch(
  session$commit("my change"),
  icechunk_conflict_error = function(e) message("someone else committed first; retry")
)
```

Errors are R conditions named after icechunk-python's exception classes: `icechunk_error`
for all of them, `icechunk_conflict_error`, `icechunk_not_found_error` (with
`icechunk_ref_not_found_error`, `icechunk_snapshot_not_found_error`, ...),
`icechunk_already_exists_error`, `icechunk_read_only_error`, `icechunk_invalid_input_error`,
`icechunk_storage_error` and more. Each carries the same `kind` code as Python's
`IcechunkError.kind`; `icechunk_error_kinds()` lists them.

## Storage and credentials

| Constructor                  | Where                                 |
|------------------------------|---------------------------------------|
| `local_filesystem_storage()` | a local directory                     |
| `in_memory_storage()`        | memory                                |
| `s3_storage()`               | Amazon S3 or an S3-compatible service |
| `gcs_storage()`              | Google Cloud Storage                  |

Public data can be read anonymously, for example the ERA5 sample from
[Sample Datasets](../sample-datasets.md):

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
```

As in icechunk-python, credentials are arguments of `s3_storage()` and `gcs_storage()`: none
(credentials from the provider's usual environment variables and configuration files),
`anonymous = TRUE`, explicit keys (`access_key_id`, `secret_access_key`, `session_token`) or
tokens (`bearer_token`, `service_account_file`, ...), or `get_credentials`, an R function that
returns short-lived credentials:

```r
get_keys <- function() {
  # call your token service here
  s3_static_credentials(
    access_key_id = "...",
    secret_access_key = "...",
    session_token = "...",
    expires_after = Sys.time() + 3600
  )
}
storage <- s3_storage(
  "my-bucket", prefix = "my-repo", region = "us-east-1",
  get_credentials = get_keys
)
```

Icechunk calls the function the first time it needs credentials, and again shortly before
they expire. The function always runs on the main R thread, while an Icechunk call is in
progress. For GCS, it returns `gcs_bearer_credential()`.

S3-compatible services take `endpoint_url`, and usually `force_path_style = TRUE` (and
`allow_http = TRUE` for plain HTTP endpoints).

## How calls run

Every function blocks until Icechunk has finished. Network I/O runs on a small pool of
background threads (`ICECHUNK_R_WORKER_THREADS`, default 4) that never call into R.
Ctrl-C cancels a call that only reads. A call that changes a repository, session or store
(a commit, a branch or tag change, a write) finishes first, and R handles the interrupt
afterwards; a second Ctrl-C (or `ICECHUNK_R_INTERRUPT_TIMEOUT` seconds after the first)
cancels it with a warning. Commits and ref updates are atomic, so a cancelled write leaves
the repository unchanged or updated, plus at most unreferenced objects that garbage
collection removes.
Objects hold external pointers, so they cannot be saved with `saveRDS()` or sent to other
processes; open the repository again in each process. After a process has used Icechunk,
its children forked by `parallel::mclapply()` cannot; use a PSOCK cluster instead.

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

- Virtual chunk references, garbage collection, snapshot expiration, rebase and moving
  nodes.
- Azure and HTTP storage.
- Zarr version 2, which Icechunk does not store.

## Demo notebooks

The [`icechunk-r/notebooks`](https://github.com/earth-mover/icechunk/tree/main/icechunk-r/notebooks)
directory has Jupyter notebooks (R kernel) that walk through these features.
