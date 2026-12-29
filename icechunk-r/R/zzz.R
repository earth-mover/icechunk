#' @details
#' **This package is an experimental prototype.** Its interface may change without notice
#' and it is not ready for production use.
#'
#' Start with [create_repository()] or [open_repository()] on a storage backend
#' ([local_filesystem_storage()], [in_memory_storage()], [s3_storage()], [gcs_storage()]),
#' open a session with `repo$readonly_session()` or `repo$writable_session()`, and read or
#' write through [as_pizzarr_store()], [as_zarr_store()] or the raw key/value
#' [IcechunkStore]. See `vignette("icechunk")`. Names and arguments follow icechunk-python.
#'
#' Every call blocks until Icechunk has finished. Network I/O runs on background threads
#' that never call into R. Errors are classed conditions, see [icechunk_conditions].
#'
#' @section Environment variables:
#' * `ICECHUNK_R_WORKER_THREADS`: number of I/O worker threads (default 4, at most 64).
#'   Read once, when the first call is made.
#' * The usual AWS (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`,
#'   `AWS_PROFILE`, ...) and Google (`GOOGLE_APPLICATION_CREDENTIALS`, ...) variables are
#'   read by [s3_from_env_credentials()] and [gcs_from_env_credentials()].
#'
#' @section Interrupts:
#' Ctrl-C cancels a call that only reads (opening a repository or session, listing,
#' reading keys, history) with an `icechunk_interrupted_error`. A call that writes (creating
#' a repository, commit, discarding changes, creating, resetting or deleting branches and
#' tags, writing or deleting keys) is not cancelled by a first Ctrl-C: it runs to completion,
#' and R handles the interrupt after it returns. A second Ctrl-C, or the first one plus
#' `ICECHUNK_R_INTERRUPT_TIMEOUT` seconds (environment variable, unset by default), cancels
#' the write with a warning and an `icechunk_interrupted_error` of kind
#' `"write-cancelled"`. Icechunk's commits and branch and tag updates are atomic, so a
#' cancelled write leaves the repository unchanged or updated, plus at most unreferenced
#' objects that garbage collection removes; discard a session whose write was cancelled.
#' Interrupts suspended by R (`suspendInterrupts()`) are left to R. Like R's own
#' interrupts, a cancellation has class `interrupt`, not `error`, so `try()` and
#' `tryCatch(error = )` do not catch it (see [icechunk_conditions]).
#'
#' @section Processes:
#' The I/O runtime does not survive `fork()`. If icechunk has been used in a process, do
#' not use it again in children created by `parallel::mclapply()`; use a PSOCK cluster
#' (`parallel::makeCluster()`) or callr instead. Objects cannot be sent to other processes
#' (they hold external pointers); re-open the repository in each worker.
#'
#' @keywords internal
"_PACKAGE"

## usethis namespace: start
#' @importFrom R6 R6Class
## usethis namespace: end
NULL

#' Versions of the icechunk R package and of the Icechunk library
#'
#' @return A list with the version of this R package and of the Icechunk Rust crate it was
#'   built against. A build against the crate of an Icechunk checkout (rather than a release
#'   from crates.io) is marked `(local)`.
#' @export
#' @examples
#' icechunk_versions()
icechunk_versions <- function() {
  list(
    icechunk_r = as.character(utils::packageVersion("icechunk")),
    icechunk = ic_core_version()
  )
}

json <- function(x) {
  as.character(jsonlite::toJSON(x, auto_unbox = TRUE, null = "null", digits = NA))
}

check_string <- function(x, name = deparse(substitute(x)), allow_null = FALSE) {
  if (allow_null && is.null(x)) {
    return(invisible(x))
  }
  if (!is.character(x) || length(x) != 1L || is.na(x)) {
    stop(sprintf("`%s` must be a single string", name), call. = FALSE)
  }
  invisible(x)
}

check_flag <- function(x, name = deparse(substitute(x))) {
  if (!is.logical(x) || length(x) != 1L || is.na(x)) {
    stop(sprintf("`%s` must be TRUE or FALSE", name), call. = FALSE)
  }
  invisible(x)
}
