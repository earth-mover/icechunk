#' Errors signalled by icechunk
#'
#' Every error raised by this package is an R condition of class `icechunk_error`, so
#' `tryCatch(..., icechunk_error = function(e) ...)` catches all of them. The classes below
#' mirror icechunk-python's exception classes (`IcechunkError` and its subclasses), and each
#' condition has a field `kind`, the same stable code as Python's `IcechunkError.kind` (see
#' `icechunk_error_kinds()`):
#'
#' ```
#' icechunk_error                          IcechunkError
#' +-- icechunk_conflict_error             ConflictError
#' |   +-- icechunk_rebase_failed_error    RebaseFailedError
#' +-- icechunk_not_found_error            NotFoundError
#' |   +-- icechunk_node_not_found_error   NodeNotFoundError
#' |   +-- icechunk_snapshot_not_found_error
#' |   +-- icechunk_ref_not_found_error
#' |   +-- icechunk_repository_not_found_error
#' +-- icechunk_already_exists_error       AlreadyExistsError
#' +-- icechunk_read_only_error            ReadOnlyError
#' +-- icechunk_invalid_input_error        InvalidInputError
#' +-- icechunk_session_state_error        SessionStateError
#' +-- icechunk_storage_error              StorageError
#' +-- icechunk_format_error               FormatError
#' +-- icechunk_internal_error             InternalError
#' +-- icechunk_closed_handle_error        (R only)
#' +-- icechunk_interrupted_error          (R only)
#' ```
#'
#' * A conflict (`kind` `"commit-conflict"`, `"branch-update-conflict"`, ...) means the
#'   branch moved after the session started: open a new session and apply the change again.
#'   Its fields `expected_parent` and `actual_parent` hold the snapshot ids, when known.
#' * `icechunk_closed_handle_error` (`kind` `"closed-handle"`): an object was used after
#'   `$close()`, or was restored from a saved R session (external pointers do not survive
#'   `saveRDS()`).
#' * `icechunk_interrupted_error`: a call that only reads was cancelled with Ctrl-C
#'   (`kind` `"interrupted"`), or a writing call with a second Ctrl-C or after
#'   `ICECHUNK_R_INTERRUPT_TIMEOUT` (`kind` `"write-cancelled"`; see [icechunk-package]).
#'   Like R's own interrupts, it has class `interrupt` and not `error`:
#'   `try()` and `tryCatch(error = )` do not catch it, while `tryCatch(interrupt = )` and
#'   `tryCatch(icechunk_error = )` do.
#' * `icechunk_rebase_failed_error` has fields `snapshot` and `conflicts` (descriptions of
#'   the conflicts), as Python's `RebaseFailedError`. This package does not rebase on commit,
#'   so it does not occur yet.
#'
#' Messages include Icechunk's own error text and its chain of causes. A panic inside the
#' Rust library becomes an `icechunk_internal_error`; R keeps running.
#'
#' Reading a missing key with `IcechunkStore$get()` is not an error; it returns `NULL`.
#'
#' @return `icechunk_error_kinds()`: a character vector of all codes.
#' @name icechunk_conditions
#' @examples
#' repo <- create_repository(in_memory_storage())
#'
#' tryCatch(
#'   repo$lookup_branch("no-such-branch"),
#'   icechunk_ref_not_found_error = function(e) e$kind
#' )
#'
#' # two writers on one branch: the second commit conflicts
#' a <- repo$writable_session("main")
#' b <- repo$writable_session("main")
#' group <- charToRaw('{"zarr_format":3,"node_type":"group","attributes":{}}')
#' a$store$set("a/zarr.json", group)
#' b$store$set("b/zarr.json", group)
#' a$commit("first")
#' tryCatch(b$commit("second"), icechunk_conflict_error = function(e) e$kind)
#'
#' head(icechunk_error_kinds())
NULL

#' @rdname icechunk_conditions
#' @export
icechunk_error_kinds <- function() {
  ic_error_kinds()
}

icechunk_condition <- function(message, classes = "icechunk_error", call = NULL,
                               kind = "unknown", ...) {
  classes <- unique(c(classes, "icechunk_error"))
  # A cancelled call is an interrupt, not an error, so that try() and
  # tryCatch(error = ) do not swallow Ctrl-C.
  base <- if ("icechunk_interrupted_error" %in% classes) "interrupt" else "error"
  structure(
    class = c(classes, base, "condition"),
    list(message = message, call = call, kind = kind, ...)
  )
}

# Unwrap the result of an `ic_*` call, signalling a condition if it carries an error.
# Errors from Rust arrive as a list of class `icechunk_rust_error` (src/rust/src/error.rs).
.ic <- function(x, call = sys.call(-1)) {
  force(x) # run the call before collecting its warnings
  for (w in ic_take_warnings()) warning(w, call. = FALSE)
  if (inherits(x, "icechunk_rust_error")) {
    if (identical(x$kind, "write-cancelled")) {
      warning(
        "an interrupted write was cancelled before it finished; the repository is unchanged ",
        "or updated (commits are atomic), but unreferenced objects may remain",
        call. = FALSE
      )
    }
    stop(icechunk_condition(
      x$message, x$classes, call,
      kind = x$kind, expected_parent = x$expected_parent, actual_parent = x$actual_parent,
      snapshot = x$snapshot, conflicts = x$conflicts
    ))
  }
  x
}
