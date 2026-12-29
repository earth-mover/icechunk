#' IcechunkSession
#'
#' A view of a repository at one snapshot. Read-only sessions come from
#' `repo$readonly_session()`; writable sessions from `repo$writable_session()` track
#' uncommitted changes until `commit()`.
#'
#' Get a key/value interface with `$store`, a pizzarr store with
#' [as_pizzarr_store()], or a zarr store with [as_zarr_store()].
#'
#' A commit fails with an `icechunk_conflict_error` when the branch moved after the
#' session started; see [icechunk_conditions].
#'
#' @examples
#' repo <- create_repository(in_memory_storage())
#' session <- repo$writable_session("main")
#' session$read_only
#' session$branch
#'
#' session$store$set(
#'   "zarr.json",
#'   charToRaw('{"zarr_format":3,"node_type":"group","attributes":{}}')
#' )
#' session$has_uncommitted_changes
#' id <- session$commit("add the root group")
#' session$snapshot_id == id
#'
#' # a committed session is read-only; start a new one to keep working
#' session$read_only
#' session <- repo$writable_session("main")
#'
#' # throw away work instead of committing it
#' session$store$set(
#'   "scratch/zarr.json",
#'   charToRaw('{"zarr_format":3,"node_type":"group","attributes":{}}')
#' )
#' session$discard_changes()
#' session$store$exists("scratch/zarr.json")
#'
#' @field read_only Is this a read-only session?
#' @field branch The branch of a writable session; `NULL` for read-only sessions, which
#'   are detached from refs even when opened at a branch.
#' @field snapshot_id The snapshot this session is based on.
#' @field has_uncommitted_changes Does the session hold uncommitted changes?
#' @field store The Zarr key/value store over this session, an [IcechunkStore].
#' @export
IcechunkSession <- R6::R6Class("IcechunkSession",
  cloneable = FALSE,
  public = list(
    #' @description Use `repo$readonly_session()` or `repo$writable_session()`.
    #' @param ptr External pointer from Rust.
    initialize = function(ptr) {
      private$ptr <- ptr
    },

    #' @description Commit the session's changes to its branch. The commit runs to
    #'   completion after a first Ctrl-C (see "Interrupts" in [icechunk-package]).
    #' @param message Commit message.
    #' @param metadata Optional named list stored with the commit.
    #' @param allow_empty Allow a commit with no changes.
    #' @return The new snapshot id, invisibly. If the branch moved since the session
    #'   started, signals an `icechunk_conflict_error`. After a successful commit the
    #'   session becomes read-only (at the new snapshot); open a new writable session to
    #'   make more changes.
    commit = function(message, metadata = NULL, allow_empty = FALSE) {
      check_string(message)
      check_flag(allow_empty)
      meta <- if (is.null(metadata)) {
        ""
      } else {
        if (!is.list(metadata) || (length(metadata) && is.null(names(metadata)))) {
          stop("`metadata` must be a named list", call. = FALSE)
        }
        if (length(metadata) == 0L) "{}" else json(metadata)
      }
      invisible(.ic(ic_session_commit(private$p(), message, meta, allow_empty)))
    },

    #' @description Throw away uncommitted changes.
    discard_changes = function() {
      .ic(ic_session_discard_changes(private$p()))
      invisible(self)
    },

    #' @description Release the session. Stores made from it keep working.
    close = function() {
      .ic(ic_session_close(private$ptr))
      invisible(self)
    },

    #' @description Is the session still open?
    is_open = function() ic_session_is_open(private$ptr),

    #' @description Print a summary.
    #' @param ... Ignored.
    print = function(...) {
      if (!self$is_open()) {
        cat("<IcechunkSession> (closed)\n")
        return(invisible(self))
      }
      i <- private$info()
      cat("<IcechunkSession> ", if (i$read_only) "read-only" else "writable", "\n", sep = "")
      if (nzchar(i$branch)) cat("  branch:      ", i$branch, "\n", sep = "")
      cat("  snapshot_id: ", i$snapshot_id, "\n", sep = "")
      if (!i$read_only) cat("  uncommitted: ", i$has_uncommitted_changes, "\n", sep = "")
      invisible(self)
    }
  ),
  active = list(
    read_only = function() private$info()$read_only,
    branch = function() {
      b <- private$info()$branch
      if (nzchar(b)) b else NULL
    },
    snapshot_id = function() private$info()$snapshot_id,
    has_uncommitted_changes = function() private$info()$has_uncommitted_changes,
    store = function() IcechunkStore$new(.ic(ic_session_store(private$p())))
  ),
  private = list(
    ptr = NULL,
    p = function() private$ptr,
    info = function() .ic(ic_session_info(private$ptr))
  )
)
