#' Open or create an Icechunk repository
#'
#' A repository is the versioned container: it holds snapshots (commits), branches and
#' tags. Read and write data through a session, see [IcechunkRepository].
#'
#' These correspond to icechunk-python's `Repository.create()`, `Repository.open()`,
#' `Repository.open_or_create()` and `Repository.exists()`.
#'
#' @param storage An `IcechunkStorage` from [local_filesystem_storage()],
#'   [in_memory_storage()], [s3_storage()] or [gcs_storage()].
#' @param config `NULL`, or settings from [repository_config()].
#' @return An [IcechunkRepository]; `repository_exists()` returns `TRUE` or `FALSE`.
#' @name repository
#' @examples
#' repo <- create_repository(in_memory_storage())
#' repo$list_branches()
#' repo <- create_repository(
#'   in_memory_storage(),
#'   config = repository_config(inline_chunk_threshold_bytes = 128)
#' )
#' repo$config$inline_chunk_threshold_bytes
NULL

config_fields <- c(
  "inline_chunk_threshold_bytes", "get_partial_values_concurrency",
  "max_concurrent_requests", "compression_level"
)

#' Repository settings
#'
#' A subset of icechunk-python's `RepositoryConfig`. Unset (`NULL`) settings keep Icechunk's
#' defaults. `repo$config` returns the same structure.
#'
#' @param inline_chunk_threshold_bytes Chunks smaller than this are stored inline in the
#'   manifest.
#' @param get_partial_values_concurrency Concurrency of `IcechunkStore$get_many()`.
#' @param max_concurrent_requests Maximum number of concurrent requests to storage.
#' @param compression_level Compression level of Icechunk's metadata files.
#' @return A named list of class `icechunk_repository_config`.
#' @export
#' @examples
#' repository_config(inline_chunk_threshold_bytes = 512)
repository_config <- function(inline_chunk_threshold_bytes = NULL,
                              get_partial_values_concurrency = NULL,
                              max_concurrent_requests = NULL, compression_level = NULL) {
  values <- list(
    inline_chunk_threshold_bytes = inline_chunk_threshold_bytes,
    get_partial_values_concurrency = get_partial_values_concurrency,
    max_concurrent_requests = max_concurrent_requests,
    compression_level = compression_level
  )
  for (name in config_fields) {
    x <- values[[name]]
    if (!is.null(x)) values[name] <- list(check_count(x, name))
  }
  structure(values, class = "icechunk_repository_config")
}

config_json <- function(config) {
  if (is.null(config)) {
    return("")
  }
  if (!inherits(config, "icechunk_repository_config")) {
    stop("`config` must be NULL or come from repository_config()", call. = FALSE)
  }
  json(unclass(config))
}

check_storage <- function(storage) {
  if (!inherits(storage, "IcechunkStorage")) {
    stop("`storage` must be an IcechunkStorage, see ?storage", call. = FALSE)
  }
  storage$pointer()
}

#' @rdname repository
#' @export
create_repository <- function(storage, config = NULL) {
  IcechunkRepository$new(.ic(ic_repo_create(check_storage(storage), config_json(config))))
}

#' @rdname repository
#' @export
open_repository <- function(storage, config = NULL) {
  IcechunkRepository$new(.ic(ic_repo_open(check_storage(storage), config_json(config))))
}

#' @rdname repository
#' @export
open_or_create_repository <- function(storage, config = NULL) {
  IcechunkRepository$new(.ic(ic_repo_open_or_create(check_storage(storage), config_json(config))))
}

#' @rdname repository
#' @export
repository_exists <- function(storage) {
  .ic(ic_repo_exists(check_storage(storage)))
}

# Turn branch/tag/snapshot_id/as_of arguments into the (kind, value, as_of) triple the
# Rust side expects. Exactly one of branch, tag, snapshot_id, as in icechunk-python.
version_args <- function(branch = NULL, tag = NULL, snapshot_id = NULL, as_of = NULL) {
  given <- c(branch = !is.null(branch), tag = !is.null(tag), snapshot_id = !is.null(snapshot_id))
  if (sum(given) != 1L) {
    stop("give exactly one of `branch`, `tag` or `snapshot_id`", call. = FALSE)
  }
  if (!is.null(as_of) && is.null(branch)) {
    stop("`as_of` can only be used with `branch`", call. = FALSE)
  }
  as_of_str <- if (is.null(as_of)) {
    ""
  } else {
    format(as.POSIXct(as_of, tz = "UTC"), "%Y-%m-%dT%H:%M:%OS6Z", tz = "UTC")
  }
  if (!is.null(branch)) {
    check_string(branch)
    list(kind = "branch", value = branch, as_of = as_of_str)
  } else if (!is.null(tag)) {
    check_string(tag)
    list(kind = "tag", value = tag, as_of = "")
  } else {
    check_string(snapshot_id)
    list(kind = "snapshot", value = snapshot_id, as_of = "")
  }
}

#' IcechunkRepository
#'
#' A versioned Icechunk repository. Create one with [create_repository()],
#' [open_repository()] or [open_or_create_repository()]. Methods and fields follow
#' icechunk-python's `Repository`.
#'
#' Snapshot ids are 20-character strings. Branch and tag operations take effect
#' immediately in storage; there is nothing to commit. A first Ctrl-C lets them finish
#' (see "Interrupts" in [icechunk-package]).
#'
#' Errors are signalled as classed conditions; see [icechunk_conditions].
#'
#' @field config The repository settings, as [repository_config()] returns them.
#' @seealso [repository] for constructors, [IcechunkSession] for reading and writing.
#' @export
#' @examples
#' repo <- create_repository(in_memory_storage())
#'
#' # write something so there is history to look at
#' session <- repo$writable_session("main")
#' session$store$set(
#'   "zarr.json",
#'   charToRaw('{"zarr_format":3,"node_type":"group","attributes":{}}')
#' )
#' first <- session$commit("root group", metadata = list(author = "example"))
#'
#' repo$create_tag("v1", first)
#' repo$create_branch("dev", first)
#' repo$list_branches()
#' repo$list_tags()
#' repo$lookup_tag("v1") == first
#' repo$ancestry(branch = "main")[, c("id", "message")]
#' repo$config
#'
#' # read-only views at a branch, a tag or a snapshot id
#' repo$readonly_session(tag = "v1")$snapshot_id
#' repo$readonly_session(snapshot_id = first)$store$list()
IcechunkRepository <- R6::R6Class("IcechunkRepository",
  cloneable = FALSE,
  public = list(
    #' @description Use [open_repository()] and friends instead.
    #' @param ptr External pointer from Rust.
    initialize = function(ptr) {
      private$ptr <- ptr
    },

    #' @description Names of all branches.
    #' @return A sorted character vector.
    list_branches = function() sort(.ic(ic_repo_list_branches(private$p()))),

    #' @description Snapshot id at the tip of a branch.
    #' @param branch Branch name.
    #' @return A snapshot id (string).
    lookup_branch = function(branch) {
      check_string(branch)
      .ic(ic_repo_lookup_branch(private$p(), branch))
    },

    #' @description Create a branch pointing at a snapshot.
    #' @param branch New branch name.
    #' @param snapshot_id Snapshot to point at.
    create_branch = function(branch, snapshot_id) {
      check_string(branch)
      check_string(snapshot_id)
      .ic(ic_repo_create_branch(private$p(), branch, snapshot_id))
      invisible(self)
    },

    #' @description Point an existing branch at another snapshot.
    #' @param branch Branch name.
    #' @param snapshot_id Snapshot to point at.
    #' @param from_snapshot_id If given, reset only if the branch still points at this
    #'   snapshot; otherwise signal an `icechunk_conflict_error`.
    reset_branch = function(branch, snapshot_id, from_snapshot_id = NULL) {
      check_string(branch)
      check_string(snapshot_id)
      check_string(from_snapshot_id, allow_null = TRUE)
      from <- if (is.null(from_snapshot_id)) "" else from_snapshot_id
      .ic(ic_repo_reset_branch(private$p(), branch, snapshot_id, from))
      invisible(self)
    },

    #' @description Delete a branch (not `main`).
    #' @param branch Branch name.
    delete_branch = function(branch) {
      check_string(branch)
      .ic(ic_repo_delete_branch(private$p(), branch))
      invisible(self)
    },

    #' @description Names of all tags.
    #' @return A sorted character vector.
    list_tags = function() sort(.ic(ic_repo_list_tags(private$p()))),

    #' @description Snapshot id a tag points at.
    #' @param tag Tag name.
    #' @return A snapshot id (string).
    lookup_tag = function(tag) {
      check_string(tag)
      .ic(ic_repo_lookup_tag(private$p(), tag))
    },

    #' @description Create a tag. Tags cannot be moved, and a deleted tag name cannot be
    #'   reused.
    #' @param tag New tag name.
    #' @param snapshot_id Snapshot to tag.
    create_tag = function(tag, snapshot_id) {
      check_string(tag)
      check_string(snapshot_id)
      .ic(ic_repo_create_tag(private$p(), tag, snapshot_id))
      invisible(self)
    },

    #' @description Delete a tag.
    #' @param tag Tag name.
    delete_tag = function(tag) {
      check_string(tag)
      .ic(ic_repo_delete_tag(private$p(), tag))
      invisible(self)
    },

    #' @description Commit history, newest first.
    #' @param branch,tag,snapshot_id Where to start; give exactly one.
    #' @return A data.frame with columns `id`, `parent_id`, `message`, `written_at`
    #'   (POSIXct, UTC) and `metadata` (a list column of named lists).
    ancestry = function(branch = NULL, tag = NULL, snapshot_id = NULL) {
      v <- version_args(branch, tag, snapshot_id)
      cols <- .ic(ic_repo_ancestry(private$p(), v$kind, v$value, v$as_of))
      parent <- cols$parent_id
      parent[parent == ""] <- NA_character_
      df <- data.frame(
        id = cols$id,
        parent_id = parent,
        message = cols$message,
        written_at = as.POSIXct(cols$written_at, origin = "1970-01-01", tz = "UTC"),
        stringsAsFactors = FALSE
      )
      df$metadata <- lapply(cols$metadata, jsonlite::fromJSON, simplifyVector = FALSE)
      df
    },

    #' @description A read-only session at a branch tip, tag, or snapshot.
    #' @param branch,tag,snapshot_id Give exactly one.
    #' @param as_of With `branch`, open the last snapshot at or before this time (POSIXct).
    #' @return An [IcechunkSession].
    readonly_session = function(branch = NULL, tag = NULL, snapshot_id = NULL, as_of = NULL) {
      v <- version_args(branch, tag, snapshot_id, as_of)
      IcechunkSession$new(.ic(ic_repo_readonly_session(private$p(), v$kind, v$value, v$as_of)))
    },

    #' @description A writable session on a branch. Writes become visible to others
    #'   only after `commit()`.
    #' @param branch Branch name.
    #' @return An [IcechunkSession].
    writable_session = function(branch) {
      check_string(branch)
      IcechunkSession$new(.ic(ic_repo_writable_session(private$p(), branch)))
    },

    #' @description Release the repository. Open sessions keep working.
    close = function() {
      .ic(ic_repo_close(private$ptr))
      invisible(self)
    },

    #' @description Is the repository still open?
    is_open = function() ic_repo_is_open(private$ptr),

    #' @description Print a summary.
    #' @param ... Ignored.
    print = function(...) {
      if (!self$is_open()) {
        cat("<IcechunkRepository> (closed)\n")
      } else {
        cat("<IcechunkRepository>\n")
        cat("  branches: ", paste(self$list_branches(), collapse = ", "), "\n", sep = "")
        tags <- self$list_tags()
        if (length(tags)) cat("  tags:     ", paste(tags, collapse = ", "), "\n", sep = "")
      }
      invisible(self)
    }
  ),
  active = list(
    config = function() {
      values <- jsonlite::fromJSON(.ic(ic_repo_config(private$p())), simplifyVector = FALSE)
      structure(values[config_fields], names = config_fields,
        class = "icechunk_repository_config"
      )
    }
  ),
  private = list(
    ptr = NULL,
    p = function() private$ptr
  )
)
