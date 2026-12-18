#' IcechunkStore
#'
#' The Zarr key/value interface over a session: keys are strings such as
#' `"temperature/zarr.json"` or `"temperature/c/0/0"` (no leading slash) and values are
#' raw vectors. This class moves bytes only; use [as_pizzarr_store()] to decode arrays.
#'
#' Get one with `session$store`. Writes (`set()`, `set_if_not_exists()`, `delete()`,
#' `delete_dir()`) run to completion after a first Ctrl-C (see "Interrupts" in
#' [icechunk-package]).
#'
#' A missing key reads as `NULL`, not an error. Writes need a writable session and are
#' visible to others only after `session$commit()`.
#'
#' @examples
#' repo <- create_repository(in_memory_storage())
#' kv <- repo$writable_session("main")$store
#'
#' kv$set(
#'   "zarr.json",
#'   charToRaw('{"zarr_format":3,"node_type":"group","attributes":{"title":"demo"}}')
#' )
#' kv$exists("zarr.json")
#' rawToChar(kv$get("zarr.json"))
#' kv$get("zarr.json", offset = 0, length = 15)
#' kv$get("missing/zarr.json")
#' kv$list()
#' kv$list_dir("")
#' kv$getsize("zarr.json")
#'
#' @field read_only Is the underlying session read-only?
#' @export
IcechunkStore <- R6::R6Class("IcechunkStore",
  cloneable = FALSE,
  public = list(
    #' @description Use `session$store`.
    #' @param ptr External pointer from Rust.
    initialize = function(ptr) {
      private$ptr <- ptr
    },

    #' @description Read a value, or part of it.
    #' @param key Key.
    #' @param offset,length Read `length` bytes starting at `offset` (both optional;
    #'   `offset` alone reads to the end). A negative `offset` with no `length` reads
    #'   the last `-offset` bytes.
    #' @param suffix Read the last `suffix` bytes.
    #' @return A raw vector, or `NULL` if the key does not exist.
    get = function(key, offset = NULL, length = NULL, suffix = NULL) {
      check_string(key)
      r <- byte_range_args(offset, length, suffix)
      .ic(ic_store_get(private$p(), key, r$kind, r$a, r$b))
    },

    #' @description Read several whole values in one concurrent call.
    #' @param keys Character vector of keys.
    #' @return A list of raw vectors (`NULL` for missing keys), named by key.
    get_many = function(keys) {
      if (!is.character(keys) || anyNA(keys)) {
        stop("`keys` must be a character vector", call. = FALSE)
      }
      out <- .ic(ic_store_get_many(private$p(), keys))
      names(out) <- keys
      out
    },

    #' @description Does a key exist?
    #' @param key Key.
    #' @return `TRUE` or `FALSE`. Keys that Icechunk cannot store (Zarr v2 metadata,
    #'   malformed keys) are reported as `FALSE`.
    exists = function(key) {
      check_string(key)
      .ic(ic_store_exists(private$p(), key))
    },

    #' @description Write a value.
    #' @param key Key.
    #' @param value Raw vector.
    set = function(key, value) {
      check_string(key)
      if (!is.raw(value)) stop("`value` must be a raw vector", call. = FALSE)
      .ic(ic_store_set(private$p(), key, value))
      invisible(self)
    },

    #' @description Write a value only if the key does not exist yet.
    #' @param key Key.
    #' @param value Raw vector.
    set_if_not_exists = function(key, value) {
      check_string(key)
      if (!is.raw(value)) stop("`value` must be a raw vector", call. = FALSE)
      .ic(ic_store_set_if_not_exists(private$p(), key, value))
      invisible(self)
    },

    #' @description Delete a key. Deleting a missing key is not an error.
    #' @param key Key.
    delete = function(key) {
      check_string(key)
      .ic(ic_store_delete(private$p(), key))
      invisible(self)
    },

    #' @description Delete every key under a prefix (a group or array and its children).
    #' @param prefix Prefix, without a trailing slash; `""` deletes everything.
    delete_dir = function(prefix) {
      check_string(prefix)
      .ic(ic_store_delete_dir(private$p(), prefix))
      invisible(self)
    },

    #' @description All keys.
    #' @return A sorted character vector.
    list = function() sort(.ic(ic_store_list(private$p()))),

    #' @description All keys under a prefix. Icechunk only accepts prefixes that name a
    #'   group or array (such as `"temperature"`), not arbitrary key prefixes.
    #' @param prefix Prefix.
    list_prefix = function(prefix) {
      check_string(prefix)
      sort(.ic(ic_store_list_prefix(private$p(), prefix)))
    },

    #' @description Immediate children of a prefix: metadata keys and the names of child
    #'   groups, arrays and chunk directories, without trailing slashes.
    #' @param prefix Prefix, `""` for the root.
    #' @return A sorted character vector.
    list_dir = function(prefix = "") {
      check_string(prefix)
      sort(.ic(ic_store_list_dir(private$p(), prefix)))
    },

    #' @description Size of a value in bytes.
    #' @param key Key.
    #' @return A number.
    getsize = function(key) {
      check_string(key)
      .ic(ic_store_getsize(private$p(), key))
    },

    #' @description Release the store.
    close = function() {
      .ic(ic_store_close(private$ptr))
      invisible(self)
    },

    #' @description Is the store still open?
    is_open = function() ic_store_is_open(private$ptr),

    #' @description Print a summary.
    #' @param ... Ignored.
    print = function(...) {
      if (!self$is_open()) {
        cat("<IcechunkStore> (closed)\n")
      } else {
        cat("<IcechunkStore> ", if (self$read_only) "read-only" else "writable", "\n", sep = "")
      }
      invisible(self)
    }
  ),
  active = list(
    read_only = function() .ic(ic_store_read_only(private$ptr))
  ),
  private = list(
    ptr = NULL,
    p = function() private$ptr
  )
)

check_count <- function(x, name) {
  if (!is.numeric(x) || length(x) != 1L || is.na(x) || x != trunc(x)) {
    stop(sprintf("`%s` must be a single whole number", name), call. = FALSE)
  }
  as.double(x)
}

byte_range_args <- function(offset = NULL, length = NULL, suffix = NULL) {
  if (!is.null(suffix)) {
    if (!is.null(offset) || !is.null(length)) {
      stop("`suffix` cannot be combined with `offset` or `length`", call. = FALSE)
    }
    return(list(kind = "suffix", a = check_count(suffix, "suffix"), b = 0))
  }
  if (is.null(offset) && is.null(length)) {
    return(list(kind = "all", a = 0, b = 0))
  }
  offset <- if (is.null(offset)) 0 else check_count(offset, "offset")
  if (is.null(length)) {
    if (offset < 0) return(list(kind = "suffix", a = -offset, b = 0))
    return(list(kind = "from", a = offset, b = 0))
  }
  length <- check_count(length, "length")
  if (offset < 0 || length < 0) {
    stop("`offset` and `length` must be non-negative when both are given", call. = FALSE)
  }
  list(kind = "bounded", a = offset, b = length)
}
