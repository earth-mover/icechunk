#' Use an Icechunk session as a pizzarr store
#'
#' Returns an R6 object that inherits from `pizzarr::Store`, so it can be passed as the
#' `store` argument of `pizzarr::zarr_open_group()`, `pizzarr::zarr_open_array()`,
#' `pizzarr::zarr_create()` and friends. Writes go to the session; call
#' `session$commit()` to make them visible.
#'
#' Icechunk stores Zarr version 3 only. When creating new arrays or groups with pizzarr,
#' pass `zarr_format = 3L` (pizzarr's default is version 2). Existing data is
#' detected automatically.
#'
#' Requires the pizzarr package.
#'
#' @param x An [IcechunkSession] or an [IcechunkStore].
#' @return A `IcechunkPizzarrStore` object.
#' @export
#' @examplesIf requireNamespace("pizzarr", quietly = TRUE)
#' repo <- create_repository(in_memory_storage())
#' session <- repo$writable_session("main")
#' store <- as_pizzarr_store(session)
#' z <- pizzarr::zarr_create(
#'   shape = c(4L, 4L), chunks = c(2L, 2L), dtype = "<f8",
#'   store = store, zarr_format = 3L
#' )
#' z$set_item("...", array(as.double(1:16), dim = c(4, 4)))
#' session$commit("write a 4x4 array")
as_pizzarr_store <- function(x) {
  check_installed("pizzarr", "as_pizzarr_store()")
  kv <- as_kv_store(x)
  IcechunkPizzarrStore$new(kv)
}

# pizzarr is only in Suggests. R6 evaluates `inherit` when the first object is created, not
# when the class is defined, so this definition does not need pizzarr at load time.
IcechunkPizzarrStore <- R6::R6Class("IcechunkPizzarrStore",
  inherit = pizzarr::Store,
  cloneable = FALSE,
  public = list(
    kv = NULL,
    initialize = function(kv) {
      super$initialize()
      self$kv <- kv
      writable <- !kv$read_only
      private$writeable <- writable
      private$erasable <- writable
      private$store_version <- 3
    },
    get_item = function(key) {
      value <- self$kv$get(pz_key(key))
      if (is.null(value)) stop("KeyError: ", key, call. = FALSE)
      value
    },
    set_item = function(key, value) {
      if (basename(key) %in% c(".zarray", ".zgroup", ".zattrs", ".zmetadata")) {
        stop(
          "Icechunk stores Zarr version 3 data only; pass `zarr_format = 3L` ",
          "when creating arrays or groups with pizzarr (tried to write '", key, "')",
          call. = FALSE
        )
      }
      if (is.character(value)) value <- charToRaw(paste(value, collapse = ""))
      self$kv$set(pz_key(key), value)
      invisible(NULL)
    },
    contains_item = function(key) {
      isTRUE(self$kv$exists(pz_key(key)))
    },
    delete_item = function(key) {
      self$kv$delete(pz_key(key))
      invisible(NULL)
    },
    listdir = function(path = NA) {
      entries <- self$kv$list_dir(pz_key(path))
      sort(unique(sub("/$", "", entries)))
    },
    rmdir = function(path = NA) {
      self$kv$delete_dir(pz_key(path))
      invisible(NULL)
    },
    rename = function(src_path, dst_path) {
      stop("NotImplementedError(rename): Icechunk stores do not support rename", call. = FALSE)
    },
    close = function() {
      invisible(NULL)
    },
    get_store_identifier = function() {
      # NULL keeps pizzarr on its pure-R path; its zarrs fast path only takes file paths
      # and URLs.
      NULL
    }
  )
)

# pizzarr passes NA or "" for the root and never a leading slash; normalise anyway.
pz_key <- function(key) {
  if (length(key) != 1L || is.na(key)) {
    return("")
  }
  key <- gsub("/+", "/", key)
  sub("^/", "", key)
}
