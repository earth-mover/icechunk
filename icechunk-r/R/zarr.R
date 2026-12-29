#' Use an Icechunk session as a store for the zarr package
#'
#' Returns a read-only R6 object that inherits from `zarr::zarr_store`, so it can be
#' opened with `zarr::zarr$new()`. (zarr 0.5.1's `open_zarr()` only accepts locations.)
#' This adapter covers reading. To write, use
#' [as_pizzarr_store()] or the key/value methods of [IcechunkStore].
#'
#' Requires the zarr package.
#'
#' @param x An [IcechunkSession] or an [IcechunkStore].
#' @return A `IcechunkZarrStore` object.
#' @export
#' @examplesIf requireNamespace("zarr", quietly = TRUE)
#' repo <- create_repository(in_memory_storage())
#' session <- repo$writable_session("main")
#' session$store$set(
#'   "zarr.json",
#'   charToRaw('{"zarr_format":3,"node_type":"group","attributes":{"title":"demo"}}')
#' )
#' session$commit("root group")
#' z <- zarr::zarr$new(as_zarr_store(repo$readonly_session(branch = "main")))
#' z
as_zarr_store <- function(x) {
  check_installed("zarr", "as_zarr_store()")
  kv <- as_kv_store(x)
  IcechunkZarrStore$new(kv)
}

# zarr is only in Suggests; R6 evaluates `inherit` when the first object is created.
# zarr passes node prefixes as "" or "/" for the root and "a/b/" otherwise.
IcechunkZarrStore <- R6::R6Class("IcechunkZarrStore",
  inherit = zarr::zarr_store,
  cloneable = FALSE,
  public = list(
    kv = NULL,
    initialize = function(kv) {
      super$initialize(read_only = TRUE, version = 3L)
      private$.supports_consolidated_metadata <- FALSE
      private$.supports_deletes <- FALSE
      private$.supports_writes <- FALSE
      private$.chunk_sep <- "/"
      self$kv <- kv
    },
    exists = function(key) self$kv$exists(key),
    get = function(key, prototype = NULL, byte_range = NULL) {
      if (is.null(byte_range)) {
        self$kv$get(key)
      } else if (length(byte_range) == 1L) {
        self$kv$get(key, offset = byte_range)
      } else {
        self$kv$get(key, offset = byte_range[1L], length = byte_range[2L] - byte_range[1L])
      }
    },
    get_many = function(keys) unname(self$kv$get_many(keys)),
    getsize = function(key) self$kv$getsize(key),
    list = function() self$kv$list(),
    list_prefix = function(prefix) self$kv$list_prefix(zarr_node(prefix)),
    list_dir = function(prefix) self$kv$list_dir(zarr_node(prefix)),
    list_chunks = function(prefix) {
      keys <- self$kv$list_prefix(zarr_node(prefix))
      keys[startsWith(keys, paste0(zarr_prefix(prefix), "c/"))]
    },
    get_metadata = function(prefix) {
      raw <- self$kv$get(paste0(zarr_prefix(prefix), "zarr.json"))
      if (is.null(raw)) {
        return(NULL)
      }
      jsonlite::fromJSON(rawToChar(raw), simplifyDataFrame = FALSE)
    }
  ),
  active = list(
    friendlyClassName = function(value) "Icechunk session (read-only)",
    separator = function(value) "/"
  )
)

# "" or "/" -> "", "a/b/" -> "a/b/"
zarr_prefix <- function(prefix) {
  prefix <- sub("^/+", "", prefix)
  if (nzchar(prefix) && !endsWith(prefix, "/")) prefix <- paste0(prefix, "/")
  prefix
}

# "a/b/" -> "a/b", the node path icechunk's listing functions take.
zarr_node <- function(prefix) sub("/$", "", zarr_prefix(prefix))
