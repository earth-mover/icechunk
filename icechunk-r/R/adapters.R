# Helpers shared by the pizzarr and zarr store adapters.

check_installed <- function(pkg, what) {
  if (!requireNamespace(pkg, quietly = TRUE)) {
    stop(sprintf("%s needs the %s package", what, pkg), call. = FALSE)
  }
  invisible(TRUE)
}

# The IcechunkStore of a session, or the store itself.
as_kv_store <- function(x) {
  if (inherits(x, "IcechunkSession")) {
    return(x$store)
  }
  if (!inherits(x, "IcechunkStore")) {
    stop("`x` must be an IcechunkSession or IcechunkStore", call. = FALSE)
  }
  x
}
