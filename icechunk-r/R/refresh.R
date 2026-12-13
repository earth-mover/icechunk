#' Credentials refreshed by an R function
#'
#' Cloud providers often hand out short-lived credentials: STS session tokens, OAuth2
#' bearer tokens, or keys vended by a data platform. Give icechunk an R function that returns
#' fresh credentials, as the `get_credentials` argument of [s3_storage()] or [gcs_storage()]
#' (or of these constructors); icechunk calls it the first time it needs credentials and
#' again whenever the previous ones are about to expire.
#'
#' `get_credentials` takes no arguments. For S3 it returns [s3_static_credentials()]; for
#' GCS it returns [gcs_bearer_credential()], or the token as a single string. Set
#' `expires_after` on what you return: credentials without an expiry are reused for the
#' life of the storage, and credentials that expire within two minutes are fetched again
#' before use.
#'
#' @section How and when `get_credentials` runs:
#' icechunk does its network I/O on background threads, which must never run R code. When
#' one of them needs credentials it sends a request to the R thread and waits; the request
#' is handled while R is waiting for an icechunk call (such as `repo$list_branches()` or a
#' pizzarr read), so `get_credentials` always runs on the main R thread, in the R session
#' that made the storage.
#'
#' This has three consequences:
#' * `get_credentials` must not call icechunk functions itself.
#' * If icechunk needs credentials while R is not inside an icechunk call, the request
#'   waits up to 60 seconds for the next call and then fails. In normal use every
#'   credential request comes from a call in progress.
#' * The storage cannot be used from another process (for example a parallel worker); the
#'   function is not serialised. Create the storage in each process instead.
#'
#' An error raised by `get_credentials` becomes an [icechunk_error][icechunk_conditions]
#' from the icechunk call that needed the credentials, with the R error message included.
#' The function is kept alive (not garbage collected) for as long as any storage,
#' repository or session that uses it exists.
#'
#' @param get_credentials A function with no arguments that returns credentials, as
#'   described above.
#' @param scatter_initial_credentials Call `get_credentials` once now and use its result
#'   until it expires, as in icechunk-python.
#' @return A credentials object.
#' @name refreshable_credentials
#' @seealso [credentials] for static, environment and anonymous credentials.
#' @examples
#' # In real use this would call STS, a token endpoint or a vendor API.
#' calls <- new.env()
#' calls$n <- 0
#' get_keys <- function() {
#'   calls$n <- calls$n + 1
#'   s3_static_credentials(
#'     access_key_id = "AKIAEXAMPLE",
#'     secret_access_key = "example-secret",
#'     expires_after = Sys.time() + 3600
#'   )
#' }
#' storage <- s3_storage("my-bucket", prefix = "my-repo", region = "us-east-1",
#'                       get_credentials = get_keys)
#' calls$n # nothing has been fetched yet: credentials are requested on first use
#'
#' s3_refreshable_credentials(get_keys, scatter_initial_credentials = TRUE)
#' calls$n
#'
#' gcs_refreshable_credentials(function() {
#'   gcs_bearer_credential("ya29.example", expires_after = Sys.time() + 3600)
#' })
#'
#' \dontrun{
#' # e.g. temporary credentials from AWS STS with the paws package
#' sts <- paws::sts()
#' get_keys <- function() {
#'   r <- sts$assume_role(RoleArn = "arn:aws:iam::123456789012:role/reader",
#'                        RoleSessionName = "icechunk")$Credentials
#'   s3_static_credentials(r$AccessKeyId, r$SecretAccessKey, r$SessionToken,
#'                         expires_after = r$Expiration)
#' }
#' repo <- open_repository(s3_storage("bucket", prefix = "repo", region = "us-east-1",
#'                                    get_credentials = get_keys))
#' }
NULL

#' @rdname refreshable_credentials
#' @export
s3_refreshable_credentials <- function(get_credentials, scatter_initial_credentials = FALSE) {
  check_function(get_credentials)
  check_flag(scatter_initial_credentials)
  initial <- if (scatter_initial_credentials) s3_static_fields(get_credentials()) else NULL
  callback_credentials(s3_creds, get_credentials, "s3", initial)
}

#' @rdname refreshable_credentials
#' @export
gcs_refreshable_credentials <- function(get_credentials, scatter_initial_credentials = FALSE) {
  check_function(get_credentials)
  check_flag(scatter_initial_credentials)
  initial <- if (scatter_initial_credentials) gcs_bearer_fields(get_credentials()) else NULL
  callback_credentials(gcs_creds, get_credentials, "gcs", initial)
}

check_function <- function(f) {
  if (!is.function(f)) stop("`get_credentials` must be a function", call. = FALSE)
  invisible(f)
}

callback_credentials <- function(make, get_credentials, kind, initial) {
  reg <- .ic(ic_callback_register(callback_runner(get_credentials, kind)))
  out <- make(type = "refreshable", callback_id = reg$id, initial = initial)
  # The token keeps the registration alive while this object exists; the function itself
  # is held on the Rust side and released when nothing uses it any more.
  attr(out, "token") <- reg$token
  out
}

# The function registered with Rust. It is built here, not inside callback_credentials(), so
# that its environment holds only `get_credentials` and `kind`: capturing the registration
# token too would keep the registration alive for ever.
callback_runner <- function(get_credentials, kind) {
  force(get_credentials)
  force(kind)
  function() .ic_run_callback(get_credentials, kind)
}

# The JSON-ready list for a storage spec: drop the class and the token attribute.
credentials_spec <- function(credentials) {
  attributes(credentials) <- list(names = names(credentials))
  credentials
}

s3_static_fields <- function(x) {
  if (!inherits(x, "icechunk_s3_credentials") || !identical(x$type, "static")) {
    stop("the S3 get_credentials function must return s3_static_credentials(...)",
      call. = FALSE
    )
  }
  x$keys
}

gcs_bearer_fields <- function(x) {
  if (is.character(x) && length(x) == 1L && !is.na(x)) {
    x <- gcs_bearer_credential(x)
  }
  if (!inherits(x, "icechunk_gcs_bearer_credential")) {
    stop("GCS bearer credentials must be a token string or gcs_bearer_credential(...)",
      call. = FALSE
    )
  }
  unclass(x)
}

# Validate what get_credentials returned and encode it; signals on invalid values.
.ic_run_callback <- function(get_credentials, kind) {
  value <- get_credentials()
  fields <- if (identical(kind, "s3")) s3_static_fields(value) else gcs_bearer_fields(value)
  list(json = json(fields))
}

# Called from Rust (src/rust/src/callbacks.rs) on the R thread to run a registered function.
# Never signals: returns its value, or list(message = <text>) for an error or an interrupt.
.ic_call_callback <- function(f) {
  tryCatch(
    f(),
    error = function(e) {
      list(message = paste("R credentials callback failed:", conditionMessage(e)))
    },
    interrupt = function(e) {
      list(message = "R credentials callback was interrupted")
    }
  )
}
