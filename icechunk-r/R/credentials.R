#' Credentials for cloud storage
#'
#' These mirror the credential constructors of icechunk-python. [s3_storage()] and
#' [gcs_storage()] build credentials from their own arguments with `s3_credentials()` and
#' `gcs_credentials()`; a `get_credentials` function (see [refreshable_credentials]) returns
#' `s3_static_credentials()` or `gcs_bearer_credential()`.
#'
#' * `s3_static_credentials()`: an access key, with an optional session token and expiry.
#' * `s3_anonymous_credentials()`: unsigned requests, for public buckets.
#' * `s3_from_env_credentials()`: the usual AWS environment variables, configuration files
#'   and instance metadata.
#' * `s3_credentials()` picks one of these, or [s3_refreshable_credentials()], from its
#'   arguments like icechunk-python's `s3_credentials()`: with no arguments, credentials come
#'   from the environment; conflicting arguments are an error.
#' * `gcs_static_credentials()`: a service-account file or key, an application-credentials
#'   file, or a bearer token; give exactly one.
#' * `gcs_bearer_credential()`: a bearer token with an optional expiry, as returned by a GCS
#'   `get_credentials` function.
#' * `gcs_anonymous_credentials()`, `gcs_from_env_credentials()` and `gcs_credentials()`
#'   work like their S3 counterparts.
#'
#' Nothing is checked until the storage is used.
#'
#' @param access_key_id,secret_access_key,session_token AWS credentials.
#' @param expires_after Optional expiry (POSIXct). Mostly useful when returned from a
#'   `get_credentials` function, so that icechunk knows when to ask again.
#' @param anonymous Use unsigned requests.
#' @param from_env Read credentials from the environment.
#' @param get_credentials,scatter_initial_credentials See [refreshable_credentials].
#' @param service_account_file Path to a service-account JSON key file.
#' @param service_account_key The contents of a service-account JSON key.
#' @param application_credentials Path to an application-default credentials file.
#' @param bearer_token,bearer An OAuth2 bearer token.
#' @return A credentials object.
#' @name credentials
#' @examples
#' s3_credentials()
#' s3_credentials(anonymous = TRUE)
#' s3_static_credentials("AKIAEXAMPLE", "example-secret", expires_after = Sys.time() + 3600)
#' gcs_credentials(bearer_token = "ya29.example")
#' gcs_bearer_credential("ya29.example", expires_after = Sys.time() + 3600)
NULL

format_expiry <- function(x) {
  if (is.null(x)) {
    return(NULL)
  }
  format(as.POSIXct(x, tz = "UTC"), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")
}

s3_creds <- function(...) structure(list(...), class = "icechunk_s3_credentials")
gcs_creds <- function(...) structure(list(...), class = "icechunk_gcs_credentials")

#' @rdname credentials
#' @export
s3_static_credentials <- function(access_key_id, secret_access_key, session_token = NULL,
                                  expires_after = NULL) {
  check_string(access_key_id)
  check_string(secret_access_key)
  check_string(session_token, allow_null = TRUE)
  s3_creds(type = "static", keys = list(
    access_key_id = access_key_id,
    secret_access_key = secret_access_key,
    session_token = session_token,
    expires_after = format_expiry(expires_after)
  ))
}

#' @rdname credentials
#' @export
s3_anonymous_credentials <- function() s3_creds(type = "anonymous")

#' @rdname credentials
#' @export
s3_from_env_credentials <- function() s3_creds(type = "from_env")

#' @rdname credentials
#' @export
s3_credentials <- function(access_key_id = NULL, secret_access_key = NULL,
                           session_token = NULL, expires_after = NULL, anonymous = NULL,
                           from_env = NULL, get_credentials = NULL,
                           scatter_initial_credentials = FALSE) {
  no_keys <- is.null(access_key_id) && is.null(secret_access_key) &&
    is.null(session_token) && is.null(expires_after)
  if (!isFALSE(from_env) && no_keys && !isTRUE(anonymous) && is.null(get_credentials)) {
    return(s3_from_env_credentials())
  }
  if (isTRUE(anonymous) && no_keys && !isTRUE(from_env) && is.null(get_credentials)) {
    return(s3_anonymous_credentials())
  }
  if (!is.null(get_credentials) && no_keys && !isTRUE(from_env) && !isTRUE(anonymous)) {
    return(s3_refreshable_credentials(get_credentials, scatter_initial_credentials))
  }
  # as in Python, empty strings do not count as keys
  static <- !is.null(access_key_id) && nzchar(access_key_id) &&
    !is.null(secret_access_key) && nzchar(secret_access_key)
  if (static && !isTRUE(from_env) && !isTRUE(anonymous) && is.null(get_credentials)) {
    return(s3_static_credentials(access_key_id, secret_access_key, session_token, expires_after))
  }
  stop("conflicting arguments to s3_credentials()", call. = FALSE)
}

#' @rdname credentials
#' @export
gcs_static_credentials <- function(service_account_file = NULL, service_account_key = NULL,
                                   application_credentials = NULL, bearer_token = NULL) {
  given <- !vapply(
    list(service_account_file, service_account_key, application_credentials, bearer_token),
    is.null, logical(1)
  )
  if (sum(given) != 1L) {
    stop("give exactly one of `service_account_file`, `service_account_key`, ",
      "`application_credentials` or `bearer_token`",
      call. = FALSE
    )
  }
  if (!is.null(service_account_file)) {
    gcs_creds(
      type = "service_account_file",
      path = normalizePath(service_account_file, mustWork = FALSE)
    )
  } else if (!is.null(service_account_key)) {
    gcs_creds(type = "service_account_key", key = service_account_key)
  } else if (!is.null(application_credentials)) {
    gcs_creds(
      type = "application_credentials",
      path = normalizePath(application_credentials, mustWork = FALSE)
    )
  } else {
    gcs_creds(type = "bearer_token", token = gcs_bearer_fields(bearer_token))
  }
}

#' @rdname credentials
#' @export
gcs_bearer_credential <- function(bearer, expires_after = NULL) {
  check_string(bearer)
  structure(
    list(bearer = bearer, expires_after = format_expiry(expires_after)),
    class = "icechunk_gcs_bearer_credential"
  )
}

#' @rdname credentials
#' @export
gcs_anonymous_credentials <- function() gcs_creds(type = "anonymous")

#' @rdname credentials
#' @export
gcs_from_env_credentials <- function() gcs_creds(type = "from_env")

#' @rdname credentials
#' @export
gcs_credentials <- function(service_account_file = NULL, service_account_key = NULL,
                            application_credentials = NULL, bearer_token = NULL,
                            from_env = NULL, anonymous = NULL, get_credentials = NULL,
                            scatter_initial_credentials = FALSE) {
  if (isTRUE(anonymous)) {
    return(gcs_anonymous_credentials())
  }
  # Unlike icechunk-python, a get_credentials function is not ignored when `from_env` is
  # unset or TRUE and no static credentials are given (Python returns environment
  # credentials in that case).
  static <- !is.null(service_account_file) || !is.null(service_account_key) ||
    !is.null(application_credentials) || !is.null(bearer_token)
  if (!isFALSE(from_env) && !static && is.null(get_credentials)) {
    return(gcs_from_env_credentials())
  }
  if (static && !isTRUE(from_env)) {
    return(gcs_static_credentials(
      service_account_file, service_account_key, application_credentials, bearer_token
    ))
  }
  if (!is.null(get_credentials)) {
    return(gcs_refreshable_credentials(get_credentials, scatter_initial_credentials))
  }
  stop("conflicting arguments to gcs_credentials()", call. = FALSE)
}

#' @export
print.icechunk_s3_credentials <- function(x, ...) {
  cat("<icechunk S3 credentials: ", x$type, ">\n", sep = "")
  invisible(x)
}

#' @export
print.icechunk_gcs_credentials <- function(x, ...) {
  cat("<icechunk GCS credentials: ", x$type, ">\n", sep = "")
  invisible(x)
}

#' @export
print.icechunk_gcs_bearer_credential <- function(x, ...) {
  cat("<icechunk GCS bearer credential>\n")
  invisible(x)
}
