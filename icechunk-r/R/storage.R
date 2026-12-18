#' Storage backends
#'
#' A storage object says where the bytes of an Icechunk repository live. Pass it to
#' [open_repository()], [create_repository()] or [open_or_create_repository()]. The
#' constructors and their arguments mirror icechunk-python's.
#'
#' * `local_filesystem_storage()` keeps the repository in a directory on the local file
#'   system.
#' * `in_memory_storage()` keeps it in memory. It lives until the storage object and every
#'   repository, session and store opened on it are gone, or R exits. Useful for tests.
#' * `s3_storage()` uses Amazon S3 or an S3-compatible service (MinIO, RustFS, Ceph, ...).
#' * `gcs_storage()` uses Google Cloud Storage.
#'
#' Credentials come from the arguments, as in [s3_credentials()] and [gcs_credentials()]:
#' with none, from the provider's usual environment variables and configuration files;
#' `anonymous = TRUE` for public data; explicit keys or tokens; or `get_credentials`, an R
#' function that supplies short-lived credentials whenever icechunk needs new ones (see
#' [refreshable_credentials]).
#'
#' @param path Directory holding the repository. It is created if needed.
#' @param bucket Bucket name.
#' @param prefix Key prefix of the repository inside the bucket, or `NULL` for the
#'   bucket root.
#' @param region AWS region, or `NULL` to use the environment.
#' @param endpoint_url Endpoint of an S3-compatible service, or `NULL` for AWS.
#' @param allow_http Allow plain HTTP endpoints.
#' @param access_key_id,secret_access_key,session_token,expires_after Static AWS
#'   credentials, see [s3_static_credentials()].
#' @param service_account_file,service_account_key,application_credentials,bearer_token
#'   Static GCS credentials, see [gcs_static_credentials()].
#' @param anonymous Do not sign requests (public buckets).
#' @param from_env Read credentials from the environment (the default when no other
#'   credentials are given).
#' @param get_credentials,scatter_initial_credentials Credentials refreshed by an R
#'   function, see [refreshable_credentials].
#' @param force_path_style Use path-style addressing (needed by most S3-compatible
#'   services).
#' @param requester_pays Send the requester-pays header.
#' @param config For GCS, a named list of extra `object_store` Google config options.
#' @return An [IcechunkStorage] object.
#' @name storage
#' @examples
#' in_memory_storage()
#' local_filesystem_storage(tempfile("repo"))
#' s3_storage("my-bucket", prefix = "my-repo", region = "us-east-1", anonymous = TRUE)
NULL

#' @rdname storage
#' @export
local_filesystem_storage <- function(path) {
  check_string(path)
  path <- normalizePath(path.expand(path), mustWork = FALSE)
  IcechunkStorage$new(list(type = "local_filesystem", path = path))
}

#' @rdname storage
#' @export
in_memory_storage <- function() {
  IcechunkStorage$new(list(type = "in_memory"))
}

#' @rdname storage
#' @export
s3_storage <- function(bucket, prefix = NULL, region = NULL, endpoint_url = NULL,
                       allow_http = FALSE, access_key_id = NULL, secret_access_key = NULL,
                       session_token = NULL, expires_after = NULL, anonymous = NULL,
                       from_env = NULL, get_credentials = NULL,
                       scatter_initial_credentials = FALSE, force_path_style = FALSE,
                       requester_pays = FALSE) {
  check_string(bucket)
  check_string(prefix, allow_null = TRUE)
  check_string(region, allow_null = TRUE)
  check_string(endpoint_url, allow_null = TRUE)
  check_flag(allow_http)
  check_flag(force_path_style)
  check_flag(requester_pays)
  credentials <- s3_credentials(
    access_key_id = access_key_id, secret_access_key = secret_access_key,
    session_token = session_token, expires_after = expires_after, anonymous = anonymous,
    from_env = from_env, get_credentials = get_credentials,
    scatter_initial_credentials = scatter_initial_credentials
  )
  IcechunkStorage$new(list(
    type = "s3",
    bucket = bucket,
    prefix = prefix,
    region = region,
    endpoint_url = endpoint_url,
    allow_http = allow_http,
    anonymous = isTRUE(anonymous),
    force_path_style = force_path_style,
    requester_pays = requester_pays,
    credentials = credentials_spec(credentials)
  ))
}

#' @rdname storage
#' @export
gcs_storage <- function(bucket, prefix = NULL, service_account_file = NULL,
                        service_account_key = NULL, application_credentials = NULL,
                        bearer_token = NULL, anonymous = NULL, from_env = NULL,
                        config = NULL, get_credentials = NULL,
                        scatter_initial_credentials = FALSE) {
  check_string(bucket)
  check_string(prefix, allow_null = TRUE)
  credentials <- gcs_credentials(
    service_account_file = service_account_file, service_account_key = service_account_key,
    application_credentials = application_credentials, bearer_token = bearer_token,
    from_env = from_env, anonymous = anonymous, get_credentials = get_credentials,
    scatter_initial_credentials = scatter_initial_credentials
  )
  if (!is.null(config)) {
    if (!is.list(config) || is.null(names(config)) || any(names(config) == "")) {
      stop("`config` must be a named list", call. = FALSE)
    }
    config <- lapply(config, as.character)
  }
  IcechunkStorage$new(list(
    type = "gcs",
    bucket = bucket,
    prefix = prefix,
    credentials = credentials_spec(credentials),
    config = config
  ))
}

#' IcechunkStorage
#'
#' Where an Icechunk repository's bytes live. Create one with
#' [local_filesystem_storage()], [in_memory_storage()], [s3_storage()] or [gcs_storage()].
#'
#' @field kind The storage type: `"local_filesystem"`, `"in_memory"`, `"s3"` or `"gcs"`.
#' @seealso [storage] for the constructors, [repository] to open a repository on it.
#' @export
#' @examples
#' st <- in_memory_storage()
#' st$kind
#' st$is_open()
#' repo <- create_repository(st)
#' # the repository keeps working after its storage object is closed
#' st$close()
#' repo$list_branches()
IcechunkStorage <- R6::R6Class("IcechunkStorage",
  cloneable = FALSE,
  public = list(
    kind = NULL,

    #' @description Use the constructor functions instead.
    #' @param spec Storage specification (a list serialised to JSON).
    initialize = function(spec) {
      self$kind <- spec$type
      private$ptr <- .ic(ic_storage_new(json(spec)))
    },

    #' @description Release the storage. Repositories opened from it keep working.
    close = function() {
      .ic(ic_storage_close(private$ptr))
      invisible(self)
    },

    #' @description Is the storage still open?
    is_open = function() ic_storage_is_open(private$ptr),

    #' @description Print a summary.
    #' @param ... Ignored.
    print = function(...) {
      if (self$is_open()) {
        cat("<IcechunkStorage> ", .ic(ic_storage_describe(private$ptr)), "\n", sep = "")
      } else {
        cat("<IcechunkStorage> (closed)\n")
      }
      invisible(self)
    },

    #' @description Internal: the external pointer.
    pointer = function() private$ptr
  ),
  private = list(
    ptr = NULL
  )
)
