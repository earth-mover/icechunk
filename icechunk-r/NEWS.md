# icechunk 0.0.0.9000

* First prototype, in the Icechunk repository: local, in-memory, S3 and GCS storage;
  repositories with branches, tags and ancestry; read-only and writable sessions with
  commit; a Zarr key/value store; a pizzarr store adapter, and a read-only store adapter
  for the zarr package. Built on the Icechunk Rust crate 2.4.
* Names and arguments follow icechunk-python: `local_filesystem_storage()`,
  `in_memory_storage()`, `s3_storage()` and `gcs_storage()` with credential arguments,
  `s3_static_credentials()`, `s3_from_env_credentials()`, `s3_credentials()`,
  `gcs_static_credentials()`, `gcs_from_env_credentials()`, `gcs_credentials()`,
  `repository_config()`, `repo$create_branch(branch, snapshot_id)`,
  `repo$reset_branch(branch, snapshot_id, from_snapshot_id)`, and `session$store`.
* Credentials refreshed by an R function (`get_credentials`), called whenever icechunk
  needs new ones. The function always runs on the R thread, inside the icechunk call that
  needs the credentials.
* Errors are conditions named after icechunk-python's exception classes, with the same
  `kind` codes (`icechunk_error_kinds()`).
* Ctrl-C cancels calls that only read; calls that write finish first, and a second Ctrl-C
  (or `ICECHUNK_R_INTERRUPT_TIMEOUT`) cancels them with a warning.
