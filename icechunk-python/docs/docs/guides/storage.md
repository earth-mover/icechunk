# Storage

Icechunk can be configured to work with both object storage and filesystem backends. The storage configuration defines the location of an Icechunk store, along with any options or information needed to access data from a given storage type.

### S3 Storage

When using Icechunk with s3 compatible storage systems, credentials must be provided to allow access to the data on the given endpoint. Icechunk allows for creating the storage config for s3 in three ways:

=== "From environment"

    With this option, the credentials for connecting to S3 are detected automatically from your environment.
    This is usually the best choice if you are connecting from within an AWS environment (e.g. from EC2). [See the API](../reference/storage.md#icechunk.storage.s3_storage)

    ```python
    icechunk.s3_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        from_env=True
    )
    ```

=== "Provide credentials"

    With this option, you provide your credentials and other details explicitly. [See the API](../reference/storage.md#icechunk.storage.s3_storage)

    ```python
    icechunk.s3_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        region='us-east-1',
        access_key_id='my-access-key',
        secret_access_key='my-secret-key',
        # session token is optional
        session_token='my-token',
        endpoint_url=None,  # if using a custom endpoint
        allow_http=False,  # allow http connections (default is False)
    )
    ```

=== "Anonymous"

    With this option, you connect to S3 anonymously (without credentials).
    This is suitable for public data. [See the API](../reference/storage.md#icechunk.storage.s3_storage)

    ```python
    icechunk.s3_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        region='us-east-1,
        anonymous=True,
    )
    ```

=== "Refreshable Credentials"

    With this option, you provide a callback function that will be called to obtain S3 credentials when needed. This is useful for workloads that depend on retrieving short-lived credentials from AWS or similar authority, allowing for credentials to be refreshed as needed without interrupting any workflows. [See the API](../reference/storage.md#icechunk.storage.s3_storage)

    ```python
    def get_credentials() -> S3StaticCredentials:
        # In practice, you would use a function that actually fetches the credentials and returns them
        # along with an optional expiration time which will trigger this callback to run again
        return icechunk.S3StaticCredentials(
            access_key_id="xyz",
            secret_access_key="abc",å
            expires_after=datetime.now(UTC) + timedelta(days=1)
        )

    icechunk.s3_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        region='us-east-1',
        get_credentials=get_credentials,
    )
    ```

#### Tigris

[Tigris](https://www.tigrisdata.com/) is available as a storage backend for Icechunk. Icechunk provides a helper function specifically for [creating Tigris storage configurations](../reference/storage.md#icechunk.storage.tigris_storage).

```python
icechunk.tigris_storage(
    bucket="icechunk-test",
    prefix="quickstart-demo-1",
    access_key_id='my-access-key',
    secret_access_key='my-secret-key',
)
```

Even is Tigris is API-compatible with S3, this function is needed because Tigris implements a different form of consistency. If instead you use `s3_storage` with the Tigris endpoint, Icechunk won't be able to achieve all its consistency guarantees.

#### Cloudflare R2

Icechunk can use Cloudflare R2's S3-compatible API. You will need to:

1. provide either the account ID or set the [endpoint URL](https://developers.cloudflare.com/r2/api/s3/api/) specific to your bucket: `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`;
2. [create an API token](https://developers.cloudflare.com/r2/api/s3/tokens/) to generate a secret access key and access key ID; and

```python
icechunk.r2_storage(
    bucket="bucket-name",
    prefix="icechunk-test/quickstart-demo-1",
    access_key_id='my-access-key',
    secret_access_key='my-secret-key',
    account_id='my-account-id',
)
```

For buckets with public access,

```python
icechunk.r2_storage(
    prefix="icechunk-test/quickstart-demo-1",
    endpoint_url="https://public-url,
)
```

#### Hugging Face

Icechunk can use [Hugging Face Storage Buckets](https://huggingface.co/docs/hub/storage-buckets) through their [S3-compatible gateway](https://huggingface.co/docs/hub/storage-buckets-s3). You will need to:

1. [create a bucket](https://huggingface.co/docs/hub/storage-buckets#creating-a-bucket) under your username or one of your organizations; and
2. [generate S3 credentials](https://huggingface.co/docs/hub/storage-buckets-s3#generating-s3-credentials) from a Hugging Face access token. The access key ID starts with `HFAK`. An access token alone is not an S3 credential.

Icechunk provides a helper function for [creating Hugging Face storage configurations](../reference/storage.md#icechunk.storage.hf_storage).

```python
icechunk.hf_storage(
    bucket="my-bucket",
    prefix="quickstart-demo-1",
    namespace="my-username",
    access_key_id="HFAK...",
    secret_access_key="my-secret-key",
)
```

`namespace` is the owner of the bucket: your username or an organization name. The gateway scopes every request to the namespace in the endpoint path. `hf_storage` therefore builds the endpoint as `https://s3.hf.co/<namespace>`. It sends the bare bucket name. It sets the region to `us-east-1`. It forces path-style URLs. The gateway requires that region and that URL style.

The Hugging Face gateway discards user metadata which imposes some limitations on Icechunk: A conditional write whose response is lost in transit can report a conflict that never happened. Retry the commit if that happens.

#### Minio

[Minio](https://min.io/) is available as a storage backend for Icechunk. Functionally this storage backend is the same as S3 storage, but with a different endpoint.

For example, if we have a Minio server running at `http://localhost:4200` with access key `minio` and
secret key `test123` we can create a storage configuration as follows:

```python
icechunk.s3_storage(
    bucket="icechunk-test",
    prefix="quickstart-demo-1",
    region='us-east-1',
    access_key_id='minio',
    secret_access_key='test123',
    endpoint_url='http://localhost:4200',
    allow_http=True,
    force_path_style=True,
```

A few things to note:

1. The `endpoint_url` parameter is set to the URL of the Minio server.
2. If the Minio server is running over HTTP and not HTTPS, the `allow_http` parameter must be set to `True`.
3. Even though this is running on a local server, the `region` parameter must still be set to a valid region. [By default use `us-east-1`](https://github.com/minio/minio/discussions/15063).

#### Object stores lacking conditional writes

Some object stores don't have support for conditional writes, so they don't work with Icechunk out of the box. This is changing rapidly since AWS added support for these operations, and most major object store have had support for a long time.

If you are trying to use one of these object stores, like [JASMIN](https://help.jasmin.ac.uk/docs/short-term-project-storage/using-the-jasmin-object-store/) for example, you'll need to accept some trade-offs.
Icechunk can work on them, but you'll lose the consistency guarantee in the presence of multiple concurrent committers. If two sessions commit at the same time, one of them could get lost. If you decide
to accept this risk, you can configure Icechunk like so:

```python
storage = icechunk.s3_storage(...)
storage_config = icechunk.StorageSettings(
    unsafe_use_conditional_update=False,
    unsafe_use_conditional_create=False,
)
config = icechunk.RepositoryConfig(
    storage = storage_config
)
repo = icechunk.Repository.create(
    storage=storage,
    config= config
)
```

### Google Cloud Storage

Icechunk can be used with [Google Cloud Storage](https://cloud.google.com/storage?hl=en).

=== "From environment"

    With this option, the credentials for connecting to GCS are detected automatically from your environment.  [See the API](../reference/storage.md#icechunk.storage.gcs_storage)

    ```python
    icechunk.gcs_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        from_env=True
    )
    ```

=== "Service Account File"

    With this option, you provide the path to a [service account file](https://cloud.google.com/iam/docs/service-account-creds#key-types). [See the API](../reference/storage.md#icechunk.storage.gcs_storage)

    ```python
    icechunk.gcs_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        service_account_file="/path/to/service-account.json"
    )
    ```

=== "Service Account Key"

    With this option, you provide the service account key as a string. [See the API](../reference/storage.md#icechunk.storage.gcs_storage)

    ```python
    icechunk.gcs_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        service_account_key={
            "type": "service_account",
            "project_id": "my-project",
            "private_key_id": "my-private-key-id",
            "private_key": "-----BEGIN PRIVATE KEY-----\nmy-private-key\n-----END PRIVATE KEY-----\n",
            "client_email": "
            },
    )
    ```

=== "Application Default Credentials"

    With this option, you use the [application default credentials (ADC)](https://cloud.google.com/docs/authentication/provide-credentials-adc) to authentication with GCS. Provide the path to the credentials. [See the API](../reference/storage.md#icechunk.storage.gcs_storage)

    ```python
    icechunk.gcs_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        application_credentials="/path/to/application-credentials.json"
    )
    ```

=== "Bearer Token"

    With this option, you provide a bearer token to use for the object store. This is useful for short lived workflows where expiration is not relevant or when the bearer token will not expire [See the API](../reference/storage.md#icechunk.storage.gcs_storage)

    ```python
    icechunk.gcs_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        bearer_token="my-bearer-token"
    )
    ```

=== "Refreshable Credentials"

    With this option, you provide a callback function that will be called to obtain GCS credentials when needed. This is useful for workloads that depend on retrieving short-lived credentials from GCS or similar authority, allowing for credentials to be refreshed as needed without interrupting any workflows. This works at a lower level than the other methods, and accepts a bearer token and expiration time. These are the same credentials that are created for you when specifying the service account file, key, or ADC. [See the API](../reference/storage.md#icechunk.storage.gcs_storage)

    ```python
    def get_credentials() -> GcsBearerCredential:
        # In practice, you would use a function that actually fetches the credentials and returns them
        # along with an optional expiration time which will trigger this callback to run again
        return icechunk.GcsBearerCredential(bearer="my-bearer-token", expires_after=datetime.now(UTC) + timedelta(days=1))

    icechunk.gcs_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        get_credentials=get_credentials,
    )
    ```

#### Limitations

- The consistency guarantees for GCS function differently than S3. Specifically, GCS uses the [generation](https://cloud.google.com/storage/docs/request-preconditions#compose-preconditions) instead of etag for `if-match` `put` requests. Icechunk has not wired this through yet and thus [configuration updating](https://github.com/earth-mover/icechunk/issues/533) is potentially unsafe. This is not a problem for most use cases that are not frequently updating the configuration.
- GCS does not yet support [`bearer` tokens and auth refreshing](https://github.com/earth-mover/icechunk/issues/637). This means currently auth is limited to service account files.

### Azure Blob Storage

Icechunk can be used with [Azure Blob Storage](https://azure.microsoft.com/en-us/services/storage/blobs/).

=== "From environment"

    With this option, the credentials for connecting to Azure Blob Storage are detected automatically from your environment. [See the API](../reference/storage.md#icechunk.storage.azure_storage)

    ```python
    icechunk.azure_storage(
        account="my-account-name",
        container="icechunk-test",
        prefix="quickstart-demo-1",
        from_env=True
    )
    ```

=== "Provide credentials"

    With this option, you provide your credentials and other details explicitly. [See the API](../reference/storage.md#icechunk.storage.azure_storage)

    ```python
    icechunk.azure_storage(
        account_name='my-account-name',
        container="icechunk-test",
        prefix="quickstart-demo-1",
        account_key='my-account-key',
        access_token=None,  # optional
        sas_token=None,  # optional
        bearer_token=None,  # optional
    )
    ```

### Filesystem Storage

Icechunk can also store a repository in a filesystem, given the path to the location of the store. There are two filesystem backends:

| | [`local_filesystem_storage`](../reference/storage.md#icechunk.storage.local_filesystem_storage) | [`filesystem_storage`](../reference/storage.md#icechunk.storage.filesystem_storage) (experimental) |
|---|---|---|
| Platforms | all | Unix |
| Icechunk 1 and 2 repositories | read and write; concurrent commits can be lost (warning) | refused, with an error that names the upgrade |
| Icechunk 3 repositories | concurrent commits safe on a local disk; no `fsync` | concurrent commits safe on filesystems that meet [the requirements](#requirements-and-limits-of-filesystem_storage); crash consistent with `fsync` |
| Use for | one machine, Windows, upgrading old repos | shared and network filesystems, such as NFS, and HPC |

=== "Local filesystem"

    ```python
    icechunk.local_filesystem_storage("/path/to/my/dataset")
    ```

=== "Filesystem (safe for concurrent writers)"

    ```python
    icechunk.filesystem_storage("/path/to/my/dataset")
    ```

!!! warning "Experimental"

    `filesystem_storage` is experimental. Feedback on how it behaves on different filesystems is welcome on the [issue tracker](https://github.com/earth-mover/icechunk/issues). To test it on your filesystem and send us the results, see the [testing guide](https://github.com/earth-mover/icechunk/blob/main/icechunk-fs-stress/TESTING.md).

#### Limitations of `local_filesystem_storage`

!!! warning
    In Icechunk 1 and 2 repositories, `local_filesystem_storage` is not safe in the presence of concurrent commits. If two sessions are trying to commit at the same time, both operations may return successfully but one of the commits can be lost. Icechunk warns when it opens or creates such a repository. [Upgrade it to Icechunk 3](#icechunk-1-and-2-repositories) if there is the possibility of concurrent commits.

#### Requirements and limits of `filesystem_storage`

- **Filesystem.** The filesystem must provide:
    - hard links, with `link` failing with `EEXIST` when the target exists; on network filesystems, the server must decide it;
    - atomic rename over an existing file;
    - with `fsync` on, directory listings that report the same inode number for a file as `stat` does: Icechunk compares them whenever it confirms a version, in writers and readers.

    For crash durability, a directory `fsync` must make the directory's entries durable, or fail. Where it silently does nothing, commits and other changes stay safe between concurrent writers, and the table below says whether they survive a crash. Where it fails, writers stop with [an error](#errors-of-filesystem_storage-repositories). On NFS, exports must be `sync` (the default). Icechunk doesn't check any of this up front.
- **Unix only.** `filesystem_storage` is available on Unix platforms only; elsewhere it raises an error when constructed.
- **Icechunk 3 only.** It can't create or open Icechunk 1 and 2 repositories. See [Icechunk 1 and 2 repositories](#icechunk-1-and-2-repositories).
- **Readers** see every commit and other change acknowledged before their read began, from any machine. Exceptions on NFS are in the table below.
- **Permissions.** Writers, garbage collection and expiration need write permission on the whole repository. With `fsync` on, readers create and remove small `.tmp.settle.*` files in the directories under `catalog/roots/`. A reader without write permission there still reads, with the weaker guarantee for NFS in the table below.
- **Groups.** Files and directories are created with the process's umask and group. For a repository a group shares, use a setgid directory (`chmod g+s`) and a umask such as `002`.
- **Clocks.** Commits and garbage collection compare the local clock with the filesystem's: they create a small file in `catalog/` and read its modification time. They refuse to run when the two differ by more than 10 minutes.
- **Temporary files.** Files named `.tmp.settle.*`, `.tmp.time.*` or `*.staging.*` are temporary: listings skip them, and garbage collection deletes those that killed processes left behind once they are older than its cutoff and at least a day old.
- **Creation.** Create each repository from one process. A creation that stopped half way is resumed by the next create.
- **Conditional writes.** Repositories whose config disables `unsafe_use_conditional_create` or `unsafe_use_conditional_update` log a warning; the setting is ignored.
- **Paths.** Pickled storage carries the absolute root path. With Dask or distributed, every worker must see the filesystem at the same path.

`filesystem_storage` takes one optional setting, `fsync` (default `True`): every write returns only once it is on disk, a commit or other change is reported only once it survives an OS crash or power loss, and readers see only commits and other changes that survive one. Turning it off makes writes faster, but after an OS crash or power loss, recent commits and other changes can be lost, and the repository can point to files that were never written to disk. A crash of the process alone loses nothing.

```python
icechunk.filesystem_storage("/path/to/my/dataset", fsync=False)
```

Limits per filesystem. "No crash durability" means that after an OS or server crash or power loss, recent commits and other changes can be lost.

| Filesystem | Limits |
|---|---|
| NFS | Concurrent writers tested on NFSv3, 4.0, 4.1 and 4.2. Server crashes tested with Linux servers exporting ext4 (NFSv3, 4.2) and xfs (NFSv4.2); servers exporting zfs aren't tested. Readers without write permission in `catalog/roots/`: a server crash within milliseconds of a commit can show them a version that the crash then removes. `soft` mounts turn outages into "outcome unknown" errors. With coarse timestamps (NFSv3, older server kernels), a version created in the same clock tick as a reader's lookup can stay hidden from that reader until the directory changes again. On NFSv4, when processes are killed in the middle of filesystem operations, operations can stall for about one lease period (90 s by default); this slows Icechunk down but doesn't affect correctness. Turning off delegations on the server (Linux: `sysctl fs.leases-enable=0`) avoided these stalls in our tests. |
| NFS server exporting btrfs (knfsd) | No crash durability. |
| Lustre | Tested on 2.17 with concurrent writers and with a power loss of the metadata server: a version Icechunk has confirmed survives it. 2.15 is also supported. Every directory of the repository must be on one MDT: before creating the repository, run `lfs setdirstripe -D -c 1 -i <n> <dir>` on the directory that will hold it. Afterwards, check with `lfs getdirstripe -D <dir>`, and with `lfs getdirstripe` on the deepest catalog directory, `catalog/roots/<xx>/<yy>`. Clients stamp modification times, so clocks must be synchronized for garbage collection. |
| CephFS | Tested with concurrent writers on several clients, with the kernel and the FUSE client. Clients stamp modification times, so clocks must be synchronized for garbage collection. |
| BeeGFS | Tested with concurrent writers on several clients. No crash durability. |
| ZFS with `sync=disabled` | No crash durability. |
| FUSE filesystems without `fsyncdir` | No crash durability. |
| No hard links: gcsfuse, s3fs, mountpoint-s3 | Not usable: plain object writes work, but create-only writes fail, so creating a repository, commits and other changes fail. |
| GPFS | Tested with concurrent writers on several clients. Crash durability isn't tested. |
| WEKA, Quobyte, NFS appliances | Not tested yet. To test yours, see the [testing guide](https://github.com/earth-mover/icechunk/blob/main/icechunk-fs-stress/TESTING.md). |

#### Errors of `filesystem_storage` repositories

Besides the [errors of every Icechunk 3 repository](error-handling.md#icechunk-3-changes-and-creation), such as "outcome unknown", a `filesystem_storage` repository can raise these. Each carries the `kind` shown.

| Error | `kind` | Meaning and what to do |
|---|---|---|
| `StorageError`: "this filesystem doesn't support directory fsync, so commits can't be made durable on it" | `directory-fsync-unsupported` | The filesystem refuses directory `fsync`. Writers fail; readers fall back to the repository's `recent` file, which can lag behind. Use another filesystem, or `fsync=False` if losing recent commits after a crash is acceptable. |
| `FormatError`: "version N isn't built on version N-1 (or `catalog/created`): the history forks there. Repair: remove the stray root at `catalog/roots/…` and any roots above it by hand, then delete the repository's `recent` file, which Icechunk writes again. Create from one process" | `catalog-corrupted` | Two processes created the repository at once, and a server crash followed. Remove the root file the message names and every root file with a higher number, then delete `recent`: it may name a removed version. Create repositories from one process. Readers keep reading the versions below it, with a warning. |

#### Icechunk 1 and 2 repositories

`filesystem_storage` holds Icechunk 3 repositories only. To use it with an Icechunk 1 or 2 repository on a filesystem:

1. Open the repository with `local_filesystem_storage`. It warns that concurrent commits can be lost.
2. Stop every other writer, and upgrade the repository with `no_other_writers=True`, as described in [Migrate to 3.0](../reference/migration-3.md).
3. Use the repository with either backend.

### HTTP Storage

Icechunk can read repositories served over HTTP or HTTPS. This is useful for accessing publicly available datasets or repositories hosted on static file servers. [See the API](../reference/storage.md#icechunk.storage.http_storage)

```python
icechunk.http_storage("https://example.com/path/to/repo")
```

You can also pass optional configuration options to customize the HTTP client behavior:

```python
icechunk.http_storage(
    "https://example.com/path/to/repo",
    opts={
        "timeout": "30s",
        "connect_timeout": "5s",
    }
)
```

See the [object_store ClientConfigKey documentation](https://docs.rs/object_store/latest/object_store/client/enum.ClientConfigKey.html#variants) for a list of possible configuration keys (use snake_case format).

#### Limitations

!!! warning
    HTTP Storage is read-only. You cannot create new repositories or commit changes to repositories accessed via HTTP storage. Use this backend only for reading existing data.

- HTTP storage does not support write operations. Attempting to commit changes to a repository opened with HTTP storage will fail.
- The HTTP server must serve the repository files as static content at the expected paths.
- For an Icechunk 3 repository, a server or CDN can cache the objects under `catalog/roots/` indefinitely. Give `recent` a short cache lifetime and don't cache "not found" answers, or readers see new commits late.

### Redirect Storage

Icechunk supports a redirect storage backend that resolves the actual storage location at runtime by following HTTP redirects. Rather than pointing directly at a bucket or path, you provide an HTTP URL that returns a redirect (3xx response with a `Location` header) to a supported storage scheme (`s3://`, `gs://`, `r2://`, `tigris://`, `http+icechunk://`, etc.). [See the API](../reference/storage.md#icechunk.storage.redirect_storage)

```python
icechunk.redirect_storage("https://example.com/my-repo-location")
```

When the repository is first accessed, Icechunk will follow redirects from the given URL until it reaches a recognized storage scheme, and then use that as the underlying backend. The resolved backend is cached for the lifetime of the storage instance.

This is useful when a service controls which bucket or path a repository lives in. For example, a catalog or registry can serve a redirect so that clients don't need to know the final storage location ahead of time — they only need the stable redirect URL. If the data moves to a different bucket or provider, the redirect can be updated without changing any client code.

#### Example redirect server

The server side of redirect storage is straightforward, any HTTP server that returns a 3xx redirect with a `Location` header will work. Here is a minimal example using Python's built-in `http.server`:

```python
from http.server import BaseHTTPRequestHandler, HTTPServer

REPOS = {
    "/my-repo": "s3://my-bucket/icechunk/my-repo?region=us-east-1",
    "/public-era5": "gs://era5-zarr/icechunk/era5",
}


class RedirectHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        location = REPOS.get(self.path)
        if location is None:
            self.send_response(404)
            self.end_headers()
            return

        self.send_response(302)
        self.send_header("Location", location)
        self.end_headers()


HTTPServer(("127.0.0.1", 8989), RedirectHandler).serve_forever()
```

With this server running, you can open a repository through it:

```python
storage = icechunk.redirect_storage("http://127.0.0.1:8989/my-repo")
repo = icechunk.Repository.open(storage=storage)
```

#### Limitations

- Redirect Storage only ever resolves to a read-only backend.
- The resolved storage will use anonymous credentials, so the target data must be publicly accessible.
- The URL you provide must return an HTTP redirect. If the server returns a non-redirect response, opening the repository will fail.
- The redirect target must use one of the supported schemes: `s3://`, `gs://`, `gcs://`, `r2://`, `tigris://`, `http+icechunk://`, `http+ic://`, `https+icechunk://`, or `https+ic://`.
- A maximum of 10 redirects will be followed before failing.

### In Memory Storage

While it should never be used for production data, Icechunk can also be used with an in-memory storage backend. This is useful for testing and development purposes. This is volatile and when the Python process ends, all data is lost.

```python
icechunk.in_memory_storage()
```

### Requester-pays buckets

!!! warning "You pay to use a requester-pays bucket"
    These options make you pay for every request and all the data you download from the bucket.

To open a repository in a requester-pays bucket, agree to pay:

=== "S3"

    ```python
    icechunk.s3_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        from_env=True,
        requester_pays=True,
    )
    ```

=== "Google Cloud Storage"

    Name the Google Cloud project that pays. Google bills it even if the bucket isn't requester pays, so only set it for buckets that need it.

    ```python
    icechunk.gcs_storage(
        bucket="icechunk-test",
        prefix="quickstart-demo-1",
        from_env=True,
        billing_project="my-project",
    )
    ```

To read virtual chunks from a requester-pays bucket, see [Virtual Datasets](virtual.md).

### Permissions for read-only access

The permissions needed to read a repository depend on its [spec version](../reference/migration-2.md):

| Spec version | S3 | Google Cloud Storage |
|---|---|---|
| 2 | `s3:GetObject` | `storage.objects.get` |
| 1 | `s3:GetObject` and `s3:ListBucket` | `storage.objects.get` and `storage.objects.list` |

### Custom request headers

You can attach arbitrary HTTP headers to the object-store requests Icechunk makes.
A common use is forcing an ACL on every write:

```python
storage = icechunk.s3_storage(
    bucket="b",
    prefix="p",
    region="us-east-1",
    write_headers={"x-amz-acl": "bucket-owner-full-control"},
)
```

Three keyword arguments are available on `s3_storage`, `s3_object_store_storage`,
`tigris_storage`, `r2_storage`, and `gcs_storage`:

- `read_headers` — sent on read requests (GET/HEAD/list).
- `write_headers` — sent on write requests (PUT/POST/DELETE/copy).
- `headers` — sent on both; merged with the role-specific maps, which take
  precedence per role on a name conflict:
  `effective_read = {**headers, **read_headers}`,
  `effective_write = {**headers, **write_headers}`.

The `User-Agent` header is managed by Icechunk: it names the array and chunk
each request is for, plus optional labels set when opening the repository. See
[User-Agent header: attributing requests in object store access logs][attribution].

[attribution]: observability.md#attributing-requests-in-bucket-logs

### Empty prefix and legacy repositories

Creating a repository at an empty `prefix` (`None` or `""`) — i.e. at the bucket root — is not supported on object stores since Icechunk v2.1.0 and raises an error; use a non-empty `prefix`. In-memory and local-filesystem storage are unaffected.

Existing empty-prefix repositories can still be **opened and updated**: Icechunk detects their on-disk layout automatically, so no action is needed to keep using them.

When opening, the `legacy_rooted_keys` parameter overrides that detection:

- `None` (default) — auto-detect the layout by probing storage. Use this unless you have a specific reason not to.
- `True` — force the legacy leading-slash layout, skipping the probe (for example, for a write-only worker that cannot probe storage). Only valid with an empty prefix.
- `False` — force the standard layout, skipping the probe. Users shouldn't need to pass this value.
