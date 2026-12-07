# Configuration

When creating and opening Icechunk repositories, there are many configuration options available to control the behavior of the repository and the storage backend. This page will guide you through the available options and how to use them.

!!! note

    Many configuration fields display as `None` in Python. This means "use the built-in default," not "no value."
    The actual defaults are applied at the Rust layer. See the API reference for each setting's default value.

## [`RepositoryConfig`](../reference/config.md#icechunk.config.RepositoryConfig)

The `RepositoryConfig` object is used to configure the repository. For convenience, this can be constructed using some sane defaults:

```python exec="on" session="config" source="material-block"
import icechunk as ic

config = ic.config.RepositoryConfig.default()
```

or it can be optionally loaded from an existing repository:

```python
config = ic.Repository.fetch_config(storage)
```

It allows you to configure the following parameters:

### [`inline_chunk_threshold_bytes`](../reference/config.md#icechunk.config.RepositoryConfig.inline_chunk_threshold_bytes)

The threshold for when to inline a chunk into a manifest instead of storing it as a separate object in the storage backend.

### [`get_partial_values_concurrency`](../reference/config.md#icechunk.config.RepositoryConfig.get_partial_values_concurrency)

The number of concurrent requests to make when getting partial values from storage.

### [`max_concurrent_requests`](../reference/config.md#icechunk.config.RepositoryConfig.max_concurrent_requests)

The maximum total number of concurrent requests this repo will allow.
See [Performance | Concurrency](performance.md#Concurrency) for details.

### [`max_concurrent_decodes`](../reference/config.md#icechunk.config.RepositoryConfig.max_concurrent_decodes)

The maximum number of metadata files (snapshots, manifests, transaction logs) this repo will decompress and parse at the same time. Defaults to the number of CPUs available to the process.

### [`compression`](../reference/config.md#icechunk.config.RepositoryConfig.compression)

Icechunk uses Zstd compression to compress its metadata files. [`CompressionConfig`](../reference/config.md#icechunk.config.CompressionConfig) allows you to configure the [compression level](../reference/config.md#icechunk.config.CompressionConfig.level) and [algorithm](../reference/config.md#icechunk.config.CompressionConfig.algorithm). Currently, the only algorithm available is [`Zstd`](https://facebook.github.io/zstd/).

```python exec="on" session="config" source="material-block"
config.compression = ic.config.CompressionConfig(
    level=3,
    algorithm=ic.config.CompressionAlgorithm.Zstd,
)
```

### [`caching`](../reference/config.md#icechunk.config.RepositoryConfig.caching)

Icechunk caches files (metadata and chunks) to speed up common operations. [`CachingConfig`](../reference/config.md#icechunk.config.CachingConfig) allows you to configure the caching behavior for the repository.

Some settings apply only to repositories of some spec versions; the others ignore them, so the same configuration works for repositories of any version.

| Setting | Spec versions | Default |
| --- | --- | --- |
| `num_snapshot_nodes` | 1, 2 | 500,000 nodes |
| `num_chunk_refs` | 1, 2 | 15,000,000 references |
| `num_transaction_changes` | 1, 2 | 0 |
| `num_bytes_chunks` | all | 0 bytes |
| `num_bytes_metadata_pages` | 3 | 512 MiB of stored (compressed) pages |
| `num_bytes_decoded_metadata_pages` | 3 | 256 MiB of decoded pages and snapshots |

```python exec="on" session="config" source="material-block"
config.caching = ic.config.CachingConfig(
    num_snapshot_nodes=100,
    num_chunk_refs=100,
    num_transaction_changes=100,
    num_bytes_attributes=10_000,
    num_bytes_chunks=1_000_000,
    num_bytes_metadata_pages=128 * 1024 * 1024,
    num_bytes_decoded_metadata_pages=64 * 1024 * 1024,
)
```

### [`storage`](../reference/config.md#icechunk.config.RepositoryConfig.storage)

This configures how Icechunk loads data from the storage backend. [`StorageSettings`](../reference/storage.md#icechunk.storage.StorageSettings) allows you to configure the storage settings.

```python exec="on" session="config" source="material-block"
config.storage = ic.storage.StorageSettings(
    concurrency=ic.storage.StorageConcurrencySettings(
        max_concurrent_requests_for_object=10,
        ideal_concurrent_request_size=1_000_000,
    ),
)
```

#### Storage classes

`storage_class`, `metadata_storage_class` and `chunks_storage_class` set the storage class that objects are written with. The value is passed to the provider unchanged, so use that provider's names; a name the provider doesn't recognize makes writes fail. The local filesystem has no storage classes and ignores these settings.

=== "S3"

    ```python
    config.storage.storage_class = "STANDARD_IA"
    ```

=== "Google Cloud Storage"

    ```python
    config.storage.storage_class = "NEARLINE"
    ```

=== "Azure Blob Storage"

    ```python
    config.storage.storage_class = "Cool"
    ```

### [`virtual_chunk_containers`](../reference/config.md#icechunk.config.RepositoryConfig.virtual_chunk_containers)

Icechunk allows repos to contain [virtual chunks](./virtual.md). To allow for referencing these virtual chunks, you must configure the `virtual_chunk_containers` parameter to specify the storage locations and configurations for any virtual chunks. Each virtual chunk container is specified by a [`VirtualChunkContainer`](../reference/virtual.md#icechunk.virtual.VirtualChunkContainer) object which contains a url prefix, and a storage configuration. When a container is added to the settings, any virtual chunks with a url that starts with the configured prefix will use the storage configuration for that matching container.

#### Example

For example, if we wanted to configure an icechunk repo to be able to contain virtual chunks from an `s3` bucket called `my-s3-bucket` in `us-east-1`, we would do the following:

```python exec="on" session="config" source="material-block"
config.set_virtual_chunk_container(
    ic.virtual.VirtualChunkContainer(
        "s3://my-s3-bucket/",
        store=ic.storage.s3_store(region="us-east-1"),
    ),
)
```

If we also wanted to configure the repo to be able to contain virtual chunks from another `s3` bucket called `my-other-s3-bucket` in `us-west-2`, we would do the following:

```python exec="on" session="config" source="material-block"
config.set_virtual_chunk_container(
  ic.virtual.VirtualChunkContainer(
      "s3://my-other-s3-bucket/",
      store=ic.storage.s3_store(region="us-west-2")
  )
)
```

This will add a second `VirtualChunkContainer` but not overwrite the first one that was added because they have different url prefixes.  Now at read time, if Icechunk encounters a virtual chunk url that starts with `s3://my-other-s3-bucket/`, it will use the storage configuration for the `my-other-s3-bucket` container.

!!! note

    While virtual chunk containers specify the storage configuration for any virtual chunks, they do not contain any authentication information. The credentials must also be specified when opening the repository using the [`authorize_virtual_chunk_access`](../reference/index.md#icechunk.Repository.open) parameter. This parameter also serves as a way for the user to authorize the access to the virtual chunk containers, containers that are not explicitly allowed with `authorize_virtual_chunk_access` won't be able to fetch their chunks. See the [Virtual Chunk Credentials](#virtual-chunk-credentials) section for more information.

### [`manifest`](../reference/config.md#icechunk.config.RepositoryConfig.manifest)

The manifest configuration for the repository. [`ManifestConfig`](../reference/config.md#icechunk.config.ManifestConfig) allows you to configure behavior for how manifests are loaded. In particular, the `preload` parameter allows you to configure the preload behavior of the manifest using a [`ManifestPreloadConfig`](../reference/config.md#icechunk.config.ManifestPreloadConfig). This allows you to control the number of references that are loaded into memory when a session is created, along with which manifests are available to be preloaded.

The `ManifestPreloadConfig` accepts the following parameters:

- `max_total_refs`: Maximum total chunk references to preload across all manifests.
- `max_arrays_to_scan`: Maximum number of arrays to scan when looking for manifests to preload (default: 50). Increase this for repositories with many nested groups where coordinate arrays may appear later in the hierarchy.
- `preload_if`: A condition that determines which manifests should be preloaded.

#### Example

For example, if we have a repo which contains data that we plan to open as an [`Xarray`](./xarray.md) dataset, we may want to configure the manifest preload to only preload manifests that contain arrays that are coordinates, in our case `time`, `latitude`, and `longitude`.

```python exec="on" session="config" source="material-block"
config.manifest = ic.config.ManifestConfig(
    preload=ic.config.ManifestPreloadConfig(
        max_total_refs=100_000_000,
        max_arrays_to_scan=1000,
        preload_if=ic.config.ManifestPreloadCondition.name_matches(".*time|.*latitude|.*longitude"),
    ),
)
```

#### [`max_concurrent_manifest_fetches_during_commit`](../reference/config.md#icechunk.config.ManifestConfig.max_concurrent_manifest_fetches_during_commit)

How many manifests are fetched and updated concurrently during a commit, amend,
flush, or `rewrite_manifests`. Each changed array's manifest update downloads,
decompresses, merges, recompresses, and uploads its manifest(s), so raising this
trades memory for lower commit latency on datasets with many arrays. Defaults to
`1` (serial).

```python exec="on" session="config" source="material-block"
config.manifest.max_concurrent_manifest_fetches_during_commit = 16
```

### Applying Configuration

Now we can now create or open an Icechunk repo using our config.

#### Creating a new repo

If no config is provided, the repo will be created with the [default configuration](../reference/config.md#icechunk.config.RepositoryConfig.default).

!!! note

    Icechunk repos cannot be created in the same location where another store already exists.

=== "Creating with S3 storage"

    ```python
    storage = ic.s3_storage(
        bucket='earthmover-sample-data',
        prefix='icechunk/oisst.2020-2024/',
        region='us-east-1',
        from_env=True,
    )

    repo = ic.Repository.create(
        storage=storage,
        config=config,
    )
    ```

=== "Creating with Google Cloud Storage"

    ```python
    storage = ic.gcs_storage(
        bucket='earthmover-sample-data',
        prefix='icechunk/oisst.2020-2024/',
        from_env=True,
    )

    repo = ic.Repository.create(
        storage=storage,
        config=config,
    )
    ```

=== "Creating with Azure Blob Storage"

    ```python
    storage = ic.azure_storage(
        container='earthmover-sample-data',
        prefix='icechunk/oisst.2020-2024/',
        from_env=True,
    )

    repo = ic.Repository.create(
        storage=storage,
        config=config,
    )
    ```

=== "Creating with local filesystem"

    ```python
    repo = ic.Repository.create(
        storage=ic.local_filesystem_storage("/path/to/my/dataset"),
        config=config
    )
    ```

#### Opening an existing repo

When opening an existing repo, the config will be loaded from the repo if it exists. If no config exists and no config was specified, the repo will be opened with the [default configuration](../reference/config.md#icechunk.config.RepositoryConfig.default).

However, if a config was specified when opening the repo AND a config was previously persisted in the repo, the two configurations will be merged. The config specified when opening the repo will take precedence over the persisted config.

=== "Opening from S3 Storage"

    ```python
    storage = ic.s3_storage(
        bucket='earthmover-sample-data',
        prefix='icechunk/oisst.2020-2024/',
        region='us-east-1',
        from_env=True,
    )

    repo = ic.Repository.open(
        storage=storage,
        config=config,
    )
    ```

=== "Opening from Google Cloud Storage"

    ```python
    storage = ic.gcs_storage(
        bucket='earthmover-sample-data',
        prefix='icechunk/oisst.2020-2024/',
        from_env=True,
    )

    repo = ic.Repository.open(
        storage=storage,
        config=config,
    )
    ```

=== "Opening from Azure Blob Storage"

    ```python
    storage = ic.azure_storage(
        container='earthmover-sample-data',
        prefix='icechunk/oisst.2020-2024/',
        from_env=True,
    )

    repo = ic.Repository.open(
        storage=storage,
        config=config,
    )
    ```

=== "Opening from local filesystem"

    ```python
    storage = ic.local_filesystem_storage("/path/to/my/dataset")
    store = ic.zarr.IcechunkStore.open(
        storage=storage,
        config=config,
    )
    ```

### Persisting Configuration

Once the repo is opened, the current config can be persisted to the repo by calling [`save_config`](../reference/index.md#icechunk.Repository.save_config).

```python
repo.save_config()
```

The next time this repo is opened, the persisted config will be loaded by default.

## Virtual Chunk Credentials

When using virtual chunk containers, the containers must be authorized by the repo user, and the credentials for the storage backend must be specified. This is done using the [`authorize_virtual_chunk_access`](../reference/index.md#icechunk.Repository.open) parameter when creating or opening the repo. Credentials are specified as a dictionary of container url prefixes mapping to explicit credential objects. For cloud backends use the credential types (e.g. `S3Credentials.FromEnv()`, `s3_anonymous_credentials()`, `GcsCredentials.Anonymous()`); for backends that need no authentication use the `icechunk.credentials.LocalFileSystemAccess` (`file://`) and `icechunk.credentials.HttpAccess` (`http(s)://`) sentinels. A helper function, [`containers_credentials`](../reference/credentials.md#icechunk.credentials.containers_credentials), is provided to make it easier to specify credentials for multiple containers.

!!! warning

    Passing `None` as a credential is deprecated and will be unsupported in a future release. For S3 it silently reads credentials from the process environment (or uses anonymous access if the container allows it), which can expose private credentials. Pass an explicit credential or no-auth sentinel instead.

!!! important "Keys must match a container's `url_prefix` exactly"

    Icechunk resolves a virtual chunk in two steps:

    - First, it picks the container whose `url_prefix` is the longest prefix of the chunk url.
    - Second, it looks up that container's `url_prefix`, as an exact string, in `authorize_virtual_chunk_access`.

    Only the first step is prefix based. Authorizing a parent path does **not** authorize containers defined below it. If the repo defines a container at `s3://mybucket/data/2020/` and you authorize `s3://mybucket/data/`, chunks in that container fail with an "unauthorized virtual chunk container" error. Keys that match no container are ignored, so the mistake only surfaces when a chunk is fetched.

    To authorize everything under a path, define the container at that path (e.g., a container at `s3://mybucket/data/`).

### Example

Expanding on the example from the [Virtual Chunk Containers](#virtual_chunk_containers) section, we can configure the repo to use the credentials for the `my-s3-bucket` and `my-other-s3-bucket` containers. The keys are the same strings as the containers' `url_prefix`, trailing slash included.

```python
credentials = ic.credentials.containers_credentials(
    {
        "s3://my-s3-bucket/": ic.credentials.s3_credentials(from_env=True),
        "s3://my-other-s3-bucket/": ic.credentials.s3_credentials(from_env=True),
    }
)

repo = ic.Repository.open(
    storage=storage,
    config=config,
    authorize_virtual_chunk_access=credentials,
)
```

## Proxy configuration

Icechunk supports routing its requests through a proxy. This is useful when your object storage service itself is behind a proxy.

!!! note

    Proxy support is currently only implemented for S3-compatible storage instances.

Icechunk automatically detects proxy settings from environment variables:

```bash
export HTTPS_PROXY=http://proxy.corp.com:8080
export HTTP_PROXY=http://proxy.corp.com:8080
```

No code changes are required. Icechunk checks proxy sources in this order:
1. `HTTPS_PROXY` / `https_proxy` - highest priority
2. `HTTP_PROXY` / `http_proxy`
3. `ALL_PROXY` / `all_proxy`

Note that you must set the environment variable at the OS level, not via the python interpreter.

## TLS trust roots

By default, Icechunk checks TLS certificates with the trust store of the operating system. Some processes cannot use that trust store, for example a sandboxed macOS process. In such a process, every HTTPS request fails with `invalid peer certificate`.

Set `ICECHUNK_TLS_CA_FILE` to the path of a PEM file of CA certificates. Icechunk then trusts only the certificates in that file, for all storage types and virtual chunk containers. You can set the variable from Python, before you create the storage:

```python
import os

import certifi

os.environ["ICECHUNK_TLS_CA_FILE"] = certifi.where()
```

When the variable is not set or is empty, Icechunk uses the operating system trust store. If Icechunk cannot read the file, or the file contains no valid certificate, storage creation or the first request fails with an error that mentions the variable. Icechunk reads the variable each time it creates a storage. A storage created earlier keeps its trust roots.
