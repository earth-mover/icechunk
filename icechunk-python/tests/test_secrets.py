"""Secrets must not appear in reprs or in error messages."""

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

import icechunk
from icechunk import ObjectStoreConfig, RepositoryConfig, VirtualChunkContainer

SECRET = "hunter2-secret"


def expiring_s3_credentials() -> icechunk.S3StaticCredentials:
    return icechunk.S3StaticCredentials(
        "access-key", SECRET, SECRET, datetime(2100, 1, 1, tzinfo=UTC)
    )


def expiring_gcs_credentials() -> icechunk.GcsBearerCredential:
    return icechunk.GcsBearerCredential(
        SECRET, expires_after=datetime(2100, 1, 1, tzinfo=UTC)
    )


STORES: dict[
    str, ObjectStoreConfig.Http | ObjectStoreConfig.Gcs | ObjectStoreConfig.Azure
] = {
    "http-options": ObjectStoreConfig.Http({"proxy_url": SECRET}, None),
    "http-headers": ObjectStoreConfig.Http(None, {"authorization": SECRET}),
    "gcs-options": ObjectStoreConfig.Gcs({"google_service_account_key": SECRET}),
    "azure-options": ObjectStoreConfig.Azure({"azure_storage_account_key": SECRET}),
}

OPTION_NAMES = {
    "http-options": "proxy_url",
    "http-headers": "authorization",
    "gcs-options": "google_service_account_key",
    "azure-options": "azure_storage_account_key",
}

S3_CONTAINER = ("s3://bucket/", icechunk.s3_store(region="us-east-1"))
GCS_CONTAINER = ("gs://bucket/", ObjectStoreConfig.Gcs({}))

# Credentials, and a container of another type
MISMATCHED_CREDENTIALS: dict[str, tuple[Any, tuple[str, Any]]] = {
    "s3-static": (
        icechunk.s3_credentials(
            access_key_id="access-key", secret_access_key=SECRET, session_token=SECRET
        ),
        GCS_CONTAINER,
    ),
    "s3-requester-pays": (
        icechunk.s3_credentials(
            access_key_id="access-key", secret_access_key=SECRET, requester_pays=True
        ),
        GCS_CONTAINER,
    ),
    "s3-refreshable": (
        icechunk.s3_credentials(
            get_credentials=expiring_s3_credentials, scatter_initial_credentials=True
        ),
        GCS_CONTAINER,
    ),
    "gcs-key": (icechunk.gcs_credentials(service_account_key=SECRET), S3_CONTAINER),
    "gcs-bearer": (icechunk.gcs_credentials(bearer_token=SECRET), S3_CONTAINER),
    "gcs-refreshable": (
        icechunk.gcs_credentials(
            get_credentials=expiring_gcs_credentials, scatter_initial_credentials=True
        ),
        S3_CONTAINER,
    ),
    "azure-key": (icechunk.azure_credentials(access_key=SECRET), S3_CONTAINER),
    "azure-sas": (icechunk.azure_credentials(sas_token=SECRET), S3_CONTAINER),
    "azure-bearer": (icechunk.azure_credentials(bearer_token=SECRET), S3_CONTAINER),
}


def config_with(container: VirtualChunkContainer) -> RepositoryConfig:
    config = RepositoryConfig.default()
    config.set_virtual_chunk_container(container)
    return config


@pytest.mark.parametrize("render", [repr, str, lambda obj: obj._repr_html_()])
@pytest.mark.parametrize("name", STORES)
def test_store_config_reprs_hide_values(name: str, render: Callable[[Any], str]) -> None:
    store = STORES[name]
    container = VirtualChunkContainer("s3://bucket/", store)
    for obj in (store, container):
        text = render(obj)
        assert SECRET not in text
        assert OPTION_NAMES[name] in text


@pytest.mark.parametrize("render", [repr, str, lambda obj: obj._repr_html_()])
def test_repository_config_reprs_hide_values(render: Callable[[Any], str]) -> None:
    store = ObjectStoreConfig.Http({"proxy_url": SECRET}, {"authorization": SECRET})
    config = config_with(VirtualChunkContainer("https://example.com/", store))
    assert SECRET not in render(config)
    assert "authorization" in render(config)


@pytest.mark.parametrize("name", STORES)
def test_wrong_url_prefix_error_hides_values(name: str) -> None:
    with pytest.raises(Exception, match="Invalid url prefix scheme") as exc_info:
        config = config_with(VirtualChunkContainer("s3://bucket/", STORES[name]))
        icechunk.Repository.create(icechunk.in_memory_storage(), config=config)
    assert SECRET not in str(exc_info.value)
    assert SECRET not in repr(exc_info.value)
    assert OPTION_NAMES[name] in str(exc_info.value)


@pytest.mark.parametrize("name", MISMATCHED_CREDENTIALS)
def test_wrong_credentials_error_hides_values(name: str) -> None:
    credentials, (prefix, store) = MISMATCHED_CREDENTIALS[name]
    with pytest.raises(Exception, match="do not match store type") as exc_info:
        icechunk.Repository.create(
            icechunk.in_memory_storage(),
            config=config_with(VirtualChunkContainer(prefix, store)),
            authorize_virtual_chunk_access=icechunk.containers_credentials(
                {prefix: credentials}
            ),
        )
    assert SECRET not in str(exc_info.value)
    assert SECRET not in repr(exc_info.value)
    # a pickled function can contain secrets too, and `Debug` shows it as a list of bytes
    assert "pickled_function: [" not in str(exc_info.value)


@pytest.mark.parametrize("options", [None, {}])
def test_store_config_repr_without_options_is_executable(
    options: dict[str, str] | None,
) -> None:
    for store in (
        ObjectStoreConfig.Gcs(options),
        ObjectStoreConfig.Azure(options),
        ObjectStoreConfig.Http(options, options),
    ):
        assert eval(repr(store), {"icechunk": icechunk}) == store
