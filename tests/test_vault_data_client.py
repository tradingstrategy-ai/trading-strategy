"""Tests for vault dataset downloads through the Creem API."""

import datetime
import gzip
import math
import os
from pathlib import Path
from unittest.mock import Mock
import tradingstrategy.vault_data_client as vault_client_module

import pandas as pd
import pytest
import requests

from tradingstrategy.client import Client
from tradingstrategy.vault import VaultUniverse
from tradingstrategy.vault_data_client import (
    VaultDataAccessDenied,
    VaultDataClient,
    VaultDataVersionMismatch,
    VaultDataDeploymentError,
    VaultManifestUnavailable,
    VaultDataset,
    VAULT_PRO_API_KEY_ENV_VAR,
    normalise_vault_price_history_frame,
)


@pytest.fixture()
def download_func() -> Mock:
    """Stand in for the HTTP downloader.

    The real downloader streams hundreds of megabytes from a paid API, so unit
    tests substitute it and assert on how it was called.
    """

    def write_dataset(session, path, url, params, timeout, human_readable_hint) -> None:
        Path(path).write_bytes(b"dataset")

    return Mock(side_effect=write_dataset)


@pytest.fixture()
def client(tmp_path: Path, download_func: Mock) -> VaultDataClient:
    """Vault dataset client writing to a throwaway cache directory."""
    return VaultDataClient(
        api_key="test-licence-key",
        download_root=tmp_path / "vault-downloads",
        session=Mock(),
        download_func=download_func,
    )


def expire_cache(path: Path) -> None:
    """Backdate a cached file so the client treats it as expired."""
    expired = path.stat().st_mtime - datetime.timedelta(days=2).total_seconds()
    os.utime(path, (expired, expired))


def test_expired_cache_is_downloaded_again(
    client: VaultDataClient,
    download_func: Mock,
) -> None:
    """Check an expired cache is replaced rather than served.

    The API offers no cache validator, so an expired dataset can only be
    refreshed by downloading it again.

    1. Download a dataset and then backdate it past the cache expiry.
    2. Download it again.
    3. Verify the dataset was fetched a second time.
    """

    # 1. Download a dataset and then backdate it past the cache expiry.
    path = client.download(VaultDataset.vault_prices)
    expire_cache(path)

    # 2. Download it again.
    result = client.download(VaultDataset.vault_prices)

    # 3. Verify the dataset was fetched a second time.
    assert result == path
    assert download_func.call_count == 2


def test_scan_manifest_is_fetched_without_parquet_cache(
    client: VaultDataClient,
    download_func: Mock,
) -> None:
    """Check readiness polling uses one uncached JSON request only.

    The live HyperCore trigger polls this receipt every 15 minutes. Reading the
    receipt must remain cheap even when no parquet exists locally.

    1. Return a valid manifest from the JSON endpoint.
    2. Fetch it through the client readiness method.
    3. Verify request headers/path and that the parquet downloader was untouched.
    """

    # 1. Return a valid manifest from the JSON endpoint.
    response = Mock(status_code=200, headers={"Content-Length": "250"})
    response.content = b'{"schema_version":1,"published_at":"2026-09-22T03:20:00Z","price_file":{"key":"cleaned-vault-prices-1h.parquet","etag":"abc123"},"chains":{"9999":{"name":"Hypercore","last_successful_price_scan_ended_at":"2026-09-22T02:55:00Z","last_candle_at":"2026-09-22T00:30:00Z"}}}'
    response.iter_content.return_value = [response.content]
    client.session.get.return_value = response

    # 2. Fetch it through the client readiness method.
    manifest = client.fetch_vault_scan_manifest()

    # 3. Verify request headers/path and that the parquet downloader was untouched.
    assert manifest["chains"]["9999"]["last_candle_at"] == "2026-09-22T00:30:00Z"
    client.session.get.assert_called_once_with(
        f"{client.base_url}/vault-scan-manifest",
        params={"api-key": client.api_key},
        headers={"Cache-Control": "no-cache"},
        timeout=(15.0, 60.0),
        stream=True,
    )
    download_func.assert_not_called()
    response.close.assert_called_once()


@pytest.mark.parametrize("body", [b'{"schema_version":', gzip.compress(b'{"schema_version":1}')])
def test_manifest_rejects_invalid_body(client: VaultDataClient, body: bytes) -> None:
    """Reject malformed text and compressed bytes at the size-limited JSON boundary."""
    response = Mock(status_code=200, headers={})
    response.iter_content.return_value = [body]
    client.session.get.return_value = response

    with pytest.raises(ValueError, match="Vault scan manifest is not valid JSON"):
        client.fetch_vault_scan_manifest()
    response.close.assert_called_once()


def test_manifest_accepts_non_finite_values_in_extra_fields(client: VaultDataClient) -> None:
    """Allow the parser's numeric extensions in fields outside the manifest schema."""
    response = Mock(status_code=200, headers={})
    response.iter_content.return_value = [b'{"schema_version":1,"published_at":"2026-09-22T03:20:00Z","price_file":{"key":"prices","etag":"abc"},"chains":{},"extra":NaN}']
    client.session.get.return_value = response

    assert math.isnan(client.fetch_vault_scan_manifest()["extra"])


def test_manifest_budget_and_http_failures(client: VaultDataClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """Bound slow JSON reads without rejecting a healthy response after 20 seconds.

    1. Advance a fake monotonic clock while streaming a small valid receipt.
    2. Verify the generous budget accepts it, but a shorter budget aborts.
    3. Check fatal and transient HTTP errors and an oversized streamed body.
    """
    # 1. Network and elapsed time are simulated to test minutes without waiting.
    elapsed = [0.0]
    monkeypatch.setattr(vault_client_module.time, "monotonic", lambda: elapsed[0])
    payload = b'{"schema_version":1,"published_at":"2026-09-22T03:20:00Z","price_file":{"key":"prices","etag":"v1"},"chains":{}}'

    def chunks():
        """Model a slow but healthy 45-second response."""
        elapsed[0] += 45
        yield payload

    response = Mock(status_code=200, headers={})
    response.iter_content.side_effect = lambda **kwargs: chunks()
    client.session.get.return_value = response

    # 2. The default five-minute budget succeeds; an exhausted slot cannot.
    assert client.fetch_vault_scan_manifest()["schema_version"] == 1
    with pytest.raises(VaultManifestUnavailable, match="budget expired"):
        client.fetch_vault_scan_manifest(request_budget=30)
    assert response.close.call_count == 2
    assert client.session.get.call_args.kwargs["timeout"] == (15.0, 30)

    # 3. Authentication/deployment failures fail immediately; overload retries.
    for status_code, error in [(401, VaultDataAccessDenied), (403, VaultDataAccessDenied), (404, VaultDataDeploymentError), (429, VaultManifestUnavailable), (503, VaultManifestUnavailable)]:
        response = Mock(status_code=status_code, headers={})
        client.session.get.return_value = response
        with pytest.raises(error):
            client.fetch_vault_scan_manifest()
        response.close.assert_called_once()
    response = Mock(status_code=200, headers={})
    response.iter_content.return_value = [b"x" * (1024 * 1024 + 1)]
    client.session.get.return_value = response
    with pytest.raises(ValueError, match="1 MiB"):
        client.fetch_vault_scan_manifest()
    response.close.assert_called_once()


def test_force_refresh_bypasses_dataset_cache(
    client: VaultDataClient,
    download_func: Mock,
) -> None:
    """Check readiness-approved price loading can bypass the 12-hour cache.

    1. Download a price dataset into the normal cache.
    2. Request the same dataset with ``force_refresh=True``.
    3. Verify the large-file downloader ran twice.
    """

    # 1. Download a price dataset into the normal cache.
    client.download(VaultDataset.vault_prices)

    # 2. Request the same dataset with ``force_refresh=True``.
    client.download(VaultDataset.vault_prices, force_refresh=True)

    # 3. Verify the large-file downloader ran twice.
    assert download_func.call_count == 2


def test_expected_etag_is_verified_before_cache_replacement(
    client: VaultDataClient,
    download_func: Mock,
) -> None:
    """Check a readiness manifest cannot pin a different price-file version.

    1. Return a streamed price response carrying the expected strong ETag.
    2. Download with that expected version and inspect the local bytes.
    3. Return a different ETag and verify the old local file remains intact.
    4. Interrupt a matching download and verify credentials and partial bytes
       cannot escape into logs or the next universe load.
    5. Reject missing or weak version headers as deployment errors, not races.
    """

    # 1. Return a streamed price response carrying the expected strong ETag.
    matching_response = Mock(status_code=200, headers={"ETag": '"prices-v1"'})
    matching_response.iter_content.return_value = [b"fresh-dataset"]
    client.session.get.return_value = matching_response

    # 2. Download with that expected version and inspect the local bytes.
    path = client.download(VaultDataset.vault_prices, expected_etag="prices-v1")
    assert path.read_bytes() == b"fresh-dataset"

    download_func.assert_not_called()

    # 3. Return a different ETag and verify the old local file remains intact.
    mismatching_response = Mock(status_code=200, headers={"ETag": '"prices-v2"'})
    mismatching_response.iter_content.return_value = [b"wrong-dataset"]
    client.session.get.return_value = mismatching_response
    with pytest.raises(VaultDataVersionMismatch):
        client.download(VaultDataset.vault_prices, expected_etag="prices-v1")
    assert path.read_bytes() == b"fresh-dataset"

    # 4. Simulate a requests error carrying its authenticated URL, not a live API.
    def interrupted_chunks(**kwargs):
        """Write partial bytes before a transport failure exercises cleanup."""
        yield b"partial-new-dataset"
        raise requests.ConnectionError(
            f"Connection broken for {client.get_url(VaultDataset.vault_prices)}?api-key={client.api_key}"
        )

    matching_response.iter_content.side_effect = interrupted_chunks
    client.session.get.return_value = matching_response
    with pytest.raises(RuntimeError) as raised:
        client.download(VaultDataset.vault_prices, expected_etag="prices-v1")
    assert client.api_key not in str(raised.value)
    assert path.read_bytes() == b"fresh-dataset"
    assert not path.with_name(f"{path.name}.part").exists()

    # 5. A missing strong ETag cannot be fixed by polling for newer candles.
    for etag in ("", 'W/"prices-v1"'):
        response = Mock(status_code=200, headers={"ETag": etag})
        client.session.get.return_value = response
        with pytest.raises(VaultDataDeploymentError, match="strong source ETag"):
            client.download(VaultDataset.vault_prices, expected_etag="prices-v1")
        response.iter_content.assert_not_called()
        response.close.assert_called_once()
    assert path.read_bytes() == b"fresh-dataset"


def test_interrupted_download_keeps_the_previous_copy(
    client: VaultDataClient,
    download_func: Mock,
) -> None:
    """Check a failed download neither destroys nor replaces the cached dataset.

    Writing straight to the cache path would let a dropped connection leave a
    truncated file behind with a fresh timestamp, which the next call would
    then serve as a valid cache hit for the whole expiry window.

    1. Download a dataset and then backdate it past the cache expiry.
    2. Fail the next download part way through writing.
    3. Verify the previous copy is intact and no partial file was left behind.
    """

    # 1. Download a dataset and then backdate it past the cache expiry.
    path = client.download(VaultDataset.vault_prices)
    expire_cache(path)

    # 2. Fail the next download part way through writing.
    def fail_midway(session, download_path, url, params, timeout, human_readable_hint) -> None:
        Path(download_path).write_bytes(b"trunc")
        raise ConnectionError("Connection broken: IncompleteRead")

    download_func.side_effect = fail_midway
    client.session.head = Mock(side_effect=ConnectionError("no route to host"))

    with pytest.raises(RuntimeError):
        client.download(VaultDataset.vault_prices)

    # 3. Verify the previous copy is intact and no partial file was left behind.
    assert path.read_bytes() == b"dataset"
    assert list(path.parent.glob("*.part")) == []


def test_download_errors_do_not_disclose_the_licence_key(
    client: VaultDataClient,
    download_func: Mock,
) -> None:
    """Check the licence key never reaches an error message.

    The key travels as a URL query parameter, so ``requests`` builds it into
    the prepared URL and quotes that URL back in connection and status errors.

    1. Fail a download with an error quoting the full request URL.
    2. Verify the raised error describes the failure without the key.
    """

    # 1. Fail a download with an error quoting the full request URL.
    download_func.side_effect = ConnectionError(
        "HTTPSConnectionPool: /download/vault-prices?api-key=test-licence-key timed out"
    )
    client.session.head = Mock(side_effect=ConnectionError("also down"))

    # 2. Verify the raised error describes the failure without the key.
    with pytest.raises(RuntimeError) as raised:
        client.download(VaultDataset.vault_prices)

    message = str(raised.value)
    assert "test-licence-key" not in message
    assert "***" in message


def test_unreadable_cached_dataset_is_discarded_and_fetched_again(
    client: VaultDataClient,
    download_func: Mock,
    tmp_path: Path,
) -> None:
    """Check a corrupted cache entry is replaced instead of served until it expires.

    A cached file can be damaged by an interrupted download, a bad disk, or a
    successful response carrying a truncated body. Serving it for the rest of
    its cache lifetime would fail every caller in that window the same way.

    1. Leave a corrupted parquet in the cache.
    2. Read the price history, providing a valid parquet on the next download.
    3. Verify the corrupted file was discarded and the good data returned.
    """

    # 1. Leave a corrupted parquet in the cache.
    cached_path = client.get_cached_path(VaultDataset.vault_prices)
    cached_path.parent.mkdir(parents=True, exist_ok=True)
    cached_path.write_bytes(b"not a parquet file")

    # 2. Read the price history, providing a valid parquet on the next download.
    good_parquet = tmp_path / "good.parquet"
    pd.DataFrame(
        {"timestamp": [pd.Timestamp("2026-01-01")], "chain": [1], "address": ["0xabc"]}
    ).to_parquet(good_parquet)

    def write_good_parquet(session, path, url, params, timeout, human_readable_hint) -> None:
        Path(path).write_bytes(good_parquet.read_bytes())

    download_func.side_effect = write_good_parquet

    df = client.fetch_vault_price_history()

    # 3. Verify the corrupted file was discarded and the good data returned.
    assert download_func.call_count == 1
    assert len(df) == 1
    assert df.iloc[0]["timestamp"] == pd.Timestamp("2026-01-01")


def test_local_download_failure_is_reported_even_when_the_key_is_rejected(
    client: VaultDataClient,
    download_func: Mock,
) -> None:
    """Check a rejected licence key does not hide a local failure.

    The access check runs after any download failure, including one that never
    reached the network. If the licence happens to be rejected as well, the
    error an operator reads must still say what actually went wrong.

    1. Fail the download with a local filesystem error.
    2. Answer the follow-up access check with a rejection.
    3. Verify both the rejection and the original failure are reported.
    """

    # 1. Fail the download with a local filesystem error.
    download_func.side_effect = PermissionError("Read-only file system")

    # 2. Answer the follow-up access check with a rejection.
    forbidden = Mock()
    forbidden.status_code = 403
    forbidden.headers = {}
    client.session.head = Mock(return_value=forbidden)

    # 3. Verify both the rejection and the original failure are reported.
    with pytest.raises(VaultDataAccessDenied) as raised:
        client.download(VaultDataset.vault_prices)

    message = str(raised.value)
    assert "403" in message
    assert "Read-only file system" in message


def test_rejected_api_key_is_reported_clearly(client: VaultDataClient) -> None:
    """Check a refused licence key produces an actionable error.

    The main Trading Strategy API key does not work for vault datasets, and the
    server answers a wrong key with a bare ``403``. Without translation that
    surfaces as an opaque download failure.

    1. Fail the download the way the API answers a bad key.
    2. Answer the follow-up access check with the server's rejection.
    3. Verify the error names the environment variable to fix.
    """

    # 1. Fail the download the way the API answers a bad key.
    client.download_func.side_effect = RuntimeError("Failed to do an API call")

    # 2. Answer the follow-up access check with the server's rejection.
    forbidden = Mock()
    forbidden.status_code = 403
    forbidden.headers = {}
    client.session.head = Mock(return_value=forbidden)

    # 3. Verify the error names the environment variable to fix.
    with pytest.raises(VaultDataAccessDenied) as raised:
        client.download(VaultDataset.vault_metadata)

    message = str(raised.value)
    assert VAULT_PRO_API_KEY_ENV_VAR in message
    # The two credentials that are easy to reach for by mistake
    assert "creem_" in message


def test_missing_api_key_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """Check the client refuses to start without a licence key.

    1. Remove the key from the environment.
    2. Verify constructing the client fails with a message pointing at the key.
    """

    # 1. Remove the key from the environment.
    monkeypatch.delenv(VAULT_PRO_API_KEY_ENV_VAR, raising=False)

    # 2. Verify constructing the client fails with a message pointing at the key.
    with pytest.raises(AssertionError) as raised:
        VaultDataClient()

    assert VAULT_PRO_API_KEY_ENV_VAR in str(raised.value)


def test_price_history_normalises_timestamp_column(tmp_path: Path) -> None:
    """Check price history always exposes ``timestamp`` as a column.

    The upstream pipeline stores the timestamp in the parquet index, which
    pandas reads back as a ``DatetimeIndex`` rather than a column. Callers
    should not have to handle both shapes.

    1. Write a parquet fixture where ``timestamp`` lives in the index.
    2. Normalise the frame read back from it.
    3. Verify ``timestamp`` is a regular column with the original value.
    """

    # 1. Write a parquet fixture where ``timestamp`` lives in the index.
    parquet_path = tmp_path / "vault-prices.parquet"
    pd.DataFrame(
        {
            "chain": [8453],
            "address": ["0x45aa96f0b3188d47a1dafdbefce1db6b37f58216"],
            "share_price": [1.01],
            "total_assets": [1000.0],
        },
        index=pd.DatetimeIndex([pd.Timestamp("2025-01-01 00:00:00")], name="timestamp"),
    ).to_parquet(parquet_path)

    # 2. Normalise the frame read back from it.
    result = normalise_vault_price_history_frame(pd.read_parquet(parquet_path))

    # 3. Verify ``timestamp`` is a regular column with the original value.
    assert "timestamp" in result.columns
    assert result.iloc[0]["timestamp"] == pd.Timestamp("2025-01-01 00:00:00")


@pytest.mark.skipif(
    os.environ.get(VAULT_PRO_API_KEY_ENV_VAR) is None,
    reason=f"Set {VAULT_PRO_API_KEY_ENV_VAR} environment variable to run this test",
)
def test_fetch_vault_datasets_live(tmp_path: Path) -> None:
    """Check both vault datasets can be downloaded and parsed from the live API.

    1. Create a client reading the licence key from the environment.
    2. Download and parse vault metadata.
    3. Download and parse vault price history.
    """

    # 1. Create a client reading the licence key from the environment.
    client = VaultDataClient(download_root=tmp_path / "vault-downloads")

    # 2. Download and parse vault metadata.
    vault_universe = client.fetch_vault_universe()
    assert isinstance(vault_universe, VaultUniverse)
    assert vault_universe.get_vault_count() > 0

    # 3. Download and parse vault price history.
    history_df = client.fetch_vault_price_history()
    assert len(history_df) > 0
    assert {"timestamp", "chain", "address", "share_price", "total_assets"}.issubset(history_df.columns)
    assert history_df["timestamp"].notna().all()


def test_client_reports_vault_data_access(monkeypatch: pytest.MonkeyPatch) -> None:
    """Check the oracle client knows whether a vault licence key is configured.

    Optional vault features, like the repair time metadata cache refresh, skip
    on deployments without a licence instead of failing on a credential they
    never needed, so the credential owner must be able to answer the question.

    1. Verify a client with no key anywhere reports no access.
    2. Verify an explicit key reports access.
    3. Verify a key in the environment reports access.
    """

    # 1. Verify a client with no key anywhere reports no access.
    monkeypatch.delenv(VAULT_PRO_API_KEY_ENV_VAR, raising=False)
    assert Client(None, None).has_vault_data_access() is False

    # 2. Verify an explicit key reports access.
    assert Client(None, None, vault_pro_api_key="AAAAA-BBBBB-CCCCC-DDDDD-EEEEE").has_vault_data_access() is True

    # 3. Verify a key in the environment reports access.
    monkeypatch.setenv(VAULT_PRO_API_KEY_ENV_VAR, "FROM-ENVIRONMENT")
    assert Client(None, None).has_vault_data_access() is True


def test_permission_sidecar_uses_authenticated_dataset_route(client: VaultDataClient, download_func: Mock) -> None:
    """Download independent receipts through the licence-authenticated sidecar route.

    1. Replace only the network transfer with a local nullable-flag Parquet writer.
    2. Fetch the sidecar through the dataset client.
    3. Check its authenticated route and that unknown flags remain null.
    """
    # 1. Avoid paid network access while preserving the real download/cache flow.
    def write_sidecar(session, path, url, params, timeout, human_readable_hint) -> None:
        pd.DataFrame([{"observation_id": "unknown", "is_closed": None, "allow_deposits": None}]).to_parquet(path, index=False)
    download_func.side_effect = write_sidecar

    # 2. Download and parse the exact sidecar schema independently of prices.
    result = client.fetch_vault_permission_history()

    # 3. Authentication is inherited from the shared dataset downloader.
    args = download_func.call_args.args
    assert args[2].endswith("/hypercore-vault-permissions")
    assert args[3] == {"api-key": "test-licence-key"}
    assert result["is_closed"].isna().all()
    assert result["allow_deposits"].isna().all()
