"""Tests for S3 client creation and caching using moto to mock AWS S3."""

import re
from typing import Final

import pytest
from botocore.exceptions import PartialCredentialsError
from moto import mock_aws

from cdm_data_loaders.io.s3 import client
from cdm_data_loaders.io.s3.client import (
    configured_s3_client,
    get_s3_client,
    has_cached_s3_client,
    reset_s3_client,
)
from tests.cdm_data_loaders.io.s3._helpers import prep_client_init


# Client creation / reset
@mock_aws
@pytest.mark.s3
@pytest.mark.parametrize("endpoint_url", ["http://localhost", None])
def test_get_s3_client_success_via_args(endpoint_url: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify that get_s3_client creates a client with the correct credentials and endpoint URL using args for the creds."""
    prep_client_init(monkeypatch)

    args = {
        "aws_access_key_id": "aws_access_key_id_argument",
        "aws_secret_access_key": "aws_secret_access_key_argument",
        "endpoint_url": endpoint_url,
    }

    s3_client = get_s3_client(args)
    assert s3_client is not None
    credentials = s3_client._request_signer._credentials  # pyright: ignore[reportAttributeAccessIssue] # noqa: SLF001
    assert credentials.access_key == "aws_access_key_id_argument"
    assert credentials.secret_key == "aws_secret_access_key_argument"  # noqa: S105
    expected_endpoint = endpoint_url or "http://env-endpoint.com"
    assert s3_client.meta.endpoint_url == expected_endpoint

    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
@pytest.mark.parametrize("endpoint_url", ["http://localhost", None])
def test_get_s3_client_success_via_env(endpoint_url: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify that get_s3_client creates a client with the correct credentials and endpoint URL using env vars for the creds."""
    prep_client_init(monkeypatch)

    args = {
        "endpoint_url": endpoint_url,
    }

    s3_client = get_s3_client(args)
    assert s3_client is not None
    credentials = s3_client._request_signer._credentials  # pyright: ignore[reportAttributeAccessIssue] # noqa: SLF001
    assert credentials.access_key == "aws_access_key_id_env_var"
    assert credentials.secret_key == "aws_secret_access_key_env_var"  # noqa: S105
    expected_endpoint = endpoint_url or "http://env-endpoint.com"
    assert s3_client.meta.endpoint_url == expected_endpoint

    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
@pytest.mark.parametrize(
    ("aws_access_key_id", "aws_secret_access_key"), [("aws_access_key_id", None), (None, "aws_secret_access_key")]
)
def test_get_s3_client_fail_incomplete_creds_via_args(
    aws_access_key_id: str | None, aws_secret_access_key: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify that get_s3_client raises ValueError when only one of aws_access_key_id or aws_secret_access_key is provided via arguments."""
    prep_client_init(monkeypatch)
    reset_s3_client()
    assert not has_cached_s3_client()
    args = {
        "aws_access_key_id": aws_access_key_id,
        "aws_secret_access_key": aws_secret_access_key,
    }
    with pytest.raises(
        ValueError,
        match="Cannot initialise s3 client: aws_access_key_id and aws_secret_access_key must be provided together",
    ):
        get_s3_client(args)
    assert not has_cached_s3_client()

    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
@pytest.mark.parametrize(
    ("aws_access_key_id", "aws_secret_access_key", "error_type", "error_msg"),
    [
        (
            "aws_access_key_id",
            None,
            PartialCredentialsError,
            "Partial credentials found in env, missing: AWS_SECRET_ACCESS_KEY",
        ),
        (None, "aws_secret_access_key", ValueError, "missing configuration values: aws_access_key_id"),
        (None, None, ValueError, "missing configuration values: aws_access_key_id, aws_secret_access_key"),
    ],
)
def test_get_s3_client_fail_incomplete_creds_via_env(
    aws_access_key_id: str | None,
    aws_secret_access_key: str | None,
    error_type: type[Exception],
    error_msg: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify that get_s3_client raises ValueError when only one of aws_access_key_id or aws_secret_access_key is provided."""
    prep_client_init(monkeypatch)
    reset_s3_client()
    assert not has_cached_s3_client()
    args = {
        "aws_access_key_id": aws_access_key_id,
        "aws_secret_access_key": aws_secret_access_key,
    }
    for key, value in args.items():
        if value:
            monkeypatch.setenv(key.upper(), value)
        else:
            monkeypatch.delenv(key.upper(), raising=False)
    # ensure that the AWS config file cannot accidentally be used to provide creds
    monkeypatch.setenv("AWS_CONFIG_FILE", "/dev/null")

    with pytest.raises(
        error_type,
        match=error_msg,
    ):
        get_s3_client()
    assert not has_cached_s3_client()

    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
def test_get_s3_client_pass_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify that the S3 client is configured with the expected retry mode and max attempts."""
    prep_client_init(monkeypatch)

    s3_client = get_s3_client()
    config = s3_client.meta.config

    assert config.retries["mode"] == client.AWS_CLIENT_RETRY_MODE  # pyright: ignore[reportAttributeAccessIssue]
    assert config.retries["total_max_attempts"] == client.AWS_CLIENT_TOTAL_MAX_ATTEMPTS  # pyright: ignore[reportAttributeAccessIssue]
    assert config.request_checksum_calculation == "when_supported"  # pyright: ignore[reportAttributeAccessIssue]
    assert config.response_checksum_validation == "when_supported"  # pyright: ignore[reportAttributeAccessIssue]

    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
def test_get_s3_client_ignores_unknown_args(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify that unknown/unsupported keys in args are silently ignored on first (uncached) client creation."""
    prep_client_init(monkeypatch)

    args = {
        "aws_access_key_id": "valid_key",
        "aws_secret_access_key": "valid_secret",
        "unexpected_key": "should_be_ignored",
        # region_name is a legitimate boto3.client kwarg, but is NOT in the module's
        # allow-list, so it must be dropped rather than passed through to boto3.client()
        "region_name": "us-west-2",
    }

    s3_client = get_s3_client(args)  # type: ignore[reportArgumentType]
    assert s3_client is not None

    credentials = s3_client._request_signer._credentials  # pyright: ignore[reportAttributeAccessIssue] # noqa: SLF001
    assert credentials.access_key == "valid_key"
    assert credentials.secret_key == "valid_secret"  # noqa: S105
    # endpoint_url was not in args, so it should fall back to the env var
    assert s3_client.meta.endpoint_url == "http://env-endpoint.com"

    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
def test_get_s3_client_default_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify that get_s3_client falls back to the default AWS endpoint when none is configured via args or env."""
    reset_s3_client()
    assert not has_cached_s3_client()

    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL_S3", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "aws_access_key_id_env_var")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "aws_secret_access_key_env_var")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    s3_client = get_s3_client()
    assert s3_client is not None
    assert "env-endpoint.com" not in s3_client.meta.endpoint_url
    assert re.search(r"amazonaws\.com", s3_client.meta.endpoint_url)

    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
@pytest.mark.parametrize("args", [None, {}], ids=["none", "empty_dict"])
def test_get_s3_client_no_args_variants_are_equivalent(
    args: dict[str, str | None] | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify that get_s3_client(None) and get_s3_client({}) both behave like get_s3_client() with no args."""
    prep_client_init(monkeypatch)

    s3_client = get_s3_client(args)
    assert s3_client is not None

    credentials = s3_client._request_signer._credentials  # pyright: ignore[reportAttributeAccessIssue] # noqa: SLF001
    assert credentials.access_key == "aws_access_key_id_env_var"
    assert credentials.secret_key == "aws_secret_access_key_env_var"  # noqa: S105
    assert s3_client.meta.endpoint_url == "http://env-endpoint.com"

    reset_s3_client()
    assert not has_cached_s3_client()


@pytest.mark.s3
def test_reset_s3_client_idempotent() -> None:
    """Verify that reset_s3_client is safe to call repeatedly, including when no client has ever been created."""
    reset_s3_client()
    assert not has_cached_s3_client()

    # calling again with nothing to reset should not raise
    reset_s3_client()
    assert not has_cached_s3_client()


@mock_aws
@pytest.mark.s3
def test_get_s3_client_returns_same_instance() -> None:
    """Verify that repeated calls to get_s3_client return the exact same cached client instance."""
    reset_s3_client()
    assert not has_cached_s3_client()

    args = {
        "endpoint_url": "http://localhost:9000",
        "aws_access_key_id": "key",
        "aws_secret_access_key": "secret",
    }
    client_a = get_s3_client(args)  # type: ignore[reportArgumentType]
    assert has_cached_s3_client()
    # call again with no args - should return the stored version
    client_b = get_s3_client()
    assert client_a is client_b
    # call again with invalid args - should return the stored version, ignoring args
    client_c = get_s3_client(args={"this": "that", "pip": "pop"})
    assert client_c == client_a
    # reset the client and call
    reset_s3_client()
    assert not has_cached_s3_client()
    client_d = get_s3_client(
        {
            "endpoint_url": "http://localhost:9000",
            "aws_access_key_id": "not a key",
            "aws_secret_access_key": "not a secret",
        }
    )
    assert client_d != client_a

    reset_s3_client()
    assert not has_cached_s3_client()


TEST_READ_TIMEOUT: Final[float] = 180.0
TEST_CONNECT_TIMEOUT: Final[float] = 15.0
ALT_READ_TIMEOUT: Final[float] = 240.0
ALT_CONNECT_TIMEOUT: Final[float] = 20.0


@mock_aws
@pytest.mark.s3
def test_get_s3_client_applies_custom_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_s3_client applies positive read_timeout and connect_timeout to boto3 Config."""
    prep_client_init(monkeypatch)
    s3_client = get_s3_client(read_timeout=TEST_READ_TIMEOUT, connect_timeout=TEST_CONNECT_TIMEOUT)
    assert s3_client.meta.config.read_timeout == TEST_READ_TIMEOUT  # pyright: ignore[reportAttributeAccessIssue]
    assert s3_client.meta.config.connect_timeout == TEST_CONNECT_TIMEOUT  # pyright: ignore[reportAttributeAccessIssue]
    reset_s3_client()


@pytest.mark.s3
@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param({"read_timeout": 0}, "read_timeout must be positive", id="zero-read-timeout"),
        pytest.param({"read_timeout": -5.0}, "read_timeout must be positive", id="negative-read-timeout"),
        pytest.param({"connect_timeout": 0}, "connect_timeout must be positive", id="zero-connect-timeout"),
        pytest.param({"connect_timeout": -1.0}, "connect_timeout must be positive", id="negative-connect-timeout"),
    ],
)
def test_get_s3_client_rejects_non_positive_timeouts(kwargs: dict[str, float], match: str) -> None:
    """Reject zero or negative read_timeout and connect_timeout values."""
    with pytest.raises(ValueError, match=match):
        get_s3_client(**kwargs)


@mock_aws
@pytest.mark.s3
def test_configured_s3_client_noop_and_temporary_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave client state untouched when timeouts are None and restore previous client on exit."""
    prep_client_init(monkeypatch)
    with configured_s3_client():
        assert not has_cached_s3_client()

    original = get_s3_client()
    with configured_s3_client(read_timeout=ALT_READ_TIMEOUT, connect_timeout=ALT_CONNECT_TIMEOUT):
        overridden = get_s3_client()
        assert overridden is not original
        assert overridden.meta.config.read_timeout == ALT_READ_TIMEOUT  # pyright: ignore[reportAttributeAccessIssue]
        assert overridden.meta.config.connect_timeout == ALT_CONNECT_TIMEOUT  # pyright: ignore[reportAttributeAccessIssue]

    assert get_s3_client() is original
    reset_s3_client()
