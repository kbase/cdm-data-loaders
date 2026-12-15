"""Unit tests for ``cdm_data_loaders.core.cts.connection``."""

import httpx
import pytest
from pydantic import AnyHttpUrl, SecretStr, ValidationError

from cdm_data_loaders.core.cts.connection import (
    CtsConnectionFieldsMixin,
    connect_cts_client,
    resolve_cts_token,
    resolve_cts_url,
)
from cdm_data_loaders.io.cts.client import CtsClient
from cdm_data_loaders.io.cts.models import DEFAULT_CTS_HTTP_URL


@pytest.mark.parametrize(
    ("token_val", "kbase_env", "expected"),
    [
        pytest.param("explicit-tok", "kbase-tok", "explicit-tok", id="explicit-wins"),
        pytest.param(None, "  kbase-tok  ", "kbase-tok", id="kbase-env-fallback"),
    ],
)
def test_resolve_cts_token_precedence(
    monkeypatch: pytest.MonkeyPatch,
    token_val: str | None,
    kbase_env: str | None,
    expected: str,
) -> None:
    """Resolve CTS bearer token with explicit secret > KBASE_AUTH_TOKEN."""
    monkeypatch.delenv("KBASE_AUTH_TOKEN", raising=False)
    if kbase_env is not None:
        monkeypatch.setenv("KBASE_AUTH_TOKEN", kbase_env)

    secret = SecretStr(token_val) if token_val is not None else None
    assert resolve_cts_token(secret) == expected


@pytest.mark.parametrize(
    ("token_val", "kbase_env"),
    [
        pytest.param(None, None, id="all-missing"),
        pytest.param("   ", "  ", id="all-whitespace"),
    ],
)
def test_resolve_cts_token_rejects_missing_or_blank(
    monkeypatch: pytest.MonkeyPatch,
    token_val: str | None,
    kbase_env: str | None,
) -> None:
    """Raise ValueError when neither explicit token nor KBASE_AUTH_TOKEN provides a non-blank value."""
    monkeypatch.delenv("KBASE_AUTH_TOKEN", raising=False)
    if kbase_env is not None:
        monkeypatch.setenv("KBASE_AUTH_TOKEN", kbase_env)

    secret = SecretStr(token_val) if token_val is not None else None
    with pytest.raises(ValueError, match="No CTS auth token provided"):
        resolve_cts_token(secret)


@pytest.mark.parametrize(
    ("explicit_url", "env_url", "expected"),
    [
        pytest.param(
            " https://berdl.kbase.us/apis/cts ",
            "https://env.example/cts",
            "https://berdl.kbase.us/apis/cts",
            id="explicit-wins",
        ),
        pytest.param(
            AnyHttpUrl("https://berdl.kbase.us/apis/cts"),
            "https://env.example/cts",
            "https://berdl.kbase.us/apis/cts",
            id="any-http-url-wins",
        ),
        pytest.param(None, " https://env.example/cts ", "https://env.example/cts", id="env-var-used"),
        pytest.param(None, None, str(DEFAULT_CTS_HTTP_URL), id="default-url"),
    ],
)
def test_resolve_cts_url_precedence(
    monkeypatch: pytest.MonkeyPatch,
    explicit_url: str | None,
    env_url: str | None,
    expected: str,
) -> None:
    """Resolve CTS URL with explicit argument > CDM_TASK_SERVICE_URL > DEFAULT_CTS_HTTP_URL."""
    monkeypatch.delenv("CDM_TASK_SERVICE_URL", raising=False)
    if env_url is not None:
        monkeypatch.setenv("CDM_TASK_SERVICE_URL", env_url)
    assert resolve_cts_url(explicit_url) == expected


def test_cts_connection_fields_mixin_and_connect_cts_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Validate CtsConnectionFieldsMixin defaults and construct CtsClient via connect_cts_client."""
    monkeypatch.setenv("KBASE_AUTH_TOKEN", "env-token")
    monkeypatch.setenv("CDM_TASK_SERVICE_URL", "https://cts.example.org/services/cts")
    fields = CtsConnectionFieldsMixin()
    assert fields.cts_url is None
    assert fields.token is None

    with connect_cts_client(fields.token, fields.cts_url) as client:
        assert isinstance(client, CtsClient)
        assert repr(client).startswith("CtsClient(base_url='https://cts.example.org/services/cts'")


def test_connect_cts_client_applies_and_validates_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forward positive timeout to CtsClient and reject non-positive values."""
    monkeypatch.setenv("KBASE_AUTH_TOKEN", "env-token")
    with connect_cts_client(timeout=120.0) as client:
        http_client = vars(client)["_http"]
        assert isinstance(http_client, httpx.Client)
        assert http_client.timeout == httpx.Timeout(120.0)

    with pytest.raises(ValidationError, match="greater than 0"):
        connect_cts_client(timeout=0)
