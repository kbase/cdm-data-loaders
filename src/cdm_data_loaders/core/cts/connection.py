"""Shared CTS connection configuration helpers for CLI commands."""

import os
from typing import Annotated

from pydantic import AnyHttpUrl, BaseModel, ConfigDict, Field, SecretStr

from cdm_data_loaders.io.cts.client import CtsClient
from cdm_data_loaders.io.cts.models import DEFAULT_CTS_HTTP_URL


class CtsConnectionFieldsMixin(BaseModel):
    """Shared CTS connection configuration fields reused across CTS CLI commands."""

    model_config = ConfigDict(frozen=True)

    cts_url: Annotated[
        AnyHttpUrl | None,
        Field(
            default=None,
            description=f"CTS service base URL (defaults to CDM_TASK_SERVICE_URL env var or {DEFAULT_CTS_HTTP_URL})",
        ),
    ]
    token: Annotated[
        SecretStr | None,
        Field(
            default=None,
            description="KBase auth bearer token (defaults to KBASE_AUTH_TOKEN env var)",
        ),
    ]


def resolve_cts_token(token: SecretStr | None) -> str:
    """Resolve the CTS bearer token from an explicit secret or KBase environment variables.

    :param SecretStr | None token: optional explicit bearer token secret
    :return str: non-empty bearer token string
    :raises ValueError: if no token is provided or found in ``KBASE_AUTH_TOKEN``
    """
    raw_token = token.get_secret_value() if token is not None else os.environ.get("KBASE_AUTH_TOKEN") or ""
    cleaned = raw_token.strip()
    if not cleaned:
        msg = "No CTS auth token provided; pass --token or set KBASE_AUTH_TOKEN"
        raise ValueError(msg)
    return cleaned


def resolve_cts_url(cts_url: AnyHttpUrl | str | None) -> str:
    """Resolve the CTS service URL from an explicit value, ``CDM_TASK_SERVICE_URL``, or the default URL.

    :param AnyHttpUrl | str | None cts_url: optional explicit CTS service base URL
    :return str: non-empty CTS service base URL
    """
    if cts_url is not None:
        cleaned = str(cts_url).strip()
        if cleaned:
            return cleaned
    env_url = os.environ.get("CDM_TASK_SERVICE_URL", "").strip()
    return env_url or str(DEFAULT_CTS_HTTP_URL)


def connect_cts_client(
    token: SecretStr | None = None,
    cts_url: AnyHttpUrl | str | None = None,
    *,
    timeout: float | None = None,
) -> CtsClient:
    """Create a :class:`CtsClient` from optional overrides or CTS environment variables.

    :param SecretStr | None token: optional explicit bearer token secret
    :param AnyHttpUrl | str | None cts_url: optional explicit CTS service base URL
    :param float | None timeout: optional per-request HTTP timeout in seconds
    :return CtsClient: configured CTS REST client
    """
    if timeout is not None:
        return CtsClient(resolve_cts_token(token), base_url=resolve_cts_url(cts_url), timeout=timeout)
    return CtsClient(resolve_cts_token(token), base_url=resolve_cts_url(cts_url))
