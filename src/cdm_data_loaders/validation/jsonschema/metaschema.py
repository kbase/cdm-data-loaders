"""Custom KBase XSV JSON Schema metaschema loading, caching, and validator registration."""

import importlib.resources
import json
from collections.abc import Mapping
from functools import cache
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any, Final

import jsonschema.validators
from frozendict import frozendict
from jsonschema import validators

from cdm_data_loaders.io.sync_client import fetch_json
from cdm_data_loaders.validation.jsonschema.keywords import XSV_CONFIG_KEYWORD

XSV_SCHEMA_VERSION: Final[str] = "0.1.0"
"""Current XSV metaschema version."""

SCHEMAS_BASE_URI: Final[str] = "https://kbase.github.io/cdm-data-loaders/schemas"
XSV_CONFIG_SCHEMA_REL_PATH: Final[str] = f"xsv_config/{XSV_SCHEMA_VERSION}/schema.json"

CUSTOM_META_SCHEMA_URI: Final[str] = f"{SCHEMAS_BASE_URI}/{XSV_CONFIG_SCHEMA_REL_PATH}"
DRAFT_2020_12_SCHEMA_URI: Final[str] = "https://json-schema.org/draft/2020-12/schema"
SUPPORTED_JSONSCHEMA_DRAFT_URIS: Final[tuple[str, ...]] = (
    DRAFT_2020_12_SCHEMA_URI,
    CUSTOM_META_SCHEMA_URI,
)
REMOTE_METASCHEMA_TIMEOUT_SECONDS: Final[float] = 30.0
MISSING_SCHEMA_KEYWORD_MSG: Final[str] = "JSON Schema is missing the $schema keyword"
UNSUPPORTED_DRAFT_MSG_PREFIX: Final[str] = "Unsupported JSON Schema draft:"


def is_unsupported_dialect_error(exc: Exception) -> bool:
    """Return ``True`` if ``exc`` reports a missing or unsupported JSON Schema ``$schema`` dialect.

    :param exc: Exception raised while resolving or validating a JSON Schema document.
    :type exc: Exception
    :return: ``True`` if ``exc`` indicates a missing ``$schema`` keyword or unsupported draft URI.
    :rtype: bool
    """
    msg = str(exc)
    return MISSING_SCHEMA_KEYWORD_MSG in msg or UNSUPPORTED_DRAFT_MSG_PREFIX in msg


def register_xsv_validator() -> None:
    """Load, validate, and register the custom validator for the KBase XSV metaschema."""
    meta_schema = get_xsv_meta_schema()
    effective_meta_schema = (
        meta_schema
        if meta_schema.get("$id") == CUSTOM_META_SCHEMA_URI
        else frozendict({**meta_schema, "$id": CUSTOM_META_SCHEMA_URI})
    )
    existing = jsonschema.validators.validator_for({"$schema": CUSTOM_META_SCHEMA_URI}, default=None)  # type: ignore[arg-type]
    if existing is not None and getattr(existing, "META_SCHEMA", None) == effective_meta_schema:
        return
    base_validator = jsonschema.validators.validator_for({**meta_schema})
    xsv_validator = validators.extend(base_validator)
    xsv_validator.META_SCHEMA = effective_meta_schema
    validators.validates(CUSTOM_META_SCHEMA_URI)(xsv_validator)


def _read_raw_xsv_meta_schema(
    local_schema_path: Path | Traversable | None = None,
    remote_url: str = CUSTOM_META_SCHEMA_URI,
) -> object:
    """Read the raw XSV custom metaschema JSON from the bundled package file or remote URL.

    Loads from the xsv_config schema dir when present locally, falling back
    to fetching ``remote_url`` over HTTP when unavailable locally.

    :param local_schema_path: optional local schema path or ``Traversable`` override
    :type local_schema_path: Path | Traversable | None
    :param remote_url: fallback URL to fetch the metaschema from when unavailable locally
    :type remote_url: str
    :return: parsed JSON value of the custom metaschema
    :rtype: object
    :raises DownloadError: if the fallback HTTP request fails after retries
    :raises NonRetryableDownloadError: if the fallback HTTP request returns a 4xx client error
    :raises json.JSONDecodeError: if the schema content is not valid JSON
    """
    resource: Path | Traversable | None = local_schema_path
    if resource is None:
        try:
            resource = importlib.resources.files("cdm_data_loaders.schemas").joinpath(
                *XSV_CONFIG_SCHEMA_REL_PATH.split("/")
            )
        except (FileNotFoundError, ModuleNotFoundError):
            resource = None

    is_local_file = False
    if resource is not None:
        try:
            is_local_file = resource.is_file()
        except (FileNotFoundError, ModuleNotFoundError):
            is_local_file = False

    if is_local_file and resource is not None:
        return json.loads(resource.read_text(encoding="utf-8"))

    return fetch_json(remote_url, timeout=REMOTE_METASCHEMA_TIMEOUT_SECONDS)


def resolve_jsonschema_validator(
    schema: Mapping[str, Any],
    *,
    allow_custom_xsv: bool = True,
) -> type:
    """Resolve the ``jsonschema`` validator class for ``schema``'s declared ``$schema`` keyword.

    :param schema: Candidate JSON Schema mapping.
    :type schema: Mapping[str, Any]
    :param allow_custom_xsv: Whether to register and allow ``CUSTOM_META_SCHEMA_URI``.
    :type allow_custom_xsv: bool
    :return: Resolved ``jsonschema`` validator class.
    :rtype: type
    :raises ValueError: If ``$schema`` is missing, not a string, or names an unsupported draft.
    """
    if "$schema" not in schema or not isinstance(schema["$schema"], str):
        raise ValueError(MISSING_SCHEMA_KEYWORD_MSG)

    declared = schema["$schema"]
    if declared not in SUPPORTED_JSONSCHEMA_DRAFT_URIS:
        err_msg = f"{UNSUPPORTED_DRAFT_MSG_PREFIX} {declared}; expected JSON Schema Draft 2020-12"
        raise ValueError(err_msg)
    if declared == CUSTOM_META_SCHEMA_URI:
        if not allow_custom_xsv:
            err_msg = f"Custom metaschema cannot declare itself as its own $schema: {declared}"
            raise ValueError(err_msg)
        register_xsv_validator()

    validator = jsonschema.validators.validator_for(schema, default=None)  # type: ignore[arg-type]
    if validator is None:
        err_msg = f"{UNSUPPORTED_DRAFT_MSG_PREFIX} {declared}"
        raise ValueError(err_msg)
    return validator


def check_jsonschema_document(
    schema: Mapping[str, Any],
    *,
    allow_custom_xsv: bool = True,
) -> type:
    """Resolve the validator for ``schema`` and validate ``schema`` against its metaschema.

    :param schema: Candidate JSON Schema mapping.
    :type schema: Mapping[str, Any]
    :param allow_custom_xsv: Whether to register and allow ``CUSTOM_META_SCHEMA_URI``.
    :type allow_custom_xsv: bool
    :return: Resolved ``jsonschema`` validator class.
    :rtype: type
    :raises ValueError: If ``$schema`` is missing, not a string, or names an unsupported draft.
    :raises jsonschema.exceptions.SchemaError: If ``schema`` fails metaschema validation.
    """
    validator = resolve_jsonschema_validator(schema, allow_custom_xsv=allow_custom_xsv)
    validator.check_schema(dict(schema))
    return validator


def load_xsv_meta_schema(
    local_schema_path: Path | Traversable | None = None,
    remote_url: str = CUSTOM_META_SCHEMA_URI,
) -> frozendict[str, Any]:
    """Load the custom XSV metaschema and validate it against its declared metaschema.

    :param local_schema_path: optional local schema path or ``Traversable`` override
    :type local_schema_path: Path | Traversable | None
    :param remote_url: fallback URL to fetch the metaschema from when unavailable locally
    :type remote_url: str
    :return: validated custom metaschema as an immutable mapping
    :rtype: frozendict[str, Any]
    :raises TypeError: if the document is not a JSON object
    :raises ValueError: if the document omits ``$schema``, declares itself as its own metaschema,
        or uses an unsupported JSON Schema draft
    :raises jsonschema.exceptions.SchemaError: if the custom metaschema fails validation against its metaschema
    """
    raw_schema = _read_raw_xsv_meta_schema(local_schema_path=local_schema_path, remote_url=remote_url)
    if not isinstance(raw_schema, dict):
        err_msg = "Custom metaschema must be a JSON object"
        raise TypeError(err_msg)

    declared = raw_schema.get("$schema")
    if not isinstance(declared, str) or not declared:
        raise ValueError(MISSING_SCHEMA_KEYWORD_MSG)

    if declared in {CUSTOM_META_SCHEMA_URI, remote_url}:
        err_msg = f"Custom metaschema cannot declare itself as its own $schema: {declared}"
        raise ValueError(err_msg)

    check_jsonschema_document(raw_schema, allow_custom_xsv=False)
    return frozendict(raw_schema)


@cache
def get_xsv_meta_schema() -> frozendict[str, Any]:
    """Load, validate, and cache the custom KBase XSV metaschema on first call.

    :return: validated custom metaschema mapping
    :rtype: frozendict[str, Any]
    """
    return load_xsv_meta_schema()


def get_xsv_config_schema() -> frozendict[str, Any]:
    """Extract the ``x-xsv-config`` extension schema from the custom XSV metaschema.

    :return: immutable ``x-xsv-config`` JSON Schema mapping
    :rtype: frozendict[str, Any]
    :raises ValueError: if the custom metaschema does not define ``properties['x-xsv-config']``
    :raises TypeError: if ``properties['x-xsv-config']`` is not a mapping
    """
    meta_schema = get_xsv_meta_schema()
    properties = meta_schema.get("properties")
    xsv_config_schema = properties.get(XSV_CONFIG_KEYWORD) if isinstance(properties, Mapping) else None
    if xsv_config_schema is None:
        err_msg = f"Custom metaschema is missing '{XSV_CONFIG_KEYWORD}' object schema under 'properties'"
        raise ValueError(err_msg)
    if not isinstance(xsv_config_schema, Mapping):
        err_msg = f"Custom metaschema '{XSV_CONFIG_KEYWORD}' schema must be a mapping"
        raise TypeError(err_msg)
    return frozendict(xsv_config_schema)
