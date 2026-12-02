"""Shared JSON scalar serialization helpers for temporal, decimal, path, UUID, and binary values."""

import base64
import json
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path, PurePath
from typing import Any, Literal
from uuid import UUID

type BytesJsonEncoding = Literal["utf-8", "utf-8-replace", "base64", "disallow"]


def load_json_mapping(path: Path) -> dict[str, Any]:
    """Read UTF-8 JSON from ``path`` and verify that the parsed root is a JSON object.

    :param path: Filesystem path to the JSON file.
    :type path: Path
    :return: Parsed JSON object dictionary.
    :rtype: dict[str, Any]
    :raises TypeError: If the parsed JSON root value is not a dictionary.
    """
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        msg = f"File {path} must contain a JSON object at root"
        raise TypeError(msg)
    return loaded


def json_default_scalar(
    value: object,
    *,
    bytes_encoding: BytesJsonEncoding = "utf-8",
) -> str:
    """Serialize non-JSON-native Python scalar objects into strings for ``json.dumps``.

    :param value: Candidate scalar object not supported by default in ``json.dumps``.
    :type value: object
    :param bytes_encoding: Strategy for ``bytes`` and ``bytearray`` values.
    :type bytes_encoding: BytesJsonEncoding
    :return: JSON-compatible string representation of ``value``.
    :rtype: str
    :raises TypeError: If ``value`` is not a supported scalar type (or ``bytes`` when disallowed).
    """
    if isinstance(value, date | datetime | time):
        return value.isoformat()
    if isinstance(value, Decimal | UUID | PurePath):
        return str(value)
    if isinstance(value, bytes | bytearray) and bytes_encoding != "disallow":
        raw = bytes(value)
        if bytes_encoding == "base64":
            return base64.b64encode(raw).decode("ascii")
        if bytes_encoding == "utf-8-replace":
            return raw.decode("utf-8", errors="replace")
        return raw.decode("utf-8")
    msg = f"Object of type {type(value).__name__} is not JSON serializable"
    raise TypeError(msg)
