"""Identifier generation helpers."""

from datetime import UTC, datetime
from uuid import uuid4


def generate_timestamped_id() -> str:
    """Generate a unique, path-safe UTC identifier formatted as ``<YYYYMMDDTHHMMSSZ>_<8-hex>``.

    :return str: timestamped hexadecimal identifier string
    """
    return f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"
