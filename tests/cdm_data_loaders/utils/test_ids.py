"""Unit tests for ``cdm_data_loaders.utils.ids``."""

import re

from cdm_data_loaders.utils.ids import generate_timestamped_id


def test_generate_timestamped_id_format_and_uniqueness() -> None:
    """Return distinct identifiers matching ``YYYYMMDDTHHMMSSZ_<8-hex>``."""
    first = generate_timestamped_id()
    second = generate_timestamped_id()
    assert re.fullmatch(r"\d{8}T\d{6}Z_[0-9a-f]{8}", first) is not None
    assert re.fullmatch(r"\d{8}T\d{6}Z_[0-9a-f]{8}", second) is not None
    assert first != second
