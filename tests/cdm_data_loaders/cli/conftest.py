"""Shared PyIceberg schema fixtures for ``tests/cdm_data_loaders/cli``."""

import pytest
from pyiceberg.schema import Schema

from tests.helpers.iceberg_catalog import SIMPLE_ICEBERG_SCHEMA, WIDE_ICEBERG_SCHEMA


@pytest.fixture
def simple_schema() -> Schema:
    """Return a minimal two-column PyIceberg ``Schema``.

    :return Schema: Simple PyIceberg schema.
    """
    return SIMPLE_ICEBERG_SCHEMA


@pytest.fixture
def wide_schema() -> Schema:
    """Return a PyIceberg ``Schema`` exercising scalars, structs, lists, and maps.

    :return Schema: Wide PyIceberg schema.
    """
    return WIDE_ICEBERG_SCHEMA
