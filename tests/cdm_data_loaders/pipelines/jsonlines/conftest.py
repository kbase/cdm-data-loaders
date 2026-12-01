"""Shared fixtures for ``tests/cdm_data_loaders/pipelines/jsonlines``."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from cdm_data_loaders.pipelines.jsonlines.settings import (
    JsonlExtractSettings,
    JsonlPydanticIngestSettings,
)
from tests.helpers.cli_assertions import make_cts_settings


@pytest.fixture
def settings_factory(
    tmp_path: Path,
    dlt_destination_config: str,
    entity_models: str,
) -> Callable[..., JsonlPydanticIngestSettings]:
    """Return a factory building ``JsonlPydanticIngestSettings`` with overridable fields.

    :param tmp_path: Per-test temporary directory.
    :type tmp_path: Path
    :param dlt_destination_config: Active destination name fixture.
    :type dlt_destination_config: str
    :param entity_models: Default ``ENTITY_MODELS`` module path fixture.
    :type entity_models: str
    :return: Settings factory callable.
    :rtype: Callable[..., JsonlPydanticIngestSettings]
    """

    def _factory(**overrides: object) -> JsonlPydanticIngestSettings:
        defaults: dict[str, Any] = {
            "dataset_name": "test_dataset",
            "dlt_dev_mode": False,
            "entity_models": entity_models,
            "use_destination": dlt_destination_config,
        }
        defaults.update(overrides)
        return make_cts_settings(JsonlPydanticIngestSettings, tmp_path, **defaults)

    return _factory


@pytest.fixture
def extract_settings_factory(
    tmp_path: Path,
    dlt_destination_config: str,
) -> Callable[..., JsonlExtractSettings]:
    """Return a factory building ``JsonlExtractSettings`` with overridable fields.

    :param tmp_path: Per-test temporary directory.
    :type tmp_path: Path
    :param dlt_destination_config: Active destination name fixture.
    :type dlt_destination_config: str
    :return: Settings factory callable.
    :rtype: Callable[..., JsonlExtractSettings]
    """

    def _factory(**overrides: object) -> JsonlExtractSettings:
        defaults: dict[str, Any] = {
            "dataset_name": "test_dataset",
            "dlt_dev_mode": True,
            "table_name": "widget",
            "use_destination": dlt_destination_config,
        }
        defaults.update(overrides)
        return make_cts_settings(JsonlExtractSettings, tmp_path, **defaults)

    return _factory
