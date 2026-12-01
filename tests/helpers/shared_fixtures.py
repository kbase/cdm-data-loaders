"""Pytest plugin exposing shared JSON Lines, JSON Schema, and XSV fixtures across unit and E2E trees."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from cdm_data_loaders.pipelines.jsonlines.settings import JsonlJsonschemaIngestSettings
from cdm_data_loaders.pipelines.xsv.settings import XsvIngestSettings
from tests.helpers.fixtures_jsonlines import (
    Widget,
    make_entity_models_factory,
    make_scenario_input_dir,
)
from tests.helpers.fixtures_jsonschema import (
    build_widget_schema,
    make_entity_schemas_factory,
    make_schema_settings_factory,
)
from tests.helpers.fixtures_xsv import write_xsv_input_file


@pytest.fixture
def widget_model() -> type[BaseModel]:
    """Return the sample ``Widget`` Pydantic entity model.

    :return: ``Widget`` model class.
    :rtype: type[BaseModel]
    """
    return Widget


@pytest.fixture
def entity_models_factory(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[dict[str, type[BaseModel]]], str]:
    """Return a factory registering synthetic ``ENTITY_MODELS`` modules in ``sys.modules``.

    :param monkeypatch: Active pytest monkeypatch fixture.
    :type monkeypatch: pytest.MonkeyPatch
    :return: Module-registration callable.
    :rtype: Callable[[dict[str, type[BaseModel]]], str]
    """
    return make_entity_models_factory(monkeypatch)


@pytest.fixture
def entity_models(
    entity_models_factory: Callable[[dict[str, type[BaseModel]]], str],
    widget_model: type[BaseModel],
) -> str:
    """Register a single-entity ``ENTITY_MODELS = {'widget': Widget}`` module.

    :param entity_models_factory: Module-registration factory fixture.
    :type entity_models_factory: Callable[[dict[str, type[BaseModel]]], str]
    :param widget_model: Sample ``Widget`` model class fixture.
    :type widget_model: type[BaseModel]
    :return: Registered module name.
    :rtype: str
    """
    return entity_models_factory({"widget": widget_model})


@pytest.fixture
def scenario_input_dir(test_data_dir: Path) -> Callable[[str], str]:
    """Return a resolver mapping JSONL scenario names to directories under ``tests/data/jsonlines``.

    :param test_data_dir: Root ``tests/data`` directory fixture.
    :type test_data_dir: Path
    :return: Scenario path resolver callable.
    :rtype: Callable[[str], str]
    """
    return make_scenario_input_dir(test_data_dir)


@pytest.fixture
def widget_schema() -> dict[str, Any]:
    """Return a fresh ``widget`` JSON Schema dictionary.

    :return: JSON Schema mapping.
    :rtype: dict[str, Any]
    """
    return build_widget_schema()


@pytest.fixture
def entity_schemas_factory(monkeypatch: pytest.MonkeyPatch) -> Callable[[object], str]:
    """Return a factory registering synthetic ``ENTITY_SCHEMAS`` modules in ``sys.modules``.

    :param monkeypatch: Active pytest monkeypatch fixture.
    :type monkeypatch: pytest.MonkeyPatch
    :return: Module-registration callable.
    :rtype: Callable[[object], str]
    """
    return make_entity_schemas_factory(monkeypatch)


@pytest.fixture
def entity_schemas(
    entity_schemas_factory: Callable[[object], str],
    widget_schema: dict[str, Any],
) -> str:
    """Register an ``ENTITY_SCHEMAS`` module with ``widget``, ``gadget``, and ``missing`` tables.

    :param entity_schemas_factory: Schema module-registration factory fixture.
    :type entity_schemas_factory: Callable[[object], str]
    :param widget_schema: Sample ``widget`` JSON Schema fixture.
    :type widget_schema: dict[str, Any]
    :return: Registered module name.
    :rtype: str
    """
    return entity_schemas_factory({"widget": widget_schema, "gadget": widget_schema, "missing": widget_schema})


@pytest.fixture
def schema_settings_factory(
    tmp_path: Path,
    dlt_destination_config: str,
    entity_schemas: str,
) -> Callable[..., JsonlJsonschemaIngestSettings]:
    """Return a factory building ``JsonlJsonschemaIngestSettings`` with fresh output directories.

    :param tmp_path: Per-test temporary directory.
    :type tmp_path: Path
    :param dlt_destination_config: Active destination name fixture.
    :type dlt_destination_config: str
    :param entity_schemas: Default ``ENTITY_SCHEMAS`` module path fixture.
    :type entity_schemas: str
    :return: Settings factory callable.
    :rtype: Callable[..., JsonlJsonschemaIngestSettings]
    """
    return make_schema_settings_factory(tmp_path, dlt_destination_config, entity_schemas)


@pytest.fixture
def write_xsv_file() -> Callable[[XsvIngestSettings, str, str], Path]:
    """Return a helper writing text content into ``settings.input_dir``.

    :return: Writer callable ``(settings, file_name, content) -> Path``.
    :rtype: Callable[[XsvIngestSettings, str, str], Path]
    """
    return write_xsv_input_file
