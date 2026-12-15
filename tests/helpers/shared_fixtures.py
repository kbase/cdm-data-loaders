"""Pytest plugin exposing shared JSON Lines, JSON Schema, and XSV fixtures across unit and E2E trees."""

from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel
from pyiceberg.catalog import Catalog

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
from tests.helpers.iceberg_catalog import CATALOG_NAME, configure_sqlite_catalog_env, open_sqlite_catalog


@pytest.fixture
def widget_model() -> type[BaseModel]:
    """Return the sample ``Widget`` Pydantic entity model.

    :return type[BaseModel]: ``Widget`` model class.
    """
    return Widget


@pytest.fixture
def entity_models_factory(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[dict[str, type[BaseModel]]], str]:
    """Return a factory registering synthetic ``ENTITY_MODELS`` modules in ``sys.modules``.

    :param pytest.MonkeyPatch monkeypatch: Active pytest monkeypatch fixture.
    :return Callable[[dict[str, type[BaseModel]]], str]: Module-registration callable.
    """
    return make_entity_models_factory(monkeypatch)


@pytest.fixture
def entity_models(
    entity_models_factory: Callable[[dict[str, type[BaseModel]]], str],
    widget_model: type[BaseModel],
) -> str:
    """Register a single-entity ``ENTITY_MODELS = {'widget': Widget}`` module.

    :param Callable[[dict[str, type[BaseModel]]], str] entity_models_factory: Module-registration factory fixture.
    :param type[BaseModel] widget_model: Sample ``Widget`` model class fixture.
    :return str: Registered module name.
    """
    return entity_models_factory({"widget": widget_model})


@pytest.fixture
def scenario_input_dir(test_data_dir: Path) -> Callable[[str], str]:
    """Return a resolver mapping JSONL scenario names to directories under ``tests/data/jsonlines``.

    :param Path test_data_dir: Root ``tests/data`` directory fixture.
    :return Callable[[str], str]: Scenario path resolver callable.
    """
    return make_scenario_input_dir(test_data_dir)


@pytest.fixture
def widget_schema() -> dict[str, Any]:
    """Return a fresh ``widget`` JSON Schema dictionary.

    :return dict[str, Any]: JSON Schema mapping.
    """
    return build_widget_schema()


@pytest.fixture
def entity_schemas_factory(monkeypatch: pytest.MonkeyPatch) -> Callable[[object], str]:
    """Return a factory registering synthetic ``ENTITY_SCHEMAS`` modules in ``sys.modules``.

    :param pytest.MonkeyPatch monkeypatch: Active pytest monkeypatch fixture.
    :return Callable[[object], str]: Module-registration callable.
    """
    return make_entity_schemas_factory(monkeypatch)


@pytest.fixture
def entity_schemas(
    entity_schemas_factory: Callable[[object], str],
    widget_schema: dict[str, Any],
) -> str:
    """Register an ``ENTITY_SCHEMAS`` module with ``widget``, ``gadget``, and ``missing`` tables.

    :param Callable[[object], str] entity_schemas_factory: Schema module-registration factory fixture.
    :param dict[str, Any] widget_schema: Sample ``widget`` JSON Schema fixture.
    :return str: Registered module name.
    """
    return entity_schemas_factory({"widget": widget_schema, "gadget": widget_schema, "missing": widget_schema})


@pytest.fixture
def schema_settings_factory(
    tmp_path: Path,
    dlt_destination_config: str,
    entity_schemas: str,
) -> Callable[..., JsonlJsonschemaIngestSettings]:
    """Return a factory building ``JsonlJsonschemaIngestSettings`` with fresh output directories.

    :param Path tmp_path: Per-test temporary directory.
    :param str dlt_destination_config: Active destination name fixture.
    :param str entity_schemas: Default ``ENTITY_SCHEMAS`` module path fixture.
    :return Callable[..., JsonlJsonschemaIngestSettings]: Settings factory callable.
    """
    return make_schema_settings_factory(tmp_path, dlt_destination_config, entity_schemas)


@pytest.fixture
def write_xsv_file() -> Callable[[XsvIngestSettings, str, str], Path]:
    """Return a helper writing text content into ``settings.input_dir``.

    :return Callable[[XsvIngestSettings, str, str], Path]: Writer callable ``(settings, file_name, content) -> Path``.
    """
    return write_xsv_input_file


@pytest.fixture
def catalog_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Configure a disposable SQLite PyIceberg catalog in ``os.environ`` under ``tmp_path``.

    :param Path tmp_path: Per-test temporary directory.
    :param pytest.MonkeyPatch monkeypatch: Active pytest monkeypatch fixture.
    :return Path: Configured ``tmp_path``.
    """
    return configure_sqlite_catalog_env(tmp_path, monkeypatch, catalog_name=CATALOG_NAME)


@pytest.fixture
def catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Generator[Catalog]:
    """Open the configured SQLite PyIceberg catalog and close connections on teardown.

    :param Path tmp_path: Per-test temporary directory.
    :param pytest.MonkeyPatch monkeypatch: Active pytest monkeypatch fixture.
    :return Generator[Catalog]: Generator yielding ``Catalog``.
    """
    with open_sqlite_catalog(tmp_path, monkeypatch, catalog_name=CATALOG_NAME) as loaded_catalog:
        yield loaded_catalog
