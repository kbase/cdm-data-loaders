"""Unit tests for ``cdm_data_loaders.pipelines.presets.gtdb``."""

from functools import partial
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from frozendict import frozendict
from pydantic import ValidationError
from pydantic_settings import CliApp, SettingsError

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.transforms.introspection import accepts_pyarrow_table
from cdm_data_loaders.datasets.gtdb.hooks import (
    OUTPUT_SCHEMAS,
    TABLE_TRANSFORMS,
    transform_gtdb_metadata,
    transform_gtdb_taxonomy,
    transform_gtdb_vs_ncbi,
    transform_ncbi_vs_gtdb,
)
from cdm_data_loaders.pipelines.presets.gtdb import (
    DEFAULT_GTDB_FILE_GLOB,
    GTDB_HOOKS_MODULE,
    GTDB_PIPELINE_NAME,
    GtdbSettings,
    cli,
)
from cdm_data_loaders.pipelines.xsv.pipeline import run_xsv_pipeline
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
    SCHEMAS,
)
from tests.helpers.cli_assertions import (
    assert_cli_field_roundtrips,
    check_settings,
    make_cts_settings,
    settings_to_argv,
)
from tests.helpers.paths_and_constants import LOCAL_FS


def test_cli_wires_settings_and_runner() -> None:
    """``cli`` is a ``CliRunner`` wired to ``GtdbSettings`` and ``run_xsv_pipeline``."""
    assert isinstance(cli, CliRunner)
    assert cli.settings_cls is GtdbSettings
    assert cli.pipeline_fn is run_xsv_pipeline
    assert GtdbSettings.dataset_name == GTDB_PIPELINE_NAME
    assert GtdbSettings.entity_schemas == GTDB_HOOKS_MODULE
    assert GtdbSettings.transforms_module == GTDB_HOOKS_MODULE
    assert GtdbSettings.output_schemas_module == GTDB_HOOKS_MODULE


def test_gtdb_settings_all_params_set(
    test_gtdb_settings: frozendict[str, Any],
    test_gtdb_settings_reconciled: frozendict[str, Any],
) -> None:
    """``GtdbSettings`` reconciles all explicit field values."""
    settings = GtdbSettings(**test_gtdb_settings)
    check_settings(settings, test_gtdb_settings_reconciled)


@pytest.mark.parametrize(
    "scenario",
    [
        pytest.param("parquet_defaults", id="parquet-defaults"),
        pytest.param("jsonl_format", id="jsonl-format"),
        pytest.param("explicit_default_schema", id="explicit-default-schema"),
    ],
)
def test_gtdb_settings_defaults_and_schema_resolution(
    tmp_path: Path,
    scenario: str,
) -> None:
    """``GtdbSettings`` sets multi-table defaults, binds per-table Arrow transforms, and resolves input schemas."""
    input_dir = tmp_path / "232.0"
    input_dir.mkdir()

    overrides: dict[str, object] = {}
    if scenario == "jsonl_format":
        overrides["loader_file_format"] = "jsonl"
    elif scenario == "explicit_default_schema":
        overrides["release"] = "232.1"

    settings = make_cts_settings(
        GtdbSettings,
        tmp_path,
        input_dir=str(input_dir),
        destination=LOCAL_FS,
        **overrides,
    )
    assert settings.dataset_name == GTDB_PIPELINE_NAME
    assert settings.is_multi_table is True
    assert settings.file_glob == DEFAULT_GTDB_FILE_GLOB
    assert settings.release == ("232.1" if scenario == "explicit_default_schema" else "232.0")
    assert set(settings.table_configs) == set(SCHEMAS)
    metadata_transform = settings.get_table_transforms(GTDB_METADATA_TABLE)[0]
    taxonomy_transform = settings.get_table_transforms(GTDB_TAXONOMY_TABLE)[0]
    assert isinstance(metadata_transform, partial)
    assert metadata_transform.func is transform_gtdb_metadata
    assert metadata_transform.keywords == {"release": settings.release}
    assert isinstance(taxonomy_transform, partial)
    assert taxonomy_transform.func is transform_gtdb_taxonomy
    assert taxonomy_transform.keywords == {"release": settings.release}
    assert settings.get_table_transforms(GTDB_VS_NCBI_TABLE) == (transform_gtdb_vs_ncbi,)
    assert settings.get_table_transforms(NCBI_VS_GTDB_TABLE) == (transform_ncbi_vs_gtdb,)
    for table_name in TABLE_TRANSFORMS:
        assert accepts_pyarrow_table(settings.get_table_transform(table_name)) is True

    if scenario == "parquet_defaults":
        assert settings.schema_map is not None
        for table_name, expected_schema in SCHEMAS.items():
            assert settings.table_configs[table_name].pyarrow_schema.equals(expected_schema, check_metadata=True)
            assert settings.schema_map.registry[table_name].equals(OUTPUT_SCHEMAS[table_name], check_metadata=True)
    elif scenario == "jsonl_format":
        assert settings.schema_map is None
    else:
        custom_schema = pa.schema([pa.field("custom_col", pa.string(), nullable=False)])
        tax_cfg = settings.table_configs[GTDB_TAXONOMY_TABLE]
        resolved = settings._resolve_input_pyarrow_schema(  # noqa: SLF001
            GTDB_TAXONOMY_TABLE,
            tax_cfg.validated_schema,
            default_pyarrow_schema=custom_schema,
        )
        assert resolved.equals(custom_schema, check_metadata=True)


@pytest.mark.parametrize(
    ("release", "input_name", "expected_exception"),
    [
        pytest.param(None, "input", ValueError, id="missing-release"),
        pytest.param("r232", "232.0", ValidationError, id="invalid-release"),
    ],
)
def test_gtdb_settings_release_resolution_errors(
    tmp_path: Path,
    release: str | None,
    input_name: str,
    expected_exception: type[Exception],
) -> None:
    """``GtdbSettings`` rejects invalid releases and input paths without a release segment."""
    input_dir = tmp_path / input_name
    input_dir.mkdir()
    with pytest.raises(expected_exception):
        make_cts_settings(
            GtdbSettings,
            tmp_path,
            input_dir=str(input_dir),
            destination=LOCAL_FS,
            release=release,
        )


@pytest.mark.parametrize(
    "field_name",
    list(GtdbSettings.model_fields),
    ids=list(GtdbSettings.model_fields),
)
def test_cli_fields_parse_correctly(
    field_name: str,
    test_gtdb_settings: frozendict[str, Any],
    test_gtdb_settings_reconciled: frozendict[str, Any],
    test_defaults: dict[str, Any],
) -> None:
    """All CLI flags and shortcuts on ``GtdbSettings`` round-trip without error."""
    assert_cli_field_roundtrips(
        GtdbSettings,
        field_name,
        test_gtdb_settings[field_name],
        test_gtdb_settings_reconciled[field_name],
        required={**test_defaults, "release": "232.0"},
    )


@pytest.mark.parametrize(
    ("locked_flag", "locked_value"),
    [
        pytest.param("--dataset-name", "custom_dataset", id="dataset_name"),
        pytest.param("--schema-file", "schema.json", id="schema_file"),
        pytest.param("--table-name", "custom_table", id="table_name"),
        pytest.param("--entity-schemas", "some.module", id="entity_schemas"),
        pytest.param("--transforms-module", "some.module", id="transforms_module"),
        pytest.param("--output-schemas-module", "some.module", id="output_schemas_module"),
    ],
)
def test_locked_fields_rejected_on_cli(
    locked_flag: str,
    locked_value: str,
    test_defaults: dict[str, Any],
) -> None:
    """Locked ``ClassVar`` fields on ``GtdbSettings`` are rejected when passed on the CLI."""
    base = GtdbSettings(**test_defaults, release="232.0")
    cli_args = [*settings_to_argv(base), locked_flag, locked_value]
    with pytest.raises(SettingsError, match=f"unrecognized arguments: {locked_flag}"):
        CliApp.run(GtdbSettings, cli_args=cli_args)
