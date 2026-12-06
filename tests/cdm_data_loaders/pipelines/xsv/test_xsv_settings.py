"""Tests for XsvIngestSettings field validation, schema loading, and derived properties."""

import importlib.resources
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from pydantic import ValidationError

import cdm_data_loaders.pipelines.xsv.settings as xsv_settings_module
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_pyarrow import (
    JSONSchemaToPyArrowError,
)
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import (
    convert_xsv_schema_to_pyarrow,
)
from cdm_data_loaders.core.fields import DEFAULTS
from cdm_data_loaders.core.registry import ArrowSchemaRegistry
from cdm_data_loaders.pipelines.xsv.exceptions import (
    InvalidXsvEntitySchemasRegistryError,
    InvalidXsvSchemaDefinitionError,
    MissingRequiredColumnsError,
    UnresolvableXsvRefError,
    UnsupportedXsvArrowConstructError,
    UnsupportedXsvDialectError,
    XsvSchemaError,
)
from cdm_data_loaders.pipelines.xsv.settings import (
    PIPELINE_NAME,
    XsvIngestSettings,
)
from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.metaschema import (
    CUSTOM_META_SCHEMA_URI,
    get_xsv_meta_schema,
)
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from tests.helpers.cli_assertions import register_temp_module
from tests.helpers.fixtures_xsv import COLUMNS, DEFAULT_XSV_SCHEMA, VALID_SCHEMA_URI

"""defaults and basic construction"""


def test_xsv_settings_pass_defaults(settings_factory: Callable[..., XsvIngestSettings]) -> None:
    """file_glob, buffer_size, and log_interval default to the common CTS defaults."""
    settings = settings_factory()
    assert settings.file_glob == DEFAULTS["file_glob"]
    assert settings.buffer_size == DEFAULTS["buffer_size"]
    assert settings.log_interval == DEFAULTS["log_interval"]
    assert settings.model_config["cli_prog_name"] == PIPELINE_NAME


def test_xsv_settings_pass_loads_and_validates_schema(
    settings_factory: Callable[..., XsvIngestSettings],
) -> None:
    """validated_schema exposes the parsed schema's required columns."""
    settings = settings_factory()
    assert settings.validated_schema.headers == COLUMNS


def test_xsv_settings_fail_missing_schema_file(settings_factory: Callable[..., XsvIngestSettings]) -> None:
    """A schema_file that does not exist on disk raises ValidationError."""
    with pytest.raises(ValidationError, match="Path does not point to a file"):
        settings_factory(schema=None, schema_file="does_not_exist.json")


@pytest.mark.parametrize(
    "invalid_schema",
    [
        pytest.param({"required": COLUMNS}, id="missing-dollar-schema"),
        pytest.param({"$schema": VALID_SCHEMA_URI}, id="missing-required"),
        pytest.param({"$schema": VALID_SCHEMA_URI, "required": []}, id="empty-required"),
    ],
)
def test_xsv_settings_fail_invalid_schema(
    settings_factory: Callable[..., XsvIngestSettings], invalid_schema: dict[str, Any]
) -> None:
    """A structurally invalid schema (missing $schema or required) raises RuntimeError."""
    with pytest.raises(RuntimeError, match="Could not load JSON Schema"):
        settings_factory(schema=invalid_schema)


def test_xsv_settings_fail_empty_schema_file_name(settings_factory: Callable[..., XsvIngestSettings]) -> None:
    """An empty schema_file string is rejected by the NonEmptyStr constraint."""
    with pytest.raises(ValidationError):
        settings_factory(schema_file="")


"""unset schema properties"""


@pytest.mark.parametrize(
    "property_name",
    ["validated_schema", "pyarrow_schema"],
    ids=["validated_schema", "pyarrow_schema"],
)
def test_xsv_settings_fail_unset_schema_properties_raise(property_name: str) -> None:
    """Accessing validated_schema or pyarrow_schema before validation raises RuntimeError."""
    settings = XsvIngestSettings.model_construct()
    with pytest.raises(RuntimeError, match="Schema has not been validated"):
        getattr(settings, property_name)


"""convert_xsv_schema_to_pyarrow"""


@pytest.mark.parametrize(
    ("raw_schema", "expected_pa_schema"),
    [
        pytest.param(
            {
                "$schema": VALID_SCHEMA_URI,
                "required": ["unlisted_col", "non_null_int", "nullable_str"],
                "properties": {
                    "non_null_int": {"type": "integer"},
                    "nullable_str": {"type": ["string", "null"]},
                    "extra_col": {"type": "boolean"},
                },
                "x-xsv-config": {
                    "x-has-header-line": True,
                    "x-headers": ["unlisted_col", "non_null_int", "nullable_str"],
                },
            },
            pa.schema(
                [
                    pa.field("unlisted_col", pa.string(), nullable=True),
                    pa.field("non_null_int", pa.int64(), nullable=False),
                    pa.field("nullable_str", pa.string(), nullable=True),
                    pa.field("extra_col", pa.bool_(), nullable=True),
                ]
            ),
            id="orders_required_defaults_unlisted_and_keeps_extra_nullable",
        ),
        pytest.param(
            {
                "$schema": VALID_SCHEMA_URI,
                "required": [
                    "str_not_null",
                    "list_not_null",
                    "list_with_null",
                    "anyof_not_null",
                    "anyof_with_null",
                    "oneof_not_null",
                    "oneof_with_null",
                    "enum_not_null",
                    "enum_with_null",
                ],
                "properties": {
                    "str_not_null": {"type": "string"},
                    "list_not_null": {"type": ["integer"]},
                    "list_with_null": {"type": ["integer", "null"]},
                    "anyof_not_null": {"anyOf": [{"type": "integer"}, {"type": "integer"}]},
                    "anyof_with_null": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                    "oneof_not_null": {"oneOf": [{"type": "string"}]},
                    "oneof_with_null": {"oneOf": [{"type": "string"}, {"type": "null"}]},
                    "enum_not_null": {"enum": ["a", "b"]},
                    "enum_with_null": {"enum": ["a", "b", None]},
                },
                "x-xsv-config": {
                    "x-has-header-line": True,
                    "x-headers": [
                        "str_not_null",
                        "list_not_null",
                        "list_with_null",
                        "anyof_not_null",
                        "anyof_with_null",
                        "oneof_not_null",
                        "oneof_with_null",
                        "enum_not_null",
                        "enum_with_null",
                    ],
                },
            },
            pa.schema(
                [
                    pa.field("str_not_null", pa.string(), nullable=False),
                    pa.field("list_not_null", pa.int64(), nullable=False),
                    pa.field("list_with_null", pa.int64(), nullable=True),
                    pa.field("anyof_not_null", pa.int64(), nullable=False),
                    pa.field("anyof_with_null", pa.int64(), nullable=True),
                    pa.field("oneof_not_null", pa.string(), nullable=False),
                    pa.field("oneof_with_null", pa.string(), nullable=True),
                    pa.field("enum_not_null", pa.string(), nullable=False),
                    pa.field("enum_with_null", pa.string(), nullable=True),
                ]
            ),
            id="nullability_inference_across_type_anyof_oneof_and_enum",
        ),
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$ref": "#/$defs/RowDef",
                "required": ["id", "label"],
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id", "label"]},
                "$defs": {
                    "RowDef": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "integer"},
                            "label": {"type": ["string", "null"]},
                        },
                    }
                },
            },
            pa.schema(
                [
                    pa.field("id", pa.int64(), nullable=False),
                    pa.field("label", pa.string(), nullable=True),
                ]
            ),
            id="dereferences_root_ref_and_preserves_dollar_schema",
        ),
    ],
)
def test_convert_xsv_schema_to_pyarrow_pass(
    raw_schema: dict[str, Any],
    expected_pa_schema: pa.Schema,
) -> None:
    """convert_xsv_schema_to_pyarrow orders columns by headers, infers nullability, and dereferences $ref."""
    validated = ValidatedXsvSchema(jsonschema=raw_schema)
    assert convert_xsv_schema_to_pyarrow(validated) == expected_pa_schema


@pytest.mark.parametrize(
    ("raw_schema", "exc_type"),
    [
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "required": ["id"],
                "properties": {"id": {"$ref": "#/$defs/Missing"}},
            },
            DereferencingError,
            id="unresolvable_ref",
        ),
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "array",
                "required": ["id"],
                "properties": {"id": {"type": "integer"}},
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
            },
            JSONSchemaToPyArrowError,
            id="non_object_root_type",
        ),
    ],
)
def test_convert_xsv_schema_to_pyarrow_fail(
    raw_schema: dict[str, Any],
    exc_type: type[Exception],
) -> None:
    """ValidatedXsvSchema / convert_xsv_schema_to_pyarrow rejects unresolvable refs and invalid schemas."""
    if exc_type is DereferencingError:
        with pytest.raises(ValidationError, match="Unable to resolve"):
            ValidatedXsvSchema(jsonschema=raw_schema)
        return
    validated = ValidatedXsvSchema(jsonschema=raw_schema)
    with pytest.raises(exc_type):
        convert_xsv_schema_to_pyarrow(validated)


@pytest.mark.parametrize(
    ("use_transforms", "use_output_schemas"),
    [
        pytest.param(False, False, id="default-from-input-schema"),
        pytest.param(True, False, id="transforms-only-unschematized"),
        pytest.param(False, True, id="output-schemas-only"),
        pytest.param(True, True, id="transforms-with-output-schemas"),
    ],
)
def test_xsv_settings_pass_resolves_schema_map_from_input_and_respects_transforms(
    monkeypatch: pytest.MonkeyPatch,
    settings_factory: Callable[..., XsvIngestSettings],
    use_transforms: bool,
    use_output_schemas: bool,
) -> None:
    """pyarrow_schema and schema_map resolve from input JSON Schema or OUTPUT_SCHEMAS depending on transforms."""
    override_schema = pa.schema([pa.field("number", pa.int64(), nullable=False)])
    hooks_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_settings_hooks",
        TABLE_TRANSFORMS={"my_table": lambda row: {"my_table": [row]}},
        OUTPUT_SCHEMAS={"my_table": override_schema},
    )
    convert_spy = MagicMock(wraps=convert_xsv_schema_to_pyarrow)
    monkeypatch.setattr(xsv_settings_module, "convert_xsv_schema_to_pyarrow", convert_spy)

    settings = settings_factory(
        transforms_module=hooks_mod if use_transforms else None,
        output_schemas_module=hooks_mod if use_output_schemas else None,
    )
    converted_schema = convert_xsv_schema_to_pyarrow(settings.validated_schema)
    if use_output_schemas and not use_transforms:
        expected_map: ArrowSchemaRegistry | None = ArrowSchemaRegistry(registry={"my_table": override_schema})
        assert settings.pyarrow_schema == override_schema
        assert convert_spy.call_count == 0
    elif use_output_schemas and use_transforms:
        expected_map = ArrowSchemaRegistry(registry={"my_table": override_schema})
        assert settings.pyarrow_schema == converted_schema
        assert convert_spy.call_count == 1
    elif use_transforms:
        expected_map = None
        assert settings.pyarrow_schema == converted_schema
        assert convert_spy.call_count == 1
    else:
        assert convert_spy.call_count == 1
        assert settings.pyarrow_schema == converted_schema
        expected_map = ArrowSchemaRegistry(registry={"my_table": converted_schema})

    assert settings.schema_map == expected_map


def test_xsv_settings_fail_unknown_transform_table_name(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """XsvIngestSettings rejects TABLE_TRANSFORMS that reference an unknown table name."""
    transforms_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_unknown_table_transforms",
        TABLE_TRANSFORMS={"unknown_table": lambda r: {"unknown_table": [r]}},
    )
    with pytest.raises(ValidationError, match="Unknown table names"):
        settings_factory(transforms_module=transforms_mod)


def test_xsv_settings_pass_generates_pyarrow_schema_for_jsonl_format(
    monkeypatch: pytest.MonkeyPatch,
    settings_factory: Callable[..., XsvIngestSettings],
) -> None:
    """When loader_file_format is jsonl, XsvIngestSettings resolves pyarrow_schema for reading while schema_map is None."""
    convert_spy = MagicMock(wraps=convert_xsv_schema_to_pyarrow)
    monkeypatch.setattr(xsv_settings_module, "convert_xsv_schema_to_pyarrow", convert_spy)

    settings = settings_factory(loader_file_format="jsonl")

    assert settings.use_pyarrow is False
    assert settings.schema_map is None
    assert convert_spy.call_count == 1
    assert settings.pyarrow_schema == convert_xsv_schema_to_pyarrow(settings.validated_schema)


@pytest.mark.parametrize(
    ("use_custom_metaschema", "expected_cache_size"),
    [
        pytest.param(False, 0, id="draft-2020-12-skips-metaschema"),
        pytest.param(True, 1, id="custom-metaschema-lazy-loads"),
    ],
)
def test_xsv_settings_pass_lazy_loads_and_validates_custom_metaschema(
    settings_factory: Callable[..., XsvIngestSettings],
    use_custom_metaschema: bool,
    expected_cache_size: int,
) -> None:
    """XsvIngestSettings leaves the custom XSV metaschema unloaded for Draft 2020-12 and lazily loads it when declared."""
    schema: dict[str, Any] = (
        {**DEFAULT_XSV_SCHEMA, "$schema": CUSTOM_META_SCHEMA_URI} if use_custom_metaschema else dict(DEFAULT_XSV_SCHEMA)
    )
    settings = settings_factory(schema=schema)
    assert settings.validated_schema.has_xsv_metaschema is use_custom_metaschema
    assert get_xsv_meta_schema.cache_info().currsize == expected_cache_size


@pytest.mark.parametrize(
    "corrupt_bundled_metaschema",
    [False, True],
    ids=["invalid-xsv-config-delimiter", "corrupt-bundled-metaschema"],
)
def test_xsv_settings_fail_custom_metaschema_validation(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    corrupt_bundled_metaschema: bool,
) -> None:
    """XsvIngestSettings raises RuntimeError when a schema violates x-xsv-config or the bundled metaschema is invalid."""
    custom_schema: dict[str, Any] = {**DEFAULT_XSV_SCHEMA, "$schema": CUSTOM_META_SCHEMA_URI}
    if corrupt_bundled_metaschema:
        bad_meta_root = tmp_path / "bad_metaschema_pkg"
        bad_meta_dir = bad_meta_root / "xsv_config" / "0.1.0"
        bad_meta_dir.mkdir(parents=True)
        (bad_meta_dir / "schema.json").write_text(
            json.dumps({"$schema": VALID_SCHEMA_URI, "type": "not-a-valid-type"}),
            encoding="utf-8",
        )

        def _bad_files(_pkg: object) -> Path:
            return bad_meta_root

        monkeypatch.setattr(importlib.resources, "files", _bad_files)
        target_schema = custom_schema
    else:
        target_schema = {**custom_schema, "x-xsv-config": {"x-delimiter": "::"}}

    with pytest.raises(RuntimeError, match="Could not load JSON Schema"):
        settings_factory(schema=target_schema)


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        pytest.param(
            {"schema": None, "schema_file": None, "table_name": None},
            "Either entity_schemas or both schema_file and table_name must be provided",
            id="neither-mode-set",
        ),
        pytest.param(
            {"schema": None, "schema_file": None},
            "Either entity_schemas or both schema_file and table_name must be provided",
            id="only-table-name",
        ),
        pytest.param(
            {"table_name": None},
            "Either entity_schemas or both schema_file and table_name must be provided",
            id="only-schema-file",
        ),
        pytest.param(
            {"entity_schemas": "dummy.mod", "use_schema_file": True, "table_name": None},
            "entity_schemas cannot be combined with schema_file or table_name",
            id="entity-schemas-with-schema-file",
        ),
        pytest.param(
            {"schema": None, "entity_schemas": "dummy.mod", "table_name": "my_table"},
            "entity_schemas cannot be combined with schema_file or table_name",
            id="entity-schemas-with-table-name",
        ),
        pytest.param(
            {"entity_schemas": "dummy.mod", "use_schema_file": True, "table_name": "my_table"},
            "entity_schemas cannot be combined with schema_file or table_name",
            id="entity-schemas-with-both",
        ),
    ],
)
def test_xsv_settings_fail_mode_exclusivity(
    settings_factory: Callable[..., XsvIngestSettings],
    tmp_path: Path,
    overrides: dict[str, Any],
    match: str,
) -> None:
    """XsvIngestSettings enforces mutually exclusive single-table and multi-schema modes."""
    resolved = dict(overrides)
    if resolved.pop("use_schema_file", False):
        resolved["schema_file"] = str(tmp_path / "input" / "schema.json")
    with pytest.raises(ValidationError, match=match):
        settings_factory(**resolved)


def test_xsv_settings_pass_multi_schema_loads_configs_and_disables_single_properties(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multi-schema mode populates table_configs and schema_map while single-table properties raise."""
    second_schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "properties": {"id": {"type": "string"}, "count": {"type": "integer"}},
        "x-xsv-config": {"x-delimiter": "\t", "x-has-header-line": False, "x-headers": ["id", "count"]},
    }
    mod_name = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_schemas_ok",
        ENTITY_SCHEMAS={"alpha": DEFAULT_XSV_SCHEMA, "beta": second_schema},
    )
    settings = settings_factory(schema=None, entity_schemas=mod_name)

    assert settings.is_multi_table is True
    assert settings.schema_registry is not None
    assert sorted(settings.table_configs) == ["alpha", "beta"]
    assert settings.table_configs["alpha"].pyarrow_schema == convert_xsv_schema_to_pyarrow(
        ValidatedXsvSchema(jsonschema=DEFAULT_XSV_SCHEMA)
    )
    assert settings.table_configs["beta"].validated_schema.xsv_config.has_header_line is False
    assert settings.schema_map is not None
    assert set(settings.schema_map.registry) == {"alpha", "beta"}

    for prop_name in ("validated_schema", "pyarrow_schema"):
        with pytest.raises(RuntimeError, match="Single-table schema properties are unavailable"):
            getattr(settings, prop_name)


@pytest.mark.parametrize(
    ("entity_schemas_value", "expected_exc", "match"),
    [
        pytest.param(
            "missing.xsv.registry.module",
            InvalidXsvEntitySchemasRegistryError,
            "No module named",
            id="E6-missing-module",
        ),
        pytest.param(
            ["not", "a", "dict"], InvalidXsvEntitySchemasRegistryError, "must be a dictionary", id="E6-non-dict"
        ),
        pytest.param({}, InvalidXsvEntitySchemasRegistryError, "at least 1 item", id="E6-empty-dict"),
        pytest.param(
            {"   ": DEFAULT_XSV_SCHEMA}, InvalidXsvEntitySchemasRegistryError, "at least 1 character", id="E6-blank-key"
        ),
        pytest.param(
            {"_rejected": DEFAULT_XSV_SCHEMA}, InvalidXsvEntitySchemasRegistryError, "_rejected", id="E6-reserved-key"
        ),
        pytest.param(
            {"t1": {"type": "object", "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]}}},
            UnsupportedXsvDialectError,
            "\\$schema",
            id="E1-missing-dialect",
        ),
        pytest.param(
            {
                "t1": {
                    "$schema": VALID_SCHEMA_URI,
                    "type": "object",
                    "x-xsv-config": {"x-has-header-line": True, "x-headers": []},
                }
            },
            MissingRequiredColumnsError,
            "x-headers",
            id="E2-empty-x-headers",
        ),
        pytest.param(
            {"t1": {"$schema": VALID_SCHEMA_URI, "type": "object"}},
            InvalidXsvSchemaDefinitionError,
            "x-xsv-config",
            id="E3-missing-xsv-config",
        ),
        pytest.param(
            {
                "t1": {
                    "$schema": VALID_SCHEMA_URI,
                    "type": "object",
                    "properties": {"id": {"$ref": "#/$defs/Missing"}},
                    "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
                }
            },
            UnresolvableXsvRefError,
            "Unable to resolve",
            id="E4-dangling-ref",
        ),
        pytest.param(
            {
                "t1": {
                    "$schema": VALID_SCHEMA_URI,
                    "type": "array",
                    "properties": {"id": {"type": "string"}},
                    "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
                },
                "t2": {
                    "$schema": VALID_SCHEMA_URI,
                    "type": "array",
                    "properties": {"name": {"type": "string"}},
                    "x-xsv-config": {"x-has-header-line": True, "x-headers": ["name"]},
                },
            },
            UnsupportedXsvArrowConstructError,
            "(?s)t1:.*t2:",
            id="E5-aggregates-multiple-failing-tables",
        ),
    ],
)
def test_xsv_settings_fail_multi_schema_error_classification(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
    entity_schemas_value: object,
    expected_exc: type[XsvSchemaError],
    match: str,
) -> None:
    """Multi-schema ENTITY_SCHEMAS loading and conversion errors map to E1-E6 XsvSchemaError subclasses."""
    if isinstance(entity_schemas_value, str):
        mod_spec = entity_schemas_value
    else:
        mod_spec = register_temp_module(
            monkeypatch,
            "_test_xsv_multi_err_mod",
            ENTITY_SCHEMAS=entity_schemas_value,
        )
    with pytest.raises(expected_exc, match=match):
        settings_factory(schema=None, entity_schemas=mod_spec)


def test_xsv_settings_pass_multi_schema_transforms_preprocessors_and_output_schemas(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multi-schema mode validates table hooks against ENTITY_SCHEMAS and preserves input schemas for transformed tables."""
    override_b = pa.schema([pa.field("id", pa.string(), nullable=False)])
    override_a = pa.schema([pa.field("derived", pa.int64(), nullable=False)])
    second_schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "properties": {"id": {"type": "string"}},
        "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
    }
    schemas_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_hooks_schemas",
        ENTITY_SCHEMAS={"alpha": DEFAULT_XSV_SCHEMA, "beta": second_schema},
    )
    hooks_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_hooks",
        FILE_PREPROCESSORS={"alpha": lambda item: item},
        TABLE_TRANSFORMS={"alpha": lambda row: {"alpha_out": [row]}},
        OUTPUT_SCHEMAS={"alpha_out": override_a, "beta": override_b},
    )

    settings = settings_factory(
        schema=None,
        entity_schemas=schemas_mod,
        preprocessors_module=hooks_mod,
        transforms_module=hooks_mod,
        output_schemas_module=hooks_mod,
    )

    assert settings.table_configs["alpha"].pyarrow_schema == convert_xsv_schema_to_pyarrow(
        ValidatedXsvSchema(jsonschema=DEFAULT_XSV_SCHEMA)
    )
    assert settings.table_configs["beta"].pyarrow_schema == override_b
    assert settings.schema_map == ArrowSchemaRegistry(registry={"alpha_out": override_a, "beta": override_b})

    bad_hooks_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_bad_hooks",
        FILE_PREPROCESSORS={"unknown_entity": lambda item: item},
    )
    with pytest.raises(ValidationError, match="Unknown table names in preprocessors_module: unknown_entity"):
        settings_factory(schema=None, entity_schemas=schemas_mod, preprocessors_module=bad_hooks_mod)
