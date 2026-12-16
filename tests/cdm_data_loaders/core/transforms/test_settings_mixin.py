"""Tests for `cdm_data_loaders.core.transforms.settings_mixin`."""

from collections.abc import Iterable
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ValidationError
from pydantic_settings import CliApp, SettingsError

from cdm_data_loaders.core.registry import ArrowSchemaRegistry, RecordTransformFn, TransformRegistry
from cdm_data_loaders.core.settings import default_settings_with_shortcuts
from cdm_data_loaders.core.transforms.settings_mixin import (
    LockedTransformHooksMixin,
    TransformSettingsMixin,
    classify_common_jsonschema_error,
    format_pyarrow_conversion_errors,
    reconcile_multi_table_schema_map,
    validate_table_transforms,
)
from cdm_data_loaders.pipelines.jsonlines.settings import JsonlExtractSettings
from cdm_data_loaders.pipelines.xml_common import XML_CLI_SHORTCUTS, XmlIngestSettings
from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.metaschema import (
    MISSING_SCHEMA_KEYWORD_MSG,
    UNSUPPORTED_DRAFT_MSG_PREFIX,
)
from tests.helpers.cli_assertions import register_temp_module, settings_to_argv
from tests.helpers.transforms import (
    ITEMS_SCHEMA,
    ITEMS_SCHEMA_REGISTRY,
    ITEMS_TRANSFORM_REGISTRY,
    OVERRIDE_SCHEMA,
    SOURCED_ITEMS_SCHEMA,
    custom_table_transform,
    identity_items_transform,
)


@pytest.mark.parametrize(
    ("settings", "valid_tables"),
    [
        pytest.param(SimpleNamespace(), (), id="missing_table_transforms_attribute"),
        pytest.param(SimpleNamespace(table_transforms=None), (), id="table_transforms_is_none"),
        pytest.param(
            SimpleNamespace(table_transforms=ITEMS_TRANSFORM_REGISTRY),
            ["items"],
            id="exact_table_match",
        ),
        pytest.param(
            SimpleNamespace(table_transforms=ITEMS_TRANSFORM_REGISTRY),
            {"items", "other"},
            id="subset_of_valid_tables",
        ),
        pytest.param(
            SimpleNamespace(
                table_transforms=TransformRegistry(
                    registry={"items": identity_items_transform, "custom": custom_table_transform}
                )
            ),
            ("items", "custom", "extra"),
            id="multiple_transforms_all_valid",
        ),
    ],
)
def test_validate_table_transforms_pass(
    settings: Any,  # noqa: ANN401
    valid_tables: Iterable[str],
) -> None:
    """validate_table_transforms succeeds when table_transforms is absent or all transform keys are in valid_tables."""
    validate_table_transforms(settings, iter(valid_tables))


@pytest.mark.parametrize(
    ("table_transforms", "valid_tables", "match"),
    [
        pytest.param(
            ITEMS_TRANSFORM_REGISTRY,
            ["other"],
            r"^Unknown table names in transforms_module: items$",
            id="single_unknown_table",
        ),
        pytest.param(
            TransformRegistry(
                registry={
                    "zeta": identity_items_transform,
                    "items": identity_items_transform,
                    "alpha": custom_table_transform,
                }
            ),
            ["items"],
            r"^Unknown table names in transforms_module: alpha, zeta$",
            id="multiple_unknown_tables_sorted",
        ),
        pytest.param(
            ITEMS_TRANSFORM_REGISTRY,
            (),
            r"^Unknown table names in transforms_module: items$",
            id="empty_valid_tables",
        ),
    ],
)
def test_validate_table_transforms_fail_unknown_tables(
    table_transforms: TransformRegistry,
    valid_tables: Iterable[str],
    match: str,
) -> None:
    """validate_table_transforms raises ValueError with sorted unknown table names."""
    settings = SimpleNamespace(table_transforms=table_transforms)
    with pytest.raises(ValueError, match=match):
        validate_table_transforms(settings, valid_tables)


@pytest.mark.parametrize(
    "lookup_table",
    [
        pytest.param("items", id="configured-table"),
        pytest.param("other", id="unconfigured-table"),
    ],
)
@pytest.mark.parametrize(
    (
        "use_transforms_module",
        "use_output_schemas_module",
        "expected_transforms",
        "expected_schema_map",
        "expected_item_transform",
    ),
    [
        pytest.param(False, False, None, None, None, id="unconfigured_defaults"),
        pytest.param(
            True,
            False,
            ITEMS_TRANSFORM_REGISTRY,
            None,
            identity_items_transform,
            id="transforms_module_only",
        ),
        pytest.param(
            False,
            True,
            None,
            ITEMS_SCHEMA_REGISTRY,
            None,
            id="output_schemas_module_only",
        ),
        pytest.param(
            True,
            True,
            ITEMS_TRANSFORM_REGISTRY,
            ITEMS_SCHEMA_REGISTRY,
            identity_items_transform,
            id="both_modules_configured",
        ),
    ],
)
def test_transform_settings_mixin_pass_loads_transforms(
    test_defaults: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    use_transforms_module: bool,
    use_output_schemas_module: bool,
    expected_transforms: TransformRegistry | None,
    expected_schema_map: ArrowSchemaRegistry | None,
    expected_item_transform: RecordTransformFn | None,
    lookup_table: str,
) -> None:
    """TransformSettingsMixin loads TABLE_TRANSFORMS and OUTPUT_SCHEMAS when configured."""
    mod_name = register_temp_module(
        monkeypatch,
        "_test_settings_transforms_mod",
        TABLE_TRANSFORMS={"items": identity_items_transform},
        OUTPUT_SCHEMAS={"items": ITEMS_SCHEMA},
    )
    transforms_module = mod_name if use_transforms_module else None
    output_schemas_module = mod_name if use_output_schemas_module else None

    settings = JsonlExtractSettings(
        **test_defaults,
        dataset_name="test_ds",
        table_name="items",
        transforms_module=transforms_module,
        output_schemas_module=output_schemas_module,
    )

    assert settings.transforms_module == transforms_module
    assert settings.output_schemas_module == output_schemas_module
    assert settings.table_transforms == expected_transforms
    assert settings.schema_map == expected_schema_map
    expected_for_lookup = expected_item_transform if lookup_table == "items" else None
    assert settings.get_table_transform(lookup_table) is expected_for_lookup


@pytest.mark.parametrize(
    ("module_attrs", "use_transforms_module", "use_output_schemas_module", "match"),
    [
        pytest.param(
            {"OUTPUT_SCHEMAS": {"other": ITEMS_SCHEMA}},
            False,
            True,
            "unreconciled_output_schemas for 'items' must include 'items' when transform is None",
            id="unmapped_default_table_without_transform",
        ),
        pytest.param(
            {"TABLE_TRANSFORMS": {"other": identity_items_transform}},
            True,
            False,
            "Unknown table names in transforms_module: other",
            id="unknown_table_in_transforms_module",
        ),
    ],
)
def test_transform_settings_mixin_fail_invalid_table_mapping(
    test_defaults: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    module_attrs: dict[str, Any],
    use_transforms_module: bool,
    use_output_schemas_module: bool,
    match: str,
) -> None:
    """TransformSettingsMixin rejects unmapped output schemas and unknown transform table names."""
    mod_name = register_temp_module(monkeypatch, "_test_invalid_settings_transforms_mod", **module_attrs)
    with pytest.raises(ValidationError, match=match):
        JsonlExtractSettings(
            **test_defaults,
            dataset_name="test_ds",
            table_name="items",
            transforms_module=mod_name if use_transforms_module else None,
            output_schemas_module=mod_name if use_output_schemas_module else None,
        )


def test_transform_settings_mixin_pass_table_transforms_is_immutable(
    test_defaults: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TransformSettingsMixin.table_transforms cannot be mutated in place."""
    mod_name = register_temp_module(
        monkeypatch,
        "_test_immutable_settings_transforms_mod",
        TABLE_TRANSFORMS={"items": identity_items_transform},
    )

    configured_settings = JsonlExtractSettings(
        **test_defaults,
        dataset_name="test_ds",
        table_name="items",
        transforms_module=mod_name,
    )
    assert configured_settings.table_transforms is not None
    with pytest.raises(TypeError):
        configured_settings.table_transforms.registry["injected"] = identity_items_transform  # type: ignore[index]
    assert "injected" not in configured_settings.table_transforms.registry


@pytest.mark.parametrize(
    ("loader_file_format", "expected_use_pyarrow", "expected_schema_map"),
    [
        pytest.param("parquet", True, ITEMS_SCHEMA_REGISTRY, id="parquet"),
        pytest.param("iceberg", True, ITEMS_SCHEMA_REGISTRY, id="iceberg"),
        pytest.param("jsonl", False, None, id="jsonl"),
    ],
)
def test_transform_settings_mixin_pass_use_pyarrow_respects_loader_file_format(
    test_defaults: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    loader_file_format: str,
    expected_use_pyarrow: bool,
    expected_schema_map: ArrowSchemaRegistry | None,
) -> None:
    """TransformSettingsMixin sets use_pyarrow False and leaves schema_map None when loader_file_format is jsonl."""
    mod_name = register_temp_module(
        monkeypatch,
        f"_test_format_transforms_mod_{loader_file_format}",
        TABLE_TRANSFORMS={"items": identity_items_transform},
        OUTPUT_SCHEMAS={"items": ITEMS_SCHEMA},
    )
    settings = JsonlExtractSettings(
        **test_defaults,
        dataset_name="test_ds",
        table_name="items",
        loader_file_format=loader_file_format,
        transforms_module=mod_name,
        output_schemas_module=mod_name,
    )
    assert settings.use_pyarrow is expected_use_pyarrow
    assert settings.schema_map == expected_schema_map
    assert settings.table_transforms == ITEMS_TRANSFORM_REGISTRY


def test_locked_transform_hooks_mixin_locks_transforms_and_output_schemas_off_cli(
    test_defaults: dict[str, Any],
) -> None:
    """LockedTransformHooksMixin removes transforms_module and output_schemas_module from CLI while keeping preprocessors_module."""

    class LockedExtractSettings(LockedTransformHooksMixin, JsonlExtractSettings, cli_prog_name="locked_extract"):
        pass

    assert "transforms_module" not in LockedExtractSettings.model_fields
    assert "output_schemas_module" not in LockedExtractSettings.model_fields
    assert "preprocessors_module" in LockedExtractSettings.model_fields

    settings = LockedExtractSettings(**test_defaults, dataset_name="ds", table_name="items")
    assert settings.transforms_module is None
    assert settings.output_schemas_module is None

    argv = [*settings_to_argv(settings), "--transforms-module", "some.mod"]
    with pytest.raises(SettingsError, match="--transforms-module"):
        CliApp.run(LockedExtractSettings, cli_args=argv)


@pytest.mark.parametrize(
    (
        "use_pyarrow",
        "transformed_tables",
        "explicit_schemas",
        "none_default_tables",
        "expected_built",
        "expected_registry",
    ),
    [
        pytest.param(False, (), {}, (), [], None, id="use-pyarrow-false"),
        pytest.param(
            True,
            (),
            {},
            (),
            ["alpha", "beta"],
            {"alpha": ITEMS_SCHEMA, "beta": ITEMS_SCHEMA},
            id="all-defaults",
        ),
        pytest.param(
            True,
            ("alpha",),
            {},
            (),
            ["beta"],
            {"beta": ITEMS_SCHEMA},
            id="skips-transformed-without-explicit-schema",
        ),
        pytest.param(
            True,
            ("alpha",),
            {"alpha_out": SOURCED_ITEMS_SCHEMA},
            (),
            ["beta"],
            {"alpha_out": SOURCED_ITEMS_SCHEMA, "beta": ITEMS_SCHEMA},
            id="merges-explicit-fanout-and-untransformed-default",
        ),
        pytest.param(
            True,
            (),
            {"alpha": OVERRIDE_SCHEMA},
            (),
            ["beta"],
            {"alpha": OVERRIDE_SCHEMA, "beta": ITEMS_SCHEMA},
            id="explicit-source-table-override-skips-default-builder",
        ),
        pytest.param(
            True,
            (),
            {},
            ("alpha",),
            ["alpha", "beta"],
            {"beta": ITEMS_SCHEMA},
            id="skips-none-default-schema",
        ),
        pytest.param(True, ("alpha", "beta"), {}, (), [], None, id="all-transformed-unschematized"),
    ],
)
def test_reconcile_multi_table_schema_map_reconciles_defaults_and_overrides(
    use_pyarrow: bool,
    transformed_tables: tuple[str, ...],
    explicit_schemas: dict[str, pa.Schema],
    none_default_tables: tuple[str, ...],
    expected_built: list[str],
    expected_registry: dict[str, pa.Schema] | None,
) -> None:
    """reconcile_multi_table_schema_map builds defaults only for untransformed unmapped tables and merges explicit schemas."""
    built: list[str] = []

    def _build_default(table_name: str) -> pa.Schema | None:
        built.append(table_name)
        return None if table_name in none_default_tables else ITEMS_SCHEMA

    transforms = (
        TransformRegistry(registry=dict.fromkeys(transformed_tables, identity_items_transform))
        if transformed_tables
        else None
    )
    out_schemas = ArrowSchemaRegistry(registry=explicit_schemas) if explicit_schemas else None

    result = reconcile_multi_table_schema_map(
        ["alpha", "beta"],
        _build_default,
        use_pyarrow=use_pyarrow,
        table_transforms=transforms,
        output_schemas=out_schemas,
    )

    assert built == expected_built
    expected = ArrowSchemaRegistry(registry=expected_registry) if expected_registry is not None else None
    assert result == expected


@pytest.mark.parametrize(
    ("use_multi_table", "loader_file_format", "expected_keys"),
    [
        pytest.param(False, "parquet", {"custom"}, id="no-table-name-parquet"),
        pytest.param(False, "jsonl", None, id="no-table-name-jsonl"),
        pytest.param(True, "parquet", {"custom", "other"}, id="multi-table-parquet"),
        pytest.param(True, "jsonl", None, id="multi-table-jsonl"),
    ],
)
def test_transform_settings_mixin_multi_table_and_no_table_name(
    monkeypatch: pytest.MonkeyPatch,
    use_multi_table: bool,
    loader_file_format: str,
    expected_keys: set[str] | None,
) -> None:
    """TransformSettingsMixin handles multi-table default schema reconciliation and subclasses without table_name."""
    items_schema = ITEMS_SCHEMA
    other_schema = pa.schema([pa.field("other_id", pa.string())])
    mod_name = register_temp_module(
        monkeypatch,
        "_test_settings_mixin_multi_and_none",
        TABLE_TRANSFORMS={"items": identity_items_transform},
        OUTPUT_SCHEMAS={"custom": items_schema},
    )

    class _NoTableNameSettings(TransformSettingsMixin, BaseModel):
        loader_file_format: str = "parquet"

    class _MultiTableSettings(_NoTableNameSettings):
        def _resolve_settings_schema_map(self, default_pyarrow_schema: pa.Schema | None = None) -> None:
            del default_pyarrow_schema
            self._resolve_multi_table_schema_map({"items": items_schema, "other": other_schema})

    if use_multi_table:
        settings: TransformSettingsMixin = _MultiTableSettings(
            loader_file_format=loader_file_format,
            transforms_module=mod_name,
            output_schemas_module=mod_name,
        )
    else:
        settings = _NoTableNameSettings(
            loader_file_format=loader_file_format,
            output_schemas_module=mod_name,
        )

    if expected_keys is None:
        assert settings.schema_map is None
    else:
        expected_registry = {"custom": items_schema}
        if "other" in expected_keys:
            expected_registry["other"] = other_schema
        assert settings.schema_map == ArrowSchemaRegistry(registry=expected_registry)


def test_format_pyarrow_conversion_errors_formats_all_entries() -> None:
    """format_pyarrow_conversion_errors formats table errors under a uniform header."""
    msg = format_pyarrow_conversion_errors({"alpha": "bad type", "beta": ValueError("invalid")}, "XSV schemas")
    assert msg == (
        "The following errors were found when converting XSV schemas to PyArrow:\nalpha: bad type\nbeta: invalid\n"
    )


class _RefError(Exception):
    pass


class _DialectError(Exception):
    pass


class _SchemaError(Exception):
    pass


@pytest.mark.parametrize(
    ("exc", "include_invalid_schema_cls", "expected_cls"),
    [
        pytest.param(DereferencingError("missing ref"), True, _RefError, id="dereferencing-error"),
        pytest.param(ValueError(MISSING_SCHEMA_KEYWORD_MSG), True, _DialectError, id="missing-dialect"),
        pytest.param(
            ValueError(f"{UNSUPPORTED_DRAFT_MSG_PREFIX} draft-07"), True, _DialectError, id="unsupported-draft"
        ),
        pytest.param(SchemaError("bad keyword"), True, _SchemaError, id="schema-error-mapped"),
        pytest.param(SchemaError("bad keyword"), False, None, id="schema-error-unmapped"),
        pytest.param(ValueError("unrelated"), True, None, id="unrelated-error"),
    ],
)
def test_classify_common_jsonschema_error_cases(
    exc: Exception,
    include_invalid_schema_cls: bool,
    expected_cls: type[Exception] | None,
) -> None:
    """classify_common_jsonschema_error maps shared JSON Schema causes or returns None."""
    result = classify_common_jsonschema_error(
        exc,
        "formatted",
        unresolvable_ref_cls=_RefError,
        unsupported_dialect_cls=_DialectError,
        invalid_schema_cls=_SchemaError if include_invalid_schema_cls else None,
    )
    if expected_cls is None:
        assert result is None
    else:
        assert isinstance(result, expected_cls)
        assert str(result) == "formatted"


@pytest.mark.parametrize(
    "mixin_first",
    [
        pytest.param(False, id="settings-first"),
        pytest.param(True, id="mixin-first"),
    ],
)
def test_transform_settings_mixin_pass_preserves_parent_settings_model_config(
    test_defaults: dict[str, Any],
    mixin_first: bool,
) -> None:
    """TransformSettingsMixin preserves parent settings model_config regardless of inheritance order."""
    bases = (TransformSettingsMixin, XmlIngestSettings) if mixin_first else (XmlIngestSettings, TransformSettingsMixin)
    sub_cls = type("DynamicXmlTransformSettings", bases, {}, cli_prog_name="test_xml_prog")

    assert sub_cls.model_config.get("cli_kebab_case") is True
    assert sub_cls.model_config.get("cli_exit_on_error") is False
    assert sub_cls.model_config.get("env_prefix") == "CDL_"
    assert sub_cls.model_config.get("cli_prog_name") == "test_xml_prog"
    assert (
        sub_cls.model_config.get("cli_shortcuts")
        == default_settings_with_shortcuts(cli_shortcuts=XML_CLI_SHORTCUTS)["cli_shortcuts"]
    )

    base = sub_cls(**test_defaults, dataset_name="xml_ds")
    parsed = CliApp.run(sub_cls, cli_args=[*settings_to_argv(base, exclude=["file_glob"]), "-g", "*.xml.gz"])
    assert parsed.file_glob == "*.xml.gz"
