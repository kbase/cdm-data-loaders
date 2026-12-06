"""Unit and synchronization tests for ``cdm_data_loaders.cli.generate_xsv_config_schema``."""

import json
import runpy
import sys
from enum import Enum
from pathlib import Path
from typing import Any

import jsonschema.exceptions
import pytest
from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict

import cdm_data_loaders.cli.generate_xsv_config_schema as generate_schema_module
from cdm_data_loaders.cli.generate_xsv_config_schema import (
    SCHEMA_PATH,
    XsvConfigSchemaCliSettings,
    build_xsv_config_json_schema,
    build_xsv_meta_schema,
    cli,
    generate_xsv_config_schema,
    render_xsv_meta_schema,
)
from cdm_data_loaders.core.pipeline_catalog import resolve_pipeline
from cdm_data_loaders.validation.jsonschema.metaschema import (
    CUSTOM_META_SCHEMA_URI,
    DRAFT_2020_12_SCHEMA_URI,
    XSV_CONFIG_KEYWORD,
    get_xsv_config_schema,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import QuoteStyle, XsvConfig


def test_xsv_config_schema_in_sync_with_xsv_config_class() -> None:
    """Committed schema.json matches XsvConfig and validates minimal and full XsvConfig payloads."""
    assert SCHEMA_PATH.read_text(encoding="utf-8") == render_xsv_meta_schema()
    assert cli.run(cli_args=["--check"]) is None

    xsv_config_schema = dict(get_xsv_config_schema())
    assert xsv_config_schema == build_xsv_config_json_schema(XsvConfig)

    expected_keys = tuple(field_info.alias or name for name, field_info in XsvConfig.model_fields.items())
    assert tuple(key for key in xsv_config_schema["properties"] if key != "$ref") == expected_keys
    assert xsv_config_schema["anyOf"] == [{"required": ["x-headers", "x-has-header-line"]}, {"required": ["$ref"]}]
    assert xsv_config_schema["additionalProperties"] is False
    assert xsv_config_schema["description"] == XsvConfig.__doc__
    assert xsv_config_schema["properties"]["$ref"] == {"type": "string", "minLength": 1}

    for name, field_info in XsvConfig.model_fields.items():
        prop_key = field_info.alias or name
        prop_schema = xsv_config_schema["properties"][prop_key]
        assert prop_schema["description"] == field_info.description
        if not field_info.is_required():
            expected_default = field_info.default.value if isinstance(field_info.default, Enum) else field_info.default
            assert prop_schema["default"] == expected_default

    validator = Draft202012Validator(xsv_config_schema)
    validator.validate({"$ref": "shared.schema.json#/$defs/x-xsv-config"})
    validator.validate({"$ref": "shared.schema.json#/$defs/x-xsv-config", "x-headers": ["col_a"]})
    minimal_payload = XsvConfig(headers=["col_a"], has_header_line=True).model_dump(by_alias=True)
    full_payload = XsvConfig(
        headers=["col_a"],
        has_header_line=False,
        delimiter="\t",
        comment_char="#",
        quote="'",
        escape="\\",
        quote_policy=QuoteStyle.all,
        null_regex="^NA$",
        null_cols=["col_a"],
    ).model_dump(by_alias=True)
    validator.validate(minimal_payload)
    validator.validate(full_payload)


class _ExplicitTitleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", title="ExplicitTitle")
    value: str


class _GeneratedTitleConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", model_title_generator=lambda cls: f"{cls.__name__}Custom")
    value: str


class _NullableEnumConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    style: QuoteStyle | None = None


@pytest.mark.parametrize(
    ("model_cls", "expected_title", "check_nullable_enum"),
    [
        pytest.param(_ExplicitTitleConfig, "ExplicitTitle", False, id="explicit-model-title"),
        pytest.param(_GeneratedTitleConfig, "_GeneratedTitleConfigCustom", False, id="generated-model-title"),
        pytest.param(_NullableEnumConfig, None, True, id="nullable-enum-dereferenced"),
    ],
)
def test_build_xsv_config_json_schema_model_variants(
    model_cls: type[BaseModel],
    expected_title: str | None,
    check_nullable_enum: bool,
) -> None:
    """build_xsv_config_json_schema preserves explicit model titles and dereferences nullable enums."""
    schema = build_xsv_config_json_schema(model_cls)
    assert "$defs" not in schema
    assert schema.get("title") == expected_title
    assert schema["properties"]["$ref"] == {"type": "string", "minLength": 1}
    if check_nullable_enum:
        style_schema = schema["properties"]["style"]
        assert "anyOf" in style_schema
        enum_branch = next(branch for branch in style_schema["anyOf"] if "enum" in branch)
        assert "title" not in enum_branch
        assert enum_branch["enum"] == [member.value for member in QuoteStyle]


@pytest.mark.parametrize(
    ("base_meta_schema", "expected_extra_prop"),
    [
        pytest.param(None, None, id="default-envelope"),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "$id": CUSTOM_META_SCHEMA_URI,
                "properties": {"x-extra": {"type": "string"}},
            },
            "x-extra",
            id="preserves-existing-properties",
        ),
    ],
)
def test_build_xsv_meta_schema_envelope_variants(
    base_meta_schema: dict[str, Any] | None,
    expected_extra_prop: str | None,
) -> None:
    """build_xsv_meta_schema builds a fresh envelope or updates an existing metaschema mapping."""
    result = build_xsv_meta_schema(base_meta_schema)
    assert result["$id"] == CUSTOM_META_SCHEMA_URI
    assert XSV_CONFIG_KEYWORD in result["properties"]
    if expected_extra_prop is not None:
        assert result["properties"][expected_extra_prop] == {"type": "string"}


@pytest.mark.parametrize(
    ("bad_meta_schema", "error_cls", "match"),
    [
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "properties": ["bad"]},
            TypeError,
            "must be a mapping",
            id="non-mapping-properties",
        ),
        pytest.param(
            {"type": "object"},
            ValueError,
            r"missing the \$schema keyword",
            id="missing-schema-keyword",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "type": "not-a-type"},
            jsonschema.exceptions.SchemaError,
            "not-a-type",
            id="invalid-metaschema-keyword",
        ),
    ],
)
def test_build_xsv_meta_schema_fail_invalid_base(
    bad_meta_schema: dict[str, Any],
    error_cls: type[Exception],
    match: str,
) -> None:
    """build_xsv_meta_schema rejects non-mapping properties, missing $schema, and invalid schemas."""
    with pytest.raises(error_cls, match=match):
        build_xsv_meta_schema(bad_meta_schema)


@pytest.mark.parametrize(
    "exists",
    [
        pytest.param(False, id="missing-file-uses-default-envelope"),
        pytest.param(True, id="existing-file-preserves-envelope"),
    ],
)
def test_render_xsv_meta_schema_missing_and_existing_paths(tmp_path: Path, exists: bool) -> None:
    """render_xsv_meta_schema outputs valid JSON text for missing and existing target paths."""
    target = tmp_path / "schema.json"
    if exists:
        target.write_text(
            json.dumps({"$schema": DRAFT_2020_12_SCHEMA_URI, "$id": CUSTOM_META_SCHEMA_URI}),
            encoding="utf-8",
        )
    rendered = render_xsv_meta_schema(target)
    assert rendered.endswith("\n")
    parsed = json.loads(rendered)
    assert parsed["properties"][XSV_CONFIG_KEYWORD] == build_xsv_config_json_schema(XsvConfig)


def test_render_xsv_meta_schema_fail_non_object_file(tmp_path: Path) -> None:
    """render_xsv_meta_schema raises TypeError when the existing schema file is not a JSON object."""
    target = tmp_path / "schema.json"
    target.write_text("[1, 2, 3]\n", encoding="utf-8")
    with pytest.raises(TypeError, match="JSON object"):
        render_xsv_meta_schema(target)


def test_cli_check_write_and_recheck_sequence(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registered CLI reports drift with --check, writes the target file, and passes subsequent --check."""
    spec = resolve_pipeline("generate_xsv_config_schema")
    assert spec.cli_callable is cli
    assert spec.settings_cls is XsvConfigSchemaCliSettings
    assert spec.pipeline_fn is generate_xsv_config_schema

    target = tmp_path / "xsv_config" / "schema.json"
    with pytest.raises(SystemExit) as exc_info:
        cli.run(cli_args=["--output", str(target), "--check"])
    assert exc_info.value.code == 1
    assert "stale:" in capsys.readouterr().err

    assert cli.run(cli_args=["-o", str(target)]) is None
    assert target.read_text(encoding="utf-8") == render_xsv_meta_schema(target)
    assert cli.run(cli_args=["--output", str(target), "--check"]) is None

    monkeypatch.setattr(sys, "argv", ["generate_xsv_config_schema", "--output", str(target), "--check"])
    assert generate_schema_module.__file__ is not None
    runpy.run_path(str(Path(generate_schema_module.__file__)), run_name="__main__")
