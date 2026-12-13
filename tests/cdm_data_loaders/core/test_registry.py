"""Unit tests for registry models and the load_registry_dict loader."""

import json
import sys
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final
from uuid import uuid4

import pyarrow as pa
import pytest
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ValidationError

from cdm_data_loaders.core.registry import (
    ArrowSchemaRegistry,
    ModelRegistry,
    RejectedFreezerMixin,
    SchemaRegistry,
    TableTransformFn,
    TransformContext,
    TransformRegistry,
    XsvSchemaRegistry,
    load_file_preprocessors,
    load_module_attr,
    load_python_module,
    load_registry_dict,
    load_xsv_schema_registry,
    split_module_attr_spec,
    validate_settings_registry,
)
from cdm_data_loaders.validation.jsonschema.metaschema import CUSTOM_META_SCHEMA_URI
from cdm_data_loaders.validation.jsonschema.models import RefCheckedSchema, ValidatedSchema, ValidatedXsvSchema
from tests.helpers.cli_assertions import register_temp_module

WIDGET_PA_SCHEMA: Final = pa.schema([pa.field("id", pa.string())])


def _identity_widget_transform(record: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Route a record to the widget table."""
    return {"widget": [record]}


@pytest.mark.parametrize(
    "registry_cls",
    [
        pytest.param(SchemaRegistry, id="schema-registry"),
        pytest.param(ModelRegistry, id="model-registry"),
        pytest.param(TransformRegistry, id="transform-registry"),
        pytest.param(ArrowSchemaRegistry, id="arrow-schema-registry"),
    ],
)
def test_registry_pass_copies_and_freezes_mapping(
    widget_schema: dict[str, Any],
    widget_model: type[BaseModel],
    registry_cls: type[RejectedFreezerMixin],
) -> None:
    """Every Registry class strips keys, copies the input dict, and freezes registry as a MappingProxyType."""
    raw_by_cls: dict[type[RejectedFreezerMixin], Any] = {
        SchemaRegistry: widget_schema,
        ModelRegistry: widget_model,
        TransformRegistry: _identity_widget_transform,
        ArrowSchemaRegistry: WIDGET_PA_SCHEMA,
    }
    expected_by_cls: dict[type[RejectedFreezerMixin], Any] = {
        SchemaRegistry: RefCheckedSchema(jsonschema=widget_schema),  # pyright: ignore[reportCallIssue]
        ModelRegistry: widget_model,
        TransformRegistry: _identity_widget_transform,
        ArrowSchemaRegistry: WIDGET_PA_SCHEMA,
    }
    raw_val = raw_by_cls[registry_cls]
    expected_val = expected_by_cls[registry_cls]

    source_map = {"  widget \n": raw_val}
    registry_obj = registry_cls(registry=source_map)  # pyright: ignore[reportCallIssue]
    source_map["other"] = raw_val

    assert isinstance(registry_obj.registry, MappingProxyType)  # pyright: ignore[reportAttributeAccessIssue]
    assert registry_obj.registry == {"widget": expected_val}  # pyright: ignore[reportAttributeAccessIssue]
    with pytest.raises(TypeError):
        registry_obj.registry["injected"] = expected_val  # type: ignore[index]
    assert "injected" not in registry_obj.registry  # pyright: ignore[reportAttributeAccessIssue]


@pytest.mark.parametrize(
    ("transform_map", "match"),
    [
        pytest.param("not_a_mapping", "Input should be a valid dictionary", id="not_a_mapping"),
        pytest.param({}, "Dictionary should have at least 1 item", id="empty_dict"),
        pytest.param({"": _identity_widget_transform}, "String should have at least 1 character", id="empty_key"),
        pytest.param(
            {"   ": _identity_widget_transform},
            "String should have at least 1 character",
            id="whitespace_key",
        ),
        pytest.param({123: _identity_widget_transform}, "Input should be a valid string", id="non_string_key"),
        pytest.param({"items": "not_a_callable"}, "Input should be callable", id="non_callable_value"),
    ],
)
def test_transform_registry_fail_invalid_transform_fn(
    transform_map: Any,  # noqa: ANN401
    match: str,
) -> None:
    """TransformRegistry validates registry structure, keys, and callable transform values."""
    with pytest.raises(ValidationError, match=match):
        TransformRegistry(registry=transform_map)


@pytest.mark.parametrize(
    ("schema_map", "match"),
    [
        pytest.param("not_a_mapping", "Input should be a valid dictionary", id="not_a_mapping"),
        pytest.param({}, "Dictionary should have at least 1 item", id="empty_dict"),
        pytest.param({"": pa.schema([])}, "String should have at least 1 character", id="empty_key"),
        pytest.param({"   ": pa.schema([])}, "String should have at least 1 character", id="whitespace_key"),
        pytest.param({123: pa.schema([])}, "Input should be a valid string", id="non_string_key"),
        pytest.param({"items": "not_a_schema"}, "Input should be an instance of Schema", id="non_schema_value"),
    ],
)
def test_arrow_schema_registry_fail_invalid_schema_map(
    schema_map: Any,  # noqa: ANN401
    match: str,
) -> None:
    """ArrowSchemaRegistry validates registry structure and types."""
    with pytest.raises(ValidationError, match=match):
        ArrowSchemaRegistry(registry=schema_map)


@pytest.mark.parametrize(
    ("attribute_present", "value", "exc_type", "match"),
    [
        pytest.param(
            False,
            None,
            TypeError,
            r"must be a dictionary, not NoneType",
            id="attribute_missing_entirely",
        ),
        pytest.param(True, {}, ValidationError, "Dictionary should have at least 1 item", id="empty_dict"),
        pytest.param(
            True,
            ["widget"],
            TypeError,
            r"must be a dictionary, not list",
            id="wrong_type_list_instead_of_dict",
        ),
        pytest.param(
            True,
            {"": BaseModel},
            ValidationError,
            "String should have at least 1 character",
            id="empty_key",
        ),
        pytest.param(
            True,
            {"   ": BaseModel},
            ValidationError,
            "String should have at least 1 character",
            id="whitespace_only_key",
        ),
        pytest.param(
            True,
            {"widget": "not_a_model"},
            ValidationError,
            "Input should be a subclass of BaseModel",
            id="non_model_value",
        ),
    ],
)
def test_load_registry_dict_fail_invalid_entity_models_registry(
    monkeypatch: pytest.MonkeyPatch,
    attribute_present: bool,
    value: object,
    exc_type: type[Exception],
    match: str,
) -> None:
    """load_registry_dict raises TypeError or ValidationError for a missing, empty, or invalid ENTITY_MODELS."""
    attrs = {"ENTITY_MODELS": value} if attribute_present else {}
    module_name = register_temp_module(monkeypatch, f"_test_invalid_registry_{id(value)}", **attrs)
    with pytest.raises(exc_type, match=match):
        load_registry_dict(module_name, "ENTITY_MODELS")


@pytest.mark.parametrize(
    "attribute_name",
    ["ENTITY_SCHEMAS", "ENTITY_MODELS", "TABLE_TRANSFORMS", "OUTPUT_SCHEMAS"],
    ids=["entity-schemas", "entity-models", "table-transforms", "output-schemas"],
)
def test_load_registry_dict_pass_returns_mapping(
    monkeypatch: pytest.MonkeyPatch,
    widget_schema: dict[str, Any],
    widget_model: type[BaseModel],
    attribute_name: str,
) -> None:
    """load_registry_dict returns the corresponding registry model with stripped keys from the imported module."""
    pa_schema = pa.schema([pa.field("id", pa.string())])
    raw_by_attr: dict[str, dict[str, Any]] = {
        "ENTITY_SCHEMAS": {"  widget  ": widget_schema},
        "ENTITY_MODELS": {"  widget \n": widget_model},
        "TABLE_TRANSFORMS": {"  widget  ": _identity_widget_transform},
        "OUTPUT_SCHEMAS": {"  widget  ": pa_schema},
    }
    expected_by_attr = {
        "ENTITY_SCHEMAS": SchemaRegistry(registry={"widget": ValidatedSchema(jsonschema=widget_schema)}),  # pyright: ignore[reportArgumentType]
        "ENTITY_MODELS": ModelRegistry(registry={"widget": widget_model}),
        "TABLE_TRANSFORMS": TransformRegistry(registry={"widget": _identity_widget_transform}),
        "OUTPUT_SCHEMAS": ArrowSchemaRegistry(registry={"widget": pa_schema}),
    }
    mod_name = register_temp_module(
        monkeypatch,
        name=f"_test_load_registry_dict_{attribute_name.lower()}",
        **{attribute_name: raw_by_attr[attribute_name]},
    )
    assert load_registry_dict(mod_name, attribute_name) == expected_by_attr[attribute_name]


@pytest.mark.parametrize(
    "attribute_name",
    ["ENTITY_SCHEMAS", "ENTITY_MODELS", "TABLE_TRANSFORMS", "OUTPUT_SCHEMAS"],
    ids=["entity-schemas", "entity-models", "table-transforms", "output-schemas"],
)
def test_load_registry_dict_fail_unsupported_attribute(
    monkeypatch: pytest.MonkeyPatch,
    widget_schema: dict[str, Any],
    widget_model: type[BaseModel],
    attribute_name: str,
) -> None:
    """load_registry_dict raises ValueError when attribute_name is not a supported registry attribute."""
    val_by_attr: dict[str, Any] = {
        "ENTITY_SCHEMAS": widget_schema,
        "ENTITY_MODELS": widget_model,
        "TABLE_TRANSFORMS": _identity_widget_transform,
        "OUTPUT_SCHEMAS": pa.schema([pa.field("id", pa.string())]),
    }
    registry_dict = {"widget": val_by_attr[attribute_name]}
    module_name = register_temp_module(
        monkeypatch,
        name=f"_test_load_registry_dict_unsupported_{attribute_name.lower()}",
        **{attribute_name: registry_dict, "CUSTOM_REG": registry_dict},
    )
    with pytest.raises(ValueError, match=r"^Unsupported registry attribute: CUSTOM_REG$"):
        load_registry_dict(module_name, "CUSTOM_REG")


@pytest.mark.parametrize(
    ("attribute_name", "cls_name"),
    [
        pytest.param("ENTITY_SCHEMAS", "SchemaRegistry", id="entity-schemas"),
        pytest.param("ENTITY_MODELS", "ModelRegistry", id="entity-models"),
        pytest.param("TABLE_TRANSFORMS", "TransformRegistry", id="table-transforms"),
        pytest.param("OUTPUT_SCHEMAS", "ArrowSchemaRegistry", id="output-schemas"),
    ],
)
@pytest.mark.parametrize(
    "table_name",
    [
        pytest.param("_rejected", id="exact"),
        pytest.param("  \t_rejected", id="leading-whitespace"),
        pytest.param("_rejected \n", id="trailing-whitespace"),
        pytest.param("\n\n _rejected  ", id="both-whitespace"),
    ],
)
def test_load_registry_dict_fail_reserved_rejected_table_name(
    monkeypatch: pytest.MonkeyPatch,
    widget_schema: dict[str, Any],
    widget_model: type[BaseModel],
    attribute_name: str,
    cls_name: str,
    table_name: str,
) -> None:
    """load_registry_dict rejects the reserved _rejected table name and whitespace variants across all registry types."""
    val_by_attr: dict[str, Any] = {
        "ENTITY_SCHEMAS": widget_schema,
        "ENTITY_MODELS": widget_model,
        "TABLE_TRANSFORMS": _identity_widget_transform,
        "OUTPUT_SCHEMAS": pa.schema([pa.field("id", pa.string())]),
    }
    module_name = register_temp_module(
        monkeypatch,
        name=f"_test_load_registry_dict_rejected_{attribute_name.lower()}",
        **{attribute_name: {table_name: val_by_attr[attribute_name]}},
    )
    expected_msg = (
        f"{cls_name} cannot use reserved table name '_rejected'; '_rejected' is reserved for pipeline error records."
    )
    with pytest.raises(ValidationError, match=expected_msg):
        load_registry_dict(module_name, attribute_name)


def test_load_registry_dict_pass_entity_schemas(
    entity_schemas_factory: Callable[[object], str], widget_schema: dict[str, Any]
) -> None:
    """load_registry_dict returns a SchemaRegistry with stripped keys for valid schemas across supported drafts."""
    xsv_schema = {"$schema": CUSTOM_META_SCHEMA_URI, "type": "object"}
    registry = {
        "  widget ": widget_schema,
        "xsv": xsv_schema,
    }
    expected = SchemaRegistry(
        registry={
            "widget": RefCheckedSchema(jsonschema=widget_schema),  # pyright: ignore[reportCallIssue]
            "xsv": RefCheckedSchema(jsonschema=xsv_schema),  # pyright: ignore[reportCallIssue]
        }
    )

    assert load_registry_dict(entity_schemas_factory(registry), "ENTITY_SCHEMAS") == expected


@pytest.mark.parametrize(
    ("registry", "exc_type", "message"),
    [
        pytest.param(None, TypeError, r"must be a dictionary, not NoneType", id="none"),
        pytest.param({}, ValidationError, "Dictionary should have at least 1 item", id="empty"),
        pytest.param([], TypeError, r"must be a dictionary, not list", id="list"),
        pytest.param({"": {}}, ValidationError, "String should have at least 1 character", id="empty-table"),
        pytest.param({"   ": {}}, ValidationError, "String should have at least 1 character", id="whitespace-table"),
        pytest.param({1: {}}, ValidationError, "Input should be a valid string", id="non-string-table"),
        pytest.param({"widget": None}, ValidationError, "Input should be a valid dictionary", id="null-schema"),
        pytest.param({"widget": True}, ValidationError, "Input should be a valid dictionary", id="boolean-schema"),
        pytest.param({"widget": ["a", "b"]}, ValidationError, "Input should be a valid dictionary", id="list-schema"),
        pytest.param(
            {"widget": "not a schema"}, ValidationError, "Input should be a valid dictionary", id="string-schema"
        ),
        pytest.param({"widget": 42}, ValidationError, "Input should be a valid dictionary", id="int-schema"),
        pytest.param({"widget": {}}, ValidationError, r"missing the \$schema keyword", id="missing-draft"),
        pytest.param(
            {"widget": {"type": "object"}}, ValidationError, r"missing the \$schema keyword", id="object-missing-draft"
        ),
        pytest.param({"widget": {"$schema": None}}, ValidationError, r"missing the \$schema keyword", id="null-draft"),
        pytest.param({"widget": {"$schema": []}}, ValidationError, r"missing the \$schema keyword", id="list-draft"),
        pytest.param({"widget": {"$schema": 123}}, ValidationError, r"missing the \$schema keyword", id="int-draft"),
        pytest.param({"widget": {"$schema": True}}, ValidationError, r"missing the \$schema keyword", id="bool-draft"),
        pytest.param({"widget": {"$schema": {}}}, ValidationError, r"missing the \$schema keyword", id="dict-draft"),
        pytest.param({"widget": {"$schema": ""}}, ValidationError, "Unsupported JSON Schema draft", id="empty-draft"),
        pytest.param(
            {"widget": {"$schema": "not-a-uri"}},
            ValidationError,
            "Unsupported JSON Schema draft",
            id="invalid-uri-draft",
        ),
        pytest.param(
            {"widget": {"$schema": "https://example.invalid/schema"}},
            ValidationError,
            "Unsupported JSON Schema draft",
            id="unknown-draft",
        ),
        pytest.param(
            {"widget": {"$schema": "https://json-schema.org/draft/2099-12/schema"}},
            ValidationError,
            "Unsupported JSON Schema draft",
            id="future-unsupported-draft",
        ),
    ],
)
def test_load_registry_dict_fail_invalid_entity_schemas_registry(
    entity_schemas_factory: Callable[[object], str],
    registry: object,
    exc_type: type[Exception],
    message: str,
) -> None:
    """load_registry_dict raises TypeError or ValidationError for malformed ENTITY_SCHEMAS and unsupported drafts."""
    with pytest.raises(exc_type, match=message):
        load_registry_dict(entity_schemas_factory(registry), "ENTITY_SCHEMAS")


@pytest.mark.parametrize(
    "attribute_name",
    ["ENTITY_SCHEMAS", "ENTITY_MODELS", "TABLE_TRANSFORMS", "OUTPUT_SCHEMAS"],
    ids=["entity-schemas", "entity-models", "table-transforms", "output-schemas"],
)
def test_load_registry_dict_fail_missing_registry(
    monkeypatch: pytest.MonkeyPatch,
    attribute_name: str,
) -> None:
    """load_registry_dict raises TypeError when the module lacks the requested registry dictionary attribute."""
    module_name = register_temp_module(monkeypatch, "_test_missing_registry")
    with pytest.raises(TypeError, match=rf"{module_name}\.{attribute_name} must be a dictionary, not NoneType"):
        load_registry_dict(module_name, attribute_name)


@pytest.mark.parametrize(
    "attribute_name",
    ["ENTITY_SCHEMAS", "ENTITY_MODELS", "TABLE_TRANSFORMS", "OUTPUT_SCHEMAS"],
    ids=["entity-schemas", "entity-models", "table-transforms", "output-schemas"],
)
def test_load_registry_dict_fail_missing_module(attribute_name: str) -> None:
    """load_registry_dict raises ModuleNotFoundError for a nonexistent module across all registry attributes."""
    with pytest.raises(ModuleNotFoundError):
        load_registry_dict(f"_missing_registry_{uuid4().hex}", attribute_name)


def test_load_registry_dict_fail_invalid_entity_schema(
    entity_schemas_factory: Callable[[object], str], widget_schema: dict[str, Any]
) -> None:
    """load_registry_dict raises SchemaError when an ENTITY_SCHEMAS entry fails JSON Schema meta-validation."""
    module_name = entity_schemas_factory(
        {"first": {**widget_schema, "type": "invalid"}, "second": {**widget_schema, "required": 7}}
    )
    with pytest.raises(SchemaError, match="'invalid' is not valid under any of the given schemas"):
        load_registry_dict(module_name, "ENTITY_SCHEMAS")


@pytest.mark.parametrize(
    ("attribute_present", "table_transforms", "exc_type", "match"),
    [
        pytest.param(
            False,
            None,
            TypeError,
            r"_test_invalid_transforms_mod_[0-9a-f]+\.TABLE_TRANSFORMS must be a dictionary, not NoneType",
            id="attribute_missing",
        ),
        pytest.param(True, {}, ValidationError, "Dictionary should have at least 1 item", id="empty_dict"),
        pytest.param(
            True,
            {"   ": _identity_widget_transform},
            ValidationError,
            "String should have at least 1 character",
            id="whitespace_key",
        ),
        pytest.param(
            True,
            {"items": "not_a_transform"},
            ValidationError,
            "Input should be callable",
            id="non_callable_value",
        ),
    ],
)
def test_load_registry_dict_fail_invalid_table_transforms(
    monkeypatch: pytest.MonkeyPatch,
    attribute_present: bool,
    table_transforms: object,
    exc_type: type[Exception],
    match: str,
) -> None:
    """load_registry_dict raises TypeError or ValidationError for missing, empty, or invalid TABLE_TRANSFORMS."""
    attrs = {"TABLE_TRANSFORMS": table_transforms} if attribute_present else {}
    mod_name = register_temp_module(monkeypatch, "_test_invalid_transforms_mod", **attrs)
    with pytest.raises(exc_type, match=match):
        load_registry_dict(mod_name, "TABLE_TRANSFORMS")


@pytest.mark.parametrize(
    ("attribute_present", "output_schemas", "exc_type", "match"),
    [
        pytest.param(
            False,
            None,
            TypeError,
            r"_test_invalid_output_schemas_mod_[0-9a-f]+\.OUTPUT_SCHEMAS must be a dictionary, not NoneType",
            id="attribute_missing",
        ),
        pytest.param(True, {}, ValidationError, "Dictionary should have at least 1 item", id="empty_dict"),
        pytest.param(
            True,
            {"   ": WIDGET_PA_SCHEMA},
            ValidationError,
            "String should have at least 1 character",
            id="whitespace_key",
        ),
        pytest.param(
            True,
            {"items": "not_a_schema"},
            ValidationError,
            "Input should be an instance of Schema",
            id="non_schema_value",
        ),
    ],
)
def test_load_registry_dict_fail_invalid_output_schemas(
    monkeypatch: pytest.MonkeyPatch,
    attribute_present: bool,
    output_schemas: object,
    exc_type: type[Exception],
    match: str,
) -> None:
    """load_registry_dict raises TypeError or ValidationError for missing, empty, or invalid OUTPUT_SCHEMAS."""
    attrs = {"OUTPUT_SCHEMAS": output_schemas} if attribute_present else {}
    mod_name = register_temp_module(monkeypatch, "_test_invalid_output_schemas_mod", **attrs)
    with pytest.raises(exc_type, match=match):
        load_registry_dict(mod_name, "OUTPUT_SCHEMAS")


def _arrow_widget_transform(table: pa.Table, ctx: TransformContext) -> dict[str, pa.Table]:
    """Route an Arrow batch to a source-prefixed widget table."""
    return {f"raw_{ctx.table_name}": table}


@pytest.mark.parametrize(
    ("source_file", "expected_file_name"),
    [
        pytest.param("nested/sub/HUMAN_idmapping.dat.gz", "HUMAN_idmapping.dat.gz", id="nested_path"),
        pytest.param("plain.tsv", "plain.tsv", id="basename_only"),
        pytest.param(None, None, id="none_source_file"),
        pytest.param("", None, id="empty_source_file"),
    ],
)
def test_transform_context_for_source_derives_file_name(
    source_file: str | None,
    expected_file_name: str | None,
) -> None:
    """TransformContext.for_source derives file_name from source_file when non-empty."""
    ctx = TransformContext.for_source("id_mapping", source_file)
    assert ctx == TransformContext(table_name="id_mapping", source_file=source_file, file_name=expected_file_name)


@pytest.mark.parametrize(
    ("table_key", "expected"),
    [
        pytest.param("single", (_identity_widget_transform,), id="single-callable"),
        pytest.param("chained", (_arrow_widget_transform, _identity_widget_transform), id="chained-sequence"),
        pytest.param("missing", (), id="missing-table"),
    ],
)
def test_transform_registry_supports_callable_sequences_and_get_tuple(
    table_key: str,
    expected: tuple[TableTransformFn, ...],
) -> None:
    """TransformRegistry coerces sequences of transforms to tuples and exposes ordered callables via get_tuple."""
    reg = TransformRegistry(
        registry={
            "single": _identity_widget_transform,
            "chained": [_arrow_widget_transform, _identity_widget_transform],
        }
    )
    assert reg.registry["single"] is _identity_widget_transform
    assert reg.registry["chained"] == (_arrow_widget_transform, _identity_widget_transform)
    assert reg.get_tuple(table_key) == expected


def test_load_registry_dict_pass_chained_table_transforms(monkeypatch: pytest.MonkeyPatch) -> None:
    """load_registry_dict loads chained transform sequences from TABLE_TRANSFORMS as ordered tuples."""
    mod_name = register_temp_module(
        monkeypatch,
        "_test_chained_table_transforms_mod",
        TABLE_TRANSFORMS={"widget": [_arrow_widget_transform, _identity_widget_transform]},
    )
    loaded = load_registry_dict(mod_name, "TABLE_TRANSFORMS")
    assert loaded.get_tuple("widget") == (_arrow_widget_transform, _identity_widget_transform)


@pytest.mark.parametrize(
    ("entry", "match"),
    [
        pytest.param([], "Tuple should have at least 1 item", id="empty_list"),
        pytest.param((), "Tuple should have at least 1 item", id="empty_tuple"),
        pytest.param([_identity_widget_transform, "bad"], "Input should be callable", id="non_callable_in_list"),
    ],
)
def test_transform_registry_fail_invalid_transform_sequence(entry: object, match: str) -> None:
    """TransformRegistry rejects empty transform sequences and sequences containing non-callables."""
    with pytest.raises(ValidationError, match=match):
        TransformRegistry(registry={"widget": entry})  # type: ignore[dict-item]


EXPECTED_SAMPLE_VALUE: Final[int] = 42


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        pytest.param("pkg.mod:ATTR", ("pkg.mod", "ATTR"), id="module-with-attr"),
        pytest.param("pkg.mod", ("pkg.mod", None), id="module-without-attr"),
        pytest.param("/opt/mod.py:MY_SCHEMA", ("/opt/mod.py", "MY_SCHEMA"), id="posix-file-with-attr"),
        pytest.param(r"C:\work\mod.py", (r"C:\work\mod.py", None), id="windows-drive-letter"),
        pytest.param(r"C:\work\mod.py:ATTR", (r"C:\work\mod.py", "ATTR"), id="windows-drive-with-attr"),
        pytest.param("http://example.com/a", ("http://example.com/a", None), id="slash-in-tail"),
    ],
)
def test_split_module_attr_spec(spec: str, expected: tuple[str, str | None]) -> None:
    """Split module or path specs into target and attribute while preserving drive letters."""
    assert split_module_attr_spec(spec) == expected


def test_load_python_module_from_file_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Load a Python module from a .py file path or Path object and control sys.modules registration."""
    mod_file = tmp_path / "dynamic_schema_mod.py"
    mod_file.write_text(
        f"from dataclasses import dataclass\n\n@dataclass\nclass SampleRecord:\n    val: int = {EXPECTED_SAMPLE_VALUE}\n",
        encoding="utf-8",
    )
    loaded = load_python_module(str(mod_file))
    assert loaded.SampleRecord().val == EXPECTED_SAMPLE_VALUE
    assert loaded.__name__ not in sys.modules

    loaded_from_path = load_python_module(mod_file)
    assert loaded_from_path.SampleRecord().val == EXPECTED_SAMPLE_VALUE
    assert loaded_from_path.__name__ not in sys.modules

    reg_name = f"_test_registered_mod_{uuid4().hex}"
    monkeypatch.delitem(sys.modules, reg_name, raising=False)
    registered = load_python_module(mod_file, module_name=reg_name, register_in_sys_modules=True)
    assert sys.modules.get(reg_name) is registered

    with pytest.raises(ValueError, match="Cannot load Python module from path"):
        load_python_module(tmp_path / "missing_dir")


def test_xsv_schema_registry_pass_coerces_dict_validated_schema_and_path(tmp_path: Path) -> None:
    """XsvSchemaRegistry coerces dict, ValidatedSchema, ValidatedXsvSchema, and Path entries with relative $ref."""
    defs_path = tmp_path / "defs.schema.json"
    defs_path.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$defs": {"id_col": {"type": "string"}},
            }
        ),
        encoding="utf-8",
    )
    file_schema_path = tmp_path / "by_path.schema.json"
    file_schema_path.write_text(
        json.dumps(
            {
                "$schema": CUSTOM_META_SCHEMA_URI,
                "type": "object",
                "properties": {"id": {"$ref": "defs.schema.json#/$defs/id_col"}},
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
            }
        ),
        encoding="utf-8",
    )
    raw_dict = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "x-xsv-config": {"x-has-header-line": True, "x-headers": ["name"]},
    }
    validated_base = ValidatedSchema(jsonschema=raw_dict)
    validated_xsv = ValidatedXsvSchema(jsonschema=raw_dict)  # pyright: ignore[reportCallIssue]

    reg = XsvSchemaRegistry(
        registry={
            "  from_dict  ": raw_dict,
            "from_validated": validated_base,
            "from_xsv": validated_xsv,
            "from_path": file_schema_path,
        }
    )

    assert isinstance(reg.registry, MappingProxyType)
    assert set(reg.registry) == {"from_dict", "from_validated", "from_xsv", "from_path"}
    assert reg.registry["from_dict"] == validated_xsv
    assert reg.registry["from_validated"] == validated_xsv
    assert reg.registry["from_xsv"] is validated_xsv
    assert reg.registry["from_path"].jsonschema["properties"]["id"] == {"type": "string"}


@pytest.mark.parametrize(
    ("registry_map", "match"),
    [
        pytest.param({}, "Dictionary should have at least 1 item", id="empty_dict"),
        pytest.param(
            {
                "_rejected": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "type": "object",
                    "properties": {"id": {"type": "string"}},
                    "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
                }
            },
            "cannot use reserved table name '_rejected'",
            id="reserved_rejected_key",
        ),
        pytest.param(
            {"missing_file": Path("/nonexistent/xsv/schema.json")},
            "Cannot read XSV schema file",
            id="missing_schema_path",
        ),
    ],
)
def test_xsv_schema_registry_fail_invalid_entries(registry_map: dict[str, Any], match: str) -> None:
    """XsvSchemaRegistry rejects empty mappings, _rejected keys, and unreadable Path entries."""
    with pytest.raises(ValidationError, match=match):
        XsvSchemaRegistry(registry=registry_map)


def test_load_xsv_schema_registry_pass_and_fail(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """load_xsv_schema_registry loads default or explicit attributes from modules or .py files and rejects non-dicts."""
    schema_dict = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"id": {"type": "integer"}},
        "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
    }
    mod_file = tmp_path / "xsv_reg.py"
    mod_file.write_text(
        f"ENTITY_SCHEMAS = {{'items': {schema_dict!r}}}\nCUSTOM_SCHEMAS = {{'other': {schema_dict!r}}}\n",
        encoding="utf-8",
    )

    loaded_default = load_xsv_schema_registry(str(mod_file))
    assert list(loaded_default.registry) == ["items"]
    loaded_custom = load_xsv_schema_registry(f"{mod_file}:CUSTOM_SCHEMAS")
    assert list(loaded_custom.registry) == ["other"]

    bad_mod = register_temp_module(monkeypatch, "_test_xsv_bad_reg", ENTITY_SCHEMAS=["not", "a", "dict"])
    with pytest.raises(TypeError, match="must be a dictionary"):
        load_xsv_schema_registry(bad_mod)


@pytest.mark.parametrize(
    ("spec_suffix", "default_attr", "require_present", "expected_attr", "expected_val"),
    [
        pytest.param("", "DEFAULT_VAL", False, "DEFAULT_VAL", {"a": 1}, id="default-attr"),
        pytest.param(":ALT_VAL", "DEFAULT_VAL", True, "ALT_VAL", {"b": 2}, id="explicit-attr"),
        pytest.param("", "MISSING_ATTR", False, "MISSING_ATTR", None, id="missing-optional"),
    ],
)
def test_load_module_attr_pass(
    tmp_path: Path,
    spec_suffix: str,
    default_attr: str,
    require_present: bool,
    expected_attr: str,
    expected_val: object,
) -> None:
    """load_module_attr resolves default or explicit attributes and allows absent attrs when optional."""
    mod_file = tmp_path / "attr_mod.py"
    mod_file.write_text("DEFAULT_VAL = {'a': 1}\nALT_VAL = {'b': 2}\n", encoding="utf-8")
    target, resolved_attr, val = load_module_attr(
        f"{mod_file}{spec_suffix}",
        default_attr,
        require_present=require_present,
    )
    assert target == str(mod_file)
    assert resolved_attr == expected_attr
    assert val == expected_val


def test_load_module_attr_fail_require_present_missing(tmp_path: Path) -> None:
    """load_module_attr raises ValueError when require_present is True and the attribute is missing."""
    mod_file = tmp_path / "missing_attr_mod.py"
    mod_file.write_text("OTHER = 1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="has no attribute 'REQUIRED_ATTR'"):
        load_module_attr(str(mod_file), "REQUIRED_ATTR", require_present=True)


@pytest.mark.parametrize(
    ("reg_attr", "valid_tables", "should_raise"),
    [
        pytest.param("missing_attr", {"items"}, False, id="absent-registry"),
        pytest.param("empty_reg", {"items"}, False, id="empty-registry"),
        pytest.param("populated", {"items", "extra"}, False, id="valid-keys"),
        pytest.param("populated", {"extra"}, True, id="unknown-key-raises"),
    ],
)
def test_validate_settings_registry_cases(
    reg_attr: str,
    valid_tables: set[str],
    should_raise: bool,
) -> None:
    """validate_settings_registry allows empty/absent registries and rejects unknown table keys."""

    class _StubReg:
        def __init__(self, registry: dict[str, object]) -> None:
            self.registry = registry

    class _StubSettings:
        empty_reg = _StubReg({})
        populated = _StubReg({"items": object()})

    settings = _StubSettings()
    if should_raise:
        with pytest.raises(ValueError, match="Unknown table names in custom_module: items"):
            validate_settings_registry(settings, reg_attr, valid_tables, "custom_module")
    else:
        validate_settings_registry(settings, reg_attr, valid_tables, "custom_module")


def test_load_file_preprocessors_rejects_bad_value(tmp_path: Path) -> None:
    """load_file_preprocessors raises TypeError when target attribute is a string or missing."""
    mod_file = tmp_path / "bad_prep.py"
    mod_file.write_text("FILE_PREPROCESSORS = 'not_a_seq'\n", encoding="utf-8")
    with pytest.raises(TypeError, match="must be a dictionary or a sequence of callables"):
        load_file_preprocessors(str(mod_file))
