"""Typed dlt emission and structured compatibility with the legacy converter."""

from dataclasses import replace
from decimal import Decimal
from typing import Any, Literal

import pytest
import yaml
from dlt.common.schema import Schema
from pydantic import ValidationError
from pyiceberg.schema import Schema as IcebergSchema
from pyiceberg.types import BinaryType, DecimalType, ListType, NestedField, TimestampType, TimestamptzType

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.ir import Field, NodeHints, SchemaDocument, TypedNode
from cdm_data_loaders.converters.emitters.dlt import DltEmitter
from cdm_data_loaders.converters.sources.dlt import DltReader
from cdm_data_loaders.converters.sources.iceberg import IcebergReader
from cdm_data_loaders.converters.sources.json_schema.permissive import JsonSchemaReader
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema
from tests.cdm_data_loaders.converters._helpers import base_object_schema


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"skip_nested_types": True},
        {"flatten_scalars": False},
        {"max_nesting": 1},
        {"write_disposition": "merge"},
    ],
    ids=["defaults", "skip-nested", "keep-scalar-arrays", "depth-one", "merge-root"],
)
def test_emit_pass_legacy_structure_and_dispatch(options: dict[str, Any]) -> None:
    """Dispatch, outer constraints, array nullability and depth match legacy output."""
    source = base_object_schema(
        description="root",
        required=["flag", "tags"],
        properties={
            "flag": False,
            "tags": {"type": "array", "items": {"type": "integer", "description": "ignored"}},
            "missing": {"type": "array"},
            "enum_first": {"enum": [1, 2], "oneOf": [{"type": "boolean"}]},
            "implicit_first": {"minimum": 1, "oneOf": [{"type": "boolean"}]},
            "outer_number": {"type": "string", "multipleOf": 0.01, "oneOf": [{"type": "number"}]},
            "outer_format": {"format": "date", "oneOf": [{"type": "string", "format": "binary"}]},
            "outer_object": {
                "type": "string",
                "properties": {"outer": {"type": "integer"}},
                "oneOf": [{"type": "object", "properties": {"inner": {"type": "boolean"}}}],
            },
            "deep": {
                "type": "object",
                "properties": {
                    "object": {"type": "object", "properties": {"leaf": {"type": "integer"}}},
                    "array": {
                        "type": "array",
                        "items": {"type": "object", "properties": {"leaf": {"type": "integer"}}},
                    },
                    "scalars": {"type": "array", "items": {"type": "boolean"}},
                },
            },
        },
    )
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))  # pyright: ignore[reportCallIssue]
    columns = {
        "flag": {"name": "flag", "data_type": "text", "nullable": False},
        "missing": {"name": "missing", "data_type": "json", "nullable": True},
        "enum_first": {"name": "enum_first", "data_type": "bigint", "nullable": True},
        "implicit_first": {"name": "implicit_first", "data_type": "double", "nullable": True},
        "outer_number": {"name": "outer_number", "data_type": "decimal", "nullable": True},
        "outer_format": {"name": "outer_format", "data_type": "date", "nullable": True},
    }
    tables = {
        "test_source": {
            "name": "test_source",
            "description": "root",
            "columns": columns,
            "write_disposition": options.get("write_disposition", "append"),
            "resource": "test_source",
        }
    }
    if options.get("skip_nested_types"):
        columns.update(
            {
                "tags": {"name": "tags", "data_type": "json", "nullable": False},
                "outer_object": {"name": "outer_object", "data_type": "json", "nullable": True},
                "deep": {"name": "deep", "data_type": "json", "nullable": True},
            }
        )
    else:
        child_columns = {
            "test_source__outer_object": {"outer": {"name": "outer", "data_type": "bigint", "nullable": True}},
            "test_source__deep": {},
            "test_source__deep__array": {"leaf": {"name": "leaf", "data_type": "bigint", "nullable": True}},
        }
        if options.get("max_nesting") == 1:
            child_columns["test_source__deep"]["object"] = {"name": "object", "data_type": "json", "nullable": True}
        else:
            child_columns["test_source__deep__object"] = {
                "leaf": {"name": "leaf", "data_type": "bigint", "nullable": True}
            }
        if options.get("flatten_scalars") is False:
            columns["tags"] = {"name": "tags", "data_type": "json", "nullable": False}
            child_columns["test_source__deep"]["scalars"] = {"name": "scalars", "data_type": "json", "nullable": True}
        else:
            child_columns["test_source__tags"] = {"value": {"name": "value", "data_type": "bigint", "nullable": True}}
            child_columns["test_source__deep__scalars"] = {
                "value": {"name": "value", "data_type": "bool", "nullable": True}
            }
        tables.update(
            {
                name: {"name": name, "parent": name.rsplit("__", 1)[0], "columns": values}
                for name, values in child_columns.items()
            }
        )
    assert DltEmitter(schema_name="test_source", **options).emit(document) == {
        "name": "test_source",
        "version": 1,
        "previous_hashes": [],
        "engine_version": 11,
        "tables": tables,
    }


def test_emit_pass_nested_tables_and_content_encoding() -> None:
    """Nested tables, scalar arrays, decimals and content encoding produce the exact stored schema."""
    source = base_object_schema(
        description="Nested records",
        required=["id", "nested"],
        properties={
            "id": {"type": "integer", "minimum": 0, "maximum": 100, "description": "identifier"},
            "nested": {
                "type": "object",
                "required": ["name"],
                "properties": {"name": {"type": "string"}},
            },
            "tags": {"type": "array", "items": {"type": ["string", "null"]}},
            "rows": {
                "type": "array",
                "items": {"type": "object", "properties": {"amount": {"type": "number", "multipleOf": 0.01}}},
            },
            "blob": {"type": "string", "contentEncoding": "base64"},
        },
    )
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))  # pyright: ignore[reportCallIssue]
    assert DltEmitter(schema_name="records", write_disposition="replace").emit(document) == {
        "name": "records",
        "version": 1,
        "previous_hashes": [],
        "engine_version": 11,
        "tables": {
            "records__nested": {
                "name": "records__nested",
                "columns": {"name": {"name": "name", "nullable": False, "data_type": "text"}},
                "parent": "records",
            },
            "records__tags": {
                "name": "records__tags",
                "columns": {"value": {"name": "value", "nullable": True, "data_type": "text"}},
                "parent": "records",
            },
            "records__rows": {
                "name": "records__rows",
                "columns": {"amount": {"name": "amount", "nullable": True, "data_type": "decimal"}},
                "parent": "records",
            },
            "records": {
                "name": "records",
                "columns": {
                    "id": {"name": "id", "nullable": False, "data_type": "bigint", "description": "identifier"},
                    "blob": {"name": "blob", "nullable": True, "data_type": "text"},
                },
                "write_disposition": "replace",
                "resource": "records",
                "description": "Nested records",
            },
        },
    }


def test_emit_pass_union_and_dynamic_object_fallbacks() -> None:
    """Unions, enums, boolean branches and dynamic objects produce the exact fallback schema."""
    source = base_object_schema(
        properties={
            "declared": {"type": "integer", "anyOf": [{"type": "string"}, {"type": "boolean"}]},
            "union": {"type": ["null", "number"]},
            "both": {"anyOf": [{"type": "number"}], "oneOf": [{"type": "boolean"}]},
            "enum": {"enum": [1, 2]},
            "unknown": {},
            "boolean_branch": {"anyOf": [False, {"type": "integer"}]},
            "dynamic": {
                "type": "object",
                "patternProperties": {"^a": {"type": "integer"}},
                "additionalProperties": {"type": "string"},
            },
        }
    )
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))  # pyright: ignore[reportCallIssue]
    assert DltEmitter(schema_name="facts").emit(document) == {
        "name": "facts",
        "version": 1,
        "previous_hashes": [],
        "engine_version": 11,
        "tables": {
            "facts__dynamic": {"name": "facts__dynamic", "columns": {}, "parent": "facts"},
            "facts": {
                "name": "facts",
                "columns": {
                    "declared": {"name": "declared", "nullable": True, "data_type": "text"},
                    "union": {"name": "union", "nullable": True, "data_type": "double"},
                    "both": {"name": "both", "nullable": True, "data_type": "bool"},
                    "enum": {"name": "enum", "nullable": True, "data_type": "bigint"},
                    "unknown": {"name": "unknown", "nullable": True, "data_type": "text"},
                    "boolean_branch": {"name": "boolean_branch", "nullable": True, "data_type": "text"},
                },
                "write_disposition": "append",
                "resource": "facts",
            },
        },
    }


@pytest.mark.parametrize(
    ("prop", "expected_type", "child"),
    [
        (True, "text", False),
        (False, "text", False),
        ({}, "text", False),
        ({"type": "null"}, "text", False),
        ({"type": "boolean"}, "bool", False),
        ({"type": "integer", "minimum": -5, "maximum": 100}, "bigint", False),
        ({"type": "number"}, "double", False),
        ({"type": "number", "multipleOf": 5}, "decimal", False),
        ({"type": "string"}, "text", False),
        ({"type": "string", "format": "date-time"}, "timestamp", False),
        ({"type": "string", "format": "datetime"}, "timestamp", False),
        ({"type": "string", "format": "timestamp"}, "timestamp", False),
        ({"type": "string", "format": "date"}, "date", False),
        ({"type": "string", "format": "time"}, "time", False),
        ({"type": "string", "format": "byte"}, "binary", False),
        ({"type": "string", "format": "binary"}, "binary", False),
        ({"type": "string", "format": "base64"}, "binary", False),
        ({"type": "string", "format": "uuid"}, "text", False),
        ({"type": ["null"]}, "text", False),
        ({"type": ["null", "integer"]}, "bigint", False),
        ({"type": ["string", "integer"], "oneOf": [{"type": "boolean"}]}, "text", False),
        ({"enum": []}, "text", False),
        ({"enum": [True, False]}, "bool", False),
        ({"enum": [1, 2]}, "bigint", False),
        ({"enum": [1, 2.5]}, "double", False),
        ({"enum": [1, "mixed"]}, "text", False),
        ({"enum": [None]}, "text", False),
        ({"pattern": "^x"}, "text", False),
        ({"minimum": 1}, "double", False),
        ({"anyOf": [{"type": "number", "multipleOf": 0.1}]}, "double", False),
        ({"type": "integer", "anyOf": [{"type": "string"}]}, "text", False),
        ({"oneOf": [{"type": "boolean"}], "anyOf": [{"type": "integer"}]}, "bool", False),
        ({"anyOf": [False, {"type": "integer"}]}, "text", False),
        ({"anyOf": [True, {"type": "integer"}]}, "text", False),
        ({"type": "object", "oneOf": [{"type": "integer"}]}, "bigint", False),
        ({"type": "array", "oneOf": [{"type": "integer"}]}, "bigint", False),
        ({"type": "array", "items": {}}, "json", False),
        ({"type": "array", "items": False}, "json", False),
        ({"type": "array", "prefixItems": [{"type": "boolean"}, {"type": "string"}]}, "bool", True),
        ({"type": "array", "items": {"type": "array", "items": {"type": "integer"}}}, "json", True),
        ({"type": "object", "additionalProperties": {"type": "integer"}}, None, True),
    ],
    ids=[
        "true-schema",
        "false-schema",
        "empty",
        "null",
        "boolean",
        "bounded-integer",
        "number",
        "integral-multiple",
        "string",
        "date-time",
        "datetime",
        "timestamp",
        "date",
        "time",
        "byte",
        "binary",
        "base64",
        "uuid",
        "null-union",
        "nullable-integer",
        "multi-union-before-combiner",
        "empty-enum",
        "boolean-enum",
        "integer-enum",
        "numeric-enum",
        "mixed-enum",
        "null-enum",
        "implicit-string",
        "implicit-number",
        "branch-constraints-ignored",
        "declared-before-anyof",
        "oneof-before-anyof",
        "false-branch",
        "true-branch",
        "object-overridden",
        "array-overridden",
        "empty-items",
        "false-items",
        "prefix-first",
        "nested-array",
        "dynamic-object",
    ],
)
@pytest.mark.parametrize("required", [False, True], ids=["optional", "required"])
def test_emit_pass_legacy_property_cases(
    prop: dict[str, Any] | bool, expected_type: str | None, child: bool, required: bool
) -> None:
    """Scalar, tuple, enum and combiner cases preserve legacy property semantics."""
    source = base_object_schema(properties={"col": prop}, required=["col"] if required else [])
    columns = {} if child else {"col": {"name": "col", "data_type": expected_type, "nullable": not required}}
    tables = {"records": {"name": "records", "columns": columns, "write_disposition": "append", "resource": "records"}}
    if child:
        tables["records__col"] = {
            "name": "records__col",
            "parent": "records",
            "columns": {"value": {"name": "value", "data_type": expected_type, "nullable": True}}
            if expected_type
            else {},
        }
    assert DltEmitter(schema_name="records").emit(JsonSchemaReader().read(DereferencedSchema(jsonschema=source))) == {  # pyright: ignore[reportCallIssue]
        "name": "records",
        "version": 1,
        "engine_version": 11,
        "previous_hashes": [],
        "tables": tables,
    }


def _native_forest_source() -> dict[str, Any]:
    """Build a multi-root native dlt stored schema fixture."""
    return {
        "name": "source",
        "version": 4,
        "previous_hashes": ["previous"],
        "engine_version": 11,
        "settings": {"schema_contract": "evolve"},
        "tables": {
            "root": {
                "name": "root",
                "description": "root rows",
                "write_disposition": "replace",
                "resource": "original_resource",
                "columns": {
                    "id": {"data_type": "bigint", "nullable": False, "precision": 32, "primary_key": True},
                    "amount": {"data_type": "decimal", "precision": 12, "scale": 3},
                    "when": {"data_type": "timestamp", "precision": 3, "timezone": False, "description": None},
                    "wei": {"data_type": "wei", "nullable": None},
                    "binary": {"data_type": "binary", "precision": 16},
                    "incomplete": {},
                    "explicit_null": {"data_type": None, "precision": None, "scale": None, "timezone": None},
                    "json": {"data_type": "json"},
                },
            },
            "rows": {"parent": "root", "description": None, "columns": {"label": {"data_type": "text"}}},
            "root__tags": {
                "parent": "root",
                "description": "tags",
                "columns": {"value": {"data_type": "text", "nullable": False, "description": "tag"}},
            },
            "other": {"columns": {}},
        },
    }


@pytest.mark.parametrize("mode", ["object", "array"], ids=["object-children", "array-children"])
@pytest.mark.parametrize(
    ("doc_key", "schema_name", "write_disposition"),
    [
        pytest.param("root", "source", None, id="root-round-trip"),
        pytest.param("other", "source", None, id="other-root-round-trip"),
        pytest.param("root", "renamed", "merge", id="renamed-merge-override"),
    ],
)
def test_emit_pass_native_forest_round_trip(
    mode: Literal["object", "array"],
    doc_key: str,
    schema_name: str,
    write_disposition: str | None,
) -> None:
    """Each native root retains scoped hints and explicit non-prefix child names."""
    source = _native_forest_source()
    documents = DltReader(child_table_mode=mode).read(source)
    emitted = DltEmitter(schema_name=schema_name, write_disposition=write_disposition).emit(documents[doc_key])
    if doc_key == "other":
        expected_tables = {"other": source["tables"]["other"]}
    else:
        expected_tables = {key: value for key, value in source["tables"].items() if key != "other"}
        if write_disposition is not None:
            expected_tables["root"] = {**expected_tables["root"], "write_disposition": write_disposition}
    assert emitted == {**source, "name": schema_name, "tables": expected_tables}


@pytest.mark.parametrize(
    ("schema_name", "wrap_embedded", "expected_tables"),
    [
        pytest.param(
            "source",
            False,
            {"root": {"columns": {"new": {"data_type": "bigint", "nullable": False}}}},
            id="edited-root",
        ),
        pytest.param(
            "fresh",
            True,
            {
                "fresh": {"name": "fresh", "columns": {}, "resource": "fresh", "write_disposition": "append"},
                "fresh__nested": {
                    "name": "fresh__nested",
                    "parent": "fresh",
                    "columns": {"new": {"name": "new", "data_type": "bigint", "nullable": False}},
                },
            },
            id="embedded-under-fresh-root",
        ),
    ],
)
def test_emit_pass_native_edits_use_nodes_not_raw_tables(
    schema_name: str,
    wrap_embedded: bool,
    expected_tables: dict[str, Any],
) -> None:
    """Removed fields and changed types cannot be resurrected from provenance."""
    document = DltReader().read({"root": {"columns": {"old": {"data_type": "text"}, "drop": {"data_type": "bool"}}}})[
        "root"
    ]
    original = document.root.properties[0]
    changed = replace(
        original, name="new", node=replace(original.node, type="integer", hints=NodeHints(), nullable=False)
    )
    edited = replace(document, root=replace(document.root, properties=(changed,)))
    target = (
        SchemaDocument(root=TypedNode("object", properties=(Field("nested", edited.root),)))
        if wrap_embedded
        else edited
    )
    assert DltEmitter(schema_name=schema_name).emit(target)["tables"] == expected_tables


def test_emit_pass_iceberg_logical_types() -> None:
    """Native Iceberg decimals, timestamps, binary and element nullability survive."""
    source = IcebergSchema(
        NestedField(1, "amount", DecimalType(12, 3), required=True, doc="amount"),
        NestedField(2, "when", TimestampType(), required=False),
        NestedField(3, "zoned", TimestamptzType(), required=True),
        NestedField(4, "binary", BinaryType(), required=True),
        NestedField(5, "amounts", ListType(6, DecimalType(8, 2), element_required=True), required=True),
    )
    stored = DltEmitter(schema_name="iceberg").emit(IcebergReader().read(source))
    assert stored["tables"]["iceberg"]["columns"] == {
        "amount": {
            "name": "amount",
            "data_type": "decimal",
            "nullable": False,
            "precision": 12,
            "scale": 3,
            "description": "amount",
        },
        "when": {
            "name": "when",
            "data_type": "timestamp",
            "nullable": True,
            "precision": 6,
            "timezone": False,
            "description": None,
        },
        "zoned": {
            "name": "zoned",
            "data_type": "timestamp",
            "nullable": False,
            "precision": 6,
            "timezone": True,
            "description": None,
        },
        "binary": {"name": "binary", "data_type": "binary", "nullable": False, "description": None},
    }
    assert stored["tables"]["iceberg__amounts"]["columns"] == {
        "value": {"name": "value", "data_type": "decimal", "nullable": False, "precision": 8, "scale": 2},
    }


def test_emit_pass_decimal_constraint_has_no_precision() -> None:
    """Exact JSON multipleOf selects decimal without manufacturing precision."""
    document = JsonSchemaReader().read(
        DereferencedSchema(
            jsonschema=base_object_schema(properties={"amount": {"type": "number", "multipleOf": Decimal("0.01")}})
        )  # pyright: ignore[reportCallIssue]
    )
    assert DltEmitter(schema_name="records").emit(document)["tables"]["records"]["columns"] == {
        "amount": {"name": "amount", "nullable": True, "data_type": "decimal"},
    }


def test_to_schema_pass_parents_first_and_yaml() -> None:
    """The actual dlt Schema accepts a deep graph and YAML preserves stored output."""
    source = base_object_schema(
        properties={
            "first": {
                "type": "object",
                "properties": {"second": {"type": "object", "properties": {"id": {"type": "integer"}}}},
            }
        }
    )
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))  # pyright: ignore[reportCallIssue]
    emitter = DltEmitter(schema_name="records")
    stored = emitter.emit(document)
    assert list(stored["tables"]) == ["records", "records__first", "records__first__second"]
    live = emitter.to_schema(document)
    assert isinstance(live, Schema)
    assert {name: live.tables[name] for name in stored["tables"]} == stored["tables"]
    assert yaml.safe_load(emitter.to_yaml(document)) == stored
    assert Schema.from_dict(yaml.safe_load(live.to_pretty_yaml())).name == "records"


@pytest.mark.parametrize(
    "options",
    [
        {"schema_name": ""},
        {"schema_name": "  "},
        {"schema_name": "valid", "max_nesting": 0},
        {"schema_name": "valid", "max_nesting": -1},
    ],
    ids=["empty-name", "blank-name", "zero-depth", "negative-depth"],
)
def test_dlt_emitter_fail_invalid_configuration(options: dict[str, Any]) -> None:
    """Invalid names and nonpositive nesting limits fail at construction."""
    with pytest.raises(ValidationError):
        DltEmitter(**options)


def test_dlt_emitter_fail_frozen_configuration() -> None:
    """Configuration cannot be changed after construction."""
    emitter = DltEmitter(schema_name="records")
    with pytest.raises(ValidationError, match="frozen"):
        emitter.max_nesting = 2


@pytest.mark.parametrize(
    ("document", "match"),
    [
        (SchemaDocument(root=TypedNode("string")), "root"),
        (
            SchemaDocument(root=TypedNode("object", properties=(Field("unknown", TypedNode("unknown")),))),
            "No dlt mapping",
        ),
    ],
    ids=["non-object-root", "unknown-column-type"],
)
def test_emit_fail_unsupported_nodes(document: SchemaDocument, match: str) -> None:
    """Invalid roots and unknown native column types use the shared error base."""
    emitter = DltEmitter(schema_name="records")
    with pytest.raises(ConversionError, match=match):
        emitter.emit(document)


@pytest.mark.parametrize("include", [False, True], ids=["filtered", "included"])
def test_to_schema_pass_native_incomplete_metadata(include: bool) -> None:
    """Live schema construction supplies names without undoing reader filtering."""
    source = {
        "root": {
            "columns": {
                "id": {"data_type": "bigint", "nullable": False},
                "_dlt_id": {"data_type": "text", "row_key": True},
                "id__v_text": {"data_type": "text", "variant": True},
                "empty": {"nullable": None},
            },
        },
        "root__child": {"parent": "root", "columns": {"value": {"data_type": "text"}}},
    }
    document = DltReader(include_dlt_columns=include, include_variant_columns=include).read(source)["root"]
    emitter = DltEmitter(schema_name="source")
    columns = {name: column for name, column in source["root"]["columns"].items() if include or name in {"id", "empty"}}
    assert emitter.emit(document)["tables"] == {
        "root": {"columns": columns},
        "root__child": source["root__child"],
    }
    live = emitter.to_schema(document)
    assert live.tables["root"]["columns"] == {name: {**column, "name": name} for name, column in columns.items()}
    assert live.tables["root__child"]["columns"] == {"value": {"name": "value", "data_type": "text"}}


@pytest.mark.parametrize(
    ("add_child", "expected_tables"),
    [
        pytest.param(False, {"root": {"parent": None}}, id="empty-root"),
        pytest.param(
            True,
            {
                "root": {"parent": None},
                "root__new": {
                    "name": "root__new",
                    "parent": "root",
                    "columns": {"value": {"name": "value", "data_type": "text", "nullable": True}},
                },
            },
            id="added-child",
        ),
    ],
)
def test_emit_pass_native_empty_table_and_new_child(
    add_child: bool,
    expected_tables: dict[str, Any],
) -> None:
    """Missing column mappings stay absent unless actual nodes introduce columns."""
    document = DltReader().read({"root": {"parent": None}})["root"]
    if add_child:
        new_child = Field("new", TypedNode("object", properties=(Field("value", TypedNode("string")),)))
        document = replace(document, root=replace(document.root, properties=(new_child,)))
    assert DltEmitter(schema_name="source").emit(document)["tables"] == expected_tables


def test_emit_pass_json_unions_and_boolean_warnings(caplog: pytest.LogCaptureFixture) -> None:
    """DltEmitter approximates multi-type unions, anyOf/oneOf, and boolean schemas with warnings."""
    source = base_object_schema(
        properties={
            "null_only": {"type": ["null"]},
            "multi_union": {"type": ["string", "integer"]},
            "nullable_str": {"type": ["string", "null"]},
            "anyof_bool": {"anyOf": [True, {"type": "integer"}]},
            "oneof_typed": {"oneOf": [{"type": "integer"}, {"type": "string"}]},
            "bool_false": False,
        },
    )
    doc = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))  # pyright: ignore[reportCallIssue]
    with caplog.at_level("WARNING", logger="cdm_data_loaders.converters.emitters.dlt"):
        tables = DltEmitter(schema_name="u").emit(doc)["tables"]
    cols = tables["u"]["columns"]
    assert cols["null_only"]["data_type"] == "text"
    assert cols["multi_union"]["data_type"] == "text"
    assert cols["nullable_str"]["data_type"] == "text"
    assert cols["anyof_bool"]["data_type"] == "text"
    assert cols["oneof_typed"]["data_type"] == "bigint"
    assert cols["bool_false"]["data_type"] == "text"

    messages = "\n".join(r.getMessage() for r in caplog.records)
    assert "Collapsing multi-type union" in messages
    assert "Approximating 'anyOf'" in messages
    assert "Approximating 'oneOf'" in messages
    assert "Boolean schema for property 'bool_false'" in messages


def test_emit_pass_column_hints_precision_and_timezone() -> None:
    """DltEmitter emits precision and timezone column hints for timestamps, fixed lengths, and bit widths."""
    ts_tz = TypedNode("string", hints=NodeHints(logical_type="timestamp-with-tz", timezone=True))
    ts_no_tz = TypedNode("string", hints=NodeHints(logical_type="timestamp-without-tz", timezone=False))
    fixed_len = TypedNode("string", hints=NodeHints(logical_type="fixed", length=16))
    int_bits = TypedNode("integer", hints=NodeHints(bit_width=32))
    hints_doc = SchemaDocument(
        root=TypedNode(
            "object",
            properties=(
                Field("ts_tz", ts_tz),
                Field("ts_no_tz", ts_no_tz),
                Field("fixed_len", fixed_len),
                Field("int_bits", int_bits),
            ),
        )
    )
    hint_cols = DltEmitter(schema_name="h").emit(hints_doc)["tables"]["h"]["columns"]
    ts_precision = 6
    fixed_precision = 16
    int_precision = 32
    assert hint_cols["ts_tz"]["precision"] == ts_precision
    assert hint_cols["ts_tz"]["timezone"] is True
    assert hint_cols["ts_no_tz"]["precision"] == ts_precision
    assert hint_cols["ts_no_tz"]["timezone"] is False
    assert hint_cols["fixed_len"]["precision"] == fixed_precision
    assert hint_cols["int_bits"]["precision"] == int_precision


def test_emit_pass_native_restore_table_and_column_metadata() -> None:
    """Native dlt provenance restores table and column metadata, nullable/precision None values, and descriptions."""
    source = {
        "root": {
            "name": "root",
            "description": "old root desc",
            "columns": {
                "c_named": {"name": "c_named", "data_type": "text", "nullable": True, "precision": None},
                "c_any": {"data_type": "text", "nullable": False, "scale": None, "timezone": None},
                "c_null_none": {"data_type": "bigint", "nullable": False},
            },
        },
        "root__sub": {"name": "root__sub", "parent": "root", "description": "sub desc", "columns": {}},
    }
    doc = DltReader().read(source)["root"]
    # drop root description and override field nullability/type to exercise native metadata restoration
    root_props = list(doc.root.properties)
    c_named, c_any, c_null_none, sub_field = root_props
    c_any_mod = replace(c_any, node=TypedNode("any", nullable=True, extensions=c_any.node.extensions))
    c_null_none_mod = replace(c_null_none, node=replace(c_null_none.node, nullable=None))
    doc_mod = replace(
        doc,
        root=replace(
            doc.root,
            annotations={},
            properties=(c_named, c_any_mod, c_null_none_mod, sub_field),
        ),
    )
    tables = DltEmitter(schema_name="s").emit(doc_mod)["tables"]
    assert "description" not in tables["root"]
    assert tables["root"]["name"] == "root"
    assert tables["root"]["columns"]["c_named"]["name"] == "c_named"
    assert tables["root"]["columns"]["c_named"]["precision"] is None
    assert tables["root"]["columns"]["c_any"]["data_type"] is None
    assert tables["root"]["columns"]["c_any"]["scale"] is None
    assert tables["root"]["columns"]["c_any"]["timezone"] is None
    assert tables["root"]["columns"]["c_null_none"]["nullable"] is None
    assert tables["root__sub"]["description"] == "sub desc"
    assert tables["root__sub"]["columns"] == {}
