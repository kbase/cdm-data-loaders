"""JSON Schema emission compatibility and structural preservation tests."""

from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
from typing import Any, Final, Literal, cast

import pytest
from pydantic import ValidationError
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IcebergType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampNanoType,
    TimestampType,
    TimestamptzNanoType,
    TimestamptzType,
    TimeType,
    UnknownType,
    UUIDType,
)

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.extensions import DEFAULT_EXTENSIONS, ExtensionError, Extensions, ExtensionSpec
from cdm_data_loaders.converters.core.ir import Field, NodeHints, Provenance, SchemaDocument, TypedNode
from cdm_data_loaders.converters.emitters.json_schema.common import JSON_SCHEMA_DIALECT
from cdm_data_loaders.converters.emitters.json_schema.emitter import JsonSchemaEmitter
from cdm_data_loaders.converters.facades.dlt_to_jsonschema import DltToJSONSchema
from cdm_data_loaders.converters.sources.dlt import DltReader
from cdm_data_loaders.converters.sources.iceberg import IcebergReader
from cdm_data_loaders.converters.sources.json_schema.permissive import JsonSchemaReader
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema
from tests.helpers.iceberg_catalog import make_iceberg_table as make_table

DLT_EXPECTED: Final[dict[str | None, dict[str, Any]]] = {
    None: {},
    "json": {},
    "text": {"type": "string"},
    "bigint": {"type": "integer"},
    "double": {"type": "number"},
    "bool": {"type": "boolean"},
    "decimal": {"type": "string", "pattern": r"^-?\d+(\.\d+)?$", "x-dlt": {"data_type": "decimal"}},
    "timestamp": {"type": "string", "format": "date-time", "x-dlt": {"data_type": "timestamp"}},
    "date": {"type": "string", "format": "date"},
    "time": {"type": "string", "format": "time"},
    "binary": {"type": "string", "contentEncoding": "base64"},
    "wei": {"type": "integer", "x-dlt": {"data_type": "wei"}},
}


@pytest.mark.parametrize(
    "data_type",
    [None, "text", "bigint", "double", "decimal", "bool", "timestamp", "date", "time", "binary", "json", "wei"],
    ids=[
        "incomplete",
        "text",
        "bigint",
        "double",
        "decimal",
        "bool",
        "timestamp",
        "date",
        "time",
        "binary",
        "json",
        "wei",
    ],
)
@pytest.mark.parametrize("nullable", [True, False, None], ids=["nullable", "required", "unresolved"])
@pytest.mark.parametrize("preserve", [True, False], ids=["keep-hints", "drop-hints"])
def test_emit_pass_dlt_scalar_compatibility(data_type: str | None, nullable: bool | None, preserve: bool) -> None:
    """Logical templates, nullability and hint filtering match the source converter."""
    column = {"name": "value", "data_type": data_type, "nullable": nullable}
    source: dict[str, Any] = {
        "records": {
            "columns": {
                "plain": column,
                "hinted": {**column, "precision": None, "scale": 2, "description": None, "primary_key": True},
            }
        }
    }
    document = DltReader().read(source)["records"]
    plain = deepcopy(DLT_EXPECTED[data_type])
    hinted = deepcopy(plain)
    hinted.setdefault("x-dlt", {}).update({"precision": None, "scale": 2})
    hinted["description"] = None
    if preserve:
        hinted["x-dlt"]["primary_key"] = True
    expected = {
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:records",
        "title": "records",
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "plain": {"anyOf": [plain, {"type": "null"}]} if nullable and plain else plain,
            "hinted": {"anyOf": [hinted, {"type": "null"}]} if nullable else hinted,
        },
    }
    if nullable is False:
        expected["required"] = ["plain", "hinted"]
    assert JsonSchemaEmitter(preserve_unknown_hints=preserve).emit(document) == expected


def test_emit_pass_dlt_forest() -> None:
    """Multiple roots, child tables, hints and internal columns produce exact JSON documents."""
    source = {
        "name": "stored",
        "tables": {
            "second": {"columns": {"empty": {}, "json": {"data_type": "json"}}},
            "root__tags": {
                "parent": "root",
                "description": "tags",
                "columns": {
                    "value": {"data_type": "text", "nullable": False},
                    "_dlt_id": {"data_type": "text"},
                },
            },
            "root": {
                "description": "Records",
                "columns": {
                    "id": {"data_type": "bigint", "nullable": False, "precision": 32, "primary_key": True},
                    "amount": {"data_type": "decimal", "precision": 20, "scale": 4, "description": "decimal"},
                    "at": {"data_type": "timestamp", "timezone": True},
                    "variant__v_text": {"data_type": "text"},
                },
            },
            "root__child": {
                "parent": "root",
                "columns": {"name": {"data_type": "text", "nullable": False}},
            },
        },
    }
    actual = {name: JsonSchemaEmitter().emit(document) for name, document in DltReader().read(source).items()}
    assert actual == {
        "second": {
            "type": "object",
            "properties": {"empty": {}, "json": {}},
            "additionalProperties": False,
            "$schema": JSON_SCHEMA_DIALECT,
            "$id": "urn:dlt:second",
            "title": "second",
        },
        "root": {
            "type": "object",
            "properties": {
                "id": {"type": "integer", "x-dlt": {"precision": 32, "primary_key": True}},
                "amount": {
                    "anyOf": [
                        {
                            "type": "string",
                            "pattern": r"^-?\d+(\.\d+)?$",
                            "x-dlt": {"data_type": "decimal", "precision": 20, "scale": 4},
                            "description": "decimal",
                        },
                        {"type": "null"},
                    ]
                },
                "at": {
                    "anyOf": [
                        {
                            "type": "string",
                            "format": "date-time",
                            "x-dlt": {"data_type": "timestamp", "timezone": True},
                        },
                        {"type": "null"},
                    ]
                },
                "tags": {"type": "array", "items": {"type": "string"}, "description": "tags"},
                "child": {
                    "type": "object",
                    "properties": {"name": {"type": "string"}},
                    "additionalProperties": False,
                    "required": ["name"],
                },
            },
            "additionalProperties": False,
            "required": ["id", "tags", "child"],
            "$schema": JSON_SCHEMA_DIALECT,
            "$id": "urn:dlt:root",
            "title": "root",
            "description": "Records",
        },
    }


def test_emit_pass_dlt_array_policy_and_hint_filtering() -> None:
    """Array child policy includes selected internal columns and drops unknown hints."""
    source = {
        "root": {
            "columns": {
                "_dlt_id": {"data_type": "text", "nullable": False},
                "field__v_text": {"data_type": "text"},
            }
        },
        "root__child": {
            "parent": "root",
            "columns": {"value": {"data_type": "bigint"}, "_dlt_id": {"data_type": "text"}},
        },
    }
    documents = DltReader(child_table_mode="array", include_dlt_columns=True, include_variant_columns=True).read(source)
    actual = JsonSchemaEmitter(preserve_unknown_hints=False).emit(documents["root"])
    assert actual == {
        "type": "object",
        "properties": {
            "_dlt_id": {"type": "string"},
            "field__v_text": {"anyOf": [{"type": "string"}, {"type": "null"}]},
            "child": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "value": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
                        "_dlt_id": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                    },
                    "additionalProperties": False,
                },
            },
        },
        "additionalProperties": False,
        "required": ["_dlt_id"],
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:root",
        "title": "root",
    }


def test_emit_pass_iceberg_table_types_and_metadata() -> None:
    """Iceberg scalar, nested and table metadata produce the exact JSON document."""
    identifier = ("namespace", "records")
    schema = Schema.model_validate(
        {
            "type": "struct",
            "schema-id": 0,
            "identifier-field-ids": [1],
            "fields": [
                {"id": 1, "name": "id", "required": True, "type": "long", "doc": "identifier"},
                {
                    "id": 2,
                    "name": "amount",
                    "required": False,
                    "type": "decimal(20, 4)",
                    "initial-default": "1.2300",
                    "write-default": "2.3400",
                },
                {"id": 3, "name": "naive", "required": False, "type": "timestamp"},
                {"id": 4, "name": "aware", "required": True, "type": "timestamptz"},
                {"id": 5, "name": "fixed", "required": False, "type": "fixed[8]"},
                {
                    "id": 6,
                    "name": "items",
                    "required": False,
                    "type": {"type": "list", "element-id": 7, "element-required": False, "element": "int"},
                },
                {
                    "id": 8,
                    "name": "map",
                    "required": True,
                    "type": {
                        "type": "map",
                        "key-id": 9,
                        "key": "int",
                        "value-id": 10,
                        "value": "string",
                        "value-required": False,
                    },
                },
                {
                    "id": 11,
                    "name": "nested",
                    "required": False,
                    "type": {
                        "type": "struct",
                        "fields": [{"id": 12, "name": "name", "required": True, "type": "string"}],
                    },
                },
            ],
        }
    )
    table = make_table(identifier, schema, properties={"comment": "Iceberg records"})
    assert JsonSchemaEmitter().emit(IcebergReader().read_table(table, identifier)) == {
        "type": "object",
        "properties": {
            "id": {
                "type": "integer",
                "minimum": -9223372036854775808,
                "maximum": 9223372036854775807,
                "description": "identifier",
                "x-iceberg": {"field_id": 1, "required": True},
            },
            "amount": {
                "anyOf": [
                    {
                        "type": "string",
                        "pattern": r"^-?\d{1,16}(\.\d{1,4})?$",
                        "x-iceberg": {"logical_type": "decimal", "precision": 20, "scale": 4},
                    },
                    {"type": "null"},
                ],
                "x-iceberg": {"field_id": 2, "required": False},
            },
            "naive": {
                "anyOf": [
                    {
                        "type": "string",
                        "description": "ISO 8601 timestamp with no timezone attached.",
                        "x-iceberg": {"logical_type": "timestamp-without-tz"},
                    },
                    {"type": "null"},
                ],
                "x-iceberg": {"field_id": 3, "required": False},
            },
            "aware": {
                "type": "string",
                "format": "date-time",
                "x-iceberg": {"field_id": 4, "required": True},
            },
            "fixed": {
                "anyOf": [
                    {
                        "type": "string",
                        "contentEncoding": "base64",
                        "x-iceberg": {"logical_type": "fixed", "length": 8},
                    },
                    {"type": "null"},
                ],
                "x-iceberg": {"field_id": 5, "required": False},
            },
            "items": {
                "anyOf": [
                    {
                        "type": "array",
                        "items": {
                            "anyOf": [
                                {"type": "integer", "minimum": -2147483648, "maximum": 2147483647},
                                {"type": "null"},
                            ]
                        },
                    },
                    {"type": "null"},
                ],
                "x-iceberg": {"field_id": 6, "required": False},
            },
            "map": {
                "type": "array",
                "description": "Iceberg map rendered as key/value pairs (JSON object keys must be strings).",
                "items": {
                    "type": "object",
                    "properties": {
                        "key": {"type": "integer", "minimum": -2147483648, "maximum": 2147483647},
                        "value": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                    },
                    "required": ["key", "value"],
                    "additionalProperties": False,
                },
                "x-iceberg": {"field_id": 7, "required": True},
            },
            "nested": {
                "anyOf": [
                    {
                        "type": "object",
                        "properties": {"name": {"type": "string", "x-iceberg": {"field_id": 12, "required": True}}},
                        "additionalProperties": False,
                        "required": ["name"],
                    },
                    {"type": "null"},
                ],
                "x-iceberg": {"field_id": 8, "required": False},
            },
        },
        "additionalProperties": False,
        "required": ["id", "aware", "map"],
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:iceberg:namespace.records",
        "title": "records",
        "description": "Iceberg records",
        "x-iceberg": {
            "identifier": ["namespace", "records"],
            "schema_id": 0,
            "format_version": 2,
            "current_snapshot_id": None,
            "location": "file:///tmp/namespace/records",
            "properties": {"comment": "Iceberg records"},
            "partition_spec": [],
            "identifier_field_ids": [1],
        },
    }


@pytest.mark.parametrize(
    ("field_type", "scalar"),
    [
        (BooleanType(), {"type": "boolean"}),
        (IntegerType(), {"type": "integer", "minimum": -2147483648, "maximum": 2147483647}),
        (LongType(), {"type": "integer", "minimum": -9223372036854775808, "maximum": 9223372036854775807}),
        (FloatType(), {"type": "number"}),
        (DoubleType(), {"type": "number"}),
        (StringType(), {"type": "string"}),
        (DateType(), {"type": "string", "format": "date"}),
        (TimeType(), {"type": "string", "format": "time"}),
        (UUIDType(), {"type": "string", "format": "uuid"}),
        (
            TimestampType(),
            {
                "type": "string",
                "description": "ISO 8601 timestamp with no timezone attached.",
                "x-iceberg": {"logical_type": "timestamp-without-tz"},
            },
        ),
        (TimestamptzType(), {"type": "string", "format": "date-time"}),
        (
            DecimalType(10, 2),
            {
                "type": "string",
                "pattern": r"^-?\d{1,8}(\.\d{1,2})?$",
                "x-iceberg": {"logical_type": "decimal", "precision": 10, "scale": 2},
            },
        ),
        (
            DecimalType(2, 2),
            {
                "type": "string",
                "pattern": r"^-?0(\.\d{1,2})?$",
                "x-iceberg": {"logical_type": "decimal", "precision": 2, "scale": 2},
            },
        ),
        (
            DecimalType(10, 0),
            {
                "type": "string",
                "pattern": r"^-?\d{1,10}$",
                "x-iceberg": {"logical_type": "decimal", "precision": 10, "scale": 0},
            },
        ),
        (
            FixedType(16),
            {"type": "string", "contentEncoding": "base64", "x-iceberg": {"logical_type": "fixed", "length": 16}},
        ),
    ],
    ids=[
        "boolean",
        "integer",
        "long",
        "float",
        "double",
        "string",
        "date",
        "time",
        "uuid",
        "naive",
        "aware",
        "decimal",
        "fraction-only",
        "integer-decimal",
        "fixed",
    ],
)
@pytest.mark.parametrize("required", [True, False], ids=["required", "optional"])
@pytest.mark.parametrize("description", [None, "", "field documentation"], ids=["no-doc", "empty-doc", "doc"])
def test_emit_pass_iceberg_scalar_compatibility(
    field_type: IcebergType, scalar: dict[str, Any], required: bool, description: str | None
) -> None:
    """Scalar types and field descriptions retain exact metadata and null-wrapper placement."""
    schema = Schema(NestedField(1, "value", field_type, required=required, doc=description))
    value = deepcopy(scalar) if required else {"anyOf": [deepcopy(scalar), {"type": "null"}]}
    value.setdefault("x-iceberg", {}).update({"field_id": 1, "required": required})
    if description:
        value["description"] = description
    expected = {
        "type": "object",
        "properties": {"value": value},
        "additionalProperties": False,
        "$schema": JSON_SCHEMA_DIALECT,
        "x-iceberg": {"schema_id": schema.schema_id, "identifier_field_ids": []},
    }
    if required:
        expected["required"] = ["value"]
    assert JsonSchemaEmitter().emit(IcebergReader().read(schema)) == expected


@pytest.mark.parametrize("required", [True, False], ids=["required", "optional"])
@pytest.mark.parametrize("elements_required", [True, False], ids=["required-elements", "optional-elements"])
@pytest.mark.parametrize("description", [None, "", "nested data"], ids=["no-doc", "empty-doc", "doc"])
def test_emit_pass_iceberg_nested_compatibility(
    required: bool,
    elements_required: bool,
    description: str | None,
) -> None:
    """Nested map values, list elements and struct fields preserve independent wrappers."""
    schema = Schema(
        NestedField(
            1,
            "list",
            ListType(2, TimestampType(), element_required=elements_required),
            required=required,
            doc=description,
        ),
        NestedField(
            3,
            "map",
            MapType(
                4,
                IntegerType(),
                5,
                StructType(NestedField(6, "amount", DecimalType(9, 3), required=required, doc=description)),
                value_required=elements_required,
            ),
            required=required,
            doc=description,
        ),
    )
    identifier = ("namespace", "records")
    table = make_table(identifier, schema, properties={"comment": description or ""})
    timestamp = {
        "type": "string",
        "description": "ISO 8601 timestamp with no timezone attached.",
        "x-iceberg": {"logical_type": "timestamp-without-tz"},
    }
    amount = {
        "type": "string",
        "pattern": r"^-?\d{1,6}(\.\d{1,3})?$",
        "x-iceberg": {"logical_type": "decimal", "precision": 9, "scale": 3},
    }
    amount = amount if required else {"anyOf": [amount, {"type": "null"}]}
    amount.setdefault("x-iceberg", {}).update({"field_id": 6, "required": required})
    if description:
        amount["description"] = description
    value = {"type": "object", "properties": {"amount": amount}, "additionalProperties": False}
    if required:
        value["required"] = ["amount"]
    properties = {
        "list": {
            "type": "array",
            "items": timestamp if elements_required else {"anyOf": [timestamp, {"type": "null"}]},
        },
        "map": {
            "type": "array",
            "description": "Iceberg map rendered as key/value pairs (JSON object keys must be strings).",
            "items": {
                "type": "object",
                "properties": {
                    "key": {"type": "integer", "minimum": -2147483648, "maximum": 2147483647},
                    "value": value if elements_required else {"anyOf": [value, {"type": "null"}]},
                },
                "required": ["key", "value"],
                "additionalProperties": False,
            },
        },
    }
    for name, field_id in (("list", 1), ("map", 2)):
        if not required:
            properties[name] = {"anyOf": [properties[name], {"type": "null"}]}
        properties[name]["x-iceberg"] = {"field_id": field_id, "required": required}
        if description:
            properties[name]["description"] = description
    expected = {
        "type": "object",
        "properties": properties,
        "additionalProperties": False,
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:iceberg:namespace.records",
        "title": "records",
        "x-iceberg": {
            "identifier": ["namespace", "records"],
            "schema_id": table.schema().schema_id,
            "format_version": table.metadata.format_version,
            "current_snapshot_id": None,
            "location": "file:///tmp/namespace/records",
            "properties": {"comment": description or ""},
            "partition_spec": [],
            "identifier_field_ids": [],
        },
    }
    if required:
        expected["required"] = ["list", "map"]
    if description:
        expected["description"] = description
    assert JsonSchemaEmitter().emit(IcebergReader().read_table(table, identifier)) == expected


def test_emit_into_pass_adds_table_under_defs() -> None:
    """A table document is added to a namespace document's $defs, keyed by its name."""
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    identifier = ("namespace", "records")
    table = make_table(identifier, schema)
    document = IcebergReader().read_table(table, identifier)
    namespace_doc: dict[str, Any] = {
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:iceberg:namespace",
        "title": "namespace",
    }

    result = JsonSchemaEmitter().emit_into(document, namespace_doc)

    expected_entry = JsonSchemaEmitter().emit(document)
    del expected_entry["$schema"]

    assert result is namespace_doc
    assert set(namespace_doc["$defs"]) == {"records"}
    assert "$schema" not in namespace_doc["$defs"]["records"]
    assert namespace_doc["$defs"]["records"] == expected_entry


def test_emit_into_pass_preserves_existing_entries() -> None:
    """Adding a second table keeps the first table's entry under $defs."""
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    first_table = make_table(("namespace", "first"), schema)
    second_table = make_table(("namespace", "second"), schema)
    namespace_doc: dict[str, Any] = {
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:iceberg:namespace",
        "title": "namespace",
    }
    emitter = JsonSchemaEmitter()

    emitter.emit_into(IcebergReader().read_table(first_table, ("namespace", "first")), namespace_doc)
    emitter.emit_into(IcebergReader().read_table(second_table, ("namespace", "second")), namespace_doc)

    assert set(namespace_doc["$defs"]) == {"first", "second"}


def test_emit_into_fail_unnamed_document() -> None:
    """A document without a name cannot be added to a namespace document."""
    schema = Schema(NestedField(1, "id", LongType(), required=True))
    document = IcebergReader().read(schema)
    with pytest.raises(ConversionError, match="named document"):
        JsonSchemaEmitter().emit_into(document, {})


@pytest.mark.parametrize(
    "schema",
    [
        {},
        {"type": ["object"], "properties": {}, "required": [], "patternProperties": {}},
        {
            "type": ["null", "object"],
            "required": ["missing"],
            "properties": {"anything": True, "nothing": False},
        },
        {
            "properties": {
                "values": {
                    "prefixItems": [{"type": "boolean"}],
                    "items": True,
                    "contains": {"const": True},
                    "unevaluatedItems": False,
                }
            }
        },
        {
            "additionalProperties": {"type": "integer"},
            "patternProperties": {"^a": {"type": "string"}},
            "propertyNames": {"pattern": "^[a-z]+$"},
            "unevaluatedProperties": False,
        },
        {
            "anyOf": [{"properties": {}}, False],
            "oneOf": [{"required": ["a"]}, {"required": ["b"]}],
            "not": {"required": ["c"]},
            "if": True,
            "then": {},
            "else": False,
        },
        {
            "dependentSchemas": {"a": False},
            "contentSchema": {"type": "null"},
        },
        {
            "enum": [{"$ref": "literal", "allOf": [1]}],
            "const": {"$dynamicRef": "literal"},
            "default": {"nested": "literal"},
            "examples": [{"properties": {"$ref": "data"}}],
        },
        {
            "properties": {
                "value": {
                    "type": "number",
                    "multipleOf": Decimal("0.00000000000000000001"),
                    "minimum": Decimal("-100.01"),
                    "exclusiveMaximum": Decimal("100.01"),
                }
            }
        },
    ],
    ids=[
        "absent-structure",
        "explicit-empty",
        "boolean-schemas",
        "prefix-items",
        "dynamic-object",
        "combiners",
        "schema-maps",
        "literal-references",
        "decimal-constraints",
    ],
)
def test_emit_pass_json_structural_roundtrip(schema: dict[str, Any]) -> None:
    """Retained Draft 2020-12 schema structure and literal values survive without reinterpretation."""
    source = {"$schema": JSON_SCHEMA_DIALECT, "$id": "urn:json:records", **schema}
    original = deepcopy(source)
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))
    emitter = JsonSchemaEmitter()
    actual = emitter.emit(document)
    assert actual == original
    assert list(actual) == list(original)
    actual["examples"] = [{"changed": True}]
    assert emitter.emit(document) == original
    assert source == original


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        (TypedNode(type="any"), {}),
        (TypedNode(type="never"), {"not": {}}),
        (TypedNode(type="null"), {"type": "null"}),
        (TypedNode(type="boolean", nullable=True), {"anyOf": [{"type": "boolean"}, {"type": "null"}]}),
        (
            TypedNode(type="object", properties=(Field(name="flag", node=TypedNode(type="boolean"), required=True),)),
            {"type": "object", "properties": {"flag": {"type": "boolean"}}, "required": ["flag"]},
        ),
        (TypedNode(type="array", items=TypedNode(type="any")), {"type": "array", "items": {}}),
        (TypedNode(type="any", annotations={"description": "unrestricted"}), {"description": "unrestricted"}),
        (
            TypedNode(type="map", key_type=TypedNode(type="integer"), value_type=TypedNode(type="any")),
            {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {"key": {"type": "integer"}, "value": {}},
                    "required": ["key", "value"],
                    "additionalProperties": False,
                },
            },
        ),
    ],
    ids=["any", "never", "null", "nullable-boolean", "object", "array", "annotated-any", "map"],
)
def test_emit_pass_source_neutral_nodes(node: TypedNode, expected: dict[str, Any]) -> None:
    """Direct typed nodes emit structural schemas without a fabricated source dialect."""
    assert JsonSchemaEmitter().emit(SchemaDocument(root=node)) == expected


@pytest.mark.parametrize("mode", ["object", "array"], ids=["objects", "arrays"])
@pytest.mark.parametrize("include_internal", [True, False], ids=["include-internal", "exclude-internal"])
@pytest.mark.parametrize("include_variants", [True, False], ids=["include-variants", "exclude-variants"])
def test_emit_pass_dlt_nested_compatibility(
    mode: Literal["object", "array"],
    include_internal: bool,
    include_variants: bool,
) -> None:
    """Child policies, descriptions, filtering and duplicate required order match legacy output."""
    source: dict[str, Any] = {
        "root": {
            "description": "root",
            "columns": {
                "child": {"data_type": "text", "nullable": False},
                "_dlt_id": {"data_type": "text", "nullable": False},
                "extra__v_text": {"data_type": "text", "nullable": False},
            },
        },
        "root__child": {
            "parent": "root",
            "description": None,
            "columns": {
                "name": {"data_type": "text", "nullable": False, "description": "name"},
            },
        },
        "root__child__values": {
            "parent": "root__child",
            "description": "values",
            "columns": {
                "value": {"data_type": "json"},
                "_dlt_id": {"data_type": "text", "nullable": False},
            },
        },
        "root__descendant": {"parent": "root", "columns": {}},
        "root__descendant__required": {
            "parent": "root__descendant",
            "columns": {
                "value": {"data_type": "bool", "nullable": False},
            },
        },
    }
    original = deepcopy(source)
    documents = DltReader(
        child_table_mode=mode,
        include_dlt_columns=include_internal,
        include_variant_columns=include_variants,
    ).read(source)
    values = {"type": "array", "items": {}, "description": "values"}
    if include_internal:
        values_object = {
            "type": "object",
            "properties": {"value": {}, "_dlt_id": {"type": "string"}},
            "required": ["_dlt_id"],
            "additionalProperties": False,
        }
        values = {"type": "array", "items": values_object} if mode == "array" else values_object
        values["description"] = "values"
    child = {
        "type": "object",
        "properties": {"name": {"type": "string", "description": "name"}, "values": values},
        "required": ["name", "values"] if include_internal else ["name"],
        "additionalProperties": False,
    }
    child = {"type": "array", "items": child} if mode == "array" else child
    child["description"] = None
    descendant = {
        "type": "object",
        "properties": {"required": {"type": "array", "items": {"type": "boolean"}}},
        "required": ["required"],
        "additionalProperties": False,
    }
    properties = {"child": child}
    required = ["child"]
    for name, include in (("_dlt_id", include_internal), ("extra__v_text", include_variants)):
        if include:
            properties[name] = {"type": "string"}
            required.append(name)
    properties["descendant"] = {"type": "array", "items": descendant} if mode == "array" else descendant
    required.append("child")
    expected = {
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": False,
        "description": "root",
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:root",
        "title": "root",
    }
    assert set(documents) == {"root"}
    actual = JsonSchemaEmitter().emit(documents["root"])
    assert actual == expected
    assert actual["required"].count("child") == len(("column", "child-table"))
    assert source == original


def test_emit_pass_dlt_empty_table() -> None:
    """An empty dlt root table preserves an empty string description and empty properties."""
    source: dict[str, Any] = {"empty": {"description": "", "columns": {}}}
    document = DltReader().read(source)["empty"]
    assert JsonSchemaEmitter().emit(document) == {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
        "description": "",
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:empty",
        "title": "empty",
    }


@pytest.mark.parametrize(
    "hints",
    [
        {},
        {"precision": None, "scale": None},
        {"precision": 0},
        {"scale": 0},
        {"precision": 38, "scale": 9},
        {"timezone": False, "primary_key": None, "unique": False},
        {"description": ""},
        {"description": None},
    ],
    ids=[
        "absent",
        "null-precision",
        "zero-precision",
        "zero-scale",
        "precision-scale",
        "boolean-hints",
        "empty-doc",
        "null-doc",
    ],
)
@pytest.mark.parametrize(
    "data_type", [None, "json", "decimal", "timestamp", "wei"], ids=["incomplete", "any", "decimal", "timestamp", "wei"]
)
@pytest.mark.parametrize("preserve", [True, False], ids=["keep-hints", "drop-hints"])
def test_emit_pass_dlt_hint_combinations(hints: dict[str, Any], data_type: str | None, preserve: bool) -> None:
    """Absent and null hints remain distinct without leaking source column keys."""
    source = {"records": {"columns": {"value": {"data_type": data_type, **hints}}}}
    document = DltReader().read(source)["records"]
    value = deepcopy(DLT_EXPECTED[data_type])
    precision = {
        "absent": {},
        "precision": {"precision": hints.get("precision")},
        "scale": {"precision": hints.get("precision"), "scale": hints.get("scale")},
    }
    precision_key = (
        "scale" if hints.get("scale") is not None else "precision" if hints.get("precision") is not None else "absent"
    )
    if precision[precision_key]:
        value.setdefault("x-dlt", {}).update(precision[precision_key])
    if "description" in hints:
        value["description"] = hints["description"]
    if preserve and "timezone" in hints:
        value.setdefault("x-dlt", {}).update({"timezone": False, "unique": False})
    expected = {
        "type": "object",
        "properties": {"value": {"anyOf": [value, {"type": "null"}]} if value else {}},
        "additionalProperties": False,
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:records",
        "title": "records",
    }
    assert JsonSchemaEmitter(preserve_unknown_hints=preserve).emit(document) == expected


@pytest.mark.parametrize("required", [True, False], ids=["required", "optional"])
@pytest.mark.parametrize(
    "default",
    [None, Decimal(0), Decimal("1.2300000000000000001")],
    ids=["null", "zero", "exact-decimal"],
)
def test_emit_pass_iceberg_decimal_defaults(required: bool, default: Decimal | None) -> None:
    """Non-null Decimal defaults remain Decimal objects at the field metadata scope."""
    schema = Schema(
        NestedField(1, "amount", DecimalType(38, 19), required=required, initial_default=default, write_default=default)
    )
    document = IcebergReader().read(schema)
    result = JsonSchemaEmitter().emit(document)
    scalar = {
        "type": "string",
        "pattern": r"^-?\d{1,19}(\.\d{1,19})?$",
        "x-iceberg": {"logical_type": "decimal", "precision": 38, "scale": 19},
    }
    value = scalar if required else {"anyOf": [scalar, {"type": "null"}]}
    metadata = {"field_id": 1, "required": required}
    if default is not None:
        metadata.update({"initial_default": default, "write_default": default})
    value.setdefault("x-iceberg", {}).update(metadata)
    assert result == {
        "type": "object",
        "properties": {"amount": value},
        "additionalProperties": False,
        **({"required": ["amount"]} if required else {}),
        "$schema": JSON_SCHEMA_DIALECT,
        "x-iceberg": {"schema_id": schema.schema_id, "identifier_field_ids": []},
    }
    if default is not None:
        assert isinstance(result["properties"]["amount"]["x-iceberg"]["initial_default"], Decimal)


@pytest.mark.parametrize("preserve", [True, False], ids=["keep-hints", "drop-hints"])
def test_emit_pass_registered_dlt_extensions(preserve: bool) -> None:
    """Registered vendor hints use their exact names and independently owned payloads."""
    registry = DEFAULT_EXTENSIONS.extend_payload(
        "x-dlt", {"x-vendor-hint": {"type": "array", "items": {"type": "integer"}}}
    )
    source = {"records": {"columns": {"value": {"data_type": "timestamp", "x-vendor-hint": [1, 2]}}}}
    document = DltReader(extension_registry=registry).read(source)["records"]
    emitter = JsonSchemaEmitter(preserve_unknown_hints=preserve)
    hints = {"data_type": "timestamp"}
    if preserve:
        hints["x-vendor-hint"] = [1, 2]
    expected = {
        "type": "object",
        "properties": {
            "value": {
                "anyOf": [
                    {"type": "string", "format": "date-time", "x-dlt": hints},
                    {"type": "null"},
                ]
            }
        },
        "additionalProperties": False,
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:records",
        "title": "records",
    }
    assert DltToJSONSchema(preserve_unknown_hints=preserve, extension_registry=registry).convert(source) == {
        "records": expected,
    }
    result = emitter.emit(document)
    assert result == expected
    result["properties"]["value"]["anyOf"][0]["x-dlt"]["x-vendor-hint"] = [3]
    assert emitter.emit(document) == expected
    assert source["records"]["columns"]["value"]["x-vendor-hint"] == [1, 2]


def test_emit_pass_json_registered_extensions_and_field_scopes() -> None:
    """Explicit extension contracts preserve nested literal data and field annotations."""
    registry = DEFAULT_EXTENSIONS.register(ExtensionSpec(namespace="x-custom", schema={"type": ["array", "null"]}))
    source = {"$schema": JSON_SCHEMA_DIALECT, "x-custom": [{"$ref": "literal"}], "properties": {"value": False}}
    document = JsonSchemaReader(extension_registry=registry).read(DereferencedSchema(jsonschema=source))
    assert JsonSchemaEmitter().emit(document) == source
    field = replace(
        document.root.properties[0],
        annotations={"description": "denied"},
        extensions=Extensions({"x-custom": None}, registry),
    )
    document = replace(document, root=replace(document.root, properties=(field,)))
    expected = {**source, "properties": {"value": {"not": {}, "description": "denied", "x-custom": None}}}
    emitter = JsonSchemaEmitter()
    result = emitter.emit(document)
    assert result == expected
    result["x-custom"][0]["$ref"] = "changed"
    assert emitter.emit(document) == expected
    assert source["x-custom"] == [{"$ref": "literal"}]


@pytest.mark.parametrize(
    "payload",
    [{"x-unregistered": True}, {"x-dlt": {"unknown_hint": True}}, {"x-pii": "wrong"}],
    ids=["unknown-namespace", "unknown-payload", "invalid-payload"],
)
def test_emit_fail_invalid_extension_contract(payload: dict[str, Any]) -> None:
    """Malformed extension payloads fail at the IR boundary without silent registration."""
    with pytest.raises(ExtensionError):
        JsonSchemaEmitter().emit(SchemaDocument(TypedNode(type="any", extensions=payload)))


def test_emit_fail_unknown_dlt_type() -> None:
    """Unknown source types raise the shared conversion error for facade translation."""
    document = DltReader().read({"records": {"columns": {"value": {"data_type": "hypercube"}}}})["records"]
    with pytest.raises(ConversionError, match="Column 'value' has unknown dlt data_type 'hypercube'"):
        JsonSchemaEmitter().emit(document)


@pytest.mark.parametrize(
    "field_type",
    [BinaryType(), TimestampNanoType(), TimestamptzNanoType(), UnknownType()],
    ids=["binary", "timestamp-nano", "timestamptz-nano", "unknown"],
)
def test_emit_fail_unsupported_iceberg_types(field_type: IcebergType) -> None:
    """Binary emission and unsupported nanosecond types retain explicit unsupported errors."""
    with pytest.raises(ConversionError, match=r"No (JSON Schema|IR) mapping for Iceberg type"):
        JsonSchemaEmitter().emit(IcebergReader().read(Schema(NestedField(1, "value", field_type))))


@pytest.mark.parametrize(
    "node",
    [
        TypedNode(type="unknown"),
        TypedNode(type="map"),
        TypedNode(type="map", provenance=Provenance(source="iceberg")),
        TypedNode(type="number", hints=NodeHints(logical_type="decimal"), provenance=Provenance(source="iceberg")),
        TypedNode(type="string", hints=NodeHints(logical_type="fixed"), provenance=Provenance(source="iceberg")),
        TypedNode(
            type="unknown", hints=NodeHints(logical_type="timestamp_ns"), provenance=Provenance(source="iceberg")
        ),
    ],
    ids=[
        "unknown",
        "incomplete-map",
        "incomplete-iceberg-map",
        "incomplete-decimal",
        "incomplete-fixed",
        "iceberg-nano",
    ],
)
def test_emit_fail_incomplete_type_facts(node: TypedNode) -> None:
    """Missing required logical facts and unknown types are not silently guessed."""
    with pytest.raises(ConversionError):
        JsonSchemaEmitter().emit(SchemaDocument(root=node))


@pytest.mark.parametrize("policy", [None, 0, "true"], ids=["none", "integer", "string"])
def test_json_schema_emitter_fail_nonboolean_policy(policy: object) -> None:
    """The hint policy accepts actual booleans only."""
    with pytest.raises(ValidationError, match="preserve_unknown_hints"):
        JsonSchemaEmitter(preserve_unknown_hints=cast("bool", policy))


def test_emit_pass_typed_tree_over_provenance() -> None:
    """Rendering consumes edited typed facts even when source metadata describes different values."""
    source = {"records": {"columns": {"value": {"data_type": "text", "nullable": False}}}}
    document = DltReader().read(source)["records"]
    original_field = document.root.properties[0]
    edited = replace(
        original_field, node=replace(original_field.node, type="boolean", hints=NodeHints(logical_type="bool"))
    )
    document = replace(document, root=replace(document.root, properties=(edited,)))
    assert JsonSchemaEmitter().emit(document)["properties"] == {"value": {"type": "boolean"}}
    assert source["records"]["columns"]["value"]["data_type"] == "text"


@pytest.mark.parametrize("logical", ["decimal", "timestamp", "wei"], ids=["decimal", "timestamp", "wei"])
def test_emit_pass_sibling_and_call_isolation(logical: str) -> None:
    """Nested output mutations cannot affect siblings, typed inputs or subsequent emissions."""
    column = {"data_type": logical, "nullable": False}
    source = {"records": {"columns": {"hinted": {**column, "scale": 2, "primary_key": True}, "plain": column}}}
    original = deepcopy(source)
    document = DltReader().read(source)["records"]
    emitter = JsonSchemaEmitter()
    plain = deepcopy(DLT_EXPECTED[logical])
    hinted = deepcopy(plain)
    hinted["x-dlt"].update({"precision": None, "scale": 2, "primary_key": True})
    expected = {
        "type": "object",
        "properties": {"hinted": hinted, "plain": plain},
        "required": ["hinted", "plain"],
        "additionalProperties": False,
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:records",
        "title": "records",
    }
    result = emitter.emit(document)
    result["properties"]["hinted"]["x-dlt"]["data_type"] = "changed"
    assert result["properties"]["plain"] == expected["properties"]["plain"]
    assert emitter.emit(document) == expected
    assert JsonSchemaEmitter().emit(document) == expected
    assert source == original


@pytest.mark.parametrize(
    ("document", "expected"),
    [
        (
            SchemaDocument(root=TypedNode(type="any"), name="records"),
            {"title": "records"},
        ),
        (
            SchemaDocument(
                TypedNode(
                    type="object",
                    properties=(
                        Field(
                            name="flag",
                            node=TypedNode(type="boolean", hints=NodeHints(logical_type="bool")),
                            required=True,
                        ),
                    ),
                ),
                name="records",
                provenance=Provenance(source="dlt"),
            ),
            {
                "type": "object",
                "properties": {"flag": {"type": "boolean"}},
                "required": ["flag"],
                "additionalProperties": False,
                "$schema": JSON_SCHEMA_DIALECT,
                "$id": "urn:dlt:records",
                "title": "records",
            },
        ),
        (
            SchemaDocument(
                TypedNode(
                    type="integer",
                    hints=NodeHints(logical_type="int", bit_width=32),
                    nullable=True,
                    extensions={"x-iceberg": {"logical_type": "int"}},
                    provenance=Provenance(source="iceberg"),
                ),
                dialect="urn:dialect",
                identifier="urn:identifier",
                name="records",
            ),
            {
                "anyOf": [
                    {
                        "type": "integer",
                        "minimum": -2147483648,
                        "maximum": 2147483647,
                        "x-iceberg": {"logical_type": "int"},
                    },
                    {"type": "null"},
                ],
                "$schema": "urn:dialect",
                "$id": "urn:identifier",
                "title": "records",
            },
        ),
    ],
    ids=["named-any", "dlt-object", "iceberg-integer"],
)
def test_emit_pass_document_and_type_metadata(document: SchemaDocument, expected: dict[str, Any]) -> None:
    """Direct documents retain envelope overrides, type metadata and inferred field requirements."""
    assert JsonSchemaEmitter().emit(document) == expected


@pytest.mark.parametrize(
    ("boolean", "annotations", "properties", "expected"),
    [
        pytest.param(True, {}, (), {}, id="true-plain"),
        pytest.param(False, {}, (), {"not": {}}, id="false-plain"),
        pytest.param(True, {"description": "value"}, (), {"description": "value"}, id="true-annotated"),
        pytest.param(
            False,
            {"description": "value"},
            (),
            {"description": "value", "not": {}},
            id="false-annotated",
        ),
        pytest.param(
            True,
            {},
            (Field(name="flag", node=TypedNode(type="boolean")),),
            {"properties": {"flag": {"type": "boolean"}}},
            id="true-with-properties",
        ),
    ],
)
def test_emit_pass_boolean_node_metadata_and_edits(
    boolean: bool,
    annotations: dict[str, Any],
    properties: tuple[Field, ...],
    expected: dict[str, Any],
) -> None:
    """Boolean nodes become object schemas when annotations or structural facts are added."""
    document = JsonSchemaReader().read(
        DereferencedSchema(jsonschema={"$schema": JSON_SCHEMA_DIALECT, "properties": {"value": boolean}})
    )
    node = document.root.properties[0].node
    if annotations:
        node = replace(node, annotations=annotations)
    if properties:
        node = replace(node, properties=properties)
    assert JsonSchemaEmitter().emit(SchemaDocument(root=node)) == expected
