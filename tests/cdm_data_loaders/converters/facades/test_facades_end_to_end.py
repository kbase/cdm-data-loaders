"""Cross-component conversion contracts without services or Spark sessions."""

import json
from collections import UserDict
from collections.abc import Callable
from dataclasses import FrozenInstanceError
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import yaml
from frozendict import frozendict
from pydantic import ValidationError
from pyiceberg.schema import Schema
from pyiceberg.types import DecimalType, NestedField
from pyspark.sql.types import StringType

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.extensions import (
    DEFAULT_EXTENSIONS,
    ExtensionError,
    ExtensionRegistry,
    ExtensionSpec,
)
from cdm_data_loaders.converters.core.ir import Field, TypedNode
from cdm_data_loaders.converters.emitters.json_schema.common import JSON_SCHEMA_DIALECT
from cdm_data_loaders.converters.emitters.json_schema.emitter import JsonSchemaEmitter
from cdm_data_loaders.converters.emitters.pyspark import PySparkEmitter
from cdm_data_loaders.converters.exceptions.facades.dlt_to_jsonschema import DltToJSONSchemaError
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_dlt import (
    InvalidJSONSchemaError as InvalidDltSchemaError,
)
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_dlt import JSONSchemaToDltError
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_pyarrow import (
    InvalidJSONSchemaError as InvalidArrowSchemaError,
)
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_pyarrow import JSONSchemaToPyArrowError
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_pyspark import (
    InvalidJSONSchemaError as InvalidSparkSchemaError,
)
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_pyspark import JSONSchemaToPySparkError
from cdm_data_loaders.converters.facades.dlt_to_jsonschema import DltToJSONSchema
from cdm_data_loaders.converters.facades.jsonschema_to_dlt import JSONSchemaToDlt
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import JSONSchemaToPyArrow
from cdm_data_loaders.converters.facades.jsonschema_to_pyspark import JSONSchemaToPySpark
from cdm_data_loaders.converters.facades.pyiceberg_to_jsonschema import (
    convert_field,
    convert_type,
    table_to_json_schema,
)
from cdm_data_loaders.converters.sources.dlt import DltReader
from cdm_data_loaders.converters.sources.iceberg import IcebergReader
from cdm_data_loaders.converters.sources.json_schema.permissive import JsonSchemaReader
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema
from tests.cdm_data_loaders.converters._helpers import base_object_schema
from tests.helpers.iceberg_catalog import make_iceberg_table as make_table


def test_facades_end_to_end_pass_json_to_dlt_nested_tables() -> None:
    """The public JSON-to-dlt route emits nested tables and preserves content encoding behavior."""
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
    assert JSONSchemaToDlt(schema_name="records", write_disposition="replace").convert(source) == {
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


def test_facades_end_to_end_pass_json_to_spark_nested_metadata() -> None:
    """The public JSON-to-Spark route emits nested fields and selected metadata."""
    source = {
        "$schema": JSON_SCHEMA_DIALECT,
        "type": "object",
        "required": ["id", "nested"],
        "properties": {
            "id": {
                "type": "integer",
                "minimum": 0,
                "maximum": 100,
                "title": "Identifier",
                "description": "id",
                "x-pii": True,
            },
            "nested": {
                "type": "object",
                "required": ["name"],
                "properties": {"name": {"type": "string", "pattern": "^[a-z]+$"}},
            },
            "tags": {"type": "array", "items": {"type": ["string", "null"]}},
            "amount": {"type": "number", "multipleOf": 0.01},
            "at": {"type": "string", "format": "date-time"},
            "blob": {"type": "string", "contentEncoding": "base64"},
        },
    }
    converter = JSONSchemaToPySpark(extra_metadata_keywords=frozenset({"x-pii", "pattern"}))
    assert converter.convert(source).jsonValue() == {
        "type": "struct",
        "fields": [
            {
                "name": "id",
                "type": "integer",
                "nullable": False,
                "metadata": {"jsonschema": {"x-pii": True, "title": "Identifier"}, "comment": "id"},
            },
            {
                "name": "nested",
                "type": {
                    "type": "struct",
                    "fields": [
                        {
                            "name": "name",
                            "type": "string",
                            "nullable": False,
                            "metadata": {"jsonschema": {"pattern": "^[a-z]+$"}},
                        }
                    ],
                },
                "nullable": False,
                "metadata": {},
            },
            {
                "name": "tags",
                "type": {"type": "array", "elementType": "string", "containsNull": True},
                "nullable": True,
                "metadata": {},
            },
            {"name": "amount", "type": "decimal(38,2)", "nullable": True, "metadata": {}},
            {"name": "at", "type": "timestamp", "nullable": True, "metadata": {}},
            {"name": "blob", "type": "string", "nullable": True, "metadata": {}},
        ],
    }


def test_facades_end_to_end_pass_dlt_to_json_forest() -> None:
    """The public dlt-to-JSON route emits all roots with nested children and source hints."""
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
    assert DltToJSONSchema().convert(source) == {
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


def test_facades_end_to_end_pass_iceberg_to_json_table() -> None:
    """The public Iceberg-to-JSON route emits field types and table metadata."""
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
    assert table_to_json_schema(table, identifier) == {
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


@pytest.mark.parametrize("converter_type", [JSONSchemaToPySpark, PySparkEmitter], ids=["facade", "direct-emitter"])
@pytest.mark.parametrize(
    ("options", "date_type", "datetime_type"),
    [
        ({"format_map": frozendict()}, "string", "string"),
        ({"format_map": {"date-time": StringType()}}, "date", "string"),
        ({}, "date", "timestamp"),
    ],
    ids=["empty-frozen-map", "override-keeps-known-defaults", "omitted-map-uses-builtins"],
)
def test_facades_end_to_end_pass_spark_format_map(
    converter_type: type[JSONSchemaToPySpark] | type[PySparkEmitter],
    options: dict[str, object],
    date_type: str,
    datetime_type: str,
) -> None:
    """Facade and direct emission preserve explicit empty maps, overrides and default formats."""
    source = {
        "$schema": JSON_SCHEMA_DIALECT,
        "type": "object",
        "properties": {
            "date": {"type": "string", "format": "date"},
            "datetime": {"type": "string", "format": "date-time"},
        },
    }
    converter = converter_type.model_validate(options)
    result = (
        converter.convert(source)
        if isinstance(converter, JSONSchemaToPySpark)
        else converter.emit(JsonSchemaReader().read(DereferencedSchema(jsonschema=source)))
    )
    assert result.jsonValue() == {
        "type": "struct",
        "fields": [
            {"name": "date", "type": date_type, "nullable": True, "metadata": {}},
            {"name": "datetime", "type": datetime_type, "nullable": True, "metadata": {}},
        ],
    }


@pytest.mark.parametrize("converter_type", [JSONSchemaToPySpark, PySparkEmitter], ids=["facade", "direct-emitter"])
@pytest.mark.parametrize("value", [{}, UserDict()], ids=["empty-dict", "empty-user-dict"])
def test_facades_end_to_end_fail_spark_empty_mutable_format_map(
    converter_type: type[JSONSchemaToPySpark] | type[PySparkEmitter], value: object
) -> None:
    """Empty mutable maps fail the frozendict field requirement for both Spark entry points."""
    with pytest.raises(ValidationError) as error:
        converter_type.model_validate({"format_map": value})
    assert [(item["loc"], item["type"]) for item in error.value.errors()] == [(("format_map",), "is_instance_of")]


def test_facades_end_to_end_pass_supported_json_dlt_json() -> None:
    """The supported required scalar subset retains structure through JSON, dlt and JSON."""
    source = {
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:records",
        "title": "records",
        "type": "object",
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}},
        "required": ["id", "name"],
        "additionalProperties": False,
    }
    stored = JSONSchemaToDlt(schema_name="records").convert(source)
    assert stored == {
        "name": "records",
        "version": 1,
        "engine_version": 11,
        "previous_hashes": [],
        "tables": {
            "records": {
                "name": "records",
                "columns": {
                    "id": {"name": "id", "data_type": "bigint", "nullable": False},
                    "name": {"name": "name", "data_type": "text", "nullable": False},
                },
                "write_disposition": "append",
                "resource": "records",
            }
        },
    }
    assert DltToJSONSchema().convert(stored) == {"records": source}


@pytest.mark.parametrize(
    ("hints", "spark_type", "json_hints"),
    [
        ({}, "decimal(38,0)", {"data_type": "decimal"}),
        ({"precision": None, "scale": None}, "decimal(38,0)", {"data_type": "decimal"}),
        ({"precision": 20, "scale": 8}, "decimal(20,8)", {"data_type": "decimal", "precision": 20, "scale": 8}),
        ({"scale": 2}, "decimal(38,2)", {"data_type": "decimal", "precision": None, "scale": 2}),
        ({"precision": 10, "scale": 0}, "decimal(10,0)", {"data_type": "decimal", "precision": 10, "scale": 0}),
    ],
    ids=["absent", "null", "precise", "scale-only", "zero-scale"],
)
def test_facades_end_to_end_pass_dlt_spark_precision(
    hints: dict[str, Any], spark_type: str, json_hints: dict[str, Any]
) -> None:
    """Direct dlt-to-Spark composition preserves numeric precision instead of decimal string encoding."""
    source = {"records": {"columns": {"amount": {"data_type": "decimal", "nullable": False, **hints}}}}
    document = DltReader().read(source)["records"]
    assert PySparkEmitter().emit(document).jsonValue() == {
        "type": "struct",
        "fields": [{"name": "amount", "type": spark_type, "nullable": False, "metadata": {}}],
    }
    assert DltToJSONSchema().convert(source)["records"] == {
        "$schema": JSON_SCHEMA_DIALECT,
        "$id": "urn:dlt:records",
        "title": "records",
        "type": "object",
        "properties": {
            "amount": {
                "type": "string",
                "pattern": r"^-?\d+(\.\d+)?$",
                "x-dlt": json_hints,
            }
        },
        "required": ["amount"],
        "additionalProperties": False,
    }


@pytest.mark.parametrize("preserve", [True, False], ids=["keep", "drop"])
def test_facades_end_to_end_pass_registered_dlt_hints(preserve: bool) -> None:
    """Registered custom dlt hints convert cleanly and honor preserve_unknown_hints."""
    source = {"records": {"columns": {"id": {"data_type": "bigint", "nullable": False, "x-owner": "lab"}}}}
    registry = DEFAULT_EXTENSIONS.extend_payload("x-dlt", {"x-owner": {"type": "string", "enum": ["lab"]}})
    result = DltToJSONSchema(preserve_unknown_hints=preserve, extension_registry=registry).convert(source)
    expected = {"type": "integer", **({"x-dlt": {"x-owner": "lab"}} if preserve else {})}
    assert result["records"]["properties"] == {"id": expected}


@pytest.mark.parametrize("preserve", [True, False], ids=["keep", "drop"])
@pytest.mark.parametrize(
    ("use_registered_contract", "owner_value"),
    [
        pytest.param(False, "lab", id="unregistered-hint"),
        pytest.param(True, "unregistered-value", id="invalid-registered-enum"),
    ],
)
def test_facades_end_to_end_fail_registered_dlt_hints(
    preserve: bool,
    use_registered_contract: bool,
    owner_value: str,
) -> None:
    """Custom dlt hints fail without registration or when violating registered enum contracts."""
    source = {"records": {"columns": {"id": {"data_type": "bigint", "nullable": False, "x-owner": owner_value}}}}
    registry = (
        DEFAULT_EXTENSIONS.extend_payload("x-dlt", {"x-owner": {"type": "string", "enum": ["lab"]}})
        if use_registered_contract
        else DEFAULT_EXTENSIONS
    )
    with pytest.raises(DltToJSONSchemaError, match="Invalid x-dlt") as caught:
        DltToJSONSchema(preserve_unknown_hints=preserve, extension_registry=registry).convert(source)
    assert isinstance(caught.value.__cause__, ExtensionError)
    assert caught.value.__cause__.__cause__ is not None


def _build_vendor_converter(
    route: str,
    *,
    registered: bool,
) -> tuple[ExtensionRegistry, JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow]:
    """Construct an extension registry and forward facade converter for the given route."""
    if registered:
        contract: dict[str, Any] = {
            "type": "object",
            "properties": {"classification": {"enum": ["public"]}},
            "required": ["classification"],
            "additionalProperties": False,
        }
        registry = DEFAULT_EXTENSIONS.register(ExtensionSpec(namespace="x-vendor", schema=contract))
        contract["properties"].clear()
        if route == "dlt":
            return registry, JSONSchemaToDlt(schema_name="records", extension_registry=registry)
        if route == "spark":
            return registry, JSONSchemaToPySpark(
                extension_registry=registry,
                extra_metadata_keywords=frozenset({"x-vendor"}),
            )
        return registry, JSONSchemaToPyArrow(
            extension_registry=registry,
            extra_metadata_keywords=frozenset({"x-vendor"}),
        )
    if route == "dlt":
        return DEFAULT_EXTENSIONS, JSONSchemaToDlt(schema_name="records")
    if route == "spark":
        return DEFAULT_EXTENSIONS, JSONSchemaToPySpark()
    return DEFAULT_EXTENSIONS, JSONSchemaToPyArrow()


@pytest.mark.parametrize("route", ["dlt", "spark", "arrow"], ids=["json-dlt", "json-spark", "json-arrow"])
def test_facades_end_to_end_pass_registered_namespace(route: str) -> None:
    """Facade constructors retain immutable explicit extension contracts and emit valid vendor metadata."""
    registry, converter = _build_vendor_converter(route, registered=True)
    source: dict[str, Any] = {
        "$schema": JSON_SCHEMA_DIALECT,
        "type": "object",
        "properties": {
            "name": {"type": "string", "x-vendor": {"classification": "public"}},
        },
    }
    result = converter.convert(source)
    if route == "dlt":
        assert result["tables"]["records"]["columns"] == {
            "name": {"name": "name", "data_type": "text", "nullable": True},
        }
    elif route == "spark":
        assert result.jsonValue() == {
            "type": "struct",
            "fields": [
                {
                    "name": "name",
                    "type": "string",
                    "nullable": True,
                    "metadata": {"jsonschema": {"x-vendor": {"classification": "public"}}},
                }
            ],
        }
    else:
        assert json.loads(result.field("name").metadata[b"jsonschema"]) == {"x-vendor": {"classification": "public"}}
    assert converter.extension_registry is registry
    with pytest.raises(FrozenInstanceError):
        registry.specs = ()
    with pytest.raises(ValidationError, match="frozen"):
        converter.extension_registry = DEFAULT_EXTENSIONS


@pytest.mark.parametrize("route", ["dlt", "spark", "arrow"], ids=["json-dlt", "json-spark", "json-arrow"])
@pytest.mark.parametrize(
    ("registered", "payload", "match", "has_nested_cause"),
    [
        pytest.param(False, {"classification": "public"}, "Unregistered extension", False, id="unregistered-namespace"),
        pytest.param(True, {"classification": "private"}, "Invalid x-vendor", True, id="invalid-enum-value"),
        pytest.param(
            True,
            {"classification": "public", "extra": True},
            "Invalid x-vendor",
            True,
            id="unexpected-additional-property",
        ),
    ],
)
def test_facades_end_to_end_fail_registered_namespace(
    route: str,
    registered: bool,
    payload: dict[str, Any],
    match: str,
    has_nested_cause: bool,
) -> None:
    """Forward facades reject unregistered vendor namespaces and payloads violating registered contracts."""
    _, converter = _build_vendor_converter(route, registered=registered)
    source: dict[str, Any] = {
        "$schema": JSON_SCHEMA_DIALECT,
        "type": "object",
        "properties": {
            "name": {"type": "string", "x-vendor": payload},
        },
    }
    with pytest.raises(ConversionError, match=match) as caught:
        converter.convert(source)
    assert isinstance(caught.value.__cause__, ExtensionError)
    if has_nested_cause:
        assert caught.value.__cause__.__cause__ is not None


@pytest.mark.parametrize(
    ("converter", "error_type"),
    [
        (JSONSchemaToDlt(schema_name="records"), JSONSchemaToDltError),
        (JSONSchemaToPySpark(), JSONSchemaToPySparkError),
        (JSONSchemaToPyArrow(), JSONSchemaToPyArrowError),
    ],
    ids=["dlt", "spark", "arrow"],
)
@pytest.mark.parametrize(
    "extensions",
    [{"x-pii": "yes"}, {"x-vendor": True}, {"x-dlt": {"custom": True}}, {"x-xsv-config": {"typo": True}}],
    ids=["invalid-builtin", "unregistered", "unknown-dlt-hint", "invalid-xsv"],
)
def test_facades_end_to_end_fail_invalid_extensions(
    converter: JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow,
    error_type: type[ConversionError],
    extensions: dict[str, Any],
) -> None:
    """All forward facades validate extension data even when metadata is not selected."""
    source = {"$schema": JSON_SCHEMA_DIALECT, "properties": {"value": {"type": "string", **extensions}}}
    with pytest.raises(error_type) as caught:
        converter.convert(source)
    assert isinstance(caught.value.__cause__, ExtensionError)


@pytest.mark.parametrize(
    ("converter", "_name", "target", "missing_type", "error_type"),
    [
        pytest.param(
            JSONSchemaToDlt(schema_name="records"),
            "JSONSchemaToDlt",
            "a dlt table",
            InvalidDltSchemaError,
            JSONSchemaToDltError,
            id="dlt",
        ),
        pytest.param(
            JSONSchemaToPySpark(),
            "JSONSchemaToPySpark",
            "a StructType",
            InvalidSparkSchemaError,
            JSONSchemaToPySparkError,
            id="spark",
        ),
        pytest.param(
            JSONSchemaToPyArrow(),
            "JSONSchemaToPyArrow",
            "a struct schema",
            InvalidArrowSchemaError,
            JSONSchemaToPyArrowError,
            id="arrow",
        ),
    ],
)
@pytest.mark.parametrize(
    "guard_case",
    ["missing-dialect", "non-object-root", "invalid-json-string"],
    ids=["missing-dialect", "non-object-root", "invalid-json-string"],
)
def test_facades_end_to_end_fail_exact_root_guards(
    converter: JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow,
    _name: str,
    target: str,
    missing_type: type[ConversionError],
    error_type: type[ConversionError],
    guard_case: str,
) -> None:
    """Public root messages, missing-dialect exception identities, and invalid JSON errors remain stable."""
    if guard_case == "missing-dialect":
        with pytest.raises(missing_type, match=r"missing the \$schema keyword"):
            converter.convert({"type": "object"})
    elif guard_case == "non-object-root":
        with pytest.raises(error_type) as caught:
            converter.convert({"$schema": JSON_SCHEMA_DIALECT, "type": ["object", "null"], "x-unregistered": True})
        assert str(caught.value) == f"Root schema must be of type 'object' to map to {target}, got: ['object', 'null']"
    else:
        with pytest.raises(json.JSONDecodeError):
            converter.convert_from_string("type: object")


@pytest.mark.parametrize(
    ("converter", "error_type"),
    [
        (JSONSchemaToDlt(schema_name="records"), JSONSchemaToDltError),
        (JSONSchemaToPySpark(), JSONSchemaToPySparkError),
        (JSONSchemaToPyArrow(), JSONSchemaToPyArrowError),
    ],
    ids=["dlt", "spark", "arrow"],
)
@pytest.mark.parametrize(
    "root_type",
    ["string", "array", "integer", "number", "boolean", "null", ["object", "null"]],
    ids=["string", "array", "integer", "number", "boolean", "null", "nullable-object"],
)
def test_facades_end_to_end_fail_non_object_root_type(
    converter: JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow,
    error_type: type[ConversionError],
    root_type: str | list[str],
) -> None:
    """All forward facades reject any root schema whose declared 'type' isn't literally 'object'."""
    schema = base_object_schema(type=root_type)
    with pytest.raises(error_type, match="must be of type 'object'"):
        converter.convert(schema)


@pytest.mark.parametrize(
    ("converter", "error_type"),
    [
        (JSONSchemaToDlt(schema_name="records"), JSONSchemaToDltError),
        (JSONSchemaToPySpark(), JSONSchemaToPySparkError),
        (JSONSchemaToPyArrow(), JSONSchemaToPyArrowError),
    ],
    ids=["dlt", "spark", "arrow"],
)
@pytest.mark.parametrize(
    ("override", "match"),
    [
        pytest.param({"$ref": "#/$defs/Foo"}, r"Unable to resolve \$ref", id="ref"),
        pytest.param(
            {"allOf": [{"type": "string"}]},
            r"Root schema must be of type 'object'|Incompatible non-object branch shape",
            id="all-of",
        ),
    ],
)
def test_facades_end_to_end_fail_unresolved_references(
    converter: JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow,
    error_type: type[ConversionError],
    override: dict[str, Any],
    match: str,
) -> None:
    """All forward facades reject unresolvable $ref or non-object allOf schemas."""
    schema = base_object_schema(**override)
    del schema["type"]
    with pytest.raises(error_type, match=match):
        converter.convert(schema)


@pytest.mark.parametrize(
    "converter",
    [
        JSONSchemaToDlt(schema_name="records"),
        JSONSchemaToPySpark(),
        JSONSchemaToPyArrow(),
    ],
    ids=["dlt", "spark", "arrow"],
)
@pytest.mark.parametrize(
    ("suffix", "dumper"),
    [(".json", json.dumps), (".yaml", yaml.safe_dump)],
    ids=["json", "yaml"],
)
def test_facades_end_to_end_pass_convert_from_string_and_file(
    tmp_path: Path,
    converter: JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow,
    suffix: str,
    dumper: Callable[[dict[str, Any]], str],
) -> None:
    """convert_from_string and convert_from_file work identically across all forward facades."""
    schema = base_object_schema(properties={"id": {"type": "integer"}})
    path = tmp_path / f"schema{suffix}"
    path.write_text(dumper(schema))
    expected = converter.convert(schema)
    assert converter.convert_from_string(json.dumps(schema)) == expected
    assert converter.convert_from_file(str(path)) == expected


@pytest.mark.parametrize(
    "converter",
    [
        JSONSchemaToDlt(schema_name="records"),
        JSONSchemaToPySpark(),
        JSONSchemaToPyArrow(),
    ],
    ids=["dlt", "spark", "arrow"],
)
def test_facades_end_to_end_fail_convert_from_missing_file(
    tmp_path: Path,
    converter: JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow,
) -> None:
    """convert_from_file raises FileNotFoundError when the schema file is missing."""
    with pytest.raises(FileNotFoundError):
        converter.convert_from_file(str(tmp_path / "does_not_exist.json"))


@pytest.mark.parametrize(
    ("converter", "error_type"),
    [
        (JSONSchemaToDlt(schema_name="records"), JSONSchemaToDltError),
        (JSONSchemaToPySpark(), JSONSchemaToPySparkError),
        (JSONSchemaToPyArrow(), JSONSchemaToPyArrowError),
    ],
    ids=["dlt", "spark", "arrow"],
)
@pytest.mark.parametrize("keyword", ["$ref", "$dynamicRef"], ids=["ref", "dynamic"])
def test_facades_end_to_end_fail_references_in_ignored_branches(
    converter: JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow,
    error_type: type[ConversionError],
    keyword: str,
) -> None:
    """Reader validation rejects unresolvable or dynamic reference branches even when target dispatch would ignore them."""
    source = {
        "$schema": JSON_SCHEMA_DIALECT,
        "properties": {
            "value": {
                "type": "string",
                "oneOf": [{"type": "string"}, {keyword: "#/$defs/hidden"}],
            }
        },
    }
    with pytest.raises(error_type, match=r"[Uu]nresolved|Unable to resolve"):
        converter.convert(source)


@pytest.mark.parametrize("required", [True, False], ids=["required", "optional"])
@pytest.mark.parametrize("default", [None, Decimal("0.1000000000000000001")], ids=["null-default", "exact-default"])
def test_facades_end_to_end_pass_iceberg_fragments(required: bool, default: Decimal | None) -> None:
    """Public fragment APIs preserve exact decimal metadata and optional wrapper placement."""
    source = NestedField(1, "amount", DecimalType(38, 19), required=required, initial_default=default, doc="amount")
    scalar = {
        "type": "string",
        "pattern": r"^-?\d{1,19}(\.\d{1,19})?$",
        "x-iceberg": {"logical_type": "decimal", "precision": 38, "scale": 19},
    }
    metadata: dict[str, Any] = {"field_id": 1, "required": required}
    if default is not None:
        metadata["initial_default"] = default
    expected = (
        {**scalar, "x-iceberg": {**scalar["x-iceberg"], **metadata}}
        if required
        else {
            "anyOf": [scalar, {"type": "null"}],
            "x-iceberg": metadata,
        }
    )
    expected["description"] = "amount"
    assert convert_type(source.field_type) == scalar
    assert JsonSchemaEmitter().emit_node(IcebergReader().read_node(source.field_type)) == scalar
    assert convert_field(source) == expected
    assert JsonSchemaEmitter().emit_field(IcebergReader().read_field(source)) == expected


@pytest.mark.parametrize(
    ("node", "field", "expected"),
    [
        (
            JsonSchemaReader().read_node(source=True),
            Field(name="value", node=JsonSchemaReader().read_node(source=True)),
            True,
        ),
        (
            JsonSchemaReader().read_node(source=False),
            Field(name="value", node=JsonSchemaReader().read_node(source=False)),
            False,
        ),
        (
            JsonSchemaReader().read_node({"type": "integer"}),
            Field(name="value", node=JsonSchemaReader().read_node({"type": "integer"})),
            {"type": "integer"},
        ),
        (
            TypedNode(type="string"),
            Field(name="value", node=TypedNode(type="string")),
            {"type": "string"},
        ),
        (
            DltReader()
            .read({"records": {"columns": {"id": {"data_type": "bigint", "nullable": False}}}})["records"]
            .root.properties[0]
            .node,
            DltReader()
            .read({"records": {"columns": {"id": {"data_type": "bigint", "nullable": False}}}})["records"]
            .root.properties[0],
            {"type": "integer"},
        ),
    ],
    ids=["json-true", "json-false", "json-integer", "ir-string", "dlt-bigint"],
)
def test_facades_end_to_end_pass_fragment_sources_and_aliases(
    node: TypedNode,
    field: Field,
    expected: bool | dict[str, Any],
) -> None:
    """Fragment APIs select source policy and facade helper exports retain emitter ownership."""
    emitter = JsonSchemaEmitter()
    assert emitter.emit_node(node) == expected
    assert emitter.emit_field(field) == expected


@pytest.mark.parametrize(
    "facade",
    [JSONSchemaToDlt, JSONSchemaToPySpark, JSONSchemaToPyArrow, DltToJSONSchema],
    ids=["dlt", "spark", "arrow", "dlt-to-jsonschema"],
)
@pytest.mark.parametrize("value", [None, True, "registry", {"specs": []}], ids=["null", "boolean", "string", "mapping"])
def test_facades_end_to_end_fail_registry_constructor(
    facade: type[JSONSchemaToDlt | JSONSchemaToPySpark | JSONSchemaToPyArrow | DltToJSONSchema],
    value: object,
) -> None:
    """Facade constructors must not silently accept arbitrary registry substitutes."""
    with pytest.raises(ValidationError):
        facade(**({"schema_name": "records"} if facade is JSONSchemaToDlt else {}), extension_registry=value)
