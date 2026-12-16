"""Pure schema-object checks for the Spark emitter."""

from dataclasses import replace
from decimal import Decimal
from typing import Any, Final

import pytest
from jsonschema import Draft7Validator, Draft202012Validator
from pyiceberg import types as iceberg_types
from pyiceberg.schema import Schema
from pyspark.sql.types import (
    BinaryType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from cdm_data_loaders.converters.core.extensions import DEFAULT_EXTENSIONS, ExtensionError, ExtensionSpec
from cdm_data_loaders.converters.core.ir import NodeHints, NodeType, SchemaDocument, TypedNode
from cdm_data_loaders.converters.core.metadata import (
    ConversionContext,
    get_known_jsonschema_keywords,
    metadata_keys_for,
)
from cdm_data_loaders.converters.emitters.pyspark import PySparkEmitter
from cdm_data_loaders.converters.exceptions.emitters.pyspark import PySparkEmitterError
from cdm_data_loaders.converters.sources.dlt import DltReader
from cdm_data_loaders.converters.sources.iceberg import IcebergReader
from cdm_data_loaders.converters.sources.json_schema.permissive import JsonSchemaReader
from cdm_data_loaders.validation.jsonschema.keywords import (
    REF_AND_IDENTITY_KEYWORDS,
    STRUCTURAL_OR_COMPOSITIONAL_KEYWORDS,
)
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema

DIALECT: Final = "https://json-schema.org/draft/2020-12/schema"


def _document(schema: dict[str, Any] | bool) -> SchemaDocument:
    """Wrap a fragment in an object-compatible JSON document."""
    return JsonSchemaReader().read(DereferencedSchema(jsonschema={"$schema": DIALECT, "properties": {"value": schema}}))  # pyright: ignore[reportCallIssue]


def test_emit_pass_json_round_trip() -> None:
    """Serialized emitted schemas deserialize through PySpark's native parser."""
    document = JsonSchemaReader().read(
        DereferencedSchema(
            jsonschema={
                "$schema": DIALECT,
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "tags": {"type": "array", "items": {"type": "string"}},
                    "metadata": {"type": "object", "additionalProperties": {"type": "string"}},
                },
                "required": ["id"],
            }
        )  # pyright: ignore[reportCallIssue]
    )
    emitted = PySparkEmitter().emit(document)

    assert StructType.fromJson(emitted.jsonValue()) == emitted


def test_emit_pass_nested_metadata_and_content_encoding() -> None:
    """Nested fields, selected metadata and content encoding produce the exact Spark schema."""
    source = {
        "$schema": DIALECT,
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
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))  # pyright: ignore[reportCallIssue]
    emitter = PySparkEmitter(extra_metadata_keywords=frozenset({"x-pii", "pattern"}))
    assert emitter.emit(document).jsonValue() == {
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


def test_emit_pass_union_and_dynamic_object_fallbacks() -> None:
    """Unions, enums, boolean branches and dynamic objects produce the exact Spark fallbacks."""
    source = {
        "$schema": DIALECT,
        "type": "object",
        "properties": {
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
        },
    }
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema=source))  # pyright: ignore[reportCallIssue]
    assert PySparkEmitter().emit(document).jsonValue() == {
        "type": "struct",
        "fields": [
            {"name": "declared", "type": "long", "nullable": True, "metadata": {}},
            {"name": "union", "type": "double", "nullable": True, "metadata": {}},
            {"name": "both", "type": "boolean", "nullable": True, "metadata": {}},
            {"name": "enum", "type": "long", "nullable": True, "metadata": {}},
            {"name": "unknown", "type": "string", "nullable": True, "metadata": {}},
            {"name": "boolean_branch", "type": "string", "nullable": True, "metadata": {}},
            {
                "name": "dynamic",
                "type": {"type": "map", "keyType": "string", "valueType": "long", "valueContainsNull": True},
                "nullable": True,
                "metadata": {},
            },
        ],
    }


@pytest.mark.parametrize(
    "declaration",
    [None, ["object", "null"]],
    ids=["inferred-object", "nullable-object"],
)
def test_emit_pass_root_union_and_inference(declaration: list[str] | None) -> None:
    """Struct emission accepts an inferred or nullable object without a facade declaration guard."""
    schema: dict[str, Any] = {"$schema": DIALECT, "properties": {"name": {"type": "string"}}}
    if declaration is not None:
        schema["type"] = declaration
    assert PySparkEmitter().emit(JsonSchemaReader().read(DereferencedSchema(jsonschema=schema))) == StructType(  # pyright: ignore[reportCallIssue]
        [StructField("name", StringType())]
    )


def test_conversion_context_pass_keyword_policy() -> None:
    """Metadata helpers exclude structural keywords and preserve recognized assertions and annotations."""
    validator = Draft202012Validator
    context = ConversionContext(
        validator_cls=validator,
        extra_metadata_keywords=frozenset({"pattern", "x-custom", "type", "$id", "typo"}),
    )
    known = get_known_jsonschema_keywords(validator)
    assert {"title", "description", "pattern"} <= known
    assert not known & REF_AND_IDENTITY_KEYWORDS
    assert context.metadata_keys == frozenset(known - STRUCTURAL_OR_COMPOSITIONAL_KEYWORDS)
    assert context.allowed_extra_metadata_keywords == frozenset({"pattern", "x-custom"})
    assert context.invalid_extra_metadata_keywords == frozenset({"type", "$id", "typo"})
    # ensure that exactly the same object is returned (i.e. that the caching functionality is working)
    assert metadata_keys_for(validator) is metadata_keys_for(validator)


def test_emit_pass_invalid_metadata_warns_once(caplog: pytest.LogCaptureFixture) -> None:
    """Use the reader's detected draft even when the document's dialect label is removed."""
    document = JsonSchemaReader().read(
        DereferencedSchema(
            jsonschema={
                "$schema": DIALECT,
                "properties": {
                    "nested": {"properties": {"value": {"type": "string", "typo": "ignored", "pattern": "a"}}}
                },
            }
        )  # pyright: ignore[reportCallIssue]
    )
    emitter = PySparkEmitter(extra_metadata_keywords=frozenset({"typo", "type", "properties", "$id", "pattern"}))
    result = emitter.emit(replace(document, dialect=None))
    assert result["nested"].dataType["value"].metadata == {"jsonschema": {"pattern": "a"}}
    assert caplog.text.count("Ignoring invalid extra_metadata_keywords") == 1
    assert "Draft202012Validator" in caplog.text


@pytest.mark.parametrize(
    ("annotations", "expected"),
    [
        ({}, {}),
        ({"title": "Title"}, {"jsonschema": {"title": "Title"}}),
        ({"description": "Description"}, {"comment": "Description"}),
        ({"description": None}, {"comment": None}),
        ({"title": None, "description": ""}, {"jsonschema": {"title": None}, "comment": ""}),
    ],
    ids=["absent", "title", "description", "null-description", "null-title-empty-description"],
)
def test_build_metadata_pass_annotation_presence(annotations: dict[str, Any], expected: dict[str, Any]) -> None:
    """Absent, null and empty annotations remain distinct."""
    node = TypedNode(type="string", annotations=annotations)
    assert PySparkEmitter().build_metadata(node, ConversionContext(validator_cls=Draft202012Validator)) == expected


def test_emit_pass_registered_extensions_and_metadata_isolation() -> None:
    """Registered extension payloads and exact decimals are copied without sharing mutable output."""
    registry = DEFAULT_EXTENSIONS.register(
        ExtensionSpec(
            namespace="x-custom",
            schema={"type": "object", "properties": {"values": {"type": "array"}}, "additionalProperties": False},
        )
    )
    schema = {
        "$schema": DIALECT,
        "title": "Root title",
        "properties": {
            "value": {
                "type": "string",
                "default": {"exact": Decimal("0.1000000000000000000001")},
                "examples": ["a", "b"],
                "x-custom": {"values": [1, None]},
            }
        },
    }
    with pytest.raises(ExtensionError):
        JsonSchemaReader().read(DereferencedSchema(jsonschema=schema))  # pyright: ignore[reportCallIssue]
    document = JsonSchemaReader(extension_registry=registry).read(DereferencedSchema(jsonschema=schema))  # pyright: ignore[reportCallIssue]
    emitter = PySparkEmitter(extra_metadata_keywords=frozenset({"x-custom", "examples", "default"}))
    expected = {
        "jsonschema": {
            "default": {"exact": Decimal("0.1000000000000000000001")},
            "examples": ["a", "b"],
            "x-custom": {"values": [1, None]},
        }
    }
    result = emitter.emit(document)
    assert result["value"].metadata == expected
    result["value"].metadata["jsonschema"]["x-custom"]["values"].append("changed")
    result["value"].metadata["jsonschema"]["examples"].clear()
    assert emitter.emit(document)["value"].metadata == expected


@pytest.mark.parametrize(
    ("kind", "hints", "expected"),
    [
        ("number", NodeHints(logical_type="decimal", precision=20, scale=8), DecimalType(20, 8)),
        ("number", NodeHints(logical_type="decimal"), DecimalType(38, 0)),
        ("integer", NodeHints(logical_type="wei"), DecimalType(38, 0)),
        ("integer", NodeHints(bit_width=16), IntegerType()),
        ("integer", NodeHints(bit_width=32), IntegerType()),
        ("integer", NodeHints(bit_width=64), LongType()),
        ("number", NodeHints(logical_type="float"), FloatType()),
        ("number", NodeHints(bit_width=32), FloatType()),
        ("number", NodeHints(bit_width=64), DoubleType()),
        ("string", NodeHints(logical_type="date"), DateType()),
        ("string", NodeHints(logical_type="binary"), BinaryType()),
        ("string", NodeHints(logical_type="fixed", length=12), BinaryType()),
        ("string", NodeHints(logical_type="timestamp", timezone=False), TimestampNTZType()),
        ("string", NodeHints(logical_type="timestamp", timezone=True), TimestampType()),
        ("string", NodeHints(logical_type="timestamp"), TimestampType()),
        ("string", NodeHints(logical_type="timestamp-without-tz"), TimestampNTZType()),
        ("string", NodeHints(logical_type="timestamp-with-tz"), TimestampType()),
        ("string", NodeHints(logical_type="uuid"), StringType()),
        ("string", NodeHints(logical_type="time"), StringType()),
    ],
    ids=[
        "decimal-explicit",
        "decimal-default",
        "wei",
        "int16",
        "int32",
        "int64",
        "float",
        "float-width",
        "double",
        "date",
        "binary",
        "fixed",
        "timestamp-naive",
        "timestamp-aware",
        "timestamp-default-tz",
        "naive",
        "aware",
        "uuid",
        "time",
    ],
)
def test_emit_node_pass_direct_logical_types(kind: NodeType, hints: NodeHints, expected: DataType) -> None:
    """Direct typed source hints retain logical values and conservative physical widths."""
    assert PySparkEmitter().emit_node(TypedNode(type=kind, hints=hints)) == expected


@pytest.mark.parametrize(
    ("precision", "scale"),
    [(0, 0), (39, 0), (2, 3)],
    ids=["zero-precision", "excessive-precision", "scale-above-precision"],
)
def test_emit_node_fail_unrepresentable_decimal(precision: int, scale: int) -> None:
    """Logical decimals outside Spark's precision limits raise instead of degrading to floating point."""
    node = TypedNode(type="number", hints=NodeHints(logical_type="decimal", precision=precision, scale=scale))
    with pytest.raises(PySparkEmitterError, match="Unsupported Spark decimal precision/scale"):
        PySparkEmitter().emit_node(node)


def test_emit_pass_json_multiple_of_scale_within_limit_uses_decimal() -> None:
    """A 'multipleOf' scale within Spark's precision limit produces a matching DecimalType."""
    document = _document({"multipleOf": Decimal("1e-38")})
    assert PySparkEmitter().emit(document).fields[0].dataType == DecimalType(38, 38)


def test_emit_pass_direct_dlt_document() -> None:
    """Dlt decimals, timestamp timezone hints, widths and metadata emit directly."""
    document = DltReader().read(
        {
            "records": {
                "columns": {
                    "id": {"data_type": "bigint", "precision": 32, "nullable": False},
                    "amount": {"data_type": "decimal", "precision": 20, "scale": 8, "description": "Exact"},
                    "local": {"data_type": "timestamp", "timezone": False},
                    "aware": {"data_type": "timestamp", "timezone": True},
                    "binary": {"data_type": "binary"},
                    "unknown": {"data_type": "json"},
                }
            }
        }
    )["records"]
    assert PySparkEmitter().emit(document).jsonValue() == {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": False, "metadata": {}},
            {"name": "amount", "type": "decimal(20,8)", "nullable": True, "metadata": {"comment": "Exact"}},
            {"name": "local", "type": "timestamp_ntz", "nullable": True, "metadata": {}},
            {"name": "aware", "type": "timestamp", "nullable": True, "metadata": {}},
            {"name": "binary", "type": "binary", "nullable": True, "metadata": {}},
            {"name": "unknown", "type": "string", "nullable": True, "metadata": {}},
        ],
    }


def test_emit_pass_direct_iceberg_document() -> None:
    """Iceberg field metadata and typed map keys remain separate from node type facts."""
    document = IcebergReader().read(
        Schema(
            iceberg_types.NestedField(1, "amount", iceberg_types.DecimalType(12, 4), required=True, doc="Amount"),
            iceberg_types.NestedField(
                2,
                "lookup",
                iceberg_types.MapType(
                    3, iceberg_types.IntegerType(), 4, iceberg_types.TimestampType(), value_required=True
                ),
            ),
            iceberg_types.NestedField(
                5, "values", iceberg_types.ListType(6, iceberg_types.FloatType(), element_required=True)
            ),
        )
    )
    assert PySparkEmitter().emit(document).jsonValue() == {
        "type": "struct",
        "fields": [
            {"name": "amount", "type": "decimal(12,4)", "nullable": False, "metadata": {"comment": "Amount"}},
            {
                "name": "lookup",
                "type": {"type": "map", "keyType": "integer", "valueType": "timestamp_ntz", "valueContainsNull": True},
                "nullable": True,
                "metadata": {"comment": None},
            },
            {
                "name": "values",
                "type": {"type": "array", "elementType": "float", "containsNull": True},
                "nullable": True,
                "metadata": {"comment": None},
            },
        ],
    }


def test_emit_node_pass_explicit_context_and_branch_metadata() -> None:
    """An explicit context controls metadata without copying annotations from a selected combiner branch."""
    document = _document(
        {"title": "Outer", "oneOf": [{"type": "integer", "title": "Inner", "description": "Branch"}], "default": 1}
    )
    context = ConversionContext(validator_cls=Draft7Validator, extra_metadata_keywords=frozenset({"default"}))
    actual = PySparkEmitter().emit_node(document.root, context)
    assert actual.jsonValue() == {
        "type": "struct",
        "fields": [
            {
                "name": "value",
                "type": "long",
                "nullable": True,
                "metadata": {"jsonschema": {"title": "Outer", "default": 1}},
            }
        ],
    }
