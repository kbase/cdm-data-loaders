"""JSON Schema reader facts remain independent of target policy."""

from decimal import Decimal
from typing import Any, Final

import pytest
from jsonschema import Draft202012Validator

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.extensions import DEFAULT_EXTENSIONS, ExtensionSpec
from cdm_data_loaders.converters.core.ir import Field, Provenance, TypedNode
from cdm_data_loaders.converters.sources.json_schema.permissive import JsonSchemaReader
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema

DIALECT: Final = "https://json-schema.org/draft/2020-12/schema"


def test_read_pass_detected_validator() -> None:
    """Retain the Draft 2020-12 validator alongside the original dialect URI."""
    document = JsonSchemaReader().read(DereferencedSchema(jsonschema={"$schema": DIALECT, "type": "object"}))  # pyright: ignore[reportCallIssue]
    assert document.dialect == DIALECT
    assert document.jsonschema_validator_cls is Draft202012Validator


def test_read_pass_exact_tree() -> None:
    """Required presence and nullable type declarations are separate ordered facts."""
    document = JsonSchemaReader().read(
        DereferencedSchema(
            jsonschema={
                "$schema": DIALECT,
                "type": "object",
                "required": ["a", "not-declared"],
                "properties": {"a": {"type": ["string", "null"]}, "b": False},
                "additionalProperties": True,
            }
        )  # pyright: ignore[reportCallIssue]
    )
    assert document.root == TypedNode(
        type="object",
        nullable=False,
        declared_type="object",
        inferred_type="object",
        properties=(
            Field(
                name="a",
                node=TypedNode(
                    type="unknown",
                    nullable=True,
                    declared_type=("string", "null"),
                    source_keywords=("type",),
                    provenance=Provenance(source="json-schema", path=("properties", "a")),
                ),
                required=True,
            ),
            Field(
                name="b",
                node=TypedNode(
                    type="never", nullable=False, provenance=Provenance(source="json-schema", path=("properties", "b"))
                ),
            ),
        ),
        required_names=("a", "not-declared"),
        additional_properties=TypedNode(
            type="any", nullable=True, provenance=Provenance(source="json-schema", path=("additionalProperties",))
        ),
        annotations={"$schema": DIALECT},
        provenance=Provenance(source="json-schema"),
        source_keywords=("$schema", "type", "required", "properties", "additionalProperties"),
    )


def test_read_pass_constraints_branches_and_literal_data() -> None:
    """No schema traversal occurs inside enum, const, defaults, examples or extensions."""
    literal = {"$ref": "literal", "allOf": ["data"], "x-unregistered": None}
    constraints = {
        "minimum": Decimal("-2.5"),
        "maximum": 4,
        "exclusiveMinimum": -3,
        "exclusiveMaximum": 5,
        "multipleOf": Decimal("0.0000000000000000001"),
        "enum": [literal, None],
        "const": literal,
        "pattern": "^[a-z]$",
        "format": "custom",
        "contentEncoding": "base64",
        "minLength": 1,
    }
    schema = {
        "$schema": DIALECT,
        "properties": {
            "data": {
                **constraints,
                "default": literal,
                "examples": [literal],
                "anyOf": [True, {"type": "null"}],
                "oneOf": [{"type": "integer"}, False],
            }
        },
    }
    node = JsonSchemaReader().read(DereferencedSchema(jsonschema=schema)).root.properties[0].node  # pyright: ignore[reportCallIssue]
    assert node.type == "unknown"
    assert node.inferred_type == "string"
    assert node.constraints["multipleOf"] == Decimal("0.0000000000000000001")
    assert node.constraints["enum"] == ({"$ref": "literal", "allOf": ("data",), "x-unregistered": None}, None)
    assert node.any_of[0].type == "any"
    assert node.any_of[1].declared_type == "null"
    assert tuple(branch.type for branch in node.one_of) == ("integer", "never")
    assert node.annotations["default"] == node.constraints["const"]


def test_read_pass_tuple_dynamic_and_schema_keywords() -> None:
    """Draft 2020-12 tuple forms, dynamic properties and schema-valued keywords remain structured."""
    schema = {
        "$schema": DIALECT,
        "required": [],
        "properties": {
            "tuple": {
                "items": False,
                "prefixItems": [{"type": "integer"}],
                "contains": {"type": "string"},
            }
        },
        "patternProperties": {"^first": True, "^second": {"type": "number"}},
        "additionalProperties": {"type": "boolean"},
        "dependentSchemas": {"trigger": {"required": ["other"]}},
        "not": False,
    }
    root = JsonSchemaReader().read(DereferencedSchema(jsonschema=schema)).root  # pyright: ignore[reportCallIssue]
    assert root.required_names == ()
    assert tuple(root.pattern_properties) == ("^first", "^second")
    assert root.additional_properties.type == "boolean"
    node = root.properties[0].node
    assert node.items.type == "never"
    assert node.prefix_items[0].type == "integer"
    assert node.schema_keywords["contains"].type == "string"
    assert root.schema_maps["dependentSchemas"]["trigger"].required_names == ("other",)
    assert root.schema_keywords["not"].type == "never"


@pytest.mark.parametrize(
    "fragment",
    [
        {"$ref": "#/somewhere"},
        {"allOf": []},
        {"$dynamicRef": "#node"},
        {"items": 3},
        {"not": {"$ref": "bad"}},
    ],
    ids=["ref", "all-of", "dynamic-ref", "invalid-items", "nested-ref"],
)
def test_read_fail_unresolved_or_invalid(fragment: dict[str, Any]) -> None:
    """Defensive schema guards reject unresolved and malformed schema children."""
    with pytest.raises(ConversionError):
        JsonSchemaReader().read_node({"properties": {"bad": fragment}})


@pytest.mark.parametrize(
    "schema",
    [{}, DereferencedSchema(jsonschema={"$schema": DIALECT, "type": "array"}), True],  # pyright: ignore[reportCallIssue]
    ids=["raw-dict", "root-type", "boolean-root"],
)
def test_read_fail_document(schema: object) -> None:
    """Document inputs require a DereferencedSchema with an object-compatible root."""
    with pytest.raises(ConversionError):
        JsonSchemaReader().read(schema)  # type: ignore[arg-type]


def test_read_pass_custom_registry_and_empty_schemas() -> None:
    """Custom extensions and empty object subschemas need no nonempty required list."""
    registry = DEFAULT_EXTENSIONS.register(ExtensionSpec(namespace="x-owned", schema={"type": ["array", "null"]}))
    root = (
        JsonSchemaReader(extension_registry=registry)
        .read(
            DereferencedSchema(
                jsonschema={
                    "$schema": DIALECT,
                    "x-owned": None,
                    "properties": {
                        "any": True,
                        "unknown": {},
                    },
                }
            )  # pyright: ignore[reportCallIssue]
        )
        .root
    )
    assert root.extensions["x-owned"] is None
    assert root.properties[1].node.type == "unknown"


def test_read_pass_nullable_object_root() -> None:
    """Object-null union root schemas preserve nullable=True on the root node."""
    assert (
        JsonSchemaReader()
        .read(DereferencedSchema(jsonschema={"$schema": DIALECT, "type": ["object", "null"]}))  # pyright: ignore[reportCallIssue]
        .root.nullable
        is True
    )
