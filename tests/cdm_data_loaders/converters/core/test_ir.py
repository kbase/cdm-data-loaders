"""Target-independent schema model contracts."""

from collections.abc import Callable
from dataclasses import FrozenInstanceError, replace
from decimal import Decimal
from functools import partial
from typing import Any, Final
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from cdm_data_loaders.converters.core import ir
from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.ir import (
    NEVER_NODE,
    Field,
    NodeHints,
    Provenance,
    SchemaDocument,
    TypedNode,
    closed_object_node,
)
from cdm_data_loaders.converters.core.ir_values import freeze_mapping, freeze_value, mutable_value

METADATA_POSITIONS: Final = [
    pytest.param(partial(TypedNode, type="any"), "constraints", id="type-constraints"),
    pytest.param(partial(TypedNode, type="any"), "annotations", id="type-annotations"),
    pytest.param(partial(Field, name="value", node=TypedNode(type="any")), "annotations", id="field-annotations"),
    pytest.param(partial(SchemaDocument, root=TypedNode(type="any")), "annotations", id="document-annotations"),
]


@pytest.mark.parametrize(("constructor", "keyword"), METADATA_POSITIONS)
@pytest.mark.parametrize(
    ("namespace", "value"),
    [("x-pii", "bad"), ("x-unregistered", "bad"), ("x-pii", True)],
    ids=["invalid-known", "unknown", "valid-known"],
)
def test_ir_metadata_fail_extension_namespace(
    constructor: Callable[..., TypedNode | Field | SchemaDocument], keyword: str, namespace: str, value: str | bool
) -> None:
    """Schema-level extension keys must use the validated extensions mapping."""
    with pytest.raises(ConversionError, match=rf"{namespace}.*extensions"):
        constructor(**{keyword: {namespace: value}})


@pytest.mark.parametrize(("constructor", "keyword"), METADATA_POSITIONS)
def test_ir_metadata_pass_literal_extension_keys(
    constructor: Callable[..., TypedNode | Field | SchemaDocument], keyword: str
) -> None:
    """Literal data and unknown non-extension schema keywords remain unrestricted."""
    literal = {"x-pii": "bad", "nested": [{"x-unregistered": True}]}
    metadata = {"examples": [literal], "enum": [literal], "const": literal, "default": literal, "custom": literal}
    model = constructor(**{keyword: metadata}, extensions={"x-pii": True})
    assert mutable_value(getattr(model, keyword)) == metadata
    assert dict(model.extensions) == {"x-pii": True}


def test_schema_document_pass_owned_values_and_presence() -> None:
    """Field presence, nullable values and nested metadata remain independent."""
    values = {"enum": [{"amount": Decimal("1.2300")}], "const": None}
    node = TypedNode(type="number", nullable=True, constraints=values)
    document = SchemaDocument(
        root=TypedNode(type="object", properties=(Field(name="amount", node=node, required=True),))
    )
    values["enum"].clear()
    assert node.constraints == {"enum": ({"amount": Decimal("1.2300")},), "const": None}
    assert document.root.properties == (Field(name="amount", node=node, required=True),)
    with pytest.raises(TypeError):
        node.constraints["const"] = 1
    with pytest.raises(FrozenInstanceError):
        node.type = "string"


def test_schema_document_pass_post_init_freezes_annotations_once() -> None:
    """Document construction freezes annotations exactly once, not once per identity field."""
    root = TypedNode(type="any")
    with patch(
        "cdm_data_loaders.converters.core.ir._validate_frozen_mapping",
        wraps=ir._validate_frozen_mapping,  # noqa: SLF001
    ) as spy:
        SchemaDocument(root=root, name="n", dialect="d", identifier="i", annotations={"a": 1})
    assert spy.call_count == 1


@pytest.mark.parametrize(
    "value", [object(), {1: "bad"}, float("inf"), Decimal("NaN")], ids=["object", "key", "infinity", "nan"]
)
def test_freeze_value_fail_invalid(value: object) -> None:
    """Unsupported objects and non-finite numbers fail during construction."""
    with pytest.raises((TypeError, ValueError)):
        freeze_value(value)


def test_provenance_pass_owned_metadata() -> None:
    """Metadata preserves absent versus explicit null values."""
    metadata = {"description": None, "tags": ["one"]}
    provenance = Provenance(source="dlt", path=("tables", "entries"), metadata=metadata)
    metadata["tags"].append("two")
    assert provenance.metadata == {"description": None, "tags": ("one",)}
    assert "default" not in provenance.metadata


@pytest.mark.parametrize(
    "kwargs",
    [
        {"type": "bogus"},
        {"nullable": "yes"},
        {"inferred_type": []},
        {"hints": {}},
        {"declared_type": [1]},
        {"declared_type": 1},
        {"properties": [1]},
        {"properties": [Field(name="a", node=TypedNode(type="any")), Field(name="a", node=TypedNode(type="any"))]},
        {"required_names": [1]},
        {"items": 1},
        {"items": [1]},
        {"any_of": [1]},
        {"additional_properties": False},
        {"pattern_properties": {"name": {}}},
        {"schema_maps": {1: {}}},
        {"schema_maps": {"definitions": {1: TypedNode(type="any")}}},
        {"provenance": {}},
        {"source_keywords": [1]},
    ],
    ids=[
        "kind",
        "nullable",
        "inferred",
        "hints",
        "union-entry",
        "declaration",
        "property",
        "duplicate",
        "required",
        "item",
        "tuple-item",
        "branch",
        "additional",
        "pattern",
        "map-key",
        "map-value",
        "provenance",
        "keywords",
    ],
)
def test_typed_node_fail_invalid_fields(kwargs: dict[str, Any]) -> None:
    """Normal constructors reject malformed types and mutable model substitutes."""
    with pytest.raises(ValidationError):
        TypedNode(**{"type": "any", **kwargs})


@pytest.mark.parametrize(
    "kwargs",
    [
        {"logical_type": 1},
        {"precision": -1},
        {"scale": True},
        {"timezone": 1},
    ],
    ids=["logical-type", "negative-precision", "boolean-scale", "timezone"],
)
def test_node_hints_fail_invalid(kwargs: dict[str, Any]) -> None:
    """Logical hints validate values rather than coercing invalid inputs."""
    with pytest.raises(ValidationError):
        NodeHints(**kwargs)


@pytest.mark.parametrize(
    ("call", "error_type", "match"),
    [
        (partial(Provenance, source="bogus"), ValidationError, "source"),
        (partial(Provenance, source="dlt", path=(True,)), ValidationError, "path"),
        (partial(Field, name="name", node={}), ValidationError, "node"),
        (partial(SchemaDocument, root={}), ValidationError, "root"),
        (partial(SchemaDocument, root=TypedNode(type="any"), name=1), ValidationError, "name"),
        (partial(freeze_mapping, []), TypeError, "mapping"),
    ],
    ids=[
        "invalid-provenance-source",
        "invalid-provenance-paths",
        "invalid-field-node",
        "invalid-document-root",
        "invalid-document-name",
        "invalid-freeze-mapping",
    ],
)
def test_models_fail_invalid_envelopes_and_metadata(
    call: Callable[[], object], error_type: type[Exception], match: str
) -> None:
    """Envelope, field and source validation run during normal construction."""
    with pytest.raises(error_type, match=match):
        call()


def test_typed_node_pass_all_containers_owned() -> None:
    """All child sequences, schema maps and nested literals are deeply isolated."""
    child = TypedNode(type="null", nullable=True)
    children = [child]
    nested = {"child": child}
    node = TypedNode(
        type="array",
        items=children,
        prefix_items=children,
        any_of=children,
        one_of=children,
        pattern_properties=nested,
        schema_maps={"$defs": nested},
        schema_keywords={"not": child},
        annotations={"default": [1, {"value": Decimal("1.00")}], "null": None},
    )
    children.clear()
    nested.clear()
    assert node.items == node.prefix_items == node.any_of == node.one_of == (child,)
    assert node.schema_maps == {"$defs": {"child": child}}
    assert node.pattern_properties == {"child": child}
    assert node.schema_keywords == {"not": child}
    with pytest.raises(TypeError):
        node.schema_maps["$defs"]["child"] = child
    value = mutable_value(node.annotations)
    assert value == {"default": [1, {"value": Decimal("1.00")}], "null": None}
    value["default"].clear()
    assert node.annotations["default"] == (1, {"value": Decimal("1.00")})
    assert (freeze_value(1.5),) == (1.5,)


def test_ir_models_pass_slots_and_replace_revalidation() -> None:
    """All Converter IR dataclasses enforce __slots__ and revalidate on dataclasses.replace."""
    prov = Provenance("dlt", ("tables", 0))
    hints = NodeHints("string")
    node = TypedNode("string", nullable=True, hints=hints, provenance=prov)
    prop = Field("id", node, required=True, provenance=prov)
    doc = SchemaDocument(TypedNode("object", properties=(prop,)), "demo")
    for instance in (prov, hints, node, prop, doc):
        assert not hasattr(instance, "__dict__")
    updated = replace(node, nullable=False)
    assert updated.nullable is False
    with pytest.raises(ValidationError):
        replace(node, nullable="bad")  # type: ignore[arg-type]
    with pytest.raises(ConversionError, match="extensions"):
        replace(node, annotations={"x-pii": True})


def test_closed_object_node_defaults_and_overrides() -> None:
    """closed_object_node sets NEVER_NODE additional_properties and derives required_names unless overridden."""
    req_field = Field("id", TypedNode("string"), required=True)
    opt_field = Field("note", TypedNode("string"), required=False)

    derived = closed_object_node([req_field, opt_field], nullable=True)
    assert derived.additional_properties is NEVER_NODE
    assert derived.required_names == ("id",)
    assert derived.nullable is True

    explicit = closed_object_node([req_field, opt_field], required_names=())
    assert explicit.required_names == ()
