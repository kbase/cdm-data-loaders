"""Tests for external field-definition loading and interpolation."""

from pathlib import Path
from typing import Final

import pyarrow as pa
import pytest
import yaml
from pydantic import ValidationError

from cdm_data_loaders.converters.core.field_definitions import (
    apply_field_definitions,
    apply_field_definitions_to_documents,
    load_field_definitions,
)
from cdm_data_loaders.converters.core.ir import Field, SchemaDocument, TypedNode
from cdm_data_loaders.converters.facades.xsd_to_pyarrow import XsdToPyArrow
from cdm_data_loaders.converters.sources.xsd import XsdReader
from tests.helpers.paths_and_constants import BASE_DIR
from tests.helpers.pyarrow_spec import load_module

UNIREF_XSD: Final[Path] = (
    BASE_DIR / "specs" / "schema_converters" / "xsd_to_pyarrow" / "examples" / "uniref" / "uniref.xsd"
)


def _write_definitions(tmp_path: Path, definitions: object) -> Path:
    """Write a definitions fixture and return its path.

    :param Path tmp_path: Temporary test directory.
    :param object definitions: YAML-serializable definitions fixture.
    :return Path: Definitions file path.
    """
    path = tmp_path / "definitions.yaml"
    path.write_text(yaml.safe_dump(definitions), encoding="utf-8")
    return path


def test_load_field_definitions_pass_returns_immutable_mapping(tmp_path: Path) -> None:
    """A valid YAML definitions file loads as an immutable path-to-description mapping."""
    definitions = load_field_definitions(_write_definitions(tmp_path, {"name": "Cluster name"}))
    assert definitions == {"name": "Cluster name"}
    with pytest.raises(TypeError, match="'frozendict' object doesn't support item assignment"):
        definitions["name"] = "Changed"  # pyright: ignore[reportIndexIssue]


@pytest.mark.parametrize(
    ("definitions", "error_type", "match"),
    [
        pytest.param({"name": ""}, ValidationError, "String should have at least 1 character", id="empty-definition"),
        pytest.param(
            {"name": "   "},
            ValidationError,
            "String should have at least 1 character",
            id="whitespace-definition",
        ),
        pytest.param({"name": 1}, ValidationError, "Input should be a valid string", id="non-string-definition"),
        pytest.param({"nested..name": "Name"}, ValueError, "empty segments", id="empty-path-segment"),
    ],
)
def test_load_field_definitions_fail_invalid_content(
    tmp_path: Path,
    definitions: dict[str, object],
    error_type: type[Exception],
    match: str,
) -> None:
    """Invalid definition values and malformed paths are rejected."""
    with pytest.raises(error_type, match=match):
        load_field_definitions(_write_definitions(tmp_path, definitions))


def test_xsd_to_pyarrow_pass_interpolates_nested_fields_and_attributes(tmp_path: Path) -> None:
    """External definitions override XSD comments on nested elements, attributes, and text fields."""
    definitions = _write_definitions(
        tmp_path,
        {
            "name": "External cluster name",
            "representativeMember.dbReference._id": "Representative database identifier",
            "representativeMember.sequence.__text": "Representative amino-acid sequence",
        },
    )
    schema = XsdToPyArrow(definitions_file=definitions).convert(UNIREF_XSD, "entry")
    assert schema.field("name").metadata[b"comment"] == b"External cluster name"
    representative = schema.field("representativeMember").type
    db_reference = representative.field("dbReference").type
    assert db_reference.field("_id").metadata[b"comment"] == b"Representative database identifier"
    sequence = representative.field("sequence").type
    assert sequence.field("__text").metadata[b"comment"] == b"Representative amino-acid sequence"
    assert schema.field("_id").metadata[b"comment"] == b"The entry identifier."
    assert schema.field("property").metadata is None


def test_xsd_to_pyarrow_pass_path_definitions_on_reused_structs(tmp_path: Path) -> None:
    """Python codegen preserves distinct definitions at paths sharing an XSD complex type."""
    definitions = _write_definitions(
        tmp_path,
        {
            "representativeMember.dbReference._id": "Representative database identifier",
            "member.dbReference._id": "Member database identifier",
        },
    )
    facade = XsdToPyArrow(definitions_file=definitions)
    expected = facade.convert(UNIREF_XSD, "entry")
    output = tmp_path / "defined_schema.py"
    facade.convert_to_python_file(UNIREF_XSD, output, "entry")
    generated = load_module(output).SCHEMA

    assert generated.equals(expected, check_metadata=True)
    representative = generated.field("representativeMember").type.field("dbReference").type
    member = generated.field("member").type.value_type.field("dbReference").type
    assert representative.field("_id").metadata[b"comment"] == b"Representative database identifier"
    assert member.field("_id").metadata[b"comment"] == b"Member database identifier"


def test_apply_field_definitions_fail_unknown_path() -> None:
    """A definition that matches no field raises an error instead of being ignored."""
    document = XsdReader().read(UNIREF_XSD, "entry")
    with pytest.raises(ValueError, match=r"unknown\.path"):
        apply_field_definitions(document, {"unknown.path": "Unknown"})


def test_apply_field_definitions_to_documents_pass_matches_across_tables() -> None:
    """Level conversion accepts definitions distributed across multiple table documents."""
    documents = XsdReader().read_at_level(UNIREF_XSD, 1)
    updated = apply_field_definitions_to_documents(documents, {"name": "Cluster name"})
    assert updated["entry"].root.properties[2].annotations["description"] == "Cluster name"


def test_apply_field_definitions_to_documents_fail_unknown_path() -> None:
    """Level conversion rejects a definition absent from every table document."""
    documents = XsdReader().read_at_level(UNIREF_XSD, 1)
    with pytest.raises(ValueError, match=r"unknown\.path"):
        apply_field_definitions_to_documents(documents, {"unknown.path": "Unknown"})


def test_apply_field_definitions_pass_preserves_schema_structure(tmp_path: Path) -> None:
    """Interpolation changes metadata without changing field names, types, or nullability."""
    original = XsdToPyArrow().convert(UNIREF_XSD, "entry")
    definitions = _write_definitions(tmp_path, {"name": "Cluster name"})
    updated = XsdToPyArrow(definitions_file=definitions).convert(UNIREF_XSD, "entry")
    assert original.equals(updated, check_metadata=False)
    assert isinstance(original, pa.Schema)


def test_apply_field_definitions_pass_recurses_into_tuple_items_and_combinators() -> None:
    """Interpolation walks tuple items, one_of branches, and any_of branches while preserving field paths."""
    document = SchemaDocument(
        root=TypedNode(
            "object",
            properties=(
                Field(
                    "arr",
                    TypedNode(
                        "array",
                        items=(TypedNode("object", properties=(Field("tup_leaf", TypedNode("string")),)),),
                    ),
                ),
                Field(
                    "choice",
                    TypedNode(
                        "any",
                        one_of=(TypedNode("object", properties=(Field("one_leaf", TypedNode("string")),)),),
                    ),
                ),
                Field(
                    "union",
                    TypedNode(
                        "any",
                        any_of=(TypedNode("object", properties=(Field("any_leaf", TypedNode("string")),)),),
                    ),
                ),
            ),
        )
    )
    updated = apply_field_definitions(
        document,
        {
            "arr.tup_leaf": "Tuple item leaf",
            "choice.one_leaf": "One-of branch leaf",
            "union.any_leaf": "Any-of branch leaf",
        },
    )
    arr_items = updated.root.properties[0].node.items
    assert isinstance(arr_items, tuple)
    assert arr_items[0].properties[0].annotations["description"] == "Tuple item leaf"
    assert updated.root.properties[1].node.one_of is not None
    assert updated.root.properties[1].node.one_of[0].properties[0].annotations["description"] == "One-of branch leaf"
    assert updated.root.properties[2].node.any_of is not None
    assert updated.root.properties[2].node.any_of[0].properties[0].annotations["description"] == "Any-of branch leaf"
