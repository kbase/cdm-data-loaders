"""Load and apply external field definitions to converter schema documents."""

from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Final

import yaml
from frozendict import frozendict
from pydantic import TypeAdapter

from cdm_data_loaders.converters.core.ir import SchemaDocument, TypedNode
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr

DEFINITIONS_ADAPTER: Final[TypeAdapter[dict[str, StrippedNonEmptyStr]]] = TypeAdapter(dict[str, StrippedNonEmptyStr])


def load_field_definitions(path: str | Path) -> Mapping[str, str]:
    """Load a YAML mapping of dot-separated field paths to non-empty definitions.

    :param str | Path path: Path to the field-definitions YAML file.
    :return Mapping[str, str]: Immutable mapping of field paths to definitions.
    :raises ValueError: If a field path contains an empty path segment.
    """
    definitions = DEFINITIONS_ADAPTER.validate_python(yaml.safe_load(Path(path).read_text(encoding="utf-8")))
    invalid_paths = [path for path in definitions if any(not segment for segment in path.split("."))]
    if invalid_paths:
        msg = f"Field definition paths contain empty segments: {invalid_paths}"
        raise ValueError(msg)
    return frozendict(definitions)


def _apply_to_node(
    node: TypedNode,
    path: tuple[str, ...],
    definitions: Mapping[str, str],
    matched: set[str],
) -> TypedNode:
    """Apply matching definitions below ``node`` and return the updated node.

    :param TypedNode node: Schema node to update recursively.
    :param tuple[str, ...] path: Dot-separated field path segments leading to ``node``.
    :param Mapping[str, str] definitions: External field definitions.
    :param set[str] matched: Set collecting definition paths used in the schema.
    :return TypedNode: Updated schema node.
    """
    properties = []
    for field in node.properties:
        field_path = (*path, field.name)
        field_node = _apply_to_node(field.node, field_path, definitions, matched)
        annotations = field.annotations
        definition_path = ".".join(field_path)
        if definition_path in definitions:
            annotations = {**annotations, "description": definitions[definition_path]}
            matched.add(definition_path)
        properties.append(replace(field, node=field_node, annotations=annotations))

    items = node.items
    if isinstance(items, TypedNode):
        items = _apply_to_node(items, path, definitions, matched)
    elif isinstance(items, tuple):
        items = tuple(_apply_to_node(item, path, definitions, matched) for item in items)

    one_of = node.one_of
    if one_of is not None:
        one_of = tuple(_apply_to_node(branch, path, definitions, matched) for branch in one_of)
    any_of = node.any_of
    if any_of is not None:
        any_of = tuple(_apply_to_node(branch, path, definitions, matched) for branch in any_of)

    return replace(node, properties=tuple(properties), items=items, one_of=one_of, any_of=any_of)


def _apply_to_document(
    document: SchemaDocument,
    definitions: Mapping[str, str],
    matched: set[str],
) -> SchemaDocument:
    """Apply definitions to one document and collect matched paths.

    :param SchemaDocument document: Schema document to update.
    :param Mapping[str, str] definitions: External field definitions.
    :param set[str] matched: Set collecting definition paths used in the schema.
    :return SchemaDocument: Updated schema document.
    """
    return replace(document, root=_apply_to_node(document.root, (), definitions, matched))


def _require_all_matched(definitions: Mapping[str, str], matched: set[str]) -> None:
    """Reject definition paths that did not match a schema field.

    :param Mapping[str, str] definitions: External field definitions.
    :param set[str] matched: Definition paths matched during interpolation.
    :raises ValueError: If one or more definition paths are unknown.
    """
    unknown = sorted(definitions.keys() - matched)
    if unknown:
        msg = f"Field definitions do not match schema fields: {unknown}"
        raise ValueError(msg)


def apply_field_definitions(document: SchemaDocument, definitions: Mapping[str, str]) -> SchemaDocument:
    """Interpolate external definitions into a schema document's field annotations.

    :param SchemaDocument document: Schema document to update.
    :param Mapping[str, str] definitions: Mapping of dot-separated field paths to definitions.
    :return SchemaDocument: Schema document with matching ``description`` annotations overridden.
    :raises ValueError: If a definition path does not match a schema field.
    """
    matched: set[str] = set()
    updated = _apply_to_document(document, definitions, matched)
    _require_all_matched(definitions, matched)
    return updated


def apply_field_definitions_to_documents(
    documents: Mapping[str, SchemaDocument],
    definitions: Mapping[str, str],
) -> dict[str, SchemaDocument]:
    """Interpolate definitions across documents and validate matches across their combined fields.

    :param Mapping[str, SchemaDocument] documents: Schema documents keyed by table name.
    :param Mapping[str, str] definitions: Mapping of dot-separated field paths to definitions.
    :return dict[str, SchemaDocument]: Updated schema documents keyed by table name.
    :raises ValueError: If a definition path matches no field in any document.
    """
    matched: set[str] = set()
    updated = {name: _apply_to_document(document, definitions, matched) for name, document in documents.items()}
    _require_all_matched(definitions, matched)
    return updated
