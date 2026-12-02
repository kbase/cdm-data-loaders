"""PyArrow-sourced IR to JSON Schema emission policy."""

from typing import Any, Final

from cdm_data_loaders.converters.core.ir import Field, SchemaDocument, TypedNode
from cdm_data_loaders.converters.core.ir_values import mutable_value
from cdm_data_loaders.converters.emitters.json_schema.common import (
    JSON_SCHEMA_DIALECT,
    closed_object_schema,
    emit_common_logical_scalar,
    kv_array_schema,
    merge_annotations_and_extensions,
    nullable_schema,
)

PYARROW_LOGICAL_TYPES: Final[frozenset[str]] = frozenset(
    {
        "boolean",
        "int8",
        "int16",
        "int32",
        "long",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float16",
        "float",
        "double",
        "string",
        "binary",
        "fixed",
        "date",
        "time",
        "timestamp-without-tz",
        "timestamp-with-tz",
        "decimal",
    }
)


def emit_pyarrow_document(document: SchemaDocument) -> dict[str, Any]:
    """Emit a Draft 2020-12 JSON Schema document from a PyArrow IR document.

    :param document: PyArrow-sourced IR schema document.
    :type document: SchemaDocument
    :return: Rendered JSON Schema dictionary with canonical top-level keyword ordering.
    :rtype: dict[str, Any]
    """
    body = emit_pyarrow_node(document.root)
    annotations = mutable_value(document.annotations)
    if not annotations.get("description"):
        annotations.pop("description", None)
    envelope: dict[str, Any] = {"$schema": document.dialect or JSON_SCHEMA_DIALECT}
    if document.identifier is not None:
        envelope["$id"] = document.identifier
    if document.name is not None:
        envelope["title"] = document.name
    if "description" in annotations:
        envelope["description"] = annotations["description"]
    envelope.update({key: val for key, val in body.items() if key != "description"})
    return merge_annotations_and_extensions(
        envelope,
        annotations={key: val for key, val in annotations.items() if key != "description"},
        extensions=document.extensions,
        extension_namespace="x-pyarrow",
    )


def emit_pyarrow_node(node: TypedNode) -> dict[str, Any]:
    """Wrap nullable PyArrow types and elements before applying outer field metadata.

    :param node: PyArrow IR node to emit.
    :type node: TypedNode
    :return: Rendered JSON Schema dictionary.
    :rtype: dict[str, Any]
    """
    result = emit_pyarrow_type(node)
    merge_annotations_and_extensions(
        result,
        constraints=node.constraints,
        annotations=node.annotations,
        extensions=node.extensions,
        drop_empty_description=True,
        extension_namespace="x-pyarrow",
    )
    return nullable_schema(result, nullable=node.nullable is True)


def emit_pyarrow_type(node: TypedNode) -> dict[str, Any]:
    """Render structural and scalar PyArrow nodes from their typed children.

    :param node: PyArrow IR node to emit.
    :type node: TypedNode
    :return: Rendered JSON Schema dictionary.
    :rtype: dict[str, Any]
    """
    if node.type == "object":
        return closed_object_schema(
            {field.name: emit_pyarrow_field(field) for field in node.properties},
            node,
        )
    if node.type == "array" and isinstance(node.items, TypedNode):
        result: dict[str, Any] = {"type": "array", "items": emit_pyarrow_node(node.items)}
        if node.hints.logical_type == "fixed-size-list" and node.hints.length is not None:
            result["minItems"] = node.hints.length
            result["maxItems"] = node.hints.length
        return result
    if node.type == "map" and node.key_type is not None and node.value_type is not None:
        return kv_array_schema(
            key_schema=emit_pyarrow_node(node.key_type),
            value_schema=emit_pyarrow_node(node.value_type),
            description="PyArrow map rendered as key/value pairs (JSON object keys must be strings).",
        )
    return emit_common_logical_scalar(
        node,
        allowed_logical_types=PYARROW_LOGICAL_TYPES,
        source_label="PyArrow",
    )


def emit_pyarrow_field(field: Field) -> dict[str, Any]:
    """Place field descriptions and custom Arrow metadata outside nullable wrappers.

    :param field: PyArrow IR field to emit.
    :type field: Field
    :return: Rendered JSON Schema dictionary.
    :rtype: dict[str, Any]
    """
    result = emit_pyarrow_node(field.node)
    return merge_annotations_and_extensions(
        result,
        annotations=field.annotations,
        extensions=field.extensions,
        drop_empty_description=True,
        extension_namespace="x-pyarrow",
    )
