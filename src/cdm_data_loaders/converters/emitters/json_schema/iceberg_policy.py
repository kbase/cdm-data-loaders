"""Iceberg-sourced IR to JSON Schema emission policy."""

from typing import Any, Final

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.ir import Field, TypedNode
from cdm_data_loaders.converters.emitters.json_schema.common import (
    closed_object_schema,
    emit_common_logical_scalar,
    kv_array_schema,
    merge_annotations_and_extensions,
    nullable_schema,
)

ICEBERG_LOGICAL_TYPES: Final[frozenset[str]] = frozenset(
    {
        "boolean",
        "int",
        "long",
        "float",
        "double",
        "string",
        "date",
        "time",
        "uuid",
        "timestamp-without-tz",
        "timestamp-with-tz",
        "decimal",
        "fixed",
    }
)
ICEBERG_ELEMENT_KEYS: Final[frozenset[str]] = frozenset(
    {"element_id", "element_required", "key_id", "value_id", "value_required"}
)


def _keep_iceberg_node_extension(key: str, _value: object) -> bool:
    """Retain node-level ``x-iceberg`` entries other than element IDs."""
    return key not in ICEBERG_ELEMENT_KEYS


def _keep_iceberg_field_extension(key: str, value: object) -> bool:
    """Retain field-level ``x-iceberg`` entries, omitting ``None`` defaults."""
    return key not in {"initial_default", "write_default"} or value is not None


def emit_iceberg_node(node: TypedNode) -> dict[str, Any]:
    """Wrap nullable Iceberg types and elements before applying field metadata.

    :param node: Iceberg IR node to emit.
    :type node: TypedNode
    :return: Rendered JSON Schema dictionary.
    :rtype: dict[str, Any]
    """
    result = emit_iceberg_type(node)
    merge_annotations_and_extensions(
        result,
        constraints=node.constraints,
        annotations=node.annotations,
        extensions=node.extensions,
        extension_namespace="x-iceberg",
        extension_filter=_keep_iceberg_node_extension,
    )
    return nullable_schema(result, nullable=node.nullable is True)


def emit_iceberg_type(node: TypedNode) -> dict[str, Any]:
    """Render structural and scalar Iceberg nodes from their typed children.

    :param node: Iceberg IR node to emit.
    :type node: TypedNode
    :return: Rendered JSON Schema dictionary.
    :rtype: dict[str, Any]
    """
    if node.type == "object":
        return closed_object_schema(
            {field.name: emit_iceberg_field(field) for field in node.properties},
            node,
        )
    if node.type == "array" and isinstance(node.items, TypedNode):
        return {"type": "array", "items": emit_iceberg_node(node.items)}
    if node.type == "map" and node.key_type is not None and node.value_type is not None:
        return kv_array_schema(
            key_schema=emit_iceberg_node(node.key_type),
            value_schema=emit_iceberg_node(node.value_type),
            description="Iceberg map rendered as key/value pairs (JSON object keys must be strings).",
        )
    return emit_iceberg_scalar(node)


def emit_iceberg_scalar(node: TypedNode) -> dict[str, Any]:
    """Apply physical bounds and source logical encodings to Iceberg scalar nodes.

    :param node: Scalar Iceberg IR node.
    :type node: TypedNode
    :return: Rendered JSON Schema dictionary.
    :rtype: dict[str, Any]
    :raises ConversionError: If the logical type is unsupported or missing required parameters.
    """
    hints = node.hints
    logical = hints.logical_type
    if logical == "fixed" and hints.length is None:
        msg = "Iceberg fixed types require length"
        raise ConversionError(msg)
    result = emit_common_logical_scalar(
        node,
        allowed_logical_types=ICEBERG_LOGICAL_TYPES,
        source_label="Iceberg",
    )
    if logical == "timestamp-without-tz":
        result["x-iceberg"] = {"logical_type": logical}
    elif logical == "decimal":
        result["x-iceberg"] = {"logical_type": logical, "precision": hints.precision, "scale": hints.scale}
    elif logical == "fixed":
        result["x-iceberg"] = {"logical_type": logical, "length": hints.length}
    return result


def emit_iceberg_field(field: Field) -> dict[str, Any]:
    """Place descriptions, IDs, and non-null defaults outside optional types.

    :param field: Iceberg IR field to emit.
    :type field: Field
    :return: Rendered JSON Schema dictionary.
    :rtype: dict[str, Any]
    """
    result = emit_iceberg_node(field.node)
    return merge_annotations_and_extensions(
        result,
        annotations=field.annotations,
        extensions=field.extensions,
        drop_empty_description=True,
        extension_namespace="x-iceberg",
        extension_filter=_keep_iceberg_field_extension,
    )
