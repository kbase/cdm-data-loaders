"""Shared JSON Schema builders and dialect constants."""

from collections.abc import Callable, Mapping
from collections.abc import Set as AbstractSet
from typing import Any, Final, TypedDict, Unpack

from frozendict import frozendict

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.inference import (
    UNSIGNED_INT_LOGICAL_TYPES,
    decimal_pattern,
    integer_bit_bounds,
)
from cdm_data_loaders.converters.core.ir import TypedNode
from cdm_data_loaders.converters.core.ir_values import Value, mutable_value

JSON_SCHEMA_DIALECT: Final[str] = "https://json-schema.org/draft/2020-12/schema"


def nullable_schema(schema: dict[str, Any], *, nullable: bool) -> dict[str, Any]:
    """Wrap ``schema`` in an ``anyOf`` null union when ``nullable`` is ``True``.

    :param schema: Base JSON Schema object.
    :type schema: dict[str, Any]
    :param nullable: Whether to wrap ``schema`` in a null union.
    :type nullable: bool
    :return: Resulting JSON Schema object.
    :rtype: dict[str, Any]
    """
    return {"anyOf": [schema, {"type": "null"}]} if nullable else schema


def schema_object(*, schema: dict[str, Any] | bool) -> dict[str, Any]:
    """Represent a boolean schema as an object when metadata must be attached.

    :param schema: JSON Schema dictionary or boolean schema.
    :type schema: dict[str, Any] | bool
    :return: Equivalent JSON Schema dictionary.
    :rtype: dict[str, Any]
    """
    if isinstance(schema, bool):
        return {} if schema else {"not": {}}
    return schema


def closed_object_schema(properties: dict[str, Any], node: TypedNode) -> dict[str, Any]:
    """Build a closed JSON Schema object from rendered properties and required names.

    :param properties: Rendered property subschemas.
    :type properties: dict[str, Any]
    :param node: Source object IR node.
    :type node: TypedNode
    :return: Closed JSON Schema object definition.
    :rtype: dict[str, Any]
    """
    result: dict[str, Any] = {
        "type": "object",
        "properties": properties,
        "additionalProperties": False,
    }
    required = node.required_names
    if required is None:
        required = tuple(field.name for field in node.properties if field.required)
    if required:
        result["required"] = list(required)
    return result


def kv_array_schema(
    *,
    key_schema: dict[str, Any] | bool,
    value_schema: dict[str, Any] | bool,
    description: str | None = None,
) -> dict[str, Any]:
    """Render a map node as an array of closed key/value object items.

    :param key_schema: Rendered key JSON Schema.
    :type key_schema: dict[str, Any] | bool
    :param value_schema: Rendered value JSON Schema.
    :type value_schema: dict[str, Any] | bool
    :param description: Optional description string.
    :type description: str | None
    :return: Array-of-entries JSON Schema object.
    :rtype: dict[str, Any]
    """
    result: dict[str, Any] = {"type": "array"}
    if description is not None:
        result["description"] = description
    result["items"] = {
        "type": "object",
        "properties": {"key": key_schema, "value": value_schema},
        "required": ["key", "value"],
        "additionalProperties": False,
    }
    return result


class MetadataMergeOptions(TypedDict, total=False):
    """Keyword options controlling metadata and extension merging."""

    constraints: Mapping[str, Value]
    annotations: Mapping[str, Value]
    extensions: Mapping[str, Value]
    drop_empty_description: bool
    extension_namespace: str | None
    extension_filter: Callable[[str, object], bool] | None
    preserve_extension_namespace: bool


def merge_annotations_and_extensions(
    target: dict[str, Any],
    **options: Unpack[MetadataMergeOptions],
) -> dict[str, Any]:
    """Merge constraints, annotations, and extensions onto ``target`` in place.

    :param target: Destination JSON Schema dictionary.
    :type target: dict[str, Any]
    :param options: Merge options specifying constraints, annotations, extensions, and namespace filters.
    :type options: Unpack[MetadataMergeOptions]
    :return: Updated ``target`` dictionary.
    :rtype: dict[str, Any]
    """
    constraints = options.get("constraints", frozendict())
    annotations = options.get("annotations", frozendict())
    extensions = options.get("extensions", frozendict())
    drop_empty_description = options.get("drop_empty_description", False)
    extension_namespace = options.get("extension_namespace")
    extension_filter = options.get("extension_filter")
    preserve_extension_namespace = options.get("preserve_extension_namespace", True)

    if constraints:
        target.update(mutable_value(constraints))
    if annotations:
        resolved_annotations = mutable_value(annotations)
        if drop_empty_description and not resolved_annotations.get("description"):
            resolved_annotations.pop("description", None)
        target.update(resolved_annotations)
    if extensions:
        resolved_extensions = mutable_value(extensions)
        if extension_namespace is not None:
            namespaced = resolved_extensions.pop(extension_namespace, {})
            if preserve_extension_namespace:
                if extension_filter is not None:
                    namespaced = {k: v for k, v in namespaced.items() if extension_filter(k, v)}
                if namespaced:
                    target.setdefault(extension_namespace, {}).update(namespaced)
        target.update(resolved_extensions)
    return target


def emit_common_logical_scalar(
    node: TypedNode,
    *,
    allowed_logical_types: AbstractSet[str],
    source_label: str,
) -> dict[str, Any]:
    """Build baseline JSON Schema scalar properties for Iceberg and PyArrow logical types.

    :param node: Scalar IR node.
    :type node: TypedNode
    :param allowed_logical_types: Logical type names supported by the calling policy.
    :type allowed_logical_types: AbstractSet[str]
    :param source_label: Source policy label used in error diagnostics.
    :type source_label: str
    :return: Rendered scalar JSON Schema dictionary.
    :rtype: dict[str, Any]
    :raises ConversionError: If the logical type is unsupported or decimal parameters are missing.
    """
    hints = node.hints
    logical = hints.logical_type
    if logical not in allowed_logical_types:
        msg = f"No JSON Schema mapping for {source_label} type: {logical or node.type}"
        raise ConversionError(msg)
    if logical == "decimal":
        if hints.precision is None or hints.scale is None:
            msg = f"{source_label} decimals require precision and scale"
            raise ConversionError(msg)
        return {
            "type": "string",
            "pattern": decimal_pattern(hints.precision, hints.scale),
        }
    result: dict[str, Any] = {"type": node.type}
    if node.type == "integer" and hints.bit_width:
        minimum, maximum = integer_bit_bounds(
            hints.bit_width,
            unsigned=logical in UNSIGNED_INT_LOGICAL_TYPES,
        )
        result.update(minimum=minimum, maximum=maximum)
    if logical in {"date", "time", "uuid", "timestamp-with-tz"}:
        result["format"] = "date-time" if logical == "timestamp-with-tz" else logical
    elif logical == "timestamp-without-tz":
        result["description"] = "ISO 8601 timestamp with no timezone attached."
    elif logical in {"binary", "fixed"}:
        result["contentEncoding"] = "base64"
    return result
