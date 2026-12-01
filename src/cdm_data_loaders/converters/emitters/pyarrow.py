"""Emit PyArrow schema objects from immutable typed schema nodes."""

import functools
import json
from collections.abc import Mapping
from typing import ClassVar, Final

import pyarrow as pa
from frozendict import frozendict
from pydantic import field_validator
from pydantic.json_schema import SkipJsonSchema

from cdm_data_loaders.converters.core.constants import (
    DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION,
    INT8_WIDTH,
    INT16_WIDTH,
    INT32_WIDTH,
    MAX_MICROS_DIGITS,
    MAX_MILLIS_DIGITS,
    WEI_PRECISION,
)
from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.ir import Field as SchemaField
from cdm_data_loaders.converters.core.ir import NodeHints, SchemaDocument, TypedNode
from cdm_data_loaders.converters.core.metadata import ConversionContext
from cdm_data_loaders.converters.emitters._tabular_base import (
    DEFAULT_STRING_FORMATS,
    _TabularEmitterBase,
    element_nullable,
    infer_enum_type,
    merge_format_map_with_defaults,
    resolve_logical_decimal,
)
from cdm_data_loaders.converters.exceptions.emitters.pyarrow import PyArrowEmitterError
from cdm_data_loaders.utils.json_utils import json_default_scalar

DEFAULT_FORMAT_MAP: Final[frozendict[str, pa.DataType]] = frozendict(
    {
        "date": pa.date32(),
        "date-time": pa.timestamp("us", tz="UTC"),
        **dict.fromkeys(DEFAULT_STRING_FORMATS, pa.string()),
    }
)
STRICT_DEFAULT_FORMAT_MAP: Final[frozendict[str, pa.DataType]] = frozendict(
    {
        "date": pa.date32(),
        "date-time": pa.string(),
        **dict.fromkeys(DEFAULT_STRING_FORMATS, pa.string()),
    }
)
SCALAR_TYPE_MAP: Final[frozendict[str, pa.DataType]] = frozendict(
    {
        "boolean": pa.bool_(),
        "null": pa.null(),
        "collapsed-union": pa.string(),
    }
)
ENUM_TYPE_MAP: Final[frozendict[str, pa.DataType]] = frozendict(
    {
        "boolean": pa.bool_(),
        "integer": pa.int64(),
        "number": pa.float64(),
        "string": pa.string(),
    }
)
JSON_SCHEMA_LOGICAL_TYPE_MAP: Final[frozendict[str, pa.DataType]] = frozendict(
    {
        "boolean": pa.bool_(),
        "long": pa.int64(),
        "double": pa.float64(),
        "date": pa.date32(),
        "binary": pa.binary(),
        "string": pa.string(),
    }
)
UNSIGNED_INT_LOGICAL_TYPE_MAP: Final[frozendict[str, pa.DataType]] = frozendict(
    {
        "uint8": pa.uint8(),
        "uint16": pa.uint16(),
        "uint32": pa.uint32(),
        "uint64": pa.uint64(),
    }
)


def merge_format_map(value: object) -> object:
    """Validate format overrides and merge them into the built-in mapping.

    :param value: a mapping from JSON Schema format names to PyArrow types
    :type value: object
    :return: the merged mapping, or ``value`` unchanged when it is not a mapping
    :rtype: object
    :raises ValueError: if a key is not a string or a value is not a PyArrow ``DataType``
    """
    return merge_format_map_with_defaults(value, DEFAULT_FORMAT_MAP, pa.DataType, "PyArrow")


def merge_strict_format_map(value: object) -> object:
    """Validate format overrides and merge them into the strict specification format mapping.

    :param value: a mapping from JSON Schema format names to PyArrow types
    :type value: object
    :return: the merged mapping, or ``value`` unchanged when it is not a mapping
    :rtype: object
    :raises ValueError: if a key is not a string or a value is not a PyArrow ``DataType``
    """
    return merge_format_map_with_defaults(value, STRICT_DEFAULT_FORMAT_MAP, pa.DataType, "PyArrow")


class PyArrowEmitter(_TabularEmitterBase[pa.DataType]):
    """Convert typed schema nodes into PyArrow schemas and empty tables."""

    _error_cls: ClassVar[type[ConversionError]] = PyArrowEmitterError
    _target_name: ClassVar[str] = "Arrow"
    _decimal_target_label: ClassVar[str] = "Arrow"
    _string_type_label: ClassVar[str] = "string"
    _struct_type_label: ClassVar[str] = "an Arrow struct"
    _empty_struct_label: ClassVar[str] = "empty struct"
    _map_type_label: ClassVar[str] = "an Arrow map"
    _map_value_label: ClassVar[str] = "map value type"
    _union_approx_reason: ClassVar[str] = "Arrow has no union type compatible with table storage."
    _array_label: ClassVar[str] = "Arrow lists"
    _slot_label: ClassVar[str] = "list's"

    format_map: SkipJsonSchema[frozendict[str, pa.DataType]] = DEFAULT_FORMAT_MAP

    @field_validator("format_map", mode="before")
    @classmethod
    def _merge_with_builtin_format_map(cls, value: object) -> object:
        """Merge nonempty format overrides into the built-in mapping."""
        return merge_format_map(value) if value else value

    def emit(self, document: SchemaDocument) -> pa.Schema:
        """Emit a table schema, requiring the root to be a struct.

        :param document: the schema document to convert
        :type document: SchemaDocument
        :return: the Arrow schema
        :rtype: pa.Schema
        :raises PyArrowEmitterError: if the root does not resolve to a struct
        """
        result = self._emit_root_node(document)
        if pa.types.is_struct(result):
            return pa.schema([result.field(index) for index in range(result.num_fields)])
        msg = (
            "Root JSON Schema did not resolve to a struct.\nThis can happen if it has no "
            "'properties' but does have 'patternProperties' or 'additionalProperties', which map to "
            "a map type instead. An Arrow table requires a struct at the top level of its schema."
        )
        raise PyArrowEmitterError(msg)

    def emit_table(self, document: SchemaDocument) -> pa.Table:
        """Emit an empty table with the document's schema.

        :param document: the schema document to convert
        :type document: SchemaDocument
        :return: a zero-row table
        :rtype: pa.Table
        :raises PyArrowEmitterError: if the root does not resolve to a struct
        """
        return self.emit(document).empty_table()

    def build_metadata(
        self, node: TypedNode, ctx: ConversionContext, field: SchemaField | None = None
    ) -> dict[str, str]:
        """Select field metadata and encode it as Arrow's string key/value pairs.

        :param node: the node whose constraints, annotations and extensions are searched
        :type node: TypedNode
        :param ctx: draft-specific metadata context
        :type ctx: ConversionContext
        :param field: the owning field, whose annotations and extensions take precedence
        :type field: SchemaField | None
        :return: ``jsonschema`` (JSON object), ``comment`` and ``original_union`` (JSON array) entries
        :rtype: dict[str, str]
        """
        values, jsonschema, original_union = self._select_metadata_parts(node, ctx, field)
        metadata: dict[str, str] = {}
        if jsonschema:
            metadata["jsonschema"] = _dump_json(jsonschema)
        description = values.get("description")
        if isinstance(description, str):
            metadata["comment"] = description
        for prov in (field.provenance if field is not None else None, node.provenance):
            if prov is not None:
                for key in ("jsonschema_type", "pydantic_type", "xsd_type"):
                    val = prov.metadata.get(key)
                    if isinstance(val, str):
                        metadata.setdefault(key, val)
        if original_union is not None:
            metadata["original_union"] = _dump_json(original_union)
        return metadata

    def _string_type(self) -> pa.DataType:
        return pa.string()

    def _int32_type(self) -> pa.DataType:
        return pa.int32()

    def _int64_type(self) -> pa.DataType:
        return pa.int64()

    def _float64_type(self) -> pa.DataType:
        return pa.float64()

    def _decimal128_type(self, precision: int, scale: int) -> pa.DataType:
        return pa.decimal128(precision, scale)

    def _scalar_types(self) -> Mapping[str, pa.DataType]:
        return SCALAR_TYPE_MAP

    def _infer_enum_type(self, values: list[object]) -> pa.DataType:
        return infer_type_from_enum(values)

    def _struct_type(self, properties: tuple[SchemaField, ...], ctx: ConversionContext, depth: int) -> pa.DataType:
        return pa.struct(
            [
                pa.field(
                    prop.name,
                    self.emit_node(prop.node, ctx, depth + 1),
                    nullable=not prop.required,
                    metadata=self.build_metadata(prop.node, ctx, prop) or None,
                )
                for prop in properties
            ]
        )

    def _map_type(self, key_type: pa.DataType, value_type: pa.DataType, *, value_nullable: bool) -> pa.MapType:
        return pa.map_(key_type, pa.field("value", value_type, nullable=value_nullable))

    def _array_type(self, element_type: pa.DataType, *, element_nullable: bool) -> pa.ListType:
        return pa.list_(pa.field("item", element_type, nullable=element_nullable))

    def _emit_map(self, node: TypedNode, ctx: ConversionContext, depth: int = 0) -> pa.MapType:
        """Emit a map with independently typed keys, values, and value field metadata."""
        if node.key_type is None or node.value_type is None:
            msg = "Map nodes require both key_type and value_type"
            raise self._error_cls(msg)
        return pa.map_(
            self.emit_node(node.key_type, ctx, depth + 1),
            pa.field(
                "value",
                self.emit_node(node.value_type, ctx, depth + 1),
                nullable=element_nullable(node.value_type),
                metadata=self.build_metadata(node.value_type, ctx) or None,
            ),
        )

    def _emit_array(self, node: TypedNode, ctx: ConversionContext, depth: int = 0) -> pa.ListType:
        """Emit homogeneous arrays, preserving element field nullability and metadata."""
        element = self._resolve_array_element(node)
        if element is None:
            return self._array_type(self._string_type(), element_nullable=True)
        return pa.list_(
            pa.field(
                "item",
                self.emit_node(element, ctx, depth + 1),
                nullable=element_nullable(element),
                metadata=self.build_metadata(element, ctx) or None,
            )
        )

    def _emit_logical(self, node: TypedNode) -> pa.DataType | None:
        """Preserve physical widths and logical source types without a JSON encoding."""
        if node.provenance is not None and node.provenance.source == "json-schema":
            return _emit_jsonschema_logical(node, self.format_map)
        hints = node.hints
        logical = hints.logical_type
        if logical in {"decimal", "wei"}:
            return _decimal_type(hints, wei=logical == "wei")
        if logical in {"timestamp", "timestamp-with-tz", "timestamp-without-tz"}:
            unit = _timestamp_unit(hints.precision)
            naive = hints.timezone is False or logical == "timestamp-without-tz"
            return pa.timestamp(unit) if naive else pa.timestamp(unit, tz="UTC")
        if node.type == "integer":
            return _emit_logical_integer(hints)
        if node.type == "number" and (logical == "float" or hints.bit_width == INT32_WIDTH):
            return pa.float32()
        fixed = pa.binary(hints.length) if hints.length is not None else pa.binary()
        return {"date": pa.date32(), "time": pa.time64("us"), "binary": pa.binary(), "fixed": fixed}.get(logical)


def _emit_jsonschema_logical(node: TypedNode, format_map: Mapping[str, pa.DataType]) -> pa.DataType | None:
    """Resolve PyArrow scalar type for a strict ``json-schema`` node using ``format_map``."""
    logical_key = node.hints.logical_type
    jsonschema_label = node.provenance.metadata.get("jsonschema_type") if node.provenance is not None else None
    if logical_key is None or not isinstance(jsonschema_label, str):
        return None
    if (
        logical_key in {"string", "date"}
        and jsonschema_label.startswith("string (")
        and jsonschema_label.endswith(")")
        and " | " not in jsonschema_label
    ):
        fmt = jsonschema_label[len("string (") : -1]
        return format_map.get(fmt, pa.string())
    return JSON_SCHEMA_LOGICAL_TYPE_MAP.get(logical_key)


def _emit_logical_integer(hints: NodeHints) -> pa.DataType | None:
    """Resolve signed or unsigned physical integer width from logical hints."""
    if hints.logical_type is not None and hints.logical_type in UNSIGNED_INT_LOGICAL_TYPE_MAP:
        return UNSIGNED_INT_LOGICAL_TYPE_MAP[hints.logical_type]
    return _integer_type(hints.bit_width) if hints.bit_width is not None else None


def infer_type_from_enum(values: list[object]) -> pa.DataType:
    """Map homogeneous JSON enum values to Arrow scalar types.

    :param values: the enum members
    :type values: list[object]
    :return: ``bool_``, ``int64``, ``float64`` or ``string``
    :rtype: pa.DataType
    """
    return infer_enum_type(values, ENUM_TYPE_MAP)


def _decimal_type(hints: NodeHints, *, wei: bool) -> pa.DataType:
    """Select decimal128 or decimal256 from precision and scale hints."""
    precision, scale = resolve_logical_decimal(
        hints,
        default_precision=WEI_PRECISION if wei else DECIMAL128_MAX_PRECISION,
        max_precision=DECIMAL256_MAX_PRECISION,
        target_label="Arrow",
        error_cls=PyArrowEmitterError,
    )
    return pa.decimal128(precision, scale) if precision <= DECIMAL128_MAX_PRECISION else pa.decimal256(precision, scale)


def _timestamp_unit(precision: int | None) -> str:
    """Convert a count of fractional second digits to an Arrow time unit."""
    if precision is None:
        return "us"
    if precision == 0:
        return "s"
    if precision <= MAX_MILLIS_DIGITS:
        return "ms"
    return "us" if precision <= MAX_MICROS_DIGITS else "ns"


def _integer_type(bit_width: int) -> pa.DataType:
    """Select the narrowest signed Arrow integer holding the given bit width."""
    if bit_width <= INT8_WIDTH:
        return pa.int8()
    if bit_width <= INT16_WIDTH:
        return pa.int16()
    return pa.int32() if bit_width <= INT32_WIDTH else pa.int64()


def _dump_json(value: object) -> str:
    """Serialize metadata without converting decimals to binary floats."""
    return json.dumps(value, default=functools.partial(json_default_scalar, bytes_encoding="disallow"))
