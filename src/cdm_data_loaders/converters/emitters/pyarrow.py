"""Emit PyArrow schema objects from immutable typed schema nodes."""

import functools
import json
from collections.abc import Mapping
from typing import ClassVar, Final

import pyarrow as pa
from frozendict import frozendict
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
        "string": pa.string(),
        "int32": pa.int32(),
        "int64": pa.int64(),
        "float64": pa.float64(),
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
    _default_format_map: ClassVar[Mapping[str, pa.DataType]] = DEFAULT_FORMAT_MAP
    _format_data_type_cls: ClassVar[type[pa.DataType]] = pa.DataType
    _format_target_label: ClassVar[str] = "PyArrow"
    _root_struct_name: ClassVar[str] = "a struct"
    _root_map_name: ClassVar[str] = "a map type"
    _root_table_clause: ClassVar[str] = "An Arrow table requires a struct at the top level of its schema."
    _scalar_type_map: ClassVar[Mapping[str, pa.DataType]] = SCALAR_TYPE_MAP
    _enum_type_map: ClassVar[Mapping[str, pa.DataType]] = ENUM_TYPE_MAP
    _decimal_type_factory: ClassVar = staticmethod(pa.decimal128)

    format_map: SkipJsonSchema[frozendict[str, pa.DataType]] = DEFAULT_FORMAT_MAP

    def emit(self, document: SchemaDocument) -> pa.Schema:
        """Emit a table schema, requiring the root to be a struct.

        :param SchemaDocument document: the schema document to convert
        :return pa.Schema: the Arrow schema
        :raises PyArrowEmitterError: if the root does not resolve to a struct
        """
        result = self._emit_root_node(document)
        if pa.types.is_struct(result):
            return pa.schema([result.field(index) for index in range(result.num_fields)])
        raise self._non_struct_root_error()

    def emit_table(self, document: SchemaDocument) -> pa.Table:
        """Emit an empty table with the document's schema.

        :param SchemaDocument document: the schema document to convert
        :return pa.Table: a zero-row table
        :raises PyArrowEmitterError: if the root does not resolve to a struct
        """
        return self.emit(document).empty_table()

    def build_metadata(
        self, node: TypedNode, ctx: ConversionContext, field: SchemaField | None = None
    ) -> dict[str, str]:
        """Select field metadata and encode it as Arrow's string key/value pairs.

        :param TypedNode node: the node whose constraints, annotations and extensions are searched
        :param ConversionContext ctx: draft-specific metadata context
        :param SchemaField | None field: the owning field, whose annotations and extensions take precedence
        :return dict[str, str]: ``jsonschema`` (JSON object), ``comment`` and ``original_union`` (JSON array) entries
        """
        values, jsonschema, original_union = self._select_metadata_parts(node, ctx, field)
        metadata: dict[str, str] = {}
        if jsonschema:
            metadata["jsonschema"] = json.dumps(
                jsonschema,
                default=functools.partial(json_default_scalar, bytes_encoding="disallow"),
            )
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
            metadata["original_union"] = json.dumps(
                original_union,
                default=functools.partial(json_default_scalar, bytes_encoding="disallow"),
            )
        return metadata

    def _struct_type(self, properties: tuple[SchemaField, ...], ctx: ConversionContext, depth: int) -> pa.DataType:
        """Build an Arrow struct from schema fields.

        :param tuple[SchemaField, ...] properties: Fields to include in the struct.
        :param ConversionContext ctx: Draft-specific metadata context.
        :param int depth: Current nesting depth.
        :return pa.DataType: Arrow struct type.
        """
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
        """Build an Arrow map type.

        :param pa.DataType key_type: Type of map keys.
        :param pa.DataType value_type: Type of map values.
        :param bool value_nullable: Whether map values can be null.
        :return pa.MapType: Arrow map type.
        """
        return pa.map_(key_type, pa.field("value", value_type, nullable=value_nullable))

    def _array_type(self, element_type: pa.DataType, *, element_nullable: bool) -> pa.ListType:
        """Build an Arrow list type.

        :param pa.DataType element_type: Type of list elements.
        :param bool element_nullable: Whether list elements can be null.
        :return pa.ListType: Arrow list type.
        """
        return pa.list_(pa.field("item", element_type, nullable=element_nullable))

    def _emit_map(self, node: TypedNode, ctx: ConversionContext, depth: int = 0) -> pa.MapType:
        """Emit a map with independently typed keys, values, and value field metadata.

        :param TypedNode node: Map node to convert.
        :param ConversionContext ctx: Draft-specific metadata context.
        :param int depth: Current nesting depth.
        :return pa.MapType: Arrow map type.
        :raises PyArrowEmitterError: If ``node.key_type`` or ``node.value_type`` is ``None``.
        """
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
        """Emit homogeneous arrays, preserving element field nullability and metadata.

        :param TypedNode node: Array node to convert.
        :param ConversionContext ctx: Draft-specific metadata context.
        :param int depth: Current nesting depth.
        :return pa.ListType: Arrow list type.
        """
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
        """Preserve physical widths and logical source types without a JSON encoding.

        :param TypedNode node: Node with logical type hints.
        :return pa.DataType | None: Arrow type, or ``None`` if no logical mapping applies.
        :raises PyArrowEmitterError: If decimal precision or scale is unsupported.
        """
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
    """Resolve PyArrow scalar type for a strict ``json-schema`` node using ``format_map``.

    :param TypedNode node: JSON Schema node with logical type hints.
    :param Mapping[str, pa.DataType] format_map: Mapping from string formats to Arrow types.
    :return pa.DataType | None: Mapped Arrow type, or ``None`` if no mapping applies.
    """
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
    """Resolve signed or unsigned physical integer width from logical hints.

    :param NodeHints hints: Integer logical type and bit-width hints.
    :return pa.DataType | None: Arrow integer type, or ``None`` if no width is specified.
    """
    if hints.logical_type is not None and hints.logical_type in UNSIGNED_INT_LOGICAL_TYPE_MAP:
        return UNSIGNED_INT_LOGICAL_TYPE_MAP[hints.logical_type]
    return _integer_type(hints.bit_width) if hints.bit_width is not None else None


def _decimal_type(hints: NodeHints, *, wei: bool) -> pa.DataType:
    """Select decimal128 or decimal256 from precision and scale hints.

    :param NodeHints hints: Decimal precision and scale hints.
    :param bool wei: Whether to use the default precision for Wei values.
    :return pa.DataType: Arrow decimal type.
    :raises PyArrowEmitterError: If precision or scale is unsupported.
    """
    precision, scale = resolve_logical_decimal(
        hints,
        default_precision=WEI_PRECISION if wei else DECIMAL128_MAX_PRECISION,
        max_precision=DECIMAL256_MAX_PRECISION,
        target_label="Arrow",
        error_cls=PyArrowEmitterError,
    )
    return pa.decimal128(precision, scale) if precision <= DECIMAL128_MAX_PRECISION else pa.decimal256(precision, scale)


def _timestamp_unit(precision: int | None) -> str:
    """Convert a count of fractional second digits to an Arrow time unit.

    :param int | None precision: Number of fractional second digits.
    :return str: Arrow timestamp unit.
    """
    if precision is None:
        return "us"
    if precision == 0:
        return "s"
    if precision <= MAX_MILLIS_DIGITS:
        return "ms"
    return "us" if precision <= MAX_MICROS_DIGITS else "ns"


def _integer_type(bit_width: int) -> pa.DataType:
    """Select the narrowest signed Arrow integer holding the given bit width.

    :param int bit_width: Required integer width in bits.
    :return pa.DataType: Signed Arrow integer type.
    """
    if bit_width <= INT8_WIDTH:
        return pa.int8()
    if bit_width <= INT16_WIDTH:
        return pa.int16()
    return pa.int32() if bit_width <= INT32_WIDTH else pa.int64()
