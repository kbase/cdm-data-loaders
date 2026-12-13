"""Emit PySpark schema objects from immutable typed schema nodes."""

from collections.abc import Mapping
from typing import ClassVar, Final

from frozendict import frozendict
from pydantic.json_schema import SkipJsonSchema
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from cdm_data_loaders.converters.core.constants import INT32_WIDTH
from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.ir import Field as SchemaField
from cdm_data_loaders.converters.core.ir import SchemaDocument, TypedNode
from cdm_data_loaders.converters.core.ir_values import mutable_value
from cdm_data_loaders.converters.core.metadata import ConversionContext
from cdm_data_loaders.converters.emitters._tabular_base import (
    DEFAULT_STRING_FORMATS,
    _TabularEmitterBase,
    resolve_logical_decimal,
)
from cdm_data_loaders.converters.exceptions.emitters.pyspark import PySparkEmitterError

DEFAULT_FORMAT_MAP: Final[frozendict[str, DataType]] = frozendict(
    {
        "date": DateType(),
        "date-time": TimestampType(),
        **dict.fromkeys(DEFAULT_STRING_FORMATS, StringType()),
    }
)
SCALAR_TYPE_MAP: Final[frozendict[str, DataType]] = frozendict(
    {
        "boolean": BooleanType(),
        "null": NullType(),
        "collapsed-union": StringType(),
        "string": StringType(),
        "int32": IntegerType(),
        "int64": LongType(),
        "float64": DoubleType(),
    }
)
ENUM_TYPE_MAP: Final[frozendict[str, DataType]] = frozendict(
    {
        "boolean": BooleanType(),
        "integer": LongType(),
        "number": DoubleType(),
        "string": StringType(),
    }
)


class PySparkEmitter(_TabularEmitterBase[DataType]):
    """Convert typed schema nodes into pure Python Spark schema objects."""

    _error_cls: ClassVar[type[ConversionError]] = PySparkEmitterError
    _target_name: ClassVar[str] = "PySpark"
    _decimal_target_label: ClassVar[str] = "Spark"
    _string_type_label: ClassVar[str] = "StringType"
    _struct_type_label: ClassVar[str] = "PySpark's StructType"
    _empty_struct_label: ClassVar[str] = "empty StructType()"
    _map_type_label: ClassVar[str] = "PySpark's MapType"
    _map_value_label: ClassVar[str] = "MapType value type"
    _union_approx_reason: ClassVar[str] = "PySpark has no union type."
    _array_label: ClassVar[str] = "PySpark arrays"
    _slot_label: ClassVar[str] = "array's"
    _default_format_map: ClassVar[Mapping[str, DataType]] = DEFAULT_FORMAT_MAP
    _format_data_type_cls: ClassVar[type[DataType]] = DataType
    _format_target_label: ClassVar[str] = "PySpark"
    _root_struct_name: ClassVar[str] = "a StructType"
    _root_map_name: ClassVar[str] = "MapType"
    _root_table_clause: ClassVar[str] = "PySpark requires a StructType at the top level of the table schema."
    _scalar_type_map: ClassVar[Mapping[str, DataType]] = SCALAR_TYPE_MAP
    _enum_type_map: ClassVar[Mapping[str, DataType]] = ENUM_TYPE_MAP
    _decimal_type_factory: ClassVar = DecimalType

    format_map: SkipJsonSchema[frozendict[str, DataType]] = DEFAULT_FORMAT_MAP

    def emit(self, document: SchemaDocument) -> StructType:
        """Emit a table schema, requiring the result to be a struct.

        :param SchemaDocument document: Schema document to convert.
        :return StructType: Spark table schema.
        :raises PySparkEmitterError: If the root does not resolve to a struct.
        """
        result = self._emit_root_node(document)
        if isinstance(result, StructType):
            return result
        raise self._non_struct_root_error()

    def build_metadata(
        self, node: TypedNode, ctx: ConversionContext, field: SchemaField | None = None
    ) -> dict[str, object]:
        """Copy selected field metadata into independent mutable containers."""
        values, jsonschema, original_union = self._select_metadata_parts(node, ctx, field)
        metadata: dict[str, object] = {}
        if jsonschema:
            metadata["jsonschema"] = jsonschema
        if "description" in values:
            metadata["comment"] = mutable_value(values["description"])
        if original_union is not None:
            metadata["original_union"] = original_union
        return metadata

    def _struct_type(self, properties: tuple[SchemaField, ...], ctx: ConversionContext, depth: int) -> StructType:
        """Build a Spark struct from schema fields.

        :param tuple[SchemaField, ...] properties: Fields to include in the struct.
        :param ConversionContext ctx: Draft-specific metadata context.
        :param int depth: Current nesting depth.
        :return StructType: Spark struct type.
        """
        return StructType(
            [
                StructField(
                    prop.name,
                    self.emit_node(prop.node, ctx, depth + 1),
                    nullable=not prop.required,
                    metadata=self.build_metadata(prop.node, ctx, prop),
                )
                for prop in properties
            ]
        )

    def _map_type(
        self,
        key_type: DataType,
        value_type: DataType,
        *,
        value_nullable: bool,
    ) -> MapType:
        """Build a Spark map type with nullable values.

        :param DataType key_type: Type of map keys.
        :param DataType value_type: Type of map values.
        :param bool value_nullable: Ignored; Spark map values are nullable.
        :return MapType: Spark map type.
        """
        del value_nullable
        return MapType(key_type, value_type, valueContainsNull=True)

    def _array_type(
        self,
        element_type: DataType,
        *,
        element_nullable: bool,
    ) -> ArrayType:
        """Build a Spark array type with nullable elements.

        :param DataType element_type: Type of array elements.
        :param bool element_nullable: Ignored; Spark array elements are nullable.
        :return ArrayType: Spark array type.
        """
        del element_nullable
        return ArrayType(element_type, containsNull=True)

    def _emit_logical(self, node: TypedNode) -> DataType | None:
        """Preserve physical widths and logical source types without a JSON encoding.

        :param TypedNode node: Node with logical type hints.
        :return DataType | None: Spark type, or ``None`` if no logical mapping applies.
        :raises PySparkEmitterError: If decimal precision or scale is unsupported.
        """
        if node.provenance is not None and node.provenance.source == "json-schema":
            return None
        hints = node.hints
        logical = hints.logical_type
        if logical in {"decimal", "wei"}:
            precision, scale = resolve_logical_decimal(
                hints,
                target_label="Spark",
                error_cls=PySparkEmitterError,
            )
            return DecimalType(precision, scale)
        if logical in {"timestamp", "timestamp-with-tz", "timestamp-without-tz"}:
            return (
                TimestampNTZType() if hints.timezone is False or logical == "timestamp-without-tz" else TimestampType()
            )
        if node.type == "integer" and hints.bit_width is not None:
            return IntegerType() if hints.bit_width <= INT32_WIDTH else LongType()
        if node.type == "number" and (logical == "float" or hints.bit_width == INT32_WIDTH):
            return FloatType()
        return {"date": DateType(), "binary": BinaryType(), "fixed": BinaryType()}.get(logical)
