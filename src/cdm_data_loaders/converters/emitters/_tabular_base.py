"""Shared base class and helpers for tabular schema emitters (PySpark and PyArrow)."""

import logging
from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import Any, ClassVar, Final

from frozendict import frozendict
from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field, PositiveInt, field_validator

from cdm_data_loaders.converters.core.constants import DECIMAL128_MAX_PRECISION, INT32_MAX, INT32_MIN
from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.inference import decimal_places, is_unconstrained_node, json_type_from_enum
from cdm_data_loaders.converters.core.io import ExtraMetadataKeywords
from cdm_data_loaders.converters.core.ir import Field as SchemaField
from cdm_data_loaders.converters.core.ir import NodeHints, SchemaDocument, TypedNode
from cdm_data_loaders.converters.core.ir_values import MutableValue, Value, mutable_value
from cdm_data_loaders.converters.core.metadata import DEFAULT_METADATA_KEYWORDS, ConversionContext

DEFAULT_STRING_FORMATS: Final[tuple[str, ...]] = (
    "time",
    "duration",
    "email",
    "hostname",
    "idn-email",
    "idn-hostname",
    "ipv4",
    "ipv6",
    "iri-reference",
    "iri",
    "uri-reference",
    "uri",
    "uuid",
)


def merge_format_map_with_defaults[DataTypeT](
    value: object,
    default_map: Mapping[str, DataTypeT],
    data_type_cls: type[DataTypeT],
    target_label: str,
) -> object:
    """Validate format overrides and merge them into the built-in mapping.

    :raises ValueError: if isinstance(value, Mapping) or any((not isinstance(key, str) or not isinstance(item, data_type_cls) for key, item in value.items()))
    """
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) or not isinstance(item, data_type_cls) for key, item in value.items()):
            msg = f"format_map must map strings to {target_label} DataType instances"
            raise ValueError(msg)
        return frozendict({**default_map, **value})
    return value


def make_format_map_validator[DataTypeT](
    default_map: Mapping[str, DataTypeT],
    data_type_cls: type[DataTypeT],
    target_label: str,
) -> Callable[[object], object]:
    """Create a Pydantic ``BeforeValidator`` merging non-empty ``format_map`` overrides with ``default_map``.

    :param Mapping[str, DataTypeT] default_map: Built-in format mapping used as fallback defaults.
    :param type[DataTypeT] data_type_cls: Required target data type base class.
    :param str target_label: Target backend label for validation diagnostics.
    :return Callable[[object], object]: Validator function merging non-empty overrides into ``default_map``.
    """

    def _validate(value: object) -> object:
        if not value:
            return value
        return merge_format_map_with_defaults(value, default_map, data_type_cls, target_label)

    return _validate


def fits_int32_bounds(node: TypedNode) -> bool:
    """Return True when both integer bounds are present and fit inside signed int32."""
    minimum = node.constraints.get("minimum", node.constraints.get("exclusiveMinimum"))
    maximum = node.constraints.get("maximum", node.constraints.get("exclusiveMaximum"))
    return (
        isinstance(minimum, (int, float, Decimal))
        and isinstance(maximum, (int, float, Decimal))
        and minimum >= INT32_MIN
        and maximum <= INT32_MAX
    )


def element_nullable(node: TypedNode) -> bool:
    """Honor non-null element facts from typed sources; JSON item schemas stay nullable."""
    raw_json = node.provenance is None or (node.provenance.source == "json-schema" and node.hints.logical_type is None)
    return raw_json or node.nullable is not False


def infer_enum_type[DataTypeT](values: list[object], type_map: Mapping[str, DataTypeT]) -> DataTypeT:
    """Map homogeneous JSON enum values to target scalar types."""
    return type_map[json_type_from_enum(values)]


def resolve_logical_decimal(
    hints: NodeHints,
    *,
    default_precision: int = DECIMAL128_MAX_PRECISION,
    max_precision: int = DECIMAL128_MAX_PRECISION,
    target_label: str,
    error_cls: type[ConversionError],
) -> tuple[int, int]:
    """Validate and resolve decimal precision and scale from logical hints.

    :raises ConversionError: If precision or scale is unsupported; ``error_cls`` selects the concrete class.
    """
    precision = hints.precision if hints.precision is not None else default_precision
    scale = hints.scale if hints.scale is not None else 0
    if not 1 <= precision <= max_precision or scale > precision:
        msg = f"Unsupported {target_label} decimal precision/scale: ({precision}, {scale})"
        raise error_cls(msg)
    return precision, scale


class _TabularEmitterBase[DataTypeT](BaseModel):
    """Shared node-dispatch and metadata-selection logic for tabular emitters."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    _error_cls: ClassVar[type[ConversionError]] = ConversionError
    _target_name: ClassVar[str] = ""
    _decimal_target_label: ClassVar[str] = ""
    _string_type_label: ClassVar[str] = "string"
    _struct_type_label: ClassVar[str] = "struct"
    _empty_struct_label: ClassVar[str] = "empty struct"
    _map_type_label: ClassVar[str] = "map"
    _map_value_label: ClassVar[str] = "map value type"
    _union_approx_reason: ClassVar[str] = ""
    _array_label: ClassVar[str] = "arrays"
    _slot_label: ClassVar[str] = "array's"
    _default_format_map: ClassVar[Mapping[str, Any]] = frozendict()
    _format_data_type_cls: ClassVar[type[Any]] = object
    _format_target_label: ClassVar[str] = ""
    _root_struct_name: ClassVar[str] = "struct"
    _root_map_name: ClassVar[str] = "map type"
    _root_table_clause: ClassVar[str] = ""
    _scalar_type_map: ClassVar[Mapping[str, DataTypeT]] = frozendict()
    _enum_type_map: ClassVar[Mapping[str, DataTypeT]] = frozendict()
    _decimal_type_factory: ClassVar[Callable[[int, int], DataTypeT]]

    treat_unknown_as_string: bool = True
    emit_unions_as_json: bool = False
    extra_metadata_keywords: ExtraMetadataKeywords = Field(default_factory=frozenset)
    max_nesting: PositiveInt = Field(default=10)
    format_map: frozendict[str, DataTypeT] = Field(default_factory=frozendict)

    @field_validator("format_map", mode="before")
    @classmethod
    def _merge_with_builtin_format_map(cls, value: object) -> object:
        """Merge non-empty format overrides into the target emitter's built-in mapping."""
        if not value or not cls._default_format_map:
            return value
        return merge_format_map_with_defaults(
            value,
            cls._default_format_map,
            cls._format_data_type_cls,
            cls._format_target_label,
        )

    def _non_struct_root_error(self) -> ConversionError:
        """Build the emitter error explaining why a non-struct root cannot form a table."""
        msg = (
            f"Root JSON Schema did not resolve to {self._root_struct_name}.\nThis can happen if it has no "
            f"'properties' but does have 'patternProperties' or 'additionalProperties', which map to "
            f"{self._root_map_name} instead. {self._root_table_clause}"
        )
        return self._error_cls(msg)

    def _logger(self) -> logging.Logger:
        """Return the concrete emitter module logger."""
        return logging.getLogger(type(self).__module__)

    def build_context(self, validator_cls: type) -> ConversionContext:
        """Build draft-specific metadata policy and report invalid requested keywords."""
        context = ConversionContext(
            validator_cls=validator_cls,
            extra_metadata_keywords=self.extra_metadata_keywords,
        )
        if context.invalid_extra_metadata_keywords:
            self._logger().warning(
                "Ignoring invalid extra_metadata_keywords %s: these are neither recognised JSON Schema "
                "keywords for the detected draft (%s) nor vendor extensions prefixed with 'x-'.",
                sorted(context.invalid_extra_metadata_keywords),
                validator_cls.__name__,
            )
        return context

    def _emit_root_node(self, document: SchemaDocument) -> DataTypeT:
        """Emit the document root using the document's detected JSON Schema validator."""
        validator_cls = document.jsonschema_validator_cls or Draft202012Validator
        return self.emit_node(document.root, self.build_context(validator_cls))

    def emit_node(self, node: TypedNode, ctx: ConversionContext | None = None, depth: int = 0) -> DataTypeT:
        """Emit a scalar or container node without a table-root restriction."""
        if ctx is None:
            ctx = self.build_context(Draft202012Validator)
        logical = self._emit_logical(node)
        if logical is not None:
            return logical
        kind = self._type_name(node)
        if kind in {"object", "array", "map"}:
            return getattr(self, f"_emit_{kind}")(node, ctx, depth)
        if kind in {"boolean", "null", "collapsed-union"}:
            return self._scalar_type_map[kind]
        if kind == "enum":
            values = node.constraints["enum"]
            if isinstance(values, tuple):
                return infer_enum_type(list(values), self._enum_type_map)
        if kind in {"string", "integer", "number"}:
            return getattr(self, f"_emit_{kind}")(node)
        return self._emit_unknown(node, ctx)

    def _select_metadata_parts(
        self, node: TypedNode, ctx: ConversionContext, field: SchemaField | None = None
    ) -> tuple[Mapping[str, Value], dict[str, MutableValue], list[str] | None]:
        """Extract raw metadata values, selected JSON Schema keywords, and optional union types."""
        values = node.aggregate_metadata(field)
        selected = DEFAULT_METADATA_KEYWORDS | ctx.allowed_extra_metadata_keywords
        jsonschema = {key: mutable_value(values[key]) for key in selected if key in values}
        original_union: list[str] | None = None
        if self.emit_unions_as_json:
            declaration = node.declared_type
            if isinstance(declaration, tuple):
                non_null = [kind for kind in declaration if kind != "null"]
                if len(non_null) > 1:
                    original_union = list(non_null)
        return values, jsonschema, original_union

    def _type_name(self, node: TypedNode) -> str:
        """Select declared, enum or inferred types without flattening the IR.

        :raises ConversionError: If a multi-type union is unsupported and ``treat_unknown_as_string`` is false.
        """
        declaration = node.declared_type
        if isinstance(declaration, tuple):
            non_null = [kind for kind in declaration if kind != "null"]
            if not non_null:
                return "null"
            if len(non_null) == 1:
                return non_null[0]
            if not self.treat_unknown_as_string:
                msg = f"Unsupported multi-type union: {list(declaration)!r}"
                raise self._error_cls(msg)
            if self.emit_unions_as_json:
                self._logger().info("Emitting multi-type union %r as JSON string.", list(declaration))
            else:
                self._logger().warning(
                    "Collapsing multi-type union %r to %s.", list(declaration), self._string_type_label
                )
            return "collapsed-union"
        if declaration is not None:
            return declaration
        if "enum" in node.constraints:
            return "enum"
        return node.inferred_type or node.type

    def _emit_unknown(self, node: TypedNode, ctx: ConversionContext) -> DataTypeT:
        """Approximate combiners or apply strict unsupported-type handling.

        :raises ConversionError: If the node type is unsupported and ``treat_unknown_as_string`` is false.
        """
        if node.type in {"any", "never"} and (node.provenance is None or node.provenance.source == "json-schema"):
            message = (
                f"Boolean JSON Schema `{node.type == 'any'}` has no {self._target_name} equivalent "
                "(unconstrained 'any' type or unsatisfiable 'never' type)."
            )
        else:
            for keyword, branches in (("oneOf", node.one_of), ("anyOf", node.any_of)):
                if branches:
                    self._logger().warning(
                        "Approximating '%s' by using only its first branch for type inference; %s",
                        keyword,
                        self._union_approx_reason,
                    )
                    return self.emit_node(branches[0], ctx)
            for keyword in ("not", "if", "then", "else"):
                if keyword in node.schema_keywords:
                    self._logger().warning(
                        "Ignoring unsupported conditional keyword '%s'; it has no effect on the resulting %s type.",
                        keyword,
                        self._target_name,
                    )
            message = f"Unsupported/unknown schema type: {node.declared_type or node.type!r}"
        if not self.treat_unknown_as_string:
            raise self._error_cls(message)
        self._logger().warning("%s Falling back to %s.", message, self._string_type_label)
        return self._string_type()

    def _resolve_array_element(self, node: TypedNode) -> TypedNode | None:
        """Resolve homogeneous array element node, warning on tuple schemas."""
        element = node.items
        if node.prefix_items is not None:
            self._logger().warning(
                "Array schema uses 'prefixItems' (tuple validation); %s are homogeneous, so "
                "only the first tuple slot's type is used as the %s element type.",
                self._array_label,
                self._slot_label,
            )
            element = node.prefix_items[0] if node.prefix_items else None
        elif isinstance(element, tuple):
            self._logger().warning(
                "Array schema uses tuple-style 'items' (list of schemas); %s are "
                "homogeneous, so only the first item's type is used as the %s element type.",
                self._array_label,
                self._slot_label,
            )
            element = element[0] if element else None
        if element is None or is_unconstrained_node(element):
            return None
        return element

    def _emit_object(self, node: TypedNode, ctx: ConversionContext, depth: int = 0) -> DataTypeT:
        """Emit fixed fields, a dynamic map, or an empty struct."""
        log = self._logger()
        if depth >= self.max_nesting:
            log.warning(
                "Max nesting limit (%d) reached; collapsing object to %s.",
                self.max_nesting,
                self._string_type_label,
            )
            return self._string_type()

        additional = node.additional_properties
        schema_additional = additional is not None and additional.type not in {"any", "never"}
        if node.properties:
            if node.pattern_properties or schema_additional:
                log.warning(
                    "Object schema declares both fixed 'properties' and dynamic 'patternProperties' / "
                    "'additionalProperties'; %s requires fixed field names, so the "
                    "dynamic keys are ignored.",
                    self._struct_type_label,
                )
            return self._struct_type(node.properties, ctx, depth)
        value_node = additional if schema_additional else None
        if node.pattern_properties:
            if len(node.pattern_properties) > 1:
                log.warning(
                    "Multiple 'patternProperties' patterns found; only the first pattern's schema is "
                    "used as the %s, since %s has a single value type.",
                    self._map_value_label,
                    self._map_type_label,
                )
            value_node = next(iter(node.pattern_properties.values()))
        if value_node is not None:
            return self._map_type(
                self._string_type(),
                self.emit_node(value_node, ctx, depth + 1),
                value_nullable=True,
            )
        log.warning(
            "Object schema has no 'properties', 'patternProperties', or schema-valued "
            "'additionalProperties'; converting to an %s.",
            self._empty_struct_label,
        )
        return self._struct_type((), ctx, depth)

    def _emit_map(self, node: TypedNode, ctx: ConversionContext, depth: int = 0) -> DataTypeT:
        """Emit a map with independently typed keys and values.

        :raises ConversionError: If ``node.key_type`` or ``node.value_type`` is ``None``.
        """
        if node.key_type is None or node.value_type is None:
            msg = "Map nodes require both key_type and value_type"
            raise self._error_cls(msg)
        return self._map_type(
            self.emit_node(node.key_type, ctx, depth + 1),
            self.emit_node(node.value_type, ctx, depth + 1),
            value_nullable=element_nullable(node.value_type),
        )

    def _emit_array(self, node: TypedNode, ctx: ConversionContext, depth: int = 0) -> DataTypeT:
        """Emit homogeneous arrays, approximating tuple schemas by their first slot."""
        element = self._resolve_array_element(node)
        if element is None:
            return self._array_type(self._string_type(), element_nullable=True)
        return self._array_type(
            self.emit_node(element, ctx, depth + 1),
            element_nullable=element_nullable(element),
        )

    def _emit_string(self, node: TypedNode) -> DataTypeT:
        """Map recognized formats to target types."""
        default = self._string_type()
        value = node.constraints.get("format")
        return self.format_map.get(value, default) if isinstance(value, str) else default

    def _emit_integer(self, node: TypedNode) -> DataTypeT:
        """Use int32 only when both bounds fit."""
        return self._int32_type() if fits_int32_bounds(node) else self._int64_type()

    def _emit_number(self, node: TypedNode) -> DataTypeT:
        """Derive decimal scale from numeric JSON multipleOf values.

        :raises ConversionError: If ``multipleOf`` has more than ``DECIMAL128_MAX_PRECISION`` decimal places.
        """
        multiple = node.constraints.get("multipleOf")
        if isinstance(multiple, (int, float, Decimal)):
            scale = decimal_places(multiple)
            if scale > DECIMAL128_MAX_PRECISION:
                msg = (
                    f"Unsupported {self._decimal_target_label} decimal precision/scale: "
                    f"({DECIMAL128_MAX_PRECISION}, {scale})"
                )
                raise self._error_cls(msg)
            return self._decimal128_type(DECIMAL128_MAX_PRECISION, scale)
        return self._float64_type()

    def _string_type(self) -> DataTypeT:
        """Return the target string type.

        :return DataTypeT: Target string data type.
        """
        return self._scalar_type_map["string"]

    def _int32_type(self) -> DataTypeT:
        """Return the target 32-bit integer type.

        :return DataTypeT: Target 32-bit integer data type.
        """
        return self._scalar_type_map["int32"]

    def _int64_type(self) -> DataTypeT:
        """Return the target 64-bit integer type.

        :return DataTypeT: Target 64-bit integer data type.
        """
        return self._scalar_type_map["int64"]

    def _float64_type(self) -> DataTypeT:
        """Return the target 64-bit floating-point type.

        :return DataTypeT: Target 64-bit floating-point data type.
        """
        return self._scalar_type_map["float64"]

    def _decimal128_type(self, precision: int, scale: int) -> DataTypeT:
        """Construct the target decimal type.

        :param int precision: Decimal precision.
        :param int scale: Decimal scale.
        :return DataTypeT: Target decimal data type.
        """
        return self._decimal_type_factory(precision, scale)

    def _struct_type(self, properties: tuple[SchemaField, ...], ctx: ConversionContext, depth: int) -> DataTypeT:
        """Build a target struct type.

        :param tuple[SchemaField, ...] properties: Fields to include in the struct.
        :param ConversionContext ctx: Draft-specific metadata context.
        :param int depth: Current nesting depth.
        :return DataTypeT: Target struct type.
        :raises NotImplementedError: Always; concrete emitters must override this method.
        """
        raise NotImplementedError

    def _map_type(self, key_type: DataTypeT, value_type: DataTypeT, *, value_nullable: bool) -> DataTypeT:
        """Build a target map type.

        :param DataTypeT key_type: Type of map keys.
        :param DataTypeT value_type: Type of map values.
        :param bool value_nullable: Whether map values can be null.
        :return DataTypeT: Target map type.
        :raises NotImplementedError: Always; concrete emitters must override this method.
        """
        raise NotImplementedError

    def _array_type(self, element_type: DataTypeT, *, element_nullable: bool) -> DataTypeT:
        """Build a target array type.

        :param DataTypeT element_type: Type of array elements.
        :param bool element_nullable: Whether array elements can be null.
        :return DataTypeT: Target array type.
        :raises NotImplementedError: Always; concrete emitters must override this method.
        """
        raise NotImplementedError

    def _emit_logical(self, node: TypedNode) -> DataTypeT | None:
        """Map logical type hints to a target type.

        :param TypedNode node: Node with logical type hints.
        :return DataTypeT | None: Target type, or ``None`` if no mapping applies.
        :raises NotImplementedError: Always; concrete emitters must override this method.
        """
        raise NotImplementedError
