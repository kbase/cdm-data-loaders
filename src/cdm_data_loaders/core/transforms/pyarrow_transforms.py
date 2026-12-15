"""PyArrow column transform helpers for XSV table columns.

Each public transform accepts ``column_name`` as a :data:`FieldPath`:

- A single string (such as ``"col.with.dots"``) or 1-element sequence selects a top-level table column
  literally without splitting on dots.
- A multi-element sequence (such as ``("hits", "taxon")`` or ``("by_id", "value", "raw")``) starts at
  root column ``path[0]`` and traverses nested Arrow containers:

  - List containers (``list``, ``large_list``, ``fixed_size_list``, ``list_view``, ``large_list_view``)
    unwrap automatically at intermediate steps without consuming a path segment.
  - Struct containers (``pa.struct``) select the named child field.
  - Map containers (``pa.map_``) select the map key or item field by name (``"key"`` and ``"value"`` by
    default; transforming map keys sets ``keys_sorted=False``).

:func:`prefix_column`, :func:`preferred_prefix`, :func:`regex_replace`, :func:`regex_parse`, :func:`iso_date`,
:func:`to_boolean`, and :func:`null_sentinel` also unwrap list layers at the target leaf, whereas
:func:`split_column_to_list` requires a scalar UTF-8 string leaf. Leaving ``output_column=None`` on
:func:`prefix_column`, :func:`preferred_prefix`, :func:`regex_replace`, :func:`regex_parse`, :func:`iso_date`,
:func:`to_boolean`, or :func:`null_sentinel` overwrites the
target column or nested struct or map field in place. Supplying ``output_column`` on a multi-step path (or calling :func:`split_column_to_list` on a
multi-step path) requires the immediate parent of the final segment to be a ``pa.StructType`` and appends
the output field as a sibling inside that struct.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from logging import Logger, getLogger
from typing import Annotated, Final

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from bioregistry import normalize_prefix
from pydantic import BaseModel, ConfigDict, Field, PositiveInt, StringConstraints, validate_call

from cdm_data_loaders.utils.arrow_schema import ARROW_LIST_TYPES, is_any_string_type
from cdm_data_loaders.utils.pydantic_utils import NonEmptyStr

logger: Logger = getLogger(__name__)

EMPTY_STRING_SCALAR: Final[pa.StringScalar] = pa.scalar("", type=pa.string())
EMPTY_STRING_ARRAY: Final[pa.StringArray] = pa.array([], type=pa.string())
MAX_RE2_BACKREFERENCE_GROUPS: Final[int] = 9
VALIDATE_CALL_CONFIG: Final[ConfigDict] = ConfigDict(arbitrary_types_allowed=True, strict=True)

DEFAULT_TRUE_STRINGS: Final[frozenset[str]] = frozenset({"true", "t", "yes", "y", "1"})
"""Default lower-cased string values interpreted as ``True`` by :func:`to_boolean`."""

DEFAULT_FALSE_STRINGS: Final[frozenset[str]] = frozenset({"false", "f", "no", "n", "0"})
"""Default lower-cased string values interpreted as ``False`` by :func:`to_boolean`."""

DEFAULT_NULL_SENTINELS: Final[frozenset[str]] = frozenset({"null", "none", "n/a", "na", "nan", "nil", "-", ""})
"""Default lower-cased string values replaced with null by :func:`null_sentinel`."""


type NonBlankStr = Annotated[str, StringConstraints(pattern=r"\S")]
"""String containing at least one non-whitespace character."""
type FieldPath = NonBlankStr | Annotated[Sequence[NonBlankStr], Field(min_length=1)]
"""Top-level column name or non-empty sequence of root column and nested struct or map field names."""
type LeafTypeResolver = Callable[[pa.DataType, pa.DataType], pa.DataType]
type ChunkLeafFn = Callable[[pa.Array], pa.Array]


@dataclass(frozen=True, slots=True)
class ColumnOp:
    """Leaf type resolver and chunk array transform for a column operation.

    :param LeafTypeResolver leaf_resolver: Callable validating and mapping the target leaf type.
    :param ChunkLeafFn leaf_fn: Callable transforming the target leaf Arrow array chunk.
    :param bool unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped before applying ``leaf_fn``.
    """

    leaf_resolver: LeafTypeResolver
    leaf_fn: ChunkLeafFn
    unwrap_leaf_lists: bool = True


@dataclass(frozen=True, slots=True)
class AppendTarget:
    """Specification for resolving an appended sibling struct field type.

    :param str leaf_name: Existing struct field name providing the source array.
    :param str target_name: Sibling field name appended to the parent struct.
    :param LeafTypeResolver leaf_resolver: Callable validating and mapping the target leaf type.
    :param bool unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    """

    leaf_name: str
    target_name: str
    leaf_resolver: LeafTypeResolver
    unwrap_leaf_lists: bool


@dataclass(frozen=True, slots=True)
class ResolvedColumnTarget:
    """Validated table column index, path, and resolved output Arrow data type.

    :param int col_idx: Root column index inside the input PyArrow table.
    :param tuple[str, ...] path: Normalized root column name and nested field segments.
    :param pa.DataType out_col_type: Resolved output PyArrow data type for the modified or appended column.
    :param str | None output_column: Optional target name when appending rather than overwriting.
    :param bool unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    """

    col_idx: int
    path: tuple[str, ...]
    out_col_type: pa.DataType
    output_column: str | None
    unwrap_leaf_lists: bool


@dataclass(frozen=True, slots=True)
class RegexParseSpec:
    """Validated specification for extracting typed struct fields with a regular expression.

    :param str pattern: RE2 regular expression applied to each input string.
    :param pa.StructType struct_type: Target PyArrow struct type for each parsed value.
    :param tuple[tuple[pa.Field, str], ...] field_replacements: Ordered pairs of target struct field and RE2 replacement string.
    """

    pattern: str
    struct_type: pa.StructType
    field_replacements: tuple[tuple[pa.Field, str], ...]


class RegexReplaceOptions(BaseModel):
    """Optional settings configuring :func:`regex_replace`.

    :param PositiveInt | None max_replacements: Maximum replacements per string, or ``None`` for all matches.
    :param NonBlankStr | None output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    max_replacements: PositiveInt | None = None
    output_column: NonBlankStr | None = None


class RegexParseOptions(BaseModel):
    r"""Optional settings configuring :func:`regex_parse`.

    :param Mapping[str, str] | None output_mapping: Optional mapping from schema field names to RE2 replacement strings; defaults to ``\1``, ``\2``, ... in field order when ``None``.
    :param NonBlankStr | None output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid", frozen=True, strict=True)

    output_mapping: Mapping[str, str] | None = None
    output_column: NonBlankStr | None = None


class PrefixOptions(BaseModel):
    """Optional settings configuring :func:`prefix_column`.

    :param bool preserve_empty: Whether empty strings remain unchanged; defaults to ``False``.
    :param bool allow_integer: Whether integer leaves are accepted and cast to strings; defaults to ``False``.
    :param NonBlankStr | None output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    preserve_empty: bool = False
    allow_integer: bool = False
    output_column: NonBlankStr | None = None


class PreferredPrefixOptions(PrefixOptions):
    """Optional settings configuring :func:`preferred_prefix`.

    :param bool preserve_empty: Whether empty strings remain unchanged; defaults to ``True``.
    :param bool allow_integer: Whether integer leaves are accepted and cast to strings; defaults to ``True``.
    :param NonBlankStr | None output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    """

    preserve_empty: bool = True
    allow_integer: bool = True


class NullSentinelOptions(BaseModel):
    """Optional settings configuring :func:`null_sentinel`.

    :param Sequence[NonEmptyStr] | frozenset[NonEmptyStr] sentinels: Sentinel strings to replace with null; defaults to :data:`DEFAULT_NULL_SENTINELS`.
    :param bool case_sensitive: Whether sentinel matching is case-sensitive; defaults to ``False``.
    :param bool strip: Whether leading and trailing whitespace is trimmed before matching; defaults to ``True``.
    :param NonBlankStr | None output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    sentinels: Sequence[NonEmptyStr] | frozenset[NonEmptyStr] = DEFAULT_NULL_SENTINELS
    case_sensitive: bool = False
    strip: bool = True
    output_column: NonBlankStr | None = None


class ToBooleanOptions(BaseModel):
    """Optional settings configuring :func:`to_boolean`.

    :param Sequence[NonEmptyStr] | frozenset[NonEmptyStr] true: String tokens mapped to ``True``; defaults to :data:`DEFAULT_TRUE_STRINGS`.
    :param Sequence[NonEmptyStr] | frozenset[NonEmptyStr] false: String tokens mapped to ``False``; defaults to :data:`DEFAULT_FALSE_STRINGS`.
    :param NonBlankStr | None output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    true: Sequence[NonEmptyStr] | frozenset[NonEmptyStr] = DEFAULT_TRUE_STRINGS
    false: Sequence[NonEmptyStr] | frozenset[NonEmptyStr] = DEFAULT_FALSE_STRINGS
    output_column: NonBlankStr | None = None


def _to_field_path(field_path: FieldPath) -> tuple[str, ...]:
    """Normalize a validated field name or path sequence to a tuple of strings.

    :param FieldPath field_path: Validated single field name or path sequence.
    :return tuple[str, ...]: Tuple of field path segments.
    """
    if isinstance(field_path, str):
        # treat str as a literal field name because Arrow names can contain dots
        return (field_path,)
    return tuple(field_path)


def _with_list_value_field(dtype: pa.DataType, value_field: pa.Field) -> pa.DataType:
    """Rebuild a list or list-view PyArrow data type with an updated element field.

    :param pa.DataType dtype: Source list or list-view PyArrow data type.
    :param pa.Field value_field: Replacement child element field preserving metadata and nullability.
    :return pa.DataType: Target list or list-view PyArrow data type matching the container kind of ``dtype``.
    """
    if pa.types.is_list(dtype):
        return pa.list_(value_field)
    if pa.types.is_large_list(dtype):
        return pa.large_list(value_field)
    if pa.types.is_fixed_size_list(dtype):
        return pa.list_(value_field, dtype.list_size)
    if pa.types.is_list_view(dtype):
        return pa.list_view(value_field)
    return pa.large_list_view(value_field)


def _resolve_scalar_output_type(dtype: pa.DataType, full_dtype: pa.DataType) -> pa.DataType:
    """Resolve the output scalar Arrow type for ``dtype`` or raise ``TypeError``.

    :param pa.DataType dtype: Scalar or child element PyArrow data type.
    :param pa.DataType full_dtype: Full column PyArrow data type reported in error messages.
    :return pa.DataType: ``pa.string()`` for integer inputs or ``dtype`` for supported string types.
    :raises TypeError: If ``dtype`` is neither an integer type nor a supported string type.
    """
    if pa.types.is_integer(dtype):
        return pa.string()
    if is_any_string_type(dtype):
        return dtype
    msg = f"Unsupported column data type: {full_dtype}"
    raise TypeError(msg)


def _resolve_string_leaf_type(dtype: pa.DataType, full_dtype: pa.DataType) -> pa.DataType:
    """Validate that a leaf PyArrow data type is a supported string type.

    :param pa.DataType dtype: Scalar leaf PyArrow data type.
    :param pa.DataType full_dtype: Full column PyArrow data type reported in error messages.
    :return pa.DataType: Unchanged ``dtype`` when it is a supported Arrow string type.
    :raises TypeError: If ``dtype`` is not a supported Arrow string type.
    """
    if is_any_string_type(dtype):
        return dtype
    msg = f"Unsupported column data type: {full_dtype}"
    raise TypeError(msg)


def _fixed_leaf_type(_dtype: pa.DataType, _full_dtype: pa.DataType, *, out_type: pa.DataType) -> pa.DataType:
    """Return a pre-resolved output leaf data type.

    :param pa.DataType _dtype: Input leaf PyArrow data type (unused).
    :param pa.DataType _full_dtype: Root column PyArrow data type (unused).
    :param pa.DataType out_type: Pre-resolved target PyArrow data type.
    :return pa.DataType: ``out_type``.
    """
    return out_type


def _resolve_split_leaf_type(
    dtype: pa.DataType,
    full_dtype: pa.DataType,
    *,
    out_type: pa.DataType | None = None,
    label: str | None = None,
) -> pa.DataType:
    """Validate a split target string leaf and resolve its output list type.

    :param pa.DataType dtype: Leaf PyArrow data type at the target column or struct field.
    :param pa.DataType full_dtype: Root column PyArrow data type reported in error messages.
    :param pa.DataType | None out_type: Optional output list type; defaults to ``pa.list_(dtype)``.
    :param str | None label: Optional field or column label used in error messages.
    :return pa.DataType: ``out_type`` when supplied, otherwise an Arrow ``list`` wrapping ``dtype``.
    :raises TypeError: If ``dtype`` is not a supported Arrow string type.
    """
    if not is_any_string_type(dtype):
        msg = (
            f"{label} must have a string data type, got {dtype}"
            if label
            else f"Unsupported column data type: {full_dtype}"
        )
        raise TypeError(msg)
    return pa.list_(dtype) if out_type is None else out_type


def _resolve_iso_date_leaf_type(dtype: pa.DataType, full_dtype: pa.DataType) -> pa.DataType:
    """Validate a string leaf and resolve its output type to ``date32``.

    :param pa.DataType dtype: Scalar leaf PyArrow data type.
    :param pa.DataType full_dtype: Full column PyArrow data type reported in error messages.
    :return pa.DataType: ``pa.date32()`` for supported string inputs.
    :raises TypeError: If ``dtype`` is not a supported Arrow string type.
    """
    _resolve_string_leaf_type(dtype, full_dtype)
    return pa.date32()


def _resolve_nested_output_type(
    dtype: pa.DataType,
    path: tuple[str, ...],
    full_dtype: pa.DataType,
    leaf_resolver: LeafTypeResolver,
    *,
    unwrap_leaf_lists: bool = True,
) -> pa.DataType:
    """Resolve the output Arrow type across nested list, struct, and map containers.

    :param pa.DataType dtype: Current PyArrow data type along the traversal.
    :param tuple[str, ...] path: Remaining struct or map field path segments.
    :param pa.DataType full_dtype: Root column PyArrow data type reported in error messages.
    :param LeafTypeResolver leaf_resolver: Resolver validating and mapping the target leaf type.
    :param bool unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :return pa.DataType: Target PyArrow data type preserving container structure, nullability, and field metadata.
    :raises KeyError: If a struct or map field name in ``path`` does not exist.
    :raises TypeError: If ``path`` traverses into a non-container type or reaches an unsupported leaf type.
    """
    if isinstance(dtype, ARROW_LIST_TYPES) and (bool(path) or unwrap_leaf_lists):
        value_field = dtype.value_field
        out_val_type = _resolve_nested_output_type(
            value_field.type,
            path,
            full_dtype,
            leaf_resolver,
            unwrap_leaf_lists=unwrap_leaf_lists,
        )
        return _with_list_value_field(dtype, value_field.with_type(out_val_type))
    if path:
        step, *rest = path
        rest_tuple = tuple(rest)
        if pa.types.is_struct(dtype):
            idx = dtype.get_field_index(step)
            if idx == -1:
                msg = f"Field {step!r} not found in struct type {dtype}"
                raise KeyError(msg)
            fields = list(dtype)
            fields[idx] = fields[idx].with_type(
                _resolve_nested_output_type(
                    fields[idx].type,
                    rest_tuple,
                    full_dtype,
                    leaf_resolver,
                    unwrap_leaf_lists=unwrap_leaf_lists,
                )
            )
            return pa.struct(fields)
        if pa.types.is_map(dtype):
            if step == dtype.key_field.name:
                out_key = _resolve_nested_output_type(
                    dtype.key_field.type,
                    rest_tuple,
                    full_dtype,
                    leaf_resolver,
                    unwrap_leaf_lists=unwrap_leaf_lists,
                )
                # key transforms can alter sort order, so clear keys_sorted
                return pa.map_(dtype.key_field.with_type(out_key), dtype.item_field, keys_sorted=False)
            if step == dtype.item_field.name:
                out_item = _resolve_nested_output_type(
                    dtype.item_field.type,
                    rest_tuple,
                    full_dtype,
                    leaf_resolver,
                    unwrap_leaf_lists=unwrap_leaf_lists,
                )
                return pa.map_(dtype.key_field, dtype.item_field.with_type(out_item), keys_sorted=dtype.keys_sorted)
            msg = f"Field {step!r} not found in map type {dtype}"
            raise KeyError(msg)
        msg = f"Cannot traverse field {step!r} into {dtype} in column data type {full_dtype}"
        raise TypeError(msg)
    return leaf_resolver(dtype, full_dtype)


def _apply_chunk_transform(
    chunk: pa.Array,
    out_type: pa.DataType,
    path: tuple[str, ...],
    leaf_fn: ChunkLeafFn,
    *,
    unwrap_leaf_lists: bool = True,
) -> pa.Array:
    """Apply ``leaf_fn`` across nested list, struct, and map arrays inside a chunk.

    :param pa.Array chunk: Arrow array chunk to traverse.
    :param pa.DataType out_type: Target PyArrow data type for ``chunk``.
    :param tuple[str, ...] path: Remaining struct or map field path segments.
    :param ChunkLeafFn leaf_fn: Callable transforming the target array at the end of traversal.
    :param bool unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :return pa.Array: Reconstructed Arrow array matching ``out_type``.
    """
    if isinstance(chunk.type, ARROW_LIST_TYPES) and (bool(path) or unwrap_leaf_lists):
        child_out = _apply_chunk_transform(
            chunk.values,
            out_type.value_field.type,
            path,
            leaf_fn,
            unwrap_leaf_lists=unwrap_leaf_lists,
        )
        # reconstruct via buffers so sliced offsets, list_view, and zero-length fixed-size lists stay valid
        return pa.Array.from_buffers(
            out_type,
            len(chunk),
            chunk.buffers()[: out_type.num_buffers],
            null_count=chunk.null_count,
            offset=chunk.offset,
            children=[child_out],
        )
    if path:
        step, *rest = path
        rest_tuple = tuple(rest)
        if pa.types.is_struct(chunk.type):
            idx = chunk.type.get_field_index(step)
            fields = list(out_type)
            children = [chunk.field(i) for i in range(chunk.type.num_fields)]
            children[idx] = _apply_chunk_transform(
                children[idx],
                fields[idx].type,
                rest_tuple,
                leaf_fn,
                unwrap_leaf_lists=unwrap_leaf_lists,
            )
            mask = chunk.is_null() if chunk.null_count else None
            return pa.StructArray.from_arrays(children, fields=fields, mask=mask)
        kv = chunk.values
        key_arr = kv.field(0)
        item_arr = kv.field(1)
        if step == chunk.type.key_field.name:
            key_arr = _apply_chunk_transform(
                key_arr,
                out_type.key_field.type,
                rest_tuple,
                leaf_fn,
                unwrap_leaf_lists=unwrap_leaf_lists,
            )
        else:
            item_arr = _apply_chunk_transform(
                item_arr,
                out_type.item_field.type,
                rest_tuple,
                leaf_fn,
                unwrap_leaf_lists=unwrap_leaf_lists,
            )
        new_kv = pa.StructArray.from_arrays([key_arr, item_arr], fields=[out_type.key_field, out_type.item_field])
        return pa.Array.from_buffers(
            out_type,
            len(chunk),
            chunk.buffers()[:2],
            null_count=chunk.null_count,
            offset=chunk.offset,
            children=[new_kv],
        )
    return leaf_fn(chunk)


def _resolve_struct_append_type(
    dtype: pa.DataType,
    full_dtype: pa.DataType,
    *,
    spec: AppendTarget,
) -> pa.DataType:
    """Validate and build the target ``pa.StructType`` after appending ``spec.target_name``.

    :param pa.DataType dtype: Parent Arrow data type expected to be a ``pa.StructType``.
    :param pa.DataType full_dtype: Root column PyArrow data type reported in error messages.
    :param AppendTarget spec: Appended sibling field specification.
    :return pa.DataType: Target ``pa.StructType`` with the transformed sibling field appended.
    :raises TypeError: If ``dtype`` is not a struct or the source field type is unsupported.
    :raises KeyError: If ``spec.leaf_name`` is absent from ``dtype``.
    :raises ValueError: If ``spec.target_name`` already exists in ``dtype``.
    """
    if not pa.types.is_struct(dtype):
        msg = f"Parent of {spec.leaf_name!r} in {full_dtype} must be a struct data type, got {dtype}"
        raise TypeError(msg)
    leaf_idx = dtype.get_field_index(spec.leaf_name)
    if leaf_idx == -1:
        msg = f"Field {spec.leaf_name!r} not found in struct type {dtype}"
        raise KeyError(msg)
    leaf_field = dtype[leaf_idx]
    out_leaf_type = _resolve_nested_output_type(
        leaf_field.type,
        (),
        full_dtype,
        spec.leaf_resolver,
        unwrap_leaf_lists=spec.unwrap_leaf_lists,
    )
    if dtype.get_field_index(spec.target_name) != -1:
        msg = f"Output field {spec.target_name!r} already exists in struct type {dtype}"
        raise ValueError(msg)
    return pa.struct([*list(dtype), pa.field(spec.target_name, out_leaf_type, nullable=leaf_field.nullable)])


def _append_struct_field_chunk(
    chunk: pa.Array,
    *,
    leaf_name: str,
    target_name: str,
    op: ColumnOp,
) -> pa.Array:
    """Transform ``leaf_name`` inside ``chunk`` and append ``target_name`` as a struct sibling.

    :param pa.Array chunk: PyArrow ``StructArray`` chunk containing ``leaf_name``.
    :param str leaf_name: Name of the source child field to transform.
    :param str target_name: Appended sibling field name.
    :param ColumnOp op: Column operation resolving the output leaf type and transforming the leaf chunk.
    :return pa.Array: Reconstructed ``StructArray`` preserving existing fields, metadata, and parent nulls.
    """
    leaf_idx = chunk.type.get_field_index(leaf_name)
    leaf_field = chunk.type[leaf_idx]
    out_leaf_type = _resolve_nested_output_type(
        leaf_field.type,
        (),
        leaf_field.type,
        op.leaf_resolver,
        unwrap_leaf_lists=op.unwrap_leaf_lists,
    )
    new_child = _apply_chunk_transform(
        chunk.field(leaf_idx),
        out_leaf_type,
        (),
        op.leaf_fn,
        unwrap_leaf_lists=op.unwrap_leaf_lists,
    )
    fields = [*list(chunk.type), pa.field(target_name, out_leaf_type, nullable=leaf_field.nullable)]
    children = [*[chunk.field(i) for i in range(chunk.type.num_fields)], new_child]
    mask = chunk.is_null() if chunk.null_count else None
    return pa.StructArray.from_arrays(children, fields=fields, mask=mask)


def _resolve_column_target(
    table: pa.Table,
    path: tuple[str, ...],
    leaf_resolver: LeafTypeResolver,
    *,
    output_column: str | None = None,
    unwrap_leaf_lists: bool = True,
) -> ResolvedColumnTarget:
    """Validate ``path`` and ``output_column`` against ``table`` and resolve the output column type.

    :param pa.Table table: Input PyArrow table batch.
    :param tuple[str, ...] path: Normalized root column name and nested field segments.
    :param LeafTypeResolver leaf_resolver: Callable validating and mapping the target leaf type.
    :param str | None output_column: Optional target name when appending a new column or struct field.
    :param bool unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :return ResolvedColumnTarget: Validated target column metadata and resolved PyArrow data type.
    :raises KeyError: If any column or field segment in ``path`` is absent.
    :raises TypeError: If a path traversal or leaf type is invalid.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct.
    """
    root_name = path[0]
    col_idx = table.schema.get_field_index(root_name)
    if col_idx == -1:
        msg = f"Column {root_name!r} not found in table schema"
        raise KeyError(msg)
    root_field = table.schema.field(col_idx)

    if output_column is None:
        out_col_type = _resolve_nested_output_type(
            root_field.type,
            path[1:],
            root_field.type,
            leaf_resolver,
            unwrap_leaf_lists=unwrap_leaf_lists,
        )
    elif len(path) == 1:
        out_col_type = _resolve_nested_output_type(
            root_field.type,
            (),
            root_field.type,
            leaf_resolver,
            unwrap_leaf_lists=unwrap_leaf_lists,
        )
        if table.schema.get_field_index(output_column) != -1:
            msg = f"Output column {output_column!r} already exists in table schema"
            raise ValueError(msg)
    else:
        append_spec = AppendTarget(
            leaf_name=path[-1],
            target_name=output_column,
            leaf_resolver=leaf_resolver,
            unwrap_leaf_lists=unwrap_leaf_lists,
        )
        out_col_type = _resolve_nested_output_type(
            root_field.type,
            path[1:-1],
            root_field.type,
            partial(_resolve_struct_append_type, spec=append_spec),
            unwrap_leaf_lists=True,
        )

    return ResolvedColumnTarget(
        col_idx=col_idx,
        path=path,
        out_col_type=out_col_type,
        output_column=output_column,
        unwrap_leaf_lists=unwrap_leaf_lists,
    )


def _apply_column_target(table: pa.Table, target: ResolvedColumnTarget, op: ColumnOp) -> pa.Table:
    """Apply ``op`` to ``target`` in ``table`` and return the updated PyArrow table.

    :param pa.Table table: Input PyArrow table batch.
    :param ResolvedColumnTarget target: Validated target column metadata and resolved output data type.
    :param ColumnOp op: Column operation resolving leaf types and transforming leaf chunks.
    :return pa.Table: New PyArrow table with the transformed column or field saved.
    """
    root_field = table.schema.field(target.col_idx)
    col = table.column(target.col_idx)
    if target.output_column is None:
        chunks = [
            _apply_chunk_transform(
                chunk,
                target.out_col_type,
                target.path[1:],
                op.leaf_fn,
                unwrap_leaf_lists=target.unwrap_leaf_lists,
            )
            for chunk in col.chunks
        ]
        out_col = pa.chunked_array(chunks, type=target.out_col_type)
        return table.set_column(target.col_idx, root_field.with_type(target.out_col_type), out_col)
    if len(target.path) == 1:
        chunks = [
            _apply_chunk_transform(
                chunk,
                target.out_col_type,
                (),
                op.leaf_fn,
                unwrap_leaf_lists=target.unwrap_leaf_lists,
            )
            for chunk in col.chunks
        ]
        out_col = pa.chunked_array(chunks, type=target.out_col_type)
        return table.append_column(
            pa.field(target.output_column, target.out_col_type, nullable=root_field.nullable), out_col
        )
    struct_fn = partial(_append_struct_field_chunk, leaf_name=target.path[-1], target_name=target.output_column, op=op)
    chunks = [
        _apply_chunk_transform(chunk, target.out_col_type, target.path[1:-1], struct_fn, unwrap_leaf_lists=True)
        for chunk in col.chunks
    ]
    out_col = pa.chunked_array(chunks, type=target.out_col_type)
    return table.set_column(target.col_idx, root_field.with_type(target.out_col_type), out_col)


def _prefix_values(values: pa.Array, prefix: str, *, preserve_empty: bool) -> pa.Array:
    """Prepend ``prefix`` to non-null scalar string or integer values.

    :param pa.Array values: Scalar Arrow array of supported string or integer values.
    :param str prefix: String to prepend to each non-null value.
    :param bool preserve_empty: Whether empty strings remain unchanged instead of receiving ``prefix``.
    :return pa.Array: Arrow array with prefixed string values.
    """
    dtype = values.type
    if pa.types.is_integer(dtype):
        values = pc.cast(values, pa.string())
        dtype = values.type
    if pa.types.is_string_view(dtype):
        # binary_join_element_wise and if_else have no string_view kernels, so route via large_string
        as_large = pc.cast(values, pa.large_string())
        return pc.cast(_prefix_values(as_large, prefix, preserve_empty=preserve_empty), dtype)
    prefix_scalar = pa.scalar(prefix, type=dtype)
    empty_scalar = pa.scalar("", type=dtype)
    prefixed = pc.binary_join_element_wise(prefix_scalar, values, empty_scalar)
    if preserve_empty:
        return pc.if_else(pc.equal(values, empty_scalar), values, prefixed)
    return prefixed


def _prefix_column(
    table: pa.Table,
    column_name: FieldPath,
    prefix: str,
    *,
    options: PrefixOptions,
) -> pa.Table:
    """Resolve a column target and prepend a prefix to its leaf values.

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested field path.
    :param str prefix: String to prepend to each non-null value.
    :param PrefixOptions options: Prefix value handling and output target options.
    :return pa.Table: New PyArrow table with prefixed target values.
    """
    leaf_resolver = _resolve_scalar_output_type if options.allow_integer else _resolve_string_leaf_type
    path = _to_field_path(column_name)
    target = _resolve_column_target(table, path, leaf_resolver, output_column=options.output_column)
    op = ColumnOp(
        leaf_resolver=leaf_resolver,
        leaf_fn=partial(_prefix_values, prefix=prefix, preserve_empty=options.preserve_empty),
    )
    return _apply_column_target(table, target, op)


@validate_call(config=VALIDATE_CALL_CONFIG)
def prefix_column(
    table: pa.Table,
    column_name: FieldPath,
    prefix: str,
    *,
    options: PrefixOptions | None = None,
) -> pa.Table:
    """Prepend a string to non-null values in a PyArrow table column or nested field.

    Null values remain null and empty strings become ``prefix``. Nested list, struct, and map containers
    are traversed via ``column_name``. By default overwrites the target column or field; set
    ``options.output_column`` to append a new top-level column or, when the immediate parent on a nested
    path is a ``pa.StructType``, a sibling struct field instead.

    By default, :class:`PrefixOptions` sets ``preserve_empty=False`` and ``allow_integer=False``.
    This is the opposite behavior to :func:`preferred_prefix`, which preserves empty strings and casts
    integer values to strings by default via :class:`PreferredPrefixOptions`.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import PrefixOptions, prefix_column

        table = pa.table(
            {
                "name": pa.array(["alpha", "", None], type=pa.string()),
                "aliases": pa.array([["beta", None], None, []], type=pa.list_(pa.string())),
            }
        )
        table = prefix_column(table, "name", "taxon:")
        table = prefix_column(table, "aliases", "taxon:", options=PrefixOptions(output_column="qualified_aliases"))
        assert table.to_pydict() == {
            "name": ["taxon:alpha", "taxon:", None],
            "aliases": [["beta", None], None, []],
            "qualified_aliases": [["taxon:beta", None], None, []],
        }

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path selecting a string, list, struct, or map target.
    :param str prefix: String to prepend to each non-null value; may be empty.
    :param PrefixOptions | None options: Optional prefix settings; defaults to :class:`PrefixOptions`.
    :return pa.Table: New PyArrow table with ``prefix`` prepended to target values.
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        ``prefix`` is not a ``str``, or ``options`` is not a valid :class:`PrefixOptions` or ``None``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct.
    """
    if options is None:
        options = PrefixOptions()
    return _prefix_column(
        table,
        column_name,
        prefix,
        options=options,
    )


def _normalize_preferred_prefix(prefix: str) -> str:
    """Resolve a Bioregistry preferred prefix.

    If the prefix is not registered in Bioregistry, logs an error and falls back to the supplied prefix.

    :param str prefix: Source prefix or synonym to resolve via Bioregistry.
    :return str: Preferred prefix with a trailing colon, or the supplied prefix with a colon if unregistered.
    """
    resolved_prefix = normalize_prefix(prefix, use_preferred=True)
    if resolved_prefix is None:
        logger.error("Prefix %r was not matched in Bioregistry; using prefix as given.", prefix)
        resolved_prefix = prefix
    return resolved_prefix


@validate_call(config=VALIDATE_CALL_CONFIG)
def preferred_prefix(
    table: pa.Table,
    column_name: FieldPath,
    prefix: NonBlankStr,
    *,
    options: PreferredPrefixOptions | None = None,
) -> pa.Table:
    """Prepend the Bioregistry preferred prefix to non-null values in a table column or nested field.

    By default, :class:`PreferredPrefixOptions` sets ``preserve_empty=True`` and ``allow_integer=True``,
    preserving empty strings and casting integer values to strings. This is the opposite behavior to
    :func:`prefix_column`. Pass a custom :class:`PreferredPrefixOptions` instance to override these defaults
    or set ``output_column``.

    Resolves ``prefix`` using ``bioregistry.normalize_prefix(prefix, use_preferred=True)``. If ``prefix``
    is not registered in Bioregistry, logs an error and falls back to ``prefix`` as given. Null values
    and empty strings remain unchanged, integer values are cast to strings, and nested list, struct,
    and map containers are traversed via ``column_name``. By default overwrites the target column or
    field; set ``options.output_column`` to append a new top-level column or, when the immediate parent on a
    nested path is a ``pa.StructType``, a sibling struct field instead.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import preferred_prefix

        table = pa.table(
            {
                "ncbi_taxid": pa.array([562, None], type=pa.int64()),
                "pmids": pa.array([["12345", ""], None], type=pa.list_(pa.string())),
            }
        )
        table = preferred_prefix(table, "ncbi_taxid", "ncbitaxon")
        table = preferred_prefix(table, "pmids", "PMID")
        assert table.to_pydict() == {
            "ncbi_taxid": ["NCBITaxon:562", None],
            "pmids": [["pubmed:12345", ""], None],
        }

    Nested field example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import PreferredPrefixOptions, preferred_prefix

        nested = pa.table(
            {
                "hits": pa.array(
                    [[{"pmid": "12345"}, {"pmid": ""}], None],
                    type=pa.list_(pa.struct([pa.field("pmid", pa.string())])),
                ),
                "xrefs": pa.array([[("primary", 562)], None], type=pa.map_(pa.string(), pa.int64())),
                "meta": pa.array(
                    [{"taxids": [9606, None]}, None],
                    type=pa.struct([pa.field("taxids", pa.list_(pa.int64()))]),
                ),
            }
        )
        nested = preferred_prefix(
            nested,
            ("hits", "pmid"),
            "PMID",
            options=PreferredPrefixOptions(output_column="curie"),
        )
        nested = preferred_prefix(nested, ("xrefs", "value"), "ncbitaxon")
        nested = preferred_prefix(nested, ("meta", "taxids"), "ncbitaxon")
        assert nested.to_pydict() == {
            "hits": [[{"pmid": "12345", "curie": "pubmed:12345"}, {"pmid": "", "curie": ""}], None],
            "xrefs": [[("primary", "NCBITaxon:562")], None],
            "meta": [{"taxids": ["NCBITaxon:9606", None]}, None],
        }

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path selecting a scalar, list, struct, or map target.
    :param NonBlankStr prefix: Source prefix or synonym to resolve via Bioregistry.
    :param PreferredPrefixOptions | None options: Optional prefix settings; defaults to :class:`PreferredPrefixOptions`.
    :return pa.Table: New PyArrow table with ``<preferred_prefix>:`` prepended to target values.
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        ``prefix`` is not a non-blank ``str``, or ``options`` is not a valid :class:`PreferredPrefixOptions` or ``None``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct.
    """
    curie_prefix = _normalize_preferred_prefix(prefix)
    if options is None:
        options = PreferredPrefixOptions()
    return _prefix_column(
        table,
        column_name,
        f"{curie_prefix}:",
        options=options,
    )


def _regex_replace_scalar_values(
    values: pa.Array,
    *,
    pattern: str,
    replacement: str,
    max_replacements: int | None,
) -> pa.Array:
    r"""Replace regex matches across scalar Arrow string values.

    :param pa.Array values: Scalar Arrow array of supported string values.
    :param str pattern: RE2 regular expression pattern.
    :param str replacement: Replacement string supporting RE2 ``\1``..``\9`` backreferences.
    :param int | None max_replacements: Maximum replacements per string, or ``None`` for all matches.
    :return pa.Array: Arrow array of the same type with regex replacements applied.
    """
    dtype = values.type
    if pa.types.is_string_view(dtype):
        # pyarrow.compute.replace_substring_regex has no string_view kernel, so route via large_string
        as_large = pc.cast(values, pa.large_string())
        replaced = pc.replace_substring_regex(as_large, pattern, replacement, max_replacements=max_replacements)
        return pc.cast(replaced, dtype)
    return pc.replace_substring_regex(values, pattern, replacement, max_replacements=max_replacements)


@validate_call(config=VALIDATE_CALL_CONFIG)
def regex_replace(
    table: pa.Table,
    column_name: FieldPath,
    pattern: NonEmptyStr,
    replacement: str,
    *,
    options: RegexReplaceOptions | None = None,
) -> pa.Table:
    r"""Replace matches of ``pattern`` with ``replacement`` in a PyArrow table column or nested field.

    Uses PyArrow's RE2 engine (``pyarrow.compute.replace_substring_regex``), where capture-group
    backreferences in ``replacement`` use ``\1``, ``\2``, and so on. Null values remain null,
    non-matching strings remain unchanged, and nested list, struct, and map containers are traversed
    via ``column_name``. By default overwrites the target column or field; set ``options.output_column``
    to append a new top-level column or, when the immediate parent on a nested path is a ``pa.StructType``,
    a sibling struct field instead.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import RegexReplaceOptions, regex_replace

        table = pa.table(
            {
                "accession": pa.array(["GB_GCA_000001405.15", None], type=pa.string()),
                "lineage": pa.array([["d__Bacteria", "p__Bacillota"], None], type=pa.list_(pa.string())),
            }
        )
        table = regex_replace(table, "accession", r"^(GB|RS)_(GC[AF]_)", r"ncbi.assembly:\2")
        table = regex_replace(
            table,
            "lineage",
            r"^[a-z]__",
            "",
            options=RegexReplaceOptions(max_replacements=1, output_column="clean_lineage"),
        )
        assert table.to_pydict() == {
            "accession": ["ncbi.assembly:GCA_000001405.15", None],
            "lineage": [["d__Bacteria", "p__Bacillota"], None],
            "clean_lineage": [["Bacteria", "Bacillota"], None],
        }

    Nested field example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import RegexReplaceOptions, regex_replace

        nested = pa.table(
            {
                "parsed_taxa": pa.array(
                    [[{"taxon": "s__Escherichia coli", "code": "GB_GCA_000001405.15"}], None],
                    type=pa.list_(pa.struct([pa.field("taxon", pa.string()), pa.field("code", pa.string())])),
                ),
                "xrefs": pa.array(
                    [[("rep", "RS_GCF_000005845.2")], None],
                    type=pa.map_(pa.string(), pa.string()),
                ),
            }
        )
        nested = regex_replace(nested, ("parsed_taxa", "taxon"), r"^[a-z]__", "")
        nested = regex_replace(
            nested,
            ("parsed_taxa", "code"),
            r"^GB_",
            "",
            options=RegexReplaceOptions(output_column="clean_code"),
        )
        nested = regex_replace(nested, ("xrefs", "value"), r"^(GB|RS)_", "")
        assert nested.to_pydict() == {
            "parsed_taxa": [
                [{"taxon": "Escherichia coli", "code": "GB_GCA_000001405.15", "clean_code": "GCA_000001405.15"}],
                None,
            ],
            "xrefs": [[("rep", "GCF_000005845.2")], None],
        }

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path selecting a string, list, struct, or map target.
    :param NonEmptyStr pattern: Non-empty RE2 regular expression pattern to match.
    :param str replacement: Replacement string (may be empty and may contain RE2 ``\1``..``\9`` backreferences).
    :param RegexReplaceOptions | None options: Optional regex replacement settings; defaults to :class:`RegexReplaceOptions`.
    :return pa.Table: New PyArrow table with regex replacements applied.
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        ``pattern`` is not a non-empty ``str``, ``replacement`` is not a ``str``, or ``options`` is invalid.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct.
    :raises pyarrow.ArrowInvalid: If RE2 rejects ``pattern`` or ``replacement``.
    """
    if options is None:
        options = RegexReplaceOptions()
    max_replacements = options.max_replacements
    output_column = options.output_column
    path = _to_field_path(column_name)
    target = _resolve_column_target(table, path, _resolve_string_leaf_type, output_column=output_column)

    # validate RE2 pattern and rewrite string upfront so 0-row and 0-chunk inputs also fail fast
    pc.replace_substring_regex(EMPTY_STRING_SCALAR, pattern, replacement, max_replacements=max_replacements)

    op = ColumnOp(
        leaf_resolver=_resolve_string_leaf_type,
        leaf_fn=partial(
            _regex_replace_scalar_values,
            pattern=pattern,
            replacement=replacement,
            max_replacements=max_replacements,
        ),
    )
    return _apply_column_target(table, target, op)


def _iso_date_scalar_values(values: pa.Array) -> pa.Array:
    """Cast scalar Arrow ISO date strings to ``date32`` values.

    :param pa.Array values: Scalar Arrow array of supported string values.
    :return pa.Array: Arrow ``date32`` array with nulls preserved.
    :raises pyarrow.ArrowInvalid: If a non-null value is not a valid ``YYYY-MM-DD`` date.
    """
    if pa.types.is_string_view(values.type):
        # pyarrow.compute.cast has no string_view to date32 kernel, so route via large_string
        values = pc.cast(values, pa.large_string())
    if values.null_count:
        values = pc.if_else(pc.is_valid(values), values, pa.scalar(None, type=values.type))
    try:
        return pc.cast(values, pa.date32())
    except pa.ArrowInvalid:
        # masked struct slots can contain empty strings that are not semantically present
        empty_is_null = pc.if_else(pc.equal(values, ""), pa.scalar(None, type=values.type), values)
        cast_values = pc.cast(empty_is_null, pa.date32())
        return pa.Array.from_buffers(
            pa.date32(),
            len(cast_values),
            [None, *cast_values.buffers()[1:]],
            null_count=0,
            offset=cast_values.offset,
        )


@validate_call(config=VALIDATE_CALL_CONFIG)
def iso_date(
    table: pa.Table,
    column_name: FieldPath,
    *,
    output_column: NonBlankStr | None = None,
) -> pa.Table:
    """Convert ISO ``YYYY-MM-DD`` strings in a table column or nested field to PyArrow ``date32`` values.

    Uses PyArrow's strict string-to-date cast, which rejects malformed strings and invalid calendar dates.
    Null values remain null, and nested list, struct, and map containers are traversed via ``column_name``.
    By default overwrites the target column or field; pass ``output_column`` to append a new top-level
    column or, when the immediate parent on a nested path is a ``pa.StructType``, a sibling struct field
    instead.

    Example::

        from datetime import date

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import iso_date

        table = pa.table(
            {
                "release_date": pa.array(["2026-11-30", None], type=pa.string()),
                "submission_dates": pa.array([["2024-02-29", "2026-12-01"], None], type=pa.list_(pa.string())),
            }
        )
        table = iso_date(table, "release_date")
        table = iso_date(table, "submission_dates", output_column="parsed_submission_dates")
        assert table.to_pydict() == {
            "release_date": [date(2026, 11, 30), None],
            "submission_dates": [["2024-02-29", "2026-12-01"], None],
            "parsed_submission_dates": [[date(2024, 2, 29), date(2026, 12, 1)], None],
        }

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path selecting a string, list, struct, or map target.
    :param NonBlankStr | None output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    :return pa.Table: New PyArrow table with target values converted to ``pa.date32()``.
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        or ``output_column`` is neither ``None`` nor a non-blank ``str``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct.
    :raises pyarrow.ArrowInvalid: If a non-null value is not a valid ``YYYY-MM-DD`` date.
    """
    path = _to_field_path(column_name)
    target = _resolve_column_target(table, path, _resolve_iso_date_leaf_type, output_column=output_column)
    op = ColumnOp(leaf_resolver=_resolve_iso_date_leaf_type, leaf_fn=_iso_date_scalar_values)
    return _apply_column_target(table, target, op)


def _resolve_boolean_leaf_type(dtype: pa.DataType, full_dtype: pa.DataType) -> pa.DataType:
    """Validate a string or boolean leaf and resolve its output type to ``bool``.

    :param pa.DataType dtype: Scalar leaf PyArrow data type.
    :param pa.DataType full_dtype: Full column PyArrow data type reported in error messages.
    :return pa.DataType: ``pa.bool_()`` for supported string or boolean inputs.
    :raises TypeError: If ``dtype`` is neither a supported Arrow string type nor a boolean type.
    """
    if pa.types.is_boolean(dtype):
        return pa.bool_()
    _resolve_string_leaf_type(dtype, full_dtype)
    return pa.bool_()


def _to_boolean_scalar_values(
    values: pa.Array, *, true_values: frozenset[str], false_values: frozenset[str]
) -> pa.Array:
    """Convert scalar Arrow string values to ``bool`` using explicit true and false token sets.

    Matching is case-insensitive and ignores leading and trailing whitespace. Null values and strings
    that are empty after trimming remain null; the latter covers masked struct slots that hold empty
    strings rather than semantically present values.

    :param pa.Array values: Scalar Arrow array of supported string or boolean values.
    :param frozenset[str] true_values: Lower-cased tokens interpreted as ``True``.
    :param frozenset[str] false_values: Lower-cased tokens interpreted as ``False``.
    :return pa.Array: Arrow ``bool`` array with nulls preserved.
    :raises pyarrow.ArrowInvalid: If a non-null, non-empty value matches neither ``true_values`` nor
        ``false_values``.
    """
    if pa.types.is_boolean(values.type):
        return values
    if pa.types.is_string_view(values.type):
        # pyarrow.compute.utf8_lower has no string_view kernel, so route via large_string
        values = pc.cast(values, pa.large_string())
    normalized = pc.utf8_lower(pc.utf8_trim_whitespace(values))
    is_true = pc.is_in(normalized, value_set=pa.array(sorted(true_values), type=normalized.type))
    is_false = pc.is_in(normalized, value_set=pa.array(sorted(false_values), type=normalized.type))
    is_empty = pc.equal(normalized, "")
    is_null_like = pc.or_kleene(pc.is_null(normalized), is_empty)
    unrecognized = pc.invert(pc.or_kleene(pc.or_kleene(is_true, is_false), is_null_like))
    unrecognized_filled = pc.fill_null(unrecognized, fill_value=False)
    if pc.any(unrecognized_filled).as_py():
        bad_values = pc.unique(pc.filter(values, unrecognized_filled)).to_pylist()
        msg = f"Unrecognized boolean value(s): {bad_values!r}"
        raise pa.ArrowInvalid(msg)
    true_scalar = pa.array([True], type=pa.bool_())[0]
    false_scalar = pa.array([False], type=pa.bool_())[0]
    null_scalar = pa.scalar(None, type=pa.bool_())
    result = pc.if_else(is_true, true_scalar, pc.if_else(is_false, false_scalar, null_scalar))
    return pc.cast(result, pa.bool_())


@validate_call(config=VALIDATE_CALL_CONFIG)
def to_boolean(
    table: pa.Table,
    column_name: FieldPath,
    *,
    options: ToBooleanOptions | None = None,
) -> pa.Table:
    """Convert string values in a table column or nested field to PyArrow ``bool`` values.

    Matching is case-insensitive and ignores leading and trailing whitespace. Null values and strings
    that are empty after trimming remain null, and boolean columns pass through unchanged. By default
    the tokens ``true``, ``t``, ``yes``, ``y``, and ``1`` map to ``True`` and ``false``, ``f``, ``no``,
    ``n``, and ``0`` map to ``False``; supply a :class:`ToBooleanOptions` instance with ``true`` and
    ``false`` token sequences to override these defaults. Any other non-null value raises
    ``pyarrow.ArrowInvalid``. Nested list, struct, and map containers are traversed via ``column_name``.
    By default overwrites the target column or field; set ``options.output_column`` to append a new
    top-level column or, when the immediate parent on a nested path is a ``pa.StructType``, a sibling
    struct field instead.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import ToBooleanOptions, to_boolean

        table = pa.table(
            {
                "is_complete": pa.array(["Yes", "no", None], type=pa.string()),
                "flags": pa.array([["TRUE", "0"], None], type=pa.list_(pa.string())),
            }
        )
        table = to_boolean(table, "is_complete")
        table = to_boolean(table, "flags", options=ToBooleanOptions(output_column="parsed_flags"))
        assert table.to_pydict() == {
            "is_complete": [True, False, None],
            "flags": [["TRUE", "0"], None],
            "parsed_flags": [[True, False], None],
        }

    Custom token example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import ToBooleanOptions, to_boolean

        table = pa.table({"is_ref": pa.array(["reference", "other", None], type=pa.string())})
        table = to_boolean(table, "is_ref", options=ToBooleanOptions(true=["reference"], false=["other"]))
        assert table.to_pydict() == {"is_ref": [True, False, None]}

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path selecting a string, boolean, list, struct,
        or map target.
    :param ToBooleanOptions | None options: Optional boolean token and output column settings; defaults to :class:`ToBooleanOptions`.
    :return pa.Table: New PyArrow table with target values converted to ``pa.bool_()``.
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        or ``options`` is not a valid :class:`ToBooleanOptions` or ``None``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct, or if the
        ``true`` and ``false`` token sets overlap after normalization.
    :raises pyarrow.ArrowInvalid: If a non-null, non-empty value matches neither the ``true`` nor
        ``false`` tokens.
    """
    if options is None:
        options = ToBooleanOptions()
    true_values = frozenset(token.strip().lower() for token in options.true)
    false_values = frozenset(token.strip().lower() for token in options.false)
    overlap = true_values & false_values
    if overlap:
        msg = f"True and false token sets overlap: {sorted(overlap)!r}"
        raise ValueError(msg)
    output_column = options.output_column
    path = _to_field_path(column_name)
    target = _resolve_column_target(table, path, _resolve_boolean_leaf_type, output_column=output_column)
    op = ColumnOp(
        leaf_resolver=_resolve_boolean_leaf_type,
        leaf_fn=partial(_to_boolean_scalar_values, true_values=true_values, false_values=false_values),
    )
    return _apply_column_target(table, target, op)


def _null_sentinel_scalar_values(
    values: pa.Array, *, sentinels: frozenset[str], case_sensitive: bool, strip: bool
) -> pa.Array:
    """Replace scalar Arrow string sentinel values with nulls.

    :param pa.Array values: Scalar Arrow array of supported string values.
    :param frozenset[str] sentinels: Sentinel strings to replace, pre-normalized when matching is case-insensitive.
    :param bool case_sensitive: Whether sentinel matching is case-sensitive.
    :param bool strip: Whether leading and trailing whitespace is ignored when matching.
    :return pa.Array: Arrow array of the same type with sentinel values replaced by nulls.
    """
    dtype = values.type
    if pa.types.is_string_view(dtype):
        # pyarrow.compute.utf8_trim and utf8_lower have no string_view kernels, so route via large_string
        values = pc.cast(values, pa.large_string())
    normalized = pc.utf8_trim(values, characters=" \t\n\r") if strip else values
    if not case_sensitive:
        normalized = pc.utf8_lower(normalized)
    is_sentinel = pc.is_in(normalized, value_set=pa.array(sorted(sentinels), type=normalized.type))
    result = pc.if_else(is_sentinel, pa.scalar(None, type=normalized.type), values)
    return pc.cast(result, dtype) if result.type != dtype else result


@validate_call(config=VALIDATE_CALL_CONFIG)
def null_sentinel(
    table: pa.Table,
    column_name: FieldPath,
    *,
    options: NullSentinelOptions | None = None,
) -> pa.Table:
    """Replace NULL sentinel strings in a table column or nested field with PyArrow nulls.

    By default the case-insensitive tokens ``null``, ``none``, ``n/a``, ``na``, ``nan``, ``nil``,
    ``-``, and the empty string map to null after trimming surrounding whitespace; supply a
    :class:`NullSentinelOptions` instance with ``sentinels`` to override this token set,
    ``case_sensitive=True`` for exact-case matching, or ``strip=False`` to disable whitespace trimming.
    Existing null values remain null and all other values pass through unchanged. Nested list, struct,
    and map containers are traversed via ``column_name``. By default overwrites the target column or
    field; set ``options.output_column`` to append a new top-level column or, when the immediate parent
    on a nested path is a ``pa.StructType``, a sibling struct field instead.

    The target column or nested field must be marked nullable in the table schema; replacing sentinels
    in a non-nullable field raises ``ValueError`` before any data is transformed.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import NullSentinelOptions, null_sentinel

        table = pa.table(
            {
                "strain": pa.array(["ABC", "N/A", None, "none"], type=pa.string()),
                "aliases": pa.array([["xyz", "NULL"], None], type=pa.list_(pa.string())),
            }
        )
        table = null_sentinel(table, "strain")
        table = null_sentinel(table, "aliases", options=NullSentinelOptions(output_column="clean_aliases"))
        assert table.to_pydict() == {
            "strain": ["ABC", None, None, None],
            "aliases": [["xyz", "NULL"], None],
            "clean_aliases": [["xyz", None], None],
        }

    Custom sentinel example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import NullSentinelOptions, null_sentinel

        table = pa.table({"score": pa.array(["1.5", "missing", "Missing"], type=pa.string())})
        table = null_sentinel(table, "score", options=NullSentinelOptions(sentinels=["missing"], case_sensitive=True))
        assert table.to_pydict() == {"score": ["1.5", None, "Missing"]}

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path selecting a string, list, struct, or map target.
    :param NullSentinelOptions | None options: Optional sentinel matching and output column settings; defaults to :class:`NullSentinelOptions`.
    :return pa.Table: New PyArrow table with sentinel values replaced by nulls.
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        or ``options`` is not a valid :class:`NullSentinelOptions` or ``None``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If the target column or nested field is not nullable, if ``output_column`` already
        exists in the table or parent struct, or if ``sentinels`` is empty.
    """
    if options is None:
        options = NullSentinelOptions()
    case_sensitive = options.case_sensitive
    strip = options.strip
    sentinels = frozenset(token if case_sensitive else token.lower() for token in options.sentinels)
    if not sentinels:
        msg = "sentinels must contain at least one token"
        raise ValueError(msg)
    output_column = options.output_column
    path = _to_field_path(column_name)
    target = _resolve_column_target(table, path, _resolve_string_leaf_type, output_column=output_column)
    _validate_nullable_target(table, target)
    op = ColumnOp(
        leaf_resolver=_resolve_string_leaf_type,
        leaf_fn=partial(_null_sentinel_scalar_values, sentinels=sentinels, case_sensitive=case_sensitive, strip=strip),
    )
    return _apply_column_target(table, target, op)


def _validate_nullable_target(table: pa.Table, target: ResolvedColumnTarget) -> None:
    """Validate that the target column or nested field is nullable in the table schema.

    :param pa.Table table: Input PyArrow table batch.
    :param ResolvedColumnTarget target: Validated target column metadata.
    :raises ValueError: If the target column or nested field is marked non-nullable.
    :raises TypeError: if pa.types.is_struct(dtype) or pa.types.is_map(dtype)
    """
    field = table.schema.field(target.col_idx)
    for step in target.path[1:]:
        dtype = field.type
        while isinstance(dtype, ARROW_LIST_TYPES):
            dtype = dtype.value_field.type
        if pa.types.is_struct(dtype):
            field = dtype.field(step)
        elif pa.types.is_map(dtype):
            field = dtype.key_field if step == dtype.key_field.name else dtype.item_field
        else:
            msg = f"Cannot traverse field {step!r} into {dtype}"
            raise TypeError(msg)
    if not field.nullable:
        msg = f"Column or field {'.'.join(target.path)!r} is not nullable in the schema"
        raise ValueError(msg)


def _drop_blank_split_items(split: pa.Array) -> pa.Array:
    """Remove empty and whitespace-only items from a split ``list`` array.

    :param pa.Array split: Arrow ``list`` array of strings produced by ``pyarrow.compute.split_pattern``.
    :return pa.Array: Arrow ``list`` array with blank items removed and null rows preserved.
    """
    keep = pc.invert(pc.equal(pc.utf8_trim_whitespace(split.values), pa.scalar("", type=split.values.type)))
    filtered_values = pc.filter(split.values, keep)
    offsets = split.offsets.to_numpy(zero_copy_only=False)
    keep_np = keep.to_numpy(zero_copy_only=False)
    counts = np.diff(offsets)
    for i in range(len(counts)):
        counts[i] = keep_np[offsets[i] : offsets[i + 1]].sum()
    new_offsets = np.concatenate(([0], np.cumsum(counts, dtype=np.int32)))
    return pa.ListArray.from_arrays(pa.array(new_offsets, type=pa.int32()), filtered_values, mask=pc.is_null(split))


def _split_string_array_chunk(chunk: pa.Array, delimiter: str) -> pa.Array:
    """Split a string Arrow array chunk on ``delimiter`` into a ``list`` array without blank items.

    :param pa.Array chunk: Single string, large-string, or string-view Arrow array chunk.
    :param str delimiter: Non-empty literal delimiter string.
    :return pa.Array: Arrow ``list`` array whose element type matches ``chunk.type``.
    """
    work_chunk = pc.cast(chunk, pa.large_string()) if pa.types.is_string_view(chunk.type) else chunk
    split = _drop_blank_split_items(pc.split_pattern(work_chunk, delimiter))
    if not pa.types.is_string_view(chunk.type):
        return split
    # pyarrow.compute.split_pattern has no string_view kernel, so split as large_string and cast values back
    return pa.Array.from_buffers(
        pa.list_(pa.string_view()),
        len(split),
        split.buffers()[:2],
        null_count=split.null_count,
        offset=split.offset,
        children=[pc.cast(split.values, pa.string_view())],
    )


def _apply_split_transform(
    table: pa.Table,
    column_name: FieldPath,
    leaf_fn: ChunkLeafFn,
    *,
    output_column: str | None,
    out_type: pa.DataType | None = None,
) -> pa.Table:
    """Apply a split chunk transform to a scalar string column or nested field.

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested field path.
    :param ChunkLeafFn leaf_fn: Callable transforming each target string array chunk.
    :param str | None output_column: Optional target name when appending a new column or struct field.
    :param pa.DataType | None out_type: Optional output list type; defaults to a list of the input string type.
    :return pa.Table: New PyArrow table with the split transform applied.
    """
    path = _to_field_path(column_name)
    label = f"Column {path[0]!r}" if len(path) == 1 else f"Field {path[-1]!r}"
    leaf_resolver = partial(_resolve_split_leaf_type, out_type=out_type, label=label if out_type is None else None)
    target = _resolve_column_target(table, path, leaf_resolver, output_column=output_column, unwrap_leaf_lists=False)
    op = ColumnOp(leaf_resolver=leaf_resolver, leaf_fn=leaf_fn, unwrap_leaf_lists=False)
    return _apply_column_target(table, target, op)


@validate_call(config=VALIDATE_CALL_CONFIG)
def split_column_to_list(
    table: pa.Table,
    column_name: FieldPath,
    delimiter: NonEmptyStr,
    *,
    output_column: NonBlankStr | None = None,
) -> pa.Table:
    """Split a string column or nested struct string field on ``delimiter`` into a list field.

    When ``output_column`` is omitted, replaces the target column or field with the split list.
    When ``output_column`` is supplied, appends a top-level list column or, for a multi-step path
    whose immediate parent is a ``pa.StructType``, a sibling list field inside that struct. Empty
    and whitespace-only split items are removed from the output lists. Preserves ``table`` schema
    metadata and source field nullability.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import split_column_to_list

        table = pa.table({"gtdb_taxonomy": pa.array(["d__Bacteria;p__Bacillota", None], type=pa.string())})
        table = split_column_to_list(table, "gtdb_taxonomy", ";")
        assert table.to_pydict() == {
            "gtdb_taxonomy": [["d__Bacteria", "p__Bacillota"], None],
        }

    Nested field example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import split_column_to_list

        nested = pa.table(
            {
                "hits": pa.array(
                    [[{"tags": "hq,rep"}], None],
                    type=pa.list_(pa.struct([pa.field("tags", pa.string())])),
                ),
                "by_id": pa.array(
                    [[("k1", {"lineage": "d__Bacteria;p__Bacillota"})], None],
                    type=pa.map_(pa.string(), pa.struct([pa.field("lineage", pa.string())])),
                ),
            }
        )
        nested = split_column_to_list(nested, ("hits", "tags"), ",", output_column="tag_list")
        nested = split_column_to_list(nested, ("by_id", "value", "lineage"), ";")
        assert nested.to_pydict() == {
            "hits": [[{"tags": "hq,rep", "tag_list": ["hq", "rep"]}], None],
            "by_id": [
                [("k1", {"lineage": ["d__Bacteria", "p__Bacillota"]})],
                None,
            ],
        }

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path ending at a UTF-8 string struct field.
    :param NonEmptyStr delimiter: Non-empty literal delimiter string.
    :param output_column: Optional name for an appended list column or sibling struct field; replaces
    :param NonBlankStr | None output_column: Optional name for an appended list column or sibling struct field; replaces
    :return pa.Table: New PyArrow table with the split list column or struct field.
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is not
        a valid field path, ``delimiter`` is not a non-empty ``str``, or ``output_column`` is neither
        ``None`` nor a non-blank ``str``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target field is not a supported string type or a nested path parent is not a struct.
    :raises ValueError: If the target output column or struct field already exists.
    """
    return _apply_split_transform(
        table,
        column_name,
        partial(_split_string_array_chunk, delimiter=delimiter),
        output_column=output_column,
    )


def _validate_parse_field_type(field: pa.Field) -> None:
    """Validate that ``field.type`` is a flat scalar Arrow type castable from string.

    :param pa.Field field: Target schema field to validate.
    :raises TypeError: If ``field.type`` is nested, null, dictionary, run-end encoded, or not castable from string.
    """
    dtype = field.type
    if (
        pa.types.is_nested(dtype)
        or pa.types.is_dictionary(dtype)
        or pa.types.is_null(dtype)
        or pa.types.is_run_end_encoded(dtype)
    ):
        msg = f"Unsupported schema field data type for {field.name!r}: {dtype}"
        raise TypeError(msg)
    try:
        pc.cast(EMPTY_STRING_ARRAY, dtype)
    except pa.ArrowNotImplementedError as exc:
        msg = f"Unsupported schema field data type for {field.name!r}: {dtype}"
        raise TypeError(msg) from exc


def _resolve_parse_struct_type(schema: pa.Schema | pa.StructType) -> pa.StructType:
    """Validate ``schema`` and normalize its fields into a ``pyarrow.StructType``.

    :param pa.Schema | pa.StructType schema: Target PyArrow schema or struct type defining output fields.
    :return pa.StructType: Normalized ``pyarrow.StructType`` preserving field types, nullability, and metadata.
    :raises TypeError: If ``schema`` contains an unsupported field type.
    :raises ValueError: If ``schema`` has no fields, blank field names, or duplicate field names.
    """
    fields = list(schema)
    if not fields:
        msg = "schema must contain at least one field"
        raise ValueError(msg)

    seen_names: set[str] = set()
    for field in fields:
        if not field.name.strip():
            msg = "schema field names must be non-empty strings"
            raise ValueError(msg)
        if field.name in seen_names:
            msg = f"Duplicate field name {field.name!r} in schema"
            raise ValueError(msg)
        seen_names.add(field.name)
        _validate_parse_field_type(field)

    return pa.struct(fields)


def _resolve_field_replacements(
    struct_type: pa.StructType,
    pattern: str,
    output_mapping: Mapping[str, str] | None,
) -> tuple[tuple[pa.Field, str], ...]:
    r"""Validate ``output_mapping`` and compile RE2 pattern and backreferences upfront.

    :param pa.StructType struct_type: Normalized output struct type.
    :param str pattern: RE2 regular expression pattern.
    :param Mapping[str, str] | None output_mapping: Optional mapping from schema field names to RE2 replacement strings.
    :return tuple[tuple[pa.Field, str], ...]: Ordered pairs of ``(field, replacement)`` matching ``struct_type`` field order.
    :raises ValueError: If ``output_mapping`` omits schema fields, includes unknown fields, or default mapping exceeds 9 fields.
    :raises pyarrow.ArrowInvalid: If RE2 rejects ``pattern`` or any replacement string.
    """
    if output_mapping is None:
        if struct_type.num_fields > MAX_RE2_BACKREFERENCE_GROUPS:
            msg = (
                f"Default output_mapping supports at most {MAX_RE2_BACKREFERENCE_GROUPS} schema fields; "
                "supply explicit output_mapping"
            )
            raise ValueError(msg)
        resolved = {field.name: f"\\{idx}" for idx, field in enumerate(struct_type, start=1)}
    else:
        field_names = {field.name for field in struct_type}
        missing = [field.name for field in struct_type if field.name not in output_mapping]
        if missing:
            msg = f"output_mapping is missing schema fields: {missing}"
            raise ValueError(msg)
        extra = sorted(set(output_mapping) - field_names)
        if extra:
            msg = f"output_mapping contains unknown fields not in schema: {extra}"
            raise ValueError(msg)
        resolved = dict(output_mapping)

    # validate RE2 pattern and every replacement upfront so 0-row, 0-chunk, and all-null inputs fail fast
    pc.match_substring_regex(EMPTY_STRING_SCALAR, pattern)
    pairs: list[tuple[pa.Field, str]] = []
    for field in struct_type:
        replacement = resolved[field.name]
        pc.replace_substring_regex(EMPTY_STRING_SCALAR, pattern, replacement)
        pairs.append((field, replacement))
    return tuple(pairs)


def _cast_extracted_field(
    flat_items: pa.Array,
    extracted: pa.Array,
    field: pa.Field,
    valid_mask: pa.BooleanArray,
) -> tuple[pa.Array, pa.BooleanArray]:
    """Cast extracted string values to ``field.type``, logging and masking per-item cast errors.

    :param pa.Array flat_items: Flat Arrow string array of split items for error logging.
    :param pa.Array extracted: Extracted Arrow string array produced for ``field``.
    :param pa.Field field: Target PyArrow struct field defining destination data type.
    :param pa.BooleanArray valid_mask: Boolean mask marking items valid prior to casting ``field``.
    :return tuple[pa.Array, pa.BooleanArray]: Pair ``(cast_array, updated_valid_mask)`` with failed items masked to null.
    """
    masked = pc.if_else(valid_mask, extracted, pa.scalar(None, type=extracted.type))
    if field.type == masked.type:
        return (masked, valid_mask)
    try:
        return (pc.cast(masked, field.type), valid_mask)
    except pa.ArrowException:
        null_one = pa.nulls(1, type=field.type)
        parts: list[pa.Array] = []
        failed_flags: list[bool] = []
        for raw_item, val_str, is_valid in zip(
            flat_items.to_pylist(),
            masked.to_pylist(),
            valid_mask.to_pylist(),
            strict=True,
        ):
            if not is_valid:
                parts.append(null_one)
                failed_flags.append(False)
                continue
            try:
                parts.append(pc.cast(pa.array([val_str], type=pa.string()), field.type))
                failed_flags.append(False)
            except pa.ArrowException:
                logger.exception(
                    "Failed to cast extracted value %r for field %r from item %r to %s; emitting null struct.",
                    val_str,
                    field.name,
                    raw_item,
                    field.type,
                )
                parts.append(null_one)
                failed_flags.append(True)
        updated_valid = pc.and_(valid_mask, pc.invert(pa.array(failed_flags, type=pa.bool_())))
        return (pa.concat_arrays(parts), updated_valid)


def _clear_non_nullable_child_validity(child_arr: pa.Array, field: pa.Field) -> pa.Array:
    """Drop the validity bitmap on a child array whose field is non-nullable.

    :param pa.Array child_arr: Child array aligned to a parent ``StructArray``.
    :param pa.Field field: Target struct field metadata and nullability declaration.
    :return pa.Array: Child array with null count ``0`` when ``field.nullable`` is ``False``.
    """
    if not field.nullable and child_arr.null_count > 0:
        # parquet writers reject non-nullable child fields with validity bitmaps even under masked struct slots
        return pa.Array.from_buffers(
            field.type,
            len(child_arr),
            [None, *child_arr.buffers()[1:]],
            null_count=0,
            offset=child_arr.offset,
        )
    return child_arr


def _parse_flat_items(flat_items: pa.Array, spec: RegexParseSpec) -> pa.Array:
    """Parse a flat string array into a ``pyarrow.StructArray``.

    :param pa.Array flat_items: Flat Arrow string array to parse.
    :param RegexParseSpec spec: Validated regex parse specification.
    :return pa.Array: ``pyarrow.StructArray`` with null slots for items failing regex match or cast.
    """
    if len(flat_items) == 0:
        return pa.array([], type=spec.struct_type)

    work_items = pc.cast(flat_items, pa.large_string()) if pa.types.is_string_view(flat_items.type) else flat_items
    match_mask: pa.BooleanArray = pc.match_substring_regex(work_items, spec.pattern)
    valid_mask = pc.fill_null(match_mask, pa.scalar(value=True, type=pa.bool_()))
    if not pc.all(valid_mask).as_py():
        for bad_item in pc.filter(work_items, pc.invert(valid_mask)).to_pylist():
            logger.error("Item %r did not match regex pattern %r; emitting null struct.", bad_item, spec.pattern)

    raw_children: list[pa.Array] = []
    for field, replacement in spec.field_replacements:
        extracted = _regex_replace_scalar_values(
            work_items,
            pattern=spec.pattern,
            replacement=replacement,
            max_replacements=None,
        )
        cast_child, valid_mask = _cast_extracted_field(work_items, extracted, field, valid_mask)
        raw_children.append(cast_child)

    children = [
        _clear_non_nullable_child_validity(child_arr, field)
        for child_arr, (field, _) in zip(raw_children, spec.field_replacements, strict=True)
    ]
    struct_null_mask = pc.or_(pc.is_null(work_items), pc.invert(valid_mask))
    return pa.StructArray.from_arrays(children, fields=list(spec.struct_type), mask=struct_null_mask)


def _resolve_regex_parse_spec(
    pattern: str,
    schema: pa.Schema | pa.StructType,
    output_mapping: Mapping[str, str] | None,
) -> RegexParseSpec:
    """Validate regex parse arguments and construct their reusable specification.

    :param str pattern: RE2 regular expression applied to each input string.
    :param pa.Schema | pa.StructType schema: Target schema defining output struct fields.
    :param Mapping[str, str] | None output_mapping: Optional mapping from schema fields to RE2 replacement strings.
    :return RegexParseSpec: Validated regex parse specification.
    """
    struct_type = _resolve_parse_struct_type(schema)
    return RegexParseSpec(
        pattern=pattern,
        struct_type=struct_type,
        field_replacements=_resolve_field_replacements(struct_type, pattern, output_mapping),
    )


@validate_call(config=VALIDATE_CALL_CONFIG)
def regex_parse(
    table: pa.Table,
    column_name: FieldPath,
    pattern: NonEmptyStr,
    schema: pa.Schema | pa.StructType,
    *,
    options: RegexParseOptions | None = None,
) -> pa.Table:
    r"""Parse string values with ``pattern`` into typed structs using capture-group replacements.

    Applies RE2 ``pattern`` to every scalar string or list item at ``column_name``. Populates every
    field in ``schema`` using RE2 replacement strings from ``options.output_mapping`` (defaulting to
    ``\1``, ``\2``, ... in field order when omitted) and casts values to the field type. Null inputs
    remain null, and values failing regex matching or type casting log an error and emit a null struct.
    List containers become lists of structs with their original container type and nulls preserved.
    By default overwrites the target column or field; set ``options.output_column`` to append a new
    top-level column or, when the immediate parent on a nested path is a ``pa.StructType``, a sibling field.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.pyarrow_transforms import (
            RegexParseOptions,
            regex_parse,
            split_column_to_list,
        )

        table = pa.table({"taxa": pa.array(["g__Nitrososphaera 91.07%, g__TA-21 1.79%", None])})
        table = split_column_to_list(table, "taxa", ", ")
        table = regex_parse(
            table,
            "taxa",
            r"^[a-z]__(.+) (\d+\.\d+)%$",
            pa.schema([pa.field("taxon", pa.string()), pa.field("percent", pa.float64())]),
            options=RegexParseOptions(output_mapping={"taxon": r"\1", "percent": r"\2"}),
        )
        assert table.column("taxa").to_pylist() == [
            [{"taxon": "Nitrososphaera", "percent": 91.07}, {"taxon": "TA-21", "percent": 1.79}],
            None,
        ]

    :param pa.Table table: Input PyArrow table batch.
    :param FieldPath column_name: Top-level column name or nested path selecting string values or lists of strings.
    :param NonEmptyStr pattern: Non-empty RE2 regular expression pattern.
    :param pa.Schema | pa.StructType schema: Target ``pyarrow.Schema`` or ``pyarrow.StructType`` defining struct fields and types.
    :param RegexParseOptions | None options: Optional field mapping and output column settings; defaults to :class:`RegexParseOptions`.
    :return pa.Table: New PyArrow table with parsed struct values saved at the target.
    :raises pydantic.ValidationError: If public arguments or ``options`` are invalid.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type or any ``schema`` field type is unsupported.
    :raises ValueError: If ``schema`` or ``output_mapping`` is invalid, or ``output_column`` already exists.
    :raises pyarrow.ArrowInvalid: If RE2 rejects ``pattern`` or any replacement string.
    """
    if options is None:
        options = RegexParseOptions()
    path = _to_field_path(column_name)
    _resolve_column_target(table, path, _resolve_string_leaf_type, output_column=options.output_column)
    spec: RegexParseSpec = _resolve_regex_parse_spec(pattern, schema, options.output_mapping)
    leaf_resolver = partial(_fixed_leaf_type, out_type=spec.struct_type)
    target: ResolvedColumnTarget = _resolve_column_target(
        table,
        path,
        leaf_resolver,
        output_column=options.output_column,
    )
    op = ColumnOp(leaf_resolver=leaf_resolver, leaf_fn=partial(_parse_flat_items, spec=spec))
    return _apply_column_target(table, target, op)
