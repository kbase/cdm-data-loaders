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

:func:`preferred_prefix` and :func:`regex_replace` also unwrap list layers at the target leaf, whereas
:func:`split_column_to_list` and :func:`split_regex_parse` require a scalar UTF-8 string leaf. Leaving
``output_column=None`` on :func:`preferred_prefix`, :func:`regex_replace`, or :func:`split_regex_parse`
overwrites the target column or nested struct or map field in place. Supplying ``output_column`` on a
multi-step path (or calling :func:`split_column_to_list` on a multi-step path) requires the immediate
parent of the final segment to be a ``pa.StructType`` and appends the output field as a sibling inside
that struct.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from logging import Logger, getLogger
from typing import Annotated, Final, TypedDict, Unpack

import pyarrow as pa
import pyarrow.compute as pc
from bioregistry import normalize_prefix
from pydantic import ConfigDict, Field, PositiveInt, StringConstraints, validate_call, with_config

from cdm_data_loaders.core.fields import NonEmptyStr
from cdm_data_loaders.utils.arrow_schema import ARROW_LIST_TYPES, is_any_string_type

logger: Logger = getLogger(__name__)
EMPTY_STRING_SCALAR: Final[pa.StringScalar] = pa.scalar("", type=pa.string())
EMPTY_STRING_ARRAY: Final[pa.StringArray] = pa.array([], type=pa.string())
MAX_RE2_BACKREFERENCE_GROUPS: Final[int] = 9
VALIDATE_CALL_CONFIG: Final[ConfigDict] = ConfigDict(arbitrary_types_allowed=True, strict=True)

type NonBlankStr = Annotated[str, StringConstraints(pattern=r"\S")]
"""String containing at least one non-whitespace character."""
type FieldPath = NonBlankStr | Annotated[Sequence[NonBlankStr], Field(min_length=1)]
"""Top-level column name or non-empty sequence of root column and nested struct or map field names."""
type _LeafTypeResolver = Callable[[pa.DataType, pa.DataType], pa.DataType]
type _ChunkLeafFn = Callable[[pa.Array], pa.Array]


@with_config(ConfigDict(extra="forbid", strict=True))
class RegexReplaceOptions(TypedDict, total=False):
    """Optional keyword arguments configuring :func:`regex_replace`."""

    max_replacements: PositiveInt | None
    output_column: NonBlankStr | None


@with_config(ConfigDict(arbitrary_types_allowed=True, extra="forbid", strict=True))
class SplitRegexParseOptions(TypedDict, total=False):
    """Optional keyword arguments configuring :func:`split_regex_parse`."""

    output_mapping: Mapping[str, str] | None
    output_column: NonBlankStr | None


@dataclass(frozen=True, slots=True)
class _ColumnOp:
    """Leaf type resolver and chunk array transform for a column operation.

    :param leaf_resolver: Callable validating and mapping the target leaf type.
    :type leaf_resolver: _LeafTypeResolver
    :param leaf_fn: Callable transforming the target leaf Arrow array chunk.
    :type leaf_fn: _ChunkLeafFn
    :param unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped before applying ``leaf_fn``.
    :type unwrap_leaf_lists: bool
    """

    leaf_resolver: _LeafTypeResolver
    leaf_fn: _ChunkLeafFn
    unwrap_leaf_lists: bool = True


@dataclass(frozen=True, slots=True)
class _AppendTarget:
    """Specification for resolving an appended sibling struct field type.

    :param leaf_name: Existing struct field name providing the source array.
    :type leaf_name: str
    :param target_name: Sibling field name appended to the parent struct.
    :type target_name: str
    :param leaf_resolver: Callable validating and mapping the target leaf type.
    :type leaf_resolver: _LeafTypeResolver
    :param unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :type unwrap_leaf_lists: bool
    """

    leaf_name: str
    target_name: str
    leaf_resolver: _LeafTypeResolver
    unwrap_leaf_lists: bool


@dataclass(frozen=True, slots=True)
class _ResolvedColumnTarget:
    """Validated table column index, path, and resolved output Arrow data type.

    :param col_idx: Root column index inside the input PyArrow table.
    :type col_idx: int
    :param path: Normalized root column name and nested field segments.
    :type path: tuple[str, ...]
    :param out_col_type: Resolved output PyArrow data type for the modified or appended column.
    :type out_col_type: pa.DataType
    :param output_column: Optional target name when appending rather than overwriting.
    :type output_column: str | None
    :param unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :type unwrap_leaf_lists: bool
    """

    col_idx: int
    path: tuple[str, ...]
    out_col_type: pa.DataType
    output_column: str | None
    unwrap_leaf_lists: bool


def _to_field_path(field_path: FieldPath) -> tuple[str, ...]:
    """Normalize a validated field name or path sequence to a tuple of strings.

    :param field_path: Validated single field name or path sequence.
    :type field_path: FieldPath
    :return: Tuple of field path segments.
    :rtype: tuple[str, ...]
    """
    if isinstance(field_path, str):
        # treat str as a literal field name because Arrow names can contain dots
        return (field_path,)
    return tuple(field_path)


def _with_list_value_field(dtype: pa.DataType, value_field: pa.Field) -> pa.DataType:
    """Rebuild a list or list-view PyArrow data type with an updated element field.

    :param dtype: Source list or list-view PyArrow data type.
    :type dtype: pa.DataType
    :param value_field: Replacement child element field preserving metadata and nullability.
    :type value_field: pa.Field
    :return: Target list or list-view PyArrow data type matching the container kind of ``dtype``.
    :rtype: pa.DataType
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

    :param dtype: Scalar or child element PyArrow data type.
    :type dtype: pa.DataType
    :param full_dtype: Full column PyArrow data type reported in error messages.
    :type full_dtype: pa.DataType
    :return: ``pa.string()`` for integer inputs or ``dtype`` for supported string types.
    :rtype: pa.DataType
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

    :param dtype: Scalar leaf PyArrow data type.
    :type dtype: pa.DataType
    :param full_dtype: Full column PyArrow data type reported in error messages.
    :type full_dtype: pa.DataType
    :return: Unchanged ``dtype`` when it is a supported Arrow string type.
    :rtype: pa.DataType
    :raises TypeError: If ``dtype`` is not a supported Arrow string type.
    """
    if is_any_string_type(dtype):
        return dtype
    msg = f"Unsupported column data type: {full_dtype}"
    raise TypeError(msg)


def _resolve_split_leaf_type(dtype: pa.DataType, _full_dtype: pa.DataType, *, label: str) -> pa.DataType:
    """Validate that a split target leaf type is a supported string type and return its list type.

    :param dtype: Leaf PyArrow data type at the target column or struct field.
    :type dtype: pa.DataType
    :param _full_dtype: Root column PyArrow data type (unused).
    :type _full_dtype: pa.DataType
    :param label: Field or column label used in error messages.
    :type label: str
    :return: Arrow ``list`` data type wrapping ``dtype``.
    :rtype: pa.DataType
    :raises TypeError: If ``dtype`` is not a supported Arrow string type.
    """
    if not is_any_string_type(dtype):
        msg = f"{label} must have a string data type, got {dtype}"
        raise TypeError(msg)
    return pa.list_(dtype)


def _fixed_leaf_type(_dtype: pa.DataType, _full_dtype: pa.DataType, *, out_type: pa.DataType) -> pa.DataType:
    """Return a pre-resolved output leaf data type.

    :param _dtype: Input leaf PyArrow data type (unused).
    :type _dtype: pa.DataType
    :param _full_dtype: Root column PyArrow data type (unused).
    :type _full_dtype: pa.DataType
    :param out_type: Pre-resolved target PyArrow data type.
    :type out_type: pa.DataType
    :return: ``out_type``.
    :rtype: pa.DataType
    """
    return out_type


def _resolve_nested_output_type(
    dtype: pa.DataType,
    path: tuple[str, ...],
    full_dtype: pa.DataType,
    leaf_resolver: _LeafTypeResolver,
    *,
    unwrap_leaf_lists: bool = True,
) -> pa.DataType:
    """Resolve the output Arrow type across nested list, struct, and map containers.

    :param dtype: Current PyArrow data type along the traversal.
    :type dtype: pa.DataType
    :param path: Remaining struct or map field path segments.
    :type path: tuple[str, ...]
    :param full_dtype: Root column PyArrow data type reported in error messages.
    :type full_dtype: pa.DataType
    :param leaf_resolver: Resolver validating and mapping the target leaf type.
    :type leaf_resolver: _LeafTypeResolver
    :param unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :type unwrap_leaf_lists: bool
    :return: Target PyArrow data type preserving container structure, nullability, and field metadata.
    :rtype: pa.DataType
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
    leaf_fn: _ChunkLeafFn,
    *,
    unwrap_leaf_lists: bool = True,
) -> pa.Array:
    """Apply ``leaf_fn`` across nested list, struct, and map arrays inside a chunk.

    :param chunk: Arrow array chunk to traverse.
    :type chunk: pa.Array
    :param out_type: Target PyArrow data type for ``chunk``.
    :type out_type: pa.DataType
    :param path: Remaining struct or map field path segments.
    :type path: tuple[str, ...]
    :param leaf_fn: Callable transforming the target array at the end of traversal.
    :type leaf_fn: _ChunkLeafFn
    :param unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :type unwrap_leaf_lists: bool
    :return: Reconstructed Arrow array matching ``out_type``.
    :rtype: pa.Array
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
    spec: _AppendTarget,
) -> pa.DataType:
    """Validate and build the target ``pa.StructType`` after appending ``spec.target_name``.

    :param dtype: Parent Arrow data type expected to be a ``pa.StructType``.
    :type dtype: pa.DataType
    :param full_dtype: Root column PyArrow data type reported in error messages.
    :type full_dtype: pa.DataType
    :param spec: Appended sibling field specification.
    :type spec: _AppendTarget
    :return: Target ``pa.StructType`` with the transformed sibling field appended.
    :rtype: pa.DataType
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
    op: _ColumnOp,
) -> pa.Array:
    """Transform ``leaf_name`` inside ``chunk`` and append ``target_name`` as a struct sibling.

    :param chunk: PyArrow ``StructArray`` chunk containing ``leaf_name``.
    :type chunk: pa.Array
    :param leaf_name: Name of the source child field to transform.
    :type leaf_name: str
    :param target_name: Appended sibling field name.
    :type target_name: str
    :param op: Column operation resolving the output leaf type and transforming the leaf chunk.
    :type op: _ColumnOp
    :return: Reconstructed ``StructArray`` preserving existing fields, metadata, and parent nulls.
    :rtype: pa.Array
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
    leaf_resolver: _LeafTypeResolver,
    *,
    output_column: str | None = None,
    unwrap_leaf_lists: bool = True,
) -> _ResolvedColumnTarget:
    """Validate ``path`` and ``output_column`` against ``table`` and resolve the output column type.

    :param table: Input PyArrow table batch.
    :type table: pa.Table
    :param path: Normalized root column name and nested field segments.
    :type path: tuple[str, ...]
    :param leaf_resolver: Callable validating and mapping the target leaf type.
    :type leaf_resolver: _LeafTypeResolver
    :param output_column: Optional target name when appending a new column or struct field.
    :type output_column: str | None
    :param unwrap_leaf_lists: Whether list containers at the target leaf are unwrapped.
    :type unwrap_leaf_lists: bool
    :return: Validated target column metadata and resolved PyArrow data type.
    :rtype: _ResolvedColumnTarget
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
        append_spec = _AppendTarget(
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

    return _ResolvedColumnTarget(
        col_idx=col_idx,
        path=path,
        out_col_type=out_col_type,
        output_column=output_column,
        unwrap_leaf_lists=unwrap_leaf_lists,
    )


def _apply_column_target(table: pa.Table, target: _ResolvedColumnTarget, op: _ColumnOp) -> pa.Table:
    """Apply ``op`` to ``target`` in ``table`` and return the updated PyArrow table.

    :param table: Input PyArrow table batch.
    :type table: pa.Table
    :param target: Validated target column metadata and resolved output data type.
    :type target: _ResolvedColumnTarget
    :param op: Column operation resolving leaf types and transforming leaf chunks.
    :type op: _ColumnOp
    :return: New PyArrow table with the transformed column or field saved.
    :rtype: pa.Table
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


def _prefix_scalar_values(values: pa.Array, curie_prefix: str) -> pa.Array:
    """Prepend ``curie_prefix`` to non-null scalar string or integer values.

    :param values: Scalar Arrow array of string or integer values.
    :type values: pa.Array
    :param curie_prefix: Resolved CURIE prefix including trailing colon.
    :type curie_prefix: str
    :return: Arrow array with prefixed string values.
    :rtype: pa.Array
    """
    dtype = values.type
    if pa.types.is_integer(dtype):
        str_values = pc.cast(values, pa.string())
        return pc.binary_join_element_wise(curie_prefix, str_values, "")
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        # binary_join_element_wise requires matching string or large_string types across arguments
        prefix_scalar = pa.scalar(curie_prefix, type=dtype)
        empty_scalar = pa.scalar("", type=dtype)
        is_empty = pc.equal(values, empty_scalar)
        prefixed = pc.binary_join_element_wise(prefix_scalar, values, empty_scalar)
        return pc.if_else(is_empty, values, prefixed)
    # pyarrow.compute.if_else has no string_view kernel, so route via large_string
    as_large = pc.cast(values, pa.large_string())
    return pc.cast(_prefix_scalar_values(as_large, curie_prefix), dtype)


@validate_call(config=VALIDATE_CALL_CONFIG)
def preferred_prefix(
    table: pa.Table,
    column_name: FieldPath,
    prefix: NonBlankStr,
    *,
    output_column: NonBlankStr | None = None,
) -> pa.Table:
    """Prepend the Bioregistry preferred prefix to non-null values in a table column or nested field.

    Resolves ``prefix`` using ``bioregistry.normalize_prefix(prefix, use_preferred=True)``. If ``prefix``
    is not registered in Bioregistry, logs an error and falls back to ``prefix`` as given. Null values
    and empty strings remain unchanged, integer values are cast to strings, and nested list, struct,
    and map containers are traversed via ``column_name``. By default overwrites the target column or
    field; pass ``output_column`` to append a new top-level column or, when the immediate parent on a
    nested path is a ``pa.StructType``, a sibling struct field instead.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.xsv_transforms import preferred_prefix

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
        from cdm_data_loaders.core.transforms.xsv_transforms import preferred_prefix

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
        nested = preferred_prefix(nested, ("hits", "pmid"), "PMID", output_column="curie")
        nested = preferred_prefix(nested, ("xrefs", "value"), "ncbitaxon")
        nested = preferred_prefix(nested, ("meta", "taxids"), "ncbitaxon")
        assert nested.to_pydict() == {
            "hits": [[{"pmid": "12345", "curie": "pubmed:12345"}, {"pmid": "", "curie": ""}], None],
            "xrefs": [[("primary", "NCBITaxon:562")], None],
            "meta": [{"taxids": ["NCBITaxon:9606", None]}, None],
        }

    :param table: Input PyArrow table batch.
    :type table: pa.Table
    :param column_name: Top-level column name or nested path selecting a scalar, list, struct, or map target.
    :type column_name: FieldPath
    :param prefix: Source prefix or synonym to resolve via Bioregistry.
    :type prefix: NonBlankStr
    :param output_column: Optional name for an appended column or struct field; overwrites the target when ``None``.
    :type output_column: NonBlankStr | None
    :return: New PyArrow table with ``<preferred_prefix>:`` prepended to target values.
    :rtype: pa.Table
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        ``prefix`` is not a non-blank ``str``, or ``output_column`` is neither ``None`` nor a non-blank ``str``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct.
    """
    path = _to_field_path(column_name)
    target = _resolve_column_target(table, path, _resolve_scalar_output_type, output_column=output_column)

    resolved_prefix = normalize_prefix(prefix, use_preferred=True)
    if resolved_prefix is None:
        logger.error("Prefix %r was not matched in Bioregistry; using prefix as given.", prefix)
        resolved_prefix = prefix
    curie_prefix = f"{resolved_prefix}:"

    op = _ColumnOp(
        leaf_resolver=_resolve_scalar_output_type, leaf_fn=partial(_prefix_scalar_values, curie_prefix=curie_prefix)
    )
    return _apply_column_target(table, target, op)


def _regex_replace_scalar_values(
    values: pa.Array,
    *,
    pattern: str,
    replacement: str,
    max_replacements: int | None,
) -> pa.Array:
    r"""Replace regex matches across scalar Arrow string values.

    :param values: Scalar Arrow array of supported string values.
    :type values: pa.Array
    :param pattern: RE2 regular expression pattern.
    :type pattern: str
    :param replacement: Replacement string supporting RE2 ``\1``..``\9`` backreferences.
    :type replacement: str
    :param max_replacements: Maximum replacements per string, or ``None`` for all matches.
    :type max_replacements: int | None
    :return: Arrow array of the same type with regex replacements applied.
    :rtype: pa.Array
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
    **options: Unpack[RegexReplaceOptions],
) -> pa.Table:
    r"""Replace matches of ``pattern`` with ``replacement`` in a PyArrow table column or nested field.

    Uses PyArrow's RE2 engine (``pyarrow.compute.replace_substring_regex``), where capture-group
    backreferences in ``replacement`` use ``\1``, ``\2``, and so on. Null values remain null,
    non-matching strings remain unchanged, and nested list, struct, and map containers are traversed
    via ``column_name``. By default overwrites the target column or field; pass ``output_column`` to
    append a new top-level column or, when the immediate parent on a nested path is a ``pa.StructType``,
    a sibling struct field instead.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.xsv_transforms import regex_replace

        table = pa.table(
            {
                "accession": pa.array(["GB_GCA_000001405.15", None], type=pa.string()),
                "lineage": pa.array([["d__Bacteria", "p__Bacillota"], None], type=pa.list_(pa.string())),
            }
        )
        table = regex_replace(table, "accession", r"^(GB|RS)_(GC[AF]_)", r"ncbi.assembly:\2")
        table = regex_replace(table, "lineage", r"^[a-z]__", "", max_replacements=1, output_column="clean_lineage")
        assert table.to_pydict() == {
            "accession": ["ncbi.assembly:GCA_000001405.15", None],
            "lineage": [["d__Bacteria", "p__Bacillota"], None],
            "clean_lineage": [["Bacteria", "Bacillota"], None],
        }

    Nested field example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.xsv_transforms import regex_replace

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
        nested = regex_replace(nested, ("parsed_taxa", "code"), r"^GB_", "", output_column="clean_code")
        nested = regex_replace(nested, ("xrefs", "value"), r"^(GB|RS)_", "")
        assert nested.to_pydict() == {
            "parsed_taxa": [
                [{"taxon": "Escherichia coli", "code": "GB_GCA_000001405.15", "clean_code": "GCA_000001405.15"}],
                None,
            ],
            "xrefs": [[("rep", "GCF_000005845.2")], None],
        }

    :param table: Input PyArrow table batch.
    :type table: pa.Table
    :param column_name: Top-level column name or nested path selecting a string, list, struct, or map target.
    :type column_name: FieldPath
    :param pattern: Non-empty RE2 regular expression pattern to match.
    :type pattern: NonEmptyStr
    :param replacement: Replacement string (may be empty and may contain RE2 ``\1``..``\9`` backreferences).
    :type replacement: str
    :param options: Optional ``max_replacements`` cap and ``output_column`` target name.
    :type options: Unpack[RegexReplaceOptions]
    :return: New PyArrow table with regex replacements applied.
    :rtype: pa.Table
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        ``pattern`` is not a non-empty ``str``, ``replacement`` is not a ``str``, or ``options`` contains
        invalid or unknown fields.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type is unsupported or ``output_column`` cannot be appended.
    :raises ValueError: If ``output_column`` already exists in the table or parent struct.
    :raises pyarrow.ArrowInvalid: If RE2 rejects ``pattern`` or ``replacement``.
    """
    max_replacements = options.get("max_replacements")
    output_column = options.get("output_column")
    path = _to_field_path(column_name)
    target = _resolve_column_target(table, path, _resolve_string_leaf_type, output_column=output_column)

    # validate RE2 pattern and rewrite string upfront so 0-row and 0-chunk inputs also fail fast
    pc.replace_substring_regex(EMPTY_STRING_SCALAR, pattern, replacement, max_replacements=max_replacements)

    op = _ColumnOp(
        leaf_resolver=_resolve_string_leaf_type,
        leaf_fn=partial(
            _regex_replace_scalar_values,
            pattern=pattern,
            replacement=replacement,
            max_replacements=max_replacements,
        ),
    )
    return _apply_column_target(table, target, op)


def _split_string_array_chunk(chunk: pa.Array, delimiter: str) -> pa.Array:
    """Split a string Arrow array chunk on ``delimiter`` into a ``list`` array.

    :param chunk: Single string, large-string, or string-view Arrow array chunk.
    :type chunk: pa.Array
    :param delimiter: Non-empty literal delimiter string.
    :type delimiter: str
    :return: Arrow ``list`` array whose element type matches ``chunk.type``.
    :rtype: pa.Array
    """
    if pa.types.is_string_view(chunk.type):
        # pyarrow.compute.split_pattern has no string_view kernel, so split as large_string and cast values back
        split_large = pc.split_pattern(pc.cast(chunk, pa.large_string()), delimiter)
        out_list_type = pa.list_(pa.string_view())
        return pa.Array.from_buffers(
            out_list_type,
            len(split_large),
            split_large.buffers()[:2],
            null_count=split_large.null_count,
            offset=split_large.offset,
            children=[pc.cast(split_large.values, pa.string_view())],
        )
    return pc.split_pattern(chunk, delimiter)


@validate_call(config=VALIDATE_CALL_CONFIG)
def split_column_to_list(
    table: pa.Table,
    column_name: FieldPath,
    delimiter: NonEmptyStr,
    *,
    output_column: NonBlankStr | None = None,
) -> pa.Table:
    """Split a string column or nested struct string field on ``delimiter`` into a sibling list field.

    When ``column_name`` is a string or 1-element path, appends ``<column_name>_list`` (or
    ``output_column``) to ``table``. When ``column_name`` is a multi-step path targeting a string
    field inside a nested ``pa.StructType`` (including structs inside lists or map values), appends
    the split list field inside that struct. Preserves ``table`` schema metadata and source field
    nullability.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.xsv_transforms import split_column_to_list

        table = pa.table({"gtdb_taxonomy": pa.array(["d__Bacteria;p__Bacillota", None], type=pa.string())})
        table = split_column_to_list(table, "gtdb_taxonomy", ";")
        assert table.to_pydict() == {
            "gtdb_taxonomy": ["d__Bacteria;p__Bacillota", None],
            "gtdb_taxonomy_list": [["d__Bacteria", "p__Bacillota"], None],
        }

    Nested field example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.xsv_transforms import split_column_to_list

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
                [("k1", {"lineage": "d__Bacteria;p__Bacillota", "lineage_list": ["d__Bacteria", "p__Bacillota"]})],
                None,
            ],
        }

    :param table: Input PyArrow table batch.
    :type table: pa.Table
    :param column_name: Top-level column name or nested path ending at a UTF-8 string struct field.
    :type column_name: FieldPath
    :param delimiter: Non-empty literal delimiter string.
    :type delimiter: NonEmptyStr
    :param output_column: Optional name for the appended list field; defaults to ``<leaf>_list``.
    :type output_column: NonBlankStr | None
    :return: New PyArrow table with the split list column or struct field appended.
    :rtype: pa.Table
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is not
        a valid field path, ``delimiter`` is not a non-empty ``str``, or ``output_column`` is neither
        ``None`` nor a non-blank ``str``.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target field is not a supported string type or a nested path parent is not a struct.
    :raises ValueError: If the target output column or struct field already exists.
    """
    path = _to_field_path(column_name)
    target_name = f"{path[-1]}_list" if output_column is None else output_column
    field_label = f"Column {path[0]!r}" if len(path) == 1 else f"Field {path[-1]!r}"
    leaf_resolver = partial(_resolve_split_leaf_type, label=field_label)
    target = _resolve_column_target(table, path, leaf_resolver, output_column=target_name, unwrap_leaf_lists=False)
    op = _ColumnOp(
        leaf_resolver=leaf_resolver,
        leaf_fn=partial(_split_string_array_chunk, delimiter=delimiter),
        unwrap_leaf_lists=False,
    )
    return _apply_column_target(table, target, op)


@dataclass(frozen=True, slots=True)
class RegexParseSpec:
    """Validated specification for splitting strings and extracting typed struct fields.

    :param delimiter: Literal delimiter separating items within each input cell.
    :type delimiter: str
    :param pattern: RE2 regular expression applied to each split item.
    :type pattern: str
    :param struct_type: Target PyArrow struct type for each parsed item.
    :type struct_type: pa.StructType
    :param out_list_type: Target PyArrow list-of-struct output column type.
    :type out_list_type: pa.ListType
    :param field_replacements: Ordered pairs of target struct field and RE2 replacement string.
    :type field_replacements: tuple[tuple[pa.Field, str], ...]
    """

    delimiter: str
    pattern: str
    struct_type: pa.StructType
    out_list_type: pa.ListType
    field_replacements: tuple[tuple[pa.Field, str], ...]


def _validate_parse_field_type(field: pa.Field) -> None:
    """Validate that ``field.type`` is a flat scalar Arrow type castable from string.

    :param field: Target schema field to validate.
    :type field: pa.Field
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

    :param schema: Target PyArrow schema or struct type defining output fields.
    :type schema: pa.Schema | pa.StructType
    :return: Normalized ``pyarrow.StructType`` preserving field types, nullability, and metadata.
    :rtype: pa.StructType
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

    :param struct_type: Normalized output struct type.
    :type struct_type: pa.StructType
    :param pattern: RE2 regular expression pattern.
    :type pattern: str
    :param output_mapping: Optional mapping from schema field names to RE2 replacement strings.
    :type output_mapping: Mapping[str, str] | None
    :return: Ordered pairs of ``(field, replacement)`` matching ``struct_type`` field order.
    :rtype: tuple[tuple[pa.Field, str], ...]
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

    :param flat_items: Flat Arrow string array of split items for error logging.
    :type flat_items: pa.Array
    :param extracted: Extracted Arrow string array produced for ``field``.
    :type extracted: pa.Array
    :param field: Target PyArrow struct field defining destination data type.
    :type field: pa.Field
    :param valid_mask: Boolean mask marking items valid prior to casting ``field``.
    :type valid_mask: pa.BooleanArray
    :return: Pair ``(cast_array, updated_valid_mask)`` with failed items masked to null.
    :rtype: tuple[pa.Array, pa.BooleanArray]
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

    :param child_arr: Child array aligned to a parent ``StructArray``.
    :type child_arr: pa.Array
    :param field: Target struct field metadata and nullability declaration.
    :type field: pa.Field
    :return: Child array with null count ``0`` when ``field.nullable`` is ``False``.
    :rtype: pa.Array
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
    """Parse a flat string array of split items into a ``pyarrow.StructArray``.

    :param flat_items: Flat Arrow string array of split items.
    :type flat_items: pa.Array
    :param spec: Validated split-regex parse specification.
    :type spec: RegexParseSpec
    :return: ``pyarrow.StructArray`` with null slots for items failing regex match or cast.
    :rtype: pa.Array
    """
    if len(flat_items) == 0:
        return pa.array([], type=spec.struct_type)

    valid_mask: pa.BooleanArray = pc.match_substring_regex(flat_items, spec.pattern)
    if not pc.all(valid_mask).as_py():
        for bad_item in pc.filter(flat_items, pc.invert(valid_mask)).to_pylist():
            logger.error("Item %r did not match regex pattern %r; emitting null struct.", bad_item, spec.pattern)

    raw_children: list[pa.Array] = []
    for field, replacement in spec.field_replacements:
        extracted = _regex_replace_scalar_values(
            flat_items,
            pattern=spec.pattern,
            replacement=replacement,
            max_replacements=None,
        )
        cast_child, valid_mask = _cast_extracted_field(flat_items, extracted, field, valid_mask)
        raw_children.append(cast_child)

    children = [
        _clear_non_nullable_child_validity(child_arr, field)
        for child_arr, (field, _) in zip(raw_children, spec.field_replacements, strict=True)
    ]
    struct_null_mask = pc.invert(valid_mask) if not pc.all(valid_mask).as_py() else None
    return pa.StructArray.from_arrays(children, fields=list(spec.struct_type), mask=struct_null_mask)


def _split_regex_parse_chunk(chunk: pa.Array, spec: RegexParseSpec) -> pa.Array:
    """Split one string array chunk and parse items into a ``list<struct>`` array.

    :param chunk: Single string Arrow array chunk.
    :type chunk: pa.Array
    :param spec: Validated split-regex parse specification.
    :type spec: RegexParseSpec
    :return: ``pyarrow.ListArray`` of structs matching ``spec.out_list_type``.
    :rtype: pa.Array
    """
    work_chunk = pc.cast(chunk, pa.large_string()) if pa.types.is_string_view(chunk.type) else chunk
    orig_null = pc.is_null(work_chunk) if work_chunk.null_count > 0 else None
    empty_scalar = pa.scalar("", type=work_chunk.type)
    null_scalar = pa.scalar(None, type=work_chunk.type)
    # map "" to null before splitting so empty-string rows produce 0 split items and reconstruct as []
    null_for_empty = pc.if_else(pc.equal(work_chunk, empty_scalar), null_scalar, work_chunk)
    split_chunk = pc.split_pattern(null_for_empty, spec.delimiter)
    struct_values = _parse_flat_items(split_chunk.values, spec)
    return pa.ListArray.from_arrays(split_chunk.offsets, struct_values, type=spec.out_list_type, mask=orig_null)


@validate_call(config=VALIDATE_CALL_CONFIG)
def split_regex_parse(
    table: pa.Table,
    column_name: FieldPath,
    delimiter: NonEmptyStr,
    pattern: NonEmptyStr,
    schema: pa.Schema | pa.StructType,
    **options: Unpack[SplitRegexParseOptions],
) -> pa.Table:
    r"""Split a string column or nested field on ``delimiter`` and parse each item with ``pattern`` into typed structs.

    Splits non-null, non-empty string values on literal ``delimiter`` and applies RE2 ``pattern`` to
    each item. Populates every field in ``schema`` using RE2 replacement strings from ``output_mapping``
    (defaulting to ``\1``, ``\2``, ... in field order when omitted) and casts values to the field type.
    Null inputs remain null, empty strings ``""`` produce ``[]``, and items failing regex matching or
    type casting log an error and emit a null struct entry at that item position. Nested paths traverse
    ``struct``, ``list<struct>``, and ``map`` containers via ``column_name``. By default overwrites the
    target column or field; pass ``output_column`` to append a new top-level column or, when the immediate
    parent on a nested path is a ``pa.StructType``, a sibling struct field instead.

    Example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.xsv_transforms import split_regex_parse

        item_schema = pa.schema(
            [
                pa.field("taxon", pa.string()),
                pa.field("percent", pa.float64()),
            ]
        )
        table = pa.table(
            {
                "gtdb_taxon_list": pa.array(
                    ["g__Nitrososphaera 91.07%, g__TA-21 1.79%", "", None],
                    type=pa.string(),
                ),
            }
        )
        table = split_regex_parse(
            table,
            "gtdb_taxon_list",
            ", ",
            r"^[a-z]__(.+) (\d+\.\d+)%$",
            item_schema,
            output_mapping={"taxon": r"\1", "percent": r"\2"},
        )
        assert table.to_pydict() == {
            "gtdb_taxon_list": [
                [{"taxon": "Nitrososphaera", "percent": 91.07}, {"taxon": "TA-21", "percent": 1.79}],
                [],
                None,
            ],
        }

    Nested field example::

        import pyarrow as pa
        from cdm_data_loaders.core.transforms.xsv_transforms import preferred_prefix, split_regex_parse

        item_schema = pa.schema([pa.field("taxon", pa.string()), pa.field("percent", pa.float64())])
        nested = pa.table(
            {
                "hits": pa.array(
                    [[{"raw_taxa": "g__Nitrososphaera 91.07%, g__TA-21 1.79%", "rank": "genus"}], None],
                    type=pa.list_(pa.struct([pa.field("raw_taxa", pa.string()), pa.field("rank", pa.string())])),
                ),
            }
        )
        nested = split_regex_parse(
            nested,
            ("hits", "raw_taxa"),
            ", ",
            r"^([a-z]__.+) (\d+\.\d+)%$",
            item_schema,
            output_column="parsed_taxa",
        )
        nested = preferred_prefix(nested, ("hits", "parsed_taxa", "taxon"), "gtdb")
        assert nested.to_pydict() == {
            "hits": [
                [
                    {
                        "raw_taxa": "g__Nitrososphaera 91.07%, g__TA-21 1.79%",
                        "rank": "genus",
                        "parsed_taxa": [
                            {"taxon": "gtdb:g__Nitrososphaera", "percent": 91.07},
                            {"taxon": "gtdb:g__TA-21", "percent": 1.79},
                        ],
                    }
                ],
                None,
            ],
        }

    :param table: Input PyArrow table batch.
    :type table: pa.Table
    :param column_name: Top-level column name or nested path selecting a UTF-8 string target.
    :type column_name: FieldPath
    :param delimiter: Non-empty literal delimiter string.
    :type delimiter: NonEmptyStr
    :param pattern: Non-empty RE2 regular expression pattern.
    :type pattern: NonEmptyStr
    :param schema: Target ``pyarrow.Schema`` or ``pyarrow.StructType`` defining struct fields and types.
    :type schema: pa.Schema | pa.StructType
    :param options: Optional ``output_mapping`` field map and ``output_column`` target name.
    :type options: Unpack[SplitRegexParseOptions]
    :return: New PyArrow table with the parsed ``pa.list_(pa.struct(...))`` column or field saved.
    :rtype: pa.Table
    :raises pydantic.ValidationError: If ``table`` is not a ``pyarrow.Table``, ``column_name`` is invalid,
        ``delimiter`` or ``pattern`` is not a non-empty ``str``, ``schema`` is not a ``pyarrow.Schema`` or
        ``pyarrow.StructType``, or ``options`` contains invalid or unknown fields.
    :raises KeyError: If any column or field segment in ``column_name`` is missing.
    :raises TypeError: If the target Arrow data type or any ``schema`` field type is unsupported, or
        ``output_column`` cannot be appended.
    :raises ValueError: If ``schema`` is invalid, ``output_mapping`` keys do not match ``schema``, or
        ``output_column`` already exists in the table or parent struct.
    :raises pyarrow.ArrowInvalid: If RE2 rejects ``pattern`` or any replacement string.
    """
    output_mapping = options.get("output_mapping")
    output_column = options.get("output_column")
    path = _to_field_path(column_name)
    _resolve_column_target(table, path, _resolve_string_leaf_type, output_column=output_column, unwrap_leaf_lists=False)

    struct_type = _resolve_parse_struct_type(schema)
    field_replacements = _resolve_field_replacements(struct_type, pattern, output_mapping)
    spec = RegexParseSpec(
        delimiter=delimiter,
        pattern=pattern,
        struct_type=struct_type,
        out_list_type=pa.list_(struct_type),
        field_replacements=field_replacements,
    )

    leaf_resolver = partial(_fixed_leaf_type, out_type=spec.out_list_type)
    target = _resolve_column_target(table, path, leaf_resolver, output_column=output_column, unwrap_leaf_lists=False)
    op = _ColumnOp(
        leaf_resolver=leaf_resolver,
        leaf_fn=partial(_split_regex_parse_chunk, spec=spec),
        unwrap_leaf_lists=False,
    )
    return _apply_column_target(table, target, op)
