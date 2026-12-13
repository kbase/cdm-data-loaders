"""Pure PyArrow schema assembly and byte-metadata decoding helpers."""

from collections.abc import Mapping, Sequence
from typing import Final

import pyarrow as pa

ARROW_LIST_TYPES: Final[tuple[type[pa.DataType], ...]] = (
    pa.ListType,
    pa.LargeListType,
    pa.FixedSizeListType,
    pa.ListViewType,
    pa.LargeListViewType,
)
ARROW_CONTAINER_TYPES: Final[tuple[type[pa.DataType], ...]] = (
    pa.StructType,
    *ARROW_LIST_TYPES,
    pa.MapType,
)
SCHEMA_COMMENT_METADATA_KEY: Final[bytes] = b"comment"

type ArrowListType = pa.ListType | pa.LargeListType | pa.FixedSizeListType | pa.ListViewType | pa.LargeListViewType


def with_schema_description(schema: pa.Schema, description: str) -> pa.Schema:
    """Return a copy of ``schema`` with UTF-8 ``b"comment"`` metadata set to ``description``.

    :param pa.Schema schema: Input PyArrow schema.
    :param str description: Table description text stored under ``b"comment"``.
    :return pa.Schema: PyArrow schema with updated ``b"comment"`` metadata.
    """
    merged_metadata = {
        **(schema.metadata or {}),
        SCHEMA_COMMENT_METADATA_KEY: description.encode("utf-8"),
    }
    return schema.with_metadata(merged_metadata)


def assemble_pyarrow_schema(
    component: pa.StructType | Sequence[pa.Field],
    *,
    metadata: Mapping[str, str | bytes] | None = None,
) -> pa.Schema:
    """Assemble a PyArrow table schema from a ``pa.StructType`` component or sequence of ``pa.Field`` instances.

    :param pa.StructType | Sequence[pa.Field] component: struct component or sequence of PyArrow fields
    :param Mapping[str, str | bytes] | None metadata: optional schema-level metadata
    :return pa.Schema: assembled PyArrow schema
    :raises ValueError: if ``component`` contains no fields
    """
    fields = list(component)
    if not fields:
        msg = "Cannot assemble a PyArrow schema from an empty component"
        raise ValueError(msg)
    return pa.schema(fields, metadata=metadata)


def unwrap_dictionary_type(dtype: pa.DataType) -> pa.DataType:
    """Unwrap ``pa.DictionaryType`` to its underlying ``value_type``.

    :param pa.DataType dtype: Input PyArrow data type.
    :return pa.DataType: Underlying ``value_type`` when dictionary-encoded, else ``dtype``.
    """
    return dtype.value_type if isinstance(dtype, pa.DictionaryType) else dtype


def decode_field_metadata(metadata: Mapping[bytes | str, bytes | str] | None) -> dict[str, str]:
    """Decode PyArrow UTF-8 byte or string key/value metadata into string pairs.

    :param Mapping[bytes | str, bytes | str] | None metadata: Optional raw PyArrow field metadata mapping.
    :return dict[str, str]: Decoded string-to-string metadata dictionary.
    """
    if not metadata:
        return {}
    return {
        (k.decode("utf-8") if isinstance(k, bytes) else k): (v.decode("utf-8") if isinstance(v, bytes) else v)
        for k, v in metadata.items()
    }


def is_any_binary_type(dtype: pa.DataType) -> bool:
    """Return ``True`` when ``dtype`` is any raw or fixed-size PyArrow binary type.

    :param pa.DataType dtype: PyArrow data type to inspect.
    :return bool: ``True`` for binary, large_binary, binary_view, or fixed_size_binary.
    """
    return (
        pa.types.is_binary(dtype)
        or pa.types.is_large_binary(dtype)
        or pa.types.is_binary_view(dtype)
        or pa.types.is_fixed_size_binary(dtype)
    )


def is_any_string_type(dtype: pa.DataType) -> bool:
    """Return ``True`` when ``dtype`` is any UTF-8 PyArrow string type.

    :param pa.DataType dtype: PyArrow data type to inspect.
    :return bool: ``True`` for string, large_string, or string_view.
    """
    return pa.types.is_string(dtype) or pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype)


def is_non_json_arrow_type(dtype: pa.DataType) -> bool:
    """Return ``True`` when ``dtype`` cannot be round-tripped directly via ``json.dumps`` at recursion cutoff.

    :param pa.DataType dtype: PyArrow data type to inspect.
    :return bool: ``True`` for date, timestamp, time, duration, decimal, or binary types.
    """
    return (
        pa.types.is_date(dtype)
        or pa.types.is_timestamp(dtype)
        or pa.types.is_time(dtype)
        or pa.types.is_duration(dtype)
        or pa.types.is_decimal(dtype)
        or is_any_binary_type(dtype)
    )
