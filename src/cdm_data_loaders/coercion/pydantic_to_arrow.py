"""Coerce Pydantic v2 BaseModel instances and record mappings to match a target PyArrow schema."""

import functools
import json
from collections import deque
from collections.abc import Mapping
from dataclasses import fields as dc_fields
from dataclasses import is_dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from pathlib import PurePath
from typing import Any, Final
from uuid import UUID

import pyarrow as pa
from pydantic import (
    AnyUrl,
    BaseModel,
    NameEmail,
    RootModel,
    SecretBytes,
    SecretStr,
    TypeAdapter,
)
from pydantic_core import Url

from cdm_data_loaders.coercion._arrow_core import (
    ArrowCoercionPolicy,
    coerce_string,
    coerce_value_for_pyarrow,
    comparable_sort_key,
    project_coerced_fields,
)
from cdm_data_loaders.utils.json_utils import json_default_scalar
from cdm_data_loaders.utils.pydantic_utils import (
    STDLIB_IP_CLASSES,
    iter_active_computed_fields,
    iter_active_model_fields,
)

TIMEDELTA_ADAPTER: Final[TypeAdapter[timedelta]] = TypeAdapter(timedelta)


def _extract_model_dict(instance: BaseModel, *, by_alias: bool = False) -> dict[str, Any]:
    """Extract active fields and computed fields from a ``BaseModel`` instance into a dictionary.

    :param BaseModel instance: Pydantic ``BaseModel`` instance to extract fields from.
    :param bool by_alias: Whether to use ``serialization_alias`` or ``alias`` for field names.
    :return dict[str, Any]: Dictionary of extracted field values.
    """
    if isinstance(instance, RootModel):
        inner = instance.root
        if isinstance(inner, BaseModel):
            return _extract_model_dict(inner, by_alias=by_alias)
        if isinstance(inner, Mapping):
            return dict(inner)
        return {"_value": inner}

    model_cls = type(instance)
    result: dict[str, Any] = {}
    fields_set = instance.model_fields_set

    for field_name, out_name, _finfo in iter_active_model_fields(model_cls, by_alias=by_alias):
        val = getattr(instance, field_name)
        if field_name in fields_set or val is not None:
            result[out_name] = val

    for comp_name, out_name, _comp_info in iter_active_computed_fields(model_cls, by_alias=by_alias):
        val = getattr(instance, comp_name)
        if val is not None:
            result[out_name] = val

    return result


def _extract_dataclass_dict(instance: object) -> dict[str, Any]:
    """Extract non-None fields from a stdlib dataclass instance into a dictionary.

    :param object instance: Dataclass instance to extract fields from.
    :return dict[str, Any]: Dictionary of non-None field values.
    """
    result: dict[str, Any] = {}
    for dc_f in dc_fields(instance):
        val = getattr(instance, dc_f.name)
        if val is not None:
            result[dc_f.name] = val
    return result


def _to_jsonable_scalar(value: object) -> object:
    """Convert non-container Python scalar objects to JSON-serializable scalars.

    :param object value: Scalar Python object.
    :return object: JSON-serializable scalar value.
    """
    if isinstance(value, timedelta):
        return TIMEDELTA_ADAPTER.dump_python(value, mode="json")
    if isinstance(value, (AnyUrl, Url, NameEmail, *STDLIB_IP_CLASSES)):
        return str(value)
    if isinstance(value, date | datetime | time | Decimal | UUID | PurePath | bytes | bytearray):
        return json_default_scalar(value, bytes_encoding="utf-8-replace")
    return value


def to_jsonable_recursive(value: object, *, by_alias: bool = False) -> object:
    """Convert nested ``BaseModel`` instances and Python objects into JSON-serializable structures.

    :param object value: Input Python object or nested ``BaseModel``.
    :param bool by_alias: Whether to use ``serialization_alias`` or ``alias`` when extracting models.
    :return object: JSON-serializable representation of ``value``.
    """
    while isinstance(value, RootModel | Enum | SecretStr | SecretBytes):
        if isinstance(value, RootModel):
            value = value.root
        elif isinstance(value, Enum):
            value = value.value
        else:
            value = value.get_secret_value()

    if isinstance(value, BaseModel) or (is_dataclass(value) and not isinstance(value, type)):
        raw_dict = (
            _extract_model_dict(value, by_alias=by_alias)
            if isinstance(value, BaseModel)
            else _extract_dataclass_dict(value)
        )
        return {k: to_jsonable_recursive(v, by_alias=by_alias) for k, v in raw_dict.items()}
    if isinstance(value, Mapping):
        return {str(k): to_jsonable_recursive(v, by_alias=by_alias) for k, v in value.items()}
    if isinstance(value, set | frozenset):
        items = [to_jsonable_recursive(v, by_alias=by_alias) for v in value]
        return sorted(items, key=comparable_sort_key)
    if isinstance(value, list | tuple | deque):
        return [to_jsonable_recursive(v, by_alias=by_alias) for v in value]
    return _to_jsonable_scalar(value)


def _coerce_pydantic_string(value: object, *, by_alias: bool = False) -> str:
    """Coerce a Pydantic or Python value into a string for string Arrow columns.

    :param object value: Input Python or Pydantic value.
    :param bool by_alias: Whether to serialize nested models using field aliases.
    :return str: String representation suitable for string Arrow columns.
    """
    if isinstance(value, timedelta):
        return str(TIMEDELTA_ADAPTER.dump_python(value, mode="json"))
    if isinstance(value, BaseModel | Mapping | list | tuple | set | frozenset | deque | bool) or (
        is_dataclass(value) and not isinstance(value, type)
    ):
        return json.dumps(to_jsonable_recursive(value, by_alias=by_alias))
    return coerce_string(value)


def _preprocess_pydantic_value(
    value: object,
    data_type: pa.DataType,
    *,
    by_alias: bool = False,
) -> object:
    """Unwrap ``RootModel``, ``BaseModel``, dataclass, ``Enum``, and secret wrappers before Arrow coercion.

    :param object value: Input Python or Pydantic value.
    :param pa.DataType data_type: Target PyArrow data type.
    :param bool by_alias: Whether to extract model fields using aliases.
    :return object: Unwrapped value ready for structural or scalar Arrow coercion.
    """
    while isinstance(value, RootModel):
        value = value.root
    if value is None:
        return None
    if isinstance(data_type, pa.StructType):
        if isinstance(value, BaseModel):
            return _extract_model_dict(value, by_alias=by_alias)
        if is_dataclass(value) and not isinstance(value, type):
            return _extract_dataclass_dict(value)
        return value
    while isinstance(value, Enum | SecretStr | SecretBytes):
        value = value.value if isinstance(value, Enum) else value.get_secret_value()
    return value


PYDANTIC_DEFAULT_POLICY: Final[ArrowCoercionPolicy] = ArrowCoercionPolicy(
    default_str_encoding="utf-8",
    allow_tuple=True,
    string_coercer=_coerce_pydantic_string,
    preprocess_value=_preprocess_pydantic_value,
)
PYDANTIC_BY_ALIAS_POLICY: Final[ArrowCoercionPolicy] = ArrowCoercionPolicy(
    default_str_encoding="utf-8",
    allow_tuple=True,
    string_coercer=functools.partial(_coerce_pydantic_string, by_alias=True),
    preprocess_value=functools.partial(_preprocess_pydantic_value, by_alias=True),
)


def coerce_pydantic_record_for_pyarrow(
    record: BaseModel | Mapping[str, Any],
    schema: pa.Schema,
    *,
    model: type[BaseModel] | None = None,
    by_alias: bool = False,
) -> dict[str, Any]:
    """Coerce a Pydantic ``BaseModel`` instance or record mapping to match a PyArrow schema.

    When ``record`` is a ``BaseModel`` instance (or ``model`` is supplied to validate a mapping),
    non-null default values and ``@computed_field`` properties are populated on the output dictionary.
    Retains and coerces fields declared in ``schema`` so ``pyarrow.Table.from_pylist``
    can construct a table matching ``schema``.

    :param BaseModel | Mapping[str, Any] record: Pydantic ``BaseModel`` instance or record dictionary.
    :param pa.Schema schema: Target PyArrow schema for the record's table.
    :param type[BaseModel] | None model: Optional ``BaseModel`` class used to validate ``record`` when ``record`` is a mapping.
    :param bool by_alias: When ``True``, extract model fields using ``serialization_alias`` or ``alias``.
    :return dict[str, Any]: Coerced record dictionary ready for ``DictBuffer`` or ``pa.Table.from_pylist``.
    """
    if isinstance(record, BaseModel):
        source_map: Mapping[str, Any] = _extract_model_dict(record, by_alias=by_alias)
    elif model is not None:
        validated = model.model_validate(dict(record))
        source_map = _extract_model_dict(validated, by_alias=by_alias)
    else:
        source_map = record

    policy = PYDANTIC_BY_ALIAS_POLICY if by_alias else PYDANTIC_DEFAULT_POLICY
    coerce_child = functools.partial(coerce_value_for_pyarrow, policy=policy)
    return project_coerced_fields(source_map, schema, coerce_child)
