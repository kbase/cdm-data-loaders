"""Shared Pydantic constraint aliases, schema hooks, and field iteration helpers."""

from collections.abc import Iterator, Mapping
from ipaddress import (
    IPv4Address,
    IPv4Interface,
    IPv4Network,
    IPv6Address,
    IPv6Interface,
    IPv6Network,
)
from typing import Annotated, Final

from pydantic import BaseModel, GetPydanticSchema, StringConstraints
from pydantic.fields import ComputedFieldInfo, FieldInfo
from pydantic_core import core_schema

NonEmptyStr = Annotated[str, StringConstraints(min_length=1)]
CharStr = Annotated[str, StringConstraints(min_length=1, max_length=1)]
NonBlankStr = Annotated[str, StringConstraints(pattern=r"\S")]

STDLIB_IP_CLASSES: Final[tuple[type, ...]] = (
    IPv4Address,
    IPv6Address,
    IPv4Interface,
    IPv6Interface,
    IPv4Network,
    IPv6Network,
)


def instance_pydantic_schema(expected_type: type[object] | tuple[type[object], ...]) -> GetPydanticSchema:
    """Build a ``GetPydanticSchema`` marker validating instances of ``expected_type``.

    :param expected_type: Expected runtime class or tuple of classes.
    :type expected_type: type[object] | tuple[type[object], ...]
    :return: ``GetPydanticSchema`` annotation metadata.
    :rtype: GetPydanticSchema
    """

    def _build_schema(_tp: object, _handler: object) -> core_schema.CoreSchema:
        return core_schema.is_instance_schema(expected_type)

    return GetPydanticSchema(_build_schema)


type MappingInstance[K, V] = Annotated[Mapping[K, V], instance_pydantic_schema(Mapping)]


def iter_active_model_fields(
    model_cls: type[BaseModel],
    *,
    by_alias: bool = False,
) -> Iterator[tuple[str, str, FieldInfo]]:
    """Yield non-excluded model fields as ``(field_name, output_name, field_info)`` tuples.

    :param model_cls: Pydantic ``BaseModel`` class to inspect.
    :type model_cls: type[BaseModel]
    :param by_alias: When ``True``, use ``serialization_alias`` or ``alias`` as ``output_name``.
    :type by_alias: bool
    :return: Iterator of ``(field_name, output_name, field_info)`` tuples.
    :rtype: Iterator[tuple[str, str, FieldInfo]]
    """
    for field_name, finfo in model_cls.model_fields.items():
        if finfo.exclude is True:
            continue
        out_name = (finfo.serialization_alias or finfo.alias or field_name) if by_alias else field_name
        yield field_name, out_name, finfo


def iter_active_computed_fields(
    model_cls: type[BaseModel],
    *,
    by_alias: bool = False,
) -> Iterator[tuple[str, str, ComputedFieldInfo]]:
    """Yield non-excluded computed fields as ``(field_name, output_name, computed_field_info)`` tuples.

    :param model_cls: Pydantic ``BaseModel`` class to inspect.
    :type model_cls: type[BaseModel]
    :param by_alias: When ``True``, use ``alias`` as ``output_name``.
    :type by_alias: bool
    :return: Iterator of ``(field_name, output_name, computed_field_info)`` tuples.
    :rtype: Iterator[tuple[str, str, ComputedFieldInfo]]
    """
    for comp_name, comp_info in model_cls.model_computed_fields.items():
        if comp_info.repr is False and getattr(comp_info, "exclude", False):
            continue
        out_name = (comp_info.alias or comp_name) if by_alias else comp_name
        yield comp_name, out_name, comp_info
