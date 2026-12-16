"""Identifier naming, string escaping, and spec models for PyArrow Python codegen."""

import re
from collections.abc import Mapping
from typing import Any, Final

from pydantic import BaseModel, ConfigDict

from cdm_data_loaders.converters.emitters.pyarrow_codegen.expressions import TypeExpr

TYPE_SUFFIX: Final[str] = "Type"

type ComponentKey = tuple[int, bool]


class RenderedFieldSpec(BaseModel):
    """Specification for rendering a single ``pa.field(...)`` call."""

    model_config = ConfigDict(frozen=True)

    name: str
    type_expr: TypeExpr
    nullable: bool
    metadata: Mapping[str, str] | None


class StructComponentSpec(BaseModel):
    """Specification for a reusable top-level ``pa.StructType`` constant."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    key: ComponentKey
    el_name: str
    parent_el_name: str | None
    type_local_name: str | None
    fields: tuple[RenderedFieldSpec, ...]
    pa_struct: Any = None


def to_upper_snake(name: str, *, strip_type_suffix: bool = False) -> str:
    """Convert a camelCase, PascalCase, or snake_case identifier to ``UPPER_SNAKE_CASE``.

    :param str name: Raw type, model, or field name.
    :param bool strip_type_suffix: Whether to strip a trailing ``Type`` suffix before conversion.
    :return str: ``UPPER_SNAKE_CASE`` identifier stem.
    """
    if strip_type_suffix and name.endswith(TYPE_SUFFIX) and len(name) > len(TYPE_SUFFIX):
        name = name[: -len(TYPE_SUFFIX)]
    step1 = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)
    step2 = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", step1)
    stem = re.sub(r"[^A-Za-z0-9]+", "_", step2).upper().strip("_")
    if not stem:
        return "FIELD"
    return f"F_{stem}" if stem[0].isdigit() else stem
