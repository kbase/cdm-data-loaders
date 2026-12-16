"""Model validation, docstring extraction, and dynamic TypedDict/dataclass synthesis for Pydantic IR lowering."""

import inspect
import sys
from collections.abc import Mapping
from dataclasses import MISSING, field, is_dataclass, replace
from dataclasses import fields as dc_fields
from enum import Enum, IntEnum, StrEnum
from typing import (
    Any,
    NotRequired,
    Required,
    Self,
    get_args,
    get_origin,
    get_type_hints,
    is_typeddict,
)

from frozendict import frozendict
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    InstanceOf,
    PydanticSchemaGenerationError,
    PydanticUndefinedAnnotation,
    RootModel,
    StrictBool,
    StrictInt,
    StrictStr,
    create_model,
)
from pydantic.dataclasses import dataclass as pydantic_dataclass
from pydantic.fields import FieldInfo

from cdm_data_loaders.converters.core.errors import ConversionError, ErrorCodeMap
from cdm_data_loaders.utils.pydantic_utils import MappingInstance
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH, StrictPositiveRecursionDepth
from cdm_data_loaders.utils.spec_errors import raise_spec_error


@pydantic_dataclass(frozen=True, slots=True, config=ConfigDict(arbitrary_types_allowed=True, extra="forbid"))
class SchemaBuildContext:
    """Immutable traversal context for Pydantic to IR schema generation."""

    model_counts: Mapping[type[BaseModel], StrictInt] = field(default_factory=frozendict)
    active_aliases: frozenset[Any] = field(default_factory=frozenset)
    max_recursion_depth: StrictPositiveRecursionDepth = DEFAULT_MAX_RECURSION_DEPTH
    by_alias: StrictBool = False
    module_ns: MappingInstance[str, Any] = field(default_factory=frozendict)
    error_type: type[ConversionError] = ConversionError
    error_by_code: ErrorCodeMap = field(default_factory=frozendict)

    def with_model(self, model: type[BaseModel]) -> Self:
        """Return a new context incrementing the expansion count for ``model`` and resetting alias cycle state.

        :param type[BaseModel] model: ``BaseModel`` subclass being entered.
        :return Self: Updated traversal context.
        """
        mod = sys.modules.get(model.__module__)
        ns = frozendict(vars(mod)) if mod is not None else self.module_ns
        return replace(
            self,
            model_counts=frozendict({**self.model_counts, model: self.model_counts.get(model, 0) + 1}),
            active_aliases=frozenset(),
            module_ns=ns,
        )

    def with_alias(self, alias_obj: object) -> Self:
        """Return a new context recording ``alias_obj`` in the active type-alias chain.

        :param object alias_obj: ``TypeAliasType`` instance being expanded.
        :return Self: Updated traversal context.
        """
        return replace(self, active_aliases=self.active_aliases | {alias_obj})


@pydantic_dataclass(frozen=True, slots=True, config=ConfigDict(extra="forbid"))
class ModelFieldSpec:
    """Internal specification of an active field extracted from a ``BaseModel``."""

    output_name: StrictStr
    annotation: Any
    field_info: InstanceOf[FieldInfo] | None
    description: StrictStr | None
    required_non_null: StrictBool
    context: InstanceOf[SchemaBuildContext]


def ensure_model_complete(model: type[BaseModel], ctx: SchemaBuildContext | None = None) -> None:
    """Ensure a Pydantic ``BaseModel`` subclass has resolved all forward references.

    :param type[BaseModel] model: Pydantic ``BaseModel`` subclass to rebuild if incomplete.
    :param SchemaBuildContext | None ctx: Optional schema build context for error dispatch.
    :raises ConversionError: If forward references cannot be resolved (``E9``).
    """
    if not getattr(model, "__pydantic_complete__", True):
        mod = sys.modules.get(model.__module__)
        ns = vars(mod) if mod is not None else None
        try:
            model.model_rebuild(raise_errors=True, _types_namespace=ns)
        except (PydanticUndefinedAnnotation, NameError, TypeError) as exc:
            msg = f"Unresolved forward reference in model {model.__name__}: {exc}"
            raise_spec_error(
                "E9",
                msg,
                error_type=ctx.error_type if ctx is not None else ConversionError,
                error_by_code=ctx.error_by_code if ctx is not None else frozendict(),
                cause=exc,
            )
        except PydanticSchemaGenerationError:
            return
    if not getattr(model, "__pydantic_complete__", True):
        msg = f"Model {model.__name__} remains incomplete after model_rebuild()"
        raise_spec_error(
            "E9",
            msg,
            error_type=ctx.error_type if ctx is not None else ConversionError,
            error_by_code=ctx.error_by_code if ctx is not None else frozendict(),
        )


def ensure_concrete_model(model: type[BaseModel], ctx: SchemaBuildContext) -> None:
    """Ensure ``model`` has resolved forward references and has no unbound generic type parameters.

    :param type[BaseModel] model: Pydantic ``BaseModel`` subclass to validate.
    :param SchemaBuildContext ctx: Active schema build context.
    :raises ConversionError: If forward references cannot be resolved or ``model`` has unbound generic type parameters.
    """
    ensure_model_complete(model, ctx)
    generic_meta = getattr(model, "__pydantic_generic_metadata__", {})
    if generic_meta.get("parameters"):
        msg = (
            f"Unparameterized generic model {model.__name__} has unbound type parameters: {generic_meta['parameters']}"
        )
        raise_spec_error("E4", msg, error_type=ctx.error_type, error_by_code=ctx.error_by_code)


def validate_model_class(model: object, ctx: SchemaBuildContext) -> type[BaseModel]:
    """Validate that ``model`` is a concrete Pydantic ``BaseModel`` subclass.

    :param object model: Candidate model class.
    :param SchemaBuildContext ctx: Active schema build context.
    :return type[BaseModel]: Validated ``BaseModel`` subclass.
    :raises ConversionError: If ``model`` is not a concrete ``BaseModel`` subclass.
    """
    if not isinstance(model, type) or not issubclass(model, BaseModel) or model in {BaseModel, RootModel}:
        msg = f"Expected a concrete Pydantic BaseModel subclass, got {model!r}"
        raise_spec_error("E1", msg, error_type=ctx.error_type, error_by_code=ctx.error_by_code)
    ensure_concrete_model(model, ctx)
    return model


def clean_docstring(cls: type[Any]) -> str | None:
    """Return a cleaned class docstring if defined on ``cls``, excluding generated signature docstrings.

    :param type[Any] cls: Class to inspect.
    :return str | None: Cleaned docstring or ``None``.
    """
    raw_doc = cls.__dict__.get("__doc__")
    if not raw_doc or not isinstance(raw_doc, str):
        return None
    cleaned = inspect.cleandoc(raw_doc).strip()
    return None if (not cleaned or cleaned.startswith(f"{cls.__name__}(")) else cleaned


def extract_class_docstring(tp: object) -> str | None:
    """Extract a cleaned class docstring from a ``BaseModel`` or ``Enum`` subclass when defined on ``tp``.

    :param object tp: Candidate Python type.
    :return str | None: Cleaned docstring or ``None``.
    """
    if not isinstance(tp, type) or not (issubclass(tp, BaseModel) or issubclass(tp, Enum)):
        return None
    if tp in {BaseModel, RootModel, Enum, IntEnum, StrEnum}:
        return None
    return clean_docstring(tp)


def safe_type_hints(tp: type[Any], module_ns: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve type hints for ``tp`` with fallback to ``__annotations__``.

    :param type[Any] tp: Structured class (``TypedDict`` or dataclass) to inspect.
    :param Mapping[str, Any] module_ns: Module namespace dictionary for forward-reference evaluation.
    :return dict[str, Any]: Mapping of attribute name to resolved annotation.
    """
    try:
        return get_type_hints(tp, globalns=dict(module_ns), include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError):
        return dict(getattr(tp, "__annotations__", {}))


def typeddict_to_model(tp: type[Any], ctx: SchemaBuildContext) -> type[BaseModel]:
    """Convert a ``TypedDict`` class into a dynamic ``BaseModel`` subclass.

    :param type[Any] tp: ``TypedDict`` class to convert.
    :param SchemaBuildContext ctx: Active schema build context.
    :return type[BaseModel]: Synthesized ``BaseModel`` subclass.
    """
    hints = safe_type_hints(tp, ctx.module_ns)
    required_keys: frozenset[str] = getattr(tp, "__required_keys__", frozenset(hints.keys()))
    field_defs: dict[str, Any] = {}
    for fname, raw_ann in hints.items():
        origin = get_origin(raw_ann)
        if origin is Required:
            inner_ann, is_req = get_args(raw_ann)[0], True
        elif origin is NotRequired:
            inner_ann, is_req = get_args(raw_ann)[0], False
        else:
            inner_ann, is_req = raw_ann, fname in required_keys
        field_defs[fname] = (inner_ann, ... if is_req else None)
    model_cls = create_model(tp.__name__, __module__=tp.__module__, **field_defs)
    raw_doc = tp.__dict__.get("__doc__")
    model_cls.__doc__ = raw_doc if isinstance(raw_doc, str) else None
    return model_cls


def dataclass_to_model(tp: type[Any], ctx: SchemaBuildContext) -> type[BaseModel]:
    """Convert a stdlib ``@dataclass`` class into a dynamic ``BaseModel`` subclass.

    :param type[Any] tp: Dataclass type to convert.
    :param SchemaBuildContext ctx: Active schema build context.
    :return type[BaseModel]: Synthesized ``BaseModel`` subclass.
    """
    hints = safe_type_hints(tp, ctx.module_ns)
    field_defs: dict[str, Any] = {}
    for dc_f in dc_fields(tp):
        f_ann = hints.get(dc_f.name, dc_f.type)
        if dc_f.default is not MISSING:
            default_spec: Any = dc_f.default
        elif dc_f.default_factory is not MISSING:
            default_spec = Field(default_factory=dc_f.default_factory)
        else:
            default_spec = ...
        field_defs[dc_f.name] = (f_ann, default_spec)
    model_cls = create_model(tp.__name__, __module__=tp.__module__, **field_defs)
    model_cls.__doc__ = clean_docstring(tp)
    return model_cls


def coerce_structured_type_to_model(tp: object, ctx: SchemaBuildContext) -> object:
    """Convert nested ``TypedDict`` or stdlib ``@dataclass`` classes into ``BaseModel`` subclasses.

    :param object tp: Candidate type annotation.
    :param SchemaBuildContext ctx: Active schema build context.
    :return object: Synthesized ``BaseModel`` subclass or ``tp`` unchanged.
    """
    if not isinstance(tp, type) or issubclass(tp, BaseModel):
        return tp
    if is_typeddict(tp):
        return typeddict_to_model(tp, ctx)
    if is_dataclass(tp):
        return dataclass_to_model(tp, ctx)
    return tp
