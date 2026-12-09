"""Composable Pydantic mixins for JSON Schema reference checking, dereferencing, and XSV constraints."""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self

from jsonschema import FormatChecker
from jsonschema.protocols import Validator
from pydantic import BaseModel, Field, PositiveInt, PrivateAttr, ValidationInfo, computed_field, model_validator
from referencing import Registry

from cdm_data_loaders.validation.jsonschema.dereference import (
    check_refs_resolvable,
    dereference_schema,
    inline_external_and_non_defs_refs,
)
from cdm_data_loaders.validation.jsonschema.metaschema import DRAFT_2020_12_SCHEMA_URI, XSV_CONFIG_KEYWORD
from cdm_data_loaders.validation.jsonschema.xsv_config import XsvConfig

if TYPE_CHECKING:
    from pathlib import Path

FIRST_PASS_SCHEMA_KEYS: Final[frozenset[str]] = frozenset(
    {"$schema", "$id", "title", "required", "additionalProperties", XSV_CONFIG_KEYWORD}
)


class ExternalRefsCheckedMixin(BaseModel):
    """Verify every ``$ref`` resolves offline and expose a pre-wired ``referencing.Registry``."""

    if TYPE_CHECKING:
        jsonschema: dict[str, Any]
        additional_resources: dict[str, dict[str, Any]]
        base_dir: Path | None
        validator_cls: type

    _ref_registry: Registry[Any] | None = PrivateAttr(default=None)

    @model_validator(mode="after")
    def _check_refs_resolvable(self) -> Self:
        """Verify all ``$ref`` pointers resolve offline without flattening ``$ref`` or ``allOf``.

        :return: Validated schema wrapper with ``_ref_registry`` populated.
        :rtype: Self
        :raises DereferencingError: If any ``$ref`` cannot be resolved offline.
        """
        self._ref_registry = check_refs_resolvable(self.jsonschema, self.additional_resources, base_dir=self.base_dir)
        return self

    @property
    def ref_registry(self) -> Registry[Any]:
        """Return the offline ``referencing.Registry`` populated during validation.

        :return: Offline ``referencing.Registry`` instance.
        :rtype: Registry[Any]
        :raises RuntimeError: If the registry has not been initialized.
        """
        if self._ref_registry is None:
            err_msg = "Reference registry has not been initialized"
            raise RuntimeError(err_msg)
        return self._ref_registry

    def build_validator(self, *, format_checker: FormatChecker | None = None) -> Validator:
        """Construct a ``jsonschema`` validator instance wired with ``self.ref_registry``.

        :param format_checker: Optional ``FormatChecker`` for format validation.
        :type format_checker: FormatChecker | None
        :return: Configured ``jsonschema`` validator instance.
        :rtype: Validator
        """
        kwargs: dict[str, Any] = {"registry": self.ref_registry}
        if format_checker is not None:
            kwargs["format_checker"] = format_checker
        return self.validator_cls(self.jsonschema, **kwargs)


class _RefTransformMixin(BaseModel):
    """Apply a reference-normalization function to ``self.jsonschema`` while preserving ``$schema``."""

    if TYPE_CHECKING:
        jsonschema: dict[str, Any]
        additional_resources: dict[str, dict[str, Any]]
        base_dir: Path | None

    _ref_transform_fn: ClassVar[Callable[..., dict[str, Any]]]
    _skip_when_already_dereferenced: ClassVar[bool] = False
    max_ref_depth: PositiveInt = Field(default=50, exclude=True)

    @model_validator(mode="after")
    def _apply_ref_transform(self, info: ValidationInfo) -> Self:
        """Transform ``self.jsonschema`` offline while preserving a top-level ``$schema`` keyword.

        :param info: Pydantic validation context.
        :type info: ValidationInfo
        :return: Schema wrapper with ``self.jsonschema`` updated.
        :rtype: Self
        :raises DereferencingError: If any reference is unresolvable, circular, or exceeds ``max_ref_depth``.
        """
        if self._skip_when_already_dereferenced and info.context and info.context.get("already_dereferenced"):
            return self
        raw_schema = self.jsonschema
        transformed = self._ref_transform_fn(
            raw_schema,
            self.additional_resources,
            max_ref_depth=self.max_ref_depth,
            base_dir=self.base_dir,
        )
        if "$schema" not in transformed and "$schema" in raw_schema:
            transformed = {"$schema": raw_schema["$schema"], **transformed}
        object.__setattr__(self, "jsonschema", transformed)
        return self


class DereferencedMixin(_RefTransformMixin):
    """Fully dereference all ``$ref`` pointers and merge ``allOf`` branches offline."""

    _ref_transform_fn: ClassVar[Callable[..., dict[str, Any]]] = staticmethod(dereference_schema)
    _skip_when_already_dereferenced: ClassVar[bool] = True


class ExternalRefsInlinedMixin(_RefTransformMixin):
    """Inline external and non-``#/$defs/<name>`` refs while preserving local ``$defs`` and ``allOf``."""

    _ref_transform_fn: ClassVar[Callable[..., dict[str, Any]]] = staticmethod(inline_external_and_non_defs_refs)


class XsvStructureMixin(BaseModel):
    """Enforce XSV tabular schema requirements and expose XSV metadata helpers."""

    if TYPE_CHECKING:
        jsonschema: dict[str, Any]
        additional_resources: dict[str, dict[str, Any]]
        base_dir: Path | None
        max_ref_depth: PositiveInt
        has_xsv_metaschema: bool
        validator_cls: type

    _xsv_config: XsvConfig | None = PrivateAttr(default=None)
    _first_pass_schema: Self | None = PrivateAttr(default=None)
    _qsv_schema: dict[str, Any] | None = PrivateAttr(default=None)

    @model_validator(mode="after")
    def _init_xsv_config(self, info: ValidationInfo) -> Self:
        """Initialize ``_xsv_config`` from the top-level ``x-xsv-config`` section of ``jsonschema``.

        :param info: Pydantic validation context (may carry ``validated_xsv_config``).
        :type info: ValidationInfo
        :return: Validated schema wrapper with ``_xsv_config`` populated.
        :rtype: Self
        :raises ValueError: If ``x-xsv-config`` is missing.
        :raises TypeError: If ``x-xsv-config`` is not a mapping.
        :raises pydantic.ValidationError: If ``x-xsv-config`` fails :class:`XsvConfig` validation.
        :raises DereferencingError: If an ``x-xsv-config`` reference cannot be resolved.
        """
        if info.context and info.context.get("validated_xsv_config") is not None:
            self._xsv_config = info.context["validated_xsv_config"]
            return self
        raw_config = self.jsonschema.get(XSV_CONFIG_KEYWORD)
        if raw_config is None:
            err_msg = f"Schema is missing required '{XSV_CONFIG_KEYWORD}' section"
            raise ValueError(err_msg)
        if not isinstance(raw_config, Mapping):
            err_msg = f"'{XSV_CONFIG_KEYWORD}' must be a mapping, got {type(raw_config).__name__}"
            raise TypeError(err_msg)
        if "$ref" in raw_config:
            wrapper: dict[str, Any] = {XSV_CONFIG_KEYWORD: dict(raw_config)}
            if isinstance(self.jsonschema.get("$id"), str):
                wrapper["$id"] = self.jsonschema["$id"]
            resolved_config = dereference_schema(
                wrapper,
                self.additional_resources,
                max_ref_depth=self.max_ref_depth,
                base_dir=self.base_dir,
            )[XSV_CONFIG_KEYWORD]
        else:
            resolved_config = raw_config
        self._xsv_config = XsvConfig.model_validate(resolved_config)
        return self

    @property
    def xsv_config(self) -> XsvConfig:
        """Return the validated :class:`XsvConfig` parsed from ``x-xsv-config``.

        :return: Parsed XSV configuration model.
        :rtype: XsvConfig
        :raises RuntimeError: If ``xsv_config`` has not been initialized.
        """
        if self._xsv_config is None:
            err_msg = "XSV config has not been initialized"
            raise RuntimeError(err_msg)
        return self._xsv_config

    @computed_field
    @property
    def headers(self) -> list[str]:
        """Return the ordered column names from the ``x-headers`` field.

        :return: Ordered list of column header names.
        :rtype: list[str]
        """
        return list(self.xsv_config.headers)

    def generate_first_pass_schema(self) -> Self:
        """Build a permissive string-or-null first-pass schema.

        :return: Validated first-pass XSV JSON Schema.
        :rtype: Self
        """
        first_pass: dict[str, Any] = {
            **{k: v for k, v in self.jsonschema.items() if k in FIRST_PASS_SCHEMA_KEYS},
            "type": "object",
            # allows all declared column values to match string or null
            "properties": {col: {"type": ["string", "null"]} for col in self.headers},
        }
        return type(self).model_validate(
            {"jsonschema": first_pass},
            context={
                "validated_validator_cls": self.validator_cls,
                "already_dereferenced": True,
                "validated_xsv_config": self.xsv_config,
            },
        )

    @property
    def first_pass_schema(self) -> Self:
        """Build and cache the permissive first-pass validation schema from ``self``.

        :return: Permissive string-or-null XSV schema for first-pass structural validation.
        :rtype: Self
        """
        if self._first_pass_schema is None:
            self._first_pass_schema = self.generate_first_pass_schema()
        return self._first_pass_schema

    @property
    def qsv_schema(self) -> dict[str, Any]:
        """Return a Draft 2020-12 dictionary ready for ``qsv validate``.

        :return: Dereferenced schema dict with custom XSV ``$schema`` rewritten to Draft 2020-12.
        :rtype: dict[str, Any]
        """
        if self._qsv_schema is None:
            self._qsv_schema = (
                {**self.jsonschema, "$schema": DRAFT_2020_12_SCHEMA_URI}
                if self.has_xsv_metaschema
                else dict(self.jsonschema)
            )
        return self._qsv_schema
