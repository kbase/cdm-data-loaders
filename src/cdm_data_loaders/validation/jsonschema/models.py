"""Validated JSON Schema wrapper classes."""

import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Self

import jsonschema.exceptions
from jsonschema import Draft202012Validator
from pydantic import (
    BaseModel,
    Field,
    PrivateAttr,
    ValidationInfo,
    computed_field,
    field_validator,
    model_validator,
)

from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.keywords import extract_local_def_name, iter_child_subschemas
from cdm_data_loaders.validation.jsonschema.metaschema import (
    CUSTOM_META_SCHEMA_URI,
    check_jsonschema_document,
    get_xsv_config_schema,
    get_xsv_meta_schema,
    resolve_jsonschema_validator,
)
from cdm_data_loaders.validation.jsonschema.mixins import (
    DereferencedMixin,
    ExternalRefsCheckedMixin,
    ExternalRefsInlinedMixin,
    XsvStructureMixin,
)

logger: logging.Logger = logging.getLogger(__name__)


class ValidatedSchema(BaseModel):
    """A Draft 2020-12 or custom XSV JSON Schema document validated against its metaschema."""

    jsonschema: dict[str, Any]
    additional_resources: dict[str, dict[str, Any]] = Field(default_factory=dict, exclude=True)
    base_dir: Path | None = Field(default=None, exclude=True)
    _validator_cls: type | None = PrivateAttr(default=None)

    @computed_field
    @property
    def has_xsv_metaschema(self) -> bool:
        """Return whether ``$schema`` equals ``CUSTOM_META_SCHEMA_URI``.

        :return bool: ``True`` if the schema declares the custom KBase XSV metaschema.
        """
        return self.jsonschema.get("$schema") == CUSTOM_META_SCHEMA_URI

    @property
    def validator_cls(self) -> type:
        """Return the resolved ``jsonschema`` validator class for this schema.

        :return type: Resolved ``jsonschema`` validator class.
        """
        if self._validator_cls is None:
            self._validator_cls = resolve_jsonschema_validator(self.jsonschema)
        return self._validator_cls

    @field_validator("jsonschema", mode="after")
    @classmethod
    def validate_jsonschema(cls, schema: dict[str, Any], info: ValidationInfo) -> dict[str, Any]:
        """Validate ``schema`` against the metaschema identified by its ``$schema`` keyword.

        :param dict[str, Any] schema: Candidate JSON Schema dictionary.
        :param ValidationInfo info: Pydantic validation context (may carry ``validated_validator_cls`` to skip re-validation).
        :return dict[str, Any]: Validated JSON Schema dictionary.
        :raises ValueError: If ``$schema`` is missing or identifies an unsupported draft.
        :raises jsonschema.exceptions.SchemaError: If the schema fails metaschema validation.
        :raises jsonschema.exceptions.ValidationError: If validation raises a schema validation error.
        :raises <bare>: if the handled exception cannot be processed
        """
        if info.context and info.context.get("validated_validator_cls") is not None:
            return schema
        try:
            check_jsonschema_document(schema)
        except (jsonschema.exceptions.SchemaError, jsonschema.exceptions.ValidationError):
            logger.exception("Error validating JSON Schema")
            raise
        return schema

    @field_validator("additional_resources", mode="after")
    @classmethod
    def validate_additional_resources(
        cls,
        resources: dict[str, dict[str, Any]],
        info: ValidationInfo,
    ) -> dict[str, dict[str, Any]]:
        """Validate every external resource schema against its declared metaschema.

        :param dict[str, dict[str, Any]] resources: Mapping of URI to external JSON Schema document.
        :param ValidationInfo info: Pydantic validation context.
        :return dict[str, dict[str, Any]]: Validated external resources mapping.
        """
        if info.context and info.context.get("validated_validator_cls") is not None:
            return resources
        for doc in resources.values():
            if "$schema" in doc:
                check_jsonschema_document(doc)
            else:
                Draft202012Validator.check_schema(doc)
        return resources

    @model_validator(mode="after")
    def _cache_validator_cls(self, info: ValidationInfo) -> Self:
        """Cache the resolved ``jsonschema`` validator class on the model instance.

        :param ValidationInfo info: Pydantic validation context.
        :return Self: Validated schema instance.
        """
        if info.context and info.context.get("validated_validator_cls") is not None:
            self._validator_cls = info.context["validated_validator_cls"]
        else:
            self._validator_cls = resolve_jsonschema_validator(self.jsonschema)
        return self

    @classmethod
    def from_file(cls, schema_path: Path, **kwargs: object) -> Self:
        """Load and validate a JSON Schema file from ``schema_path``.

        :param Path schema_path: Path to the JSON Schema file.
        :param object kwargs: Additional keyword arguments passed to the model constructor.
        :return Self: Validated schema model instance.
        """
        schema = json.loads(schema_path.read_bytes())
        payload: dict[str, object] = {"jsonschema": schema, "base_dir": schema_path.resolve().parent, **kwargs}
        return cls.model_validate(payload)

    @classmethod
    def from_validated(cls, existing: "ValidatedSchema", **kwargs: object) -> Self:
        """Upgrade an already-validated schema into ``cls`` without re-running metaschema validation.

        :param ValidatedSchema existing: Already-validated ``ValidatedSchema`` instance.
        :param object kwargs: Optional overrides for subclass fields (e.g. ``max_ref_depth``).
        :return Self: Instance of ``cls``.
        """
        if isinstance(existing, cls) and not kwargs:
            return existing
        payload: dict[str, Any] = {
            "jsonschema": existing.jsonschema,
            "additional_resources": existing.additional_resources,
            "base_dir": existing.base_dir,
            **kwargs,
        }
        return cls.model_validate(payload, context={"validated_validator_cls": existing.validator_cls})


class RefCheckedSchema(ExternalRefsCheckedMixin, ValidatedSchema):
    """A metaschema-validated JSON Schema whose internal and external ``$ref`` pointers all resolve offline."""


class DereferencedSchema(DereferencedMixin, ValidatedSchema):
    """A metaschema-validated JSON Schema with all ``$ref`` pointers inlined and ``allOf`` branches merged."""


class LocalDefsSchema(ExternalRefsInlinedMixin, ValidatedSchema):
    """A metaschema-validated JSON Schema with external and non-``#/$defs/<name>`` refs inlined offline."""


class ValidatedXsvSchema(XsvStructureMixin, DereferencedSchema):
    """A metaschema-validated, dereferenced JSON Schema validated for tabular XSV parsing and validation."""


def _find_dangling_local_refs(node: object, local_defs: Mapping[str, Any]) -> list[str]:
    """Collect any local ``$ref`` pointers inside ``node`` that cannot resolve within ``local_defs``.

    :param object node: Extracted subschema mapping or boolean.
    :param Mapping[str, Any] local_defs: ``$defs`` mapping defined on the extracted subschema itself.
    :return list[str]: List of orphaned local ``$ref`` strings.
    """
    if isinstance(node, bool) or not isinstance(node, Mapping):
        return []
    orphaned: list[str] = []
    ref = node.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/"):
        def_name = extract_local_def_name(ref)
        if def_name is None or def_name not in local_defs:
            orphaned.append(ref)
    for child in iter_child_subschemas(node):
        orphaned.extend(_find_dangling_local_refs(child, local_defs))
    return orphaned


class ValidatedSubschema(BaseModel):
    """A Draft 2020-12 subschema fragment or boolean schema without a top-level ``$schema`` keyword."""

    jsonschema: dict[str, Any] | bool

    @field_validator("jsonschema", mode="after")
    @classmethod
    def validate_subschema(cls, schema: object, info: ValidationInfo) -> dict[str, Any] | bool:
        """Validate ``schema`` against Draft 2020-12 unless constructed from a trusted validated parent.

        :param object schema: Candidate subschema dictionary or boolean.
        :param ValidationInfo info: Pydantic validation context (may carry ``trusted=True``).
        :return dict[str, Any] | bool: Validated subschema dictionary or boolean.
        :raises TypeError: if not isinstance(schema, (dict, bool))
        """
        if not isinstance(schema, (dict, bool)):
            err_msg = f"Subschema must be a dict or bool, got {type(schema).__name__}"
            raise TypeError(err_msg)
        if info.context and info.context.get("trusted"):
            return schema
        Draft202012Validator.check_schema(schema)
        return schema

    @classmethod
    def from_validated_parent(
        cls,
        parent: ValidatedSchema,
        subschema: object,
    ) -> Self:
        """Wrap ``subschema`` extracted from an already-validated ``parent`` without redundant metaschema checks.

        :param ValidatedSchema parent: Already-validated parent ``ValidatedSchema`` document.
        :param object subschema: Extracted subschema mapping or boolean.
        :return Self: Trusted ``ValidatedSubschema`` wrapper.
        :raises TypeError: If ``subschema`` is neither a mapping nor a boolean.
        :raises DereferencingError: If ``subschema`` contains local ``$ref`` pointers orphaned from ``parent``.
        """
        del parent
        if isinstance(subschema, Mapping):
            raw_defs = subschema.get("$defs")
            local_defs: Mapping[str, Any] = raw_defs if isinstance(raw_defs, Mapping) else {}
            orphaned = _find_dangling_local_refs(subschema, local_defs)
            if orphaned:
                err_msg = f"Extracted subschema contains orphaned local $ref(s): {orphaned!r}"
                raise DereferencingError(err_msg)
            payload: dict[str, Any] | bool = dict(subschema)
        elif isinstance(subschema, bool):
            payload = subschema
        else:
            err_msg = f"Subschema must be a mapping or bool, got {type(subschema).__name__}"
            raise TypeError(err_msg)
        return cls.model_validate({"jsonschema": payload}, context={"trusted": True})


def get_xsv_config_subschema() -> ValidatedSubschema:
    """Return the ``x-xsv-config`` subschema wrapped from the already-validated custom XSV metaschema.

    :return ValidatedSubschema: Trusted ``ValidatedSubschema`` for ``x-xsv-config``.
    """
    parent_dict = dict(get_xsv_meta_schema())
    parent = ValidatedSchema.model_validate(
        {"jsonschema": parent_dict},
        context={"validated_validator_cls": resolve_jsonschema_validator(parent_dict)},
    )
    return ValidatedSubschema.from_validated_parent(parent, get_xsv_config_schema())
