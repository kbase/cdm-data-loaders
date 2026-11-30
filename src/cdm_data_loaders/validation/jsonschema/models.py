"""Validated JSON Schema wrapper classes and XSV header generation helpers."""

import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Self

import jsonschema.exceptions
from jsonschema import Draft202012Validator
from pydantic import (
    BaseModel,
    DirectoryPath,
    Field,
    PrivateAttr,
    ValidationInfo,
    computed_field,
    field_validator,
    model_validator,
    validate_call,
)

from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.keywords import iter_child_subschemas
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
from cdm_data_loaders.validation.jsonschema.xsv_config import CharStr, NonEmptyStr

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

        :return: ``True`` if the schema declares the custom KBase XSV metaschema.
        :rtype: bool
        """
        return self.jsonschema.get("$schema") == CUSTOM_META_SCHEMA_URI

    @property
    def validator_cls(self) -> type:
        """Return the resolved ``jsonschema`` validator class for this schema.

        :return: Resolved ``jsonschema`` validator class.
        :rtype: type
        """
        if self._validator_cls is None:
            self._validator_cls = resolve_jsonschema_validator(self.jsonschema)
        return self._validator_cls

    @field_validator("jsonschema", mode="after")
    @classmethod
    def validate_jsonschema(cls, schema: dict[str, Any], info: ValidationInfo) -> dict[str, Any]:
        """Validate ``schema`` against the metaschema identified by its ``$schema`` keyword.

        :param schema: Candidate JSON Schema dictionary.
        :type schema: dict[str, Any]
        :param info: Pydantic validation context (may carry ``validated_validator_cls`` to skip re-validation).
        :type info: ValidationInfo
        :return: Validated JSON Schema dictionary.
        :rtype: dict[str, Any]
        :raises ValueError: If ``$schema`` is missing or identifies an unsupported draft.
        :raises jsonschema.exceptions.SchemaError: If the schema fails metaschema validation.
        :raises jsonschema.exceptions.ValidationError: If validation raises a schema validation error.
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

        :param resources: Mapping of URI to external JSON Schema document.
        :type resources: dict[str, dict[str, Any]]
        :param info: Pydantic validation context.
        :type info: ValidationInfo
        :return: Validated external resources mapping.
        :rtype: dict[str, dict[str, Any]]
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

        :param info: Pydantic validation context.
        :type info: ValidationInfo
        :return: Validated schema instance.
        :rtype: Self
        """
        if info.context and info.context.get("validated_validator_cls") is not None:
            self._validator_cls = info.context["validated_validator_cls"]
        else:
            self._validator_cls = resolve_jsonschema_validator(self.jsonschema)
        return self

    @classmethod
    def from_file(cls, schema_path: Path, **kwargs: object) -> Self:
        """Load and validate a JSON Schema file from ``schema_path``.

        :param schema_path: Path to the JSON Schema file.
        :type schema_path: Path
        :param kwargs: Additional keyword arguments passed to the model constructor.
        :type kwargs: object
        :return: Validated schema model instance.
        :rtype: Self
        """
        schema = json.loads(schema_path.read_bytes())
        payload: dict[str, object] = {"jsonschema": schema, "base_dir": schema_path.resolve().parent, **kwargs}
        return cls.model_validate(payload)

    @classmethod
    def from_validated(cls, existing: "ValidatedSchema", **kwargs: object) -> Self:
        """Upgrade an already-validated schema into ``cls`` without re-running metaschema validation.

        :param existing: Already-validated ``ValidatedSchema`` instance.
        :type existing: ValidatedSchema
        :param kwargs: Optional overrides for subclass fields (e.g. ``max_ref_depth``).
        :type kwargs: object
        :return: Instance of ``cls``.
        :rtype: Self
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

    :param node: Extracted subschema mapping or boolean.
    :type node: object
    :param local_defs: ``$defs`` mapping defined on the extracted subschema itself.
    :type local_defs: Mapping[str, Any]
    :return: List of orphaned local ``$ref`` strings.
    :rtype: list[str]
    """
    if isinstance(node, bool) or not isinstance(node, Mapping):
        return []
    orphaned: list[str] = []
    ref = node.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/"):
        prefix = "#/$defs/"
        if not ref.startswith(prefix) or ref[len(prefix) :] not in local_defs:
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

        :param schema: Candidate subschema dictionary or boolean.
        :type schema: object
        :param info: Pydantic validation context (may carry ``trusted=True``).
        :type info: ValidationInfo
        :return: Validated subschema dictionary or boolean.
        :rtype: dict[str, Any] | bool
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

        :param parent: Already-validated parent ``ValidatedSchema`` document.
        :type parent: ValidatedSchema
        :param subschema: Extracted subschema mapping or boolean.
        :type subschema: object
        :return: Trusted ``ValidatedSubschema`` wrapper.
        :rtype: Self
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

    :return: Trusted ``ValidatedSubschema`` for ``x-xsv-config``.
    :rtype: ValidatedSubschema
    """
    parent_dict = dict(get_xsv_meta_schema())
    parent = ValidatedSchema.model_validate(
        {"jsonschema": parent_dict},
        context={"validated_validator_cls": resolve_jsonschema_validator(parent_dict)},
    )
    return ValidatedSubschema.from_validated_parent(parent, get_xsv_config_schema())


def validate_xsv_jsonschema(schema_path: Path) -> ValidatedXsvSchema:
    """Load, validate, and dereference an XSV JSON Schema file from ``schema_path``.

    :param schema_path: Path to the JSON Schema file.
    :type schema_path: Path
    :return: Validated XSV JSON Schema model.
    :rtype: ValidatedXsvSchema
    :raises jsonschema.exceptions.SchemaError: If the schema fails metaschema validation.
    """
    return ValidatedXsvSchema.from_file(schema_path)


@validate_call
def generate_header(
    validated_schema: ValidatedXsvSchema,
    target_dir: DirectoryPath,
    header_file_name: NonEmptyStr = "header.txt",
    delimiter: CharStr | None = None,
) -> Path:
    r"""Write an XSV header file from ``validated_schema.headers`` inside ``target_dir``.

    :param validated_schema: Parsed, validated XSV JSON Schema.
    :type validated_schema: ValidatedXsvSchema
    :param target_dir: Directory in which to save the header file.
    :type target_dir: DirectoryPath
    :param header_file_name: File name for the header file, defaults to ``'header.txt'``.
    :type header_file_name: NonEmptyStr
    :param delimiter: Column delimiter; defaults to ``validated_schema.xsv_config.delimiter``.
    :type delimiter: CharStr | None
    :return: Path to the generated header file.
    :rtype: Path
    """
    sep = delimiter if delimiter is not None else validated_schema.xsv_config.delimiter
    header_file_path = target_dir / header_file_name
    header_file_path.write_text(sep.join(validated_schema.headers) + "\n", encoding="utf-8")
    return header_file_path
