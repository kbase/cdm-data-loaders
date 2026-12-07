"""Generate and verify the ``x-xsv-config`` metaschema from :class:`XsvConfig`."""

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Any, Final

from jsonschema import Draft202012Validator
from pydantic import BaseModel, Field
from pydantic.json_schema import GenerateJsonSchema, JsonSchemaMode, JsonSchemaValue
from pydantic_core import core_schema
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.json_utils import load_json_mapping
from cdm_data_loaders.utils.paths import REPO_ROOT, SCHEMAS_DIR, check_or_write_files
from cdm_data_loaders.validation.jsonschema.dereference import dereference_schema
from cdm_data_loaders.validation.jsonschema.metaschema import (
    CUSTOM_META_SCHEMA_URI,
    DRAFT_2020_12_SCHEMA_URI,
    XSV_CONFIG_KEYWORD,
    check_jsonschema_document,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import XsvConfig

type CoreSchemaOrField = (
    core_schema.CoreSchema
    | core_schema.TypedDictField
    | core_schema.ModelField
    | core_schema.DataclassField
    | core_schema.ComputedField
)

PIPELINE_NAME: Final[str] = "generate_xsv_config_schema"
CLI_SHORTCUTS: Final[dict[str, str]] = {"output": "o"}
SCHEMA_PATH: Final[Path] = SCHEMAS_DIR / "xsv_config" / "0.1.0" / "schema.json"
META_SCHEMA_TITLE: Final[str] = "Draft 2020-12 meta-schema extension with x-xsv-config"
META_SCHEMA_DESCRIPTION: Final[str] = (
    "Meta-schema with `x-xsv-config` object for capturing XSV file configuration for parsers."
)
JSON_INDENT: Final[int] = 4


class XsvConfigJsonSchemaGenerator(GenerateJsonSchema):
    """Pydantic JSON Schema generator producing dereferenced Draft 2020-12 subschemas."""

    def field_title_should_be_set(self, schema: CoreSchemaOrField) -> bool:
        """Suppress synthesized field titles on generated property schemas.

        :param schema: Core schema or field definition.
        :type schema: CoreSchemaOrField
        :return: ``False`` to omit auto-generated field titles.
        :rtype: bool
        """
        del schema
        return False

    def model_schema(self, schema: core_schema.ModelSchema) -> JsonSchemaValue:
        """Generate a model JSON Schema while omitting default class-name titles.

        :param schema: Pydantic model core schema.
        :type schema: core_schema.ModelSchema
        :return: Model JSON Schema dictionary.
        :rtype: JsonSchemaValue
        """
        result = super().model_schema(schema)
        config = schema["cls"].model_config
        if config.get("title") is None and config.get("model_title_generator") is None:
            result.pop("title", None)
        return result

    def nullable_schema(self, schema: core_schema.NullableSchema) -> JsonSchemaValue:
        """Render nullable scalar and array fields using ``type`` arrays when possible.

        :param schema: Pydantic nullable core schema.
        :type schema: core_schema.NullableSchema
        :return: Nullable JSON Schema dictionary.
        :rtype: JsonSchemaValue
        """
        inner = self.generate_inner(schema["schema"])
        inner_type = inner.get("type")
        if isinstance(inner_type, str) and "enum" not in inner and "const" not in inner:
            return {**inner, "type": [inner_type, "null"]}
        return super().nullable_schema(schema)

    def generate(
        self,
        schema: core_schema.CoreSchema,
        mode: JsonSchemaMode = "validation",
    ) -> JsonSchemaValue:
        """Generate and dereference a self-contained JSON Schema with deterministic key order.

        :param schema: Pydantic core schema.
        :type schema: core_schema.CoreSchema
        :param mode: Schema generation mode (``'validation'`` or ``'serialization'``).
        :type mode: JsonSchemaMode
        :return: Dereferenced and sorted JSON Schema dictionary.
        :rtype: JsonSchemaValue
        """
        raw = super().generate(schema, mode=mode)
        raw_defs = raw.get("$defs")
        if isinstance(raw_defs, Mapping):
            for def_schema in raw_defs.values():
                if isinstance(def_schema, dict):
                    def_schema.pop("title", None)
        dereferenced = dereference_schema({"$schema": DRAFT_2020_12_SCHEMA_URI, **raw})
        dereferenced.pop("$schema", None)
        return self.sort(dereferenced)


def build_xsv_config_json_schema(model_cls: type[BaseModel] = XsvConfig) -> dict[str, Any]:
    """Generate and validate the ``x-xsv-config`` JSON Schema object from ``model_cls``.

    :param model_cls: Pydantic model class defining ``x-xsv-config`` fields.
    :type model_cls: type[BaseModel]
    :return: Validated Draft 2020-12 JSON Schema dictionary for ``x-xsv-config``.
    :rtype: dict[str, Any]
    """
    config_schema = model_cls.model_json_schema(
        by_alias=True,
        schema_generator=XsvConfigJsonSchemaGenerator,
        mode="validation",
    )
    # allow $ref to be used
    config_schema["properties"] = {
        **config_schema["properties"],
        "$ref": {"type": "string", "minLength": 1},
    }
    config_schema["anyOf"] = [{"required": ["x-headers", "x-has-header-line"]}, {"required": ["$ref"]}]
    config_schema.pop("required", None)
    Draft202012Validator.check_schema(config_schema)
    return config_schema


def build_xsv_meta_schema(
    base_meta_schema: Mapping[str, Any] | None = None,
    *,
    model_cls: type[BaseModel] = XsvConfig,
) -> dict[str, Any]:
    """Populate ``properties['x-xsv-config']`` on ``base_meta_schema`` and validate the result.

    :param base_meta_schema: Optional existing metaschema envelope to update in a copy.
    :type base_meta_schema: Mapping[str, Any] | None
    :param model_cls: Pydantic model class defining ``x-xsv-config`` fields.
    :type model_cls: type[BaseModel]
    :return: Validated custom XSV metaschema dictionary.
    :rtype: dict[str, Any]
    :raises TypeError: If ``base_meta_schema['properties']`` is present and not a mapping.
    """
    if base_meta_schema is None:
        meta_schema: dict[str, Any] = {
            "$schema": DRAFT_2020_12_SCHEMA_URI,
            "$id": CUSTOM_META_SCHEMA_URI,
            "$vocabulary": dict(Draft202012Validator.META_SCHEMA["$vocabulary"]),
            "title": META_SCHEMA_TITLE,
            "description": META_SCHEMA_DESCRIPTION,
            "allOf": [{"$ref": DRAFT_2020_12_SCHEMA_URI}],
            "properties": {},
        }
    else:
        meta_schema = dict(base_meta_schema)

    existing_props = meta_schema.get("properties", {})
    if not isinstance(existing_props, Mapping):
        msg = "Metaschema 'properties' must be a mapping"
        raise TypeError(msg)

    meta_schema["properties"] = {
        **existing_props,
        XSV_CONFIG_KEYWORD: build_xsv_config_json_schema(model_cls),
    }
    check_jsonschema_document(meta_schema, allow_custom_xsv=False)
    return meta_schema


def render_xsv_meta_schema(
    schema_path: Path = SCHEMA_PATH,
    *,
    model_cls: type[BaseModel] = XsvConfig,
) -> str:
    """Render the formatted JSON text for the ``xsv_config`` metaschema file.

    :param schema_path: Path to an existing metaschema file used as the envelope when present.
    :type schema_path: Path
    :param model_cls: Pydantic model class defining ``x-xsv-config`` fields.
    :type model_cls: type[BaseModel]
    :return: Pretty-printed JSON text ending with a trailing newline.
    :rtype: str
    :raises TypeError: If an existing file at ``schema_path`` does not hold a JSON object.
    """
    raw: dict[str, Any] | None = load_json_mapping(schema_path) if schema_path.is_file() else None
    meta_schema = build_xsv_meta_schema(raw, model_cls=model_cls)
    return f"{json.dumps(meta_schema, indent=JSON_INDENT)}\n"


class XsvConfigSchemaCliSettings(LoggerSettings):
    """Settings for generating or verifying ``schemas/xsv_config/0.1.0/schema.json``."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=CLI_SHORTCUTS,
    )

    output: Annotated[
        Path,
        Field(
            default=SCHEMA_PATH,
            description="Target path for the generated xsv_config JSON Schema file.",
        ),
    ]
    check: CliImplicitFlag[bool] = Field(
        default=False,
        description="Exit with code 1 without writing when the target file differs from generated output.",
    )


def generate_xsv_config_schema(settings: XsvConfigSchemaCliSettings) -> None:
    """Write or verify the ``xsv_config`` JSON Schema file configured by ``settings``.

    :param settings: CLI settings specifying the target ``output`` path and ``check`` flag.
    :type settings: XsvConfigSchemaCliSettings
    :raises SystemExit: If ``settings.check`` is ``True`` and ``settings.output`` differs from generated output.
    """
    rendered = render_xsv_meta_schema(settings.output)
    exit_code = check_or_write_files([(settings.output, rendered)], check=settings.check, repo_root=REPO_ROOT)
    if exit_code != 0:
        raise SystemExit(exit_code)


cli = CliRunner(XsvConfigSchemaCliSettings, generate_xsv_config_schema)


if __name__ == "__main__":
    cli()
