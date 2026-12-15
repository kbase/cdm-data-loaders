"""Settings for the XSV (CSV/TSV) ingestion pipeline for the KBase CTS."""

from collections.abc import Mapping
from dataclasses import dataclass
from logging import Logger, getLogger
from pathlib import Path
from typing import Annotated, Final

import pyarrow as pa
from pydantic import Field, FilePath, PrivateAttr, ValidationError
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.extensions import ExtensionError
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import convert_xsv_schema_to_pyarrow
from cdm_data_loaders.core.fields import (
    FILE_GLOB,
    SCHEMA_FILE,
    TABLE_NAME,
    FileGlob,
    TableName,
)
from cdm_data_loaders.core.registry import XsvSchemaRegistry, load_xsv_schema_registry
from cdm_data_loaders.core.settings import (
    FILE_FORMAT_CLI_SHORTCUTS,
    FileFormatIngestSettings,
    default_settings_with_shortcuts,
)
from cdm_data_loaders.core.transforms.settings_mixin import (
    TransformSettingsMixin,
    classify_common_jsonschema_error,
    format_pyarrow_conversion_errors,
)
from cdm_data_loaders.pipelines.xsv.exceptions import (
    InvalidXsvEntitySchemasRegistryError,
    InvalidXsvSchemaDefinitionError,
    MissingRequiredColumnsError,
    UnresolvableXsvRefError,
    UnsupportedXsvArrowConstructError,
    UnsupportedXsvDialectError,
    XsvSchemaError,
)
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema

PIPELINE_NAME: Final[str] = "xsv"
ENTITY_SCHEMAS_MODULE: Final[str] = "entity_schemas"

logger: Logger = getLogger(__name__)


SHORTCUTS: Final[dict[str, str]] = {
    **FILE_FORMAT_CLI_SHORTCUTS,
    FILE_GLOB: "g",
    ENTITY_SCHEMAS_MODULE: "m",
    SCHEMA_FILE: "s",
    TABLE_NAME: "t",
}


@dataclass(frozen=True, slots=True)
class XsvTableConfig:
    """Resolved validation schema and input PyArrow schema for one XSV table.

    :param str table_name: Target input table name and subdirectory name in multi-table mode.
    :param ValidatedXsvSchema validated_schema: Parsed, validated XSV JSON Schema.
    :param pa.Schema pyarrow_schema: PyArrow schema used to type XSV columns during DuckDB reading.
    """

    table_name: str
    validated_schema: ValidatedXsvSchema
    pyarrow_schema: pa.Schema


def _is_missing_x_headers_error(exc: Exception) -> bool:
    """Return ``True`` when ``exc`` indicates a missing or empty ``x-headers`` column list."""
    if isinstance(exc, ValidationError):
        return any(
            err.get("loc", ())[-1:] == ("x-headers",) or "'x-headers' is a required property" in str(err.get("msg", ""))
            for err in exc.errors()
        )
    return "'x-headers' is a required property" in str(exc)


def classify_xsv_schema_error(exc: Exception, err_msg: str) -> XsvSchemaError:
    """Classify an underlying schema validation or conversion exception into an `XsvSchemaError` subclass.

    :param Exception exc: Original exception raised while loading or converting the schema.
    :param str err_msg: Formatted error message passed to the classified exception.
    :return XsvSchemaError: Classified :class:`XsvSchemaError` instance.
    """
    if (
        common_err := classify_common_jsonschema_error(
            exc,
            err_msg,
            unresolvable_ref_cls=UnresolvableXsvRefError,
            unsupported_dialect_cls=UnsupportedXsvDialectError,
        )
    ) is not None:
        return common_err
    if isinstance(exc, ConversionError) and not isinstance(exc.__cause__, ExtensionError):
        return UnsupportedXsvArrowConstructError(err_msg)
    if _is_missing_x_headers_error(exc):
        return MissingRequiredColumnsError(err_msg)
    return InvalidXsvSchemaDefinitionError(err_msg)


def load_validated_xsv_schema(schema_file: Path) -> ValidatedXsvSchema:
    """Load and validate an XSV JSON Schema file, raising a classified :class:`XsvSchemaError` on failure.

    :param Path schema_file: Path to the XSV JSON Schema file.
    :return ValidatedXsvSchema: Validated XSV JSON Schema instance.
    :raises XsvSchemaError: If ``schema_file`` cannot be read, parsed, dereferenced, or validated as XSV.
    :raises classify_xsv_schema_error: if the operation cannot be completed
    """
    try:
        return ValidatedXsvSchema.from_file(schema_file)
    except Exception as exc:
        err_msg = f"Could not load JSON Schema for XSV data: {exc!s}"
        logger.exception(err_msg)
        raise classify_xsv_schema_error(exc, err_msg) from exc


def _is_registry_container_error(exc: ValidationError) -> bool:
    """Return ``True`` when a ``XsvSchemaRegistry`` ``ValidationError`` stems from the registry dict or keys."""
    return any(err.get("loc", ()) in {(), ("registry",)} or "[key]" in err.get("loc", ()) for err in exc.errors())


def _classify_xsv_registry_error(exc: Exception, err_msg: str) -> XsvSchemaError:
    """Classify an ``ENTITY_SCHEMAS`` loading or schema validation exception into an ``XsvSchemaError`` subclass."""
    if _is_missing_x_headers_error(exc):
        return MissingRequiredColumnsError(err_msg)
    if (
        common_err := classify_common_jsonschema_error(
            exc,
            err_msg,
            unresolvable_ref_cls=UnresolvableXsvRefError,
            unsupported_dialect_cls=UnsupportedXsvDialectError,
            invalid_schema_cls=InvalidXsvSchemaDefinitionError,
        )
    ) is not None:
        return common_err
    if isinstance(exc, ValidationError) and exc.title == XsvSchemaRegistry.__name__:
        return (
            InvalidXsvEntitySchemasRegistryError(err_msg)
            if _is_registry_container_error(exc)
            else InvalidXsvSchemaDefinitionError(err_msg)
        )
    return InvalidXsvEntitySchemasRegistryError(err_msg)


class XsvIngestSettings(FileFormatIngestSettings, TransformSettingsMixin):
    """Settings for the XSV (CSV/TSV) ingestion pipeline."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=SHORTCUTS,  # pyright: ignore[reportArgumentType]
    )

    _schema_registry: XsvSchemaRegistry | None = PrivateAttr(default=None)
    _table_configs: dict[str, XsvTableConfig] = PrivateAttr(default_factory=dict)

    file_glob: FileGlob
    schema_file: Annotated[
        FilePath | None,
        Field(
            default=None,
            description=(
                "Path to a JSON Schema file describing the XSV data's columns and types. "
                "May include an x-xsv-config block with xsv parser config metadata. "
                "Requires `table_name` and is mutually exclusive with `entity_schemas`."
            ),
        ),
    ]
    table_name: Annotated[
        TableName | None,
        Field(
            default=None,
            description=(
                "The name of the table to export parsed data to. "
                "Requires `schema_file` and is mutually exclusive with `entity_schemas`."
            ),
        ),
    ]
    entity_schemas: Annotated[
        StrippedNonEmptyStr | None,
        Field(
            default=None,
            description=(
                "Dotted import path or Python file path to a module that defines "
                "`ENTITY_SCHEMAS: dict[str, dict]`. Each key is a table name and a subdirectory "
                "of `input_dir`. Each value is an XSV JSON Schema dictionary (or `Path` to a schema file) "
                "declaring `$schema` and `x-xsv-config`. Mutually exclusive with `schema_file` and `table_name`."
            ),
        ),
    ]

    def _resolve_input_pyarrow_schema(
        self,
        table_name: str,
        validated_schema: ValidatedXsvSchema,
        default_pyarrow_schema: pa.Schema | None = None,
    ) -> pa.Schema:
        """Resolve the PyArrow schema used to read ``table_name`` from XSV input."""
        if (
            self.get_table_transform(table_name) is None
            and self._unreconciled_output_schemas is not None
            and table_name in self._unreconciled_output_schemas.registry
        ):
            return self._unreconciled_output_schemas.registry[table_name]
        return default_pyarrow_schema or convert_xsv_schema_to_pyarrow(validated_schema)

    def _resolve_single_table_schema_map(
        self,
        schema_file: FilePath,
        table_name: str,
        default_pyarrow_schema: pa.Schema | None = None,
    ) -> None:
        """Load and validate a single XSV schema file and resolve ``_schema_map``.

        :raises classify_xsv_schema_error: if the operation cannot be completed
        """
        validated_schema = load_validated_xsv_schema(schema_file)
        try:
            pyarrow_schema = self._resolve_input_pyarrow_schema(
                table_name,
                validated_schema,
                default_pyarrow_schema=default_pyarrow_schema,
            )
        except Exception as e:
            err_msg = f"Could not load JSON Schema for XSV data: {e!s}"
            logger.exception(err_msg)
            raise classify_xsv_schema_error(e, err_msg) from e

        self._table_configs = {
            table_name: XsvTableConfig(
                table_name=table_name,
                validated_schema=validated_schema,
                pyarrow_schema=pyarrow_schema,
            )
        }
        super()._resolve_settings_schema_map(default_pyarrow_schema=pyarrow_schema)

    def _resolve_multi_table_schema_map(self, entity_schemas: str) -> None:
        """Load ``ENTITY_SCHEMAS`` for multi-table XSV ingestion and resolve ``_schema_map``.

        :raises classify_xsv_schema_error: if errors
        :raises _classify_xsv_registry_error: if the operation cannot be completed
        """
        try:
            self._schema_registry = load_xsv_schema_registry(entity_schemas)
        except Exception as e:
            err_msg = f"Could not load ENTITY_SCHEMAS for XSV data: {e!s}"
            logger.exception(err_msg)
            raise _classify_xsv_registry_error(e, err_msg) from e

        self._validate_configured_tables(self._schema_registry.registry)

        table_configs: dict[str, XsvTableConfig] = {}
        errors: dict[str, Exception] = {}
        for table_name in sorted(self._schema_registry.registry):
            validated_schema = self._schema_registry.registry[table_name]
            try:
                pyarrow_schema = self._resolve_input_pyarrow_schema(table_name, validated_schema)
            except Exception as e:
                logger.exception("Error converting XSV JSON Schema to PyArrow for %s", table_name)
                errors[table_name] = e
            else:
                table_configs[table_name] = XsvTableConfig(
                    table_name=table_name,
                    validated_schema=validated_schema,
                    pyarrow_schema=pyarrow_schema,
                )

        if errors:
            err_msg = format_pyarrow_conversion_errors(errors, "XSV schemas")
            first_error = next(iter(errors.values()))
            raise classify_xsv_schema_error(first_error, err_msg) from first_error

        self._table_configs = table_configs
        super()._resolve_multi_table_schema_map(
            {table_name: cfg.pyarrow_schema for table_name, cfg in self._table_configs.items()}
        )

    def _resolve_settings_schema_map(self, default_pyarrow_schema: pa.Schema | None = None) -> None:
        """Load and validate single- or multi-table XSV schemas and resolve ``_schema_map``.

        :param pa.Schema | None default_pyarrow_schema: Optional PyArrow schema override used when no transform is registered.
        :raises ValueError: If schema configuration mode arguments are missing or conflicting.
        """
        entity_schemas = getattr(self, ENTITY_SCHEMAS_MODULE, None)
        schema_file = getattr(self, SCHEMA_FILE, None)
        table_name = getattr(self, TABLE_NAME, None)

        if entity_schemas is not None:
            if schema_file is not None or table_name is not None:
                err_msg = "entity_schemas cannot be combined with schema_file or table_name."
                raise ValueError(err_msg)
            self._resolve_multi_table_schema_map(entity_schemas)
            return

        if schema_file is None or table_name is None:
            err_msg = "Either entity_schemas or both schema_file and table_name must be provided."
            raise ValueError(err_msg)
        self._resolve_single_table_schema_map(schema_file, table_name, default_pyarrow_schema=default_pyarrow_schema)

    @property
    def is_multi_table(self) -> bool:
        """Return ``True`` when configured with an ``entity_schemas`` registry module."""
        return getattr(self, ENTITY_SCHEMAS_MODULE, None) is not None

    @property
    def schema_registry(self) -> XsvSchemaRegistry | None:
        """The loaded ``ENTITY_SCHEMAS`` mapping in multi-table mode, or ``None``."""
        return self._schema_registry

    @property
    def table_configs(self) -> Mapping[str, XsvTableConfig]:
        """Per-table resolved XSV configuration keyed by table name."""
        return self._table_configs

    @property
    def single_table_config(self) -> XsvTableConfig:
        """Return the resolved configuration for single-table mode.

        :return XsvTableConfig: Single-table configuration.
        :raises RuntimeError: If multi-table mode is active or schemas have not been validated.
        """
        if self.is_multi_table:
            err_msg = "Single-table schema properties are unavailable when entity_schemas is configured"
            raise RuntimeError(err_msg)
        if not self._table_configs:
            err_msg = "Schema has not been validated"
            raise RuntimeError(err_msg)
        return next(iter(self._table_configs.values()))

    @property
    def validated_schema(self) -> ValidatedXsvSchema:
        """The parsed, validated JSON Schema describing the XSV data in single-table mode."""
        return self.single_table_config.validated_schema

    @property
    def pyarrow_schema(self) -> pa.Schema:
        """The PyArrow schema used to type XSV columns during reading and output in single-table mode."""
        return self.single_table_config.pyarrow_schema

    def _replace_single_table_pyarrow_schema(self, schema: pa.Schema) -> None:
        """Replace the input PyArrow schema on the single-table configuration."""
        cfg = self.single_table_config
        self._table_configs[cfg.table_name] = XsvTableConfig(
            table_name=cfg.table_name,
            validated_schema=cfg.validated_schema,
            pyarrow_schema=schema,
        )
