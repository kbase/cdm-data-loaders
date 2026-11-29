"""Settings for the XSV (CSV/TSV) ingestion pipeline for the KBase CTS."""

from logging import Logger, getLogger
from typing import Annotated, Final

import pyarrow as pa
from pydantic import Field, FilePath, PrivateAttr
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.extensions import ExtensionError
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import convert_xsv_schema_to_pyarrow
from cdm_data_loaders.core.fields import (
    FileGlob,
    TableName,
)
from cdm_data_loaders.core.settings import (
    FILE_FORMAT_CLI_SHORTCUTS,
    FileFormatIngestSettings,
    default_settings_with_shortcuts,
)
from cdm_data_loaders.core.transforms.settings_mixin import TransformSettingsMixin
from cdm_data_loaders.pipelines.xsv.exceptions import (
    InvalidXsvSchemaDefinitionError,
    MissingRequiredColumnsError,
    UnresolvableXsvRefError,
    UnsupportedXsvArrowConstructError,
    UnsupportedXsvDialectError,
    XsvSchemaError,
)
from cdm_data_loaders.validation.jsonschema.dereference import contains_dereferencing_error
from cdm_data_loaders.validation.jsonschema.metaschema import is_unsupported_dialect_error
from cdm_data_loaders.validation.jsonschema.models import (
    ValidatedXsvSchema,
    validate_xsv_jsonschema,
)

PIPELINE_NAME: Final[str] = "xsv"

logger: Logger = getLogger(__name__)


SHORTCUTS: Final[dict[str, str]] = {
    **FILE_FORMAT_CLI_SHORTCUTS,
    "file_glob": "g",
    "schema_file": "s",
    "table_name": "t",
}


def _classify_xsv_schema_error(exc: Exception, err_msg: str) -> XsvSchemaError:
    """Classify an underlying schema validation or conversion exception into an `XsvSchemaError` subclass."""
    if contains_dereferencing_error(exc):
        return UnresolvableXsvRefError(err_msg)
    if isinstance(exc, ConversionError) and not isinstance(exc.__cause__, ExtensionError):
        return UnsupportedXsvArrowConstructError(err_msg)
    if is_unsupported_dialect_error(exc):
        return UnsupportedXsvDialectError(err_msg)
    if "'x-headers' is a required property" in str(exc) or (
        "x-headers" in str(exc)
        and ("Field required" in str(exc) or "at least 1 item" in str(exc) or "too short" in str(exc))
    ):
        return MissingRequiredColumnsError(err_msg)
    return InvalidXsvSchemaDefinitionError(err_msg)


class XsvIngestSettings(FileFormatIngestSettings, TransformSettingsMixin):
    """Settings for the XSV (CSV/TSV) ingestion pipeline."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=SHORTCUTS,  # pyright: ignore[reportArgumentType]
    )

    _validated_schema: ValidatedXsvSchema | None = PrivateAttr(default=None)
    _pyarrow_schema: pa.Schema | None = PrivateAttr(default=None)

    file_glob: FileGlob
    schema_file: Annotated[
        FilePath,
        Field(
            description=(
                "Path to a JSON Schema file describing the XSV data's columns and types. "
                "May include an x-xsv-config block with xsv parser config metadata."
            ),
        ),
    ]
    table_name: TableName

    def _resolve_settings_schema_map(self, default_pyarrow_schema: pa.Schema | None = None) -> None:
        """Load and validate the XSV JSON Schema, PyArrow schema, and ``_schema_map``.

        :param default_pyarrow_schema: Optional PyArrow schema override used when no transform is registered.
        :type default_pyarrow_schema: pa.Schema | None
        """
        try:
            self._validated_schema = validate_xsv_jsonschema(self.schema_file)
            if (
                self.get_table_transform(self.table_name) is None
                and self._unreconciled_output_schemas is not None
                and self.table_name in self._unreconciled_output_schemas.registry
            ):
                self._pyarrow_schema = self._unreconciled_output_schemas.registry[self.table_name]
            else:
                self._pyarrow_schema = default_pyarrow_schema or convert_xsv_schema_to_pyarrow(self.validated_schema)
        except Exception as e:
            err_msg = f"Could not load JSON Schema for XSV data: {e!s}"
            logger.exception(err_msg)
            raise _classify_xsv_schema_error(e, err_msg) from e

        super()._resolve_settings_schema_map(default_pyarrow_schema=self._pyarrow_schema)

    @property
    def validated_schema(self) -> ValidatedXsvSchema:
        """The parsed, validated JSON Schema describing the XSV data."""
        if self._validated_schema is None:
            err_msg = "Schema has not been validated"
            raise RuntimeError(err_msg)
        return self._validated_schema

    @property
    def pyarrow_schema(self) -> pa.Schema:
        """The PyArrow schema used to type XSV columns during reading and output."""
        if self._pyarrow_schema is None:
            err_msg = "Schema has not been validated"
            raise RuntimeError(err_msg)
        return self._pyarrow_schema
