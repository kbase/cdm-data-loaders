"""Preset multi-XSV ingestion pipeline for GTDB tabular releases."""

from collections.abc import Mapping
from typing import Annotated, ClassVar, Final

import pyarrow as pa
from frozendict import frozendict
from pydantic import Field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import FILE_GLOB, FileGlob, file_glob_description
from cdm_data_loaders.core.settings import (
    default_settings_with_shortcuts,
    select_cli_shortcuts,
)
from cdm_data_loaders.pipelines.xsv.pipeline import run_xsv_pipeline
from cdm_data_loaders.pipelines.xsv.settings import SHORTCUTS, XsvIngestSettings
from cdm_data_loaders.schemas.gtdb.schema import SCHEMAS as GTDB_SCHEMAS
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema

GTDB_PIPELINE_NAME: Final[str] = "gtdb"
GTDB_HOOKS_MODULE: Final[str] = "cdm_data_loaders.datasets.gtdb.hooks"
DEFAULT_GTDB_FILE_GLOB: Final[str] = "**/*.*sv*"

GTDB_CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict(select_cli_shortcuts(SHORTCUTS, FILE_GLOB))


class GtdbSettings(XsvIngestSettings):
    """Settings for the GTDB multi-XSV ingestion pipeline (metadata, taxonomy, and comparison tables)."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=GTDB_PIPELINE_NAME,
        cli_shortcuts=GTDB_CLI_SHORTCUTS,
    )

    PRECOMPUTED_SCHEMAS: ClassVar[Mapping[str, pa.Schema]] = frozendict(GTDB_SCHEMAS)

    dataset_name: ClassVar[str] = GTDB_PIPELINE_NAME
    schema_file: ClassVar[None] = None
    table_name: ClassVar[None] = None
    entity_schemas: ClassVar[str] = GTDB_HOOKS_MODULE
    transforms_module: ClassVar[str | None] = GTDB_HOOKS_MODULE
    output_schemas_module: ClassVar[str | None] = GTDB_HOOKS_MODULE

    file_glob: Annotated[
        FileGlob,
        Field(
            default=DEFAULT_GTDB_FILE_GLOB,
            description=file_glob_description("Glob pattern for GTDB CSV and TSV files within each table subdirectory"),
        ),
    ]

    def _resolve_input_pyarrow_schema(
        self,
        table_name: str,
        validated_schema: ValidatedXsvSchema,
        default_pyarrow_schema: pa.Schema | None = None,
    ) -> pa.Schema:
        """Resolve the PyArrow schema used to read ``table_name`` from GTDB XSV input.

        :param table_name: input table name
        :type table_name: str
        :param validated_schema: validated XSV JSON Schema for ``table_name``
        :type validated_schema: ValidatedXsvSchema
        :param default_pyarrow_schema: optional PyArrow schema override for reading input rows
        :type default_pyarrow_schema: pa.Schema | None
        :return: PyArrow schema used to type XSV columns during DuckDB reading
        :rtype: pa.Schema
        """
        return super()._resolve_input_pyarrow_schema(
            table_name,
            validated_schema,
            default_pyarrow_schema=default_pyarrow_schema or self.PRECOMPUTED_SCHEMAS.get(table_name),
        )


cli = CliRunner(GtdbSettings, run_xsv_pipeline)


if __name__ == "__main__":
    cli()
