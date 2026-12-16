"""Preset multi-XSV ingestion pipeline for GTDB tabular releases."""

from collections.abc import Mapping
from functools import partial
from typing import Annotated, ClassVar, Final, Self

import pyarrow as pa
from frozendict import frozendict
from pydantic import Field, model_validator
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import FILE_GLOB, FileGlob, file_glob_description
from cdm_data_loaders.core.registry import TransformRegistry
from cdm_data_loaders.core.settings import (
    default_settings_with_shortcuts,
    select_cli_shortcuts,
)
from cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls import RELEASE_SEGMENT_RE, extract_release_from_path
from cdm_data_loaders.datasets.gtdb.hooks import transform_gtdb_metadata, transform_gtdb_taxonomy
from cdm_data_loaders.pipelines.xsv.pipeline import run_xsv_pipeline
from cdm_data_loaders.pipelines.xsv.settings import SHORTCUTS, XsvIngestSettings
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
)
from cdm_data_loaders.schemas.gtdb.schema import SCHEMAS as GTDB_SCHEMAS
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema

GTDB_PIPELINE_NAME: Final[str] = "gtdb"
GTDB_HOOKS_MODULE: Final[str] = "cdm_data_loaders.datasets.gtdb.hooks"
DEFAULT_GTDB_FILE_GLOB: Final[str] = "**/*.*sv*"
RELEASE: Final[str] = "release"

GTDB_CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict(
    {**select_cli_shortcuts(SHORTCUTS, FILE_GLOB), RELEASE: "r"}
)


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
    release: Annotated[
        str | None,
        Field(
            default=None,
            pattern=RELEASE_SEGMENT_RE.pattern,
            description=(
                r"Optional GTDB release version string matching ^\d+\.\d+$ (e.g. 232.0); "
                "extracted from input_dir path when omitted."
            ),
        ),
    ]

    @model_validator(mode="after")
    def _bind_gtdb_release(self) -> Self:
        """Resolve the GTDB release and bind it to the metadata and taxonomy transforms.

        :return Self: settings with release-aware GTDB transforms
        """
        release = self.release or extract_release_from_path(self.input_dir)
        object.__setattr__(self, RELEASE, release)
        self._table_transforms = TransformRegistry(
            registry={
                **self._table_transforms.registry,
                GTDB_METADATA_TABLE: partial(transform_gtdb_metadata, release=release),
                GTDB_TAXONOMY_TABLE: partial(transform_gtdb_taxonomy, release=release),
            }
        )
        self._sync_composed_transforms()
        return self

    def _resolve_input_pyarrow_schema(
        self,
        table_name: str,
        validated_schema: ValidatedXsvSchema,
        default_pyarrow_schema: pa.Schema | None = None,
    ) -> pa.Schema:
        """Resolve the PyArrow schema used to read ``table_name`` from GTDB XSV input.

        :param str table_name: input table name
        :param ValidatedXsvSchema validated_schema: validated XSV JSON Schema for ``table_name``
        :param pa.Schema | None default_pyarrow_schema: optional PyArrow schema override for reading input rows
        :return pa.Schema: PyArrow schema used to type XSV columns during DuckDB reading
        """
        return super()._resolve_input_pyarrow_schema(
            table_name,
            validated_schema,
            default_pyarrow_schema=default_pyarrow_schema or self.PRECOMPUTED_SCHEMAS.get(table_name),
        )


cli = CliRunner(GtdbSettings, run_xsv_pipeline)


if __name__ == "__main__":
    cli()
