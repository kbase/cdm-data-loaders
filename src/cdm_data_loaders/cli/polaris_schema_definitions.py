r"""CLI interface for creating Iceberg tables or applying PyArrow table and field definitions in Polaris.

Usage::

    uv run apply_polaris_schema_definitions \
        --catalog polaris \
        --table my_namespace.id_mapping \
        --schema-source cdm_data_loaders.datasets.uniprot.idmapping:UNIPROT_IDMAPPING_OUTPUT_SCHEMAS \
        --schema-key id_mapping

Pre-create all tables in a schema registry under a namespace::

    uv run apply_polaris_schema_definitions \
        --catalog polaris \
        --namespace gtdb \
        --schema-source cdm_data_loaders.datasets.gtdb.hooks:OUTPUT_SCHEMAS \
        --create-if-missing
"""

import sys
from logging import Logger, getLogger
from typing import Annotated, Final, Self

from pydantic import Field, TypeAdapter, model_validator
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import DryRun
from cdm_data_loaders.core.schema_loading import load_pyarrow_schema, load_pyarrow_schemas
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.iceberg.catalog import (
    PolarisCatalogConfig,
    PolarisCatalogFieldsMixin,
    connect_polaris_catalog,
)
from cdm_data_loaders.utils.iceberg.schema_sync import (
    CREATE_IF_MISSING_DESCRIPTION,
    DEFAULT_DEFINITION_METADATA_KEY_NAMES,
    DRY_RUN_DESCRIPTION,
    DefinitionSyncFieldsMixin,
    DefinitionSyncOptions,
    SchemaDefinitionsReport,
    apply_namespace_schema_definitions,
    apply_schema_definitions,
)
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr

logger: Logger = getLogger(__name__)

PIPELINE_NAME: Final[str] = "apply_polaris_schema_definitions"
CLI_SHORTCUTS: Final[dict[str, str]] = {
    "catalog": "c",
    "table": "t",
    "namespace": "n",
    "schema_source": "s",
    "schema_key": "k",
}
REPORT_LIST_ADAPTER: Final[TypeAdapter[tuple[SchemaDefinitionsReport, ...]]] = TypeAdapter(
    tuple[SchemaDefinitionsReport, ...]
)


class PolarisSchemaDefinitionsSettings(LoggerSettings, PolarisCatalogFieldsMixin, DefinitionSyncFieldsMixin):
    """CLI settings for creating or syncing PyArrow table and field definitions in Polaris."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=CLI_SHORTCUTS,
    )

    table: Annotated[
        StrippedNonEmptyStr | None,
        Field(
            default=None,
            description=(
                "Dot-separated table identifier in Polaris (for example, 'my_namespace.my_table'); "
                "cannot be combined with --namespace"
            ),
        ),
    ]
    namespace: Annotated[
        StrippedNonEmptyStr | None,
        Field(
            default=None,
            description=(
                "Target Polaris namespace when syncing a schema mapping or ArrowSchemaRegistry "
                "(for example, 'gtdb' or 'main.gtdb'); cannot be combined with --table"
            ),
        ),
    ]
    schema_source: Annotated[
        StrippedNonEmptyStr,
        Field(
            description=(
                "PyArrow schema source: 'module.path[:ATTR]', 'path/to/schema.py[:ATTR]', or 'path/to/schema.json'"
            )
        ),
    ]
    schema_key: Annotated[
        StrippedNonEmptyStr | None,
        Field(
            default=None,
            description="Key in a schema mapping or ArrowSchemaRegistry; omit with --namespace to sync all schemas",
        ),
    ]
    metadata_keys: Annotated[
        tuple[StrippedNonEmptyStr, ...],
        Field(
            default=DEFAULT_DEFINITION_METADATA_KEY_NAMES,
            description="Ordered Arrow metadata keys inspected for table and field definitions",
        ),
    ]
    create_if_missing: Annotated[
        CliImplicitFlag[bool],
        Field(default=False, description=CREATE_IF_MISSING_DESCRIPTION),
    ]
    dry_run: Annotated[
        DryRun,
        Field(description=DRY_RUN_DESCRIPTION),
    ]

    @model_validator(mode="after")
    def _validate_target(self) -> Self:
        """Require either ``table`` or ``namespace`` without both.

        :raises ValueError: if (self.table is None) == (self.namespace is None)
        """
        if (self.table is None) == (self.namespace is None):
            msg = "Specify either 'table' (--table) or 'namespace' (--namespace), not both"
            raise ValueError(msg)
        return self


def _log_report(report: SchemaDefinitionsReport) -> None:
    """Emit a summary log line for a planned or committed table report.

    :param SchemaDefinitionsReport report: table definition sync report
    """
    action = "Planned" if report.dry_run else "Applied"
    logger.info(
        "%s definitions on %s (table_created=%s): table_comment=%r, updated_fields=%d, unchanged_fields=%d",
        action,
        ".".join(report.table_identifier),
        report.table_created,
        report.table_comment_applied,
        len(report.updated_fields),
        len(report.unchanged_fields),
    )


def run_from_settings(
    settings: PolarisSchemaDefinitionsSettings,
) -> SchemaDefinitionsReport | tuple[SchemaDefinitionsReport, ...]:
    """Connect to the configured Polaris catalog, load PyArrow schema(s), and create or sync tables.

    :param PolarisSchemaDefinitionsSettings settings: parsed CLI or programmatic settings
    :return SchemaDefinitionsReport | tuple[SchemaDefinitionsReport, ...]: single table report for ``--table`` or tuple of reports for ``--namespace``
    :raises ValueError: if settings.namespace is None
    """
    catalog_cfg = PolarisCatalogConfig.model_validate(settings, from_attributes=True)
    options = DefinitionSyncOptions.model_validate(settings, from_attributes=True)

    if settings.table is not None:
        schema = load_pyarrow_schema(settings.schema_source, schema_key=settings.schema_key)
        with connect_polaris_catalog(catalog_cfg) as catalog:
            report = apply_schema_definitions(catalog, settings.table, schema, options=options)
        _log_report(report)
        return report

    if settings.namespace is None:  # pragma: no cover - guarded by _validate_target
        msg = "Specify either 'table' (--table) or 'namespace' (--namespace)"
        raise ValueError(msg)
    schemas = load_pyarrow_schemas(settings.schema_source, schema_key=settings.schema_key)
    with connect_polaris_catalog(catalog_cfg) as catalog:
        reports = apply_namespace_schema_definitions(catalog, settings.namespace, schemas, options=options)
    for item in reports:
        _log_report(item)
    return reports


def apply_polaris_definitions(
    settings: PolarisSchemaDefinitionsSettings,
) -> SchemaDefinitionsReport | tuple[SchemaDefinitionsReport, ...]:
    """Create or sync Polaris definitions and emit the JSON report to standard output.

    :param PolarisSchemaDefinitionsSettings settings: parsed CLI settings
    :return SchemaDefinitionsReport | tuple[SchemaDefinitionsReport, ...]: single table report or tuple of table reports
    """
    result = run_from_settings(settings)
    if isinstance(result, SchemaDefinitionsReport):
        payload = result.model_dump_json(indent=2)
    else:
        payload = REPORT_LIST_ADAPTER.dump_json(result, indent=2).decode("utf-8")
    sys.stdout.write(f"{payload}\n")
    return result


cli = CliRunner(PolarisSchemaDefinitionsSettings, apply_polaris_definitions)
main = cli.main


if __name__ == "__main__":
    cli()
