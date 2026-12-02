"""Shared CLI settings and catalog traversal for Iceberg catalog schema dumpers."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from logging import Logger
from pathlib import Path
from typing import Annotated, Final, Protocol

from pydantic import Field
from pydantic_settings import SettingsConfigDict
from pyiceberg.table import Table

from cdm_data_loaders.core.fields import OUTPUT_DIR
from cdm_data_loaders.core.path_fields import LocalOutputDir
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.iceberg.catalog import connect_catalog
from cdm_data_loaders.utils.pydantic_utils import NonEmptyStr

CATALOG_CLI_SHORTCUTS: Final[dict[str, str]] = {
    OUTPUT_DIR: "o",
    "catalog": "c",
    "group_by_namespace": "g",
}


class IcebergCatalogDumpSettings(LoggerSettings):
    """Shared settings for dumping table schemas from an Iceberg data catalog."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(cli_shortcuts=CATALOG_CLI_SHORTCUTS)

    catalog: Annotated[NonEmptyStr, Field(description="Name of the catalog to retrieve schemas from")]
    output_dir: LocalOutputDir
    group_by_namespace: bool = Field(default=False, description="Export one schema per namespace")


class TableConverter[SchemaT](Protocol):
    """Protocol for converting an Iceberg table into a schema or shared namespace document."""

    def __call__(
        self,
        table: Table,
        identifier: tuple[str, ...],
        *,
        schema: SchemaT | None = None,
    ) -> SchemaT:
        """Convert ``table`` to ``SchemaT``, accumulating into ``schema`` when provided."""
        ...


@dataclass(frozen=True, slots=True)
class CatalogDumpDriver[SchemaT]:
    """Format-specific callbacks for dumping Iceberg catalog schemas."""

    file_suffix: str
    make_namespace_schema: Callable[[str], SchemaT]
    convert_table: TableConverter[SchemaT]
    grouped_entries_getter: Callable[[SchemaT], object]
    write_schema: Callable[[SchemaT, Path, str], None]


def dump_catalog[SchemaT](
    settings: IcebergCatalogDumpSettings,
    driver: CatalogDumpDriver[SchemaT],
    log: Logger,
) -> None:
    """Iterate through an Iceberg catalog and write converted table or namespace schemas.

    :param settings: Catalog dump settings.
    :type settings: IcebergCatalogDumpSettings
    :param driver: Format-specific schema conversion and serialization driver.
    :type driver: CatalogDumpDriver[SchemaT]
    :param log: Logger instance.
    :type log: Logger
    """
    generated_at = datetime.now(UTC).isoformat()
    failures = 0

    with connect_catalog(settings.catalog) as catalog:
        namespaces = catalog.list_namespaces()
        log.info("Dumping schemas for %d namespace(s) from catalog %r", len(namespaces), settings.catalog)
        for namespace in namespaces:
            namespace_name = ".".join(namespace)
            namespace_schema: SchemaT | None = (
                driver.make_namespace_schema(namespace_name) if settings.group_by_namespace else None
            )
            for identifier in sorted(catalog.list_tables(namespace)):
                try:
                    table = catalog.load_table(identifier)
                    schema_doc = driver.convert_table(table, identifier, schema=namespace_schema)
                except Exception:
                    failures += 1
                    log.exception("Failed to convert table %s; skipping", identifier)
                    continue

                if namespace_schema is None:
                    driver.write_schema(
                        schema_doc,
                        settings.output_dir / (".".join(identifier) + driver.file_suffix),
                        generated_at,
                    )

            if namespace_schema is not None and bool(driver.grouped_entries_getter(namespace_schema)):
                driver.write_schema(
                    namespace_schema,
                    settings.output_dir / (namespace_name + driver.file_suffix),
                    generated_at,
                )

    if failures:
        log.warning("Completed with %d table(s) skipped due to conversion failures", failures)
