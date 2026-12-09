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
from collections.abc import Mapping, Sequence
from logging import Logger, getLogger
from pathlib import Path
from typing import Annotated, Any, Final, Self

import pyarrow as pa
from pydantic import Field, TypeAdapter, model_validator
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import JSONSchemaToPyArrow
from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import DryRun
from cdm_data_loaders.core.registry import (
    ArrowSchemaRegistry,
    load_module_attr,
    load_python_module,
    split_module_attr_spec,
)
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
    extract_metadata_definition,
)
from cdm_data_loaders.utils.json_utils import load_json_mapping
from cdm_data_loaders.utils.pydantic_utils import NonEmptyStr
from cdm_data_loaders.validation.jsonschema.models import LocalDefsSchema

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
        NonEmptyStr | None,
        Field(
            default=None,
            description=(
                "Dot-separated table identifier in Polaris (for example, 'my_namespace.my_table'); "
                "cannot be combined with --namespace"
            ),
        ),
    ]
    namespace: Annotated[
        NonEmptyStr | None,
        Field(
            default=None,
            description=(
                "Target Polaris namespace when syncing a schema mapping or ArrowSchemaRegistry "
                "(for example, 'gtdb' or 'main.gtdb'); cannot be combined with --table"
            ),
        ),
    ]
    schema_source: Annotated[
        NonEmptyStr,
        Field(
            description=(
                "PyArrow schema source: 'module.path[:ATTR]', 'path/to/schema.py[:ATTR]', or 'path/to/schema.json'"
            )
        ),
    ]
    schema_key: Annotated[
        NonEmptyStr | None,
        Field(
            default=None,
            description="Key in a schema mapping or ArrowSchemaRegistry; omit with --namespace to sync all schemas",
        ),
    ]
    metadata_keys: Annotated[
        tuple[NonEmptyStr, ...],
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
        """Require either ``table`` or ``namespace`` without both."""
        if (self.table is None) == (self.namespace is None):
            msg = "Specify either 'table' (--table) or 'namespace' (--namespace), not both"
            raise ValueError(msg)
        return self


def _select_schema_from_object(
    obj: object,
    source_label: str,
    *,
    schema_key: str | None = None,
) -> pa.Schema:
    """Extract a ``pa.Schema`` from a schema instance, mapping, or ``ArrowSchemaRegistry``.

    :param obj: candidate object exported by a schema module
    :type obj: object
    :param source_label: human-readable label for error messages
    :type source_label: str
    :param schema_key: key within a schema mapping or ``ArrowSchemaRegistry``
    :type schema_key: str | None
    :return: resolved PyArrow schema
    :rtype: pa.Schema
    :raises TypeError: if ``obj`` is not a ``pa.Schema`` or mapping of schemas
    :raises ValueError: if ``schema_key`` is missing, unexpected, or not found
    """
    if isinstance(obj, pa.Schema):
        if schema_key is not None:
            msg = f"schema_key={schema_key!r} cannot be used because {source_label} is already a single pyarrow.Schema"
            raise ValueError(msg)
        return obj

    mapping: Mapping[str, Any] | None = None
    if isinstance(obj, ArrowSchemaRegistry):
        mapping = obj.registry
    elif isinstance(obj, Mapping):
        mapping = obj

    if mapping is None:
        msg = (
            f"{source_label} must be a pyarrow.Schema, ArrowSchemaRegistry, "
            f"or Mapping[str, pyarrow.Schema], got {type(obj).__name__}"
        )
        raise TypeError(msg)

    if schema_key is None:
        available = ", ".join(sorted(str(k) for k in mapping))
        msg = f"{source_label} contains multiple schemas ({available}); pass schema_key / --schema-key to select one"
        raise ValueError(msg)

    if schema_key not in mapping:
        available = ", ".join(sorted(str(k) for k in mapping))
        msg = f"Schema key {schema_key!r} not found in {source_label}; available keys: {available}"
        raise ValueError(msg)

    selected = mapping[schema_key]
    if not isinstance(selected, pa.Schema):
        msg = f"{source_label}[{schema_key!r}] must be a pyarrow.Schema, got {type(selected).__name__}"
        raise TypeError(msg)
    return selected


def _load_json_schema_as_pyarrow(json_path: Path, *, schema_key: str | None = None) -> pa.Schema:
    """Convert a JSON Schema file on disk into a ``pa.Schema``, preserving top-level ``description``.

    :param json_path: path to a Draft 2020-12 JSON Schema file
    :type json_path: Path
    :param schema_key: disallowed for single-document JSON Schema files
    :type schema_key: str | None
    :return: converted PyArrow schema with ``b"comment"`` table metadata when ``description`` is set
    :rtype: pa.Schema
    :raises ValueError: if ``schema_key`` is provided
    :raises TypeError: if the JSON root is not an object
    """
    if schema_key is not None:
        msg = f"schema_key={schema_key!r} is not supported when loading JSON Schema file {json_path}"
        raise ValueError(msg)
    raw = load_json_mapping(json_path)
    validated = LocalDefsSchema(jsonschema=raw)
    converted = JSONSchemaToPyArrow().convert(validated)
    root_desc = validated.jsonschema.get("description")
    if isinstance(root_desc, str) and root_desc.strip() and extract_metadata_definition(converted.metadata) is None:
        merged_meta: dict[bytes | str, bytes | str] = dict(converted.metadata or {})
        merged_meta[b"comment"] = root_desc
        converted = converted.with_metadata(merged_meta)
    return converted


def load_pyarrow_schema(schema_source: str, *, schema_key: str | None = None) -> pa.Schema:
    """Load a ``pa.Schema`` from a Python module/file spec or a JSON Schema file.

    :param schema_source: module path, Python file path (with ``:ATTR`` suffix if needed), or ``.json`` file path
    :type schema_source: str
    :param schema_key: key within a schema mapping or ``ArrowSchemaRegistry``
    :type schema_key: str | None
    :return: loaded PyArrow schema
    :rtype: pa.Schema
    :raises ValueError: if no matching schema attribute can be resolved
    """
    target, attr_name = split_module_attr_spec(schema_source)
    target_path = Path(target)
    if attr_name is None and target_path.suffix.lower() == ".json":
        return _load_json_schema_as_pyarrow(target_path, schema_key=schema_key)

    if attr_name is not None:
        resolved_target, resolved_attr, attr_val = load_module_attr(schema_source, attr_name, require_present=True)
        return _select_schema_from_object(attr_val, f"{resolved_target}:{resolved_attr}", schema_key=schema_key)

    module = load_python_module(target)

    if schema_key is not None:
        for candidate in ("OUTPUT_SCHEMAS", "SCHEMAS"):
            if hasattr(module, candidate):
                return _select_schema_from_object(
                    getattr(module, candidate),
                    f"{target}:{candidate}",
                    schema_key=schema_key,
                )
        msg = f"Module {target!r} defines neither 'OUTPUT_SCHEMAS' nor 'SCHEMAS' for schema_key={schema_key!r}"
        raise ValueError(msg)

    if hasattr(module, "SCHEMA"):
        return _select_schema_from_object(module.SCHEMA, f"{target}:SCHEMA")

    msg = f"Module {target!r} has no default 'SCHEMA' attribute; specify '{target}:<ATTR>' or pass --schema-key"
    raise ValueError(msg)


def _select_schemas_from_object(
    obj: object,
    source_label: str,
    *,
    schema_key: str | None = None,
) -> dict[str, pa.Schema]:
    """Extract a ``dict[str, pa.Schema]`` from a schema mapping or ``ArrowSchemaRegistry``.

    :param obj: candidate object exported by a schema module
    :type obj: object
    :param source_label: human-readable label for error messages
    :type source_label: str
    :param schema_key: optional single key filter within ``obj``
    :type schema_key: str | None
    :return: mapping of unqualified table names to PyArrow schemas
    :rtype: dict[str, pa.Schema]
    :raises TypeError: if ``obj`` is not a mapping or contains a non-schema value
    :raises ValueError: if ``obj`` is a single ``pa.Schema``, empty, has invalid keys, or misses ``schema_key``
    """
    if isinstance(obj, pa.Schema):
        msg = f"{source_label} is a single pyarrow.Schema without table keys; pass --table '<namespace>.<table>' instead of --namespace"
        raise TypeError(msg)

    mapping: Mapping[str, Any] | None = None
    if isinstance(obj, ArrowSchemaRegistry):
        mapping = obj.registry
    elif isinstance(obj, Mapping):
        mapping = obj

    if mapping is None:
        msg = f"{source_label} must be an ArrowSchemaRegistry or Mapping[str, pyarrow.Schema], got {type(obj).__name__}"
        raise TypeError(msg)

    if not mapping:
        msg = f"{source_label} contains no schemas"
        raise ValueError(msg)

    if schema_key is not None:
        return {schema_key: _select_schema_from_object(obj, source_label, schema_key=schema_key)}

    validated: dict[str, pa.Schema] = {}
    for key, val in mapping.items():
        if not isinstance(key, str) or not key.strip() or "." in key.strip():
            msg = f"Table key {key!r} in {source_label} must be a non-empty unqualified name without '.'"
            raise ValueError(msg)
        if not isinstance(val, pa.Schema):
            msg = f"{source_label}[{key!r}] must be a pyarrow.Schema, got {type(val).__name__}"
            raise TypeError(msg)
        validated[key.strip()] = val
    return validated


def load_pyarrow_schemas(schema_source: str, *, schema_key: str | None = None) -> dict[str, pa.Schema]:
    """Load one or more keyed ``pa.Schema`` definitions from a Python module or file spec.

    :param schema_source: module path or Python file path (with ``:ATTR`` suffix if needed)
    :type schema_source: str
    :param schema_key: optional single key filter within the loaded schema mapping
    :type schema_key: str | None
    :return: mapping of unqualified table names to PyArrow schemas
    :rtype: dict[str, pa.Schema]
    :raises ValueError: if ``schema_source`` defines a single schema or no schema mapping
    """
    target, attr_name = split_module_attr_spec(schema_source)
    target_path = Path(target)
    if attr_name is None and target_path.suffix.lower() == ".json":
        msg = f"JSON Schema file {target} defines a single schema without table keys; pass --table '<namespace>.<table>' instead of --namespace"
        raise ValueError(msg)

    if attr_name is not None:
        resolved_target, resolved_attr, attr_val = load_module_attr(schema_source, attr_name, require_present=True)
        return _select_schemas_from_object(attr_val, f"{resolved_target}:{resolved_attr}", schema_key=schema_key)

    module = load_python_module(target)
    for candidate in ("OUTPUT_SCHEMAS", "SCHEMAS"):
        if hasattr(module, candidate):
            return _select_schemas_from_object(
                getattr(module, candidate),
                f"{target}:{candidate}",
                schema_key=schema_key,
            )

    if hasattr(module, "SCHEMA"):
        msg = f"Module {target!r} defines single 'SCHEMA' without table keys; pass --table '<namespace>.<table>' instead of --namespace"
        raise ValueError(msg)

    msg = f"Module {target!r} defines neither 'OUTPUT_SCHEMAS' nor 'SCHEMAS'"
    raise ValueError(msg)


def _log_report(report: SchemaDefinitionsReport) -> None:
    """Emit a summary log line for a planned or committed table report.

    :param report: table definition sync report
    :type report: SchemaDefinitionsReport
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

    :param settings: parsed CLI or programmatic settings
    :type settings: PolarisSchemaDefinitionsSettings
    :return: single table report for ``--table`` or tuple of reports for ``--namespace``
    :rtype: SchemaDefinitionsReport | tuple[SchemaDefinitionsReport, ...]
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

    :param settings: parsed CLI settings
    :type settings: PolarisSchemaDefinitionsSettings
    :return: single table report or tuple of table reports
    :rtype: SchemaDefinitionsReport | tuple[SchemaDefinitionsReport, ...]
    """
    result = run_from_settings(settings)
    if isinstance(result, SchemaDefinitionsReport):
        payload = result.model_dump_json(indent=2)
    else:
        payload = REPORT_LIST_ADAPTER.dump_json(result, indent=2).decode("utf-8")
    sys.stdout.write(f"{payload}\n")
    return result


cli = CliRunner(PolarisSchemaDefinitionsSettings, apply_polaris_definitions)


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments and apply PyArrow schema definitions to a Polaris table.

    :param argv: CLI argument sequence (defaults to ``sys.argv[1:]`` when ``None``)
    :type argv: Sequence[str] | None
    :return: exit code ``0`` on completion
    :rtype: int
    """
    cli_args = list(argv) if argv is not None else None
    cli.run(cli_args=cli_args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
