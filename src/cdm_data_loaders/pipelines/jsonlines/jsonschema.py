"""Load JSONL records validated against an external JSON Schema registry.

The module selected by ``entity_schemas`` defines ``ENTITY_SCHEMAS``:
a mapping of table names to JSON Schema dictionaries, each declaring ``$schema``.
Each validated JSON Schema is dereferenced and converted to a ``pyarrow.Schema``
via ``JSONSchemaToPyArrow``. Files are read from one input subdirectory per
table. Valid records are coerced to the target ``pyarrow.Schema`` and buffered
into ``pyarrow.Table`` pages via ``DictBuffer``; parsing and validation
failures go to ``_rejected`` with ``table_name``, ``source_file``, ``line_no``,
``raw_record``, and ``error_detail``. Format checks are enabled.
"""

import json
from typing import Any

from dlt.common.pipeline import LoadInfo
from dlt.extract.resource import DltResource
from jsonschema import FormatChecker

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.pipelines.jsonlines.base import (
    build_entity_resource as build_shared_entity_resource,
)
from cdm_data_loaders.pipelines.jsonlines.base import run_registry_ingest
from cdm_data_loaders.pipelines.jsonlines.settings import (
    JSONSCHEMA_PIPELINE_NAME,
    JsonlJsonschemaIngestSettings,
)
from cdm_data_loaders.readers.jsonl import ParseErrorResolver
from cdm_data_loaders.validation.jsonschema.models import RefCheckedSchema


def _make_resolve_error(schema: RefCheckedSchema) -> ParseErrorResolver:
    """Build the per-record JSON Schema validation closure.

    :param RefCheckedSchema schema: Validated, reference-checked JSON Schema wrapper.
    :return ParseErrorResolver: Error-resolver callable returning ``None`` or a JSON error string.
    """
    validator = schema.build_validator(format_checker=FormatChecker())

    def _validate(record: dict[str, Any]) -> str | None:
        errors = sorted(validator.iter_errors(record), key=str)
        if errors:
            return json.dumps([error.message for error in errors])
        return None

    return _validate


def build_entity_resource(
    table_name: str,
    schema: RefCheckedSchema,
    settings: JsonlJsonschemaIngestSettings,
) -> DltResource:
    """Read plain or gzip JSONL files for one entity and route validated pages.

    :param str table_name: Table name.
    :param RefCheckedSchema schema: Validated, reference-checked JSON Schema for the table.
    :param JsonlJsonschemaIngestSettings settings: Pipeline configuration.
    :return DltResource: Resource yielding validated and rejected records for this entity.
    """
    return build_shared_entity_resource(
        table_name,
        settings,
        resolve_error=_make_resolve_error(schema),
    )


def run_jsonlines_pipeline(settings: JsonlJsonschemaIngestSettings) -> LoadInfo | None:
    """Load requested tables using the validated registry and precomputed PyArrow schemas.

    :param JsonlJsonschemaIngestSettings settings: pipeline configuration
    :return LoadInfo | None: load information for the pipeline
    """
    return run_registry_ingest(
        settings,
        registry=settings.schema_registry.registry,
        build_resource=build_entity_resource,
        pipeline_name=JSONSCHEMA_PIPELINE_NAME,
    )


cli = CliRunner(JsonlJsonschemaIngestSettings, run_jsonlines_pipeline)


if __name__ == "__main__":
    cli()
