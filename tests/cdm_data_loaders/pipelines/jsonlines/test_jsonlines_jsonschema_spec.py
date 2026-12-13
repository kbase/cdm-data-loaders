"""Specification tests for the JSONLines (JSON Schema) reader, settings, and ingestion pipeline."""

import json
import shutil
from operator import itemgetter
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pytest
from _pytest.mark.structures import ParameterSet
from dlt.sources.filesystem import filesystem

import cdm_data_loaders.pipelines.jsonlines.base as jsonl_base_module
from cdm_data_loaders.core.buffer import REJECTED_PYARROW_SCHEMA
from cdm_data_loaders.core.preprocessors import FilePreprocessError
from cdm_data_loaders.pipelines.jsonlines.exceptions import (
    JSONLINES_JSONSCHEMA_ERRORS,
    JsonlJsonschemaError,
)
from cdm_data_loaders.pipelines.jsonlines.jsonschema import (
    _make_resolve_error,
    run_jsonlines_pipeline,
)
from cdm_data_loaders.pipelines.jsonlines.routing import make_page_router
from cdm_data_loaders.pipelines.jsonlines.settings import (
    JSONSCHEMA_PIPELINE_NAME,
    JsonlJsonschemaIngestSettings,
)
from cdm_data_loaders.readers.jsonl import stream_jsonl_lines
from specs._loader.converter_spec import Case, ErrorCase, Run, load_cases, load_error_cases
from tests.helpers.cli_assertions import make_cts_settings, register_temp_module
from tests.helpers.paths_and_constants import PIPELINE_SPECS_DIR
from tests.helpers.pyarrow_spec import (
    assert_duckdb_rejected_rows_match,
    assert_pipeline_spec_batches,
    assert_schema_matches_expected,
    load_expected_module_attr,
    load_json_records,
)
from tests.helpers.table_readers import (
    assert_duckdb_table_counts,
    run_with_duckdb_pipeline,
)

JSONL_SPEC_DIR: Final = (PIPELINE_SPECS_DIR / "jsonlines_jsonschema").resolve()
CASES: Final[list[Case]] = load_cases(JSONL_SPEC_DIR / "spec")
ERROR_CASES: Final[list[ErrorCase]] = load_error_cases(JSONL_SPEC_DIR / "spec" / "errors" / "manifest.yaml")
ERRORS_BY_CODE: Final[dict[str, type[JsonlJsonschemaError]]] = {cls.code: cls for cls in JSONLINES_JSONSCHEMA_ERRORS}

RUN_PARAMS: Final[list[ParameterSet]] = [
    pytest.param(case, run, id=f"{case.suite}-{case.name}-{run.id}") for case in CASES for run in case.runs
]
ERROR_PARAMS: Final[list[ParameterSet]] = [pytest.param(err, id=f"{err.code}-{err.file.stem}") for err in ERROR_CASES]


def _stage_run_settings(
    tmp_path: Path,
    dlt_destination_config: str,
    monkeypatch: pytest.MonkeyPatch,
    case: Case,
    run: Run,
) -> JsonlJsonschemaIngestSettings:
    """Copy a spec run's JSONL data files into ``input_dir`` and build ``JsonlJsonschemaIngestSettings``."""
    input_dir = tmp_path / "input"
    input_dir.mkdir(parents=True, exist_ok=True)

    run_params = dict(run.params)
    entity_type: str = run_params.pop("entity_type")
    extra_entities: dict[str, str] = run_params.pop("extra_entities", {})

    if run.data.is_dir():
        shutil.copytree(run.data, input_dir, dirs_exist_ok=True)
    else:
        entity_dir = input_dir / entity_type
        entity_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(run.data, entity_dir / run.data.name)

    if "entity_schemas" not in run_params:
        schemas_dict: dict[str, Any] = {
            entity_type: json.loads(case.schema.read_text(encoding="utf-8")),
        }
        for extra_table, extra_schema_rel in extra_entities.items():
            extra_schema_path = (case.directory / extra_schema_rel).resolve()
            schemas_dict[extra_table] = json.loads(extra_schema_path.read_text(encoding="utf-8"))
        mod_name = f"_jsonl_spec_schemas_{case.name}_{run.id}"
        run_params["entity_schemas"] = register_temp_module(monkeypatch, name=mod_name, ENTITY_SCHEMAS=schemas_dict)

    defaults: dict[str, Any] = {
        "dataset_name": "jsonl_spec_dataset",
        "input_dir": str(input_dir),
        "loader_file_format": "parquet",
        "use_destination": dlt_destination_config,
        **run_params,
    }
    return make_cts_settings(JsonlJsonschemaIngestSettings, tmp_path, **defaults)


@pytest.mark.parametrize(("case", "run"), RUN_PARAMS)
def test_jsonl_jsonschema_settings_schema_resolution_pass_cases(
    case: Case,
    run: Run,
    tmp_path: Path,
    dlt_destination_config: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``JsonlJsonschemaIngestSettings`` resolves the expected PyArrow schema(s) in ``schema_map``."""
    settings = _stage_run_settings(tmp_path, dlt_destination_config, monkeypatch, case, run)
    assert settings.schema_map is not None

    if run.extra_expected_json:
        expected_schemas: dict[str, pa.Schema] = load_expected_module_attr(
            case.expected_schema,
            "EXPECTED_SCHEMAS",
            dict,
        )
        for table_name, expected_pa_schema in expected_schemas.items():
            actual_pa_schema = settings.schema_map.registry.get(table_name)
            assert actual_pa_schema is not None
            assert actual_pa_schema.equals(expected_pa_schema, check_metadata=True)
    else:
        entity_type = run.params["entity_type"]
        actual_pa_schema = settings.schema_map.registry.get(entity_type)
        assert actual_pa_schema is not None
        assert_schema_matches_expected(actual_pa_schema, case.expected_schema, run.schema_attr)


def _collect_routed_jsonl_batches(settings: JsonlJsonschemaIngestSettings) -> dict[str, list[pa.Table]]:
    """Run file pre-processors, JSONL line streaming, and page routing across all configured entity tables."""
    batches_by_table: dict[str, list[pa.Table]] = {}
    for table_name in sorted(settings.schema_registry.registry):
        validated_schema = settings.schema_registry.registry[table_name]
        router = make_page_router(
            table_name,
            settings.buffer_size,
            _make_resolve_error(validated_schema),
            table_transform=settings.get_table_transform(table_name),
            schema_map=settings.schema_map,
        )
        file_items = sorted(
            filesystem(bucket_url=str(settings.input_dir), file_glob=f"{table_name}/{settings.file_glob}"),
            key=itemgetter("relative_path"),
        )
        preprocessors = settings.get_file_preprocessors(table_name)
        valid_items = []
        for item in file_items:
            curr_item = item
            failed = False
            for preprocess_fn in preprocessors:
                try:
                    curr_item = preprocess_fn(curr_item)
                except FilePreprocessError as exc:
                    rejected_row = {
                        "table_name": table_name,
                        "source_file": item["relative_path"],
                        "line_no": None,
                        "raw_record": None,
                        "error_detail": str(exc),
                    }
                    rejected_pa = pa.Table.from_pylist([rejected_row], schema=REJECTED_PYARROW_SCHEMA)
                    for routed in router(rejected_pa):
                        batches_by_table.setdefault(routed.meta.table_name, []).append(routed.data)
                    failed = True
                    break
            if not failed and curr_item is not None:
                valid_items.append(curr_item)

        for page in stream_jsonl_lines(iter(valid_items), settings.buffer_size):
            for routed in router(page):
                assert isinstance(routed.data, pa.Table)
                batches_by_table.setdefault(routed.meta.table_name, []).append(routed.data)
    return batches_by_table


@pytest.mark.parametrize(("case", "run"), RUN_PARAMS)
def test_stream_and_route_jsonl_pass_cases(
    case: Case,
    run: Run,
    tmp_path: Path,
    dlt_destination_config: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Streaming, pre-processing, and routing JSONL records yields PyArrow tables matching ``expected_table`` and JSON."""
    settings = _stage_run_settings(tmp_path, dlt_destination_config, monkeypatch, case, run)
    batches_by_table = _collect_routed_jsonl_batches(settings)
    entity_type = run.params["entity_type"]
    assert_pipeline_spec_batches(batches_by_table, entity_type, run)


@pytest.mark.parametrize(("case", "run"), RUN_PARAMS)
def test_run_jsonlines_pipeline_end_to_end_pass_cases(
    case: Case,
    run: Run,
    tmp_path: Path,
    dlt_destination_config: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``run_jsonlines_pipeline`` loads all expected entity, transformed, and ``_rejected`` rows into DuckDB."""
    settings = _stage_run_settings(tmp_path, dlt_destination_config, monkeypatch, case, run)

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        jsonl_base_module,
        lambda: run_jsonlines_pipeline(settings),
        expected_pipeline_name=JSONSCHEMA_PIPELINE_NAME,
        expected_dataset_name=settings.dataset_name,
        pipeline_name_prefix=f"jsonl_spec_{case.name}_{run.id}",
    )

    entity_type = run.params["entity_type"]
    expected_rows = load_json_records(run.expected_json)
    if expected_rows:
        assert_duckdb_table_counts(load_info.pipeline, {entity_type: len(expected_rows)})
    else:
        assert entity_type not in load_info.pipeline.default_schema.tables

    for extra_table_name, extra_json_path in run.extra_expected_json.items():
        expected_extra = load_json_records(extra_json_path)
        assert_duckdb_table_counts(load_info.pipeline, {extra_table_name: len(expected_extra)})

    if "missing_entity" in settings.schema_registry.registry:
        assert "missing_entity" not in load_info.pipeline.default_schema.tables

    assert_duckdb_rejected_rows_match(load_info.pipeline, run.expected_rejected)


@pytest.mark.parametrize("err", ERROR_PARAMS)
def test_jsonl_jsonschema_errors_fail_error_manifest(
    err: ErrorCase,
    tmp_path: Path,
    dlt_destination_config: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each error fixture raises the expected ``JsonlJsonschemaError`` subclass when initializing settings."""
    input_dir = tmp_path / "input"
    input_dir.mkdir(parents=True, exist_ok=True)

    loaded_json = json.loads(err.file.read_text(encoding="utf-8"))
    if err.params.get("raw_registry"):
        entity_schemas = loaded_json
    else:
        entity_key = err.params.get("entity_key", "items")
        entity_schemas = {entity_key: loaded_json}

    mod_name = register_temp_module(
        monkeypatch,
        name=f"_jsonl_err_{err.code}_{err.file.stem}",
        ENTITY_SCHEMAS=entity_schemas,
    )
    with pytest.raises(ERRORS_BY_CODE[err.code], match=err.match):
        make_cts_settings(
            JsonlJsonschemaIngestSettings,
            tmp_path,
            dataset_name="jsonl_error_dataset",
            entity_schemas=mod_name,
            input_dir=str(input_dir),
            use_destination=dlt_destination_config,
        )
