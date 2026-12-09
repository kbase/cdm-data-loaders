"""Specification tests for the XSV schema converter, reader, and ingestion pipeline."""

import json
import shutil
from collections.abc import Callable
from operator import itemgetter
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from _pytest.mark.structures import ParameterSet
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.sources.filesystem import filesystem

import cdm_data_loaders.pipelines.xsv.pipeline as xsv_pipeline_module
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import convert_xsv_schema_to_pyarrow
from cdm_data_loaders.core.fields import REJECTED_TABLE_NAME
from cdm_data_loaders.core.xsv_staging import XsvWorkPaths
from cdm_data_loaders.pipelines.xsv.exceptions import (
    XSV_SCHEMA_ERRORS,
    XsvSchemaError,
)
from cdm_data_loaders.pipelines.xsv.pipeline import _process_xsv_file, run_xsv_pipeline
from cdm_data_loaders.pipelines.xsv.settings import (
    PIPELINE_NAME,
    XsvIngestSettings,
)
from cdm_data_loaders.utils.json_utils import json_default_scalar
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from specs._loader.converter_spec import Case, ErrorCase, Run, load_cases, load_error_cases
from tests.helpers.cli_assertions import make_cts_settings, register_temp_module
from tests.helpers.paths_and_constants import PIPELINE_SPECS_DIR
from tests.helpers.pyarrow_spec import (
    assert_duckdb_rejected_rows_match,
    assert_pipeline_spec_batches,
    assert_schema_matches_expected,
    load_json_records,
)
from tests.helpers.table_readers import (
    assert_duckdb_table_counts,
    run_with_duckdb_pipeline,
)

XSV_DATA_DIR = (PIPELINE_SPECS_DIR / "xsv").resolve()
CASES: list[Case] = load_cases(XSV_DATA_DIR / "spec")
ERROR_CASES: list[ErrorCase] = load_error_cases(XSV_DATA_DIR / "spec" / "errors" / "manifest.yaml")
ERRORS_BY_CODE: dict[str, type[XsvSchemaError]] = {cls.code: cls for cls in XSV_SCHEMA_ERRORS}

RUN_PARAMS: list[ParameterSet] = [
    pytest.param(case, run, id=f"{case.suite}-{case.name}-{run.id}") for case in CASES for run in case.runs
]
ERROR_PARAMS: list[ParameterSet] = [pytest.param(err, id=f"{err.code}-{err.file.stem}") for err in ERROR_CASES]


def _stage_run_settings(
    tmp_path: Path,
    dlt_destination_config: str,
    case: Case,
    run: Run,
) -> tuple[XsvIngestSettings, str]:
    """Copy a spec run's data files into ``input_dir`` and build ``XsvIngestSettings`` and ``primary_table``."""
    input_dir = tmp_path / "input"
    input_dir.mkdir(parents=True, exist_ok=True)
    run_params = dict(run.params)
    entity_type = run_params.pop("entity_type", None)

    if run.data.is_dir():
        shutil.copytree(run.data, input_dir, dirs_exist_ok=True)
        default_glob = "*"
    else:
        shutil.copy2(run.data, input_dir / run.data.name)
        default_glob = run.data.name

    defaults: dict[str, Any] = {
        "dataset_name": "xsv_spec_dataset",
        "file_glob": default_glob,
        "input_dir": str(input_dir),
        "loader_file_format": "parquet",
        "use_destination": dlt_destination_config,
    }
    if "entity_schemas" not in run_params:
        defaults["schema_file"] = str(case.schema)
        defaults["table_name"] = "spec_table"
    defaults.update(run_params)
    settings = make_cts_settings(XsvIngestSettings, tmp_path, **defaults)
    primary_table = str(entity_type) if entity_type is not None else str(settings.table_name)
    return settings, primary_table


@pytest.mark.parametrize(("case", "run"), RUN_PARAMS)
def test_convert_xsv_schema_to_pyarrow_pass_cases(case: Case, run: Run) -> None:
    """``convert_xsv_schema_to_pyarrow`` produces the expected PyArrow schema."""
    validated = ValidatedXsvSchema.from_file(case.schema)
    pa_schema = convert_xsv_schema_to_pyarrow(validated)
    assert_schema_matches_expected(pa_schema, case.expected_schema, run.schema_attr)


def _assert_jsonl_process_xsv_output(
    file_items: list[FileItemDict],
    settings: XsvIngestSettings,
    work_paths: XsvWorkPaths,
    run: Run,
    primary_table: str,
) -> None:
    """Assert ``_process_xsv_file`` yields ``list[dict[str, Any]]`` batches matching ``run`` in ``jsonl`` mode.

    :param file_items: Sorted input file items to process.
    :type file_items: list[FileItemDict]
    :param settings: Configured ``XsvIngestSettings`` with ``use_pyarrow=False``.
    :type settings: XsvIngestSettings
    :param work_paths: Shared ``qsv`` scratch paths.
    :type work_paths: XsvWorkPaths
    :param run: Converter/pipeline run specification.
    :type run: Run
    :param primary_table: Primary target table name.
    :type primary_table: str
    """
    rows_by_table: dict[str, list[dict[str, Any]]] = {}
    for item in file_items:
        for yielded in _process_xsv_file(item, settings, work_paths):
            assert isinstance(yielded.data, list)
            rows_by_table.setdefault(yielded.meta.table_name, []).extend(yielded.data)

    actual_rows = rows_by_table.get(primary_table, [])
    assert json.loads(json.dumps(actual_rows, default=json_default_scalar)) == load_json_records(run.expected_json)

    rejected_rows = rows_by_table.get(REJECTED_TABLE_NAME, [])
    if run.expected_rejected is None:
        assert rejected_rows == []
    else:
        assert rejected_rows == load_json_records(run.expected_rejected)


@pytest.mark.usefixtures("qsv_cmd")
@pytest.mark.parametrize(("case", "run"), RUN_PARAMS)
def test_process_xsv_file_pass_cases(
    case: Case,
    run: Run,
    tmp_path: Path,
    dlt_destination_config: str,
    qsv_cmd: str,
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """``_process_xsv_file`` cleans, validates, and yields PyArrow tables matching ``expected_table`` and JSON."""
    settings, primary_table = _stage_run_settings(tmp_path, dlt_destination_config, case, run)

    if settings.is_multi_table:
        batches_by_table: dict[str, list[pa.Table]] = {}
        for table_name in sorted(settings.table_configs):
            table_config = settings.table_configs[table_name]
            table_work_paths = XsvWorkPaths.create(
                qsv_cmd=qsv_cmd,
                validated_schema=table_config.validated_schema,
                work_dir=tmp_path / "work" / table_name,
            )
            file_items = sorted(
                filesystem(bucket_url=str(settings.input_dir), file_glob=f"{table_name}/{settings.file_glob}"),
                key=itemgetter("relative_path"),
            )
            for item in file_items:
                for yielded in _process_xsv_file(item, settings, table_work_paths, table_config):
                    assert isinstance(yielded.data, pa.Table)
                    batches_by_table.setdefault(yielded.meta.table_name, []).append(yielded.data)
    else:
        work_paths = work_paths_factory(settings)
        file_items = sorted(
            filesystem(bucket_url=str(settings.input_dir), file_glob=settings.file_glob),
            key=itemgetter("relative_path"),
        )
        if not settings.use_pyarrow:
            _assert_jsonl_process_xsv_output(file_items, settings, work_paths, run, primary_table)
            return
        batches_by_table = {}
        for item in file_items:
            for yielded in _process_xsv_file(item, settings, work_paths):
                assert isinstance(yielded.data, pa.Table)
                batches_by_table.setdefault(yielded.meta.table_name, []).append(yielded.data)

    assert_pipeline_spec_batches(batches_by_table, primary_table, run)


@pytest.mark.usefixtures("qsv_cmd")
@pytest.mark.parametrize(("case", "run"), RUN_PARAMS)
def test_run_xsv_pipeline_end_to_end_pass_cases(
    case: Case,
    run: Run,
    tmp_path: Path,
    dlt_destination_config: str,
) -> None:
    """``run_xsv_pipeline`` loads all expected target, extra, and ``_rejected`` rows into DuckDB."""
    settings, primary_table = _stage_run_settings(tmp_path, dlt_destination_config, case, run)
    expected_rows = load_json_records(run.expected_json)

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        lambda: run_xsv_pipeline(settings),
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name=settings.dataset_name,
        pipeline_name_prefix=f"xsv_spec_{case.name}_{run.id}",
    )

    if expected_rows:
        assert_duckdb_table_counts(load_info.pipeline, {primary_table: len(expected_rows)})
        if not settings.use_pyarrow:
            duckdb_cols = set(load_info.pipeline.default_schema.tables[primary_table]["columns"])
            assert set(expected_rows[0]).issubset(duckdb_cols)
    else:
        assert primary_table not in load_info.pipeline.default_schema.tables

    if settings.is_multi_table and "missing_entity" in settings.table_configs:
        assert "missing_entity" not in load_info.pipeline.default_schema.tables

    for extra_table_name, extra_json_path in run.extra_expected_json.items():
        expected_extra = load_json_records(extra_json_path)
        assert_duckdb_table_counts(load_info.pipeline, {extra_table_name: len(expected_extra)})

    assert_duckdb_rejected_rows_match(load_info.pipeline, run.expected_rejected)


@pytest.mark.parametrize("err", ERROR_PARAMS)
def test_xsv_schema_errors_fail_error_manifest(
    err: ErrorCase,
    tmp_path: Path,
    dlt_destination_config: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each error fixture raises the ``XsvSchemaError`` subclass for its code when initializing settings."""
    input_dir = tmp_path / "input"
    input_dir.mkdir(parents=True, exist_ok=True)
    if err.params.get("raw_registry") or "entity_key" in err.params:
        loaded_json = json.loads(err.file.read_text(encoding="utf-8"))
        entity_schemas = loaded_json if err.params.get("raw_registry") else {str(err.params["entity_key"]): loaded_json}
        mod_name = register_temp_module(
            monkeypatch,
            f"_xsv_err_{err.code}_{err.file.stem}",
            ENTITY_SCHEMAS=entity_schemas,
        )
        settings_kwargs: dict[str, Any] = {"entity_schemas": mod_name}
    else:
        settings_kwargs = {
            "file_glob": "*.csv",
            "schema_file": str(err.file),
            "table_name": "my_table",
        }
    with pytest.raises(ERRORS_BY_CODE[err.code], match=err.match):
        make_cts_settings(
            XsvIngestSettings,
            tmp_path,
            dataset_name="xsv_error_dataset",
            input_dir=str(input_dir),
            use_destination=dlt_destination_config,
            **settings_kwargs,
        )
