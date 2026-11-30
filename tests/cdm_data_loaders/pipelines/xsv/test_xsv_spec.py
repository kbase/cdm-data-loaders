"""Specification tests for the XSV schema converter, reader, and ingestion pipeline."""

import datetime as dt
import json
import shutil
import sys
from collections.abc import Callable
from decimal import Decimal
from operator import itemgetter
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _pytest.mark.structures import ParameterSet
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.sources.filesystem import filesystem

import cdm_data_loaders.pipelines.xsv.pipeline as xsv_pipeline_module
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import convert_xsv_schema_to_pyarrow
from cdm_data_loaders.core.buffer import REJECTED_PYARROW_SCHEMA
from cdm_data_loaders.core.fields import REJECTED_TABLE_NAME
from cdm_data_loaders.pipelines.xsv.exceptions import (
    XSV_SCHEMA_ERRORS,
    XsvSchemaError,
)
from cdm_data_loaders.pipelines.xsv.pipeline import XsvWorkPaths, _process_xsv_file, run_xsv_pipeline
from cdm_data_loaders.pipelines.xsv.settings import (
    PIPELINE_NAME,
    XsvIngestSettings,
)
from cdm_data_loaders.validation.jsonschema.models import validate_xsv_jsonschema
from specs._loader.converter_spec import Case, ErrorCase, Run, load_cases, load_error_cases
from tests.helpers.cli_assertions import make_cts_settings, register_temp_module
from tests.helpers.paths_and_constants import PIPELINE_SPECS_DIR
from tests.helpers.pyarrow_spec import (
    assert_schema_matches_expected,
    load_expected_table,
    load_fixture_attr,
    load_json_records,
    load_module,
)
from tests.helpers.table_readers import (
    assert_duckdb_table_counts,
    fetch_all_duckdb,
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


def _normalize_pylist_for_json(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert Arrow Python values (``date``, ``datetime``, ``Decimal``) to JSON representations."""
    normalized: list[dict[str, Any]] = []
    for row in rows:
        out_row: dict[str, Any] = {}
        for key, val in row.items():
            if isinstance(val, dt.date | dt.datetime):
                out_row[key] = val.isoformat()
            elif isinstance(val, Decimal):
                out_row[key] = str(val)
            else:
                out_row[key] = val
        normalized.append(out_row)
    return normalized


def _load_expected_tables(py_file: Path, attr: str) -> dict[str, pa.Table]:
    """Import ``py_file`` with sibling ``expected_schema.py`` bound and return ``attr``."""
    previous_schema_mod = sys.modules.get("expected_schema")
    schema_sibling = py_file.parent / "expected_schema.py"
    if py_file.stem != "expected_schema" and schema_sibling.is_file():
        sys.modules["expected_schema"] = load_module(schema_sibling)
    try:
        return load_fixture_attr(py_file, attr, dict)
    finally:
        if previous_schema_mod is None:
            sys.modules.pop("expected_schema", None)
        else:
            sys.modules["expected_schema"] = previous_schema_mod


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
    validated = validate_xsv_jsonschema(case.schema)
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
    assert _normalize_pylist_for_json(actual_rows) == load_json_records(run.expected_json)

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

    expected_table: pa.Table = load_expected_table(run.expected_table, run.table_attr)
    target_batches = batches_by_table.get(primary_table, [])
    actual_table = (
        pa.concat_tables(target_batches) if target_batches else pa.Table.from_pylist([], schema=expected_table.schema)
    )
    assert actual_table.schema.equals(expected_table.schema, check_metadata=True)
    assert actual_table.equals(expected_table, check_metadata=True)
    assert _normalize_pylist_for_json(actual_table.to_pylist()) == load_json_records(run.expected_json)

    sink = pa.BufferOutputStream()
    pq.write_table(actual_table, sink)
    assert pq.read_table(pa.BufferReader(sink.getvalue())).equals(expected_table)

    expected_extra_tables = (
        _load_expected_tables(run.expected_table, "EXPECTED_TABLES") if run.extra_expected_json else {}
    )
    for extra_table_name, extra_json_path in run.extra_expected_json.items():
        extra_batches = batches_by_table.get(extra_table_name, [])
        assert extra_batches, f"Expected batches for extra table {extra_table_name!r}"
        extra_table = pa.concat_tables(extra_batches)
        if extra_table_name in expected_extra_tables:
            expected_extra_table = expected_extra_tables[extra_table_name]
            assert extra_table.schema.equals(expected_extra_table.schema, check_metadata=True)
            assert extra_table.equals(expected_extra_table, check_metadata=True)
        assert _normalize_pylist_for_json(extra_table.to_pylist()) == load_json_records(extra_json_path)

    rejected_batches = batches_by_table.get(REJECTED_TABLE_NAME, [])
    if run.expected_rejected is None:
        assert rejected_batches == []
    else:
        assert rejected_batches
        rejected_table = pa.concat_tables(rejected_batches)
        assert rejected_table.schema.equals(REJECTED_PYARROW_SCHEMA)
        assert rejected_table.to_pylist() == load_json_records(run.expected_rejected)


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

    if run.expected_rejected is None:
        assert REJECTED_TABLE_NAME not in load_info.pipeline.default_schema.tables
    else:
        expected_rejected = load_json_records(run.expected_rejected)
        rejected_rows = fetch_all_duckdb(
            load_info.pipeline,
            "SELECT table_name, source_file, line_no, raw_record, error_detail FROM _rejected ORDER BY source_file, error_detail",
        )
        actual_rejected = [
            {
                "table_name": r[0],
                "source_file": r[1],
                "line_no": r[2],
                "raw_record": r[3],
                "error_detail": r[4],
            }
            for r in rejected_rows
        ]
        assert actual_rejected == sorted(
            expected_rejected,
            key=lambda item: (item["source_file"], item["error_detail"]),
        )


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
