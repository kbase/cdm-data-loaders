"""Tests for _process_xsv_file, run_xsv_pipeline, and cli wiring.

These tests drive the real qsv binary (see the `qsv_cmd` fixture in conftest.py); tests are
skipped when qsv is not available on PATH or via the QSV_BIN env var.
"""

import gzip
import json
import sys
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pytest
import yaml
from dlt.sources.filesystem import filesystem

import cdm_data_loaders.core.xsv_staging as xsv_staging_module
import cdm_data_loaders.pipelines.xsv.pipeline as xsv_pipeline_module
from cdm_data_loaders.core.buffer import REJECTED_PYARROW_SCHEMA
from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import REJECTED_TABLE_NAME
from cdm_data_loaders.core.file_items import as_file_item
from cdm_data_loaders.core.xsv_staging import (
    XsvWorkPaths,
    stage_and_validate_local_xsv,
    stage_and_validate_xsv_item,
)
from cdm_data_loaders.pipelines.xsv.pipeline import (
    _process_xsv_file,
    cli,
    run_xsv_pipeline,
)
from cdm_data_loaders.pipelines.xsv.settings import PIPELINE_NAME, XsvIngestSettings
from cdm_data_loaders.validation.jsonschema.metaschema import CUSTOM_META_SCHEMA_URI
from cdm_data_loaders.validation.jsonschema.xsv.models import CleanerValidatorArgs
from cdm_data_loaders.validation.jsonschema.xsv.qsv import clean_validate_file
from tests.helpers.cli_assertions import register_temp_module, settings_to_argv
from tests.helpers.fixtures_xsv import VALID_SCHEMA_URI
from tests.helpers.fs_backends import FsBackend
from tests.helpers.table_readers import (
    fetch_all_duckdb,
    run_with_duckdb_pipeline,
)

SIMPLE_SCHEMA: Final[dict[str, Any]] = {
    "$schema": VALID_SCHEMA_URI,
    "required": ["number", "name"],
    "properties": {"number": {"type": "integer"}, "name": {"type": "string"}},
    "x-xsv-config": {"x-headers": ["number", "name"], "x-delimiter": ",", "x-has-header-line": True},
}


"""_process_xsv_file"""


def test_process_xsv_file_pass_routes_valid_rows_to_table(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """A clean, valid file is loaded, with every row cast to its declared schema types."""
    settings = settings_factory(SIMPLE_SCHEMA, {"data.csv": "number,name\n1,alice\n2,bob\n"})
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "data.csv"), settings, work_paths))

    assert len(results) == 1
    assert results[0].meta.table_name == "my_table"
    assert isinstance(results[0].data, pa.Table)
    assert results[0].data.to_pylist() == [
        {"number": 1, "name": "alice"},
        {"number": 2, "name": "bob"},
    ]


def test_process_xsv_file_pass_replaces_configured_null_placeholder(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """A configured null_regex placeholder is replaced with None in the loaded rows."""
    schema = {**SIMPLE_SCHEMA, "properties": {"number": {"type": "integer"}, "name": {"type": ["string", "null"]}}}
    schema["x-xsv-config"] = {**schema["x-xsv-config"], "x-null-regex": "^NA$"}
    settings = settings_factory(schema, {"data.csv": "number,name\n1,NA\n2,bob\n"})
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "data.csv"), settings, work_paths))

    assert isinstance(results[0].data, pa.Table)
    assert results[0].data.to_pylist() == [{"number": 1, "name": None}, {"number": 2, "name": "bob"}]


def test_process_xsv_file_pass_routes_total_failure_to_rejected_table(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """A file where every row is ragged (wrong column count) yields no valid rows and one rejected row."""
    settings = settings_factory(SIMPLE_SCHEMA, {"bad.csv": "number,name\n1\n2,bob,extra\n"})
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "bad.csv"), settings, work_paths))

    table_names = [result.meta.table_name for result in results]
    assert table_names == [REJECTED_TABLE_NAME]
    assert isinstance(results[0].data, pa.Table)
    assert results[0].data.schema == REJECTED_PYARROW_SCHEMA
    (rejected,) = results[0].data.to_pylist()
    assert rejected["table_name"] == "my_table"
    assert rejected["source_file"] == "bad.csv"
    assert rejected["line_no"] is None
    assert rejected["raw_record"] is None
    assert rejected["error_detail"]


@pytest.mark.parametrize("relative_path", ["data.csv", "sub/dir/data.csv"])
def test_process_xsv_file_pass_file_item_any_backend(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    fs_backend: FsBackend,
    relative_path: str,
) -> None:
    """A file item on any backend is validated and loaded; remote files are downloaded, then deleted."""
    settings = settings_factory(SIMPLE_SCHEMA, {})
    work_paths = work_paths_factory(settings)
    fs_backend.put(relative_path, b"number,name\n1,alice\n2,bob\n")

    results = list(_process_xsv_file(fs_backend.file_item(relative_path), settings, work_paths))

    assert len(results) == 1
    assert results[0].meta.table_name == "my_table"
    assert isinstance(results[0].data, pa.Table)
    assert results[0].data.to_pylist() == [
        {"number": 1, "name": "alice"},
        {"number": 2, "name": "bob"},
    ]
    assert [path for path in work_paths.download_dir.rglob("*") if path.is_file()] == []
    assert fs_backend.fs.exists(fs_backend.path(relative_path))


def test_process_xsv_file_pass_rejected_file_is_relative_path(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    fs_backend: FsBackend,
) -> None:
    """Rejected rows identify the file by its path relative to the input location, on every backend."""
    settings = settings_factory(SIMPLE_SCHEMA, {})
    work_paths = work_paths_factory(settings)
    fs_backend.put("sub/bad.csv", b"number,name\n1\n2,bob,extra\n")

    results = list(_process_xsv_file(fs_backend.file_item("sub/bad.csv"), settings, work_paths))

    assert [result.meta.table_name for result in results] == [REJECTED_TABLE_NAME]
    assert isinstance(results[0].data, pa.Table)
    assert [(row["table_name"], row["source_file"]) for row in results[0].data.to_pylist()] == [
        ("my_table", "sub/bad.csv")
    ]


def test_process_xsv_file_fail_remote_object_missing(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    remote_fs_backend: FsBackend,
) -> None:
    """A remote file deleted after listing raises FileNotFoundError when it is downloaded."""
    settings = settings_factory(SIMPLE_SCHEMA, {})
    work_paths = work_paths_factory(settings)
    remote_fs_backend.put("gone.csv", b"number,name\n1,alice\n")
    item = remote_fs_backend.file_item("gone.csv")
    remote_fs_backend.fs.rm(remote_fs_backend.path("gone.csv"))

    with pytest.raises(FileNotFoundError):
        list(_process_xsv_file(item, settings, work_paths))


def test_process_xsv_file_pass_same_stem_files_do_not_lose_rows_or_rejections(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """Files with the same stem in different subdirectories do not reuse stale scratch files or lose rows."""
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {
            "batch_1/data.csv": "number,name\n1,alice\n2,bob\n",
            "batch_2/data.csv": "number,name\n3,carol\n4,dave\n5\n",
        },
    )
    work_paths = work_paths_factory(settings)
    items = {
        item["relative_path"]: item for item in filesystem(bucket_url=str(settings.input_dir), file_glob="*/*.csv")
    }

    results_1 = list(_process_xsv_file(items["batch_1/data.csv"], settings, work_paths))
    results_2 = list(_process_xsv_file(items["batch_2/data.csv"], settings, work_paths))

    assert [(result.meta.table_name, result.data.to_pylist()) for result in results_1] == [
        ("my_table", [{"number": 1, "name": "alice"}, {"number": 2, "name": "bob"}]),
    ]
    assert [
        (result.meta.table_name, result.data.to_pylist())
        for result in results_2
        if result.meta.table_name == "my_table"
    ] == [
        ("my_table", [{"number": 3, "name": "carol"}, {"number": 4, "name": "dave"}]),
    ]
    rejected_batches = [result.data for result in results_2 if result.meta.table_name == REJECTED_TABLE_NAME]
    assert len(rejected_batches) == 1
    assert isinstance(rejected_batches[0], pa.Table)
    assert [(row["table_name"], row["source_file"]) for row in rejected_batches[0].to_pylist()] == [
        ("my_table", "batch_2/data.csv"),
    ]


def test_process_xsv_file_pass_concurrent_same_stem_files_do_not_overwrite_validated_output(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent _process_xsv_file calls for same-stem files do not overwrite each other's validated output."""
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {
            "batch_1/data.csv": "number,name\n1,alice\n2,bob\n",
            "batch_2/data.csv": "number,name\n3,carol\n4,dave\n",
        },
    )
    work_paths = work_paths_factory(settings)
    items = {
        item["relative_path"]: item for item in filesystem(bucket_url=str(settings.input_dir), file_glob="*/*.csv")
    }
    item_1 = items["batch_1/data.csv"]
    item_2 = items["batch_2/data.csv"]

    barrier = threading.Barrier(2, timeout=10)
    clean_lock = threading.Lock()

    def _synced_clean_validate_file(args: CleanerValidatorArgs) -> str | None:
        with clean_lock:
            validated_name = clean_validate_file(args)
        barrier.wait()
        return validated_name

    monkeypatch.setattr(xsv_staging_module, "clean_validate_file", _synced_clean_validate_file)

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_1 = pool.submit(lambda: list(_process_xsv_file(item_1, settings, work_paths)))
        fut_2 = pool.submit(lambda: list(_process_xsv_file(item_2, settings, work_paths)))
        results_1 = fut_1.result()
        results_2 = fut_2.result()

    rows = [
        (row["number"], row["name"])
        for result in [*results_1, *results_2]
        if result.meta.table_name == "my_table"
        for row in result.data.to_pylist()
    ]
    assert sorted(rows) == [(1, "alice"), (2, "bob"), (3, "carol"), (4, "dave")]


"""run_xsv_pipeline"""


@pytest.mark.usefixtures("qsv_cmd")
def test_run_xsv_pipeline_pass_end_to_end_via_duckdb(
    settings_factory: Callable[..., XsvIngestSettings],
    tmp_path: Path,
) -> None:
    """The pipeline discovers data files (excluding the schema file), skipping non-matching files.

    Runs against a real DuckDB destination via a patched run_pipeline.
    """
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {
            "part_1.csv": "number,name\n1,alice\n",
            "part_2.csv": "number,name\n2,bob\n",
        },
        file_glob="*.csv",
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        lambda: run_xsv_pipeline(settings),
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name="xsv_test_dataset",
        pipeline_name_prefix="test_xsv_pipeline",
    )

    rows = fetch_all_duckdb(load_info.pipeline, "SELECT number, name FROM my_table ORDER BY number")
    assert [tuple(row) for row in rows] == [(1, "alice"), (2, "bob")]


@pytest.mark.usefixtures("qsv_cmd")
def test_run_xsv_pipeline_pass_same_stem_in_subdirectories_does_not_lose_data(
    settings_factory: Callable[..., XsvIngestSettings],
    tmp_path: Path,
) -> None:
    """Files with the same stem in different subdirectories are all loaded without losing rows or rejections."""
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {
            "batch_1/data.csv": "number,name\n1,alice\n2,bob\n",
            "batch_2/data.csv": "number,name\n3,carol\n4,dave\n5\n",
            "batch_3/data.csv": "number,name\n6,eve\n7,frank\n",
        },
        file_glob="*/*.csv",
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        lambda: run_xsv_pipeline(settings),
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name="xsv_test_dataset",
        pipeline_name_prefix="test_xsv_pipeline_same_stem",
    )

    rows = fetch_all_duckdb(load_info.pipeline, "SELECT number, name FROM my_table ORDER BY number, name")
    assert [tuple(row) for row in rows] == [
        (1, "alice"),
        (2, "bob"),
        (3, "carol"),
        (4, "dave"),
        (6, "eve"),
        (7, "frank"),
    ]
    rejected_files = fetch_all_duckdb(
        load_info.pipeline,
        "SELECT table_name, source_file FROM _rejected",
    )
    assert [tuple(row) for row in rejected_files] == [("my_table", "batch_2/data.csv")]


@pytest.mark.usefixtures("qsv_cmd")
def test_run_xsv_pipeline_pass_no_matching_files_loads_nothing(
    settings_factory: Callable[..., XsvIngestSettings],
    tmp_path: Path,
) -> None:
    """When no data files are present besides the schema, no rows are extracted."""
    settings = settings_factory(SIMPLE_SCHEMA, {}, file_glob="*.csv")

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        lambda: run_xsv_pipeline(settings),
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name="xsv_test_dataset",
        pipeline_name_prefix="test_xsv_pipeline_empty",
    )
    assert "my_table" not in load_info.pipeline.default_schema.tables


"""cli"""


def test_cli_pass_calls_run_cli_with_settings_class_and_pipeline_fn() -> None:
    """Cli is a CliRunner wired to XsvIngestSettings and run_xsv_pipeline."""
    assert isinstance(cli, CliRunner)
    assert cli.settings_cls is XsvIngestSettings
    assert cli.pipeline_fn is run_xsv_pipeline


@pytest.mark.usefixtures("qsv_cmd")
def test_cli_pass_runs_end_to_end_from_command_line_arguments(
    settings_factory: Callable[..., XsvIngestSettings],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """cli() reads command-line arguments and loads rows via a real DuckDB pipeline."""
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {"data.csv": "number,name\n1,alice\n2,bob\n"},
        dataset_name="cli_dataset",
        file_glob="*.csv",
    )
    monkeypatch.setattr(sys, "argv", ["xsv", *settings_to_argv(settings)])

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        cli.run,
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name="cli_dataset",
        pipeline_name_prefix="test_xsv_cli_pipeline",
    )

    ((row_count,),) = fetch_all_duckdb(load_info.pipeline, "SELECT COUNT(*) FROM my_table")
    assert row_count == 2  # noqa: PLR2004


def test_process_xsv_file_pass_filters_and_splits_rows_with_transforms_module(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_process_xsv_file filters and splits validated CSV rows when transforms_module is configured."""
    transform = lambda row: (  # noqa: E731
        {}
        if row["number"] == 1
        else {
            "my_table": [{"number": row["number"], "name": row["name"].upper()}],
            "my_table_names": [{"name": row["name"]}],
        }
    )
    transforms_mod = register_temp_module(
        monkeypatch,
        "_test_pyarrow_transforms",
        TABLE_TRANSFORMS={"my_table": transform},
    )
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {"data.csv": "number,name\n1,alice\n2,bob\n"},
        transforms_module=transforms_mod,
    )
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "data.csv"), settings, work_paths))

    assert [(result.meta.table_name, result.data) for result in results] == [
        ("my_table", [{"number": 2, "name": "BOB"}]),
        ("my_table_names", [{"name": "bob"}]),
    ]


@pytest.mark.usefixtures("qsv_cmd")
def test_run_xsv_pipeline_pass_rejected_table_retains_null_columns(
    settings_factory: Callable[..., XsvIngestSettings],
    tmp_path: Path,
) -> None:
    """_rejected retains line_no and raw_record columns even when all rejected records have None for those fields."""
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {"bad.csv": "number,name\n1\n"},
        file_glob="*.csv",
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        lambda: run_xsv_pipeline(settings),
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name="xsv_test_dataset",
        pipeline_name_prefix="test_xsv_rejected_columns",
    )

    rejected_rows = fetch_all_duckdb(
        load_info.pipeline,
        "SELECT table_name, source_file, line_no, raw_record, error_detail FROM _rejected",
    )
    assert len(rejected_rows) == 1
    table_name, source_file, line_no, raw_record, error_detail = rejected_rows[0]
    assert table_name == "my_table"
    assert source_file == "bad.csv"
    assert line_no is None
    assert raw_record is None
    assert error_detail


def test_process_xsv_file_pass_jsonl_format_yields_lists_of_dicts(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """When loader_file_format is jsonl, _process_xsv_file yields list[dict] for both valid and _rejected pages."""
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {"mixed.csv": "number,name\n1,alice\n2,bob\n3\n"},
        loader_file_format="jsonl",
    )
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "mixed.csv"), settings, work_paths))
    by_table = {result.meta.table_name: result.data for result in results}

    assert set(by_table) == {"my_table", REJECTED_TABLE_NAME}
    assert isinstance(by_table["my_table"], list)
    assert by_table["my_table"] == [{"number": 1, "name": "alice"}, {"number": 2, "name": "bob"}]
    assert isinstance(by_table[REJECTED_TABLE_NAME], list)
    assert len(by_table[REJECTED_TABLE_NAME]) == 1
    assert by_table[REJECTED_TABLE_NAME][0]["table_name"] == "my_table"
    assert by_table[REJECTED_TABLE_NAME][0]["source_file"] == "mixed.csv"


def test_run_xsv_pipeline_pass_file_listing_skips_qsv_and_writes_listing(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_xsv_pipeline with loader_file_format='file_listing' writes file_listing.txt without invoking qsv_check."""

    def fail_qsv_check() -> str:
        msg = "qsv_check must not run during file_listing"
        raise AssertionError(msg)

    def fail_preprocess(_file_item: Any) -> Any:  # noqa: ANN401
        msg = "FILE_PREPROCESSORS must not run during file_listing"
        raise AssertionError(msg)

    def fail_transform(_row: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
        msg = "TABLE_TRANSFORMS must not run during file_listing"
        raise AssertionError(msg)

    monkeypatch.setattr(xsv_pipeline_module, "qsv_check", fail_qsv_check)
    hooks_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_file_listing_hooks",
        FILE_PREPROCESSORS=[fail_preprocess],
        TABLE_TRANSFORMS={"my_table": fail_transform},
    )
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {
            "batch_1/data.csv": "ragged,row,extra,cols\n",
            "top.csv": "not_an_int,alice\n",
            "notes.txt": "ignored\n",
        },
        file_glob="**/*.csv",
        loader_file_format="file_listing",
        use_destination="unconfigured_dest",
        preprocessors_module=hooks_mod,
        transforms_module=hooks_mod,
    )

    result = run_xsv_pipeline(settings)

    assert result is None
    assert not settings.report_path.exists()
    assert yaml.safe_load(settings.file_listing_path.read_text(encoding="utf-8")) == {
        "input_dir_files": [
            "batch_1/data.csv",
            "notes.txt",
            "schema.json",
            "top.csv",
        ],
        "matched_files": [
            "batch_1/data.csv",
            "top.csv",
        ],
    }


def test_process_xsv_file_pass_gzipped_csv(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """Valid .csv.gz files are decompressed and loaded into the target table."""
    settings = settings_factory(SIMPLE_SCHEMA, {})
    work_paths = work_paths_factory(settings)

    valid_gz = Path(settings.input_dir) / "good.csv.gz"
    valid_gz.write_bytes(gzip.compress(b"number,name\n1,alice\n2,bob\n"))
    results = list(_process_xsv_file(as_file_item(valid_gz), settings, work_paths))
    assert len(results) == 1
    assert results[0].meta.table_name == "my_table"
    assert results[0].data.to_pylist() == [
        {"number": 1, "name": "alice"},
        {"number": 2, "name": "bob"},
    ]


def test_process_xsv_file_fail_corrupt_gzipped_csv_routes_to_rejected(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """Corrupt .csv.gz files route an error record to _rejected."""
    settings = settings_factory(SIMPLE_SCHEMA, {})
    work_paths = work_paths_factory(settings)

    bad_gz = Path(settings.input_dir) / "corrupt.csv.gz"
    bad_gz.write_bytes(b"not-a-valid-gzip-stream")
    results = list(_process_xsv_file(as_file_item(bad_gz), settings, work_paths))
    assert [r.meta.table_name for r in results] == [REJECTED_TABLE_NAME]
    (rejected,) = results[0].data.to_pylist()
    assert rejected["table_name"] == "my_table"
    assert rejected["source_file"] == "corrupt.csv.gz"
    assert rejected["error_detail"]


def test_process_xsv_file_pass_pyarrow_table_transform_routes_table_and_dict_outputs(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PyArrow table transforms route pa.Table outputs directly and dict-list outputs through DictBuffer."""

    def split_table(table: pa.Table) -> dict[str, pa.Table | list[dict[str, Any]]]:
        return {
            "my_table": table,
            "my_table_summary": [{"count": table.num_rows}],
        }

    transforms_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_pyarrow_transforms",
        TABLE_TRANSFORMS={"my_table": split_table},
    )
    settings = settings_factory(
        SIMPLE_SCHEMA,
        {"data.csv": "number,name\n1,alice\n2,bob\n"},
        transforms_module=transforms_mod,
    )
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "data.csv"), settings, work_paths))
    by_table = {r.meta.table_name: r.data for r in results}

    assert set(by_table) == {"my_table", "my_table_summary"}
    assert isinstance(by_table["my_table"], pa.Table)
    assert by_table["my_table"].to_pylist() == [
        {"number": 1, "name": "alice"},
        {"number": 2, "name": "bob"},
    ]
    assert by_table["my_table_summary"] == [{"count": 2}]


@pytest.mark.parametrize(
    ("has_header_line", "content"),
    [
        pytest.param(True, "number,name\n", id="header-only-with-has-header-line-true"),
        pytest.param(False, "", id="empty-file-with-has-header-line-false"),
    ],
)
def test_process_xsv_file_pass_empty_csv_produces_no_rows(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    has_header_line: bool,
    content: str,
) -> None:
    """A header-only CSV (has_header_line=True) or empty CSV (has_header_line=False) yields no rows and no errors."""
    schema = {
        **SIMPLE_SCHEMA,
        "x-xsv-config": {**SIMPLE_SCHEMA["x-xsv-config"], "x-has-header-line": has_header_line},
    }
    settings = settings_factory(schema, {"empty.csv": content})
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "empty.csv"), settings, work_paths))
    assert results == []


@pytest.mark.parametrize(
    ("comment_char", "loader_file_format", "file_name", "content", "expected_detail"),
    [
        pytest.param(
            None,
            "parquet",
            "empty.csv",
            "",
            "Missing header row: expected ['number', 'name']",
            id="empty-file-parquet",
        ),
        pytest.param(
            "#",
            "parquet",
            "comments_only.csv",
            "# note\n\n",
            "Missing header row: expected ['number', 'name']",
            id="comment-only-file-parquet",
        ),
        pytest.param(
            None,
            "parquet",
            "reordered.csv",
            "name,number\nalice,1\n",
            "Header mismatch: expected ['number', 'name'], got ['name', 'number']",
            id="mismatched-header-parquet",
        ),
        pytest.param(
            None,
            "jsonl",
            "reordered.csv",
            "name,number\nalice,1\n",
            "Header mismatch: expected ['number', 'name'], got ['name', 'number']",
            id="mismatched-header-jsonl",
        ),
    ],
)
def test_process_xsv_file_pass_empty_or_mismatched_header_routes_to_rejected(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    comment_char: str | None,
    loader_file_format: str,
    file_name: str,
    content: str,
    expected_detail: str,
) -> None:
    """Empty, comment-only, or mismatched-header files when x-has-header-line is True route to _rejected."""
    xsv_config = {**SIMPLE_SCHEMA["x-xsv-config"]}
    if comment_char is not None:
        xsv_config["x-comment-char"] = comment_char
    schema = {**SIMPLE_SCHEMA, "x-xsv-config": xsv_config}
    settings = settings_factory(schema, {file_name: content}, loader_file_format=loader_file_format)
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / file_name), settings, work_paths))

    assert [result.meta.table_name for result in results] == [REJECTED_TABLE_NAME]
    if loader_file_format == "parquet":
        assert isinstance(results[0].data, pa.Table)
        (rejected,) = results[0].data.to_pylist()
    else:
        assert isinstance(results[0].data, list)
        (rejected,) = results[0].data
    assert rejected["table_name"] == "my_table"
    assert rejected["source_file"] == file_name
    assert rejected["line_no"] is None
    assert rejected["raw_record"] is None
    assert rejected["error_detail"] == expected_detail


def test_xsv_work_paths_create_shares_schema_files_header_and_qsv_env_across_files(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """XsvWorkPaths.create materializes shared schemas, header, and qsv_env once and passes them to each file."""
    schema = {
        **SIMPLE_SCHEMA,
        "x-xsv-config": {**SIMPLE_SCHEMA["x-xsv-config"], "x-comment-char": "#"},
    }
    settings = settings_factory(
        schema,
        {
            "a.csv": "# comment\nnumber,name\n1,alice\n",
            "b.csv": "# comment\nnumber,name\n2,bob\n",
        },
    )
    work_paths = work_paths_factory(settings)

    assert work_paths.header_bytes == b"number,name\n"
    assert work_paths.first_pass_schema_path.is_file()
    assert work_paths.validated_schema_path.is_file()
    assert "QSV_COMMENT_CHAR" not in work_paths.qsv_env
    assert json.loads(work_paths.first_pass_schema_path.read_text(encoding="utf-8")) == (
        settings.validated_schema.first_pass_schema.qsv_schema
    )
    assert json.loads(work_paths.validated_schema_path.read_text(encoding="utf-8")) == (
        settings.validated_schema.qsv_schema
    )

    seen_args: list[CleanerValidatorArgs] = []
    real_clean_validate = clean_validate_file

    def _recording_clean_validate(args: CleanerValidatorArgs) -> str | None:
        seen_args.append(args)
        assert list(args.tmp_dir_path.glob("*.jsonschema.json")) == []
        result = real_clean_validate(args)
        assert list(args.tmp_dir_path.glob("*.jsonschema.json")) == []
        return result

    monkeypatch.setattr(xsv_staging_module, "clean_validate_file", _recording_clean_validate)

    results_a = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "a.csv"), settings, work_paths))
    results_b = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "b.csv"), settings, work_paths))

    expected_file_count = 2
    assert len(seen_args) == expected_file_count
    for args in seen_args:
        assert args.header_bytes == work_paths.header_bytes
        assert args.first_pass_schema_path == work_paths.first_pass_schema_path
        assert args.validated_schema_path == work_paths.validated_schema_path
        assert args.qsv_env == work_paths.qsv_env
        assert args.first_pass_qsv_env["QSV_COMMENT_CHAR"] == "#"
    assert results_a[0].data.to_pylist() == [{"number": 1, "name": "alice"}]
    assert results_b[0].data.to_pylist() == [{"number": 2, "name": "bob"}]


@pytest.mark.usefixtures("qsv_cmd")
def test_run_xsv_pipeline_pass_multi_schema_ingests_subdirectories_dialects_and_rejected(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Multi-schema mode ingests subdirectories with distinct dialects, skips missing subdirs, and tags _rejected."""
    csv_schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "properties": {"id": {"type": "string"}, "note": {"type": ["string", "null"]}},
        "x-xsv-config": {
            "x-delimiter": ",",
            "x-has-header-line": True,
            "x-null-regex": "^NA$",
            "x-headers": ["id", "note"],
        },
    }
    tsv_schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "properties": {"code": {"type": "integer"}, "label": {"type": "string"}},
        "x-xsv-config": {
            "x-delimiter": "\t",
            "x-has-header-line": False,
            "x-comment-char": ";",
            "x-headers": ["code", "label"],
        },
    }
    schemas_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_pipeline_schemas",
        ENTITY_SCHEMAS={"alpha": csv_schema, "beta": tsv_schema, "missing_entity": csv_schema},
    )
    settings = settings_factory(
        schema=None,
        entity_schemas=schemas_mod,
        file_glob="**/*",
        data_files={
            "alpha/valid.csv": "id,note\na1,NA\na2,ok\n",
            "beta/good.tsv": "; comment line\n10\tfirst\n20\tsecond\n",
            "beta/bad.tsv": "not_an_int\tbroken\n",
        },
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        lambda: run_xsv_pipeline(settings),
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name=settings.dataset_name,
        pipeline_name_prefix="test_xsv_multi_schema",
    )

    alpha_rows = fetch_all_duckdb(load_info.pipeline, "SELECT id, note FROM alpha ORDER BY id")
    assert alpha_rows == [("a1", None), ("a2", "ok")]

    beta_rows = fetch_all_duckdb(load_info.pipeline, "SELECT code, label FROM beta ORDER BY code")
    assert beta_rows == [(10, "first"), (20, "second")]

    assert "missing_entity" not in load_info.pipeline.default_schema.tables

    rejected_rows = fetch_all_duckdb(
        load_info.pipeline,
        "SELECT table_name, source_file, line_no, raw_record, error_detail FROM _rejected",
    )
    assert len(rejected_rows) == 1
    assert rejected_rows[0][:4] == ("beta", "beta/bad.tsv", None, None)
    assert rejected_rows[0][4]


def test_run_xsv_pipeline_pass_multi_schema_file_listing(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multi-schema file_listing matches only files under configured entity subdirectories without calling qsv."""
    monkeypatch.setattr(xsv_pipeline_module, "qsv_check", lambda: (_ for _ in ()).throw(AssertionError("no qsv")))
    schemas_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_listing_schemas",
        ENTITY_SCHEMAS={"alpha": SIMPLE_SCHEMA, "missing_entity": SIMPLE_SCHEMA},
    )
    settings = settings_factory(
        schema=None,
        entity_schemas=schemas_mod,
        file_glob="**/*.csv",
        loader_file_format="file_listing",
        use_destination="unconfigured_dest",
        data_files={
            "alpha/part1.csv": "number,name\n1,a\n",
            "alpha/nested/part2.csv": "number,name\n2,b\n",
            "alpha/ignore.txt": "ignored\n",
            "unregistered/other.csv": "number,name\n3,c\n",
        },
    )

    assert run_xsv_pipeline(settings) is None
    assert yaml.safe_load(settings.file_listing_path.read_text(encoding="utf-8")) == {
        "input_dir_files": [
            "alpha/ignore.txt",
            "alpha/nested/part2.csv",
            "alpha/part1.csv",
            "unregistered/other.csv",
        ],
        "matched_files": [
            "alpha/nested/part2.csv",
            "alpha/part1.csv",
        ],
    }


@pytest.mark.usefixtures("qsv_cmd")
def test_run_xsv_pipeline_pass_multi_schema_preprocessors_and_transforms(
    settings_factory: Callable[..., XsvIngestSettings],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Multi-schema mode applies per-table FILE_PREPROCESSORS and Arrow/dict TABLE_TRANSFORMS."""
    beta_schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "properties": {"id": {"type": "string"}, "val": {"type": "integer"}},
        "x-xsv-config": {"x-delimiter": "\t", "x-has-header-line": True, "x-headers": ["id", "val"]},
    }
    schemas_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_hooks_pipeline_schemas",
        ENTITY_SCHEMAS={"alpha": SIMPLE_SCHEMA, "beta": beta_schema},
    )

    def skip_flagged_alpha(file_item: Any) -> Any:  # noqa: ANN401
        if Path(file_item["relative_path"]).name.startswith("skip_"):
            return None
        return file_item

    def arrow_alpha(table: pa.Table) -> dict[str, pa.Table]:
        return {"alpha_arrow": table}

    def dict_beta(row: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
        return {"beta_out": [{"id": row["id"].upper(), "doubled": row["val"] * 2}]}

    hooks_mod = register_temp_module(
        monkeypatch,
        "_test_xsv_multi_pipeline_hooks",
        FILE_PREPROCESSORS={"alpha": [skip_flagged_alpha]},
        TABLE_TRANSFORMS={"alpha": arrow_alpha, "beta": dict_beta},
        OUTPUT_SCHEMAS={
            "alpha_arrow": pa.schema(
                [pa.field("number", pa.int64(), nullable=False), pa.field("name", pa.string(), nullable=False)]
            ),
            "beta_out": pa.schema(
                [pa.field("id", pa.string(), nullable=False), pa.field("doubled", pa.int64(), nullable=False)]
            ),
        },
    )
    settings = settings_factory(
        schema=None,
        entity_schemas=schemas_mod,
        preprocessors_module=hooks_mod,
        transforms_module=hooks_mod,
        output_schemas_module=hooks_mod,
        file_glob="*",
        data_files={
            "alpha/keep.csv": "number,name\n1,alice\n",
            "alpha/skip_me.csv": "number,name\n99,skip\n",
            "beta/data.tsv": "id\tval\nb1\t7\n",
        },
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        lambda: run_xsv_pipeline(settings),
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name=settings.dataset_name,
        pipeline_name_prefix="test_xsv_multi_hooks",
    )

    assert fetch_all_duckdb(load_info.pipeline, "SELECT number, name FROM alpha_arrow") == [(1, "alice")]
    assert fetch_all_duckdb(load_info.pipeline, "SELECT id, doubled FROM beta_out") == [("B1", 14)]


def test_process_xsv_file_pass_custom_quote_and_escape_with_embedded_delimiter_and_ragged_row(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """Custom x-quote and x-escape preserve delimiters and escaped quotes across first-pass validation, cleaning, and DuckDB reading."""
    schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "required": ["number", "name"],
        "properties": {"number": {"type": "integer"}, "name": {"type": "string"}},
        "x-xsv-config": {
            "x-headers": ["number", "name"],
            "x-delimiter": ";",
            "x-quote": "'",
            "x-escape": "\\",
            "x-has-header-line": True,
        },
    }
    content = "number;name\n1;'alice; \"quoted\" \\'here\\''\n99\n2;'bob'\n"
    settings = settings_factory(schema, {"data.csv": content})
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "data.csv"), settings, work_paths))
    by_table = {result.meta.table_name: result.data for result in results}

    assert set(by_table) == {"my_table", REJECTED_TABLE_NAME}
    assert isinstance(by_table["my_table"], pa.Table)
    assert by_table["my_table"].to_pylist() == [
        {"number": 1, "name": "alice; \"quoted\" 'here'"},
        {"number": 2, "name": "bob"},
    ]
    assert isinstance(by_table[REJECTED_TABLE_NAME], pa.Table)
    assert [(row["table_name"], row["source_file"]) for row in by_table[REJECTED_TABLE_NAME].to_pylist()] == [
        ("my_table", "data.csv")
    ]


def test_process_xsv_file_pass_pipe_psv_with_comments_quoted_comment_cell_and_special_headers(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """Pipe-delimited .psv files with custom quotes, comments, quoted # values, and special headers ingest cleanly."""
    schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "required": ["#id|col", "count"],
        "properties": {"#id|col": {"type": "string"}, "count": {"type": "integer"}},
        "x-xsv-config": {
            "x-headers": ["#id|col", "count"],
            "x-delimiter": "|",
            "x-comment-char": "#",
            "x-quote": "'",
            "x-escape": "\\",
            "x-has-header-line": True,
        },
    }
    content = "# file comment\n'#id|col'|count\n'#row1'|10\n'a\\'b\tc'|20\n"
    settings = settings_factory(schema, {"data.psv": content}, file_glob="*.psv")
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "data.psv"), settings, work_paths))

    assert len(results) == 1
    assert results[0].meta.table_name == "my_table"
    assert isinstance(results[0].data, pa.Table)
    assert results[0].data.to_pylist() == [
        {"#id|col": "#row1", "count": 10},
        {"#id|col": "a'b\tc", "count": 20},
    ]


@pytest.mark.parametrize("has_header_line", [True, False], ids=["has-header-line-true", "has-header-line-false"])
def test_process_xsv_file_pass_no_quoting_preserves_unclosed_and_stray_quotes(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    has_header_line: bool,
) -> None:
    """x-no-quoting=True overrides x-quote and x-escape and preserves literal quotes and backslashes."""
    schema = {
        "$schema": CUSTOM_META_SCHEMA_URI,
        "type": "object",
        "required": ["id", "val"],
        "properties": {"id": {"type": "integer"}, "val": {"type": "string"}},
        "x-xsv-config": {
            "x-headers": ["id", "val"],
            "x-delimiter": "\t",
            "x-quote": "'",
            "x-escape": "\\",
            "x-no-quoting": True,
            "x-has-header-line": has_header_line,
        },
    }
    header_line = "id\tval\n" if has_header_line else ""
    content = f"{header_line}1\t'unclosed\n2\ta\\'b\\\\c\n3\t\"stray\"\n"
    settings = settings_factory(schema, {"data.tsv": content}, file_glob="*.tsv")
    work_paths = work_paths_factory(settings)

    results = list(_process_xsv_file(as_file_item(Path(settings.input_dir) / "data.tsv"), settings, work_paths))

    assert len(results) == 1
    assert results[0].meta.table_name == "my_table"
    assert isinstance(results[0].data, pa.Table)
    assert results[0].data.to_pylist() == [
        {"id": 1, "val": "'unclosed"},
        {"id": 2, "val": "a\\'b\\\\c"},
        {"id": 3, "val": '"stray"'},
    ]


@pytest.mark.parametrize("keep_intermediate_files", [False, True], ids=["discard-tmp", "keep-tmp"])
def test_stage_and_validate_local_xsv_intermediate_and_empty_dir_handling(
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
    keep_intermediate_files: bool,
) -> None:
    """stage_and_validate_local_xsv retains or deletes tmp files and prunes empty output dirs."""
    settings = settings_factory(SIMPLE_SCHEMA, {"data.csv": "number,name\n1,alice\n"})
    work_paths = work_paths_factory(settings)

    outcome = stage_and_validate_local_xsv(
        Path(settings.input_dir) / "data.csv",
        "data.csv",
        work_paths,
        prefix="custom",
        keep_intermediate_files=keep_intermediate_files,
    )

    assert outcome.errors == []
    assert outcome.validated_file_path is not None
    assert outcome.validated_file_path.is_file()
    assert outcome.validated_file_path.parent.name.startswith("custom_data_")
    assert outcome.qsv_output_dir is None
    assert list(work_paths.qsv_output_dir.iterdir()) == []
    if keep_intermediate_files:
        assert outcome.tmp_dir is not None
        assert outcome.tmp_dir.is_dir()
        assert any(outcome.tmp_dir.iterdir())
    else:
        assert outcome.tmp_dir is None
        assert [p for p in work_paths.tmp_dir.iterdir() if p.is_dir() and p.name.startswith("custom_")] == []


def test_stage_and_validate_xsv_item_remote_and_local_backends(
    fs_backend: FsBackend,
    settings_factory: Callable[..., XsvIngestSettings],
    work_paths_factory: Callable[[XsvIngestSettings], XsvWorkPaths],
) -> None:
    """stage_and_validate_xsv_item handles local and remote backends and prunes empty validated dirs on failure."""
    settings = settings_factory(SIMPLE_SCHEMA)
    work_paths = work_paths_factory(settings)
    fs_backend.put("sub/good.csv", b"number,name\n1,alice\n")
    fs_backend.put("sub/bad.csv", b"wrong,cols\n1,alice\n")

    good_outcome = stage_and_validate_xsv_item(fs_backend.file_item("sub/good.csv"), work_paths, prefix="sub")
    bad_outcome = stage_and_validate_xsv_item(fs_backend.file_item("sub/bad.csv"), work_paths, prefix="sub")

    assert good_outcome.errors == []
    assert good_outcome.validated_file_path is not None
    assert good_outcome.validated_file_path.is_file()
    assert bad_outcome.validated_file_path is None
    assert len(bad_outcome.errors) == 1
    assert bad_outcome.errors[0].file == "sub/bad.csv"
    assert [p for p in work_paths.validated_dir.iterdir() if not any(p.iterdir())] == []
    assert [path for path in work_paths.download_dir.rglob("*") if path.is_file()] == []
