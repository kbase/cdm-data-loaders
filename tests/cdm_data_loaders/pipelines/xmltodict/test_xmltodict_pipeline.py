"""Unit tests for run_xmltodict_pipeline and cli wiring."""

import gzip
import sys
from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest

import cdm_data_loaders.pipelines.xml_common as xml_common_module
from cdm_data_loaders.core.fields import LoaderFileFormatEnum
from cdm_data_loaders.pipelines.xmltodict.pipeline import (
    cli,
    run_xmltodict_pipeline,
)
from cdm_data_loaders.pipelines.xmltodict.settings import PIPELINE_NAME, XmlToDictSettings
from tests.helpers.cli_assertions import register_temp_module, settings_to_argv
from tests.helpers.fs_backends import FsBackend
from tests.helpers.table_readers import (
    assert_binds_filesystem_reader,
    assert_core_run_pipeline_args,
    fetch_all_duckdb,
    run_with_duckdb_pipeline,
)
from tests.helpers.xml_samples import TWO_BOOK_LIBRARY_XML


@pytest.mark.parametrize("loader_file_format", list(LoaderFileFormatEnum), ids=str)
def test_run_xmltodict_pipeline_pass_sets_core_run_pipeline_args_correctly(
    settings_factory: Callable[..., XmlToDictSettings],
    loader_file_format: str,
) -> None:
    """run_xmltodict_pipeline builds the reader and delegates to run_pipeline with the correct args."""
    settings = settings_factory(loader_file_format=loader_file_format)
    assert_core_run_pipeline_args(xml_common_module, run_xmltodict_pipeline, settings, PIPELINE_NAME)


def test_run_xmltodict_pipeline_pass_binds_reader_before_run_pipeline(
    settings_factory: Callable[..., XmlToDictSettings],
) -> None:
    """The resource passed to run_pipeline is the bound reader piped into the filesystem source."""
    settings = settings_factory()
    assert_binds_filesystem_reader(xml_common_module, run_xmltodict_pipeline, settings, "xmltodict_reader")


def test_cli_pass_runs_end_to_end_from_command_line_arguments(
    tmp_path: Path,
    settings_factory: Callable[..., XmlToDictSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """cli() reads command-line arguments and runs the pipeline via run_xmltodict_pipeline.

    The real XmlToDictSettings parses argv (seeded by the autouse dlt
    config isolation fixture), and core.run_pipeline is redirected to a real
    DuckDB pipeline so the full flow is validated.
    """
    settings = settings_factory(dataset_name="cli_dataset", dlt_dev_mode=False)
    (Path(settings.input_dir) / "library.xml").write_text(TWO_BOOK_LIBRARY_XML, encoding="utf-8")
    monkeypatch.setattr(sys, "argv", [PIPELINE_NAME, *settings_to_argv(settings)])

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xml_common_module,
        cli.run,
        expected_pipeline_name=PIPELINE_NAME,
        expected_dataset_name="cli_dataset",
        pipeline_name_prefix="test_xml_cli_pipeline",
    )

    assert fetch_all_duckdb(load_info.pipeline, "SELECT COUNT(*) FROM book") == [(2,)]


@pytest.mark.parametrize("missing_field", ["dataset_name", "table_name", "xml_tag"])
def test_cli_fail_missing_required_args_raise(
    settings_factory: Callable[..., XmlToDictSettings],
    monkeypatch: pytest.MonkeyPatch,
    missing_field: str,
) -> None:
    """cli() without required pipeline-specific args raises before running the pipeline."""
    settings = settings_factory()
    monkeypatch.setattr(sys, "argv", [PIPELINE_NAME, *settings_to_argv(settings, exclude=[missing_field])])

    with (
        patch.object(xml_common_module, "run_pipeline") as mock_run_pipeline,
        pytest.raises(Exception, match=missing_field),
    ):
        cli()

    mock_run_pipeline.assert_not_called()


@pytest.mark.parametrize("relative_path", ["library.xml", "sub/library.xml.gz"])
def test_run_xmltodict_pipeline_pass_per_file_reader_reads_file_items_any_backend(
    settings_factory: Callable[..., XmlToDictSettings], fs_backend: FsBackend, relative_path: str
) -> None:
    """The pipeline's per-file reader reads file items from any backend, without assuming they are local files."""
    data = TWO_BOOK_LIBRARY_XML.encode("utf-8")
    fs_backend.put(relative_path, gzip.compress(data) if relative_path.endswith(".gz") else data)
    settings = settings_factory()

    with (
        patch.object(xml_common_module, "build_per_file_filesystem_resource") as mock_build,
        patch.object(xml_common_module, "run_pipeline"),
    ):
        run_xmltodict_pipeline(settings)
    file_fn = mock_build.call_args.args[1]

    items = [item for file_item in fs_backend.file_items() for item in file_fn(file_item, settings)]

    assert [(item.meta.table_name, [row["book"]["_id"] for row in item.data]) for item in items] == [
        ("book", ["1", "2"])
    ]


def test_run_xmltodict_pipeline_pass_filters_and_splits_with_transforms_module(
    settings_factory: Callable[..., XmlToDictSettings],
    fs_backend: FsBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The xmltodict pipeline filters and splits elements when transforms_module is configured."""
    fs_backend.put("library.xml", TWO_BOOK_LIBRARY_XML.encode("utf-8"))

    def transform(row: dict) -> dict:
        return (
            {}
            if row["book"]["_id"] == "1"
            else {
                "book": [{"book_id": row["book"]["_id"], "title": row["book"]["title"]}],
                "book_id_only": [{"book_id": row["book"]["_id"]}],
            }
        )

    transforms_mod = register_temp_module(
        monkeypatch,
        "_test_xmltodict_transforms",
        TABLE_TRANSFORMS={"book": transform},
    )
    settings = settings_factory(transforms_module=transforms_mod)

    with (
        patch.object(xml_common_module, "build_per_file_filesystem_resource") as mock_build,
        patch.object(xml_common_module, "run_pipeline"),
    ):
        run_xmltodict_pipeline(settings)
    file_fn = mock_build.call_args.args[1]

    items = [item for file_item in fs_backend.file_items() for item in file_fn(file_item, settings)]
    assert [(item.meta.table_name, item.data) for item in items] == [
        ("book", [{"book_id": "2", "title": "The Stand"}]),
        ("book_id_only", [{"book_id": "2"}]),
    ]


@pytest.mark.parametrize(
    ("cli_prog_name", "expected_pipeline_name"),
    [
        pytest.param("preset_xmltodict", "preset_xmltodict", id="subclass-cli-prog-name"),
        pytest.param(None, PIPELINE_NAME, id="unset-cli-prog-name-fallback"),
    ],
)
def test_run_xmltodict_pipeline_resolves_pipeline_name(
    settings_factory: Callable[..., XmlToDictSettings],
    cli_prog_name: str | None,
    expected_pipeline_name: str,
) -> None:
    """run_xmltodict_pipeline uses subclass cli_prog_name or falls back to PIPELINE_NAME."""

    class CustomXmlToDictSettings(XmlToDictSettings, cli_prog_name=cli_prog_name):
        pass

    base_settings = settings_factory()
    custom_settings = CustomXmlToDictSettings.model_validate(
        base_settings.model_dump(exclude=set(XmlToDictSettings.model_computed_fields))
    )
    assert_core_run_pipeline_args(xml_common_module, run_xmltodict_pipeline, custom_settings, expected_pipeline_name)
