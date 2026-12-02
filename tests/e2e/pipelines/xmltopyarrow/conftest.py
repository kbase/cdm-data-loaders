"""Shared fixtures for ``tests/e2e/pipelines/xmltopyarrow``."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from dlt.common.pipeline import LoadInfo

from cdm_data_loaders.pipelines.xmltopyarrow.pipeline import run_xmltopyarrow_pipeline
from cdm_data_loaders.pipelines.xmltopyarrow.settings import XmlToPyArrowSettings
from tests.helpers.paths_and_constants import REFERENCE_XML_TAG
from tests.helpers.xml_samples import DEFAULT_XML_E2E_SETTINGS, make_xmltopyarrow_settings_factory


@pytest.fixture
def settings_factory(
    tmp_path: Path,
    library_xsd: Path,
    dlt_destination_config: str,
) -> Callable[..., Any]:
    """Return a factory building ``XmlToPyArrowSettings`` (or subclass) with overridable fields.

    :param tmp_path: Per-test temporary directory.
    :type tmp_path: Path
    :param library_xsd: Minimal library XSD file fixture.
    :type library_xsd: Path
    :param dlt_destination_config: Active destination name fixture.
    :type dlt_destination_config: str
    :return: Settings factory callable.
    :rtype: Callable[..., Any]
    """
    return make_xmltopyarrow_settings_factory(
        tmp_path,
        library_xsd,
        {**DEFAULT_XML_E2E_SETTINGS, "use_destination": dlt_destination_config},
    )


@pytest.fixture
def run_xmltopyarrow_pipeline_fxt(
    reference_xml_data_dir: Path,
    dlt_destination_config: str,
    isolated_run_factory: Callable[..., Callable[..., tuple[LoadInfo | None, Path]]],
) -> Callable[..., tuple[LoadInfo | None, Path]]:
    """Return a factory running ``run_xmltopyarrow_pipeline`` on a chunk dir with isolated output directories.

    :param reference_xml_data_dir: UniRef reference directory fixture.
    :type reference_xml_data_dir: Path
    :param dlt_destination_config: Active destination name fixture.
    :type dlt_destination_config: str
    :param isolated_run_factory: Builder for per-run isolated pipeline factories.
    :type isolated_run_factory: Callable[..., Callable[..., tuple[LoadInfo | None, Path]]]
    :return: Chunk-running callable ``(chunk_dir, **overrides) -> (load_info, output_dir)``.
    :rtype: Callable[..., tuple[LoadInfo | None, Path]]
    """
    base_kwargs: dict[str, Any] = {
        **DEFAULT_XML_E2E_SETTINGS,
        "settings_cls": XmlToPyArrowSettings,
        "table_name": "entry",
        "use_destination": dlt_destination_config,
        "xml_tag": REFERENCE_XML_TAG,
        "xsd_file": str(reference_xml_data_dir / "uniref.xsd"),
    }
    runner = isolated_run_factory(
        dataset_prefix="reference_run",
        run_fn=run_xmltopyarrow_pipeline,
        base_kwargs=base_kwargs,
    )

    def _factory(chunk_dir: str, **overrides: object) -> tuple[LoadInfo | None, Path]:
        return runner(input_dir=str(reference_xml_data_dir / chunk_dir), **overrides)

    return _factory
