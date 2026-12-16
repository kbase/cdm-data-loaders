"""Fixtures shared by ``tests/cdm_data_loaders/pipelines/xsv``."""

from collections.abc import Callable
from pathlib import Path

import pytest

from cdm_data_loaders.core.xsv_staging import XsvWorkPaths
from cdm_data_loaders.pipelines.xsv.settings import XsvIngestSettings
from tests.helpers.fixtures_xsv import make_xsv_settings_factory


@pytest.fixture
def settings_factory(tmp_path: Path, dlt_destination_config: str) -> Callable[..., XsvIngestSettings]:
    """Return a factory building ``XsvIngestSettings`` staged under ``tmp_path``.

    :param Path tmp_path: Per-test temporary directory.
    :param str dlt_destination_config: Active destination name fixture.
    :return Callable[..., XsvIngestSettings]: Settings factory callable.
    """
    return make_xsv_settings_factory(tmp_path, dlt_destination_config)


@pytest.fixture
def work_paths_factory(tmp_path: Path, qsv_cmd: str) -> Callable[[XsvIngestSettings], XsvWorkPaths]:
    """Return a factory building ``XsvWorkPaths`` (scratch dirs and header bytes) for one settings object.

    :param Path tmp_path: Per-test temporary directory.
    :param str qsv_cmd: Resolved ``qsv`` executable path fixture.
    :return Callable[[XsvIngestSettings], XsvWorkPaths]: Work-paths factory callable.
    """

    def _factory(settings: XsvIngestSettings) -> XsvWorkPaths:
        return XsvWorkPaths.create(
            qsv_cmd=qsv_cmd,
            validated_schema=settings.validated_schema,
            work_dir=tmp_path,
        )

    return _factory
