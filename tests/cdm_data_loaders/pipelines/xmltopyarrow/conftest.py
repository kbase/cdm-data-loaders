"""Shared fixtures for ``tests/cdm_data_loaders/pipelines/xmltopyarrow``."""

import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from tests.helpers.xml_samples import make_xmltopyarrow_settings_factory


@pytest.fixture
def settings_factory(tmp_path: Path, library_xsd: Path) -> Callable[..., Any]:
    """Return a factory building ``XmlToPyArrowSettings`` (or ``CtsSettings``) with overridable fields.

    :param tmp_path: Per-test temporary directory.
    :type tmp_path: Path
    :param library_xsd: Minimal library XSD file fixture.
    :type library_xsd: Path
    :return: Settings factory callable.
    :rtype: Callable[..., Any]
    """
    return make_xmltopyarrow_settings_factory(tmp_path, library_xsd, {"dlt_dev_mode": True})


@pytest.fixture
def copy_xsd_fixture(tmp_path: Path, test_data_dir: Path) -> Callable[[str], str]:
    """Return a helper copying an XSD file from ``tests/data/xsd`` into ``tmp_path / 'input'``.

    :param tmp_path: Per-test temporary directory.
    :type tmp_path: Path
    :param test_data_dir: Root ``tests/data`` directory fixture.
    :type test_data_dir: Path
    :return: Copy callable returning the destination XSD path string.
    :rtype: Callable[[str], str]
    """

    def _copy(filename: str) -> str:
        input_dir = tmp_path / "input"
        input_dir.mkdir(exist_ok=True)
        dest = input_dir / filename
        shutil.copy(test_data_dir / "xsd" / filename, dest)
        return str(dest)

    return _copy
