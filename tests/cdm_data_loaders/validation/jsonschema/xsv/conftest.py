"""Pytest fixtures for XSV reader and ``qsv`` validator tests."""

import json
import subprocess
from collections.abc import Callable
from copy import deepcopy
from functools import partial
from pathlib import Path
from typing import Any, Final
from unittest.mock import MagicMock

import pytest

from cdm_data_loaders.validation.jsonschema.metaschema import XSV_CONFIG_KEYWORD
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv import qsv
from cdm_data_loaders.validation.jsonschema.xsv.models import (
    CleanerValidatorArgs,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import HeaderDialect, serialize_header_line
from tests.cdm_data_loaders.validation.jsonschema.xsv._helpers import (
    FAKE_QSV_CMD,
)
from tests.helpers.fixtures_xsv import (
    WriteFile,
    write_xsv,
)
from tests.helpers.paths_and_constants import TEST_DATA_DIR

MIN_STEP_CMD_LEN: Final[int] = 3
SCHEMAS_DIR: Final[Path] = TEST_DATA_DIR / "qsv" / "schemas"


def make_args_factory(
    qsv_cmd: str,
    tmp_dir_path: Path,
    output_dir_path_derivatives: dict[str, Path],
    xsv_schema: ValidatedXsvSchema,
) -> Callable[..., CleanerValidatorArgs]:
    """Build a ``CleanerValidatorArgs`` factory closed over a fixed ``qsv_cmd``.

    :param qsv_cmd: Path or command name for ``qsv``.
    :type qsv_cmd: str
    :param tmp_dir_path: Working directory for intermediate validator files.
    :type tmp_dir_path: Path
    :param output_dir_path_derivatives: Mapping containing ``qsv_output_dir_path`` and ``validated_file_dir_path``.
    :type output_dir_path_derivatives: dict[str, Path]
    :param xsv_schema: Default XSV schema.
    :type xsv_schema: ValidatedXsvSchema
    :return: Factory constructing ``CleanerValidatorArgs`` instances.
    :rtype: Callable[..., CleanerValidatorArgs]
    """

    def _make_args(
        xsv_file_path: Path,
        delimiter: str | None = None,
        comment_char: str | None = None,
        quote: str | None = None,
        escape: str | None = None,
        quote_policy: str | None = None,
        null_regex: str | None = None,
        null_cols: list[str] | None = None,
        has_header_line: bool | None = None,
        source_id: str | None = None,
        xsv_schema_override: ValidatedXsvSchema | None = None,
    ) -> CleanerValidatorArgs:
        base_schema = xsv_schema_override or xsv_schema
        config_updates = {
            alias: value
            for alias, value in (
                ("x-delimiter", delimiter),
                ("x-comment-char", comment_char),
                ("x-quote", quote),
                ("x-escape", escape),
                ("x-quote-style", quote_policy),
                ("x-null-regex", null_regex),
                ("x-null-cols", null_cols),
                ("x-has-header-line", has_header_line),
            )
            if value is not None
        }
        if config_updates:
            raw_schema = deepcopy(base_schema.jsonschema)
            raw_schema[XSV_CONFIG_KEYWORD] = {**raw_schema[XSV_CONFIG_KEYWORD], **config_updates}
            schema = ValidatedXsvSchema(jsonschema=raw_schema, additional_resources=base_schema.additional_resources)  # pyright: ignore[reportCallIssue]
        else:
            schema = base_schema

        header_bytes = serialize_header_line(
            schema.headers,
            HeaderDialect.from_xsv_config(schema.xsv_config),
        )
        return CleanerValidatorArgs(
            errors=[],
            qsv_cmd=qsv_cmd,
            xsv_file_path=xsv_file_path,
            header_bytes=header_bytes,
            xsv_schema=schema,
            tmp_dir_path=tmp_dir_path,
            qsv_output_dir_path=output_dir_path_derivatives["qsv_output_dir_path"],
            validated_file_dir_path=output_dir_path_derivatives["validated_file_dir_path"],
            source_id=source_id,
        )

    return _make_args


@pytest.fixture(scope="session")
def post_norm_schema_path() -> Path:
    """Return the path to the XSV JSON Schema fixture.

    :return: Fixture JSON Schema path.
    :rtype: Path
    """
    return SCHEMAS_DIR / "post_norm_schema.json"


@pytest.fixture(scope="session")
def post_norm_validated_schema(post_norm_schema_path: Path) -> ValidatedXsvSchema:
    """Return a ``ValidatedXsvSchema`` for the XSV JSON Schema fixture.

    :param post_norm_schema_path: XSV schema file path.
    :type post_norm_schema_path: Path
    :return: Validated XSV schema.
    :rtype: ValidatedXsvSchema
    """
    return ValidatedXsvSchema(jsonschema=json.loads(post_norm_schema_path.read_bytes()))  # pyright: ignore[reportCallIssue]


@pytest.fixture
def make_schema_file(tmp_path: Path) -> Callable[..., Path]:
    """Return a factory writing a JSON-serializable schema object to a temporary file.

    :param tmp_path: Pytest temporary directory.
    :type tmp_path: Path
    :return: Factory writing schema JSON files.
    :rtype: Callable[..., Path]
    """

    def _make(schema: list[Any] | dict[str, Any], file_name: str = "schema.json") -> Path:
        path = tmp_path / file_name
        path.write_text(json.dumps(schema), encoding="utf-8")
        return path

    return _make


@pytest.fixture
def tmp_dir_path(tmp_path: Path) -> Path:
    """Create and return a temporary working directory for ``CleanerValidatorArgs.tmp_dir_path``.

    :param tmp_path: Pytest temporary directory.
    :type tmp_path: Path
    :return: Working directory path.
    :rtype: Path
    """
    work_dir = tmp_path / "tmp"
    work_dir.mkdir()
    return work_dir


@pytest.fixture
def output_dir_path(tmp_path: Path) -> Path:
    """Create and return the base temporary output directory.

    :param tmp_path: Pytest temporary directory.
    :type tmp_path: Path
    :return: Output directory path.
    :rtype: Path
    """
    out_dir = tmp_path / "output"
    out_dir.mkdir()
    return out_dir


@pytest.fixture
def output_dir_path_derivatives(output_dir_path: Path) -> dict[str, Path]:
    """Create ``qsv_output`` and ``validated`` subdirectories under ``output_dir_path``.

    :param output_dir_path: Base output directory.
    :type output_dir_path: Path
    :return: Mapping of derivative output directory paths.
    :rtype: dict[str, Path]
    """
    (output_dir_path / "qsv_output").mkdir(exist_ok=True, parents=True)
    (output_dir_path / "validated").mkdir(exist_ok=True, parents=True)
    return {
        "qsv_output_dir_path": output_dir_path / "qsv_output",
        "validated_file_dir_path": output_dir_path / "validated",
    }


@pytest.fixture
def source_dir_path(tmp_path: Path) -> Path:
    """Create and return a source directory for incoming XSV files.

    :param tmp_path: Pytest temporary directory.
    :type tmp_path: Path
    :return: Source directory path.
    :rtype: Path
    """
    src_dir = tmp_path / "source"
    src_dir.mkdir()
    return src_dir


@pytest.fixture
def write_source_file(source_dir_path: Path) -> WriteFile:
    """Return a file writer bound to ``source_dir_path``.

    :param source_dir_path: Incoming source directory.
    :type source_dir_path: Path
    :return: XSV file writer callable.
    :rtype: WriteFile
    """
    return partial(write_xsv, source_dir_path)


@pytest.fixture
def write_working_file(tmp_dir_path: Path) -> WriteFile:
    """Return a file writer bound to ``tmp_dir_path``.

    :param tmp_dir_path: Temporary working directory.
    :type tmp_dir_path: Path
    :return: XSV file writer callable.
    :rtype: WriteFile
    """
    return partial(write_xsv, tmp_dir_path)


@pytest.fixture
def with_invalid_flag_injected(monkeypatch: pytest.MonkeyPatch) -> None:
    """Inject an unrecognized CLI flag into ``qsv`` subcommand invocations before running them.

    :param monkeypatch: Pytest monkeypatch fixture.
    :type monkeypatch: pytest.MonkeyPatch
    """
    real_subprocess_run = qsv.subprocess.run

    def _patched_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[Any]:
        target_cmd = [*cmd[:2], "--some-invalid-flag", *cmd[2:]] if len(cmd) >= MIN_STEP_CMD_LEN else cmd
        return real_subprocess_run(target_cmd, **kwargs)  # type: ignore[call-overload]

    monkeypatch.setattr(qsv.subprocess, "run", _patched_run)


@pytest.fixture
def mock_qsv_run(monkeypatch: pytest.MonkeyPatch) -> Callable[..., MagicMock]:
    """Return a factory replacing ``qsv.subprocess.run`` with a configurable fake.

    :param monkeypatch: Pytest monkeypatch fixture.
    :type monkeypatch: pytest.MonkeyPatch
    :return: Installer returning the configured ``MagicMock``.
    :rtype: Callable[..., MagicMock]
    """

    def _install(
        returncode: int = 0,
        stdout: str | None = None,
        stderr: str = "",
        output_content: str | None = None,
        output_flag: str = "--output",
        extra_files: dict[Path, str] | None = None,
    ) -> MagicMock:
        def _fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            if output_content is not None and output_flag in cmd:
                output_path = Path(cmd[cmd.index(output_flag) + 1])
                output_path.write_text(output_content, encoding="utf-8")
            for path, content in (extra_files or {}).items():
                path.write_text(content, encoding="utf-8")
            return subprocess.CompletedProcess(cmd, returncode=returncode, stdout=stdout, stderr=stderr)

        mock = MagicMock(side_effect=_fake_run)
        monkeypatch.setattr(qsv.subprocess, "run", mock)
        return mock

    return _install


@pytest.fixture
def make_args(
    tmp_dir_path: Path,
    output_dir_path_derivatives: dict[str, Path],
    post_norm_validated_schema: ValidatedXsvSchema,
    qsv_cmd: str,
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[..., CleanerValidatorArgs]:
    """Return a ``CleanerValidatorArgs`` factory bound to the real ``qsv_cmd``.

    :param tmp_dir_path: Temporary working directory.
    :type tmp_dir_path: Path
    :param output_dir_path_derivatives: Derivative output directories.
    :type output_dir_path_derivatives: dict[str, Path]
    :param post_norm_validated_schema: Default validated XSV schema.
    :type post_norm_validated_schema: ValidatedXsvSchema
    :param qsv_cmd: Resolved ``qsv`` binary path.
    :type qsv_cmd: str
    :param monkeypatch: Pytest monkeypatch fixture isolating ``QSV_CACHE_DIR``.
    :type monkeypatch: pytest.MonkeyPatch
    :return: Factory building ``CleanerValidatorArgs``.
    :rtype: Callable[..., CleanerValidatorArgs]
    """
    cache_dir = tmp_dir_path / ".qsv-cache"
    cache_dir.mkdir(exist_ok=True)
    monkeypatch.setenv("QSV_CACHE_DIR", str(cache_dir))
    return make_args_factory(
        qsv_cmd,
        tmp_dir_path,
        output_dir_path_derivatives,
        post_norm_validated_schema,
    )


@pytest.fixture
def make_mock_args(
    tmp_dir_path: Path,
    output_dir_path_derivatives: dict[str, Path],
    post_norm_validated_schema: ValidatedXsvSchema,
) -> Callable[..., CleanerValidatorArgs]:
    """Return a ``CleanerValidatorArgs`` factory bound to ``FAKE_QSV_CMD``.

    :param tmp_dir_path: Temporary working directory.
    :type tmp_dir_path: Path
    :param output_dir_path_derivatives: Derivative output directories.
    :type output_dir_path_derivatives: dict[str, Path]
    :param post_norm_validated_schema: Default validated XSV schema.
    :type post_norm_validated_schema: ValidatedXsvSchema
    :return: Factory building mock ``CleanerValidatorArgs``.
    :rtype: Callable[..., CleanerValidatorArgs]
    """
    return make_args_factory(
        FAKE_QSV_CMD,
        tmp_dir_path,
        output_dir_path_derivatives,
        post_norm_validated_schema,
    )
