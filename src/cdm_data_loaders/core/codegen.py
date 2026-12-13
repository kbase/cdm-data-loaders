"""Shared settings and output handling for bundled schema code generation CLIs."""

from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Protocol, Self

from pydantic import model_validator

from cdm_data_loaders.core.settings import LoggerSettings
from cdm_data_loaders.utils.paths import REPO_ROOT, check_or_write_files


class BundledCodegenSettings(LoggerSettings):
    """Settings shared by CLIs that generate one file or a bundled set of files."""

    @model_validator(mode="after")
    def _validate_target_mode(self) -> Self:
        """Require the source file and output path unless bundled mode is active.

        :return: Validated settings instance.
        :rtype: Self
        :raises ValueError: If source and output arguments do not match the selected mode.
        """
        source = getattr(self, self._source_field_name())
        if self.bundled:
            if source is not None or self.output is not None:
                msg = f"--{self._source_flag()} and --output cannot be combined with --bundled"
                raise ValueError(msg)
            return self
        if source is None or self.output is None:
            msg = f"--{self._source_flag()} and --output are required unless --bundled is set"
            raise ValueError(msg)
        return self

    @classmethod
    def _source_field_name(cls) -> str:
        """Return the source-file field declared by the concrete settings class.

        :return: Source-file field name.
        :rtype: str
        """
        return next(name for name in cls.model_fields if name.endswith("_file") and name != "log_config_file")

    @classmethod
    def _source_flag(cls) -> str:
        """Return the source-file CLI flag for validation messages.

        :return: Kebab-case source-file flag without leading dashes.
        :rtype: str
        """
        return cls._source_field_name().replace("_", "-")


class CodegenConfig(Protocol):
    """Output path exposed by a schema code generation configuration."""

    output: Path


def run_bundled_codegen[ConfigT: CodegenConfig](
    configs: Iterable[ConfigT],
    render_schema_module: Callable[[ConfigT], str],
    *,
    check: bool = False,
) -> int:
    """Write or check each configured schema module.

    :param configs: Bundled schema generation configurations.
    :type configs: Iterable[ConfigT]
    :param render_schema_module: Function rendering one configuration to Python source.
    :type render_schema_module: Callable[[ConfigT], str]
    :param check: When ``True``, check committed modules without writing.
    :type check: bool
    :return: ``0`` on match or write, ``1`` if ``check`` detects stale files.
    :rtype: int
    """
    return check_or_write_files(
        ((config.output, render_schema_module(config)) for config in configs),
        check=check,
        repo_root=REPO_ROOT,
    )


def write_or_check_schema(output: Path, text: str, *, check: bool) -> None:
    """Write one schema module or raise ``SystemExit`` when its committed text is stale.

    :param output: Destination Python file path.
    :type output: Path
    :param text: Rendered Python module source.
    :type text: str
    :param check: When ``True``, check the file without writing.
    :type check: bool
    :raises SystemExit: If ``check`` detects a stale file.
    """
    exit_code = check_or_write_files([(output, text)], check=check, repo_root=REPO_ROOT)
    if exit_code != 0:
        raise SystemExit(exit_code)
