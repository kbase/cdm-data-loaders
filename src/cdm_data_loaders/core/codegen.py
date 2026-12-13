"""Shared settings and output handling for bundled schema code generation CLIs."""

from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Protocol, Self

from pydantic import model_validator

from cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting import format_python_sources
from cdm_data_loaders.core.settings import LoggerSettings
from cdm_data_loaders.utils.paths import REPO_ROOT, check_or_write_files


class BundledCodegenSettings(LoggerSettings):
    """Settings shared by CLIs that generate one file or a bundled set of files."""

    @model_validator(mode="after")
    def _validate_target_mode(self) -> Self:
        """Require the source file and output path unless bundled mode is active.

        :return Self: Validated settings instance.
        :raises ValueError: If source and output arguments do not match the selected mode.
        """
        source = getattr(self, self._source_field_name())
        definitions_file = getattr(self, "definitions_file", None)
        if self.bundled:
            if source is not None or self.output is not None or definitions_file is not None:
                flags = f"--{self._source_flag()}, --output"
                if definitions_file is not None:
                    flags += ", and --definitions-file"
                else:
                    flags = flags.replace(", --output", " and --output")
                msg = f"{flags} cannot be combined with --bundled"
                raise ValueError(msg)
            return self
        if source is None or self.output is None:
            msg = f"--{self._source_flag()} and --output are required unless --bundled is set"
            raise ValueError(msg)
        return self

    @classmethod
    def _source_field_name(cls) -> str:
        """Return the source-file field declared by the concrete settings class.

        :return str: Source-file field name.
        """
        return next(name for name in cls.model_fields if name.endswith("_file") and name != "log_config_file")

    @classmethod
    def _source_flag(cls) -> str:
        """Return the source-file CLI flag for validation messages.

        :return str: Kebab-case source-file flag without leading dashes.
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
    repo_root: Path = REPO_ROOT,
) -> int:
    """Write or check each configured schema module.

    :param Iterable[ConfigT] configs: Bundled schema generation configurations.
    :param Callable[[ConfigT], str] render_schema_module: Function rendering one configuration to Python source.
    :param bool check: When ``True``, check committed modules without writing.
    :param Path repo_root: Repository root used to format relative paths on ``stderr``.
    :return int: ``0`` on match or write, ``1`` if ``check`` detects stale files.
    """
    sources = {config.output: render_schema_module(config) for config in configs}
    return check_or_write_files(
        format_python_sources(sources).items(),
        check=check,
        repo_root=repo_root,
    )


def write_or_check_schema(output: Path, text: str, *, check: bool, repo_root: Path = REPO_ROOT) -> None:
    """Write one schema module or raise ``SystemExit`` when its committed text is stale.

    :param Path output: Destination Python file path.
    :param str text: Rendered Python module source.
    :param bool check: When ``True``, check the file without writing.
    :param Path repo_root: Repository root used to format relative paths on ``stderr``.
    :raises SystemExit: If ``check`` detects a stale file.
    """
    exit_code = check_or_write_files([(output, text)], check=check, repo_root=repo_root)
    if exit_code != 0:
        raise SystemExit(exit_code)
