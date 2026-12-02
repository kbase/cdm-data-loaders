"""CLI entry point and settings for gzip file and directory compression."""

from pathlib import Path
from typing import Annotated, Final

from frozendict import frozendict
from pydantic import BeforeValidator, Field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import FILE_GLOB, FileGlob
from cdm_data_loaders.core.path_fields import check_local_path
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.gz import compress_file, compress_files

PIPELINE_NAME: Final[str] = "gz"

GZ_CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict(
    {
        "source": "i",
        FILE_GLOB: "f",
    }
)


class GzSettings(LoggerSettings):
    """Settings for compressing a file or directory from the command line."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=GZ_CLI_SHORTCUTS,
    )

    source: Annotated[
        Path,
        Field(description="Input file(s) to process"),
        BeforeValidator(check_local_path),
    ]
    file_glob: FileGlob


def run_gz(settings: GzSettings) -> None:
    """Compress a file or directory according to ``settings``.

    :param settings: validated CLI settings
    :type settings: GzSettings
    :raises RuntimeError: if ``settings.source`` does not exist
    """
    if not settings.source.exists():
        msg = f"Path {settings.source} does not exist"
        raise RuntimeError(msg)

    if settings.source.is_dir():
        compress_files(settings.source, settings.file_glob or "*")
    else:
        compress_file(settings.source)


cli = CliRunner(GzSettings, run_gz)


if __name__ == "__main__":
    cli()
