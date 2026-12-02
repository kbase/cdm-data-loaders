"""CLI interface for generating static Python PyArrow schema modules from JSON Schemas."""

from logging import Logger, getLogger
from pathlib import Path
from typing import Annotated, Final, Self

from pydantic import BaseModel, ConfigDict, Field, FilePath, PositiveInt, model_validator
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.converters.core.io import write_schema_text
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import JSONSchemaToPyArrow
from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.json_utils import load_json_mapping
from cdm_data_loaders.utils.paths import REPO_ROOT, SCHEMAS_DIR, check_or_write_files
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH

logger: Logger = getLogger(__name__)

PIPELINE_NAME: Final[str] = "jsonschema_to_pyarrow"

JSONSCHEMA_TO_PYARROW_CLI_SHORTCUTS: Final[dict[str, str]] = {
    "schema_file": "s",
    "output": "o",
}


class JsonSchemaCodegenConfig(BaseModel):
    """Configuration for generating a component-based PyArrow ``schema.py`` module from JSON Schema file(s)."""

    model_config = ConfigDict(frozen=True)

    schemas: dict[str, Path] | Path
    output: Path
    docstring: str
    max_recursion_depth: int = DEFAULT_MAX_RECURSION_DEPTH


NCBI_DATASETS_SCHEMA_CONFIG: Final[JsonSchemaCodegenConfig] = JsonSchemaCodegenConfig(
    schemas={
        "annotation_report": SCHEMAS_DIR / "ncbi_datasets" / "annotationReport.schema.json",
        "dataset_report": SCHEMAS_DIR / "ncbi_datasets" / "datasetReport.schema.json",
    },
    output=SCHEMAS_DIR / "ncbi_datasets" / "schema.py",
    docstring="PyArrow schemas and reusable struct components for NCBI Datasets JSONL.",
)

CONFIGS: Final[tuple[JsonSchemaCodegenConfig, ...]] = (NCBI_DATASETS_SCHEMA_CONFIG,)


class JsonSchemaToPyArrowCliSettings(LoggerSettings):
    """Settings for generating static Python PyArrow schema modules from JSON Schema files."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=JSONSCHEMA_TO_PYARROW_CLI_SHORTCUTS,
    )

    schema_file: Annotated[
        FilePath | None,
        Field(
            default=None,
            description="Path to the input JSON Schema file (required unless --bundled is set)",
        ),
    ]
    output: Annotated[
        Path | None,
        Field(
            default=None,
            description="Destination Python file path for the generated schema module (required unless --bundled is set)",
        ),
    ]
    max_recursion_depth: Annotated[
        PositiveInt,
        Field(
            default=DEFAULT_MAX_RECURSION_DEPTH,
            description="Maximum expansion depth for recursive $defs references",
        ),
    ]
    bundled: CliImplicitFlag[bool] = Field(
        default=False,
        description="Regenerate or check all committed bundled JSON Schema PyArrow modules",
    )
    check: CliImplicitFlag[bool] = Field(
        default=False,
        description="Exit with code 1 without writing when generated output differs from disk",
    )

    @model_validator(mode="after")
    def _validate_target_mode(self) -> Self:
        """Require ``schema_file`` and ``output`` unless ``bundled`` mode is active."""
        if self.bundled:
            if self.schema_file is not None or self.output is not None:
                msg = "--schema-file and --output cannot be combined with --bundled"
                raise ValueError(msg)
            return self
        if self.schema_file is None or self.output is None:
            msg = "--schema-file and --output are required unless --bundled is set"
            raise ValueError(msg)
        return self


def render_schema_module(config: JsonSchemaCodegenConfig) -> str:
    """Render a formatted Python schema module from ``config``.

    :param config: Code generation configuration.
    :type config: JsonSchemaCodegenConfig
    :return: Formatted Python module source code.
    :rtype: str
    """
    converter = JSONSchemaToPyArrow(max_recursion_depth=config.max_recursion_depth)
    if isinstance(config.schemas, Path):
        return converter.convert_to_python(load_json_mapping(config.schemas), docstring=config.docstring)
    sources = {name: load_json_mapping(path) for name, path in config.schemas.items()}
    return converter.convert_mapping_to_python(sources, docstring=config.docstring)


def run_bundled_codegen(*, check: bool = False) -> int:
    """Write or check every configured bundled PyArrow schema module in ``CONFIGS``.

    :param check: When ``True``, check committed modules without writing.
    :type check: bool
    :return: ``0`` on match or write, ``1`` if ``check`` detects stale files.
    :rtype: int
    """
    return check_or_write_files(
        ((config.output, render_schema_module(config)) for config in CONFIGS),
        check=check,
        repo_root=REPO_ROOT,
    )


def generate_python_schema(settings: JsonSchemaToPyArrowCliSettings) -> None:
    """Generate and write or check static Python PyArrow schema module(s) from JSON Schema file(s).

    :param settings: JSON Schema-to-PyArrow CLI settings.
    :type settings: JsonSchemaToPyArrowCliSettings
    :raises SystemExit: If ``settings.check`` is ``True`` and one or more target files are stale.
    :raises ValueError: If ``schema_file`` or ``output`` is ``None`` outside ``bundled`` mode.
    """
    if settings.bundled:
        exit_code = run_bundled_codegen(check=settings.check)
        if exit_code != 0:
            raise SystemExit(exit_code)
        return

    if settings.schema_file is None or settings.output is None:
        msg = "schema_file and output must be set when bundled is False"
        raise ValueError(msg)

    config = JsonSchemaCodegenConfig(
        schemas=settings.schema_file,
        output=settings.output,
        docstring=f"PyArrow schema and reusable struct components generated from {settings.schema_file.name}.",
        max_recursion_depth=settings.max_recursion_depth,
    )
    text = render_schema_module(config)
    if settings.check:
        exit_code = check_or_write_files([(settings.output, text)], check=True, repo_root=REPO_ROOT)
        if exit_code != 0:
            raise SystemExit(exit_code)
        return
    settings.output.parent.mkdir(parents=True, exist_ok=True)
    write_schema_text(text, settings.output, logger)


cli = CliRunner(JsonSchemaToPyArrowCliSettings, generate_python_schema)


if __name__ == "__main__":
    cli()
