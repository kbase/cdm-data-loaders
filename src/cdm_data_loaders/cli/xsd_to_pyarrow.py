"""CLI interface for generating static Python PyArrow schema modules from XSD schemas."""

from logging import Logger, getLogger
from pathlib import Path
from typing import Annotated, Final

from pydantic import BaseModel, ConfigDict, Field, FilePath, PositiveInt
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.converters.facades.xsd_to_pyarrow import XsdToPyArrow
from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.codegen import BundledCodegenSettings, run_bundled_codegen, write_or_check_schema
from cdm_data_loaders.core.fields import CheckGeneratedFiles, GeneratedOutputPath, MaxRecursionDepth
from cdm_data_loaders.core.settings import default_settings_with_shortcuts
from cdm_data_loaders.utils.paths import REPO_ROOT, SCHEMAS_DIR
from cdm_data_loaders.utils.pydantic_utils import NonEmptyStr
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH

logger: Logger = getLogger(__name__)

PIPELINE_NAME: Final[str] = "xsd_to_pyarrow"

XSD_TO_PYARROW_CLI_SHORTCUTS: Final[dict[str, str]] = {
    "xsd_file": "x",
    "output": "o",
    "xml_level": "v",
    "xml_tag": "m",
    "root_tag": "r",
    "definitions_file": "d",
}


class SchemaCodegenConfig(BaseModel):
    """Configuration for generating a component-based PyArrow ``schema.py`` module from an XSD file."""

    model_config = ConfigDict(frozen=True)

    xsd_file: Path
    output: Path
    docstring: str
    xml_level: int | None = 1
    xml_tag: str | None = None
    root_tag: str | None = None
    max_recursion_depth: int = DEFAULT_MAX_RECURSION_DEPTH
    definitions_file: Path | None = None


UNIREF_SCHEMA_CONFIG: Final[SchemaCodegenConfig] = SchemaCodegenConfig(
    xsd_file=SCHEMAS_DIR / "uniref" / "uniref.xsd",
    output=SCHEMAS_DIR / "uniref" / "schema.py",
    docstring="PyArrow schema and reusable struct components for UniRef (xml_tag='entry').",
    xml_level=1,
    definitions_file=SCHEMAS_DIR / "uniref" / "field_definitions.json",
)

UNIPROT_SCHEMA_CONFIG: Final[SchemaCodegenConfig] = SchemaCodegenConfig(
    xsd_file=SCHEMAS_DIR / "uniprot" / "uniprot.xsd",
    output=SCHEMAS_DIR / "uniprot" / "schema.py",
    docstring="PyArrow schemas and reusable struct components for UniProt XML.",
    xml_level=1,
    definitions_file=SCHEMAS_DIR / "uniprot" / "field_definitions.json",
)

PUBMED_SCHEMA_CONFIG: Final[SchemaCodegenConfig] = SchemaCodegenConfig(
    xsd_file=SCHEMAS_DIR / "pubmed" / "pubmed.xsd",
    output=SCHEMAS_DIR / "pubmed" / "schema.py",
    docstring="PyArrow schemas and reusable struct components for PubMed XML.",
    xml_level=1,
    root_tag="PubmedArticleSet",
    definitions_file=SCHEMAS_DIR / "pubmed" / "field_definitions.json",
)

CONFIGS: Final[tuple[SchemaCodegenConfig, ...]] = (
    UNIREF_SCHEMA_CONFIG,
    UNIPROT_SCHEMA_CONFIG,
    PUBMED_SCHEMA_CONFIG,
)


class XsdToPyArrowCliSettings(BundledCodegenSettings):
    """Settings for generating static Python PyArrow schema modules from XSD files."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=XSD_TO_PYARROW_CLI_SHORTCUTS,
    )

    xsd_file: Annotated[
        FilePath | None,
        Field(
            default=None,
            description="Path to the input XSD file (required unless --bundled is set)",
        ),
    ]
    output: Annotated[
        GeneratedOutputPath,
        Field(
            description="Destination Python file path for the generated schema module (required unless --bundled is set)"
        ),
    ]
    xml_level: Annotated[
        PositiveInt,
        Field(
            default=1,
            description="Element depth relative to root (default: 1)",
        ),
    ]
    xml_tag: Annotated[
        NonEmptyStr | None,
        Field(
            default=None,
            description="Single target XML tag (overrides --xml-level)",
        ),
    ]
    root_tag: Annotated[
        NonEmptyStr | None,
        Field(
            default=None,
            description="Root XML tag for level discovery",
        ),
    ]
    max_recursion_depth: MaxRecursionDepth
    definitions_file: Annotated[
        FilePath | None,
        Field(
            default=None,
            description="JSON file mapping dot-separated field paths to descriptions",
        ),
    ]
    bundled: CliImplicitFlag[bool] = Field(
        default=False,
        description="Regenerate or check all committed bundled PyArrow schema modules",
    )
    check: CheckGeneratedFiles


def render_schema_module(config: SchemaCodegenConfig) -> str:
    """Render a formatted Python schema module from ``config``.

    :param config: Code generation configuration.
    :type config: SchemaCodegenConfig
    :return: Formatted Python module source code.
    :rtype: str
    """
    converter = XsdToPyArrow(
        xml_tag=config.xml_tag,
        max_recursion_depth=config.max_recursion_depth,
        definitions_file=config.definitions_file,
    )
    generation_command = f"uv run {PIPELINE_NAME} --bundled"
    if config.xml_tag is not None:
        return converter.convert_to_python(
            config.xsd_file,
            docstring=config.docstring,
            generation_command=generation_command,
        )
    level = config.xml_level if config.xml_level is not None else 1
    return converter.convert_level_to_python(
        config.xsd_file,
        level,
        root_tag=config.root_tag,
        docstring=config.docstring,
        generation_command=generation_command,
    )


def render_schema_source(config: SchemaCodegenConfig) -> str:
    """Render an unformatted Python schema module from ``config``.

    :param SchemaCodegenConfig config: Code generation configuration.
    :return str: Unformatted Python module source code.
    """
    converter = XsdToPyArrow(
        xml_tag=config.xml_tag,
        max_recursion_depth=config.max_recursion_depth,
        definitions_file=config.definitions_file,
    )
    generation_command = f"uv run {PIPELINE_NAME} --bundled"
    if config.xml_tag is not None:
        return converter.convert_to_python_source(
            config.xsd_file,
            docstring=config.docstring,
            generation_command=generation_command,
        )
    level = config.xml_level if config.xml_level is not None else 1
    return converter.convert_level_to_python_source(
        config.xsd_file,
        level,
        root_tag=config.root_tag,
        docstring=config.docstring,
        generation_command=generation_command,
    )


def generate_python_schema(settings: XsdToPyArrowCliSettings) -> None:
    """Generate and write or check static Python PyArrow schema module(s) from XSD file(s).

    :param settings: XSD-to-PyArrow CLI settings.
    :type settings: XsdToPyArrowCliSettings
    :raises SystemExit: If ``settings.check`` is ``True`` and one or more target files are stale.
    :raises ValueError: If ``xsd_file`` or ``output`` is ``None`` outside ``bundled`` mode.
    """
    if settings.bundled:
        exit_code = run_bundled_codegen(CONFIGS, render_schema_source, check=settings.check, repo_root=REPO_ROOT)
        if exit_code != 0:
            raise SystemExit(exit_code)
        return

    if settings.xsd_file is None or settings.output is None:
        msg = "xsd_file and output must be set when bundled is False"
        raise ValueError(msg)

    config = SchemaCodegenConfig(
        xsd_file=settings.xsd_file,
        output=settings.output,
        docstring=f"PyArrow schemas and reusable struct components generated from {settings.xsd_file.name}.",
        xml_level=None if settings.xml_tag else settings.xml_level,
        xml_tag=settings.xml_tag,
        root_tag=settings.root_tag,
        max_recursion_depth=settings.max_recursion_depth,
        definitions_file=settings.definitions_file,
    )
    write_or_check_schema(settings.output, render_schema_module(config), check=settings.check, repo_root=REPO_ROOT)


cli = CliRunner(XsdToPyArrowCliSettings, generate_python_schema)


if __name__ == "__main__":
    cli()
