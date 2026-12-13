"""CLI interface for generating static Python PyArrow schema modules from JSON Schemas.

Examples
--------
Render a PyArrow schema module from a JSON Schema file::

    uv run jsonschema_to_pyarrow \
        --schema-file src/cdm_data_loaders/schemas/ncbi_datasets/datasetReport.schema.json \
        --output ./generated/dataset_report_schema.py

Limit recursive ``$defs`` expansion and check the output without writing it::

    uv run jsonschema_to_pyarrow \
        --schema-file src/cdm_data_loaders/schemas/ncbi_datasets/datasetReport.schema.json \
        --output ./generated/dataset_report_schema.py \
        --max-recursion-depth 3 \
        --check

Check or update all committed bundled schema modules::

    uv run jsonschema_to_pyarrow --bundled --check
    uv run jsonschema_to_pyarrow --bundled

"""

from logging import Logger, getLogger
from pathlib import Path
from typing import Annotated, Final

from pydantic import BaseModel, ConfigDict, Field, FilePath
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.converters.emitters.pyarrow_codegen.options import PythonModuleOptions
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import JSONSchemaToPyArrow
from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.codegen import BundledCodegenSettings, run_bundled_codegen, write_or_check_schema
from cdm_data_loaders.core.fields import CheckGeneratedFiles, GeneratedOutputPath, MaxRecursionDepth
from cdm_data_loaders.core.settings import default_settings_with_shortcuts
from cdm_data_loaders.utils.paths import REPO_ROOT, SCHEMAS_DIR
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH
from cdm_data_loaders.validation.jsonschema.models import LocalDefsSchema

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
    module_imports: tuple[str, ...] = ()
    module_constants: str = ""
    table_constants: bool = False


NCBI_DATASETS_SCHEMA_CONFIG: Final[JsonSchemaCodegenConfig] = JsonSchemaCodegenConfig(
    schemas={
        "annotation_report": SCHEMAS_DIR / "ncbi_datasets" / "annotationReport.schema.json",
        "dataset_report": SCHEMAS_DIR / "ncbi_datasets" / "datasetReport.schema.json",
    },
    output=SCHEMAS_DIR / "ncbi_datasets" / "schema.py",
    docstring="PyArrow schemas and reusable struct components for NCBI Datasets JSONL.",
)

GTDB_SCHEMA_CONFIG: Final[JsonSchemaCodegenConfig] = JsonSchemaCodegenConfig(
    schemas={
        "gtdb_metadata": SCHEMAS_DIR / "gtdb" / "gtdb_metadata.schema.json",
        "gtdb_taxonomy": SCHEMAS_DIR / "gtdb" / "gtdb_taxonomy.schema.json",
        "gtdb_vs_ncbi": SCHEMAS_DIR / "gtdb" / "gtdb_vs_ncbi.schema.json",
        "ncbi_vs_gtdb": SCHEMAS_DIR / "gtdb" / "ncbi_vs_gtdb.schema.json",
    },
    output=SCHEMAS_DIR / "gtdb" / "schema.py",
    docstring="PyArrow schemas and table constants for bundled GTDB XSV tables.",
    module_imports=("from pathlib import Path",),
    module_constants='''SCHEMAS_DIR: Final[Path] = Path(__file__).resolve().parent

GTDB_METADATA_TABLE: Final[str] = "gtdb_metadata"
GTDB_TAXONOMY_TABLE: Final[str] = "gtdb_taxonomy"
GTDB_VS_NCBI_TABLE: Final[str] = "gtdb_vs_ncbi"
NCBI_VS_GTDB_TABLE: Final[str] = "ncbi_vs_gtdb"

GTDB_METADATA_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "gtdb_metadata.schema.json"
GTDB_TAXONOMY_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "gtdb_taxonomy.schema.json"
GTDB_VS_NCBI_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "gtdb_vs_ncbi.schema.json"
NCBI_VS_GTDB_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "ncbi_vs_gtdb.schema.json"''',
    table_constants=True,
)


CONFIGS: Final[tuple[JsonSchemaCodegenConfig, ...]] = (NCBI_DATASETS_SCHEMA_CONFIG, GTDB_SCHEMA_CONFIG)


class JsonSchemaToPyArrowCliSettings(BundledCodegenSettings):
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
        GeneratedOutputPath,
        Field(
            description="Destination Python file path for the generated schema module (required unless --bundled is set)"
        ),
    ]
    max_recursion_depth: MaxRecursionDepth
    bundled: CliImplicitFlag[bool] = Field(
        default=False,
        description="Regenerate or check all committed bundled JSON Schema PyArrow modules",
    )
    check: CheckGeneratedFiles


def render_schema_module(config: JsonSchemaCodegenConfig) -> str:
    """Render a formatted Python schema module from ``config``.

    :param JsonSchemaCodegenConfig config: Code generation configuration.
    :return str: Formatted Python module source code.
    """
    converter = JSONSchemaToPyArrow(max_recursion_depth=config.max_recursion_depth)
    if isinstance(config.schemas, Path):
        schema = LocalDefsSchema.from_file(config.schemas)
        return converter.convert_to_python(schema, docstring=config.docstring)
    sources = {name: LocalDefsSchema.from_file(path) for name, path in config.schemas.items()}
    return converter.convert_mapping_to_python(
        sources,
        docstring=config.docstring,
        options=PythonModuleOptions(
            module_imports=config.module_imports,
            module_constants=config.module_constants,
            table_constants=config.table_constants,
        ),
    )


def render_schema_source(config: JsonSchemaCodegenConfig) -> str:
    """Render an unformatted Python schema module from ``config``.

    :param JsonSchemaCodegenConfig config: Code generation configuration.
    :return str: Unformatted Python module source code.
    """
    converter = JSONSchemaToPyArrow(max_recursion_depth=config.max_recursion_depth)
    if isinstance(config.schemas, Path):
        schema = LocalDefsSchema.from_file(config.schemas)
        return converter.convert_to_python_source(schema, docstring=config.docstring)
    sources = {name: LocalDefsSchema.from_file(path) for name, path in config.schemas.items()}
    return converter.convert_mapping_to_python_source(
        sources,
        docstring=config.docstring,
        options=PythonModuleOptions(
            module_imports=config.module_imports,
            module_constants=config.module_constants,
            table_constants=config.table_constants,
        ),
    )


def generate_python_schema(settings: JsonSchemaToPyArrowCliSettings) -> None:
    """Generate and write or check static Python PyArrow schema module(s) from JSON Schema file(s).

    :param JsonSchemaToPyArrowCliSettings settings: JSON Schema-to-PyArrow CLI settings.
    :raises SystemExit: If ``settings.check`` is ``True`` and one or more target files are stale.
    :raises ValueError: If ``schema_file`` or ``output`` is ``None`` outside ``bundled`` mode.
    """
    if settings.bundled:
        exit_code = run_bundled_codegen(CONFIGS, render_schema_source, check=settings.check, repo_root=REPO_ROOT)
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
    write_or_check_schema(settings.output, render_schema_module(config), check=settings.check, repo_root=REPO_ROOT)


cli = CliRunner(JsonSchemaToPyArrowCliSettings, generate_python_schema)


if __name__ == "__main__":
    cli()
