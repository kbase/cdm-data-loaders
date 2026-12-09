"""Common fields and defaults for data loading and wrangling pipelines."""

import re
from enum import StrEnum
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Annotated, Final

from frozendict import frozendict
from pydantic import AfterValidator, Field, PositiveInt
from pydantic_settings import CliImplicitFlag

from cdm_data_loaders.utils.pydantic_utils import NonEmptyStr
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH

INPUT_MOUNT: Final[str] = "/input_dir"
OUTPUT_MOUNT: Final[str] = "/output_dir"

REJECTED_TABLE_NAME: Final[str] = "_rejected"

CTS_GLOBSTAR: Final[str] = "__GLOBSTAR__"
CTS_STAR: Final[str] = "__STAR__"
CTS_QMARK: Final[str] = "__QMARK__"
CTS_LBRACK: Final[str] = "__LBRACK__"
CTS_RBRACK: Final[str] = "__RBRACK__"
CTS_BANG: Final[str] = "__BANG__"

CTS_GLOB_WILDCARDS: Final[frozendict[str, str]] = frozendict(
    {
        CTS_GLOBSTAR: "**",
        CTS_STAR: "*",
        CTS_QMARK: "?",
        CTS_LBRACK: "[",
        CTS_RBRACK: "]",
        CTS_BANG: "!",
    }
)
CTS_GLOB_WILDCARD_PATTERN: Final[re.Pattern[str]] = re.compile(
    "|".join(re.escape(wildcard) for wildcard in CTS_GLOB_WILDCARDS)
)
CTS_GLOB_WILDCARDS_DESCRIPTION: Final[str] = (
    "Accepts CTS wildcard tokens: "
    "`__STAR__` (`*`), `__GLOBSTAR__` (`**`), `__QMARK__` (`?`), "
    "`__LBRACK__` (`[`), `__RBRACK__` (`]`), `__BANG__` (`!`)."
)

# output file formats
FILE_LISTING: Final[str] = "file_listing"
ICEBERG: Final[str] = "iceberg"
JSONL: Final[str] = "jsonl"
PARQUET: Final[str] = "parquet"


class LoaderFileFormatEnum(StrEnum):
    """Valid values for loader file format."""

    FILE_LISTING = FILE_LISTING
    ICEBERG = ICEBERG
    JSONL = JSONL
    PARQUET = PARQUET


class DestinationFileFormatEnum(StrEnum):
    """Valid values for destination table file format on non-filesystem pipelines."""

    ICEBERG = ICEBERG
    JSONL = JSONL
    PARQUET = PARQUET


PYARROW_FILE_FORMATS: Final[frozenset[LoaderFileFormatEnum]] = frozenset(
    {
        LoaderFileFormatEnum.ICEBERG,
        LoaderFileFormatEnum.PARQUET,
    }
)


# destination config block names
CTS: Final[str] = "cts"

# field names
BUFFER_SIZE: Final[str] = "buffer_size"
CATALOG: Final[str] = "catalog"
CHECK: Final[str] = "check"
DLT_DEV_MODE: Final[str] = "dlt_dev_mode"
DRY_RUN: Final[str] = "dry_run"
FILE_GLOB: Final[str] = "file_glob"
GROUP_BY_NAMESPACE: Final[str] = "group_by_namespace"
INPUT_DIR: Final[str] = "input_dir"
LOADER_FILE_FORMAT: Final[str] = "loader_file_format"
LOG_CONFIG_FILE: Final[str] = "log_config_file"
LOG_INTERVAL: Final[str] = "log_interval"
MAX_RECURSION_DEPTH: Final[str] = "max_recursion_depth"
OUTPUT: Final[str] = "output"
OUTPUT_DIR: Final[str] = "output_dir"
OUTPUT_SCHEMAS_MODULE: Final[str] = "output_schemas_module"
PREPROCESSORS_MODULE: Final[str] = "preprocessors_module"
SCHEMA_FILE: Final[str] = "schema_file"
TABLE_NAME: Final[str] = "table_name"
TRANSFORMS_MODULE: Final[str] = "transforms_module"
USE_DESTINATION: Final[str] = "use_destination"
USE_OUTPUT_DIR_FOR_PIPELINE_METADATA: Final[str] = "use_output_dir_for_pipeline_metadata"

PIPELINE_DIR_NAME: Final[str] = "pipeline_metadata"
"""Directory where dlt will put run metadata, schemas, etc."""
REPORT_FILE_NAME: Final[str] = "report.txt"
"""Name of the report file."""
FILE_LISTING_FILE_NAME: Final[str] = "file_listing.txt"
"""Name of the file listing output file."""


# Default values for the common fields
DEFAULTS = frozendict(
    {
        BUFFER_SIZE: 1000,
        CHECK: False,
        DLT_DEV_MODE: False,
        DRY_RUN: False,
        FILE_GLOB: "*",
        GROUP_BY_NAMESPACE: False,
        LOADER_FILE_FORMAT: LoaderFileFormatEnum.PARQUET,
        LOG_CONFIG_FILE: None,
        LOG_INTERVAL: 1000,
        MAX_RECURSION_DEPTH: DEFAULT_MAX_RECURSION_DEPTH,
        OUTPUT: None,
        OUTPUT_SCHEMAS_MODULE: None,
        PREPROCESSORS_MODULE: None,
        TRANSFORMS_MODULE: None,
        USE_DESTINATION: CTS,
        USE_OUTPUT_DIR_FOR_PIPELINE_METADATA: False,
    }
)


BufferSize = Annotated[
    PositiveInt,
    Field(
        default=DEFAULTS[BUFFER_SIZE],
        description="Number of rows to buffer per table before yielding a batch to the destination. Must be a positive integer.",
    ),
]
CatalogName = Annotated[NonEmptyStr, Field(description="Name of the catalog to retrieve schemas from")]
CheckGeneratedFiles = Annotated[
    CliImplicitFlag[bool],
    Field(
        default=DEFAULTS[CHECK],
        description="Exit with code 1 without writing when generated output differs from disk",
    ),
]
DatasetName = Annotated[NonEmptyStr, Field(description="The name of the dataset being produced")]
DryRun = Annotated[
    CliImplicitFlag[bool],
    Field(default=DEFAULTS[DRY_RUN], description="Log actions without making changes"),
]
DltDevMode = Annotated[
    bool,
    Field(
        default=DEFAULTS[DLT_DEV_MODE],
        description="Enables DLT's dev mode. In dev mode, dlt resets the pipeline state on each run and creates a new dataset with a unique timestamped name for each run.",
    ),
]


def _replace_cts_glob_wildcard(match: re.Match[str]) -> str:
    """Return the glob metacharacter for a matched CTS wildcard token.

    :param match: regex match for a CTS wildcard token
    :type match: re.Match[str]
    :return: glob metacharacter for the matched token
    :rtype: str
    """
    return CTS_GLOB_WILDCARDS[match.group(0)]


def file_glob_description(summary: str) -> str:
    """Build a CLI field description for ``file_glob`` including CTS wildcard tokens.

    :param summary: short description of matched input files
    :type summary: str
    :return: field description with CTS wildcard token reference
    :rtype: str
    """
    base = summary.rstrip(".")
    return f"{base}. {CTS_GLOB_WILDCARDS_DESCRIPTION}"


def validate_relative_glob(value: str) -> str:
    """Validate and normalize ``value`` as a POSIX relative file glob without ``..`` traversal.

    :param value: Candidate glob pattern.
    :type value: str
    :return: Normalized POSIX relative glob pattern compatible with ``Path.glob`` and ``dlt`` ``filesystem``.
    :rtype: str
    :raises ValueError: If ``value`` is empty, a URL, absolute, ends with ``/``, resolves to ``.``, or contains ``..`` segments.
    """
    stripped = value.strip()
    if not stripped or "://" in stripped or PureWindowsPath(stripped).is_absolute():
        msg = f"file_glob must be a relative file pattern without '..' segments, got {value!r}"
        raise ValueError(msg)
    posix_str = stripped.replace("\\", "/")
    if posix_str.endswith("/"):
        msg = f"file_glob must be a relative file pattern without a trailing slash, got {value!r}"
        raise ValueError(msg)
    posix_path = PurePosixPath(posix_str)
    if posix_path.is_absolute() or not posix_path.parts or ".." in posix_path.parts:
        msg = f"file_glob must be a relative file pattern without '..' segments, got {value!r}"
        raise ValueError(msg)
    return posix_path.as_posix()


def normalize_relative_file_glob(value: str) -> str:
    """Expand CTS wildcard tokens in ``value`` and validate as a relative POSIX file glob.

    :param value: Raw glob pattern or CTS wildcard-encoded glob string.
    :type value: str
    :return: Expanded and normalized POSIX relative glob pattern.
    :rtype: str
    """
    expanded = CTS_GLOB_WILDCARD_PATTERN.sub(_replace_cts_glob_wildcard, value)
    return validate_relative_glob(expanded)


FileGlob = Annotated[
    NonEmptyStr,
    AfterValidator(normalize_relative_file_glob),
    Field(
        default=DEFAULTS[FILE_GLOB],
        description=file_glob_description("File glob for input files"),
    ),
]
GeneratedOutputPath = Annotated[
    Path | None,
    Field(default=DEFAULTS[OUTPUT], description="Destination path for generated output"),
]
GroupByNamespace = Annotated[
    bool,
    Field(default=DEFAULTS[GROUP_BY_NAMESPACE], description="Export one schema per namespace"),
]
LoaderFileFormat = Annotated[
    LoaderFileFormatEnum,
    Field(
        default=DEFAULTS[LOADER_FILE_FORMAT],
        description=f"Format of the output files. Choices: {[member.value for member in LoaderFileFormatEnum]}",
    ),
]
DestinationFileFormat = Annotated[
    DestinationFileFormatEnum,
    Field(
        default=DestinationFileFormatEnum.PARQUET,
        description=f"Format of the output files. Choices: {[member.value for member in DestinationFileFormatEnum]}",
    ),
]
LogConfigFile = Annotated[
    NonEmptyStr | None,
    Field(
        default=DEFAULTS[LOG_CONFIG_FILE],
        description="Location of configuration file for the logger",
    ),
]
LogInterval = Annotated[
    PositiveInt,
    Field(
        default=DEFAULTS[LOG_INTERVAL],
        description="How often (in number of processed entries) to emit a progress log message.",
    ),
]
MaxRecursionDepth = Annotated[
    PositiveInt,
    Field(
        default=DEFAULTS[MAX_RECURSION_DEPTH],
        description="Maximum expansion depth for recursive schema references before serializing deeper content as JSON",
    ),
]
OutputSchemasModuleSpec = Annotated[
    NonEmptyStr | None,
    Field(
        default=DEFAULTS[OUTPUT_SCHEMAS_MODULE],
        description=(
            "Optional Python module path exporting OUTPUT_SCHEMAS "
            "(dict[str, pyarrow.Schema]) for PyArrow schema overrides."
        ),
    ),
]
PreprocessorsModuleSpec = Annotated[
    NonEmptyStr | None,
    Field(
        default=DEFAULTS[PREPROCESSORS_MODULE],
        description=(
            "Optional Python module path exporting FILE_PREPROCESSORS "
            "(Sequence[FilePreprocessFn] or dict[str, Sequence[FilePreprocessFn] | FilePreprocessFn]) "
            "for file-level validation and filtering before opening and parsing."
        ),
    ),
]


def _reject_reserved_table_name(value: str) -> str:
    """Reject the reserved ``_rejected`` table name.

    :param value: table name to check
    :type value: str
    :return: ``value`` when valid
    :rtype: str
    :raises ValueError: if ``value`` equals ``_rejected``
    """
    if value == REJECTED_TABLE_NAME:
        msg = f"Table name {REJECTED_TABLE_NAME!r} is reserved for pipeline error records."
        raise ValueError(msg)
    return value


TableName = Annotated[
    NonEmptyStr,
    AfterValidator(_reject_reserved_table_name),
    Field(description="The name of the table to export parsed data to"),
]
TransformsModuleSpec = Annotated[
    NonEmptyStr | None,
    Field(
        default=DEFAULTS[TRANSFORMS_MODULE],
        description=(
            "Optional Python module path exporting TABLE_TRANSFORMS "
            "(dict[str, RecordTransformFn]) for record filtering, transformation, "
            "and multi-table splitting."
        ),
    ),
]
UseDestination = Annotated[
    NonEmptyStr,
    Field(
        # no default - value must be supplied
        description="Name of the dlt destination to load data into. The dlt config must set destination.<name>.destination_type; the destination's location and credentials also come from the dlt config.",
    ),
]
UseOutputDirForPipelineMetadata = Annotated[
    bool,
    Field(
        default=DEFAULTS[USE_OUTPUT_DIR_FOR_PIPELINE_METADATA],
        description="Store pipeline metadata in `<output_dir>/<PIPELINE_DIR_NAME>`. output_dir must be set and on the local filesystem.",
    ),
]
