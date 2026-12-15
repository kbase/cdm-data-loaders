"""Declarative ingest profiles and CTS-safe wildcard encoding."""

import re
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Final

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, PositiveInt

from cdm_data_loaders.core.fields import CTS_GLOB_WILDCARDS, validate_relative_glob
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr

RelativeFileGlob = Annotated[StrippedNonEmptyStr, AfterValidator(validate_relative_glob)]


class IngestType(StrEnum):
    """Registered CTS dataset ingest profile identifiers."""

    UNIPROT = "uniprot"
    UNIPROT_CDM = "uniprot_cdm"
    UNIREF50 = "uniref50"
    UNIREF90 = "uniref90"
    UNIREF100 = "uniref100"
    UNIREF50_CDM = "uniref50_cdm"
    UNIREF90_CDM = "uniref90_cdm"
    UNIREF100_CDM = "uniref100_cdm"
    UNIPROT_IDMAPPING = "uniprot_idmapping"
    PUBMED = "pubmed"
    GTDB = "gtdb"
    GTDB_RELEASE = "gtdb_release"
    NCBI_DATASETS = "ncbi_datasets"
    XSV = "xsv"
    JSONLINES_EXTRACT = "jsonlines_extract"
    JSONLINES_JSONSCHEMA = "jsonlines_jsonschema"
    JSONLINES_PYDANTIC = "jsonlines_pydantic"


CTS_ARG_VALUE_MAX_LEN: Final[int] = 1024
CTS_ARG_VALUE_RE: Final[re.Pattern[str]] = re.compile(r"^[\w\./][\w\.\,+/-]*$")
CTS_ARG_FLAG_MIN_LEN: Final[int] = 2
CTS_ARG_FLAG_MAX_LEN: Final[int] = 256
CTS_ARG_FLAG_RE: Final[re.Pattern[str]] = re.compile(r"^--?[a-zA-Z0-9][\w\.-]*=?$")

GLOB_TO_CTS_TOKEN: Final[MappingProxyType[str, str]] = MappingProxyType(
    {glob_chars: token for token, glob_chars in CTS_GLOB_WILDCARDS.items()}
)
GLOB_CHAR_PATTERN: Final[re.Pattern[str]] = re.compile(
    "|".join(re.escape(glob_chars) for glob_chars in sorted(GLOB_TO_CTS_TOKEN, key=len, reverse=True))
)


class IngestProfile(BaseModel):
    """Metadata describing how a dataset ingest type runs on CTS and maps to Polaris."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: IngestType
    cli_command: StrippedNonEmptyStr = Field(default_factory=lambda data: data["name"].value)
    default_dataset: StrippedNonEmptyStr | None = None
    default_file_glob: RelativeFileGlob = "**/*.xml*"
    preserve_hierarchy: bool = False
    splittable: bool = True
    sidecar_suffixes: tuple[str, ...] = ()
    schema_source: StrippedNonEmptyStr | None = None
    single_table_name: StrippedNonEmptyStr | None = None
    default_cpus: PositiveInt = 4
    default_memory: StrippedNonEmptyStr = "16GB"
    default_runtime: StrippedNonEmptyStr = "PT2H"
    extra_args: tuple[str, ...] = ()


INGEST_PROFILES: Final[MappingProxyType[IngestType, IngestProfile]] = MappingProxyType(
    {
        profile.name: profile
        for profile in (
            IngestProfile(
                name=IngestType.UNIPROT,
                default_dataset="uniprot",
                schema_source="cdm_data_loaders.schemas.uniprot.schema:SCHEMA",
                single_table_name="entry",
            ),
            IngestProfile(
                name=IngestType.UNIPROT_CDM,
                default_dataset="uniprot_cdm",
                schema_source="cdm_data_loaders.datasets.uniprot.uniprot_kb:UNIPROT_CDM_SCHEMA_MAP",
            ),
            IngestProfile(
                name=IngestType.UNIREF50,
                default_dataset="uniref50",
                schema_source="cdm_data_loaders.schemas.uniref.schema:SCHEMA",
                single_table_name="entry",
            ),
            IngestProfile(
                name=IngestType.UNIREF90,
                default_dataset="uniref90",
                schema_source="cdm_data_loaders.schemas.uniref.schema:SCHEMA",
                single_table_name="entry",
            ),
            IngestProfile(
                name=IngestType.UNIREF100,
                default_dataset="uniref100",
                schema_source="cdm_data_loaders.schemas.uniref.schema:SCHEMA",
                single_table_name="entry",
            ),
            IngestProfile(
                name=IngestType.UNIREF50_CDM,
                default_dataset="uniref50_cdm",
                schema_source="cdm_data_loaders.datasets.uniprot.uniref:UNIREF_CDM_SCHEMA_MAP",
            ),
            IngestProfile(
                name=IngestType.UNIREF90_CDM,
                default_dataset="uniref90_cdm",
                schema_source="cdm_data_loaders.datasets.uniprot.uniref:UNIREF_CDM_SCHEMA_MAP",
            ),
            IngestProfile(
                name=IngestType.UNIREF100_CDM,
                default_dataset="uniref100_cdm",
                schema_source="cdm_data_loaders.datasets.uniprot.uniref:UNIREF_CDM_SCHEMA_MAP",
            ),
            IngestProfile(
                name=IngestType.UNIPROT_IDMAPPING,
                default_dataset="uniprot_idmapping",
                default_file_glob="**/*idmapping*.dat*",
                schema_source="cdm_data_loaders.datasets.uniprot.idmapping:UNIPROT_IDMAPPING_OUTPUT_SCHEMAS",
            ),
            IngestProfile(
                name=IngestType.PUBMED,
                default_dataset="pubmed",
                default_file_glob="**/*.xml.gz",
                sidecar_suffixes=(".md5",),
                schema_source="cdm_data_loaders.schemas.pubmed.schema:SCHEMAS",
            ),
            IngestProfile(
                name=IngestType.GTDB,
                default_dataset="gtdb",
                default_file_glob="**/*.*sv*",
                preserve_hierarchy=True,
                schema_source="cdm_data_loaders.datasets.gtdb.hooks:OUTPUT_SCHEMAS",
            ),
            IngestProfile(
                name=IngestType.GTDB_RELEASE,
                default_dataset="gtdb",
                default_file_glob="*",
                preserve_hierarchy=True,
                splittable=False,
                schema_source="cdm_data_loaders.datasets.gtdb.hooks:OUTPUT_SCHEMAS",
            ),
            IngestProfile(
                name=IngestType.NCBI_DATASETS,
                default_dataset="ncbi_datasets",
                default_file_glob="**/*.jsonl*",
                preserve_hierarchy=True,
                schema_source="cdm_data_loaders.datasets.ncbi_datasets.hooks:OUTPUT_SCHEMAS",
            ),
            IngestProfile(
                name=IngestType.XSV,
                default_file_glob="**/*.*sv*",
            ),
            IngestProfile(
                name=IngestType.JSONLINES_EXTRACT,
                default_file_glob="**/*.jsonl*",
            ),
            IngestProfile(
                name=IngestType.JSONLINES_JSONSCHEMA,
                default_file_glob="**/*.jsonl*",
            ),
            IngestProfile(
                name=IngestType.JSONLINES_PYDANTIC,
                default_file_glob="**/*.jsonl*",
            ),
        )
    }
)


def get_ingest_profile(name: str) -> IngestProfile:
    """Look up a registered :class:`IngestProfile` by name.

    :param str name: ingest type identifier
    :return IngestProfile: matching ingest profile
    :raises ValueError: if ``name`` is not registered in ``INGEST_PROFILES``
    """
    try:
        key = IngestType(name.strip())
    except ValueError:
        available = ", ".join(sorted(INGEST_PROFILES))
        msg = f"Unknown ingest type {name!r}; available ingest types: {available}"
        raise ValueError(msg) from None
    return INGEST_PROFILES[key]


def is_valid_cts_arg(arg: str) -> bool:
    """Return ``True`` if ``arg`` matches CTS ``ArgumentString`` or ``Flag`` constraints.

    :param str arg: candidate literal CLI argument or flag
    :return bool: ``True`` if ``arg`` is accepted by CTS ``Parameters.args``
    """
    if 1 <= len(arg) <= CTS_ARG_VALUE_MAX_LEN and CTS_ARG_VALUE_RE.fullmatch(arg) is not None:
        return True
    return CTS_ARG_FLAG_MIN_LEN <= len(arg) <= CTS_ARG_FLAG_MAX_LEN and CTS_ARG_FLAG_RE.fullmatch(arg) is not None


def encode_cts_file_glob(pattern: str) -> str:
    """Validate ``pattern`` as a relative POSIX glob and encode CTS wildcard tokens.

    :param str pattern: relative file glob pattern (for example, ``**/*.xml.gz``)
    :return str: CTS-safe argument string using ``__STAR__``, ``__GLOBSTAR__``, and related tokens
    :raises ValueError: if ``pattern`` is invalid or the encoded form violates ``CTS_ARG_VALUE_RE`` or max length
    """
    normalized = validate_relative_glob(pattern)
    encoded = GLOB_CHAR_PATTERN.sub(lambda match: GLOB_TO_CTS_TOKEN[match.group(0)], normalized)
    if len(encoded) > CTS_ARG_VALUE_MAX_LEN or CTS_ARG_VALUE_RE.fullmatch(encoded) is None:
        msg = f"Encoded glob {encoded!r} contains characters disallowed by CTS"
        raise ValueError(msg)
    return encoded
