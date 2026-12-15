"""Pydantic request and response models for the KBase CDM Task Service (CTS)."""

from collections.abc import Sequence
from datetime import UTC, datetime
from enum import StrEnum
from operator import methodcaller
from typing import Annotated, Any, Final, Self

from pydantic import (
    AfterValidator,
    AnyHttpUrl,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    NonNegativeInt,
    PositiveInt,
    TypeAdapter,
    ValidationError,
    field_serializer,
    model_validator,
)

from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr
from cdm_data_loaders.utils.urls import split_s3_path

DEFAULT_CTS_HTTP_URL: Final[AnyHttpUrl] = AnyHttpUrl("https://berdl.kbase.us/apis/cts")

INPUT_MOUNT: Final[str] = "/input_dir"
OUTPUT_MOUNT: Final[str] = "/output_dir"

MAX_INPUT_FILES_PER_JOB: Final[int] = 10_000
MAX_CONTAINERS_PER_JOB: Final[int] = 1000
MAX_LIST_JOBS_LIMIT: Final[int] = 1000
CRC64NVME_B64_LENGTH: Final[int] = 12
CTS_SERVICE_NAME: Final[str] = "CDM Task Service"
PIPELINE_ENTRYPOINT_COMMAND: Final[str] = "pipeline"
MIN_PIPELINE_ARGS_COUNT: Final[int] = 2
MIN_UTC_DATETIME: Final[datetime] = datetime.min.replace(tzinfo=UTC)


class CtsJobState(StrEnum):
    """Lifecycle states reported by the CTS API."""

    CREATED = "created"
    DOWNLOAD_SUBMITTED = "download_submitted"
    JOB_SUBMITTING = "job_submitting"
    JOB_SUBMITTED = "job_submitted"
    UPLOAD_SUBMITTING = "upload_submitting"
    UPLOAD_SUBMITTED = "upload_submitted"
    COMPLETE = "complete"
    RECOVERING = "recovering"
    CANCELING = "canceling"
    CANCELED = "canceled"
    ERROR_PROCESSING_SUBMITTING = "error_processing_submitting"
    ERROR_PROCESSING_SUBMITTED = "error_processing_submitted"
    ERROR = "error"


def _validate_cts_s3_path(value: str) -> str:
    """Validate a CTS S3 path in ``<bucket>/<key>`` form without a URI scheme.

    Preserves internal and trailing whitespace in object keys because S3 permits spaces in keys.

    :param str value: candidate CTS S3 path string
    :return str: validated ``<bucket>/<key>`` path string
    :raises ValueError: if ``value`` is blank, includes a URI scheme, starts with ``'/'``, or lacks a bucket/key
    """
    split_s3_path(value, allow_scheme=False)
    return value


CtsS3PathStr = Annotated[str, AfterValidator(_validate_cts_s3_path)]


class CtsS3File(BaseModel):
    """S3 object reference with optional base64-encoded CRC64NVME checksum."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    file: CtsS3PathStr
    crc64nvme: Annotated[
        str | None,
        Field(default=None, min_length=CRC64NVME_B64_LENGTH, max_length=CRC64NVME_B64_LENGTH),
    ] = None

    @model_validator(mode="before")
    @classmethod
    def _coerce_from_str(cls, value: object) -> object:
        """Allow bare ``<bucket>/<key>`` strings to coerce into ``CtsS3File``."""
        if isinstance(value, str):
            return {"file": value}
        return value


class CtsJobParameters(BaseModel):
    """Container execution parameters passed inside a CTS ``POST /jobs`` request."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    input_mount_point: StrippedNonEmptyStr = INPUT_MOUNT
    output_mount_point: StrippedNonEmptyStr = OUTPUT_MOUNT
    declobber: bool = False
    args: list[str | dict[str, Any]] | None = None
    environment: dict[str, str | dict[str, Any]] | None = None


class CtsJobSubmission(BaseModel):
    """Validated ``POST /jobs`` request payload for CTS.

    ``input_files`` accepts scheme-free ``<bucket>/<key>`` strings or :class:`CtsS3File`
    entries with optional ``crc64nvme`` checksums. Entries without a checksum serialize as
    bare path strings on ``POST /jobs``; CTS checks S3 object metadata for
    ``ChecksumCRC64NVME`` and populates it server-side when omitted.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    cluster: StrippedNonEmptyStr
    image: StrippedNonEmptyStr
    params: CtsJobParameters = Field(default_factory=CtsJobParameters)
    input_files: Annotated[
        Sequence[CtsS3File],
        Field(min_length=1, max_length=MAX_INPUT_FILES_PER_JOB),
    ]
    output_dir: CtsS3PathStr
    num_containers: Annotated[
        int,
        Field(default=1, ge=1, le=MAX_CONTAINERS_PER_JOB),
    ] = 1
    cpus: PositiveInt = 1
    gpus: NonNegativeInt = 0
    memory: StrippedNonEmptyStr | PositiveInt = "16GB"
    runtime: StrippedNonEmptyStr | PositiveInt = "PT2H"
    input_roots: list[str] | None = None

    @model_validator(mode="after")
    def _check_container_count(self) -> Self:
        """Ensure ``num_containers`` does not exceed ``len(input_files)``."""
        if self.num_containers > len(self.input_files):
            msg = f"num_containers ({self.num_containers}) cannot exceed len(input_files) ({len(self.input_files)})"
            raise ValueError(msg)
        return self

    @field_serializer("input_files")
    def _serialize_input_files(self, value: Sequence[CtsS3File]) -> list[str | dict[str, str]]:
        """Serialize checksum-less input files as bare S3 path strings and checksummed entries as dicts.

        :param Sequence[CtsS3File] value: validated input file entries
        :return list[str | dict[str, str]]: JSON-ready ``input_files`` payload for CTS ``POST /jobs``
        """
        return [
            item.file if item.crc64nvme is None else {"file": item.file, "crc64nvme": item.crc64nvme} for item in value
        ]


class CtsJobInputView(BaseModel):
    """Echoed ``job_input`` block returned by ``GET /jobs/{id}`` and ``GET /jobs``."""

    model_config = ConfigDict(extra="allow", frozen=True)

    cluster: str
    image: str | None = None
    num_containers: int = 1
    output_dir: str
    input_files: list[CtsS3File] | None = None
    input_roots: list[str] | None = None
    params: dict[str, Any] = Field(default_factory=dict)


class CtsJobRecord(BaseModel):
    """Typed view of a CTS ``GET /jobs/{id}`` (``Job``) or ``GET /jobs`` (``JobPreview``) response."""

    model_config = ConfigDict(extra="allow", frozen=True)

    id: str
    state: str
    user: str | None = None
    error: str | None = None
    input_file_count: int | None = None
    output_file_count: int | None = None
    outputs: list[CtsS3File] | None = None
    job_input: CtsJobInputView
    image: dict[str, Any] | None = None
    cpu_hours: float | None = None
    cpu_factor: float | None = None
    max_memory: int | None = None
    logpath: str | None = None
    transition_times: list[dict[str, Any]] = Field(default_factory=list)

    @property
    def args(self) -> tuple[str | dict[str, Any], ...]:
        """Return ``job_input.params['args']`` as a tuple when present as a list.

        :return tuple[str | dict[str, Any], ...]: container argument entries
        """
        raw = self.job_input.params.get("args")
        if not isinstance(raw, list):
            return ()
        return tuple(raw)

    @property
    def pipeline_name(self) -> str | None:
        """Extract the pipeline CLI command from container args when invoked via ``pipeline``.

        :return str | None: pipeline command name (``args[1]``), or ``None`` if not a pipeline job
        """
        job_args = self.args
        if (
            len(job_args) >= MIN_PIPELINE_ARGS_COUNT
            and job_args[0] == PIPELINE_ENTRYPOINT_COMMAND
            and isinstance(job_args[1], str)
            and job_args[1].strip()
        ):
            return job_args[1]
        return None

    @property
    def last_update_time(self) -> datetime | None:
        """Return the UTC timestamp of the latest state transition, if available.

        :return datetime | None: latest transition timestamp in UTC, or ``None``
        """
        if not self.transition_times:
            return None
        return _parse_transition_time(self.transition_times[-1].get("time"))


UtcDatetime = Annotated[AwareDatetime, AfterValidator(methodcaller("astimezone", UTC))]
UTC_DATETIME_ADAPTER: Final[TypeAdapter[datetime]] = TypeAdapter(UtcDatetime)


def _parse_transition_time(raw: object) -> datetime | None:
    """Parse a transition timestamp value into a UTC-aware datetime when valid.

    :param object raw: transition time value from a CTS job record
    :return datetime | None: parsed UTC datetime, or ``None`` if naive or unparseable
    """
    if not isinstance(raw, datetime | str):
        return None
    try:
        return UTC_DATETIME_ADAPTER.validate_python(raw)
    except ValidationError:
        return None


def _wrap_single_state(value: object) -> object:
    """Wrap a lone string state into a one-element tuple before tuple validation.

    :param object value: raw ``states`` filter input
    :return object: ``(value,)`` when ``value`` is a ``str``, else ``value`` unchanged
    """
    if isinstance(value, str):
        return (value,)
    return value


CtsJobStates = Annotated[
    tuple[CtsJobState, ...],
    BeforeValidator(_wrap_single_state),
    Field(min_length=1),
    AfterValidator(lambda states: tuple(dict.fromkeys(states))),
]


def _arg_flag_matches(args: tuple[str | dict[str, Any], ...], flag: str, expected: str) -> bool:
    """Return ``True`` when ``args`` contains ``--flag value`` or ``--flag=value``.

    :param tuple[str | dict[str, Any], ...] args: container CLI arguments
    :param str flag: CLI option flag name (for example, ``--dataset-name``)
    :param str expected: expected option value
    :return bool: whether the flag-value pair is present
    """
    equals_form = f"{flag}={expected}"
    for index, entry in enumerate(args):
        if not isinstance(entry, str):
            continue
        if entry == equals_form:
            return True
        if entry == flag and index + 1 < len(args) and isinstance(args[index + 1], str) and args[index + 1] == expected:
            return True
    return False


class CtsJobFilter(BaseModel):
    """Filter criteria for listing CTS jobs via ``CtsClient.list_jobs``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    after: UtcDatetime | None = None
    before: UtcDatetime | None = None
    states: CtsJobStates | None = None
    cluster: StrippedNonEmptyStr | None = None
    pipeline: StrippedNonEmptyStr | None = None
    required_args: tuple[StrippedNonEmptyStr, ...] = ()
    arg_values: dict[StrippedNonEmptyStr, StrippedNonEmptyStr] | None = None
    limit: PositiveInt | None = MAX_LIST_JOBS_LIMIT

    @model_validator(mode="after")
    def _check_time_window(self) -> Self:
        """Ensure ``after`` precedes ``before`` when both time bounds are set."""
        if self.after is not None and self.before is not None and self.after >= self.before:
            msg = f"after ({self.after.isoformat()}) must be strictly before before ({self.before.isoformat()})"
            raise ValueError(msg)
        return self

    @property
    def has_arg_filters(self) -> bool:
        """Return ``True`` when client-side argument or pipeline filtering is active.

        :return bool: whether client-side argument filtering must be evaluated
        """
        return self.pipeline is not None or bool(self.required_args) or bool(self.arg_values)

    def matches_args(self, record: CtsJobRecord) -> bool:
        """Evaluate client-side pipeline and argument filters against ``record``.

        :param CtsJobRecord record: CTS job record to inspect
        :return bool: ``True`` if ``record`` satisfies ``pipeline``, ``required_args``, and ``arg_values``
        """
        if self.pipeline is not None and record.pipeline_name != self.pipeline:
            return False
        if self.required_args:
            str_args = {entry for entry in record.args if isinstance(entry, str)}
            if any(req not in str_args for req in self.required_args):
                return False
        if self.arg_values:
            return all(_arg_flag_matches(record.args, flag, val) for flag, val in self.arg_values.items())
        return True
