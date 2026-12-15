"""Step 1 orchestration: input discovery, S3 CRC64NVME staging, chunking, and CTS job submission."""

import logging
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Annotated, Final, Self, TypedDict, Unpack

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    DirectoryPath,
    Field,
    NonNegativeInt,
    PositiveInt,
    StringConstraints,
    model_validator,
)

from cdm_data_loaders.core.cts.chunking import (
    InputChunk,
    RelativePosixPath,
    StagedInputFile,
    plan_chunks,
)
from cdm_data_loaders.core.cts.profiles import (
    IngestProfile,
    IngestType,
    RelativeFileGlob,
    encode_cts_file_glob,
    get_ingest_profile,
    is_valid_cts_arg,
)
from cdm_data_loaders.core.fields import (
    CTS,
    DestinationFileFormatEnum,
    validate_relative_glob,
)
from cdm_data_loaders.io.cts.client import CtsClient
from cdm_data_loaders.io.cts.exceptions import CtsApiError
from cdm_data_loaders.io.cts.models import (
    INPUT_MOUNT,
    MAX_CONTAINERS_PER_JOB,
    MAX_INPUT_FILES_PER_JOB,
    OUTPUT_MOUNT,
    PIPELINE_ENTRYPOINT_COMMAND,
    CtsJobParameters,
    CtsJobSubmission,
    CtsS3File,
)
from cdm_data_loaders.io.s3.object_utils import (
    copy_and_verify_object_if_changed,
    get_object_crc64nvme,
    list_objects,
    upload_file,
)
from cdm_data_loaders.utils.checksums import compute_file_checksum
from cdm_data_loaders.utils.ids import generate_timestamped_id
from cdm_data_loaders.utils.pydantic_utils import NonEmptyStr, S3UriStr, StrippedNonEmptyStr
from cdm_data_loaders.utils.urls import is_s3_uri, join_s3_path, s3_prefix_listing_uri, split_s3_path

logger = logging.getLogger(__name__)

CTS_LOG_CONFIG_FILE: Final[str] = "/app/logger_config.json"
DLT_CONF_DIR_NAME: Final[str] = "dlt_conf"
DLT_CONF_ROOT_DIR_NAME: Final[str] = "conf_root"
STAGED_DATA_DIR_NAME: Final[str] = "data"
DLT_CONF_FILENAMES: Final[tuple[str, ...]] = ("config.toml", "secrets.toml", ".pyiceberg.yaml")
DEFAULT_CLUSTER: Final[str] = "perlmutter-jaws"
DEFAULT_MAX_FILES_PER_CHUNK: Final[int] = 100
CHUNK_DIR_WIDTH: Final[int] = 3
RUN_ID_PATTERN: Final[str] = r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"

RunIdStr = Annotated[str, StringConstraints(pattern=RUN_ID_PATTERN)]


class DiscoveredInputFile(BaseModel):
    """A discovered local or S3 input file prior to staging into the CTS bucket."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    relative_path: RelativePosixPath
    source: Path | str
    size_bytes: NonNegativeInt
    is_sidecar: bool = False


class IngestSubmitFieldsMixin(BaseModel):
    """Shared CTS ingest submission fields reused across request models and CLI settings."""

    model_config = ConfigDict(frozen=True)

    input_dir: Annotated[
        StrippedNonEmptyStr,
        Field(description="Local directory path or S3 prefix (s3://...) containing input files"),
    ]
    ingest_type: Annotated[
        IngestType,
        Field(description="Registered ingest type from core.cts.profiles.INGEST_PROFILES"),
    ]
    cts_input_dir: Annotated[
        S3UriStr,
        Field(description="Destination S3 staging prefix in CTS bucket (for example, s3://cts/ingest_staging)"),
    ]
    cts_output_dir: Annotated[
        S3UriStr,
        Field(description="Base S3 output prefix in CTS bucket (for example, s3://cts/ingest_output)"),
    ]
    image: Annotated[
        StrippedNonEmptyStr,
        Field(description="Registered CTS container image (tag or image@sha256:digest)"),
    ]
    cluster: Annotated[
        StrippedNonEmptyStr,
        Field(
            default=DEFAULT_CLUSTER,
            description="Target CTS compute site (for example, perlmutter-jaws, lawrencium-jaws, kbase)",
        ),
    ]
    max_files_per_chunk: Annotated[
        int,
        Field(
            default=DEFAULT_MAX_FILES_PER_CHUNK,
            ge=1,
            le=MAX_INPUT_FILES_PER_JOB,
            description=f"Maximum files per CTS job (1..{MAX_INPUT_FILES_PER_JOB})",
        ),
    ]
    num_containers: Annotated[
        int,
        Field(
            default=1,
            ge=1,
            le=MAX_CONTAINERS_PER_JOB,
            description="Containers per CTS job (enables declobber automatically when > 1)",
        ),
    ]
    cpus: Annotated[
        PositiveInt | None,
        Field(default=None, description="CPUs per container (defaults to the ingest profile setting)"),
    ]
    memory: Annotated[
        StrippedNonEmptyStr | None,
        Field(default=None, description="Memory per container, e.g. 16GB (defaults to the ingest profile setting)"),
    ]
    runtime: Annotated[
        StrippedNonEmptyStr | PositiveInt | None,
        Field(
            default=None,
            description="Runtime per container in seconds or ISO8601 duration (defaults to profile setting)",
        ),
    ]
    dataset_name: Annotated[
        StrippedNonEmptyStr | None,
        Field(default=None, description="Dataset name override (required for generic ingest types such as xsv)"),
    ]
    file_glob: Annotated[
        RelativeFileGlob | None,
        Field(default=None, description="Relative POSIX file glob overriding the ingest profile default"),
    ]
    dlt_conf_dir: Annotated[
        DirectoryPath | None,
        Field(
            default=None,
            description="Optional local directory containing config.toml, secrets.toml, or .pyiceberg.yaml",
        ),
    ]
    run_id: Annotated[
        RunIdStr | None,
        Field(default=None, description="Optional explicit staging run identifier for idempotent re-runs"),
    ]

    @model_validator(mode="after")
    def _check_dlt_conf_multi_container(self) -> Self:
        """Reject ``--dlt-conf-dir`` with ``--num-containers > 1`` because CTS shards ``input_files``."""
        if self.dlt_conf_dir is not None and self.num_containers > 1:
            msg = (
                "Cannot combine --dlt-conf-dir with --num-containers > 1 because CTS splits input_files "
                "across containers; pass dlt configuration via container environment or use --num-containers 1"
            )
            raise ValueError(msg)
        return self


class IngestSubmitRequest(IngestSubmitFieldsMixin):
    """Validated parameters driving a Step 1 CTS ingest submission run."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    loader_file_format: DestinationFileFormatEnum = DestinationFileFormatEnum.PARQUET
    extra_args: tuple[str, ...] = ()
    dry_run: bool = False


class SubmittedJobEntry(BaseModel):
    """Metadata for a successfully submitted CTS job chunk."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: StrippedNonEmptyStr
    chunk_index: NonNegativeInt
    num_containers: PositiveInt
    file_count: PositiveInt
    total_bytes: NonNegativeInt
    cts_output_dir: StrippedNonEmptyStr
    input_files: tuple[NonEmptyStr, ...]


class FailedChunkEntry(BaseModel):
    """Failure details recorded when a chunk submission fails."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    chunk_index: NonNegativeInt
    error: StrippedNonEmptyStr
    input_files: tuple[NonEmptyStr, ...]


class SubmissionManifest(BaseModel):
    """Machine-readable manifest emitted by ``cts_ingest_submit`` and consumed by ``cts_collect_outputs``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    run_id: RunIdStr
    ingest_type: IngestType
    cli_command: StrippedNonEmptyStr
    cluster: StrippedNonEmptyStr
    image: StrippedNonEmptyStr
    cts_input_dir: S3UriStr
    cts_output_dir: S3UriStr
    created_at: AwareDatetime
    submitted_jobs: tuple[SubmittedJobEntry, ...] = ()
    failed_chunks: tuple[FailedChunkEntry, ...] = ()


def _require_existing_dir(path: Path, label: str) -> None:
    """Verify ``path`` exists and is a directory, raising descriptive filesystem errors otherwise."""
    if not path.exists():
        msg = f"{label} directory does not exist: {path}"
        raise FileNotFoundError(msg)
    if not path.is_dir():
        msg = f"{label} path is not a directory: {path}"
        raise NotADirectoryError(msg)


def _check_flattened_collisions(files: Sequence[DiscoveredInputFile]) -> None:
    """Ensure flattened container mounts have distinct basenames when hierarchy is not preserved.

    :param Sequence[DiscoveredInputFile] files: discovered primary and sidecar input files
    :raises ValueError: if two or more files share the same filename under different subdirectories
    """
    by_name: dict[str, list[str]] = defaultdict(list)
    for item in files:
        by_name[item.relative_path.name].append(item.relative_path.as_posix())
    collisions = {name: paths for name, paths in by_name.items() if len(paths) > 1}
    if collisions:
        details = "; ".join(f"{name}: {', '.join(paths)}" for name, paths in sorted(collisions.items()))
        msg = f"Flattened /input_dir mount would overwrite files with identical basenames: {details}"
        raise ValueError(msg)


def _select_discovered_files(
    candidates: Sequence[tuple[PurePosixPath, Path | str, int]],
    *,
    file_glob: str,
    sidecar_suffixes: tuple[str, ...],
    splittable: bool,
    preserve_hierarchy: bool = False,
) -> list[DiscoveredInputFile]:
    """Filter candidate files into primary inputs and associated sidecars.

    :param Sequence[tuple[PurePosixPath, Path | str, int]] candidates: sorted ``(rel_path, source, size)`` tuples
    :param str file_glob: validated relative POSIX glob selecting primary files
    :param tuple[str, ...] sidecar_suffixes: sidecar suffixes paired alongside primary files
    :param bool splittable: when ``False``, capture every candidate file in the input tree
    :param bool preserve_hierarchy: whether subdirectory hierarchy is preserved via ``input_roots``
    :return list[DiscoveredInputFile]: ordered primary and sidecar input records
    :raises ValueError: if ``file_glob`` is invalid, zero primary files match, or flattened filenames collide
    """
    normalized_glob = validate_relative_glob(file_glob)
    candidate_map = {rel_path.as_posix(): (rel_path, source, size) for rel_path, source, size in candidates}

    if not splittable:
        discovered = [
            DiscoveredInputFile(relative_path=rel_path, source=source, size_bytes=size, is_sidecar=False)
            for rel_path, source, size in candidates
        ]
        if not discovered:
            msg = "No input files discovered for unsplittable ingest"
            raise ValueError(msg)
        if not preserve_hierarchy:
            _check_flattened_collisions(discovered)
        return discovered

    glob_matched = {
        rel_str
        for rel_str, (rel_path, _, _) in candidate_map.items()
        if rel_path.full_match(normalized_glob, case_sensitive=True)
    }

    # Exclude files that are sidecars of another matched primary (relevant when file_glob is broad like '*').
    paired_sidecars = {
        f"{primary_str}{suffix}"
        for primary_str in glob_matched
        for suffix in sidecar_suffixes
        if f"{primary_str}{suffix}" in candidate_map
    }
    primary_keys = sorted(glob_matched - paired_sidecars)
    if not primary_keys:
        msg = f"No input files matched file_glob {normalized_glob!r}"
        raise ValueError(msg)

    discovered: list[DiscoveredInputFile] = []
    seen_paths: set[str] = set()
    for primary_key in primary_keys:
        rel_path, source, size = candidate_map[primary_key]
        discovered.append(DiscoveredInputFile(relative_path=rel_path, source=source, size_bytes=size, is_sidecar=False))
        seen_paths.add(primary_key)
        for suffix in sidecar_suffixes:
            sidecar_key = f"{primary_key}{suffix}"
            sidecar_entry = candidate_map.get(sidecar_key)
            if sidecar_entry is not None and sidecar_key not in seen_paths:
                sc_rel, sc_source, sc_size = sidecar_entry
                discovered.append(
                    DiscoveredInputFile(relative_path=sc_rel, source=sc_source, size_bytes=sc_size, is_sidecar=True)
                )
                seen_paths.add(sidecar_key)
    if not preserve_hierarchy:
        _check_flattened_collisions(discovered)
    return discovered


def discover_local_inputs(
    input_dir: Path,
    *,
    file_glob: str,
    sidecar_suffixes: tuple[str, ...] = (),
    splittable: bool = True,
    preserve_hierarchy: bool = False,
) -> list[DiscoveredInputFile]:
    """Discover local input files and optional sidecar files under ``input_dir``.

    :param Path input_dir: local root directory containing input files
    :param str file_glob: relative POSIX glob selecting primary input files
    :param tuple[str, ...] sidecar_suffixes: optional sidecar suffixes (such as ``('.md5',)``)
    :param bool splittable: when ``False``, capture all files under ``input_dir`` as one unit
    :param bool preserve_hierarchy: whether subdirectory hierarchy is preserved via ``input_roots``
    :return list[DiscoveredInputFile]: ordered primary and sidecar input files
    :raises FileNotFoundError: if ``input_dir`` does not exist
    :raises NotADirectoryError: if ``input_dir`` is not a directory
    :raises ValueError: if no files match or flattened filenames collide
    """
    _require_existing_dir(input_dir, "Input")

    candidates = [
        (PurePosixPath(*path.relative_to(input_dir).parts), path, path.stat().st_size)
        for path in sorted(input_dir.rglob("*"), key=lambda item: item.relative_to(input_dir).as_posix())
        if path.is_file()
    ]
    return _select_discovered_files(
        candidates,
        file_glob=file_glob,
        sidecar_suffixes=sidecar_suffixes,
        splittable=splittable,
        preserve_hierarchy=preserve_hierarchy,
    )


def discover_s3_inputs(
    input_s3_uri: str,
    *,
    file_glob: str,
    sidecar_suffixes: tuple[str, ...] = (),
    splittable: bool = True,
    preserve_hierarchy: bool = False,
) -> list[DiscoveredInputFile]:
    """Discover S3 input objects and optional sidecar objects under ``input_s3_uri``.

    :param str input_s3_uri: S3 URI prefix (``s3://bucket/prefix``) containing input files
    :param str file_glob: relative POSIX glob selecting primary input files
    :param tuple[str, ...] sidecar_suffixes: optional sidecar suffixes (such as ``('.md5',)``)
    :param bool splittable: when ``False``, capture all objects under ``input_s3_uri`` as one unit
    :param bool preserve_hierarchy: whether subdirectory hierarchy is preserved via ``input_roots``
    :return list[DiscoveredInputFile]: ordered primary and sidecar input files
    :raises ValueError: if ``input_s3_uri`` is invalid, no files match, or flattened filenames collide
    """
    if not is_s3_uri(input_s3_uri):
        msg = f"input_dir must be an S3 URI (s3://, s3a://, or s3n://), got {input_s3_uri!r}"
        raise ValueError(msg)
    bucket, expected_prefix, list_prefix = s3_prefix_listing_uri(input_s3_uri)

    raw_objects = list_objects(list_prefix, allow_bucket_only=True)
    candidates: list[tuple[PurePosixPath, Path | str, int]] = []
    for obj in sorted(raw_objects, key=lambda entry: str(entry["Key"])):
        key = str(obj["Key"])
        if key.endswith("/") or (expected_prefix and not key.startswith(expected_prefix)):
            continue
        rel_str = key[len(expected_prefix) :]
        if not rel_str:
            continue
        candidates.append((PurePosixPath(rel_str), f"s3://{bucket}/{key}", int(obj.get("Size", 0))))

    return _select_discovered_files(
        candidates,
        file_glob=file_glob,
        sidecar_suffixes=sidecar_suffixes,
        splittable=splittable,
        preserve_hierarchy=preserve_hierarchy,
    )


def discover_dlt_conf_files(dlt_conf_dir: Path) -> list[Path]:
    """Discover supported ``dlt`` and PyIceberg configuration files in ``dlt_conf_dir``.

    :param Path dlt_conf_dir: local directory containing ``config.toml``, ``secrets.toml``, or ``.pyiceberg.yaml``
    :return list[Path]: ordered list of existing configuration file paths
    :raises FileNotFoundError: if ``dlt_conf_dir`` does not exist
    :raises NotADirectoryError: if ``dlt_conf_dir`` is not a directory
    :raises ValueError: if none of the recognized configuration files exist in ``dlt_conf_dir``
    """
    _require_existing_dir(dlt_conf_dir, "dlt config")

    found = [path for name in DLT_CONF_FILENAMES if (path := dlt_conf_dir / name).is_file()]
    if not found:
        expected = ", ".join(DLT_CONF_FILENAMES)
        msg = f"No recognized dlt/PyIceberg config files ({expected}) found in {dlt_conf_dir}"
        raise ValueError(msg)
    return found


def _stage_local_file(local_path: Path, dest_bare: str) -> str:
    """Idempotently upload ``local_path`` to ``dest_bare`` in S3 and verify its ``CRC64NVME`` checksum.

    :param Path local_path: local file to stage
    :param str dest_bare: scheme-free ``<bucket>/<key>`` destination path
    :return str: verified base64 ``CRC64NVME`` checksum
    :raises ValueError: if the uploaded object lacks a ``CRC64NVME`` checksum or mismatches local bytes
    """
    dest_uri = f"s3://{dest_bare}"
    local_crc = compute_file_checksum(local_path, "crc64nvme")
    existing_crc = get_object_crc64nvme(dest_uri)
    if existing_crc == local_crc:
        return existing_crc

    parent_bare, object_name = dest_bare.rsplit("/", 1)
    uploaded = upload_file(
        local_path,
        f"s3://{parent_bare}",
        object_name=object_name,
        skip_if_exists=False,
        show_progress=False,
    )
    if not uploaded:
        msg = f"Failed to upload {local_path} to {dest_uri}"
        raise RuntimeError(msg)
    dest_crc = get_object_crc64nvme(dest_uri)
    if dest_crc != local_crc:
        msg = f"CRC64NVME mismatch after uploading {local_path} to {dest_uri}: expected {local_crc}, got {dest_crc}"
        raise ValueError(msg)
    return dest_crc


def _stage_s3_file(source_uri: str, dest_bare: str) -> str:
    """Idempotently copy ``source_uri`` to ``dest_bare`` in S3 and verify its ``CRC64NVME`` checksum.

    :param str source_uri: source S3 URI
    :param str dest_bare: scheme-free ``<bucket>/<key>`` destination path
    :return str: verified base64 ``CRC64NVME`` checksum
    """
    verified_crc, _ = copy_and_verify_object_if_changed(source_uri, f"s3://{dest_bare}")
    return verified_crc


def _stage_to_cts_s3_file(source: Path | str, dest_bare: str, *, dry_run: bool) -> CtsS3File:
    """Stage ``source`` to ``dest_bare`` (unless ``dry_run``) and return its :class:`CtsS3File`."""
    if dry_run:
        return CtsS3File(file=dest_bare)
    crc = _stage_local_file(source, dest_bare) if isinstance(source, Path) else _stage_s3_file(source, dest_bare)
    return CtsS3File(file=dest_bare, crc64nvme=crc)


def stage_inputs(
    discovered: Sequence[DiscoveredInputFile],
    *,
    cts_input_dir: str,
    run_id: str,
    dry_run: bool = False,
) -> list[StagedInputFile]:
    """Stage discovered local or S3 input files under ``<cts_input_dir>/<run_id>/data/`` with ``CRC64NVME``.

    :param Sequence[DiscoveredInputFile] discovered: discovered input files to stage
    :param str cts_input_dir: target CTS S3 bucket prefix URI
    :param str run_id: unique staging run identifier
    :param bool dry_run: when ``True``, return planned staged paths without performing S3 writes
    :return list[StagedInputFile]: staged input file descriptors ready for chunking
    """
    bucket, prefix = split_s3_path(cts_input_dir, allow_bucket_only=True)
    data_root_bare = join_s3_path(bucket, prefix, run_id, STAGED_DATA_DIR_NAME)

    return [
        StagedInputFile(
            relative_path=item.relative_path,
            s3_file=_stage_to_cts_s3_file(
                item.source,
                f"{data_root_bare}/{item.relative_path.as_posix()}",
                dry_run=dry_run,
            ),
            size_bytes=item.size_bytes,
            is_sidecar=item.is_sidecar,
        )
        for item in discovered
    ]


def stage_dlt_conf(
    conf_files: Sequence[Path],
    *,
    cts_input_dir: str,
    run_id: str,
    dry_run: bool = False,
) -> list[StagedInputFile]:
    """Stage ``dlt`` and PyIceberg config files under ``<cts_input_dir>/<run_id>/conf_root/dlt_conf/``.

    :param Sequence[Path] conf_files: ordered config file paths to stage
    :param str cts_input_dir: target CTS S3 bucket prefix URI
    :param str run_id: unique staging run identifier
    :param bool dry_run: when ``True``, return planned staged paths without performing S3 writes
    :return list[StagedInputFile]: staged configuration file descriptors
    """
    bucket, prefix = split_s3_path(cts_input_dir, allow_bucket_only=True)
    conf_dir_bare = join_s3_path(bucket, prefix, run_id, DLT_CONF_ROOT_DIR_NAME, DLT_CONF_DIR_NAME)

    return [
        StagedInputFile(
            relative_path=PurePosixPath(DLT_CONF_DIR_NAME, conf_path.name),
            s3_file=_stage_to_cts_s3_file(conf_path, f"{conf_dir_bare}/{conf_path.name}", dry_run=dry_run),
            size_bytes=conf_path.stat().st_size,
        )
        for conf_path in conf_files
    ]


def _resolve_job_args(request: IngestSubmitRequest, profile: IngestProfile) -> list[str]:
    """Build and validate the container CLI argument list for a CTS job submission.

    :param IngestSubmitRequest request: ingest submission request parameters
    :param IngestProfile profile: resolved ingest profile metadata
    :return list[str]: validated argument list for ``CtsJobParameters.args``
    :raises ValueError: if dataset name is missing or any argument violates CTS argument constraints
    """
    resolved_dataset_name = request.dataset_name or profile.default_dataset
    if not resolved_dataset_name:
        msg = f"--dataset-name is required for ingest type {profile.name!r}"
        raise ValueError(msg)

    raw_glob = request.file_glob or profile.default_file_glob
    encoded_glob = encode_cts_file_glob(raw_glob)

    args = [
        PIPELINE_ENTRYPOINT_COMMAND,
        profile.cli_command,
        "--input-dir",
        INPUT_MOUNT,
        "--output-dir",
        OUTPUT_MOUNT,
        "--use-destination",
        CTS,
        "--log-config-file",
        CTS_LOG_CONFIG_FILE,
        "-p",
        "--loader-file-format",
        request.loader_file_format.value,
    ]
    if request.dataset_name is not None or profile.default_dataset is None:
        args.extend(["--dataset-name", resolved_dataset_name])
    args.extend(["--file-glob", encoded_glob])
    args.extend(profile.extra_args)
    args.extend(request.extra_args)

    invalid_args = [arg for arg in args if not is_valid_cts_arg(arg)]
    if invalid_args:
        msg = f"Container argument(s) disallowed by CTS: {', '.join(repr(arg) for arg in invalid_args)}"
        raise ValueError(msg)
    return args


class BuildJobSubmissionOptions(TypedDict, total=False):
    """Optional keyword arguments for :func:`build_job_submission`."""

    dlt_conf_files: Sequence[StagedInputFile]
    resolved_args: Sequence[str] | None


def build_job_submission(
    chunk: InputChunk,
    request: IngestSubmitRequest,
    profile: IngestProfile,
    *,
    run_id: str,
    **options: Unpack[BuildJobSubmissionOptions],
) -> CtsJobSubmission:
    """Build a :class:`CtsJobSubmission` payload for a single staged input chunk.

    :param InputChunk chunk: staged chunk of primary and sidecar input files
    :param IngestSubmitRequest request: validated ingest submission request
    :param IngestProfile profile: ingest profile metadata for the requested type
    :param str run_id: unique run identifier used for S3 staging and output prefixes
    :param Unpack[BuildJobSubmissionOptions] options: optional ``dlt_conf_files`` and pre-validated ``resolved_args``
    :return CtsJobSubmission: validated CTS ``POST /jobs`` payload
    """
    dlt_conf_files = options.get("dlt_conf_files", ())
    resolved_args = options.get("resolved_args")
    effective_containers = min(request.num_containers, chunk.data_file_count)
    if effective_containers < request.num_containers:
        logger.warning(
            "Clamping num_containers from %d to %d for chunk %d (%d data file(s))",
            request.num_containers,
            effective_containers,
            chunk.chunk_index,
            chunk.data_file_count,
        )
    if effective_containers > 1 and profile.sidecar_suffixes:
        logger.warning(
            "Submitting chunk %d with num_containers=%d and sidecar_suffixes=%s; "
            "CTS distributes input_files evenly across containers",
            chunk.chunk_index,
            effective_containers,
            profile.sidecar_suffixes,
        )

    in_bucket, in_prefix = split_s3_path(request.cts_input_dir, allow_bucket_only=True)
    stage_root_bare = join_s3_path(in_bucket, in_prefix, run_id)
    roots: list[str] = []
    if profile.preserve_hierarchy:
        roots.append(f"{stage_root_bare}/{STAGED_DATA_DIR_NAME}")
    if dlt_conf_files:
        roots.append(f"{stage_root_bare}/{DLT_CONF_ROOT_DIR_NAME}")

    out_bucket, out_prefix = split_s3_path(request.cts_output_dir, allow_bucket_only=True)
    chunk_output_bare = (
        f"{join_s3_path(out_bucket, out_prefix, run_id, f'chunk_{chunk.chunk_index:0{CHUNK_DIR_WIDTH}d}')}/"
    )

    args = list(resolved_args) if resolved_args is not None else _resolve_job_args(request, profile)
    input_files = [item.s3_file for item in chunk.files] + [item.s3_file for item in dlt_conf_files]

    return CtsJobSubmission(
        cluster=request.cluster,
        image=request.image,
        params=CtsJobParameters(
            declobber=effective_containers > 1,
            args=args,
        ),
        input_files=input_files,
        input_roots=roots or None,
        output_dir=chunk_output_bare,
        num_containers=effective_containers,
        cpus=request.cpus or profile.default_cpus,
        memory=request.memory or profile.default_memory,
        runtime=request.runtime or profile.default_runtime,
    )


class _DiscoveryOptions(TypedDict):
    """Shared keyword arguments for local and S3 input discovery."""

    file_glob: str
    sidecar_suffixes: tuple[str, ...]
    splittable: bool
    preserve_hierarchy: bool


def _discover_inputs_for_request(
    request: IngestSubmitRequest,
    profile: IngestProfile,
) -> list[DiscoveredInputFile]:
    """Discover local or S3 input files for ``request`` and ``profile``.

    :param IngestSubmitRequest request: ingest submission request
    :param IngestProfile profile: resolved ingest profile
    :return list[DiscoveredInputFile]: discovered primary and sidecar input files
    """
    options: _DiscoveryOptions = {
        "file_glob": request.file_glob or profile.default_file_glob,
        "sidecar_suffixes": profile.sidecar_suffixes,
        "splittable": profile.splittable,
        "preserve_hierarchy": profile.preserve_hierarchy,
    }
    if is_s3_uri(request.input_dir):
        return discover_s3_inputs(request.input_dir, **options)
    return discover_local_inputs(Path(request.input_dir), **options)


def _submit_chunks(
    cts_client: CtsClient,
    submissions: Sequence[tuple[InputChunk, CtsJobSubmission]],
    *,
    run_id: str,
) -> tuple[tuple[SubmittedJobEntry, ...], tuple[FailedChunkEntry, ...]]:
    """Submit planned chunk payloads sequentially and capture per-chunk successes and failures.

    :param CtsClient cts_client: authenticated CTS client
    :param Sequence[tuple[InputChunk, CtsJobSubmission]] submissions: planned ``(chunk, submission)`` pairs
    :param str run_id: ingest run identifier for diagnostic logging
    :return tuple[tuple[SubmittedJobEntry, ...], tuple[FailedChunkEntry, ...]]: submitted jobs and failed chunks
    """
    submitted_jobs: list[SubmittedJobEntry] = []
    failed_chunks: list[FailedChunkEntry] = []
    for chunk, submission in submissions:
        input_file_paths = tuple(item.file for item in submission.input_files)
        try:
            job_id = cts_client.submit_job(submission)
        except CtsApiError as exc:
            logger.exception("Failed to submit chunk %d for run_id=%s", chunk.chunk_index, run_id)
            failed_chunks.append(
                FailedChunkEntry(
                    chunk_index=chunk.chunk_index,
                    error=str(exc),
                    input_files=input_file_paths,
                )
            )
            continue

        submitted_jobs.append(
            SubmittedJobEntry(
                job_id=job_id,
                chunk_index=chunk.chunk_index,
                num_containers=submission.num_containers,
                file_count=len(submission.input_files),
                total_bytes=chunk.total_bytes,
                cts_output_dir=f"s3://{submission.output_dir}",
                input_files=input_file_paths,
            )
        )
    return tuple(submitted_jobs), tuple(failed_chunks)


def run_ingest_submit(
    cts_client: CtsClient | None,
    request: IngestSubmitRequest,
) -> SubmissionManifest:
    """Execute Step 1 discovery, staging, chunking, and CTS job submission.

    :param CtsClient | None cts_client: authenticated CTS client (may be ``None`` when ``request.dry_run`` is ``True``)
    :param IngestSubmitRequest request: validated ingest submission parameters
    :return SubmissionManifest: manifest of submitted jobs and any failed chunks
    :raises ValueError: if configuration is invalid or ``cts_client`` is ``None`` outside dry-run mode
    """
    profile = get_ingest_profile(request.ingest_type)
    # Validate job CLI arguments, dlt_conf, and client presence upfront before writing to S3.
    resolved_args = _resolve_job_args(request, profile)
    conf_files = discover_dlt_conf_files(request.dlt_conf_dir) if request.dlt_conf_dir is not None else []
    if not request.dry_run and cts_client is None:
        msg = "cts_client is required when dry_run is False"
        raise ValueError(msg)

    run_id = request.run_id or generate_timestamped_id()
    discovered = _discover_inputs_for_request(request, profile)

    staged_dlt_conf = (
        stage_dlt_conf(
            conf_files,
            cts_input_dir=request.cts_input_dir,
            run_id=run_id,
            dry_run=request.dry_run,
        )
        if conf_files
        else []
    )
    staged_inputs = stage_inputs(
        discovered,
        cts_input_dir=request.cts_input_dir,
        run_id=run_id,
        dry_run=request.dry_run,
    )
    chunks = plan_chunks(
        staged_inputs,
        max_files_per_chunk=request.max_files_per_chunk,
        sidecar_suffixes=profile.sidecar_suffixes,
        splittable=profile.splittable,
        reserved_slots=len(staged_dlt_conf),
    )
    submissions = [
        (
            chunk,
            build_job_submission(
                chunk,
                request,
                profile,
                run_id=run_id,
                dlt_conf_files=staged_dlt_conf,
                resolved_args=resolved_args,
            ),
        )
        for chunk in chunks
    ]

    in_bucket, in_prefix = split_s3_path(request.cts_input_dir, allow_bucket_only=True)
    out_bucket, out_prefix = split_s3_path(request.cts_output_dir, allow_bucket_only=True)
    stage_root_uri = f"s3://{join_s3_path(in_bucket, in_prefix, run_id)}"
    out_root_uri = f"s3://{join_s3_path(out_bucket, out_prefix, run_id)}"

    if request.dry_run or cts_client is None:
        logger.info("Dry run planned %d chunk(s) for run_id=%s", len(submissions), run_id)
        submitted_jobs: tuple[SubmittedJobEntry, ...] = ()
        failed_chunks: tuple[FailedChunkEntry, ...] = ()
    else:
        submitted_jobs, failed_chunks = _submit_chunks(cts_client, submissions, run_id=run_id)

    return SubmissionManifest(
        run_id=run_id,
        ingest_type=profile.name,
        cli_command=profile.cli_command,
        cluster=request.cluster,
        image=request.image,
        cts_input_dir=stage_root_uri,
        cts_output_dir=out_root_uri,
        created_at=datetime.now(UTC),
        submitted_jobs=submitted_jobs,
        failed_chunks=failed_chunks,
    )
