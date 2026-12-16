"""Chunking and atomic sidecar grouping for CTS job submission."""

from collections.abc import Sequence
from pathlib import PurePosixPath
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, NonNegativeInt, PositiveInt

from cdm_data_loaders.io.cts.models import MAX_INPUT_FILES_PER_JOB, CtsS3File
from cdm_data_loaders.utils.urls import validate_relative_posix_str


def validate_relative_posix_path(value: PurePosixPath) -> PurePosixPath:
    """Validate that ``value`` is a non-empty relative POSIX path without ``..`` segments.

    :param PurePosixPath value: candidate relative POSIX path
    :return PurePosixPath: normalized relative POSIX path
    :raises ValueError: if ``value`` is empty, ``'.'``, absolute, or contains ``'..'`` segments
    """
    posix_str = value.as_posix()
    try:
        validate_relative_posix_str(posix_str)
    except ValueError as exc:
        msg = f"relative_path must be a non-empty relative path without '..' segments, got {posix_str!r}"
        raise ValueError(msg) from exc
    return value


RelativePosixPath = Annotated[PurePosixPath, AfterValidator(validate_relative_posix_path)]


class StagedInputFile(BaseModel):
    """A staged input file in the CTS S3 bucket with its relative path and size."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    relative_path: RelativePosixPath
    s3_file: CtsS3File
    size_bytes: NonNegativeInt
    is_sidecar: bool = False


class InputChunk(BaseModel):
    """One chunk of staged CTS input files sized for a single CTS job submission."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    chunk_index: NonNegativeInt
    files: Annotated[tuple[StagedInputFile, ...], Field(min_length=1)]
    data_file_count: PositiveInt
    total_bytes: NonNegativeInt


def _validate_chunk_limits(
    files: Sequence[StagedInputFile],
    max_files_per_chunk: int,
    reserved_slots: int,
) -> int:
    """Validate chunk sizing inputs and return the effective per-chunk file limit.

    :param Sequence[StagedInputFile] files: staged input files to partition
    :param int max_files_per_chunk: requested maximum files per chunk
    :param int reserved_slots: additional fixed slots reserved per job (such as ``dlt_conf`` files)
    :return int: maximum input files allowed in a single chunk excluding ``reserved_slots``
    :raises ValueError: if any limit is invalid or leaves fewer than one usable slot per chunk
    """
    if not files:
        msg = "Cannot plan chunks for an empty file list"
        raise ValueError(msg)
    if not 1 <= max_files_per_chunk <= MAX_INPUT_FILES_PER_JOB:
        msg = f"max_files_per_chunk must be between 1 and {MAX_INPUT_FILES_PER_JOB}, got {max_files_per_chunk}"
        raise ValueError(msg)
    if reserved_slots < 0:
        msg = f"reserved_slots must be non-negative, got {reserved_slots}"
        raise ValueError(msg)

    effective_limit = max_files_per_chunk - reserved_slots
    if effective_limit < 1:
        msg = (
            f"max_files_per_chunk ({max_files_per_chunk}) leaves no room for data files "
            f"after reserving {reserved_slots} slot(s)"
        )
        raise ValueError(msg)
    return effective_limit


def _group_atomic_units(
    files: Sequence[StagedInputFile],
    sidecar_suffixes: tuple[str, ...],
) -> list[tuple[StagedInputFile, ...]]:
    """Pair each primary data file with its matching sidecar files in deterministic order.

    :param Sequence[StagedInputFile] files: staged primary and sidecar input files
    :param tuple[str, ...] sidecar_suffixes: sidecar filename suffixes attached to primary files
    :return list[tuple[StagedInputFile, ...]]: ordered atomic units of primary file plus sidecars
    :raises ValueError: if no primary files are present, duplicate paths exist, or an orphan sidecar is found
    """
    sorted_files = sorted(files, key=lambda item: item.relative_path.as_posix())
    seen_paths: set[str] = set()
    primary_files: list[StagedInputFile] = []
    sidecar_by_path: dict[str, StagedInputFile] = {}

    for item in sorted_files:
        rel_str = item.relative_path.as_posix()
        if rel_str in seen_paths:
            msg = f"Duplicate staged input file path {rel_str!r}"
            raise ValueError(msg)
        seen_paths.add(rel_str)
        if item.is_sidecar:
            sidecar_by_path[rel_str] = item
        else:
            primary_files.append(item)

    if not primary_files:
        msg = "At least one primary (non-sidecar) input file is required"
        raise ValueError(msg)

    units: list[tuple[StagedInputFile, ...]] = []
    matched_sidecars: set[str] = set()
    for primary in primary_files:
        primary_str = primary.relative_path.as_posix()
        unit_items = [primary]
        for suffix in sidecar_suffixes:
            sidecar_key = f"{primary_str}{suffix}"
            sidecar_file = sidecar_by_path.get(sidecar_key)
            if sidecar_file is not None:
                unit_items.append(sidecar_file)
                matched_sidecars.add(sidecar_key)
        units.append(tuple(unit_items))

    orphan_sidecars = sorted(set(sidecar_by_path) - matched_sidecars)
    if orphan_sidecars:
        msg = f"Unmatched sidecar file(s) with no corresponding primary input: {', '.join(orphan_sidecars)}"
        raise ValueError(msg)

    return units


def _build_chunk(chunk_index: int, units: Sequence[tuple[StagedInputFile, ...]]) -> InputChunk:
    """Create an :class:`InputChunk` from one or more atomic file units.

    :param int chunk_index: zero-based chunk index
    :param Sequence[tuple[StagedInputFile, ...]] units: atomic primary/sidecar units assigned to the chunk
    :return InputChunk: immutable chunk summary
    """
    flat_files = tuple(item for unit in units for item in unit)
    total_bytes = sum(item.size_bytes for item in flat_files)
    return InputChunk(
        chunk_index=chunk_index,
        files=flat_files,
        data_file_count=len(units),
        total_bytes=total_bytes,
    )


def plan_chunks(
    files: Sequence[StagedInputFile],
    *,
    max_files_per_chunk: int,
    sidecar_suffixes: tuple[str, ...] = (),
    splittable: bool = True,
    reserved_slots: int = 0,
) -> list[InputChunk]:
    """Partition staged input files into CTS job chunks without splitting atomic sidecar groups.

    :param Sequence[StagedInputFile] files: staged input files to partition
    :param int max_files_per_chunk: maximum total files (data plus sidecars plus ``reserved_slots``) per job
    :param tuple[str, ...] sidecar_suffixes: sidecar suffixes that must stay grouped with their primary file
    :param bool splittable: when ``False``, place all inputs in a single chunk up to ``MAX_INPUT_FILES_PER_JOB``
    :param int reserved_slots: extra per-job file slots reserved outside ``files`` (such as ``dlt_conf`` files)
    :return list[InputChunk]: ordered list of planned job chunks
    :raises ValueError: if limits are invalid, a unit exceeds the effective limit, or an unsplittable run is too large
    """
    effective_limit = _validate_chunk_limits(files, max_files_per_chunk, reserved_slots)
    units = _group_atomic_units(files, sidecar_suffixes)

    if not splittable:
        total_files = sum(len(unit) for unit in units)
        max_unsplittable = MAX_INPUT_FILES_PER_JOB - reserved_slots
        if total_files > max_unsplittable:
            msg = (
                f"Unsplittable ingest requires {total_files} input file(s) plus {reserved_slots} reserved slot(s), "
                f"exceeding CTS limit {MAX_INPUT_FILES_PER_JOB}"
            )
            raise ValueError(msg)
        return [_build_chunk(0, units)]

    chunks: list[InputChunk] = []
    current_units: list[tuple[StagedInputFile, ...]] = []
    current_count = 0

    for unit in units:
        if len(unit) > effective_limit:
            primary_name = unit[0].relative_path.as_posix()
            msg = (
                f"Atomic input unit for {primary_name!r} has {len(unit)} file(s), "
                f"exceeding effective chunk limit {effective_limit}"
            )
            raise ValueError(msg)
        if current_units and current_count + len(unit) > effective_limit:
            chunks.append(_build_chunk(len(chunks), current_units))
            current_units = []
            current_count = 0
        current_units.append(unit)
        current_count += len(unit)

    if current_units:
        chunks.append(_build_chunk(len(chunks), current_units))

    return chunks
