"""Unit tests for ``cdm_data_loaders.core.cts.chunking``."""

from collections.abc import Callable
from pathlib import PurePosixPath
from typing import Final

import pytest
from pydantic import ValidationError

from cdm_data_loaders.core.cts.chunking import (
    InputChunk,
    StagedInputFile,
    plan_chunks,
)
from cdm_data_loaders.io.cts.models import MAX_INPUT_FILES_PER_JOB, CtsS3File

BUCKET_PREFIX: Final[str] = "test-cts/staging/run1/data"
THREE_CHUNKS: Final[int] = 3
FIVE_UNSPLITTABLE_FILES: Final[int] = 5


def _make_staged(rel_path: str, *, size_bytes: int = 100, is_sidecar: bool = False) -> StagedInputFile:
    """Construct a ``StagedInputFile`` fixture item."""
    return StagedInputFile(
        relative_path=PurePosixPath(rel_path),
        s3_file=CtsS3File(file=f"{BUCKET_PREFIX}/{rel_path}"),
        size_bytes=size_bytes,
        is_sidecar=is_sidecar,
    )


@pytest.mark.parametrize(
    ("file_count", "max_per_chunk", "reserved_slots", "splittable", "expected_chunk_sizes"),
    [
        pytest.param(5, 2, 0, True, [2, 2, 1], id="greedy-split-with-remainder"),
        pytest.param(4, 4, 0, True, [4], id="exact-single-chunk"),
        pytest.param(5, 3, 1, True, [2, 2, 1], id="reserved-slots-reduce-effective-limit"),
        pytest.param(1, 10, 0, True, [1], id="single-file"),
        pytest.param(FIVE_UNSPLITTABLE_FILES, 2, 0, False, [FIVE_UNSPLITTABLE_FILES], id="unsplittable-single-chunk"),
    ],
)
def test_plan_chunks_partitions_primary_files(
    file_count: int,
    max_per_chunk: int,
    reserved_slots: int,
    *,
    splittable: bool,
    expected_chunk_sizes: list[int],
) -> None:
    """Partition primary files into contiguous chunks bounded by effective limit or one unsplittable chunk."""
    files = [_make_staged(f"part_{idx:03d}.xml.gz", size_bytes=10 + idx) for idx in range(file_count)]
    chunks = plan_chunks(
        files,
        max_files_per_chunk=max_per_chunk,
        splittable=splittable,
        reserved_slots=reserved_slots,
    )
    assert [chunk.chunk_index for chunk in chunks] == list(range(len(expected_chunk_sizes)))
    assert [len(chunk.files) for chunk in chunks] == expected_chunk_sizes
    assert [chunk.data_file_count for chunk in chunks] == expected_chunk_sizes
    assert sum(chunk.total_bytes for chunk in chunks) == sum(item.size_bytes for item in files)


def test_plan_chunks_keeps_sidecars_atomic_with_primary() -> None:
    """Never split a primary file from its sidecar across chunk boundaries."""
    files = [
        _make_staged("a.xml.gz", size_bytes=100),
        _make_staged("a.xml.gz.md5", size_bytes=32, is_sidecar=True),
        _make_staged("b.xml.gz", size_bytes=200),
        _make_staged("b.xml.gz.md5", size_bytes=32, is_sidecar=True),
        _make_staged("c.xml.gz", size_bytes=300),
        _make_staged("c.xml.gz.md5", size_bytes=32, is_sidecar=True),
    ]
    # Limit=3 allows at most one pair (2 files) per chunk because adding another pair makes 4 > 3.
    chunks = plan_chunks(
        files,
        max_files_per_chunk=3,
        sidecar_suffixes=(".md5",),
    )
    assert len(chunks) == THREE_CHUNKS
    for chunk, expected_stem in zip(chunks, ("a", "b", "c"), strict=True):
        assert [item.relative_path.as_posix() for item in chunk.files] == [
            f"{expected_stem}.xml.gz",
            f"{expected_stem}.xml.gz.md5",
        ]
        assert chunk.data_file_count == 1


@pytest.mark.parametrize(
    ("files_factory", "kwargs", "match"),
    [
        pytest.param(list, {"max_files_per_chunk": 10}, "empty file list", id="empty-files"),
        pytest.param(
            lambda: [_make_staged("a.xml")],
            {"max_files_per_chunk": 0},
            f"between 1 and {MAX_INPUT_FILES_PER_JOB}",
            id="max-files-zero",
        ),
        pytest.param(
            lambda: [_make_staged("a.xml")],
            {"max_files_per_chunk": MAX_INPUT_FILES_PER_JOB + 1},
            f"between 1 and {MAX_INPUT_FILES_PER_JOB}",
            id="max-files-over-cts-limit",
        ),
        pytest.param(
            lambda: [_make_staged("a.xml")],
            {"max_files_per_chunk": 2, "reserved_slots": 2},
            "leaves no room",
            id="reserved-slots-exhaust-limit",
        ),
        pytest.param(
            lambda: [_make_staged("a.xml"), _make_staged("a.xml")],
            {"max_files_per_chunk": 10},
            "Duplicate staged input file path",
            id="duplicate-path",
        ),
        pytest.param(
            lambda: [_make_staged("a.xml.md5", is_sidecar=True)],
            {"max_files_per_chunk": 10, "sidecar_suffixes": (".md5",)},
            "At least one primary",
            id="only-sidecars",
        ),
        pytest.param(
            lambda: [_make_staged("a.xml"), _make_staged("orphan.xml.md5", is_sidecar=True)],
            {"max_files_per_chunk": 10, "sidecar_suffixes": (".md5",)},
            "Unmatched sidecar file",
            id="orphan-sidecar",
        ),
        pytest.param(
            lambda: [_make_staged("a.xml.gz"), _make_staged("a.xml.gz.md5", is_sidecar=True)],
            {"max_files_per_chunk": 1, "sidecar_suffixes": (".md5",)},
            "exceeding effective chunk limit",
            id="atomic-unit-exceeds-limit",
        ),
        pytest.param(
            lambda: [_make_staged(f"f_{idx:05d}.tsv") for idx in range(MAX_INPUT_FILES_PER_JOB)],
            {"max_files_per_chunk": 100, "splittable": False, "reserved_slots": 1},
            "exceeding CTS limit",
            id="unsplittable-over-cts-limit",
        ),
    ],
)
def test_plan_chunks_validation_errors(
    files_factory: Callable[[], list[StagedInputFile]],
    kwargs: dict[str, object],
    match: str,
) -> None:
    """Raise ValueError on invalid chunk limits, duplicates, orphan sidecars, or oversized units/batches."""
    with pytest.raises(ValueError, match=match):
        plan_chunks(files_factory(), **kwargs)  # type: ignore[arg-type]


def test_input_chunk_rejects_empty_files() -> None:
    """Reject InputChunk construction with an empty files tuple."""
    with pytest.raises(ValidationError, match="at least 1 item"):
        InputChunk(chunk_index=0, files=(), data_file_count=1, total_bytes=0)
