"""Unit tests for ``cdm_data_loaders.io.cts.models``."""

from datetime import UTC, datetime, timedelta, timezone
from typing import Any, Final

import pytest
from pydantic import ValidationError

from cdm_data_loaders.io.cts.models import (
    INPUT_MOUNT,
    MAX_INPUT_FILES_PER_JOB,
    MAX_LIST_JOBS_LIMIT,
    OUTPUT_MOUNT,
    CtsJobFilter,
    CtsJobParameters,
    CtsJobRecord,
    CtsJobState,
    CtsJobSubmission,
    CtsS3File,
)
from tests.helpers.fixtures_cts import build_cts_job_payload

VALID_CRC64NVME: Final[str] = "4ekt2WB1KO4="
EXPECTED_CONTAINERS: Final[int] = 2
TEST_LIMIT_50: Final[int] = 50
PLUS_TWO_TZ: Final[timezone] = timezone(timedelta(hours=2))


@pytest.mark.parametrize(
    ("raw_input", "expected_file", "expected_crc"),
    [
        pytest.param(
            {"file": "cts/staging/file.xml.gz", "crc64nvme": VALID_CRC64NVME},
            "cts/staging/file.xml.gz",
            VALID_CRC64NVME,
            id="mapping-with-crc",
        ),
        pytest.param(
            {"file": "cts/staging/dir with space/file .tsv"},
            "cts/staging/dir with space/file .tsv",
            None,
            id="mapping-spaces-no-crc",
        ),
        pytest.param(
            "cts/staging/bare.xml.gz",
            "cts/staging/bare.xml.gz",
            None,
            id="bare-str-coercion",
        ),
    ],
)
def test_cts_s3_file_accepts_valid_paths(
    raw_input: dict[str, Any] | str,
    expected_file: str,
    expected_crc: str | None,
) -> None:
    """Accept valid scheme-free S3 paths from mappings or bare strings with optional CRC64NVME."""
    item = CtsS3File.model_validate(raw_input)
    assert item.file == expected_file
    assert item.crc64nvme == expected_crc


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param({"file": ""}, "No path found", id="empty-path"),
        pytest.param({"file": "   "}, "No path found", id="blank-path"),
        pytest.param({"file": "s3://cts/a.txt"}, "URI scheme is not allowed", id="s3-scheme-rejected"),
        pytest.param({"file": "/cts/a.txt"}, "must start with the bucket name", id="leading-slash"),
        pytest.param({"file": "   /a.txt"}, "non-empty bucket name", id="whitespace-bucket"),
        pytest.param({"file": "cts"}, "Could not parse out bucket and key", id="bucket-only"),
        pytest.param({"file": "cts/"}, "Could not parse out bucket and key", id="empty-key"),
        pytest.param({"file": "cts/a.txt", "crc64nvme": "short"}, "at least 12 characters", id="short-crc"),
        pytest.param({"file": "cts/a.txt", "crc64nvme": "too_long_crc_val"}, "at most 12 characters", id="long-crc"),
    ],
)
def test_cts_s3_file_rejects_invalid_inputs(kwargs: dict[str, Any], match: str) -> None:
    """Reject scheme-prefixed, blank, malformed S3 paths, and invalid CRC64NVME lengths."""
    with pytest.raises(ValidationError, match=match):
        CtsS3File(**kwargs)


@pytest.mark.parametrize(
    ("payload", "expected_body"),
    [
        pytest.param(
            {
                "cluster": "perlmutter-jaws",
                "image": "ghcr.io/kbase/cdm-data-loaders:0.1.13",
                "params": CtsJobParameters(
                    declobber=True,
                    args=["pipeline", "uniprot", {"type": "container_number"}],
                    environment={"CDL_LOG_INTERVAL": "1000"},
                ),
                "input_files": [
                    CtsS3File(file="cts/in/a.xml.gz", crc64nvme=VALID_CRC64NVME),
                    "cts/in/b.xml.gz",
                ],
                "output_dir": "cts/out/run1/",
                "num_containers": EXPECTED_CONTAINERS,
                "cpus": 4,
                "gpus": 1,
                "memory": "32GB",
                "runtime": "PT4H",
                "input_roots": ["cts/in"],
            },
            {
                "cluster": "perlmutter-jaws",
                "image": "ghcr.io/kbase/cdm-data-loaders:0.1.13",
                "params": {
                    "input_mount_point": INPUT_MOUNT,
                    "output_mount_point": OUTPUT_MOUNT,
                    "declobber": True,
                    "args": ["pipeline", "uniprot", {"type": "container_number"}],
                    "environment": {"CDL_LOG_INTERVAL": "1000"},
                },
                "input_files": [
                    {"file": "cts/in/a.xml.gz", "crc64nvme": VALID_CRC64NVME},
                    "cts/in/b.xml.gz",
                ],
                "output_dir": "cts/out/run1/",
                "num_containers": EXPECTED_CONTAINERS,
                "cpus": 4,
                "gpus": 1,
                "memory": "32GB",
                "runtime": "PT4H",
                "input_roots": ["cts/in"],
            },
            id="full-fields-with-str-coercion",
        ),
        pytest.param(
            {
                "cluster": "kbase",
                "image": "ghcr.io/kbase/cdm-data-loaders:latest",
                "input_files": [CtsS3File(file="cts/in/a.xml.gz")],
                "output_dir": "cts/out/",
            },
            {
                "cluster": "kbase",
                "image": "ghcr.io/kbase/cdm-data-loaders:latest",
                "params": {
                    "input_mount_point": INPUT_MOUNT,
                    "output_mount_point": OUTPUT_MOUNT,
                    "declobber": False,
                },
                "input_files": ["cts/in/a.xml.gz"],
                "output_dir": "cts/out/",
                "num_containers": 1,
                "cpus": 1,
                "gpus": 0,
                "memory": "16GB",
                "runtime": "PT2H",
            },
            id="minimal-defaults-omits-none",
        ),
    ],
)
def test_cts_job_submission_model_dump(
    payload: dict[str, Any],
    expected_body: dict[str, Any],
) -> None:
    """Serialize CtsJobSubmission cleanly across full/coerced and minimal configurations."""
    assert CtsJobSubmission.model_validate(payload).model_dump(mode="json", exclude_none=True) == expected_body


@pytest.mark.parametrize(
    ("input_files", "expected_serialized"),
    [
        pytest.param(
            ["cts/in/a.xml.gz", "cts/in/b.xml.gz"],
            ["cts/in/a.xml.gz", "cts/in/b.xml.gz"],
            id="bare-str-list",
        ),
        pytest.param(
            ("cts/in/a.xml.gz",),
            ["cts/in/a.xml.gz"],
            id="bare-str-tuple",
        ),
        pytest.param(
            [CtsS3File(file="cts/in/a.xml.gz")],
            ["cts/in/a.xml.gz"],
            id="checksumless-cts-s3-file",
        ),
        pytest.param(
            [
                CtsS3File(file="cts/in/a.xml.gz", crc64nvme=VALID_CRC64NVME),
                "cts/in/b.xml.gz",
                CtsS3File(file="cts/in/c.xml.gz"),
            ],
            [
                {"file": "cts/in/a.xml.gz", "crc64nvme": VALID_CRC64NVME},
                "cts/in/b.xml.gz",
                "cts/in/c.xml.gz",
            ],
            id="mixed-checksummed-and-checksumless",
        ),
    ],
)
def test_cts_job_submission_direct_init_without_checksums(
    input_files: list[CtsS3File | str] | tuple[str, ...],
    expected_serialized: list[str | dict[str, str]],
) -> None:
    """Serialize checksum-less input_files as bare strings and round-trip cleanly."""
    submission = CtsJobSubmission(
        cluster="kbase",
        image="ghcr.io/kbase/cdm-data-loaders:latest",
        input_files=input_files,
        output_dir="cts/out/",
    )
    body = submission.model_dump(mode="json", exclude_none=True)
    assert body["input_files"] == expected_serialized
    assert CtsJobSubmission.model_validate(body).model_dump(mode="json", exclude_none=True) == body


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        pytest.param({"input_files": []}, "at least 1 item", id="empty-input-files"),
        pytest.param(
            {
                "input_files": [CtsS3File(file=f"cts/in/f{i}.txt") for i in range(MAX_INPUT_FILES_PER_JOB + 1)],
            },
            "at most 10000 items",
            id="too-many-input-files",
        ),
        pytest.param({"input_files": "cts/in/a.txt"}, "not allowed as a Sequence value", id="bare-str-sequence"),
        pytest.param({"input_files": [""]}, "No path found", id="bare-str-empty"),
        pytest.param({"input_files": ["/cts/a.txt"]}, "must start with the bucket name", id="bare-str-leading-slash"),
        pytest.param({"input_files": ["cts"]}, "Could not parse out bucket and key", id="bare-str-bucket-only"),
        pytest.param({"input_files": ["s3://cts/a.txt"]}, "URI scheme is not allowed", id="bare-str-bad-scheme"),
        pytest.param({"num_containers": 2}, "cannot exceed len", id="containers-gt-files"),
        pytest.param({"output_dir": "s3://cts/out/"}, "URI scheme is not allowed", id="bad-output-dir"),
        pytest.param({"cluster": "   "}, "at least 1 character", id="blank-cluster"),
        pytest.param({"image": "   "}, "at least 1 character", id="blank-image"),
    ],
)
def test_cts_job_submission_rejects_invalid_constraints(overrides: dict[str, Any], match: str) -> None:
    """Enforce input_files bounds, container count constraint, and valid output_dir."""
    base: dict[str, Any] = {
        "cluster": "kbase",
        "image": "ghcr.io/kbase/cdm-data-loaders:latest",
        "input_files": [CtsS3File(file="cts/in/a.txt")],
        "output_dir": "cts/out/",
    }
    base.update(overrides)
    with pytest.raises(ValidationError, match=match):
        CtsJobSubmission(**base)


@pytest.mark.parametrize(
    ("payload", "expected_input_files", "expected_outputs"),
    [
        pytest.param(
            {
                "id": "job-preview",
                "state": "job_submitted",
                "user": "kbaseuser",
                "job_input": {
                    "cluster": "kbase",
                    "num_containers": 1,
                    "output_dir": "cts/out/",
                    "params": {"input_mount_point": "/input_dir", "output_mount_point": "/output_dir"},
                },
            },
            None,
            None,
            id="job-preview-no-input-files",
        ),
        pytest.param(
            {
                "id": "job-123",
                "state": "complete",
                "user": "kbaseuser",
                "output_file_count": 1,
                "outputs": [{"file": "cts/out/report.txt", "crc64nvme": VALID_CRC64NVME}],
                "job_input": {
                    "cluster": "kbase",
                    "num_containers": 1,
                    "output_dir": "cts/out/",
                    "input_files": [
                        {"file": "cts/in/a.xml.gz", "crc64nvme": VALID_CRC64NVME},
                        "cts/in/b.xml.gz",
                    ],
                    "params": {"input_mount_point": "/input_dir", "output_mount_point": "/output_dir"},
                },
                "admin_meta": {"custom": "value"},
            },
            [
                CtsS3File(file="cts/in/a.xml.gz", crc64nvme=VALID_CRC64NVME),
                CtsS3File(file="cts/in/b.xml.gz"),
            ],
            [CtsS3File(file="cts/out/report.txt", crc64nvme=VALID_CRC64NVME)],
            id="full-job-with-input-files-and-outputs",
        ),
    ],
)
def test_cts_job_record_parses_preview_and_full_job(
    payload: dict[str, Any],
    expected_input_files: list[CtsS3File] | None,
    expected_outputs: list[CtsS3File] | None,
) -> None:
    """Parse CTS GET /jobs previews and GET /jobs/{id} records including typed input_files and outputs."""
    record = CtsJobRecord.model_validate(payload)
    assert record.id == payload["id"]
    assert record.state == payload["state"]
    assert record.job_input.input_files == expected_input_files
    assert record.outputs == expected_outputs


def _make_record(
    *,
    args: object = None,
    transition_times: list[dict[str, Any]] | None = None,
) -> CtsJobRecord:
    """Build a minimal CtsJobRecord with configurable params.args and transition_times."""
    return CtsJobRecord.model_validate(
        build_cts_job_payload(
            cluster="kbase",
            output_dir="cts/out/",
            args=args,
            transition_times=transition_times or [],
            input_file_count=None,
            include_mount_points=False,
        )
    )


@pytest.mark.parametrize(
    ("args", "expected_pipeline"),
    [
        pytest.param(["pipeline", "uniprot", "--dataset-name", "uniprot"], "uniprot", id="standard-pipeline"),
        pytest.param(["pipeline", "gtdb_release", {"type": "container_number"}], "gtdb_release", id="with-dict-arg"),
        pytest.param(["xml_split", "--input-dir", "/input_dir"], None, id="non-pipeline-command"),
        pytest.param(["pipeline"], None, id="missing-pipeline-subcommand"),
        pytest.param(["pipeline", "   "], None, id="blank-pipeline-subcommand"),
        pytest.param(["pipeline", {"type": "container_number"}], None, id="dict-in-pipeline-slot"),
        pytest.param(None, None, id="no-args"),
        pytest.param("not-a-list", None, id="non-list-args"),
    ],
)
def test_cts_job_record_pipeline_name_and_args(args: object, expected_pipeline: str | None) -> None:
    """Extract container args tuple and pipeline command name across valid and non-pipeline layouts."""
    record = _make_record(args=args)
    assert record.pipeline_name == expected_pipeline
    if isinstance(args, list):
        assert record.args == tuple(args)
    else:
        assert record.args == ()


@pytest.mark.parametrize(
    ("transition_times", "expected"),
    [
        pytest.param(
            [
                {"state": "created", "time": "2026-01-01T00:00:00Z"},
                {"state": "complete", "time": "2026-01-01T01:30:00Z"},
            ],
            datetime(2026, 1, 1, 1, 30, 0, tzinfo=UTC),
            id="z-timestamp",
        ),
        pytest.param(
            [{"state": "complete", "time": "2026-01-01T03:30:00+02:00"}],
            datetime(2026, 1, 1, 1, 30, 0, tzinfo=UTC),
            id="offset-timestamp-normalized",
        ),
        pytest.param(
            [{"state": "complete", "time": datetime(2026, 1, 1, 1, 30, 0, tzinfo=UTC)}],
            datetime(2026, 1, 1, 1, 30, 0, tzinfo=UTC),
            id="datetime-object",
        ),
        pytest.param([], None, id="empty-transitions"),
        pytest.param([{"state": "complete", "time": "2026-01-01T01:30:00"}], None, id="naive-timestamp"),
        pytest.param([{"state": "complete", "time": "not-a-date"}], None, id="invalid-timestamp"),
        pytest.param([{"state": "complete", "time": 12345}], None, id="non-string-timestamp"),
    ],
)
def test_cts_job_record_last_update_time(
    transition_times: list[dict[str, Any]],
    expected: datetime | None,
) -> None:
    """Parse latest state transition time as a UTC datetime or return None when unavailable."""
    record = _make_record(transition_times=transition_times)
    assert record.last_update_time == expected


@pytest.mark.parametrize(
    ("kwargs", "expected_after", "expected_before", "expected_states", "expected_limit"),
    [
        pytest.param(
            {},
            None,
            None,
            None,
            MAX_LIST_JOBS_LIMIT,
            id="defaults",
        ),
        pytest.param(
            {
                "after": datetime(2026, 5, 1, 12, 0, tzinfo=PLUS_TWO_TZ),
                "before": datetime(2026, 5, 2, 12, 0, tzinfo=PLUS_TWO_TZ),
                "states": ["complete", CtsJobState.ERROR, "complete"],
                "cluster": "perlmutter-jaws",
                "limit": TEST_LIMIT_50,
            },
            datetime(2026, 5, 1, 10, 0, tzinfo=UTC),
            datetime(2026, 5, 2, 10, 0, tzinfo=UTC),
            (CtsJobState.COMPLETE, CtsJobState.ERROR),
            TEST_LIMIT_50,
            id="custom-multi-state-tz-normalized",
        ),
        pytest.param(
            {"states": "complete", "limit": None},
            None,
            None,
            (CtsJobState.COMPLETE,),
            None,
            id="single-state-unbounded-limit",
        ),
    ],
)
def test_cts_job_filter_defaults_normalization_and_state_coercion(
    kwargs: dict[str, Any],
    expected_after: datetime | None,
    expected_before: datetime | None,
    expected_states: tuple[CtsJobState, ...] | None,
    expected_limit: int | None,
) -> None:
    """Normalize timestamps to UTC and coerce single or deduplicated multi-state filters."""
    job_filter = CtsJobFilter(**kwargs)
    assert job_filter.after == expected_after
    assert job_filter.before == expected_before
    assert job_filter.states == expected_states
    assert job_filter.limit == expected_limit
    assert job_filter.has_arg_filters is False


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param(
            {"after": datetime.fromisoformat("2026-05-01T12:00:00")},
            "timezone info",
            id="naive-after",
        ),
        pytest.param(
            {"before": datetime.fromisoformat("2026-05-01T12:00:00")},
            "timezone info",
            id="naive-before",
        ),
        pytest.param(
            {
                "after": datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
                "before": datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
            },
            "must be strictly before",
            id="after-equals-before",
        ),
        pytest.param(
            {
                "after": datetime(2026, 5, 3, 0, 0, tzinfo=UTC),
                "before": datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
            },
            "must be strictly before",
            id="after-after-before",
        ),
        pytest.param({"states": []}, "at least 1 item", id="empty-states"),
        pytest.param({"states": "not_a_state"}, "Input should be", id="unknown-state"),
        pytest.param({"states": 123}, "valid tuple", id="non-iterable-states"),
        pytest.param({"states": b"complete"}, "valid tuple", id="bytes-states"),
        pytest.param({"states": ["complete", 42]}, "Input should be", id="non-str-state-element"),
        pytest.param({"limit": 0}, "greater than 0", id="zero-limit"),
        pytest.param({"cluster": "   "}, "at least 1 character", id="blank-cluster"),
        pytest.param({"pipeline": "   "}, "at least 1 character", id="blank-pipeline"),
    ],
)
def test_cts_job_filter_rejects_invalid_inputs(
    kwargs: dict[str, Any],
    match: str,
) -> None:
    """Reject naive datetimes, inverted time windows, bad states, and non-positive limits."""
    with pytest.raises(ValidationError, match=match):
        CtsJobFilter(**kwargs)


@pytest.mark.parametrize(
    ("job_args", "job_filter", "expected"),
    [
        pytest.param(
            ["pipeline", "uniprot", "--dataset-name", "uniprot", {"type": "container_number"}],
            CtsJobFilter(pipeline="uniprot"),
            True,
            id="pipeline-match",
        ),
        pytest.param(
            ["pipeline", "gtdb_release", "--dataset-name", "gtdb"],
            CtsJobFilter(pipeline="uniprot"),
            False,
            id="pipeline-mismatch",
        ),
        pytest.param(
            ["xml_split", "--input-dir", "/input_dir"],
            CtsJobFilter(pipeline="xml_split"),
            False,
            id="non-pipeline-does-not-match-pipeline-filter",
        ),
        pytest.param(
            ["pipeline", "uniprot", "--dry-run", "--dataset-name", "uniprot"],
            CtsJobFilter(required_args=("--dry-run", "--dataset-name")),
            True,
            id="required-args-match",
        ),
        pytest.param(
            ["pipeline", "uniprot", "--dataset-name", "uniprot"],
            CtsJobFilter(required_args=("--dry-run",)),
            False,
            id="required-args-missing",
        ),
        pytest.param(
            ["pipeline", "uniprot", "--dataset-name", "uniprot_ref"],
            CtsJobFilter(arg_values={"--dataset-name": "uniprot_ref"}),
            True,
            id="arg-values-split-form",
        ),
        pytest.param(
            ["pipeline", "uniprot", "--dataset-name=uniprot_ref"],
            CtsJobFilter(arg_values={"--dataset-name": "uniprot_ref"}),
            True,
            id="arg-values-equals-form",
        ),
        pytest.param(
            ["pipeline", "uniprot", "--dataset-name", "other"],
            CtsJobFilter(arg_values={"--dataset-name": "uniprot_ref"}),
            False,
            id="arg-values-mismatch",
        ),
        pytest.param(
            ["pipeline", "uniprot", "--dataset-name", {"type": "container_number"}],
            CtsJobFilter(arg_values={"--dataset-name": "uniprot_ref"}),
            False,
            id="arg-values-dict-value-mismatch",
        ),
        pytest.param(
            ["pipeline", "uniprot", "--dataset-name=uniprot_ref", "--loader-file-format", "parquet"],
            CtsJobFilter(
                pipeline="uniprot",
                required_args=("--loader-file-format",),
                arg_values={"--dataset-name": "uniprot_ref", "--loader-file-format": "parquet"},
            ),
            True,
            id="combined-filters-match",
        ),
    ],
)
def test_cts_job_filter_matches_args(
    job_args: list[str | dict[str, Any]],
    job_filter: CtsJobFilter,
    expected: bool,
) -> None:
    """Evaluate pipeline, required_args, and arg_values filters against job container args."""
    record = _make_record(args=job_args)
    assert job_filter.matches_args(record) is expected
    assert job_filter.has_arg_filters is True
