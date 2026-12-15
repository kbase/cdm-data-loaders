"""Unit and integration tests for ``cdm_data_loaders.core.cts.submit``."""

import json
from datetime import UTC, datetime
from functools import partial
from http import HTTPStatus
from pathlib import Path, PurePosixPath
from typing import Any, Final

import httpx
import pytest
from pydantic import ValidationError

from cdm_data_loaders.core.cts import submit
from cdm_data_loaders.core.cts.chunking import InputChunk, StagedInputFile
from cdm_data_loaders.core.cts.collect import load_job_ids
from cdm_data_loaders.core.cts.profiles import get_ingest_profile
from cdm_data_loaders.core.cts.submit import (
    DEFAULT_CLUSTER,
    IngestSubmitRequest,
    SubmissionManifest,
    build_job_submission,
    discover_dlt_conf_files,
    discover_local_inputs,
    discover_s3_inputs,
    run_ingest_submit,
    stage_dlt_conf,
    stage_inputs,
)
from cdm_data_loaders.io.cts.client import CtsClient
from cdm_data_loaders.io.cts.models import CtsS3File
from cdm_data_loaders.io.s3 import object_utils
from cdm_data_loaders.io.s3.object_utils import get_object_crc64nvme, list_objects, put_object_bytes
from tests.helpers.fixtures_cts import (
    TEST_CTS_BASE_URL as TEST_BASE_URL,
)
from tests.helpers.fixtures_cts import (
    TEST_CTS_BEARER_VAL as TEST_BEARER_VAL,
)
from tests.helpers.paths_and_constants import ALT_BUCKET as CTS_BUCKET
from tests.helpers.paths_and_constants import TEST_BUCKET as LAKE_BUCKET

CTS_INPUT_URI: Final[str] = f"s3://{CTS_BUCKET}/ingest_staging"
CTS_OUTPUT_URI: Final[str] = f"s3://{CTS_BUCKET}/ingest_output"
TEST_IMAGE: Final[str] = "ghcr.io/kbase/cdm-data-loaders:0.1.14"
TEST_RUN_ID: Final[str] = "20261215T060000Z_deadbeef"
EXPECTED_FOUR_FILES: Final[int] = 4
EXPECTED_TWO_CONTAINERS: Final[int] = 2
REQUESTED_FOUR_CONTAINERS: Final[int] = 4


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        pytest.param({"cts_input_dir": "/local/staging"}, "String should match pattern", id="non-s3-cts-input"),
        pytest.param({"cts_output_dir": "/local/output"}, "String should match pattern", id="non-s3-cts-output"),
        pytest.param({"run_id": "../escape"}, "String should match pattern", id="invalid-run-id-traversal"),
        pytest.param({"run_id": "bad/slash"}, "String should match pattern", id="invalid-run-id-slash"),
        pytest.param(
            {"dlt_conf_dir": Path("/nonexistent/dlt_conf")}, "Path does not point to a directory", id="missing-dlt-conf"
        ),
        pytest.param({"runtime": 0}, "greater than 0", id="zero-runtime"),
        pytest.param({"runtime": -5}, "greater than 0", id="negative-runtime"),
        pytest.param({"file_glob": "/abs/*.xml"}, "relative file pattern", id="abs-file-glob"),
        pytest.param({"file_glob": "../bad.xml"}, "relative file pattern", id="traversal-file-glob"),
        pytest.param(
            {"dlt_conf_dir": "__TMP_PATH__", "num_containers": 2},
            "Cannot combine --dlt-conf-dir with --num-containers > 1",
            id="dlt-conf-with-multi-container",
        ),
    ],
)
def test_ingest_submit_request_validation_errors(
    tmp_path: Path,
    overrides: dict[str, Any],
    match: str,
) -> None:
    """Reject invalid S3 URIs, run IDs, runtimes, file globs, missing dlt_conf dirs, and multi-container dlt_conf."""
    resolved_overrides = {key: (tmp_path if val == "__TMP_PATH__" else val) for key, val in overrides.items()}
    params: dict[str, Any] = {
        "input_dir": "/data/input",
        "ingest_type": "uniprot",
        "cts_input_dir": CTS_INPUT_URI,
        "cts_output_dir": CTS_OUTPUT_URI,
        "image": TEST_IMAGE,
        **resolved_overrides,
    }
    with pytest.raises(ValidationError, match=match):
        IngestSubmitRequest(**params)


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        pytest.param({"run_id": "../bad"}, "String should match pattern", id="invalid-run-id"),
        pytest.param({"cts_input_dir": "/local/in"}, "String should match pattern", id="non-s3-cts-input"),
        pytest.param({"cts_output_dir": "/local/out"}, "String should match pattern", id="non-s3-cts-output"),
    ],
)
def test_submission_manifest_rejects_invalid_run_id_and_uris(
    overrides: dict[str, Any],
    match: str,
) -> None:
    """Reject invalid run_id patterns and non-S3 staging/output URIs on SubmissionManifest."""
    params: dict[str, Any] = {
        "run_id": TEST_RUN_ID,
        "ingest_type": "uniprot",
        "cli_command": "uniprot",
        "cluster": DEFAULT_CLUSTER,
        "image": TEST_IMAGE,
        "cts_input_dir": CTS_INPUT_URI,
        "cts_output_dir": CTS_OUTPUT_URI,
        "created_at": datetime.now(UTC),
        **overrides,
    }
    with pytest.raises(ValidationError, match=match):
        SubmissionManifest(**params)


@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("rel_files", "glob_pattern", "sidecar_suffixes", "splittable", "preserve_hierarchy", "expected_pairs"),
    [
        pytest.param(
            ["root.xml.gz", "sub/nested.xml.gz", "sub/ignore.txt"],
            "**/*.xml.gz",
            (),
            True,
            True,
            [("root.xml.gz", False), ("sub/nested.xml.gz", False)],
            id="root-and-nested-globstar",
        ),
        pytest.param(
            ["pubmed26n0001.xml.gz", "pubmed26n0001.xml.gz.md5", "notes.txt"],
            "*.xml.gz",
            (".md5",),
            True,
            False,
            [("pubmed26n0001.xml.gz", False), ("pubmed26n0001.xml.gz.md5", True)],
            id="sidecar-pairing",
        ),
        pytest.param(
            ["pubmed26n0001.xml.gz", "pubmed26n0001.xml.gz.md5"],
            "*",
            (".md5",),
            True,
            False,
            [("pubmed26n0001.xml.gz", False), ("pubmed26n0001.xml.gz.md5", True)],
            id="broad-glob-keeps-sidecar-flag",
        ),
        pytest.param(
            ["archaea.tsv", "auxillary_files/workbook.xlsx"],
            "*.tsv",
            (),
            False,
            True,
            [("archaea.tsv", False), ("auxillary_files/workbook.xlsx", False)],
            id="unsplittable-captures-full-tree",
        ),
    ],
)
def test_discover_local_and_s3_inputs_parity(
    tmp_path: Path,
    rel_files: list[str],
    glob_pattern: str,
    sidecar_suffixes: tuple[str, ...],
    *,
    splittable: bool,
    preserve_hierarchy: bool,
    expected_pairs: list[tuple[str, bool]],
) -> None:
    """Produce identical discovery results across local directories and S3 prefixes."""
    local_root = tmp_path / "inputs"
    for rel in rel_files:
        file_path = local_root / rel
        file_path.parent.mkdir(parents=True, exist_ok=True)
        payload = f"content-for-{rel}".encode()
        file_path.write_bytes(payload)
        put_object_bytes(payload, f"s3://{LAKE_BUCKET}/raw/ds/{rel}")

    local_res = discover_local_inputs(
        local_root,
        file_glob=glob_pattern,
        sidecar_suffixes=sidecar_suffixes,
        splittable=splittable,
        preserve_hierarchy=preserve_hierarchy,
    )
    s3_res = discover_s3_inputs(
        f"s3://{LAKE_BUCKET}/raw/ds",
        file_glob=glob_pattern,
        sidecar_suffixes=sidecar_suffixes,
        splittable=splittable,
        preserve_hierarchy=preserve_hierarchy,
    )
    assert [(item.relative_path.as_posix(), item.is_sidecar) for item in local_res] == expected_pairs
    assert [(item.relative_path.as_posix(), item.is_sidecar) for item in s3_res] == expected_pairs


@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("source_mode", "preserve_hierarchy", "should_raise"),
    [
        pytest.param("local", False, True, id="local-flattened-collision-fails"),
        pytest.param("local", True, False, id="local-hierarchy-allows-same-basename"),
        pytest.param("s3", False, True, id="s3-flattened-collision-fails"),
        pytest.param("s3", True, False, id="s3-hierarchy-allows-same-basename"),
    ],
)
def test_discover_inputs_flattened_basename_collision(
    tmp_path: Path,
    source_mode: str,
    *,
    preserve_hierarchy: bool,
    should_raise: bool,
) -> None:
    """Detect basename collisions only when preserve_hierarchy is False."""
    rel_paths = ("dir_a/part.xml", "dir_b/part.xml")
    if source_mode == "local":
        for rel in rel_paths:
            path = tmp_path / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("x", encoding="utf-8")

        discover_fn = partial(
            discover_local_inputs,
            tmp_path,
            file_glob="**/*.xml",
            preserve_hierarchy=preserve_hierarchy,
        )
    else:
        for rel in rel_paths:
            put_object_bytes(b"x", f"s3://{LAKE_BUCKET}/raw/{rel}")

        discover_fn = partial(
            discover_s3_inputs,
            f"s3://{LAKE_BUCKET}/raw",
            file_glob="**/*.xml",
            preserve_hierarchy=preserve_hierarchy,
        )

    if should_raise:
        with pytest.raises(ValueError, match="Flattened /input_dir mount would overwrite"):
            discover_fn()
    else:
        assert len(discover_fn()) == len(rel_paths)


@pytest.mark.parametrize(
    ("setup_kind", "exc_cls", "match"),
    [
        pytest.param("missing", FileNotFoundError, "does not exist", id="missing-dir"),
        pytest.param("file", NotADirectoryError, "not a directory", id="file-not-directory"),
        pytest.param("empty", ValueError, "No input files matched", id="empty-dir"),
    ],
)
def test_discover_local_inputs_missing_or_empty_errors(
    tmp_path: Path,
    setup_kind: str,
    exc_cls: type[Exception],
    match: str,
) -> None:
    """Raise clear errors for missing directory, file-as-directory, or empty glob match."""
    if setup_kind == "missing":
        target = tmp_path / "missing"
    elif setup_kind == "file":
        target = tmp_path / "file.txt"
        target.write_text("hi", encoding="utf-8")
    else:
        target = tmp_path / "empty"
        target.mkdir()

    with pytest.raises(exc_cls, match=match):
        discover_local_inputs(target, file_glob="*.xml")


@pytest.mark.usefixtures("mock_s3_client")
def test_stage_inputs_idempotent_local_and_s3(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stage local and S3 files with CRC64NVME and skip redundant transfers when checksums match."""
    local_dir = tmp_path / "local"
    local_dir.mkdir()
    (local_dir / "part_1.xml.gz").write_bytes(b"local-payload")
    put_object_bytes(b"s3-payload", f"s3://{LAKE_BUCKET}/raw/part_2.xml.gz")

    discovered = [
        *discover_local_inputs(local_dir, file_glob="*.xml.gz"),
        *discover_s3_inputs(f"s3://{LAKE_BUCKET}/raw", file_glob="*.xml.gz"),
    ]
    staged_first = stage_inputs(discovered, cts_input_dir=CTS_INPUT_URI, run_id=TEST_RUN_ID)
    assert all(item.s3_file.crc64nvme is not None for item in staged_first)
    assert get_object_crc64nvme(f"s3://{staged_first[0].s3_file.file}") == staged_first[0].s3_file.crc64nvme

    def _fail_upload(*_args: object, **_kwargs: object) -> None:
        msg = "upload_file should not be called when CRC64NVME matches"
        raise AssertionError(msg)

    def _fail_copy(*_args: object, **_kwargs: object) -> str:
        msg = "copy_and_verify_object should not be called when CRC64NVME matches"
        raise AssertionError(msg)

    monkeypatch.setattr(submit, "upload_file", _fail_upload)
    monkeypatch.setattr(object_utils, "copy_and_verify_object", _fail_copy)

    staged_second = stage_inputs(discovered, cts_input_dir=CTS_INPUT_URI, run_id=TEST_RUN_ID)
    assert [item.s3_file for item in staged_second] == [item.s3_file for item in staged_first]


@pytest.mark.usefixtures("mock_s3_client")
def test_stage_dlt_conf_and_discovery(tmp_path: Path) -> None:
    """Discover recognized dlt/PyIceberg configs and stage them under conf_root/dlt_conf/."""
    conf_dir = tmp_path / "conf"
    conf_dir.mkdir()
    with pytest.raises(ValueError, match="No recognized dlt/PyIceberg config files"):
        discover_dlt_conf_files(conf_dir)

    (conf_dir / "config.toml").write_text("[runtime]\nlog_level = 'INFO'\n", encoding="utf-8")
    (conf_dir / ".pyiceberg.yaml").write_text("catalog: {}\n", encoding="utf-8")
    (conf_dir / "ignored.txt").write_text("ignore", encoding="utf-8")

    conf_files = discover_dlt_conf_files(conf_dir)
    staged = stage_dlt_conf(conf_files, cts_input_dir=CTS_INPUT_URI, run_id=TEST_RUN_ID)
    assert [item.relative_path.as_posix() for item in staged] == ["dlt_conf/config.toml", "dlt_conf/.pyiceberg.yaml"]
    assert all(f"{TEST_RUN_ID}/conf_root/dlt_conf/" in item.s3_file.file for item in staged)
    assert all(item.s3_file.crc64nvme is not None for item in staged)


@pytest.mark.parametrize(
    ("ingest_type", "requested_containers", "has_dlt_conf", "expected_containers", "expected_roots"),
    [
        pytest.param(
            "uniprot",
            REQUESTED_FOUR_CONTAINERS,
            False,
            EXPECTED_TWO_CONTAINERS,
            None,
            id="uniprot-clamps-containers-no-roots",
        ),
        pytest.param(
            "uniprot",
            1,
            True,
            1,
            [f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/conf_root"],
            id="uniprot-with-dlt-conf-only-conf-root",
        ),
        pytest.param(
            "gtdb",
            EXPECTED_TWO_CONTAINERS,
            False,
            EXPECTED_TWO_CONTAINERS,
            [f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/data"],
            id="gtdb-preserves-data-hierarchy",
        ),
        pytest.param(
            "gtdb",
            1,
            True,
            1,
            [
                f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/data",
                f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/conf_root",
            ],
            id="gtdb-with-dlt-conf-non-overlapping-roots",
        ),
    ],
)
def test_build_job_submission_matrix(
    ingest_type: str,
    requested_containers: int,
    *,
    has_dlt_conf: bool,
    expected_containers: int,
    expected_roots: list[str] | None,
) -> None:
    """Build CTS job payloads with clamped containers, declobber, and non-overlapping input_roots."""
    profile = get_ingest_profile(ingest_type)
    chunk = InputChunk(
        chunk_index=0,
        files=(
            StagedInputFile(
                relative_path=PurePosixPath("sub/file1.dat"),
                s3_file=CtsS3File(file=f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/data/sub/file1.dat"),
                size_bytes=10,
            ),
            StagedInputFile(
                relative_path=PurePosixPath("sub/file2.dat"),
                s3_file=CtsS3File(file=f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/data/sub/file2.dat"),
                size_bytes=20,
            ),
        ),
        data_file_count=EXPECTED_TWO_CONTAINERS,
        total_bytes=30,
    )
    dlt_conf = (
        [
            StagedInputFile(
                relative_path=PurePosixPath("dlt_conf/config.toml"),
                s3_file=CtsS3File(file=f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/conf_root/dlt_conf/config.toml"),
                size_bytes=12,
            )
        ]
        if has_dlt_conf
        else []
    )
    request = IngestSubmitRequest(
        input_dir="/data/input",
        ingest_type=ingest_type,
        cts_input_dir=CTS_INPUT_URI,
        cts_output_dir=CTS_OUTPUT_URI,
        image=TEST_IMAGE,
        num_containers=requested_containers,
        extra_args=("--buffer-size", "500"),
    )
    submission = build_job_submission(chunk, request, profile, run_id=TEST_RUN_ID, dlt_conf_files=dlt_conf)
    assert submission.num_containers == expected_containers
    assert submission.params.declobber is (expected_containers > 1)
    assert submission.input_roots == expected_roots
    assert submission.output_dir == f"{CTS_BUCKET}/ingest_output/{TEST_RUN_ID}/chunk_000/"
    assert submission.cluster == DEFAULT_CLUSTER
    assert submission.params.args[:2] == ["pipeline", profile.cli_command]
    assert "--log-config-file" in submission.params.args
    assert "/app/logger_config.json" in submission.params.args
    assert "--buffer-size" in submission.params.args


@pytest.mark.parametrize(
    ("ingest_type", "overrides", "match"),
    [
        pytest.param("xsv", {}, "--dataset-name is required", id="generic-type-requires-dataset-name"),
        pytest.param("uniprot", {"extra_args": ("--bad=value",)}, "disallowed by CTS", id="invalid-extra-arg-rejected"),
    ],
)
def test_build_job_submission_validation_errors(ingest_type: str, overrides: dict[str, Any], match: str) -> None:
    """Reject missing dataset_name on generic ingest types and invalid CTS container args."""
    profile = get_ingest_profile(ingest_type)
    chunk = InputChunk(
        chunk_index=0,
        files=(
            StagedInputFile(
                relative_path=PurePosixPath("a.tsv"),
                s3_file=CtsS3File(file=f"{CTS_BUCKET}/ingest_staging/{TEST_RUN_ID}/data/a.tsv"),
                size_bytes=5,
            ),
        ),
        data_file_count=1,
        total_bytes=5,
    )
    request = IngestSubmitRequest(
        input_dir="/data/input",
        ingest_type=ingest_type,
        cts_input_dir=CTS_INPUT_URI,
        cts_output_dir=CTS_OUTPUT_URI,
        image=TEST_IMAGE,
        **overrides,
    )
    with pytest.raises(ValueError, match=match):
        build_job_submission(chunk, request, profile, run_id=TEST_RUN_ID)


@pytest.mark.usefixtures("mock_s3_client")
def test_run_ingest_submit_dry_run_makes_no_writes_or_http_calls(tmp_path: Path) -> None:
    """Plan discovery and chunks under dry_run without uploading S3 objects or requiring CtsClient."""
    for idx in range(EXPECTED_FOUR_FILES):
        (tmp_path / f"part_{idx}.xml.gz").write_bytes(b"xml")

    request = IngestSubmitRequest(
        input_dir=str(tmp_path),
        ingest_type="uniprot_cdm",
        cts_input_dir=CTS_INPUT_URI,
        cts_output_dir=CTS_OUTPUT_URI,
        image=TEST_IMAGE,
        max_files_per_chunk=2,
        run_id=TEST_RUN_ID,
        dry_run=True,
    )
    manifest = run_ingest_submit(None, request)
    assert manifest.run_id == TEST_RUN_ID
    assert manifest.submitted_jobs == ()
    assert manifest.failed_chunks == ()
    assert list_objects(CTS_INPUT_URI) == []


@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("fail_second_chunk", "expected_submitted", "expected_failed"),
    [
        pytest.param(False, ["job-000", "job-001"], [], id="all-chunks-submitted"),
        pytest.param(True, ["job-000"], [1], id="partial-failure-preserves-first-job"),
    ],
)
def test_run_ingest_submit_and_step2_manifest_roundtrip(
    tmp_path: Path,
    *,
    fail_second_chunk: bool,
    expected_submitted: list[str],
    expected_failed: list[int],
) -> None:
    """Submit chunks to CTS, preserve partial successes, scrub secrets, and feed Step 2 load_job_ids."""
    for idx in range(3):
        (tmp_path / f"pubmed_{idx}.xml.gz").write_bytes(b"pubmed")
        (tmp_path / f"pubmed_{idx}.xml.gz.md5").write_bytes(b"md5sum")

    captured_payloads: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/services/cts/jobs"
        assert request.headers["Authorization"] == f"Bearer {TEST_BEARER_VAL}"
        payload = json.loads(request.content.decode("utf-8"))
        idx = len(captured_payloads)
        captured_payloads.append(payload)
        if fail_second_chunk and idx == 1:
            return httpx.Response(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                json={"error": {"appcode": 60000, "message": "CTS scheduler unavailable"}},
            )
        return httpx.Response(HTTPStatus.OK, json={"job_id": f"job-{idx:03d}"})

    submit_request = IngestSubmitRequest(
        input_dir=str(tmp_path),
        ingest_type="pubmed",
        cts_input_dir=CTS_INPUT_URI,
        cts_output_dir=CTS_OUTPUT_URI,
        image=TEST_IMAGE,
        max_files_per_chunk=4,
        run_id=TEST_RUN_ID,
    )
    transport = httpx.MockTransport(handler)
    with CtsClient(TEST_BEARER_VAL, base_url=TEST_BASE_URL, transport=transport, max_retries=1) as cts_client:
        manifest = run_ingest_submit(cts_client, submit_request)

    assert [entry.job_id for entry in manifest.submitted_jobs] == expected_submitted
    assert [entry.chunk_index for entry in manifest.failed_chunks] == expected_failed
    manifest_json = manifest.model_dump_json()
    assert TEST_BEARER_VAL not in manifest_json

    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(manifest_json, encoding="utf-8")
    assert load_job_ids([], manifest_file) == expected_submitted
