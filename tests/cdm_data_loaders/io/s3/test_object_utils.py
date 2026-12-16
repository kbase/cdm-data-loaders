"""Tests for s3_object utils.py using moto to mock AWS S3."""

import io
import logging
from pathlib import Path
from typing import Any, Final
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError
from types_boto3_s3.client import S3Client

from cdm_data_loaders.io.s3 import object_utils
from cdm_data_loaders.io.s3.object_utils import (
    DEFAULT_EXTRA_ARGS,
    S3RangeReader,
    copy_and_verify_object,
    copy_and_verify_object_if_changed,
    copy_directory,
    copy_object,
    delete_object,
    delete_objects,
    download_file,
    get_existing_object_info,
    get_object_bytes,
    get_object_bytes_if_exists,
    get_object_crc64nvme,
    head_object,
    is_not_found_client_error,
    list_objects,
    object_exists,
    put_object_bytes,
    read_object_range,
    upload_dir,
    upload_file,
    upload_fileobj,
)
from cdm_data_loaders.io.s3.transfer_config import DEFAULT_MULTIPART_THRESHOLD
from cdm_data_loaders.utils.urls import split_s3_path
from tests.cdm_data_loaders.io.s3._helpers import (
    COULD_NOT_PARSE,
    FILES_IN_BUCKETS,
    HTTP_200,
    HTTP_204,
    NO_PATH_FOUND,
    SAMPLE_FILES,
    SIZE_DATA,
    SIZE_HELLO,
    START_WITH_BUCKET_NAME,
    TEST_PROTOCOLS,
    populate_mock_s3,
)
from tests.helpers.paths_and_constants import ALT_BUCKET, BUCKETS, TEST_BUCKET

# split_s3_path
PATH: Final = "path"
TO: Final = "to"
TO_FILE: Final = "to/file.txt"

EXPECTED: Final = {
    "path/to": (PATH, TO),
    "path/to/": (PATH, "to/"),
    "path/to/file.txt": (PATH, TO_FILE),
    "s3://path/to": (PATH, TO),
    "s3://path/to/": (PATH, "to/"),
    "s3://path/to/file.txt": (PATH, TO_FILE),
    "s3a://path/to": (PATH, TO),
    "s3a://path/to/": (PATH, "to/"),
    "s3a://path/to/file.txt": (PATH, TO_FILE),
}

INVALID_PATH_ERRORS: Final = {
    "": NO_PATH_FOUND,
    "/": START_WITH_BUCKET_NAME,
    "/path": START_WITH_BUCKET_NAME,
    "/path/to/file.txt": START_WITH_BUCKET_NAME,
    "path": COULD_NOT_PARSE,
    "path/": COULD_NOT_PARSE,
    "s3://": NO_PATH_FOUND,
    "s3:///": START_WITH_BUCKET_NAME,
    "s3://path": COULD_NOT_PARSE,
    "s3://path/": COULD_NOT_PARSE,
    "s3a://": NO_PATH_FOUND,
    "s3a://path": COULD_NOT_PARSE,
    "s3a://path/": COULD_NOT_PARSE,
}


@pytest.mark.parametrize("invalid_path", list(INVALID_PATH_ERRORS.keys()))
def test_split_s3_path_errors(invalid_path: str) -> None:
    """Ensure that an error is thrown if an invalid s3 path is passed in."""
    with pytest.raises(ValueError, match=INVALID_PATH_ERRORS[invalid_path]):
        split_s3_path(invalid_path)


@pytest.mark.parametrize("valid_path", list(EXPECTED.keys()))
def test_split_s3_path_success(valid_path: str) -> None:
    """Verify that a valid path is correctly split into bucket and key."""
    (bucket, path) = split_s3_path(valid_path)
    assert (bucket, path) == EXPECTED[valid_path]


EXPECTED_ALLOW_BUCKET_ONLY: Final = {
    "path/to": (PATH, TO),
    "path/to/": (PATH, "to/"),
    "path/to/file.txt": (PATH, TO_FILE),
    "path": (PATH, ""),
    "path/": (PATH, ""),
    "s3://path/to": (PATH, TO),
    "s3://path/to/": (PATH, "to/"),
    "s3://path/to/file.txt": (PATH, TO_FILE),
    "s3://path": (PATH, ""),
    "s3://path/": (PATH, ""),
    "s3a://path/to": (PATH, TO),
    "s3a://path/to/": (PATH, "to/"),
    "s3a://path/to/file.txt": (PATH, TO_FILE),
    "s3a://path": (PATH, ""),
    "s3a://path/": (PATH, ""),
}

INVALID_PATH_ALLOW_BUCKET_ONLY_ERRORS: Final = {
    "": NO_PATH_FOUND,
    "/": START_WITH_BUCKET_NAME,
    "/path": START_WITH_BUCKET_NAME,
    "/path/to/file.txt": START_WITH_BUCKET_NAME,
    "s3://": NO_PATH_FOUND,
    "s3:///": START_WITH_BUCKET_NAME,
    "s3a://": NO_PATH_FOUND,
}


@pytest.mark.parametrize("invalid_path", list(INVALID_PATH_ALLOW_BUCKET_ONLY_ERRORS.keys()))
def test_split_s3_path_allow_bucket_only_errors(invalid_path: str) -> None:
    """Ensure that an error is thrown if an invalid s3 path is passed in."""
    with pytest.raises(ValueError, match=INVALID_PATH_ALLOW_BUCKET_ONLY_ERRORS[invalid_path]):
        split_s3_path(invalid_path, allow_bucket_only=True)


@pytest.mark.parametrize("valid_path", list(EXPECTED_ALLOW_BUCKET_ONLY.keys()))
def test_split_s3_path_allow_bucket_only_success(valid_path: str) -> None:
    """Verify that a valid path is correctly split into bucket and key."""
    (bucket, path) = split_s3_path(valid_path, allow_bucket_only=True)
    assert (bucket, path) == EXPECTED_ALLOW_BUCKET_ONLY[valid_path]


# head_object
@pytest.mark.s3
def test_head_object_returns_info(mock_s3_client: S3Client) -> None:
    """Verify that head_object returns size, metadata, and checksum fields."""
    mock_s3_client.put_object(Bucket=TEST_BUCKET, Key="info/file.txt", Body=b"hello", Metadata={"md5": "abc123"})
    result = head_object(f"{TEST_BUCKET}/info/file.txt")
    assert result is not None
    assert result["ContentLength"] == SIZE_HELLO
    assert result["Metadata"]["md5"] == "abc123"


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_head_object_raises_for_missing() -> None:
    """Verify that head_object returns None for a non-existent object."""
    with pytest.raises(ClientError, match="404"):
        head_object(f"{TEST_BUCKET}/does/not/exist.txt")


@pytest.mark.s3
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_head_object_with_protocols(mock_s3_client: S3Client, protocol: str) -> None:
    """Verify that head_object handles all valid protocol prefixes."""
    mock_s3_client.put_object(Bucket=TEST_BUCKET, Key="proto/file.txt", Body=b"data")
    result = head_object(f"{protocol}{TEST_BUCKET}/proto/file.txt")
    assert result is not None
    assert result["ContentLength"] == SIZE_DATA


# get_existing_object_info
@pytest.mark.s3
@pytest.mark.parametrize("metadata", [{"md5": "abc123"}, {}, None])
def test_get_existing_object_info_pass_returns_info_for_existing_object(
    mock_s3_client: S3Client, metadata: dict[str, str] | None
) -> None:
    """Verify size, etag, and lowercased metadata are all populated for an existing object."""
    kwargs = {"Bucket": TEST_BUCKET, "Key": "info/file.txt", "Body": b"hello"}
    if metadata is not None:
        kwargs["Metadata"] = metadata

    mock_s3_client.put_object(**kwargs)
    info = get_existing_object_info(f"{TEST_BUCKET}/info/file.txt")
    assert info is not None
    assert info["ContentLength"] == SIZE_HELLO
    assert info["ETag"]
    assert info["Metadata"] == (metadata or {})


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_get_existing_object_info_pass_returns_none_for_missing_object(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify None is returned without logging ERROR records for a missing object."""
    with caplog.at_level(logging.ERROR):
        assert get_existing_object_info(f"{TEST_BUCKET}does/not/exist.txt") is None
    assert caplog.records == []


@pytest.mark.s3
@pytest.mark.parametrize("error_code", ["404", "NoSuchKey", "NotFound", "NoSuchBucket"])
def test_get_existing_object_info_pass_recognizes_all_not_found_error_codes(
    mock_s3_client: S3Client, monkeypatch: pytest.MonkeyPatch, error_code: str
) -> None:
    """NOT_FOUND_ERROR_CODES are treated as 'not found', even with a non-404 HTTP status."""

    def raise_not_found(**kwargs: Any) -> None:
        raise ClientError(
            {"Error": {"Code": error_code}, "ResponseMetadata": {"HTTPStatusCode": 400}},
            "HeadObject",
        )

    monkeypatch.setattr(mock_s3_client, "head_object", raise_not_found)
    assert get_existing_object_info(f"{TEST_BUCKET}some/key.txt") is None


@pytest.mark.s3
def test_get_existing_object_info_pass_recognizes_404_status_with_unknown_error_code(
    mock_s3_client: S3Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 404 HTTP status is treated as 'not found' even if the error code itself isn't recognized."""

    def raise_404_status(**kwargs: Any) -> None:
        raise ClientError(
            {"Error": {"Code": "SomeWeirdCode"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
            "HeadObject",
        )

    monkeypatch.setattr(mock_s3_client, "head_object", raise_404_status)
    assert get_existing_object_info(f"{TEST_BUCKET}some/key.txt") is None


@pytest.mark.s3
def test_get_existing_object_info_fail_non_not_found_error_propagates(
    mock_s3_client: S3Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ClientError that is neither a recognized not-found code nor a 404 status is re-raised."""

    def raise_access_denied(**kwargs: Any) -> None:
        raise ClientError(
            {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            "HeadObject",
        )

    monkeypatch.setattr(mock_s3_client, "head_object", raise_access_denied)
    with pytest.raises(ClientError, match="AccessDenied"):
        get_existing_object_info(f"{TEST_BUCKET}some/key.txt")


# object_exists
@pytest.mark.s3
@pytest.mark.parametrize(
    ("bucket", "file_key"),
    [(bucket, f) for bucket, file_list in FILES_IN_BUCKETS.items() for f in file_list],
    ids=[f"{bucket}-{f}" for bucket, file_list in FILES_IN_BUCKETS.items() for f in file_list],
)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_head_object_and_object_exists_true(
    mock_s3_client: S3Client, protocol: str, bucket: str, file_key: str
) -> None:
    """Verify that head_object and object_exists succeed for an object that exists in the bucket."""
    populate_mock_s3(mock_s3_client, FILES_IN_BUCKETS)
    output = head_object(f"{protocol}{bucket}/{file_key}")
    assert output is not None
    assert isinstance(output["ContentLength"], int)
    assert object_exists(f"{protocol}{bucket}/{file_key}") is True


@pytest.mark.s3
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_head_object_and_object_exists_false(mock_s3_client: S3Client, protocol: str, bucket: str) -> None:
    """Verify that object_exists returns False and head_object raises 404 for a nonexistent key."""
    populate_mock_s3(mock_s3_client, FILES_IN_BUCKETS)
    nonexistent_file = f"{protocol}{bucket}/a-file-i-just-made-up.txt"
    assert object_exists(nonexistent_file) is False
    with pytest.raises(ClientError, match="404"):
        head_object(nonexistent_file)


@pytest.mark.s3
@pytest.mark.parametrize("s3_path", ["absent", "dir_one", "dir_one/", "dir_one/file1.tnt"])
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_object_exists_returns_false_when_absent(
    mock_s3_client: S3Client, s3_path: str, protocol: str, bucket: str
) -> None:
    """Verify that object_exists returns False for an object that does not exist."""
    populate_mock_s3(mock_s3_client, FILES_IN_BUCKETS)
    assert object_exists(f"{protocol}{bucket}/{s3_path}") is False


# list_objects
@pytest.mark.s3
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_list_objects_lists_objects(
    mock_s3_client: S3Client,
    bucket: str,
    protocol: str,
) -> None:
    """Verify that all objects under a given prefix are returned, regardless of whether the protocol is supplied."""
    populate_mock_s3(mock_s3_client, FILES_IN_BUCKETS)
    contents = list_objects(f"{protocol}{bucket}/dir_one")
    keys = {obj["Key"] for obj in contents}
    assert keys == {f for f in FILES_IN_BUCKETS[bucket] if f.startswith("dir_one")}


@pytest.mark.s3
@pytest.mark.parametrize("dir_path", ["dir_one/sub_dir", "dir_one/sub_dir/", "dir_one/sub_dir/und"])
def test_list_objects_filters_by_prefix(
    mock_s3_client: S3Client,
    dir_path: str,
) -> None:
    """Check that more specific queries, including those that have 'incomplete' dir/file names, return correct results."""
    bucket = TEST_BUCKET
    populate_mock_s3(mock_s3_client, {bucket: FILES_IN_BUCKETS[bucket]})
    contents = list_objects(f"{bucket}/{dir_path}")
    keys = {obj["Key"] for obj in contents}
    # make sure this is a subset of all the files in the bucket
    assert len(keys) < len(FILES_IN_BUCKETS[bucket])
    assert keys == {f for f in FILES_IN_BUCKETS[bucket] if f.startswith(dir_path)}


@pytest.mark.s3
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_list_objects_empty_for_missing_prefix(
    mock_s3_client: S3Client,
    bucket: str,
    protocol: str,
) -> None:
    """Verify that an empty list is returned when no objects match the given prefix."""
    populate_mock_s3(mock_s3_client, FILES_IN_BUCKETS)
    contents = list_objects(f"{protocol}{bucket}/nonexistent/")
    assert contents == []


N_FILES: Final = 1005
DIR_TWO_FILES: Final = [f"dir_two/file_{i:04d}.txt" for i in range(N_FILES)]
DIRTY_DATA: Final = [f"dirty_data/file_{i:04d}.txt" for i in range(N_FILES)]
# pagination tests (1005 objects each, to exceed the 1000-item S3 page limit)
LOTS_OF_FILES: Final = {
    TEST_BUCKET: [
        *DIR_TWO_FILES,
        *DIRTY_DATA,
    ]
}

EXPECTED_FILE_LIST: Final = {
    "di": [*FILES_IN_BUCKETS[TEST_BUCKET], *LOTS_OF_FILES[TEST_BUCKET]],
    "dir": [*FILES_IN_BUCKETS[TEST_BUCKET], *LOTS_OF_FILES[TEST_BUCKET]],
    "dir_": [*FILES_IN_BUCKETS[TEST_BUCKET], *DIR_TWO_FILES],
    "dirty_data": DIRTY_DATA,
}


# NOTE: These tests currently compose multiple fixtures explicitly for readability.
@pytest.mark.s3
@pytest.mark.parametrize("dir_path", EXPECTED_FILE_LIST.keys())
def test_list_objects_returns_more_than_1000_entries(
    mock_s3_client: S3Client,
    dir_path: str,
) -> None:
    """Verify that pagination is followed so that more than 1000 objects are returned."""
    populate_mock_s3(mock_s3_client, FILES_IN_BUCKETS)
    # this adds two extra dirs to TEST_BUCKET with 1005 files in each
    populate_mock_s3(mock_s3_client, LOTS_OF_FILES)

    contents = list_objects(f"{TEST_BUCKET}/{dir_path}")
    keys = {obj["Key"] for obj in contents}
    assert keys == set(EXPECTED_FILE_LIST[dir_path])


@pytest.mark.s3
def test_list_objects_pass_respects_custom_max_keys(mock_s3_client: S3Client) -> None:
    """A small custom max_keys value still results in complete results via pagination."""
    populate_mock_s3(mock_s3_client, {TEST_BUCKET: FILES_IN_BUCKETS[TEST_BUCKET]})
    contents = list_objects(f"{TEST_BUCKET}/dir_one", max_keys=1)
    keys = {obj["Key"] for obj in contents}
    assert keys == {f for f in FILES_IN_BUCKETS[TEST_BUCKET] if f.startswith("dir_one")}


# upload_file
@pytest.mark.s3
@pytest.mark.parametrize("destination_dir", ["uploads", "uploads/", "some/uploads"])
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
@pytest.mark.parametrize("file_name", [None, "", "custom.txt"])
def test_upload_file_succeeds(
    mock_s3_client: S3Client, sample_file: Path, protocol: str, bucket: str, destination_dir: str, file_name: str | None
) -> None:
    """Verify that a file is uploaded to the correct key in the specified bucket."""
    upload_args = {
        "local_file_path": sample_file,
        "destination_dir": f"{protocol}{bucket}/{destination_dir}",
    }
    if file_name is not None:
        upload_args["object_name"] = file_name

    result = upload_file(**upload_args)
    assert result is True
    expected_key = f"{destination_dir.removesuffix('/')}/{file_name or sample_file.name}"
    obj = mock_s3_client.get_object(Bucket=bucket, Key=expected_key)
    assert obj["Body"].read() == b"hello s3"


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize("path_type", [str, Path])
def test_upload_file_accepts_str_and_path(sample_file: Path, path_type: type[str] | type[Path]) -> None:
    """Verify that upload_file accepts both str and Path objects for the local file path."""
    result = upload_file(path_type(sample_file), f"{TEST_BUCKET}/uploads")
    assert result is True


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("file_name", "error"),
    [
        (None, "No local file path specified"),
        ("", "No local file path specified"),
        # current working dir -- not a file
        (".", "No object_name"),
        # all the following are equivalent
        (Path(), "No object_name"),
        (Path(""), "No object_name"),  # noqa: PTH201
        (Path("."), "No object_name"),  # noqa: PTH201
    ],
)
def test_upload_file_fail_empty_object_name(file_name: str | Path | None, error: str) -> None:
    """A local_file_path whose .name is empty (e.g. '.') and no explicit object_name raises ValueError."""
    with pytest.raises(ValueError, match=error):
        upload_file(file_name, f"{TEST_BUCKET}/uploads")  # pyright: ignore[reportArgumentType]


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_file_error(sample_file: Path) -> None:
    """Verify that upload_file raises ValueError when no destination directory is provided."""
    with pytest.raises(ValueError, match="No destination directory"):
        upload_file(sample_file, "")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_file_fail_upload_error_returns_false(sample_file: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A failure during the actual upload (e.g. destination bucket does not exist) returns False, not an exception."""
    with caplog.at_level(logging.ERROR):
        result = upload_file(sample_file, "nonexistent-bucket/uploads")
    assert result is False
    assert any("Error uploading to s3" in r.getMessage() for r in caplog.records)


@pytest.mark.s3
def test_upload_file_with_metadata_still_applies_default_extra_args(
    mock_s3_client: S3Client, sample_file: Path
) -> None:
    """DEFAULT_EXTRA_ARGS (e.g. ChecksumAlgorithm) is preserved even when user_metadata is also supplied."""
    upload_file(sample_file, f"{TEST_BUCKET}/uploads", user_metadata={"k": "v"})
    resp = mock_s3_client.head_object(Bucket=TEST_BUCKET, Key=f"uploads/{sample_file.name}", ChecksumMode="ENABLED")
    assert "ChecksumCRC64NVME" in resp
    assert resp["Metadata"]["k"] == "v"


# transfer_config_kwargs
def _capture_transfer_config(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Patch ``object_utils.build_transfer_config`` to record ``file_size`` and ``kwargs``."""
    captured: dict[str, Any] = {}

    def fake_build_transfer_config(file_size: int, **kwargs: Any) -> TransferConfig:  # noqa: ANN401
        captured["file_size"] = file_size
        captured["kwargs"] = kwargs
        return TransferConfig()

    monkeypatch.setattr(object_utils, "build_transfer_config", fake_build_transfer_config)
    return captured


def _capture_progress_bar_disable(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """Spy on ``object_utils.make_progress_bar`` and record each call's ``disable`` flag."""
    captured_disable: list[bool] = []
    original_make_progress_bar = object_utils.make_progress_bar

    def spy_make_progress_bar(*, disable: bool, **kwargs: Any) -> Any:  # noqa: ANN401
        captured_disable.append(disable)
        return original_make_progress_bar(disable=disable, **kwargs)

    monkeypatch.setattr(object_utils, "make_progress_bar", spy_make_progress_bar)
    return captured_disable


@pytest.mark.s3
def test_upload_file_pass_transfer_config_kwargs_forwarded(
    mock_s3_client: S3Client, sample_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify that transfer_config_kwargs passed to upload_file reach build_transfer_config."""
    captured = _capture_transfer_config(monkeypatch)

    result = upload_file(
        sample_file,
        f"{TEST_BUCKET}/uploads",
        transfer_config_kwargs={"max_concurrency": 5, "use_threads": False},
    )

    assert result is True
    assert captured["kwargs"] == {"max_concurrency": 5, "use_threads": False}
    assert captured["file_size"] == sample_file.stat().st_size

    obj = mock_s3_client.get_object(Bucket=TEST_BUCKET, Key=f"uploads/{sample_file.name}")
    assert obj["Body"].read() == b"hello s3"


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_file_pass_no_transfer_config_kwargs_uses_empty_dict(
    sample_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When transfer_config_kwargs is not supplied, build_transfer_config still receives no extra kwargs."""
    captured = _capture_transfer_config(monkeypatch)

    result = upload_file(sample_file, f"{TEST_BUCKET}/uploads")

    assert result is True
    assert captured["kwargs"] == {}


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize("show_progress", [False, True])
def test_upload_file_pass_show_progress_controls_progress_bar(
    sample_file: Path, monkeypatch: pytest.MonkeyPatch, *, show_progress: bool
) -> None:
    """Verify that show_progress controls the tqdm progress bar disable flag for uploads."""
    captured_disable = _capture_progress_bar_disable(monkeypatch)
    result = upload_file(sample_file, f"{TEST_BUCKET}/uploads", show_progress=show_progress)

    assert result is True
    assert captured_disable == [not show_progress]


@pytest.mark.s3
def test_upload_file_overwrites_existing_object_by_default(mock_s3_client: S3Client, sample_file: Path) -> None:
    """Since skip_if_exists is not yet implemented, upload_file always overwrites an existing object."""
    mock_s3_client.put_object(Bucket=TEST_BUCKET, Key=f"uploads/{sample_file.name}", Body=b"old")
    result = upload_file(sample_file, f"{TEST_BUCKET}/uploads")
    assert result is True
    obj = mock_s3_client.get_object(Bucket=TEST_BUCKET, Key=f"uploads/{sample_file.name}")
    assert obj["Body"].read() == b"hello s3"


@pytest.mark.s3
@pytest.mark.xfail(reason="skip_if_exists is not yet implemented (TODO in upload_fileobj)", strict=True)
def test_upload_file_skip_if_exists_skips_when_already_present(mock_s3_client: S3Client, sample_file: Path) -> None:
    """Once implemented, skip_if_exists=True should skip the upload, leaving the existing object untouched.

    Marked xfail(strict=True) so that this test starts *failing* (unexpected pass) the moment
    skip_if_exists is actually implemented — a forcing function to come remove this marker.
    """
    mock_s3_client.put_object(Bucket=TEST_BUCKET, Key=f"uploads/{sample_file.name}", Body=b"old")
    result = upload_file(sample_file, f"{TEST_BUCKET}/uploads", skip_if_exists=True)
    assert result is True
    obj = mock_s3_client.get_object(Bucket=TEST_BUCKET, Key=f"uploads/{sample_file.name}")
    assert obj["Body"].read() == b"old"


# upload_file => upload_fileobj
@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_file_forwards_file_path_and_size_to_upload_fileobj(
    sample_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify upload_file passes file_path and file_size through to upload_fileobj correctly."""
    captured: dict[str, Any] = {}
    original_upload_fileobj = object_utils.upload_fileobj

    def spy_upload_fileobj(fileobj: Any, s3_path: str, **kwargs: Any) -> bool:
        captured["s3_path"] = s3_path
        captured["file_path"] = kwargs.get("file_path")
        captured["file_size"] = kwargs.get("file_size")
        return original_upload_fileobj(fileobj, s3_path, **kwargs)

    monkeypatch.setattr(object_utils, "upload_fileobj", spy_upload_fileobj)
    result = upload_file(sample_file, f"{TEST_BUCKET}/uploads")

    assert result is True
    assert captured["s3_path"] == f"{TEST_BUCKET}/uploads/{sample_file.name}"
    assert captured["file_path"] == sample_file
    assert captured["file_size"] == sample_file.stat().st_size


"""upload_fileobj (direct)"""


@pytest.mark.s3
@pytest.mark.parametrize("destination_dir", ["uploads", "uploads/", "some/uploads"])
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_upload_fileobj_succeeds(mock_s3_client: S3Client, protocol: str, bucket: str, destination_dir: str) -> None:
    """Verify upload_fileobj uploads stream content to the correct key, with any valid protocol prefix."""
    data = b"streamed bytes content"
    key = f"{destination_dir.removesuffix('/')}/stream.bin"
    s3_path = f"{protocol}{bucket}/{key}"
    result = upload_fileobj(io.BytesIO(data), s3_path)
    assert result is True
    obj = mock_s3_client.get_object(Bucket=bucket, Key=key)
    assert obj["Body"].read() == data


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_default_file_size_is_zero_when_unspecified(monkeypatch: pytest.MonkeyPatch) -> None:
    """When file_size is not supplied, build_transfer_config receives 0 (the declared default)."""
    captured = _capture_transfer_config(monkeypatch)
    result = upload_fileobj(io.BytesIO(b"data"), f"{TEST_BUCKET}/uploads/stream.bin")
    assert result is True
    assert captured["file_size"] == 0


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_explicit_file_size_used_for_progress_bar() -> None:
    """Passing file_size explicitly sizes the progress bar accordingly."""
    data = b"12345"
    captured_totals: list[int | None] = []
    original_make_progress_bar = object_utils.make_progress_bar

    def spy_make_progress_bar(*, total: int | None, **kwargs: Any) -> Any:
        captured_totals.append(total)
        return original_make_progress_bar(total=total, **kwargs)

    with patch.object(object_utils, "make_progress_bar", side_effect=spy_make_progress_bar):
        upload_fileobj(io.BytesIO(data), f"{TEST_BUCKET}/uploads/sized.bin", file_size=len(data))

    assert captured_totals == [len(data)]


@pytest.mark.s3
def test_upload_fileobj_applies_default_extra_args_and_metadata(mock_s3_client: S3Client) -> None:
    """DEFAULT_EXTRA_ARGS and user_metadata are both applied when calling upload_fileobj directly."""
    upload_fileobj(io.BytesIO(b"payload"), f"{TEST_BUCKET}/uploads/meta.bin", user_metadata={"k": "v"})
    resp = mock_s3_client.head_object(Bucket=TEST_BUCKET, Key="uploads/meta.bin", ChecksumMode="ENABLED")
    assert "ChecksumCRC64NVME" in resp
    assert resp["Metadata"]["k"] == "v"


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_fail_upload_error_returns_false(caplog: pytest.LogCaptureFixture) -> None:
    """A failure during the actual upload (e.g. destination bucket does not exist) returns False, not an exception."""
    with caplog.at_level(logging.ERROR):
        result = upload_fileobj(io.BytesIO(b"data"), "nonexistent-bucket/uploads/file.bin")
    assert result is False
    assert any("Error uploading to s3" in r.getMessage() for r in caplog.records)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_raises_for_invalid_s3_path() -> None:
    """An s3_path that can't be split into bucket/key propagates the ValueError from split_s3_path."""
    with pytest.raises(ValueError, match="Could not parse"):
        upload_fileobj(io.BytesIO(b"data"), "no-slash-path")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_pass_transfer_config_kwargs_forwarded(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify transfer_config_kwargs passed directly to upload_fileobj reach build_transfer_config."""
    captured = _capture_transfer_config(monkeypatch)
    data = b"transfer config test"
    result = upload_fileobj(
        io.BytesIO(data),
        f"{TEST_BUCKET}/uploads/tc.bin",
        file_size=len(data),
        transfer_config_kwargs={"max_concurrency": 2},
    )
    assert result is True
    assert captured["kwargs"] == {"max_concurrency": 2}
    assert captured["file_size"] == len(data)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_pass_show_progress_false_disables_progress_bar(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify that show_progress=False disables the tqdm progress bar when calling upload_fileobj directly."""
    captured_disable = _capture_progress_bar_disable(monkeypatch)
    result = upload_fileobj(io.BytesIO(b"data"), f"{TEST_BUCKET}/uploads/np.bin", show_progress=False)

    assert result is True
    assert captured_disable == [True]


@pytest.mark.s3
def test_upload_fileobj_skip_if_exists_flag_currently_logs_placeholder_only(
    mock_s3_client: S3Client, caplog: pytest.LogCaptureFixture
) -> None:
    """Documents current stub behavior: skip_if_exists=True logs a TODO but does not skip the upload."""
    with caplog.at_level(logging.DEBUG):
        result = upload_fileobj(io.BytesIO(b"data"), f"{TEST_BUCKET}/uploads/skip.bin", skip_if_exists=True)
    assert result is True
    assert any("To be implemented" in r.getMessage() for r in caplog.records)
    obj = mock_s3_client.get_object(Bucket=TEST_BUCKET, Key="uploads/skip.bin")
    assert obj["Body"].read() == b"data"


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_logs_file_path_when_provided(sample_file: Path, caplog: pytest.LogCaptureFixture) -> None:
    """The debug log includes the local file path when file_path is supplied."""
    with caplog.at_level(logging.DEBUG), sample_file.open("rb") as fh:
        upload_fileobj(fh, f"{TEST_BUCKET}/uploads/{sample_file.name}", file_path=sample_file)
    assert any(f"uploading {sample_file} to" in r.getMessage() for r in caplog.records)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_fileobj_logs_generic_message_without_file_path(caplog: pytest.LogCaptureFixture) -> None:
    """The debug log uses the generic 'fileobj' message when file_path is not supplied."""
    with caplog.at_level(logging.DEBUG):
        upload_fileobj(io.BytesIO(b"data"), f"{TEST_BUCKET}/uploads/stream.bin")
    assert any("uploading fileobj to" in r.getMessage() for r in caplog.records)


# upload_dir
@pytest.mark.s3
@pytest.mark.parametrize("bucket", [TEST_BUCKET, ALT_BUCKET])
def test_upload_dir_uploads_recursively(mock_s3_client: S3Client, bucket: str, sample_dir: Path) -> None:
    """Verify that upload_dir recurses into subdirectories and uploads nested files."""
    result = upload_dir(sample_dir, f"{bucket}/remote")
    assert result is True
    keys = {obj["Key"] for obj in mock_s3_client.list_objects_v2(Bucket=bucket)["Contents"]}
    assert keys == {f"remote/{f}" for f in SAMPLE_FILES}


@pytest.mark.s3
@pytest.mark.parametrize("path_type", [str, Path])
def test_upload_dir_accepts_str_and_path(
    mock_s3_client: S3Client, sample_dir: Path, path_type: type[str] | type[Path]
) -> None:
    """Verify that upload_dir accepts both str and Path objects for the local directory path."""
    bucket = TEST_BUCKET
    result = upload_dir(path_type(sample_dir), f"{bucket}/remote")
    assert result is True
    keys = {obj["Key"] for obj in mock_s3_client.list_objects_v2(Bucket=bucket)["Contents"]}
    assert keys == {f"remote/{f}" for f in SAMPLE_FILES}


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_dir_raises_on_empty_source() -> None:
    """Verify that upload_dir raises ValueError when no source directory is provided."""
    with pytest.raises(ValueError, match="No source directory"):
        upload_dir("", f"{TEST_BUCKET}/remote")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_dir_raises_on_empty_destination(sample_dir: Path) -> None:
    """Verify that upload_dir raises ValueError when no destination directory is provided."""
    with pytest.raises(ValueError, match="No destination directory"):
        upload_dir(sample_dir, "")


@pytest.mark.s3
def test_upload_dir_pass_respects_custom_file_glob(mock_s3_client: S3Client, sample_dir: Path) -> None:
    """A custom file_glob restricts which files get uploaded."""
    result = upload_dir(sample_dir, f"{TEST_BUCKET}/remote", file_glob="dir_one/*.txt")
    assert result is True
    keys = {obj["Key"] for obj in mock_s3_client.list_objects_v2(Bucket=TEST_BUCKET)["Contents"]}
    assert keys == {"remote/dir_one/file1.txt", "remote/dir_one/file2.txt"}


@pytest.mark.s3
def test_upload_dir_pass_empty_directory_returns_true_and_uploads_nothing(
    mock_s3_client: S3Client, tmp_path: Path
) -> None:
    """An empty source directory (no matching files) returns True without uploading anything."""
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    result = upload_dir(empty_dir, f"{TEST_BUCKET}/remote")
    assert result is True
    assert "Contents" not in mock_s3_client.list_objects_v2(Bucket=TEST_BUCKET)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_upload_dir_fail_partial_failure_returns_false(sample_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """If any individual file upload fails, upload_dir returns False even though other files succeeded."""
    original_upload_file = object_utils.upload_file
    call_count = {"n": 0}

    def flaky_upload_file(*args: Any, **kwargs: Any) -> bool:
        call_count["n"] += 1
        if call_count["n"] == 1:
            return False
        return original_upload_file(*args, **kwargs)

    monkeypatch.setattr(object_utils, "upload_file", flaky_upload_file)
    result = object_utils.upload_dir(sample_dir, f"{TEST_BUCKET}/remote")
    assert result is False
    assert call_count["n"] == len(SAMPLE_FILES)


# download_file
@pytest.mark.s3
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_download_file_retrieves_correct_content(
    mock_s3_client: S3Client, protocol: str, bucket: str, tmp_path: Path
) -> None:
    """Verify that download_file writes the correct file content to disk for each valid bucket."""
    content = b"some important content"
    mock_s3_client.put_object(Bucket=bucket, Key="remote/data.txt", Body=content, **DEFAULT_EXTRA_ARGS)
    local_file = str(tmp_path / "data.txt")
    download_file(f"{protocol}{bucket}/remote/data.txt", local_file)
    assert Path(local_file).read_bytes() == content


@pytest.mark.s3
@pytest.mark.parametrize("path_type", [str, Path])
def test_download_file_use_str_or_path_for_local_file(
    mock_s3_client: S3Client, tmp_path: Path, path_type: type[str] | type[Path]
) -> None:
    """Verify that download_file can create a new directory if need be."""
    content = b"some cool file stuff"
    bucket = BUCKETS[0]
    key = "to/the/door.txt"
    mock_s3_client.put_object(Bucket=bucket, Key=key, Body=content, **DEFAULT_EXTRA_ARGS)
    assert object_exists(f"{bucket}/{key}")
    local_file = tmp_path / "file.txt"
    assert not local_file.exists()
    download_file(f"{bucket}/{key}", path_type(local_file))
    assert local_file.read_bytes() == content


@pytest.mark.s3
def test_download_file_save_to_new_dir(mock_s3_client: S3Client, tmp_path: Path) -> None:
    """Verify that download_file can create a new directory if need be."""
    content = b"some cool file stuff"
    bucket = BUCKETS[0]
    key = "to/the/door.txt"
    mock_s3_client.put_object(Bucket=bucket, Key=key, Body=content, **DEFAULT_EXTRA_ARGS)
    assert object_exists(f"{bucket}/{key}")
    local_file = tmp_path / "some" / "convoluted" / "path" / "to" / "file.txt"
    assert not local_file.exists()
    assert not local_file.parents[2].exists()
    download_file(f"{bucket}/{key}", local_file)
    assert local_file.read_bytes() == content


@pytest.mark.s3
def test_download_file_clobbers_existing_file(mock_s3_client: S3Client, tmp_path: Path) -> None:
    """Verify that download_file can create a new directory if need be."""
    bucket = BUCKETS[0]
    key = "to/the/door.txt"
    local_file_content = b"some old crap"
    remote_file_content = b"some remote crap"
    local_file = tmp_path / "file.txt"
    local_file.write_bytes(local_file_content)

    mock_s3_client.put_object(Bucket=bucket, Key=key, Body=remote_file_content, **DEFAULT_EXTRA_ARGS)
    assert object_exists(f"{bucket}/{key}")

    assert local_file.exists()
    assert local_file.read_bytes() == local_file_content

    download_file(f"{bucket}/{key}", local_file)
    assert local_file.read_bytes() == remote_file_content


@pytest.mark.s3
def test_download_file_does_not_clobber_existing_file_to_mkdir(mock_s3_client: S3Client, tmp_path: Path) -> None:
    """Verify that download_file will not overwrite an existing file whilst trying to make a directory."""
    bucket = BUCKETS[0]
    key = "to/the/door.txt"
    mock_s3_client.put_object(Bucket=bucket, Key=key, Body=b"some crappy nonsense", **DEFAULT_EXTRA_ARGS)
    assert object_exists(f"{bucket}/{key}")
    local_file = tmp_path / "to"
    local_file.touch()

    with pytest.raises(FileExistsError, match=f"File exists: '{local_file!s}'"):
        download_file(f"{bucket}/{key}", local_file / "file.txt")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_download_file_does_not_exist(tmp_path: Path) -> None:
    """Ensure that attempting to download a file that does not exist raises an error."""
    bucket = BUCKETS[0]
    key = "to/the/door.txt"
    assert not object_exists(f"{bucket}/{key}")

    with pytest.raises(
        FileNotFoundError,
        match=f"File not found: {bucket}/{key}",
    ):
        download_file(f"{bucket}/{key}", tmp_path / "file.txt")


@pytest.mark.s3
def test_download_file_fail_non_404_error_propagates(
    mock_s3_client: S3Client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A non-404 ClientError while checking object existence propagates rather than being treated as 'not found'."""

    def raise_access_denied(**kwargs: Any) -> None:
        raise ClientError(
            {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            "HeadObject",
        )

    monkeypatch.setattr(mock_s3_client, "head_object", raise_access_denied)
    with pytest.raises(ClientError, match="AccessDenied"):
        download_file(f"{TEST_BUCKET}/some/key.txt", tmp_path / "file.txt")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_download_file_fail_directory_creation_error_other_than_exists_propagates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A directory-creation failure other than 'already exists' (e.g. permission denied) is logged and re-raised."""
    err_msg = "Permission denied"

    def raise_permission_error(self: Path, *args: Any, **kwargs: Any) -> None:
        raise PermissionError(err_msg)

    monkeypatch.setattr(Path, "mkdir", raise_permission_error)

    with pytest.raises(PermissionError, match=err_msg):
        download_file(f"{TEST_BUCKET}/some/key.txt", tmp_path / "newdir" / "file.txt")

    assert any("Could not save s3 file" in r.getMessage() for r in caplog.records)


@pytest.mark.s3
def test_download_file_pass_transfer_config_kwargs_forwarded(
    mock_s3_client: S3Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify that transfer_config_kwargs passed to download_file reach build_transfer_config."""
    bucket = TEST_BUCKET
    key = "transfer/config.txt"
    content = b"config test content"
    mock_s3_client.put_object(Bucket=bucket, Key=key, Body=content, **DEFAULT_EXTRA_ARGS)

    captured = _capture_transfer_config(monkeypatch)

    local_file = tmp_path / "config.txt"
    download_file(
        f"{bucket}/{key}",
        local_file,
        transfer_config_kwargs={"max_concurrency": 3},
    )

    assert local_file.read_bytes() == content
    assert captured["kwargs"] == {"max_concurrency": 3}
    assert captured["file_size"] == len(content)


@pytest.mark.s3
def test_download_file_pass_no_transfer_config_kwargs_uses_empty_dict(
    mock_s3_client: S3Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When transfer_config_kwargs is not supplied, build_transfer_config still receives no extra kwargs."""
    bucket = TEST_BUCKET
    key = "transfer/config2.txt"
    mock_s3_client.put_object(Bucket=bucket, Key=key, Body=b"data", **DEFAULT_EXTRA_ARGS)

    captured = _capture_transfer_config(monkeypatch)

    download_file(f"{bucket}/{key}", tmp_path / "config2.txt")

    assert captured["kwargs"] == {}


@pytest.mark.s3
def test_download_file_pass_show_progress_false_disables_progress_bar(
    mock_s3_client: S3Client, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify that show_progress=False disables the tqdm progress bar for downloads."""
    bucket = TEST_BUCKET
    key = "progress/no_bar.txt"
    mock_s3_client.put_object(Bucket=bucket, Key=key, Body=b"content", **DEFAULT_EXTRA_ARGS)

    captured_disable = _capture_progress_bar_disable(monkeypatch)
    download_file(f"{bucket}/{key}", tmp_path / "no_bar.txt", show_progress=False)

    assert captured_disable == [True]


# copy_object
@pytest.mark.s3
@pytest.mark.parametrize("destination", BUCKETS)
def test_copy_object(mock_s3_client: S3Client, destination: str) -> None:
    """Verify that copy_object copies an object to a new key within the same bucket."""
    mock_s3_client.put_object(Bucket=TEST_BUCKET, Key="src/file.txt", Body=b"copy me")
    assert object_exists(f"{TEST_BUCKET}/src/file.txt")
    response = copy_object(f"{TEST_BUCKET}/src/file.txt", f"{destination}/dst/path/to/file.txt")

    # check both objects exist
    assert object_exists(f"{TEST_BUCKET}/src/file.txt")
    assert object_exists(f"{destination}/dst/path/to/file.txt")

    obj = mock_s3_client.get_object(Bucket=destination, Key="dst/path/to/file.txt")
    assert obj["Body"].read() == b"copy me"
    assert response is None


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_object_source_object_nonexistent() -> None:
    """Ensure that the code throws an error if the source object does not exist."""
    s3_path = f"{TEST_BUCKET}/some/path/to/file"
    assert object_exists(s3_path) is False
    with pytest.raises(Exception, match="HeadObject operation: Not Found"):
        copy_object(s3_path, f"{TEST_BUCKET}/a/different/path/to/file")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_object_source_bucket_nonexistent() -> None:
    """Ensure that the code throws an error if the bucket does not exist."""
    s3_path = "some-bucket/some/path/to/file"
    assert object_exists(s3_path) is False
    with pytest.raises(Exception, match="The specified bucket does not exist"):
        copy_object(s3_path, f"{TEST_BUCKET}/a/different/path/to/file")


# copy_directory tests
def put_objects(mock_s3_client: S3Client, bucket: str, keys: list[str], body: bytes = b"data") -> None:
    """Helper to seed objects into a bucket."""
    for key in keys:
        mock_s3_client.put_object(Bucket=bucket, Key=key, Body=body)


def list_keys(mock_s3_client: S3Client, bucket: str, prefix: str = "") -> set[str]:
    """Helper to list all keys in a bucket under a prefix."""
    paginator = mock_s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return set(keys)


@pytest.mark.s3
@pytest.mark.parametrize("source_suffix", ["", "/"])
@pytest.mark.parametrize("dest_suffix", ["", "/"])
def test_copy_directory_copies_all_objects_to_dest(
    mock_s3_client: S3Client, source_suffix: str, dest_suffix: str
) -> None:
    """Verify that all objects under the source prefix are present in the successes dict.

    Ensure that copy works correctly with or without a slash at the end of the directory name.
    """
    populate_mock_s3(mock_s3_client, {TEST_BUCKET: FILES_IN_BUCKETS[TEST_BUCKET]})
    source_bucket_files = list_keys(mock_s3_client, TEST_BUCKET)
    assert set(source_bucket_files) == set(SAMPLE_FILES)
    dest_bucket_files = list_keys(mock_s3_client, ALT_BUCKET)
    assert dest_bucket_files == set()

    successes, errors = copy_directory(
        f"s3://{TEST_BUCKET}/dir_one{source_suffix}", f"s3://{ALT_BUCKET}/some/destination/dir{dest_suffix}"
    )

    assert errors == {}
    expected_files = {
        f"{TEST_BUCKET}/{f}": f"{ALT_BUCKET}/some/destination/dir{f.replace('dir_one', '')}" for f in SAMPLE_FILES
    }
    assert successes == expected_files
    # ensure that the original files are still in place
    assert set(list_keys(mock_s3_client, TEST_BUCKET)) == set(SAMPLE_FILES)
    # destination should have new files from the source
    assert set(list_keys(mock_s3_client, ALT_BUCKET)) == {
        f.removeprefix(f"{ALT_BUCKET}/") for f in expected_files.values()
    }

    # check the content
    for src, dest in expected_files.items():
        src_resp = mock_s3_client.get_object(Bucket=TEST_BUCKET, Key=src.removeprefix(f"{TEST_BUCKET}/"))
        assert src_resp["Body"].read() == src.encode()
        dest_resp = mock_s3_client.get_object(Bucket=ALT_BUCKET, Key=dest.removeprefix(f"{ALT_BUCKET}/"))
        assert dest_resp["Body"].read() == src.encode()


@pytest.mark.s3
def test_copy_directory_copy_within_same_bucket(mock_s3_client: S3Client) -> None:
    """Verify that copying between two prefixes within the same bucket works correctly."""
    populate_mock_s3(mock_s3_client, {TEST_BUCKET: ["foo/a.txt", "foo/b.txt"]})

    successes, errors = copy_directory(f"s3://{TEST_BUCKET}/foo", f"s3://{TEST_BUCKET}/bar")

    assert successes == {
        f"{TEST_BUCKET}/foo/a.txt": f"{TEST_BUCKET}/bar/a.txt",
        f"{TEST_BUCKET}/foo/b.txt": f"{TEST_BUCKET}/bar/b.txt",
    }
    assert errors == {}
    assert list_keys(mock_s3_client, TEST_BUCKET, prefix="bar") == {"bar/a.txt", "bar/b.txt"}
    assert list_keys(mock_s3_client, TEST_BUCKET) == {"foo/a.txt", "foo/b.txt", "bar/a.txt", "bar/b.txt"}


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_directory_empty_directory_returns_empty_dicts() -> None:
    """Verify that when the source prefix matches no objects, both the successes and errors dictionaries are returned empty."""
    successes, errors = copy_directory(f"s3://{TEST_BUCKET}/nonexistent/", f"s3://{ALT_BUCKET}/bar/")

    assert successes == {}
    assert errors == {}


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_directory_does_not_copy_objects_outside_prefix(mock_s3_client: S3Client) -> None:
    """Verify that objects whose keys share a prefix string but are not under the source directory.

    Example: 'foobar/' when copying 'foo/'.
    """
    populate_mock_s3(
        mock_s3_client,
        {
            TEST_BUCKET: [
                "foo/a.txt",
                "foobar/should-not-be-copied.txt",
            ]
        },
    )
    copy_directory(f"s3://{TEST_BUCKET}/foo", f"s3://{ALT_BUCKET}/bar")
    assert list_keys(mock_s3_client, ALT_BUCKET) == {"bar/a.txt"}


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_directory_missing_source_bucket_returns_error() -> None:
    """Verify that when the source bucket does not exist, botocore throws an error."""
    # FIXME: throws a s3.Client.exceptions.NoSuchBucket
    with pytest.raises(Exception, match="The specified bucket does not exist"):
        copy_directory("s3://nonexistent-bucket/bar", f"s3://{TEST_BUCKET}/foo")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_directory_missing_dest_bucket_records_errors(mock_s3_client: S3Client) -> None:
    """Verify that when the destination bucket does not exist, the errors dict contains all objects under the original dir."""
    # FIXME: throw a bucket not exists error?
    populate_mock_s3(mock_s3_client, {TEST_BUCKET: ["foo/a.txt", "foo/b.txt"]})

    # with pytest.raises(FileNotFoundError, match="The specified bucket does not exist"):
    successes, errors = copy_directory(f"s3://{TEST_BUCKET}/foo", "s3://nonexistent-bucket/bar")

    assert successes == {}
    assert f"{TEST_BUCKET}/foo/a.txt" in errors
    assert f"{TEST_BUCKET}/foo/b.txt" in errors
    assert isinstance(errors[f"{TEST_BUCKET}/foo/a.txt"], Exception)


@pytest.mark.s3
def test_copy_directory_records_error_for_failed_copy(
    mock_s3_client: S3Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A copy_object call that raises is recorded as an error."""
    populate_mock_s3(mock_s3_client, {TEST_BUCKET: ["foo/a.txt"]})

    error = RuntimeError("copy failed")

    def _fail_copy(**_kwargs: object) -> None:
        raise error

    monkeypatch.setattr(mock_s3_client, "copy_object", _fail_copy)

    successes, errors = copy_directory(f"s3://{TEST_BUCKET}/foo", f"s3://{ALT_BUCKET}/bar")

    assert successes == {}
    assert errors == {f"{TEST_BUCKET}/foo/a.txt": error}


# upload_file with metadata
@pytest.mark.s3
@pytest.mark.parametrize("bucket", BUCKETS)
def test_upload_file_with_metadata_attaches_metadata(mock_s3_client: S3Client, sample_file: Path, bucket: str) -> None:
    """Verify that upload_file with metadata stores user metadata on the uploaded object."""
    metadata = {"md5": "abc123", "source": "ncbi"}
    result = upload_file(sample_file, f"{bucket}/uploads", user_metadata=metadata)
    assert result is True

    resp = mock_s3_client.head_object(Bucket=bucket, Key=f"uploads/{sample_file.name}")
    assert resp["Metadata"]["md5"] == "abc123"
    assert resp["Metadata"]["source"] == "ncbi"


# copy_object
@pytest.mark.s3
@pytest.mark.parametrize("destination", BUCKETS)
def test_copy_object_preserves_user_metadata(mock_s3_client: S3Client, destination: str) -> None:
    """copy_object preserves source user metadata (MetadataDirective=COPY default)."""
    mock_s3_client.put_object(Bucket=TEST_BUCKET, Key="src/file.txt", Body=b"archive me", Metadata={"md5": "abc123"})
    response = copy_object(
        f"{TEST_BUCKET}/src/file.txt",
        f"{destination}/archive/file.txt",
    )
    assert response is None

    # source user metadata is preserved (MetadataDirective=COPY)
    resp = mock_s3_client.head_object(Bucket=destination, Key="archive/file.txt")
    assert resp["Metadata"].get("md5") == "abc123"

    # verify source still exists
    assert object_exists(f"{TEST_BUCKET}/src/file.txt")


# delete_object
@pytest.mark.s3
@pytest.mark.parametrize("bucket", BUCKETS)
@pytest.mark.parametrize("protocol", TEST_PROTOCOLS)
def test_delete_object_removes_object(mock_s3_client: S3Client, bucket: str, protocol: str) -> None:
    """Verify that delete_object removes the object from the specified bucket."""
    mock_s3_client.put_object(Bucket=bucket, Key="to/delete.txt", Body=b"bye")
    s3_path = f"{protocol}{bucket}/to/delete.txt"
    assert object_exists(s3_path) is True

    resp = delete_object(s3_path)
    assert object_exists(s3_path) is False
    assert resp.get("ResponseMetadata", {}).get("HTTPStatusCode") == HTTP_204

    # retry the deletion
    resp = delete_object(s3_path)
    assert object_exists(s3_path) is False
    assert resp.get("ResponseMetadata", {}).get("HTTPStatusCode") == HTTP_204


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_delete_object_pass_non_existent_file() -> None:
    """Verify that delete_object does not raise an error when the file does not exist."""
    test_file = f"{TEST_BUCKET}/nonexistent-file.txt"
    assert object_exists(test_file) is False
    resp = delete_object(test_file)
    assert resp.get("ResponseMetadata", {}).get("HTTPStatusCode") == HTTP_204


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_delete_object_fail_no_such_bucket() -> None:
    """Verify that delete_object removes the object from the specified bucket."""
    test_file = "made-up-bucket/nonexistent-file.txt"
    assert object_exists(test_file) is False
    with pytest.raises(ClientError, match="The specified bucket does not exist"):
        delete_object(test_file)


# delete_objects
def _spy_delete_objects_batch_sizes(mock_s3_client: S3Client) -> list[int]:
    """Spy on ``mock_s3_client.delete_objects`` and record the number of objects in each batch."""
    original_delete_objects = mock_s3_client.delete_objects
    call_sizes: list[int] = []

    def spy_delete_objects(**kwargs: Any) -> Any:  # noqa: ANN401
        call_sizes.append(len(kwargs["Delete"]["Objects"]))
        return original_delete_objects(**kwargs)

    mock_s3_client.delete_objects = spy_delete_objects
    return call_sizes


@pytest.mark.s3
@pytest.mark.parametrize(
    ("num_keys", "expected_call_sizes"),
    [
        pytest.param(1005, [1000, 5], id="splits-into-batches-of-1000"),
        pytest.param(1000, [1000], id="exact-multiple-of-batch-size"),
    ],
)
def test_delete_objects_pass_batches_by_1000(
    mock_s3_client: S3Client, num_keys: int, expected_call_sizes: list[int]
) -> None:
    """Keys are deleted via batched API calls, each capped at 1000 objects."""
    keys = [f"batch/file_{i:04d}.txt" for i in range(num_keys)]
    put_objects(mock_s3_client, TEST_BUCKET, keys, body=b"x")
    call_sizes = _spy_delete_objects_batch_sizes(mock_s3_client)

    errors = delete_objects(TEST_BUCKET, keys)

    assert errors == []
    assert call_sizes == expected_call_sizes
    for k in keys:
        assert object_exists(f"{TEST_BUCKET}/{k}") is False


@pytest.mark.s3
def test_delete_objects_pass_propagates_per_key_errors_from_response(mock_s3_client: S3Client) -> None:
    """Per-key errors returned in the S3 response's Errors field are surfaced in the returned list."""
    fake_error = {"Key": "bad/key.txt", "Code": "AccessDenied", "Message": "Access Denied"}
    original_delete_objects = mock_s3_client.delete_objects

    def mock_delete_objects(**kwargs: Any) -> Any:
        resp = original_delete_objects(**kwargs)
        resp["Errors"] = [fake_error]
        return resp

    mock_s3_client.delete_objects = mock_delete_objects
    errors = delete_objects(TEST_BUCKET, ["some/key.txt"])
    assert errors == [fake_error]


@pytest.mark.s3
def test_delete_objects_removes_all(mock_s3_client: S3Client) -> None:
    """delete_objects removes every listed key in a single call."""
    keys = ["bulk/a.txt", "bulk/b.txt", "bulk/c.txt"]
    for k in keys:
        mock_s3_client.put_object(Bucket=TEST_BUCKET, Key=k, Body=b"data")

    errors = delete_objects(TEST_BUCKET, keys)

    assert errors == []
    for k in keys:
        assert object_exists(f"{TEST_BUCKET}/{k}") is False


@pytest.mark.s3
def test_delete_objects_empty_list_is_noop(mock_s3_client: S3Client) -> None:
    """delete_objects with an empty list makes no API call and returns no errors."""
    mock_s3_client.put_object(Bucket=TEST_BUCKET, Key="keep/me.txt", Body=b"safe")
    errors = delete_objects(TEST_BUCKET, [])
    assert errors == []
    assert object_exists(f"{TEST_BUCKET}/keep/me.txt") is True


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_delete_objects_nonexistent_keys_no_error() -> None:
    """Deleting keys that don't exist returns no errors (S3 delete is idempotent)."""
    errors = delete_objects(TEST_BUCKET, ["ghost/a.txt", "ghost/b.txt"])
    assert errors == []


@pytest.mark.s3
def test_put_and_get_object_bytes_roundtrip(mock_s3_client: S3Client) -> None:
    """put_object_bytes uploads bytes with optional content_type and metadata, and get_object_bytes reads them back."""
    payload = b'{"status": "ok"}'
    s3_path = f"s3://{TEST_BUCKET}/bytes/payload.json"
    resp = put_object_bytes(
        payload,
        s3_path,
        content_type="application/json",
        user_metadata={"source": "unit-test"},
    )
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == HTTP_200
    assert get_object_bytes(s3_path) == payload
    head = mock_s3_client.head_object(Bucket=TEST_BUCKET, Key="bytes/payload.json", ChecksumMode="ENABLED")
    assert head["ContentType"] == "application/json"
    assert head["Metadata"]["source"] == "unit-test"
    assert "ChecksumCRC64NVME" in head


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_put_object_bytes_defaults_without_optional_headers() -> None:
    """put_object_bytes uploads bytes when content_type and user_metadata are omitted."""
    s3_path = f"{TEST_BUCKET}/bytes/raw.bin"
    put_object_bytes(b"raw-bytes", s3_path)
    assert get_object_bytes(s3_path) == b"raw-bytes"


@pytest.mark.parametrize(
    ("code", "status", "expected"),
    [
        pytest.param("NoSuchKey", 404, True, id="no-such-key"),
        pytest.param("NoSuchBucket", 400, True, id="no-such-bucket"),
        pytest.param("CustomCode", 404, True, id="404-with-custom-code"),
        pytest.param("AccessDenied", 403, False, id="access-denied"),
        pytest.param("InternalError", 500, False, id="internal-error"),
    ],
)
def test_is_not_found_client_error(code: str, status: int, expected: bool) -> None:
    """Classify S3 ClientError instances into not-found vs other errors."""
    exc = ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "GetObject")
    assert is_not_found_client_error(exc) is expected


@pytest.mark.s3
@pytest.mark.parametrize(
    ("key", "seed_body", "expected"),
    [
        pytest.param("present/data.bin", b"present-bytes", b"present-bytes", id="existing-object"),
        pytest.param("missing/data.bin", None, None, id="missing-object"),
    ],
)
def test_get_object_bytes_if_exists_existing_and_missing(
    mock_s3_client: S3Client,
    caplog: pytest.LogCaptureFixture,
    key: str,
    seed_body: bytes | None,
    expected: bytes | None,
) -> None:
    """Return payload bytes when present and None without ERROR logs when absent."""
    if seed_body is not None:
        mock_s3_client.put_object(Bucket=TEST_BUCKET, Key=key, Body=seed_body)
    with caplog.at_level(logging.ERROR):
        assert get_object_bytes_if_exists(f"{TEST_BUCKET}/{key}") == expected
    assert caplog.records == []


@pytest.mark.s3
def test_get_object_bytes_if_exists_non_404_logs_and_reraises(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log an ERROR record and re-raise when S3 returns a non-not-found ClientError."""

    def raise_access_denied(**_kwargs: object) -> None:
        raise ClientError(
            {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            "GetObject",
        )

    monkeypatch.setattr(mock_s3_client, "get_object", raise_access_denied)
    with caplog.at_level(logging.ERROR), pytest.raises(ClientError, match="AccessDenied"):
        get_object_bytes_if_exists(f"{TEST_BUCKET}/denied/data.bin")
    assert any("Error reading object" in r.getMessage() for r in caplog.records)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize("present", [True, False], ids=["existing-object", "missing-object"])
def test_get_object_crc64nvme(*, present: bool) -> None:
    """Return base64 CRC64NVME digest for existing objects and None when absent."""
    path = f"s3://{TEST_BUCKET}/crc/item.bin"
    if present:
        put_object_bytes(b"crc-payload-123", path)
        assert get_object_crc64nvme(path) is not None
    else:
        assert get_object_crc64nvme(path) is None


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_and_verify_object_succeeds() -> None:
    """Copy an object with CRC64NVME and verify destination checksum matches source."""
    src = f"s3://{TEST_BUCKET}/src/item.bin"
    dst = f"s3a://{ALT_BUCKET}/dst/item.bin"
    put_object_bytes(b"crc-payload-123", src)
    src_crc = get_object_crc64nvme(src)

    verified_crc = copy_and_verify_object(src, dst)
    assert verified_crc == src_crc
    assert get_object_bytes(dst) == b"crc-payload-123"


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("setup_case", "expected_arg", "exc_cls", "match"),
    [
        pytest.param("none", "WRONGCRC====", ValueError, "CRC64NVME mismatch", id="checksum-mismatch"),
        pytest.param("missing-dest-crc", None, RuntimeError, "missing ChecksumCRC64NVME", id="missing-dest-checksum"),
    ],
)
def test_copy_and_verify_object_error_cases(
    monkeypatch: pytest.MonkeyPatch,
    setup_case: str,
    expected_arg: str | None,
    exc_cls: type[Exception],
    match: str,
) -> None:
    """Raise ValueError or RuntimeError when destination checksum retrieval or digest verification fails."""
    src = f"s3://{TEST_BUCKET}/src/err.bin"
    dst = f"s3://{ALT_BUCKET}/dst/err.bin"
    put_object_bytes(b"payload", src)

    if setup_case == "missing-dest-crc":
        monkeypatch.setattr(object_utils, "get_object_crc64nvme", lambda s3_path: "abc" if s3_path == src else None)

    with pytest.raises(exc_cls, match=match):
        copy_and_verify_object(src, dst, expected_crc64nvme=expected_arg)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("preseed_dest_bytes", "expected_copied"),
    [
        pytest.param(None, True, id="copies-when-destination-missing"),
        pytest.param(b"stale-bytes", True, id="copies-when-checksum-differs"),
        pytest.param(b"crc-payload-123", False, id="skips-when-checksum-matches"),
    ],
)
def test_copy_and_verify_object_if_changed(
    monkeypatch: pytest.MonkeyPatch,
    preseed_dest_bytes: bytes | None,
    *,
    expected_copied: bool,
) -> None:
    """Copy and verify only when destination is missing or has a different CRC64NVME digest."""
    src = f"s3://{TEST_BUCKET}/src/idem.bin"
    dst = f"s3://{ALT_BUCKET}/dst/idem.bin"
    put_object_bytes(b"crc-payload-123", src)
    src_crc = get_object_crc64nvme(src)
    assert src_crc is not None
    if preseed_dest_bytes is not None:
        put_object_bytes(preseed_dest_bytes, dst)

    if not expected_copied:
        monkeypatch.setattr(
            object_utils,
            "copy_object",
            lambda _s, _d: pytest.fail("copy_object must not run when checksums match"),
        )

    verified_crc, copied = copy_and_verify_object_if_changed(src, dst)
    assert verified_crc == src_crc
    assert copied is expected_copied
    assert get_object_bytes(dst) == b"crc-payload-123"


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("start", "end_inclusive"),
    [
        pytest.param(-1, 2, id="negative-start"),
        pytest.param(5, 2, id="end-before-start"),
    ],
)
def test_read_object_range_invalid_bounds(start: int, end_inclusive: int) -> None:
    """Raise ValueError when read_object_range receives negative or inverted byte bounds."""
    with pytest.raises(ValueError, match="Invalid byte range"):
        read_object_range(f"s3://{TEST_BUCKET}/parquet/sample.parquet", start, end_inclusive)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("offset", "whence", "match"),
    [
        pytest.param(0, 99, "Unsupported whence", id="unsupported-whence"),
        pytest.param(-1, io.SEEK_SET, "Negative seek", id="negative-position"),
    ],
)
def test_s3_range_reader_invalid_seek(offset: int, whence: int, match: str) -> None:
    """Raise ValueError when S3RangeReader.seek receives an invalid whence or negative offset."""
    s3_path = f"s3://{TEST_BUCKET}/parquet/seek_err.bin"
    put_object_bytes(b"abcdef", s3_path)
    with S3RangeReader(s3_path) as reader, pytest.raises(ValueError, match=match):
        reader.seek(offset, whence)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_read_object_range_and_s3_range_reader_parquet_schema() -> None:
    """Read Parquet schema and byte ranges via S3RangeReader without downloading full object."""
    slice_len = 4
    buf = io.BytesIO()
    pq.write_table(pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]}), buf)
    payload = buf.getvalue()
    s3_path = f"s3://{TEST_BUCKET}/parquet/sample.parquet"
    put_object_bytes(payload, s3_path)

    assert read_object_range(s3_path, 0, slice_len - 1) == payload[:slice_len]

    with S3RangeReader(s3_path) as reader:
        assert reader.readable() is True
        assert reader.seekable() is True
        schema = pq.read_schema(reader)
        assert schema.names == ["id", "name"]


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("offset", "whence", "expected_pos", "expected_tail"),
    [
        pytest.param(0, io.SEEK_SET, 0, b"abcdef", id="seek-set-start"),
        pytest.param(4, io.SEEK_SET, 4, b"ef", id="seek-set-offset"),
        pytest.param(4, io.SEEK_CUR, 4, b"ef", id="seek-cur-from-zero"),
        pytest.param(-2, io.SEEK_END, 4, b"ef", id="seek-end-negative"),
        pytest.param(0, io.SEEK_END, 6, b"", id="seek-end-eof"),
    ],
)
def test_s3_range_reader_seek_modes(
    offset: int,
    whence: int,
    expected_pos: int,
    expected_tail: bytes,
) -> None:
    """Seek using SEEK_SET, SEEK_CUR, or SEEK_END and read remaining bytes from that offset."""
    read_buffer_len = 8
    s3_path = f"s3://{TEST_BUCKET}/parquet/seek_modes.bin"
    put_object_bytes(b"abcdef", s3_path)

    with S3RangeReader(s3_path) as reader:
        assert reader.seek(offset, whence) == expected_pos
        assert reader.tell() == expected_pos
        buf = bytearray(read_buffer_len)
        count = reader.readinto(buf)
        assert count == len(expected_tail)
        assert bytes(buf[:count]) == expected_tail


@pytest.mark.s3
@pytest.mark.parametrize(
    ("file_size", "expect_full_object"),
    [
        pytest.param(10, False, id="small-known-single-part"),
        pytest.param(None, True, id="unknown-size-streaming"),
        pytest.param(8 * 1024 * 1024, True, id="multipart-threshold"),
    ],
)
def test_upload_fileobj_sets_checksum_type_full_object_for_multipart_or_unknown(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
    file_size: int | None,
    *,
    expect_full_object: bool,
) -> None:
    """Attach ChecksumType=FULL_OBJECT on multipart or unknown-size uploads and omit it on small single-part puts."""
    captured_extra_args: list[dict[str, object]] = []
    original_upload = mock_s3_client.upload_fileobj

    min_positional_with_extra_args = 4

    def _spy_upload(*args: object, **kwargs: object) -> object:
        raw_extra = args[3] if len(args) >= min_positional_with_extra_args else kwargs.get("ExtraArgs")
        captured_extra_args.append(dict(raw_extra) if isinstance(raw_extra, dict) else {})
        return original_upload(*args, **kwargs)

    monkeypatch.setattr(mock_s3_client, "upload_fileobj", _spy_upload)
    small_payload = io.BytesIO(b"small-payload")
    assert upload_fileobj(small_payload, f"s3://{TEST_BUCKET}/ck/obj.bin", file_size=file_size, show_progress=False)
    assert len(captured_extra_args) == 1
    assert captured_extra_args[0]["ChecksumAlgorithm"] == "CRC64NVME"
    if expect_full_object:
        assert captured_extra_args[0].get("ChecksumType") == "FULL_OBJECT"
    else:
        assert "ChecksumType" not in captured_extra_args[0]


@pytest.mark.s3
@pytest.mark.parametrize("size", [3, DEFAULT_MULTIPART_THRESHOLD + 1], ids=["small", "above_multipart_threshold"])
def test_copy_object_uses_single_copy_object_request(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
    size: int,
) -> None:
    """Copy via one CopyObject call with MetadataDirective=COPY and CRC64NVME, never UploadPartCopy.

    MinIO rejects UploadPartCopy for uploads created with a checksum algorithm
    ("checksum missing, want CRC64NVME, got ''").
    """
    payload = b"x" * size
    mock_s3_client.put_object(
        Bucket=TEST_BUCKET, Key="src/file.bin", Body=payload, Metadata={"k": "v"}, ChecksumAlgorithm="CRC64NVME"
    )
    source_crc = get_object_crc64nvme(f"{TEST_BUCKET}/src/file.bin")
    captured_kwargs: list[dict[str, object]] = []
    original_copy_object = mock_s3_client.copy_object

    def _spy_copy_object(**kwargs: object) -> object:
        captured_kwargs.append(dict(kwargs))
        return original_copy_object(**kwargs)  # pyright: ignore[reportArgumentType]

    def _fail_upload_part_copy(**_kwargs: object) -> None:
        pytest.fail("UploadPartCopy must not be used")

    monkeypatch.setattr(mock_s3_client, "copy_object", _spy_copy_object)
    monkeypatch.setattr(mock_s3_client, "upload_part_copy", _fail_upload_part_copy)
    copy_object(f"s3://{TEST_BUCKET}/src/file.bin", f"s3://{ALT_BUCKET}/dst/file.bin")

    assert len(captured_kwargs) == 1
    assert captured_kwargs[0]["MetadataDirective"] == "COPY"
    assert captured_kwargs[0]["ChecksumAlgorithm"] == "CRC64NVME"
    assert get_object_bytes(f"{ALT_BUCKET}/dst/file.bin") == payload
    assert get_object_crc64nvme(f"{ALT_BUCKET}/dst/file.bin") == source_crc


@pytest.mark.s3
def test_copy_object_streams_objects_above_copy_object_limit(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Objects above the CopyObject size limit are re-uploaded with a client-computed CRC64NVME."""
    payload = b"streamed copy payload"
    source = f"s3://{TEST_BUCKET}/src/large.bin"
    destination = f"s3://{ALT_BUCKET}/dst/large.bin"
    mock_s3_client.put_object(
        Bucket=TEST_BUCKET,
        Key="src/large.bin",
        Body=payload,
        Metadata={"md5": "abc123"},
        ContentType="application/x-parquet",
        ChecksumAlgorithm="CRC64NVME",
    )
    source_crc = get_object_crc64nvme(source)

    def _fail_copy_object(**_kwargs: object) -> None:
        pytest.fail("CopyObject must not be used above S3_MAX_COPY_OBJECT_SIZE")

    monkeypatch.setattr(object_utils, "S3_MAX_COPY_OBJECT_SIZE", len(payload) - 1)
    monkeypatch.setattr(mock_s3_client, "copy_object", _fail_copy_object)
    copy_object(source, destination)

    resp = mock_s3_client.head_object(Bucket=ALT_BUCKET, Key="dst/large.bin")
    assert get_object_bytes(destination) == payload
    assert get_object_crc64nvme(destination) == source_crc
    assert resp["Metadata"] == {"md5": "abc123"}
    assert resp["ContentType"] == "application/x-parquet"
