"""Unit tests for ``cdm_data_loaders.utils.urls``."""

import pytest

from cdm_data_loaders.utils.urls import (
    FILE_PROTOCOL,
    is_local_url,
    is_s3_uri,
    join_s3_path,
    normalize_s3_prefix,
    s3_prefix_listing_uri,
    split_s3_path,
    url_protocol,
    validate_relative_posix_str,
)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        pytest.param("/var/data/file.tsv", FILE_PROTOCOL, id="local-posix-path"),
        pytest.param("relative/path.xml", FILE_PROTOCOL, id="relative-path"),
        pytest.param("file:///var/data/file.tsv", FILE_PROTOCOL, id="file-uri"),
        pytest.param("S3://my-bucket/key", "s3", id="uppercase-s3-uri"),
        pytest.param("https://example.org/data.gz", "https", id="https-uri"),
    ],
)
def test_url_protocol(url: str, expected: str) -> None:
    """Return lowercase protocol names and default plain paths to ``file``."""
    assert url_protocol(url) == expected


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        pytest.param("/var/data/file.json", True, id="local-path"),
        pytest.param("file:///var/data/file.json", True, id="file-scheme"),
        pytest.param("s3://bucket/key", False, id="s3-scheme"),
        pytest.param("https://host/item", False, id="https-scheme"),
    ],
)
def test_is_local_url(url: str, expected: bool) -> None:
    """Classify local filesystem paths and ``file://`` URLs as local."""
    assert is_local_url(url) is expected


@pytest.mark.parametrize(
    ("s3_path", "allow_bucket_only", "allow_scheme", "expected"),
    [
        pytest.param("s3://bucket/dir/file.txt", False, True, ("bucket", "dir/file.txt"), id="s3-uri"),
        pytest.param("bucket/dir/file.txt", False, True, ("bucket", "dir/file.txt"), id="bare-bucket-key"),
        pytest.param(
            "bucket/dir with space/file .txt",
            False,
            False,
            ("bucket", "dir with space/file .txt"),
            id="bare-spaces-no-scheme",
        ),
        pytest.param("s3://bucket", True, True, ("bucket", ""), id="bucket-only-no-slash"),
        pytest.param("s3://bucket/", True, True, ("bucket", ""), id="bucket-only-trailing-slash"),
    ],
)
def test_split_s3_path_valid(
    s3_path: str,
    allow_bucket_only: bool,
    allow_scheme: bool,
    expected: tuple[str, str],
) -> None:
    """Split valid S3 URIs and bare bucket/key paths into ``(bucket, key)``."""
    assert split_s3_path(s3_path, allow_bucket_only=allow_bucket_only, allow_scheme=allow_scheme) == expected


@pytest.mark.parametrize(
    ("s3_path", "allow_scheme", "match"),
    [
        pytest.param("", True, "No path found", id="empty"),
        pytest.param("   ", True, "No path found", id="whitespace-only"),
        pytest.param("s3://", True, "No path found", id="scheme-only"),
        pytest.param("s3://bucket/key", False, "URI scheme is not allowed", id="disallowed-scheme"),
        pytest.param("/leading/slash", True, "must start with the bucket name", id="leading-slash"),
        pytest.param("   /key", True, "non-empty bucket name", id="whitespace-bucket"),
        pytest.param("s3://bucket", True, "Could not parse out bucket and key", id="missing-key"),
        pytest.param("s3://bucket/", True, "Could not parse out bucket and key", id="empty-key"),
    ],
)
def test_split_s3_path_invalid(s3_path: str, allow_scheme: bool, match: str) -> None:
    """Raise ``ValueError`` when an S3 path lacks a valid bucket, required key, or uses a disallowed scheme."""
    with pytest.raises(ValueError, match=match):
        split_s3_path(s3_path, allow_scheme=allow_scheme)


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        pytest.param("s3://cdm-lake/path/part.parquet", True, id="s3"),
        pytest.param("s3a://cdm-lake/path/part.parquet", True, id="s3a"),
        pytest.param("s3n://cdm-lake/path/part.parquet", True, id="s3n"),
        pytest.param("S3A://cdm-lake/path/part.parquet", True, id="uppercase-s3a"),
        pytest.param("file:///var/data/part.parquet", False, id="file-uri"),
        pytest.param("/var/data/part.parquet", False, id="local-path"),
        pytest.param("https://example.org/part.parquet", False, id="https"),
        pytest.param("gs://bucket/path/part.parquet", False, id="gcs"),
        pytest.param("s3:foo", False, id="schemeless-s3-colon"),
    ],
)
def test_is_s3_uri(uri: str, *, expected: bool) -> None:
    """Classify s3, s3a, and s3n URIs case-insensitively as S3 URIs."""
    assert is_s3_uri(uri) is expected


@pytest.mark.parametrize(
    ("prefix", "expected"),
    [
        pytest.param("", "", id="empty"),
        pytest.param("/", "", id="slash-only"),
        pytest.param("datasets/uniprot", "datasets/uniprot/", id="unterminated"),
        pytest.param("/datasets/uniprot/", "datasets/uniprot/", id="leading-and-trailing-slashes"),
    ],
)
def test_normalize_s3_prefix(prefix: str, expected: str) -> None:
    """Normalize S3 key prefixes to a single trailing slash or empty string."""
    assert normalize_s3_prefix(prefix) == expected


@pytest.mark.parametrize(
    ("bucket", "prefix", "segments", "expected"),
    [
        pytest.param("cts", "", (), "cts", id="bucket-only"),
        pytest.param("cts", "/staging/", ("run-1", "data/"), "cts/staging/run-1/data", id="prefix-and-segments"),
        pytest.param("cts", "", ("", "/", "a"), "cts/a", id="skips-empty-segments"),
    ],
)
def test_join_s3_path(bucket: str, prefix: str, segments: tuple[str, ...], expected: str) -> None:
    """Join bucket, prefix, and segments into a bare ``<bucket>/<key>`` path."""
    assert join_s3_path(bucket, prefix, *segments) == expected


@pytest.mark.parametrize(
    ("s3_uri", "expected"),
    [
        pytest.param("s3://cts", ("cts", "", "s3://cts"), id="bucket-only"),
        pytest.param("s3a://cdm-lake/raw/ds", ("cdm-lake", "raw/ds/", "s3://cdm-lake/raw/ds/"), id="prefixed"),
    ],
)
def test_s3_prefix_listing_uri(s3_uri: str, expected: tuple[str, str, str]) -> None:
    """Parse an S3 prefix URI into ``(bucket, base_prefix, listing_uri)``."""
    assert s3_prefix_listing_uri(s3_uri) == expected


@pytest.mark.parametrize(
    "rel_path",
    [
        pytest.param("part.parquet", id="single-file"),
        pytest.param("ds/table/part_0.parquet", id="nested-path"),
    ],
)
def test_validate_relative_posix_str_valid(rel_path: str) -> None:
    """Return valid relative POSIX path strings unchanged."""
    assert validate_relative_posix_str(rel_path) == rel_path


@pytest.mark.parametrize(
    "rel_path",
    [
        pytest.param("", id="empty"),
        pytest.param("/abs/file.parquet", id="leading-slash"),
        pytest.param(".", id="dot-only"),
        pytest.param("a/./b.parquet", id="dot-segment"),
        pytest.param("a/../b.parquet", id="dotdot-segment"),
        pytest.param("a//b.parquet", id="empty-segment"),
        pytest.param("a/b/", id="trailing-slash"),
    ],
)
def test_validate_relative_posix_str_invalid(rel_path: str) -> None:
    """Reject empty, absolute, or unsafe relative POSIX path strings."""
    with pytest.raises(ValueError, match="relative POSIX path"):
        validate_relative_posix_str(rel_path)
