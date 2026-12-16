"""Shared S3 staging, manifest, and checksum helpers for NCBI FTP unit and E2E tests."""

import hashlib
from pathlib import Path, PurePosixPath
from typing import Final

from types_boto3_s3.client import S3Client

from tests.helpers.paths_and_constants import TEST_BUCKET as TEST_BUCKET_STR

TEST_BUCKET: Final[PurePosixPath] = PurePosixPath(TEST_BUCKET_STR)


def md5_hex(data: bytes) -> str:
    """Return the lowercase hexadecimal MD5 digest of ``data``.

    :param bytes data: Payload bytes.
    :return str: Hex-encoded MD5 digest.
    """
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


def write_manifest(tmp_path: Path, accessions: list[str], name: str = "manifest.txt") -> Path:
    """Write a manifest file containing one accession per line.

    :param Path tmp_path: Target directory.
    :param list[str] accessions: Accession strings to write.
    :param str name: Filename inside ``tmp_path``.
    :return Path: Written manifest file path.
    """
    path = tmp_path / name
    path.write_text("\n".join(accessions) + "\n", encoding="utf-8")
    return path


def stage_files_with_sidecars(
    s3: S3Client,
    staging_base: PurePosixPath,
    files: dict[PurePosixPath, bytes],
    *,
    bucket: PurePosixPath = TEST_BUCKET,
    with_md5: bool = True,
    with_crc64: bool = False,
) -> list[PurePosixPath]:
    """Stage files under ``staging_base`` in S3 with optional ``.md5`` and ``.crc64nvme`` sidecars.

    :param S3Client s3: Boto3 ``S3Client`` instance.
    :param PurePosixPath staging_base: Base S3 key prefix.
    :param dict[PurePosixPath, bytes] files: Mapping of relative file paths to payload bytes.
    :param PurePosixPath bucket: Target S3 bucket path.
    :param bool with_md5: Whether to upload ``.md5`` sidecar objects.
    :param bool with_crc64: Whether to upload ``.crc64nvme`` sidecar objects.
    :return list[PurePosixPath]: Staged data file keys (excluding sidecar keys).
    """
    keys: list[PurePosixPath] = []
    for fname, content in files.items():
        key = staging_base / fname
        s3.put_object(Bucket=str(bucket), Key=str(key), Body=content)
        keys.append(key)
        if with_md5:
            s3.put_object(
                Bucket=str(bucket),
                Key=str(key.with_name(f"{key.name}.md5")),
                Body=md5_hex(content).encode("utf-8"),
            )
        if with_crc64:
            s3.put_object(
                Bucket=str(bucket),
                Key=str(key.with_name(f"{key.name}.crc64nvme")),
                Body=b"fake-crc",
            )
    return keys


def list_all_keys(
    s3: S3Client,
    bucket: PurePosixPath = TEST_BUCKET,
    prefix: PurePosixPath | None = None,
) -> list[PurePosixPath]:
    """List all object keys in ``bucket`` under an optional ``prefix``.

    :param S3Client s3: Boto3 ``S3Client`` instance.
    :param PurePosixPath bucket: Target S3 bucket path.
    :param PurePosixPath | None prefix: Optional key prefix filter.
    :return list[PurePosixPath]: Sorted list of S3 object keys.
    """
    keys: list[PurePosixPath] = []
    paginator = s3.get_paginator("list_objects_v2")
    paginate_kwargs: dict[str, str] = {"Bucket": str(bucket)}
    if prefix is not None:
        paginate_kwargs["Prefix"] = str(prefix)
    for page in paginator.paginate(**paginate_kwargs):
        keys.extend(PurePosixPath(obj["Key"]) for obj in page.get("Contents", []))
    return sorted(keys)
