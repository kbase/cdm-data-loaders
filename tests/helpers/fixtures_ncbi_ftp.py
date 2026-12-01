"""Shared S3 staging, manifest, and checksum helpers for NCBI FTP unit and E2E tests."""

import hashlib
from pathlib import Path, PurePosixPath
from typing import Final

from types_boto3_s3.client import S3Client

from tests.helpers.paths_and_constants import TEST_BUCKET as TEST_BUCKET_STR

TEST_BUCKET: Final[PurePosixPath] = PurePosixPath(TEST_BUCKET_STR)


def md5_hex(data: bytes) -> str:
    """Return the lowercase hexadecimal MD5 digest of ``data``.

    :param data: Payload bytes.
    :type data: bytes
    :return: Hex-encoded MD5 digest.
    :rtype: str
    """
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


def write_manifest(tmp_path: Path, accessions: list[str], name: str = "manifest.txt") -> Path:
    """Write a manifest file containing one accession per line.

    :param tmp_path: Target directory.
    :type tmp_path: Path
    :param accessions: Accession strings to write.
    :type accessions: list[str]
    :param name: Filename inside ``tmp_path``.
    :type name: str
    :return: Written manifest file path.
    :rtype: Path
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

    :param s3: Boto3 ``S3Client`` instance.
    :type s3: S3Client
    :param staging_base: Base S3 key prefix.
    :type staging_base: PurePosixPath
    :param files: Mapping of relative file paths to payload bytes.
    :type files: dict[PurePosixPath, bytes]
    :param bucket: Target S3 bucket path.
    :type bucket: PurePosixPath
    :param with_md5: Whether to upload ``.md5`` sidecar objects.
    :type with_md5: bool
    :param with_crc64: Whether to upload ``.crc64nvme`` sidecar objects.
    :type with_crc64: bool
    :return: Staged data file keys (excluding sidecar keys).
    :rtype: list[PurePosixPath]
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

    :param s3: Boto3 ``S3Client`` instance.
    :type s3: S3Client
    :param bucket: Target S3 bucket path.
    :type bucket: PurePosixPath
    :param prefix: Optional key prefix filter.
    :type prefix: PurePosixPath | None
    :return: Sorted list of S3 object keys.
    :rtype: list[PurePosixPath]
    """
    keys: list[PurePosixPath] = []
    paginator = s3.get_paginator("list_objects_v2")
    paginate_kwargs: dict[str, str] = {"Bucket": str(bucket)}
    if prefix is not None:
        paginate_kwargs["Prefix"] = str(prefix)
    for page in paginator.paginate(**paginate_kwargs):
        keys.extend(PurePosixPath(obj["Key"]) for obj in page.get("Contents", []))
    return sorted(keys)
