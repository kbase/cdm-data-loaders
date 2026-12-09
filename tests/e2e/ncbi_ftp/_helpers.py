"""Shared S3, manifest, and RefSeq summary helpers for NCBI FTP end-to-end tests."""

from dataclasses import replace
from pathlib import Path, PurePosixPath
from typing import Any, Final

import pytest
from types_boto3_s3.client import S3Client

from cdm_data_loaders.datasets.ncbi_ftp.assembly import build_accession_path
from cdm_data_loaders.datasets.ncbi_ftp.summary import (
    AssemblyRecord,
    filter_by_prefix_range,
    parse_assembly_summary,
)
from tests.helpers.fixtures_ncbi_ftp import md5_hex
from tests.helpers.paths_and_constants import TEST_DATA_DIR

STABLE_PREFIX: Final[str] = "900"
REFSEQ_SUMMARY_FRAGMENT_PATH: Final[Path] = TEST_DATA_DIR / "ncbi" / "ncbi_ftp" / "assembly_summary_refseq_fragment.txt"

s3_backends: Final[pytest.MarkDecorator] = pytest.mark.parametrize("s3_client", ["ceph", "mock"], indirect=True)


def load_and_filter_refseq(
    prefix: str = STABLE_PREFIX,
    summary_path: Path = REFSEQ_SUMMARY_FRAGMENT_PATH,
) -> tuple[dict[str, AssemblyRecord], dict[str, AssemblyRecord]]:
    """Parse the RefSeq assembly summary fragment from disk and filter to ``prefix``.

    :param prefix: Three-digit accession prefix range bound.
    :type prefix: str
    :param summary_path: Path to the RefSeq assembly summary TSV fixture.
    :type summary_path: Path
    :return: Pair ``(full_parsed, filtered)`` of accession-to-record dicts.
    :rtype: tuple[dict[str, AssemblyRecord], dict[str, AssemblyRecord]]
    """
    full = parse_assembly_summary(summary_path)
    filtered = filter_by_prefix_range(full, prefix_from=prefix, prefix_to=prefix)
    return full, filtered


def clone_assemblies(assemblies: dict[str, AssemblyRecord]) -> dict[str, AssemblyRecord]:
    """Return a copy of ``assemblies`` with cloned ``AssemblyRecord`` instances.

    :param assemblies: Source accession-to-record mapping.
    :type assemblies: dict[str, AssemblyRecord]
    :return: Cloned mapping safe for in-place test mutation.
    :rtype: dict[str, AssemblyRecord]
    """
    return {acc: replace(rec) for acc, rec in assemblies.items()}


def stage_files_to_s3(
    s3: S3Client,
    bucket: PurePosixPath,
    local_dir: Path,
    staging_prefix: PurePosixPath,
) -> list[PurePosixPath]:
    """Upload a local directory tree to ``staging_prefix`` in ``bucket``.

    :param s3: Boto3 ``S3Client`` instance.
    :type s3: S3Client
    :param bucket: Target S3 bucket name.
    :type bucket: PurePosixPath
    :param local_dir: Local root directory to upload.
    :type local_dir: Path
    :param staging_prefix: Target S3 key prefix.
    :type staging_prefix: PurePosixPath
    :return: Uploaded S3 keys.
    :rtype: list[PurePosixPath]
    """
    local_root = Path(local_dir)
    keys: list[PurePosixPath] = []
    for path in sorted(local_root.rglob("*")):
        if path.is_dir():
            continue
        rel = path.relative_to(local_root)
        key = staging_prefix / rel
        s3.upload_file(Filename=str(path), Bucket=str(bucket), Key=str(key))
        keys.append(key)
    return keys


def seed_lakehouse(
    s3: S3Client,
    bucket: PurePosixPath,
    accession: str,
    files: dict[PurePosixPath, str | bytes],
    path_prefix: PurePosixPath,
    assembly_dir: PurePosixPath | None = None,
) -> list[PurePosixPath]:
    """Seed assembly files with MD5 user metadata at the Lakehouse destination path.

    :param s3: Boto3 ``S3Client`` instance.
    :type s3: S3Client
    :param bucket: Target S3 bucket name.
    :type bucket: PurePosixPath
    :param accession: Assembly accession identifier.
    :type accession: str
    :param files: Mapping of relative file paths to text or byte contents.
    :type files: dict[PurePosixPath, str | bytes]
    :param path_prefix: Lakehouse key prefix.
    :type path_prefix: PurePosixPath
    :param assembly_dir: Optional full assembly directory name; defaults to ``accession``.
    :type assembly_dir: PurePosixPath | None
    :return: Seeded S3 keys.
    :rtype: list[PurePosixPath]
    """
    adir = assembly_dir or PurePosixPath(accession)
    rel = build_accession_path(adir)
    keys: list[PurePosixPath] = []
    prefix = PurePosixPath(path_prefix)
    for fname, content in files.items():
        key = prefix / rel / fname
        body = content.encode("utf-8") if isinstance(content, str) else content
        md5 = md5_hex(body)
        s3.put_object(Bucket=str(bucket), Key=str(key), Body=body, Metadata={"md5": md5})
        keys.append(key)
    return keys


def get_object_metadata(s3: S3Client, bucket: PurePosixPath, key: PurePosixPath) -> dict[str, Any]:
    """Return the user metadata dictionary for an S3 object via ``HeadObject``.

    :param s3: Boto3 ``S3Client`` instance.
    :type s3: S3Client
    :param bucket: Bucket name.
    :type bucket: PurePosixPath
    :param key: S3 object key.
    :type key: PurePosixPath
    :return: User metadata dictionary.
    :rtype: dict[str, Any]
    """
    resp = s3.head_object(Bucket=str(bucket), Key=str(key))
    return resp.get("Metadata", {})
