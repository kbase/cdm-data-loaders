"""End-to-end tests for Phase 3 promote and archive workflows.

Pre-stages synthetic assembly files in S3 and exercises ``promote_from_s3``
and ``_archive_assemblies`` across manifests, archives, dry-run mode,
manifest trimming, descriptors, and incomplete staging.
"""

import json
from http import HTTPStatus
from pathlib import Path, PurePosixPath
from typing import Final

import pytest
from types_boto3_s3.client import S3Client

from cdm_data_loaders.datasets.ncbi_ftp.assembly import build_accession_path
from cdm_data_loaders.datasets.ncbi_ftp.constants import DEFAULT_DESTINATION_PREFIX
from cdm_data_loaders.datasets.ncbi_ftp.metadata import (
    build_archive_descriptor_key,
    build_descriptor_key,
    create_descriptor,
)
from cdm_data_loaders.datasets.ncbi_ftp.promote import _archive_assemblies, promote_from_s3
from tests.e2e.ncbi_ftp._helpers import (
    get_object_metadata,
    s3_backends,
    seed_lakehouse,
)
from tests.helpers.fixtures_ncbi_ftp import (
    list_all_keys,
    md5_hex,
    stage_files_with_sidecars,
    write_manifest,
)

ACCESSION_A: Final[str] = "GCF_900000001.1"
ASSEMBLY_DIR_A: Final[PurePosixPath] = PurePosixPath("GCF_900000001.1_FakeAssemblyA")
ACCESSION_B: Final[str] = "GCF_900000002.1"
ASSEMBLY_DIR_B: Final[PurePosixPath] = PurePosixPath("GCF_900000002.1_FakeAssemblyB")
ACCESSION_C: Final[str] = "GCF_900000003.1"
ASSEMBLY_DIR_C: Final[PurePosixPath] = PurePosixPath("GCF_900000003.1_FakeAssemblyC")

STAGING_PREFIX: Final[PurePosixPath] = PurePosixPath("staging") / "run1"
ARCHIVE_PREFIX: Final[PurePosixPath] = DEFAULT_DESTINATION_PREFIX / "archive" / "2024-01"

FAKE_GENOMIC: Final[bytes] = b">seq1\nATCGATCG\n"
FAKE_PROTEIN: Final[bytes] = b">prot1\nMKKL\n"
EXPECTED_STAGED_ASSEMBLY_FILES: Final[int] = 2


def _stage_many(
    s3: S3Client,
    bucket: PurePosixPath,
    assembly_dir: PurePosixPath,
    files: dict[PurePosixPath, bytes],
    *,
    with_md5: bool = True,
) -> None:
    """Stage ``files`` with optional ``.md5`` sidecars under the standard staging prefix.

    :param s3: Boto3 ``S3Client`` instance.
    :type s3: S3Client
    :param bucket: Target staging S3 bucket.
    :type bucket: PurePosixPath
    :param assembly_dir: Assembly directory name used to derive relative accession path.
    :type assembly_dir: PurePosixPath
    :param files: Mapping of relative file paths to byte payloads.
    :type files: dict[PurePosixPath, bytes]
    :param with_md5: Whether to upload ``.md5`` sidecar objects.
    :type with_md5: bool
    """
    stage_files_with_sidecars(
        s3,
        STAGING_PREFIX / build_accession_path(assembly_dir),
        files,
        bucket=bucket,
        with_md5=with_md5,
    )


def _stage_assembly(
    s3: S3Client,
    bucket: PurePosixPath,
    assembly_dir: PurePosixPath,
    *,
    with_md5: bool = True,
) -> dict[PurePosixPath, bytes]:
    """Stage genomic and protein files for ``assembly_dir`` and return the staged mapping.

    :param s3: Boto3 ``S3Client`` instance.
    :type s3: S3Client
    :param bucket: Target staging S3 bucket.
    :type bucket: PurePosixPath
    :param assembly_dir: Assembly directory name.
    :type assembly_dir: PurePosixPath
    :param with_md5: Whether to upload ``.md5`` sidecar objects.
    :type with_md5: bool
    :return: Staged ``relative_path -> payload_bytes`` dictionary.
    :rtype: dict[PurePosixPath, bytes]
    """
    files = {
        assembly_dir.with_name(f"{assembly_dir.name}_genomic.fna.gz"): FAKE_GENOMIC,
        assembly_dir.with_name(f"{assembly_dir.name}_protein.faa.gz"): FAKE_PROTEIN,
    }
    _stage_many(s3, bucket, assembly_dir, files, with_md5=with_md5)
    return files


@pytest.mark.s3
@s3_backends
def test_promote_from_staging(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Staged files appear at the final Lakehouse path with MD5 metadata."""
    staged_files = _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    assert report["promoted"] >= len(staged_files)
    assert report["failed"] == 0
    assert report["dry_run"] is False

    final_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(final_keys) >= len(staged_files)

    for key in final_keys:
        meta = get_object_metadata(s3_client, test_bucket, key)
        assert "md5" in meta, f"Missing md5 metadata on {key}"


@pytest.mark.s3
@s3_backends
def test_promote_idempotent(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Second promote on empty staging promotes zero files and leaves the Lakehouse unchanged."""
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)

    report1 = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )
    keys_after_first = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")

    report2 = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )
    keys_after_second = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")

    assert report1["failed"] == 0
    assert report1["promoted"] == EXPECTED_STAGED_ASSEMBLY_FILES
    assert report2["failed"] == 0
    assert report2["promoted"] == 0
    assert len(keys_after_first) == EXPECTED_STAGED_ASSEMBLY_FILES
    assert keys_after_first == keys_after_second


@pytest.mark.s3
@s3_backends
def test_archive_updated(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Updated assemblies are archived before overwrite."""
    old_files: dict[PurePosixPath, str | bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): "old genomic content",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): "old protein content",
    }
    seed_lakehouse(s3_client, test_bucket, ACCESSION_A, old_files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A)
    staged_files = _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)

    updated_manifest = write_manifest(tmp_path, [ACCESSION_A], "updated_manifest.txt")

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        updated_manifest_path=updated_manifest,
        ncbi_release="2024-01",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    assert report["archived"] >= len(old_files)
    assert report["promoted"] >= len(staged_files)
    assert report["failed"] == 0

    archive_keys = list_all_keys(s3_client, test_bucket, ARCHIVE_PREFIX)
    assert len(archive_keys) >= len(old_files)

    for key in archive_keys:
        assert "updated" in key.parts
        assert "2024-01" in key.parts


@pytest.mark.s3
@s3_backends
def test_archive_removed(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Removed assemblies are archived and source objects are deleted."""
    files: dict[PurePosixPath, str | bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): "content to archive",
    }
    seed_lakehouse(s3_client, test_bucket, ACCESSION_A, files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A)

    removed_manifest = write_manifest(tmp_path, [ACCESSION_A], "removed_manifest.txt")

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        removed_manifest_path=removed_manifest,
        ncbi_release="2024-01",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    assert report["archived"] >= len(files)
    assert report["failed"] == 0

    archive_keys = list_all_keys(s3_client, test_bucket, ARCHIVE_PREFIX)
    assert len(archive_keys) >= len(files)

    for key in archive_keys:
        assert "replaced_or_suppressed" in key.parts

    rel = build_accession_path(ASSEMBLY_DIR_A)
    source_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / rel)
    assert len(source_keys) == 0, f"Expected source objects deleted, found: {source_keys}"


@pytest.mark.s3
@s3_backends
def test_promote_dry_run(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Dry-run reports promoted count while creating no objects at the final path."""
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        dry_run=True,
    )

    assert report["dry_run"] is True
    assert report["promoted"] >= 1

    final_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(final_keys) == 0, f"Dry-run should not create objects, found: {final_keys}"


@pytest.mark.s3
@s3_backends
def test_trims_manifest(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Transfer manifest in S3 is trimmed to exclude promoted accessions."""
    manifest_key = PurePosixPath("ncbi") / "transfer_manifest.txt"
    manifest_lines = [
        "/genomes/all/GCF/900/000/001/GCF_900000001.1_FakeAssemblyA/\n",
        "/genomes/all/GCF/900/000/002/GCF_900000002.1_FakeAssemblyB/\n",
        "/genomes/all/GCF/900/000/003/GCF_900000003.1_FakeAssemblyC/\n",
    ]
    s3_client.put_object(Bucket=str(staging_test_bucket), Key=str(manifest_key), Body="".join(manifest_lines).encode())

    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_B)

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        manifest_s3_key=manifest_key,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    assert report["failed"] == 0

    resp = s3_client.get_object(Bucket=str(staging_test_bucket), Key=str(manifest_key))
    remaining = resp["Body"].read().decode()
    remaining_lines = [line.strip() for line in remaining.strip().splitlines() if line.strip()]

    assert len(remaining_lines) == 1, f"Expected 1 remaining entry, got {len(remaining_lines)}: {remaining_lines}"
    assert "GCF_900000003" in remaining_lines[0]


@pytest.mark.s3
@s3_backends
def test_incomplete_staging(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Staging containing only ``.md5`` sidecars promotes zero objects."""
    rel = build_accession_path(ASSEMBLY_DIR_A)
    base = STAGING_PREFIX / rel
    fname = PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz")
    md5_key = base / fname.with_name(f"{fname.name}.md5")
    s3_client.put_object(Bucket=str(staging_test_bucket), Key=str(md5_key), Body=md5_hex(FAKE_GENOMIC).encode())

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    assert report["promoted"] == 0
    assert report["failed"] == 0

    final_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(final_keys) == 0


@pytest.mark.s3
@s3_backends
def test_promote_creates_descriptor_with_resources_and_md5_hashes(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Promote writes a JSON descriptor referencing promoted Lakehouse files and MD5 hashes."""
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    descriptor_key = build_descriptor_key(ASSEMBLY_DIR_A, DEFAULT_DESTINATION_PREFIX)
    obj = s3_client.get_object(Bucket=str(test_bucket), Key=str(descriptor_key))
    body = json.loads(obj["Body"].read())

    assert body["identifier"] == f"NCBI:{ACCESSION_A}"
    assert body["resource_type"] == "dataset"
    resource_paths = [r["path"] for r in body["resources"]]
    assert len(resource_paths) == EXPECTED_STAGED_ASSEMBLY_FILES
    assert all(f"{DEFAULT_DESTINATION_PREFIX / 'raw_data'}/" in p for p in resource_paths)
    for resource in body["resources"]:
        assert "hash" in resource, f"Expected hash in resource: {resource}"


@pytest.mark.s3
@s3_backends
def test_promote_multiple_assemblies_creates_separate_descriptors(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Each promoted assembly receives a separate metadata descriptor."""
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_B)

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    for assembly_dir, accession in [(ASSEMBLY_DIR_A, ACCESSION_A), (ASSEMBLY_DIR_B, ACCESSION_B)]:
        key = build_descriptor_key(assembly_dir, DEFAULT_DESTINATION_PREFIX)
        obj = s3_client.get_object(Bucket=str(test_bucket), Key=str(key))
        body = json.loads(obj["Body"].read())
        assert body["identifier"] == f"NCBI:{accession}"


@pytest.mark.s3
@s3_backends
def test_archive_updated_copies_descriptor(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Archiving an updated assembly also copies its descriptor under ``archive/``."""
    old_files: dict[PurePosixPath, str | bytes] = {PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): "old content"}
    seed_lakehouse(s3_client, test_bucket, ACCESSION_A, old_files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A)
    descriptor = create_descriptor(ASSEMBLY_DIR_A, ACCESSION_A, [])
    descriptor_key = build_descriptor_key(ASSEMBLY_DIR_A, DEFAULT_DESTINATION_PREFIX)
    s3_client.put_object(Bucket=str(test_bucket), Key=str(descriptor_key), Body=json.dumps(descriptor).encode())

    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)
    updated_manifest = write_manifest(tmp_path, [ACCESSION_A], "updated_manifest.txt")

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        updated_manifest_path=updated_manifest,
        ncbi_release="2024-01",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    archive_key = build_archive_descriptor_key(ASSEMBLY_DIR_A, "2024-01", DEFAULT_DESTINATION_PREFIX, "updated")
    resp = s3_client.head_object(Bucket=str(test_bucket), Key=str(archive_key))
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == HTTPStatus.OK


@pytest.mark.s3
@s3_backends
def test_archive_removed_copies_descriptor(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Archiving a removed assembly also copies its descriptor under ``archive/``."""
    files: dict[PurePosixPath, str | bytes] = {PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): "content"}
    seed_lakehouse(s3_client, test_bucket, ACCESSION_A, files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A)
    descriptor = create_descriptor(ASSEMBLY_DIR_A, ACCESSION_A, [])
    descriptor_key = build_descriptor_key(ASSEMBLY_DIR_A, DEFAULT_DESTINATION_PREFIX)
    s3_client.put_object(Bucket=str(test_bucket), Key=str(descriptor_key), Body=json.dumps(descriptor).encode())

    removed_manifest = write_manifest(tmp_path, [ACCESSION_A], "removed_manifest.txt")

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        removed_manifest_path=removed_manifest,
        ncbi_release="2024-01",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    archive_key = build_archive_descriptor_key(
        ASSEMBLY_DIR_A,
        "2024-01",
        DEFAULT_DESTINATION_PREFIX,
        "replaced_or_suppressed",
    )
    resp = s3_client.head_object(Bucket=str(test_bucket), Key=str(archive_key))
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == HTTPStatus.OK


@pytest.mark.s3
@s3_backends
def test_promote_dry_run_writes_no_descriptor(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Dry-run does not upload any descriptor under the ``metadata/`` prefix."""
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A)

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        dry_run=True,
    )

    metadata_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "metadata")
    assert len(metadata_keys) == 0, f"Dry-run should not create descriptor files, found: {metadata_keys}"


@pytest.mark.s3
@s3_backends
def test_archive_multifile_concurrent_preserves_content(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Every file in a multi-file assembly is archived with byte-identical content."""
    many_files: dict[PurePosixPath, str | bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): b"GENOMIC_CONTENT",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): b"PROTEIN_CONTENT",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz"): b"RNA_CONTENT",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_assembly_report.txt"): b"ASSEMBLY_REPORT",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_assembly_stats.txt"): b"ASSEMBLY_STATS",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_cds_from_genomic.fna.gz"): b"CDS_CONTENT",
    }
    seed_lakehouse(s3_client, test_bucket, ACCESSION_A, many_files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A)

    updated_manifest = write_manifest(tmp_path, [ACCESSION_A], "updated_manifest.txt")
    archived = _archive_assemblies(
        updated_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="updated",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=False,
    )

    assert archived == len(many_files)

    rel = build_accession_path(ASSEMBLY_DIR_A)
    for fname, expected_body in many_files.items():
        archive_key = ARCHIVE_PREFIX / "updated" / rel / fname
        obj = s3_client.get_object(Bucket=str(test_bucket), Key=str(archive_key))
        actual_body = obj["Body"].read()
        assert actual_body == expected_body, f"Content mismatch for {fname}"


@pytest.mark.s3
@s3_backends
def test_archive_key_paths_match_release_and_reason(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Archived keys follow ``archive/{release}/{reason}/{rel_path}``."""
    files: dict[PurePosixPath, str | bytes] = {PurePosixPath(f"{ASSEMBLY_DIR_B}_genomic.fna.gz"): b"content"}
    seed_lakehouse(s3_client, test_bucket, ACCESSION_B, files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_B)

    removed_manifest = write_manifest(tmp_path, [ACCESSION_B], "removed_manifest.txt")
    _archive_assemblies(
        removed_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-02",
        archive_reason="replaced_or_suppressed",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=False,
    )

    rel = build_accession_path(ASSEMBLY_DIR_B)
    expected_key = (
        DEFAULT_DESTINATION_PREFIX
        / "archive"
        / "2024-02"
        / "replaced_or_suppressed"
        / rel
        / f"{ASSEMBLY_DIR_B}_genomic.fna.gz"
    )
    resp = s3_client.head_object(Bucket=str(test_bucket), Key=str(expected_key))
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == HTTPStatus.OK


@pytest.mark.s3
@s3_backends
def test_archive_delete_source_batch_archives_and_removes_all_sources(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Archiving with ``delete_source=True`` lands all archive copies and deletes all source objects."""
    many_files: dict[PurePosixPath, str | bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): b"genomic",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): b"protein",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz"): b"rna",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_assembly_report.txt"): b"report",
    }
    source_keys = seed_lakehouse(
        s3_client, test_bucket, ACCESSION_A, many_files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A
    )

    removed_manifest = write_manifest(tmp_path, [ACCESSION_A], "removed_manifest.txt")
    archived = _archive_assemblies(
        removed_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="replaced_or_suppressed",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=True,
    )

    assert archived == len(many_files)
    rel = build_accession_path(ASSEMBLY_DIR_A)
    archive_keys = list_all_keys(s3_client, test_bucket, ARCHIVE_PREFIX / "replaced_or_suppressed" / rel)
    assert len(archive_keys) == len(many_files), f"Expected {len(many_files)} archive keys, got: {archive_keys}"
    remaining_source = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / rel)
    assert len(remaining_source) == 0, f"Source objects remain: {remaining_source}; seeded={source_keys}"


@pytest.mark.s3
@s3_backends
def test_partial_updated_archive_resumes(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Re-running after a partial updated archive overwrites stale copies and archives missing files."""
    rel = build_accession_path(ASSEMBLY_DIR_A)
    file_a = PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz")
    file_b = PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz")
    file_c = PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz")

    current_content: dict[PurePosixPath, str | bytes] = {
        file_a: b"current-genomic",
        file_b: b"current-protein",
        file_c: b"current-rna",
    }
    seed_lakehouse(s3_client, test_bucket, ACCESSION_A, current_content, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A)

    archive_prefix = ARCHIVE_PREFIX / "updated" / rel
    s3_client.put_object(Bucket=str(test_bucket), Key=str(archive_prefix / file_a), Body=b"stale-genomic")

    updated_manifest = write_manifest(tmp_path, [ACCESSION_A], "updated_manifest.txt")
    archived = _archive_assemblies(
        updated_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="updated",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=False,
    )

    assert archived == len(current_content)
    obj_a = s3_client.get_object(Bucket=str(test_bucket), Key=str(archive_prefix / file_a))
    assert obj_a["Body"].read() == b"current-genomic", "file_a archive should be overwritten"
    for fname in (file_b, file_c):
        resp = s3_client.head_object(Bucket=str(test_bucket), Key=str(archive_prefix / fname))
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == HTTPStatus.OK
    source_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / rel)
    assert len(source_keys) == len(current_content)


@pytest.mark.s3
@s3_backends
def test_partial_replaced_archive_resumes_and_deletes(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Re-running replaced_or_suppressed archive after partial run completes and deletes remaining sources."""
    rel = build_accession_path(ASSEMBLY_DIR_A)
    file_a = PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz")
    file_b = PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz")
    file_c = PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz")
    archive_prefix = ARCHIVE_PREFIX / "replaced_or_suppressed" / rel

    remaining_source_files = {
        file_b: b"protein",
        file_c: b"rna",
    }
    for fname, body in remaining_source_files.items():
        s3_client.put_object(
            Bucket=str(test_bucket),
            Key=str(DEFAULT_DESTINATION_PREFIX / rel / fname),
            Body=body,
            Metadata={"md5": md5_hex(body)},
        )
    s3_client.put_object(Bucket=str(test_bucket), Key=str(archive_prefix / file_a), Body=b"genomic")

    removed_manifest = write_manifest(tmp_path, [ACCESSION_A], "removed_manifest.txt")
    archived = _archive_assemblies(
        removed_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="replaced_or_suppressed",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=True,
    )

    assert archived == len(remaining_source_files)
    for fname in remaining_source_files:
        resp = s3_client.head_object(Bucket=str(test_bucket), Key=str(archive_prefix / fname))
        assert resp["ResponseMetadata"]["HTTPStatusCode"] == HTTPStatus.OK
    source_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / rel)
    assert len(source_keys) == 0, f"Source objects remain: {source_keys}"
    resp_a = s3_client.head_object(Bucket=str(test_bucket), Key=str(archive_prefix / file_a))
    assert resp_a["ResponseMetadata"]["HTTPStatusCode"] == HTTPStatus.OK


@pytest.mark.s3
@s3_backends
def test_full_rerun_after_complete_archive_is_idempotent(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Running archive again when files remain at source succeeds and preserves archive content."""
    files: dict[PurePosixPath, str | bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): b"genomic",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): b"protein",
    }
    seed_lakehouse(s3_client, test_bucket, ACCESSION_A, files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A)

    updated_manifest = write_manifest(tmp_path, [ACCESSION_A], "updated_manifest.txt")

    archived_1 = _archive_assemblies(
        updated_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="updated",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=False,
    )
    archived_2 = _archive_assemblies(
        updated_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="updated",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=False,
    )

    assert archived_1 == len(files)
    assert archived_2 == len(files)
    rel = build_accession_path(ASSEMBLY_DIR_A)
    for fname, expected_body in files.items():
        key = ARCHIVE_PREFIX / "updated" / rel / fname
        obj = s3_client.get_object(Bucket=str(test_bucket), Key=str(key))
        assert obj["Body"].read() == expected_body


@pytest.mark.s3
@s3_backends
def test_archive_two_accessions_both_archived_and_deleted(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Both accessions in one manifest are archived and removed from source."""
    targets = [(ACCESSION_A, ASSEMBLY_DIR_A, b"genomic-A"), (ACCESSION_B, ASSEMBLY_DIR_B, b"genomic-B")]
    for accession, assembly_dir, body in targets:
        seed_lakehouse(
            s3_client,
            test_bucket,
            accession,
            {PurePosixPath(f"{assembly_dir}_genomic.fna.gz"): body},
            DEFAULT_DESTINATION_PREFIX,
            assembly_dir,
        )

    manifest = write_manifest(tmp_path, [acc for acc, _, _ in targets], "removed_manifest.txt")
    archived = _archive_assemblies(
        manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="replaced_or_suppressed",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=True,
    )

    assert archived == len(targets)
    for _, assembly_dir, _ in targets:
        rel = build_accession_path(assembly_dir)
        archive_key = ARCHIVE_PREFIX / "replaced_or_suppressed" / rel / f"{assembly_dir}_genomic.fna.gz"
        assert (
            s3_client.head_object(Bucket=str(test_bucket), Key=str(archive_key))["ResponseMetadata"]["HTTPStatusCode"]
            == HTTPStatus.OK
        )
        assert len(list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / rel)) == 0


@pytest.mark.s3
@s3_backends
def test_archive_three_accessions_include_reason_and_release_segments(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Archive keys for three accessions include the release and archive reason segments."""
    accessions_and_dirs = [
        (ACCESSION_A, ASSEMBLY_DIR_A),
        (ACCESSION_B, ASSEMBLY_DIR_B),
        (ACCESSION_C, ASSEMBLY_DIR_C),
    ]
    for accession, assembly_dir in accessions_and_dirs:
        seed_lakehouse(
            s3_client,
            test_bucket,
            accession,
            {PurePosixPath(f"{assembly_dir}_genomic.fna.gz"): b"data"},
            DEFAULT_DESTINATION_PREFIX,
            assembly_dir,
        )

    manifest = write_manifest(tmp_path, [acc for acc, _ in accessions_and_dirs], "removed_manifest.txt")
    _archive_assemblies(
        manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-03",
        archive_reason="replaced_or_suppressed",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=False,
    )

    all_archive_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "archive" / "2024-03")
    assert len(all_archive_keys) == len(accessions_and_dirs)
    for key in all_archive_keys:
        assert "replaced_or_suppressed" in key.parts, f"Archive key missing reason segment: {key}"
        assert "2024-03" in key.parts, f"Archive key missing release segment: {key}"


@pytest.mark.s3
@s3_backends
def test_archive_dry_run_parallel_leaves_sources_and_creates_no_archives(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Dry-run archive creates no archive keys and leaves source objects intact."""
    many_files: dict[PurePosixPath, str | bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): b"genomic",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): b"protein",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz"): b"rna",
    }
    source_keys = seed_lakehouse(
        s3_client, test_bucket, ACCESSION_A, many_files, DEFAULT_DESTINATION_PREFIX, ASSEMBLY_DIR_A
    )

    removed_manifest = write_manifest(tmp_path, [ACCESSION_A], "removed_manifest.txt")
    archived = _archive_assemblies(
        removed_manifest,
        lakehouse_bucket=test_bucket,
        ncbi_release="2024-01",
        archive_reason="replaced_or_suppressed",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        delete_source=True,
        dry_run=True,
    )

    assert archived == len(many_files)
    archive_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "archive")
    assert len(archive_keys) == 0, f"Dry-run created archive keys: {archive_keys}"
    for key in source_keys:
        remaining = list_all_keys(s3_client, test_bucket, key)
        assert len(remaining) == 1, f"Source missing after dry-run: {key}"


@pytest.mark.s3
@s3_backends
def test_promote_six_files_concurrent_preserves_content(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Every staged file arrives at the final key with byte-identical content."""
    many_files: dict[PurePosixPath, bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): b"GENOMIC",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): b"PROTEIN",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz"): b"RNA",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_assembly_report.txt"): b"REPORT",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_assembly_stats.txt"): b"STATS",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_cds_from_genomic.fna.gz"): b"CDS",
    }
    _stage_many(s3_client, staging_test_bucket, ASSEMBLY_DIR_A, many_files)

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    assert report["promoted"] == len(many_files)
    assert report["failed"] == 0

    rel = build_accession_path(ASSEMBLY_DIR_A)
    for fname, expected_body in many_files.items():
        key = DEFAULT_DESTINATION_PREFIX / rel / fname
        obj = s3_client.get_object(Bucket=str(test_bucket), Key=str(key))
        assert obj["Body"].read() == expected_body, f"Content mismatch: {fname}"


@pytest.mark.s3
@s3_backends
def test_promote_md5_metadata_matches_each_file(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Each promoted file carries MD5 metadata matching its own content."""
    files: dict[PurePosixPath, bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): b"GENOMIC_UNIQUE",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): b"PROTEIN_UNIQUE",
        PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz"): b"RNA_UNIQUE",
    }
    _stage_many(s3_client, staging_test_bucket, ASSEMBLY_DIR_A, files, with_md5=True)

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    rel = build_accession_path(ASSEMBLY_DIR_A)
    for fname, content in files.items():
        key = DEFAULT_DESTINATION_PREFIX / rel / fname
        meta = get_object_metadata(s3_client, test_bucket, key)
        assert meta.get("md5") == md5_hex(content), f"Wrong MD5 metadata on {fname}"


@pytest.mark.s3
@s3_backends
def test_promote_file_without_sidecar_omits_md5_metadata(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """A file staged without a ``.md5`` sidecar has no ``md5`` metadata key after promote."""
    fname = PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz")
    _stage_many(s3_client, staging_test_bucket, ASSEMBLY_DIR_A, {fname: FAKE_GENOMIC}, with_md5=False)

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    rel = build_accession_path(ASSEMBLY_DIR_A)
    meta = get_object_metadata(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / rel / fname)
    assert "md5" not in meta, f"Expected no md5 metadata, got: {meta}"


@pytest.mark.s3
@s3_backends
@pytest.mark.parametrize("with_md5", [False, True], ids=["without-md5", "with-md5"])
def test_promote_cleans_staged_files_and_sidecars(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
    with_md5: bool,
) -> None:
    """Promote removes all staged data files and ``.md5`` sidecars after success."""
    _stage_assembly(s3_client, staging_test_bucket, ASSEMBLY_DIR_A, with_md5=with_md5)
    if with_md5:
        before_keys = list_all_keys(s3_client, staging_test_bucket, STAGING_PREFIX)
        assert any(k.match("**.md5") for k in before_keys), "Test setup: expected .md5 sidecars"

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    remaining_staging = list_all_keys(s3_client, staging_test_bucket, STAGING_PREFIX)
    assert len(remaining_staging) == 0, f"Staging not cleaned: {remaining_staging}"


@pytest.mark.s3
@s3_backends
def test_promote_two_assemblies_routes_distinct_paths_and_cleans_staging(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Two staged assemblies land at distinct non-overlapping paths and clean staging."""
    targets = [
        (ASSEMBLY_DIR_A, PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"), b"genomic-A"),
        (ASSEMBLY_DIR_B, PurePosixPath(f"{ASSEMBLY_DIR_B}_genomic.fna.gz"), b"genomic-B"),
    ]
    for assembly_dir, fname, body in targets:
        _stage_many(s3_client, staging_test_bucket, assembly_dir, {fname: body}, with_md5=True)

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )

    assert report["promoted"] == len(targets)
    assert report["failed"] == 0

    landed_keys: list[list[PurePosixPath]] = []
    for assembly_dir, fname, expected_body in targets:
        rel = build_accession_path(assembly_dir)
        keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / rel)
        assert len(keys) == 1
        landed_keys.append(keys)
        obj = s3_client.get_object(Bucket=str(test_bucket), Key=str(DEFAULT_DESTINATION_PREFIX / rel / fname))
        assert obj["Body"].read() == expected_body
    assert landed_keys[0][0] != landed_keys[1][0]

    remaining = list_all_keys(s3_client, staging_test_bucket, STAGING_PREFIX)
    assert len(remaining) == 0, f"Staging not cleaned after two-assembly promote: {remaining}"


@pytest.mark.s3
@s3_backends
def test_promote_dry_run_multifile_leaves_staging_untouched(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Staged files and ``.md5`` sidecars survive a multi-file dry-run promote unchanged."""
    many_files: dict[PurePosixPath, bytes] = {
        PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): FAKE_GENOMIC,
        PurePosixPath(f"{ASSEMBLY_DIR_A}_protein.faa.gz"): FAKE_PROTEIN,
        PurePosixPath(f"{ASSEMBLY_DIR_A}_rna.fna.gz"): b"RNA",
    }
    _stage_many(s3_client, staging_test_bucket, ASSEMBLY_DIR_A, many_files, with_md5=True)
    staging_before = list_all_keys(s3_client, staging_test_bucket, STAGING_PREFIX)

    report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        dry_run=True,
    )

    assert report["promoted"] == len(many_files)
    assert report["dry_run"] is True
    staging_after = list_all_keys(s3_client, staging_test_bucket, STAGING_PREFIX)
    assert staging_after == staging_before, "Dry-run should not alter staging"
    final_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(final_keys) == 0, f"Dry-run created Lakehouse objects: {final_keys}"


@pytest.mark.s3
@s3_backends
def test_promote_dry_run_two_assemblies_writes_nothing(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
) -> None:
    """Dry-run with two staged assemblies creates no Lakehouse objects."""
    _stage_many(
        s3_client,
        staging_test_bucket,
        ASSEMBLY_DIR_A,
        {PurePosixPath(f"{ASSEMBLY_DIR_A}_genomic.fna.gz"): FAKE_GENOMIC},
    )
    _stage_many(
        s3_client,
        staging_test_bucket,
        ASSEMBLY_DIR_B,
        {PurePosixPath(f"{ASSEMBLY_DIR_B}_genomic.fna.gz"): FAKE_GENOMIC},
    )

    promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
        dry_run=True,
    )

    final_keys = list_all_keys(s3_client, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(final_keys) == 0, f"Dry-run created objects: {final_keys}"
