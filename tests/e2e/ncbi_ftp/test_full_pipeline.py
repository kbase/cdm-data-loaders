"""End-to-end tests for the full NCBI assembly pipeline (Phase 1 -> 2 -> 3).

Exercises the entire flow: parse summary fragment, compute diff,
download a single assembly, stage in CEPH, promote to final Lakehouse path.

Marked ``requires_ceph`` (when a running CEPH test store is required) and
``slow_test``.
"""

from pathlib import Path, PurePosixPath
from typing import Final

import pytest
from types_boto3_s3 import S3Client

from cdm_data_loaders.datasets.ncbi_ftp.constants import DEFAULT_DESTINATION_PREFIX
from cdm_data_loaders.datasets.ncbi_ftp.download import download_batch
from cdm_data_loaders.datasets.ncbi_ftp.manifest import (
    write_removed_manifest,
    write_transfer_manifest,
    write_updated_manifest,
)
from cdm_data_loaders.datasets.ncbi_ftp.promote import promote_from_s3
from cdm_data_loaders.datasets.ncbi_ftp.summary import compute_diff
from tests.e2e.ncbi_ftp._helpers import (
    STABLE_PREFIX,
    clone_assemblies,
    get_object_metadata,
    load_and_filter_refseq,
    s3_backends,
    stage_files_to_s3,
)
from tests.helpers.fixtures_ncbi_ftp import list_all_keys

STAGING_PREFIX: Final = PurePosixPath("staging") / "run1"


@pytest.mark.requires_ceph
@pytest.mark.slow_test
@pytest.mark.external_request
@s3_backends
def test_full_pipeline_small_batch(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Run the complete pipeline for a single assembly: diff → download → promote.

    Single assembly flows through all three phases into CEPH.
    """
    s3 = s3_client

    # Step 1: Manifest generation
    _full, filtered = load_and_filter_refseq()

    diff = compute_diff(filtered, previous_assemblies=None)
    assert len(diff.new) > 0, f"No new assemblies in prefix {STABLE_PREFIX}"

    manifest_path = tmp_path / "transfer_manifest.txt"
    _ = write_transfer_manifest(diff, filtered, manifest_path)

    # Step 2: Download one assembly from real FTP
    output_dir = tmp_path / "output"
    output_dir.mkdir()

    report = download_batch(
        manifest_path=manifest_path,
        output_dir=output_dir,
        threads=1,
        limit=1,
    )
    assert report["succeeded"] >= 1
    assert report["failed"] == 0

    # Upload local output to CEPH staging
    keys = stage_files_to_s3(s3, staging_test_bucket, output_dir, STAGING_PREFIX)
    assert len(keys) > 0, "Expected files staged to CEPH"

    # Step 3: Promote from staging to final path
    promote_report = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )
    assert promote_report["promoted"] >= 1
    assert promote_report["failed"] == 0

    # Verify final state
    final_keys = list_all_keys(s3, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(final_keys) >= 1, "Expected files at final Lakehouse path"

    # At least one file should have MD5 metadata
    has_md5 = False
    for key in final_keys:
        meta = get_object_metadata(s3, test_bucket, key)
        if meta.get("md5"):
            has_md5 = True
            break
    assert has_md5, "Expected at least one file with MD5 metadata"


@pytest.mark.requires_ceph
@pytest.mark.slow_test
@pytest.mark.external_request
@s3_backends
def test_full_pipeline_incremental(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
    staging_test_bucket: PurePosixPath,
    tmp_path: Path,
) -> None:
    """Run the pipeline twice to test incremental sync with archival.

    Second sync archives the old version and promotes the new one.
    """
    s3 = s3_client

    # First sync: Steps 1 -> 2 -> 3
    _full, filtered = load_and_filter_refseq()

    diff1 = compute_diff(filtered, previous_assemblies=None)
    assert len(diff1.new) > 0, f"No new assemblies in prefix {STABLE_PREFIX}"

    manifest1 = tmp_path / "transfer_manifest_1.txt"
    _ = write_transfer_manifest(diff1, filtered, manifest1)

    output1 = tmp_path / "output1"
    output1.mkdir()
    report1 = download_batch(manifest1, output1, threads=1, limit=1)
    assert report1["succeeded"] >= 1

    stage_files_to_s3(s3, staging_test_bucket, output1, STAGING_PREFIX)

    # Upload manifest to CEPH for trimming (manifest lives in staging bucket)
    manifest_key = PurePosixPath("ncbi") / "transfer_manifest.txt"
    s3.upload_file(Filename=str(manifest1), Bucket=str(staging_test_bucket), Key=str(manifest_key))

    promote1 = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        manifest_s3_key=manifest_key,
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )
    assert promote1["promoted"] >= 1

    first_sync_keys = list_all_keys(s3, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(first_sync_keys) >= 1

    # Second sync: Manufacture "previous" with a tweak
    # Treat first-sync state as "previous", but modify one assembly's
    # seq_rel_date so it shows up as "updated".
    previous = clone_assemblies(filtered)

    # Pick the first accession that was actually downloaded
    downloaded_acc = diff1.new[0]
    if downloaded_acc in previous:
        previous[downloaded_acc].seq_rel_date = "1999/01/01"

    diff2 = compute_diff(filtered, previous_assemblies=previous)

    # The modified assembly should appear as "updated"
    if downloaded_acc in previous:
        assert downloaded_acc in diff2.updated, f"Expected {downloaded_acc} in updated list"

    manifest2 = tmp_path / "transfer_manifest_2.txt"
    _ = write_transfer_manifest(diff2, filtered, manifest2)

    updated_manifest = tmp_path / "updated_manifest.txt"
    _ = write_updated_manifest(diff2, updated_manifest)

    removed_manifest = tmp_path / "removed_manifest.txt"
    _ = write_removed_manifest(diff2, removed_manifest)

    # Phase 2 — re-download the updated assembly
    output2 = tmp_path / "output2"
    output2.mkdir()
    report2 = download_batch(manifest2, output2, threads=1, limit=1)
    assert report2["succeeded"] >= 1

    # Clean staging and re-stage
    staging_keys = list_all_keys(s3, staging_test_bucket, STAGING_PREFIX)
    for key in staging_keys:
        s3.delete_object(Bucket=str(staging_test_bucket), Key=str(key))
    stage_files_to_s3(s3, staging_test_bucket, output2, STAGING_PREFIX)

    # Phase 3 — promote with archival
    promote2 = promote_from_s3(
        staging_key_prefix=STAGING_PREFIX,
        staging_bucket=staging_test_bucket,
        lakehouse_bucket=test_bucket,
        updated_manifest_path=updated_manifest,
        ncbi_release="test-incremental",
        lakehouse_key_prefix=DEFAULT_DESTINATION_PREFIX,
    )
    assert promote2["failed"] == 0

    # Verify archive exists
    archive_keys = list_all_keys(
        s3, PurePosixPath(test_bucket), DEFAULT_DESTINATION_PREFIX / "archive/test-incremental"
    )
    if promote2["archived"] > 0:
        assert len(archive_keys) >= 1
        for key in archive_keys:
            assert "updated" in key.parts

    # Final Lakehouse path should still have files
    final_keys = list_all_keys(s3, test_bucket, DEFAULT_DESTINATION_PREFIX / "raw_data")
    assert len(final_keys) >= 1
