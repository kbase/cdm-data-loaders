"""End-to-end tests for Phase 1 — manifest generation and diffing.

Uses a small real RefSeq summary fragment and VCR cassettes for manifest
generation and diffing, and hits the real NCBI FTP server for checksum
verification in ``test_prunes_existing_matching_md5``.
"""

from itertools import islice
from pathlib import Path, PurePosixPath
from typing import Final

import pytest
from types_boto3_s3 import S3Client

from cdm_data_loaders.datasets.ncbi_ftp.assembly import FILE_FILTERS, build_accession_path
from cdm_data_loaders.datasets.ncbi_ftp.constants import DEFAULT_DESTINATION_PREFIX, FTP_HOST
from cdm_data_loaders.datasets.ncbi_ftp.manifest import (
    scan_store_to_synthetic_summary,
    verify_transfer_candidates,
    write_diff_summary,
    write_removed_manifest,
    write_transfer_manifest,
    write_updated_manifest,
)
from cdm_data_loaders.datasets.ncbi_ftp.summary import (
    AssemblyRecord,
    compute_diff,
    download_assembly_summary,
    filter_by_prefix_range,
    parse_assembly_summary,
)
from cdm_data_loaders.io.ftp_client import connect_ftp, ftp_retrieve_text
from cdm_data_loaders.utils.checksums import parse_md5_checksums_file
from tests.e2e.ncbi_ftp._helpers import STABLE_PREFIX, clone_assemblies, load_and_filter_refseq, s3_backends

# Max number of files to transfer for partial upload
MAX_PARTIAL_FILES: Final = 2


# Tests


EXPECTED_FULL_FRAGMENT_RECORDS: Final = 5
EXPECTED_FILTERED_FRAGMENT_RECORDS: Final = 3


def test_fresh_sync_no_previous(tmp_path: Path) -> None:
    """Phase 1 with no previous snapshot — everything is 'new'.

    All assemblies in range appear as new when there is no previous snapshot.
    """
    full, filtered = load_and_filter_refseq()
    assert len(full) > len(filtered) > 0, f"Expected filtered assemblies in prefix {STABLE_PREFIX}"

    diff = compute_diff(filtered, previous_assemblies=None)

    # With no previous, every *latest* assembly is new
    latest_count = sum(1 for r in filtered.values() if r.status == "latest")
    assert len(diff.new) == latest_count
    assert len(diff.updated) == 0
    assert len(diff.replaced) == 0
    assert len(diff.suppressed) == 0

    # Write manifests
    transfer_path = tmp_path / "transfer_manifest.txt"
    removed_path = tmp_path / "removed_manifest.txt"
    updated_path = tmp_path / "updated_manifest.txt"
    summary_path = tmp_path / "diff_summary.json"

    paths = write_transfer_manifest(diff, filtered, transfer_path)
    removed = write_removed_manifest(diff, removed_path)
    updated = write_updated_manifest(diff, updated_path)
    write_diff_summary(diff, summary_path, "refseq", STABLE_PREFIX, STABLE_PREFIX)

    assert len(paths) == latest_count
    assert len(removed) == 0
    assert len(updated) == 0
    assert transfer_path.exists()
    assert summary_path.exists()


@pytest.mark.vcr
@pytest.mark.default_cassette("test_download_assembly_summary_vcr.yaml")
def test_download_summary_and_generate_manifests_vcr(tmp_path: Path) -> None:
    """Download RefSeq summary via FileDownloader (VCR) and generate Phase 1 manifests."""
    summary_file = download_assembly_summary(tmp_path / "assembly_summary_refseq.txt", database="refseq")
    full = parse_assembly_summary(summary_file)
    filtered = filter_by_prefix_range(full, prefix_from=STABLE_PREFIX, prefix_to=STABLE_PREFIX)
    diff = compute_diff(filtered, previous_assemblies=None)

    transfer_path = tmp_path / "transfer_manifest.txt"
    removed_path = tmp_path / "removed_manifest.txt"
    updated_path = tmp_path / "updated_manifest.txt"
    summary_path = tmp_path / "diff_summary.json"

    paths = write_transfer_manifest(diff, filtered, transfer_path)
    removed = write_removed_manifest(diff, removed_path)
    updated = write_updated_manifest(diff, updated_path)
    write_diff_summary(diff, summary_path, "refseq", STABLE_PREFIX, STABLE_PREFIX)

    assert len(full) == EXPECTED_FULL_FRAGMENT_RECORDS
    assert len(filtered) == EXPECTED_FILTERED_FRAGMENT_RECORDS
    assert len(diff.new) == EXPECTED_FILTERED_FRAGMENT_RECORDS
    assert len(paths) == EXPECTED_FILTERED_FRAGMENT_RECORDS
    assert len(removed) == 0
    assert len(updated) == 0
    assert transfer_path.is_file()
    assert removed_path.is_file()
    assert updated_path.is_file()
    assert summary_path.is_file()


def test_incremental_diff(tmp_path: Path) -> None:
    """Detects new, updated, replaced, and suppressed assemblies correctly.

    Phase 1 incremental diff with a manufactured 'previous' snapshot.
    """
    _full, filtered = load_and_filter_refseq()
    latest = {a: r for a, r in filtered.items() if r.status == "latest"}
    assert len(latest) >= 2, f"Need >=2 latest assemblies in prefix {STABLE_PREFIX}"  # noqa: PLR2004

    accs = sorted(latest.keys())

    # Build synthetic previous: copy current, then mutate
    previous = clone_assemblies(filtered)

    # Remove the first latest → should appear as "new" in diff
    new_acc = accs[0]
    del previous[new_acc]

    # Modify seq_rel_date of the second latest → should appear as "updated"
    updated_acc = accs[1]
    previous[updated_acc].seq_rel_date = "1999/01/01"

    # Add a fake accession to previous that is not in current → "suppressed"
    fake_suppressed = "GCF_900999999.1"
    previous[fake_suppressed] = AssemblyRecord(
        accession=fake_suppressed,
        status="latest",
        seq_rel_date="2020/01/01",
        ftp_url="https://ftp.ncbi.nlm.nih.gov/genomes/all/GCF/900/999/999/GCF_900999999.1_FakeAsm",
        assembly_dir=PurePosixPath("GCF_900999999.1_FakeAsm"),
    )

    diff = compute_diff(filtered, previous_assemblies=previous)

    assert new_acc in diff.new
    assert updated_acc in diff.updated
    assert fake_suppressed in diff.suppressed

    # Write and verify manifests
    transfer_path = tmp_path / "transfer_manifest.txt"
    removed_path = tmp_path / "removed_manifest.txt"
    updated_path = tmp_path / "updated_manifest.txt"

    paths = write_transfer_manifest(diff, filtered, transfer_path)
    removed = write_removed_manifest(diff, removed_path)
    updated_list = write_updated_manifest(diff, updated_path)

    assert len(paths) >= 2  # noqa: PLR2004  # at least the new + updated
    assert fake_suppressed in removed
    assert updated_acc in updated_list


@pytest.mark.requires_ceph
@pytest.mark.slow_test
@pytest.mark.external_request
@s3_backends
def test_prunes_existing_matching_md5(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
) -> None:
    """Assemblies with matching MD5 metadata in CEPH are pruned from the transfer list.

    verify_transfer_candidates should prune assemblies already in the store.
    """
    _full, filtered = load_and_filter_refseq()
    # keep just the first 100 items for testing
    latest = dict(islice(((a, r) for a, r in filtered.items() if r.status == "latest"), 100))
    if not latest:
        pytest.skip(f"No latest assemblies in prefix {STABLE_PREFIX}")

    # Pick one assembly to pre-seed in CEPH with correct checksums
    # and one to partially pre-seed to ensure it doesn't get pruned
    i_latest = iter(sorted(latest))
    acc = next(i_latest)
    acc_part = next(i_latest)
    rec = latest[acc]
    rec_part = latest[acc_part]
    ftp_dir = PurePosixPath(rec.ftp_url.replace("https://ftp.ncbi.nlm.nih.gov", ""))

    # Fetch the real md5checksums.txt from FTP
    ftp = connect_ftp(FTP_HOST)
    try:
        md5_text = ftp_retrieve_text(ftp, ftp_dir / "md5checksums.txt")
    finally:
        ftp.quit()

    checksums = parse_md5_checksums_file(md5_text)

    # Seed CEPH with dummy files that have the right MD5 metadata
    s3 = s3_client
    path_prefix = DEFAULT_DESTINATION_PREFIX
    rel = build_accession_path(rec.assembly_dir)
    for fname, md5 in checksums.items():
        if any(fname.match(f"**{suffix}") for suffix in FILE_FILTERS):
            key = path_prefix / rel / fname
            s3.put_object(
                Bucket=str(test_bucket),
                Key=str(key),
                Body=b"placeholder",
                Metadata={"md5": md5},
            )
    rel = build_accession_path(rec_part.assembly_dir)
    file_count = 0
    for fname, md5 in checksums.items():
        if any(fname.match(f"**{suffix}") for suffix in FILE_FILTERS):
            key = path_prefix / rel / fname
            s3.put_object(
                Bucket=str(test_bucket),
                Key=str(key),
                Body=b"placeholder",
                Metadata={"md5": md5},
            )
            file_count += 1
            if file_count > MAX_PARTIAL_FILES:
                break

    # verify_transfer_candidates should prune the seeded assembly
    candidates = sorted(latest.keys())
    result = verify_transfer_candidates(
        candidates,
        filtered,
        bucket=test_bucket,
        key_prefix=path_prefix,
    )

    assert acc not in result, f"Expected {acc} to be pruned (MD5 matches)"
    assert acc_part in result, f"Expected {acc_part} to not be pruned (missing files)"
    # Other candidates without seeded data should remain
    remaining_candidates = [c for c in candidates if c != acc]
    for c in remaining_candidates:
        assert c in result, f"Expected {c} to remain (not seeded)"


@pytest.mark.requires_ceph
@pytest.mark.slow_test
@s3_backends
def test_builds_summary_from_s3_store(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
) -> None:
    """Verify synthetic summary captures assemblies from CEPH."""
    s3 = s3_client
    path_prefix = DEFAULT_DESTINATION_PREFIX

    # Seed CEPH with a couple of assemblies
    assemblies = {
        "GCF_000001215.4_v1": ["_genomic.fna.gz", "_protein.faa.gz"],
        "GCF_000005845.2_v2": ["_genomic.fna.gz"],
    }

    for assembly_dir, files in assemblies.items():
        for fname in files:
            key = path_prefix / "refseq" / assembly_dir / f"{assembly_dir}{fname}"
            s3.put_object(
                Bucket=str(test_bucket),
                Key=str(key),
                Body=b"placeholder",
            )

    # Scan the store
    result = scan_store_to_synthetic_summary(test_bucket, path_prefix, "2024/04/01")

    # Should have found both assemblies
    assert "GCF_000001215.4" in result
    assert "GCF_000005845.2" in result

    # Verify basic record structure
    rec1 = result["GCF_000001215.4"]
    assert rec1.accession == "GCF_000001215.4"
    assert rec1.status == "latest"
    assert rec1.assembly_dir == PurePosixPath("GCF_000001215.4_v1")


@pytest.mark.requires_ceph
@pytest.mark.slow_test
@s3_backends
def test_synthetic_summary_diff_against_current(
    s3_client: S3Client,
    test_bucket: PurePosixPath,
) -> None:
    """Verify synthetic summary can be used as baseline for diffing."""
    s3 = s3_client
    path_prefix = DEFAULT_DESTINATION_PREFIX

    # Seed CEPH with one assembly
    key1 = path_prefix / "refseq" / "GCF_000001215.4_old" / "GCF_000001215.4_old_genomic.fna.gz"
    s3.put_object(Bucket=str(test_bucket), Key=str(key1), Body=b"data")

    # Build synthetic summary from store
    synthetic = scan_store_to_synthetic_summary(test_bucket, path_prefix, "2024/04/20")
    assert "GCF_000001215.4" in synthetic

    # Simulate current NCBI summary with one new and one existing
    current = {
        "GCF_000001215.4": AssemblyRecord(
            accession="GCF_000001215.4",
            status="latest",
            seq_rel_date=synthetic["GCF_000001215.4"].seq_rel_date,
            ftp_url="",
            assembly_dir=PurePosixPath("GCF_000001215.4_old"),
        ),
        "GCF_000005845.2": AssemblyRecord(
            accession="GCF_000005845.2",
            status="latest",
            seq_rel_date="2024/04/20",
            ftp_url="",
            assembly_dir=PurePosixPath("GCF_000005845.2_new"),
        ),
    }

    # Compute diff
    diff = compute_diff(current, previous_assemblies=synthetic)

    # Should find one new and zero updated
    assert "GCF_000005845.2" in diff.new
    assert "GCF_000001215.4" not in diff.new  # Already in store
    assert len(diff.updated) == 0  # Same date, same dir
