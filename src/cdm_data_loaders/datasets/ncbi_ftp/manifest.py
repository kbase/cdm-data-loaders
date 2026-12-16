"""S3 store scanning, FTP checksum verification, and manifest readers and writers for NCBI FTP."""

import contextlib
import json
import time
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, datetime
from ftplib import FTP
from logging import Logger, getLogger
from pathlib import Path, PurePosixPath
from typing import Any, TypedDict, Unpack

from cdm_data_loaders.datasets.ncbi_ftp.assembly import (
    build_accession_path,
    extract_accession,
    filter_assembly_checksums,
    parse_assembly_path,
)
from cdm_data_loaders.datasets.ncbi_ftp.constants import DATABASE_ACC_PREFIX, FTP_HOST, Source
from cdm_data_loaders.datasets.ncbi_ftp.summary import (
    AssemblyRecord,
    DiffResult,
    ftp_dir_from_url,
)
from cdm_data_loaders.io.ftp_client import connect_ftp, ftp_noop_keepalive, ftp_retrieve_text
from cdm_data_loaders.io.s3.object_utils import get_existing_object_info, list_objects
from cdm_data_loaders.utils.checksums import parse_md5_checksums_file

logger: Logger = getLogger(__name__)


class VerifyCandidatesOptions(TypedDict, total=False):
    """Optional parameters for :func:`verify_transfer_candidates`."""

    ftp_host: str
    progress_callback: Callable[[int, int, str], None] | None


def read_manifest_lines(source: Path | Iterable[str]) -> list[str]:
    """Read non-empty, non-comment manifest entries from a file path or line iterable.

    :param Path | Iterable[str] source: manifest file path or iterable of raw lines
    :return list[str]: stripped manifest lines excluding blank lines and ``#`` comments
    """
    if isinstance(source, Path):
        with source.open(encoding="utf-8") as fh:
            return [stripped for line in fh if (stripped := line.strip()) and not stripped.startswith("#")]
    return [stripped for line in source if (stripped := line.strip()) and not stripped.startswith("#")]


def filter_unpromoted_manifest_lines(
    text: str,
    promoted_accessions: set[str],
) -> tuple[list[str], int]:
    """Filter raw manifest text, removing entries whose exact accession is in ``promoted_accessions``.

    :param str text: raw UTF-8 manifest text
    :param set[str] promoted_accessions: set of promoted accession IDs (for example, ``{"GCF_000001215.4"}``)
    :return tuple[list[str], int]: tuple of ``(remaining_entries, total_entries)`` after skipping blank and comment lines
    """
    entries = read_manifest_lines(text.splitlines())
    remaining: list[str] = []
    for entry in entries:
        try:
            entry_acc = extract_accession(entry)
        except ValueError:
            remaining.append(entry)
            continue
        if entry_acc not in promoted_accessions:
            remaining.append(entry)
    return remaining, len(entries)


def _extract_accession_dir_and_id_from_s3_key(key: str | PurePosixPath) -> tuple[str, str]:
    """Extract ``(assembly_dir, accession)`` from an S3 object key.

    :param str | PurePosixPath key: S3 object key containing an assembly directory segment
    :return tuple[str, str]: tuple of ``(assembly_dir_name, accession)``
    :raises ValueError: if ``key`` does not contain a valid assembly directory
    """
    try:
        _db, assembly_dir, accession = parse_assembly_path(PurePosixPath(key))
    except ValueError as exc:
        msg = f"Could not parse S3 key for accession info: {key}"
        raise ValueError(msg) from exc
    return (str(assembly_dir), accession)


def scan_store_to_synthetic_summary(
    bucket: PurePosixPath,
    key_prefix: PurePosixPath,
    release_date: str,
    database: str = Source.REFSEQ,
    progress_callback: Callable[[int, str], None] | None = None,
) -> dict[str, AssemblyRecord]:
    """Scan an S3 store and build a synthetic assembly summary from present objects.

    :param PurePosixPath bucket: S3 bucket name
    :param PurePosixPath key_prefix: S3 key prefix under which objects are scanned
    :param str release_date: synthetic release date string in ``YYYY/MM/DD`` format
    :param str database: ``"refseq"`` or ``"genbank"``
    :param Callable[[int, str], None] | None progress_callback: optional ``(count, accession)`` callback invoked per unique accession
    :return dict[str, AssemblyRecord]: mapping of accession to synthetic :class:`AssemblyRecord`
    :raises ValueError: if ``release_date`` or ``database`` is invalid
    :raises <bare>: if the handled exception cannot be processed
    """
    try:
        datetime.strptime(release_date, "%Y/%m/%d").replace(tzinfo=UTC)
    except ValueError as exc:
        msg = f"Invalid release_date '{release_date}'. Expected format YYYY/MM/DD."
        raise ValueError(msg) from exc

    acc_prefix = DATABASE_ACC_PREFIX.get(database)
    if acc_prefix is None:
        msg = f"Unknown database: {database!r}. Expected 'refseq' or 'genbank'."
        raise ValueError(msg)

    assemblies: dict[str, AssemblyRecord] = {}
    processed_count = 0

    try:
        objs = list_objects(str(bucket / key_prefix))
        for obj in objs:
            try:
                assembly_dir, acc = _extract_accession_dir_and_id_from_s3_key(obj["Key"])
            except ValueError:
                continue

            if not acc.startswith(acc_prefix):
                continue

            if acc not in assemblies:
                fake_ftp_path = f"https://ftp.ncbi.nlm.nih.gov/synthetic/{assembly_dir}"
                assemblies[acc] = AssemblyRecord(
                    accession=acc,
                    status="latest",
                    seq_rel_date=release_date,
                    ftp_url=fake_ftp_path,
                    assembly_dir=PurePosixPath(assembly_dir),
                )
                processed_count += 1
                if progress_callback is not None:
                    progress_callback(processed_count, acc)
    except Exception:
        logger.exception("Error scanning store")
        raise

    logger.info("Scanned S3 store: found %d unique assemblies", len(assemblies))
    return assemblies


def _fetch_accession_checksums_from_ftp(
    ftp: FTP | None,
    ftp_host: str,
    last_activity: float,
    current_ftp_url: str,
) -> tuple[dict[PurePosixPath, str], float, FTP]:
    """Fetch and filter ``md5checksums.txt`` for an assembly URL from NCBI FTP.

    :param FTP | None ftp: active FTP client or ``None`` to connect on demand
    :param str ftp_host: NCBI FTP hostname
    :param float last_activity: monotonic timestamp of last FTP activity
    :param str current_ftp_url: assembly FTP URL
    :return tuple[dict[PurePosixPath, str], float, FTP]: tuple of ``(filtered_checksums, last_activity, ftp)``
    """
    if ftp is None:
        ftp = connect_ftp(ftp_host)
    last_activity = ftp_noop_keepalive(ftp, last_activity)
    ftp_dir = ftp_dir_from_url(current_ftp_url, ftp_host)
    try:
        md5_text = ftp_retrieve_text(ftp, ftp_dir / "md5checksums.txt")
        last_activity = time.monotonic()
        ftp_checksums = parse_md5_checksums_file(md5_text)
    except Exception:
        logger.exception("Cannot fetch md5checksums.txt for %s, keeping in transfer list", current_ftp_url)
        return {}, last_activity, ftp
    return filter_assembly_checksums(ftp_checksums), last_activity, ftp


def _does_accession_need_update(
    target_checksums: dict[PurePosixPath, str],
    bucket: PurePosixPath,
    s3_prefix: PurePosixPath,
) -> bool:
    """Return ``True`` if any filtered file is missing from S3 or has a mismatched ``md5`` metadata tag.

    :param dict[PurePosixPath, str] target_checksums: mapping of file names to expected MD5 hex digests
    :param PurePosixPath bucket: S3 bucket name
    :param PurePosixPath s3_prefix: S3 key prefix for the assembly
    :return bool: ``True`` when at least one file needs transfer, ``False`` when all match
    """
    for fname, expected_md5 in target_checksums.items():
        s3_path = bucket / s3_prefix / fname
        obj_info = get_existing_object_info(str(s3_path))
        if obj_info is None:
            logger.debug("File missing from store: %s", s3_path)
            return True

        s3_md5 = obj_info.get("Metadata", {}).get("md5", "")
        if s3_md5 != expected_md5:
            logger.debug("MD5 mismatch for %s: S3=%s FTP=%s", s3_path, s3_md5, expected_md5)
            return True

    return False


def verify_transfer_candidates(
    accessions: list[str],
    current_assemblies: dict[str, AssemblyRecord],
    bucket: PurePosixPath,
    key_prefix: PurePosixPath,
    **options: Unpack[VerifyCandidatesOptions],
) -> list[str]:
    """Filter candidate accessions to those missing from S3 or differing from FTP MD5 checksums.

    :param list[str] accessions: candidate accessions (new + updated from diff)
    :param dict[str, AssemblyRecord] current_assemblies: parsed assembly summary
    :param PurePosixPath bucket: S3 bucket name
    :param PurePosixPath key_prefix: S3 key prefix for the Lakehouse dataset root
    :param Unpack[VerifyCandidatesOptions] options: optional ``ftp_host`` and ``progress_callback`` overrides
    :return list[str]: confirmed list of accessions requiring download
    """
    if not accessions:
        return []

    ftp_host = options.get("ftp_host", FTP_HOST)
    progress_callback = options.get("progress_callback")

    ftp: FTP | None = None
    confirmed: list[str] = []
    pruned = 0
    skipped_missing = 0
    last_activity = time.monotonic()

    def _progress(done: int, total: int, acc: str) -> None:
        if progress_callback is not None:
            progress_callback(done, total, acc)

    try:
        for done, acc in enumerate(accessions, start=1):
            rec = current_assemblies.get(acc)
            if not rec:
                confirmed.append(acc)
                _progress(done, len(accessions), acc)
                continue

            s3_prefix = key_prefix / build_accession_path(rec.assembly_dir)
            resp = list_objects(str(bucket / s3_prefix), max_keys=1)
            if not resp:
                confirmed.append(acc)
                skipped_missing += 1
                _progress(done, len(accessions), acc)
                continue

            target_checksums, last_activity, ftp = _fetch_accession_checksums_from_ftp(
                ftp, ftp_host, last_activity, rec.ftp_url
            )
            if not target_checksums or _does_accession_need_update(target_checksums, bucket, s3_prefix):
                confirmed.append(acc)
            else:
                pruned += 1
                logger.debug("Pruned %s — all files match S3 checksums", acc)

            _progress(done, len(accessions), acc)
    finally:
        if ftp is not None:
            with contextlib.suppress(Exception):
                ftp.quit()

    logger.info(
        "Checksum verification: %d confirmed (%d missing from store), %d pruned (of %d candidates)",
        len(confirmed),
        skipped_missing,
        pruned,
        len(accessions),
    )
    return confirmed


def _write_manifest_lines(items: Sequence[str | PurePosixPath], output_path: Path, label: str) -> None:
    """Write one item per line to ``output_path`` and log the entry count."""
    with Path(output_path).open("w", encoding="utf-8") as fh:
        fh.writelines(f"{item}\n" for item in items)
    logger.info("Wrote %d entries to %s manifest: %s", len(items), label, output_path)


def write_transfer_manifest(
    diff: DiffResult,
    current_assemblies: dict[str, AssemblyRecord],
    output_path: Path,
    ftp_host: str = FTP_HOST,
) -> list[PurePosixPath]:
    """Write the transfer manifest (new + updated assemblies) as FTP directory paths.

    :param DiffResult diff: computed diff result
    :param dict[str, AssemblyRecord] current_assemblies: parsed assembly summary
    :param Path output_path: destination manifest file path
    :param str ftp_host: FTP hostname for URL checks
    :return list[PurePosixPath]: list of FTP paths written
    """
    paths: list[PurePosixPath] = []
    for acc in sorted(diff.new + diff.updated):
        rec = current_assemblies.get(acc)
        if not rec:
            continue
        paths.append(ftp_dir_from_url(rec.ftp_url, ftp_host))

    _write_manifest_lines(paths, output_path, "transfer")
    return paths


def write_removed_manifest(diff: DiffResult, output_path: Path) -> list[str]:
    """Write the removed manifest (replaced + suppressed accessions).

    :param DiffResult diff: computed diff result
    :param Path output_path: destination manifest file path
    :return list[str]: sorted list of removed accessions written
    """
    removed = sorted(diff.replaced + diff.suppressed)
    _write_manifest_lines(removed, output_path, "removed")
    return removed


def write_updated_manifest(diff: DiffResult, output_path: Path) -> list[str]:
    """Write the updated manifest (accessions whose content changed).

    :param DiffResult diff: computed diff result
    :param Path output_path: destination manifest file path
    :return list[str]: sorted list of updated accessions written
    """
    updated = sorted(diff.updated)
    _write_manifest_lines(updated, output_path, "updated")
    return updated


def write_diff_summary(
    diff: DiffResult,
    output_path: Path,
    database: str,
    prefix_from: str | None = None,
    prefix_to: str | None = None,
) -> dict[str, Any]:
    """Write a JSON diff summary report to ``output_path``.

    :param DiffResult diff: computed diff result
    :param Path output_path: destination JSON file path
    :param str database: database name (``"refseq"`` or ``"genbank"``)
    :param str | None prefix_from: lower bound of prefix filter, if set
    :param str | None prefix_to: upper bound of prefix filter, if set
    :return dict[str, Any]: summary dictionary written to disk
    """
    summary: dict[str, Any] = {
        "database": database,
        "timestamp": datetime.now(UTC).isoformat(),
        "prefix_range": {
            "from": prefix_from,
            "to": prefix_to,
        },
        "counts": {
            "new": len(diff.new),
            "updated": len(diff.updated),
            "replaced": len(diff.replaced),
            "suppressed": len(diff.suppressed),
            "total_to_transfer": len(diff.new) + len(diff.updated),
            "total_to_remove": len(diff.replaced) + len(diff.suppressed),
        },
        "accessions": {
            "new": diff.new,
            "updated": diff.updated,
            "replaced": diff.replaced,
            "suppressed": diff.suppressed,
        },
    }
    with output_path.open("w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)
    logger.info("Wrote diff summary to: %s", output_path)
    return summary
