r"""CLI interface for collecting completed CTS job outputs, metadata, and logs into S3.

Step 2 of the three-step CTS workflow (``cts_ingest_submit`` -> ``cts_collect_outputs`` ->
``cts_reconcile_upload``). Polls CTS job status for IDs supplied via ``--job-id``,
``--jobs-file`` (Step 1 ``SubmissionManifest`` JSON, Step 2 ``CollectionReport`` JSON
extracting ``failed_jobs``, a JSON array of job IDs, or a newline-delimited text file), and/or
``--retry-report`` (a prior ``CollectionReport`` JSON whose ``failed_jobs`` are retried and whose
``destination`` and ``delete_source`` settings are inherited unless explicitly overridden).
Verifies ``CRC64NVME`` checksums, copies outputs to ``<destination>/<job_id>/output/``, writes
``<destination>/<job_id>/cts_job.json``, saves container logs under
``<destination>/<job_id>/cts_logs/`` (skipping already-saved logs and verified outputs on retry),
and emits a ``CollectionReport`` JSON document to ``stdout`` (and ``--report-out`` when given).
Jobs not in state ``complete`` are recorded in ``skipped_jobs`` without S3 writes. Exits with
code ``0`` when ``failed_jobs`` is empty and ``1`` when any job fails collection.

Authentication, service URLs, and timeouts resolve from ``--token`` (or ``KBASE_AUTH_TOKEN``),
``--cts-url`` (or ``CDM_TASK_SERVICE_URL``, defaulting to ``https://berdl.kbase.us/apis/cts``),
``--cts-timeout``, and ``--s3-timeout``. Every option also accepts a ``CDL_*`` environment
variable (such as ``CDL_DESTINATION``, ``CDL_JOBS_FILE``, ``CDL_RETRY_REPORT``, and
``CDL_S3_TIMEOUT``).

Preview job status checks and source verification without copying or deleting CTS objects::

    uv run cts_collect_outputs \
        --job-id job-12345 \
        --job-id job-67890 \
        --destination s3://cdm-lake/datasets/uniprot/cts_output \
        --dry-run

Collect jobs from a Step 1 manifest, write the report JSON, and delete verified CTS outputs::

    uv run cts_collect_outputs \
        --jobs-file pubmed_submitted_jobs.json \
        --destination s3://cdm-lake/datasets/pubmed/cts_output \
        --cts-url https://berdl.kbase.us/apis/cts \
        --delete-source \
        --report-out pubmed_collect_report.json

Retry failed jobs from an incomplete ``CollectionReport`` with extended S3/CTS timeouts::

    uv run cts_collect_outputs \
        --retry-report pubmed_collect_report.json \
        --s3-timeout 300 \
        --cts-timeout 60 \
        --report-out pubmed_collect_retry_report.json

Combine a jobs file and an explicit job ID using CLI shortcuts (``-f``, ``-j``, ``-d``)::

    uv run cts_collect_outputs \
        -f extra_jobs.txt \
        -j job-99999 \
        -d s3://cdm-lake/datasets/uniprot/cts_output \
        --report-out uniprot_collect_report.json

Run directly as a Python module::

    uv run python -m cdm_data_loaders.cli.cts_collect_outputs --help
"""

from pathlib import Path
from typing import Annotated, Final

from pydantic import Field, FilePath, PositiveFloat, model_validator
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner, emit_json_model
from cdm_data_loaders.core.cts.collect import (
    CollectionReport,
    CollectOutputsRequest,
    load_collection_report,
    load_job_ids,
    run_collect_outputs,
)
from cdm_data_loaders.core.cts.connection import CtsConnectionFieldsMixin, connect_cts_client
from cdm_data_loaders.core.fields import DryRun
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.io.s3.client import configured_s3_client
from cdm_data_loaders.utils.pydantic_utils import S3UriStr, StrippedNonEmptyStr

PIPELINE_NAME: Final[str] = "cts_collect_outputs"
CLI_SHORTCUTS: Final[dict[str, str]] = {
    "job_id": "j",
    "jobs_file": "f",
    "destination": "d",
}


class CtsCollectOutputsSettings(LoggerSettings, CtsConnectionFieldsMixin):
    """CLI settings for collecting completed CTS job outputs into the data lake bucket."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=CLI_SHORTCUTS,
    )

    job_id: Annotated[
        tuple[StrippedNonEmptyStr, ...],
        Field(default=(), description="Repeatable CTS job ID to collect"),
    ]
    jobs_file: Annotated[
        FilePath | None,
        Field(
            default=None,
            description=(
                "Path to Step 1 JSON manifest, Step 2 CollectionReport JSON (failed_jobs), "
                "JSON list of job IDs, or newline-delimited job IDs"
            ),
        ),
    ]
    retry_report: Annotated[
        FilePath | None,
        Field(
            default=None,
            description=(
                "Path to a prior CollectionReport JSON file; retries its failed_jobs and inherits "
                "destination and delete_source unless explicitly overridden"
            ),
        ),
    ]
    destination: Annotated[
        S3UriStr | None,
        Field(
            default=None,
            description="Destination S3 prefix in cdm-lake (required unless --retry-report is provided)",
        ),
    ]
    delete_source: Annotated[
        CliImplicitFlag[bool],
        Field(
            default=False,
            description="Delete verified output objects from CTS S3 after successful collection",
        ),
    ]
    cts_timeout: Annotated[
        PositiveFloat | None,
        Field(
            default=None,
            description="Per-request CTS HTTP timeout in seconds (defaults to 30s)",
        ),
    ]
    s3_timeout: Annotated[
        PositiveFloat | None,
        Field(
            default=None,
            description="Botocore S3 read timeout in seconds for object checks and server-side copies (defaults to 60s)",
        ),
    ]
    report_out: Annotated[
        Path | None,
        Field(
            default=None,
            description="Optional local file path where the JSON collection report is written",
        ),
    ]
    dry_run: DryRun

    @model_validator(mode="after")
    def _validate_job_sources(self) -> "CtsCollectOutputsSettings":
        """Require at least one job source and a destination when not retrying from a report."""
        if not self.job_id and self.jobs_file is None and self.retry_report is None:
            msg = "Provide at least one --job-id, --jobs-file, or --retry-report"
            raise ValueError(msg)
        if self.destination is None and self.retry_report is None:
            msg = "Provide --destination unless --retry-report is specified"
            raise ValueError(msg)
        return self


def collect_outputs(settings: CtsCollectOutputsSettings) -> CollectionReport:
    """Execute Step 2 collection, emit JSON report, and return :class:`CollectionReport`.

    :param CtsCollectOutputsSettings settings: validated CLI or programmatic settings
    :return CollectionReport: structured collection summary
    :raises ValueError: if destination cannot be resolved from settings or retry report
    """
    prior_report = load_collection_report(settings.retry_report) if settings.retry_report is not None else None
    resolved_job_ids = tuple(load_job_ids(settings.job_id, settings.jobs_file, prior_report))
    if settings.destination is not None:
        resolved_destination = settings.destination
    elif prior_report is not None:
        resolved_destination = prior_report.destination
    else:
        msg = "Destination is required when no --retry-report is provided"
        raise ValueError(msg)

    resolved_delete_source = (
        settings.delete_source
        if "delete_source" in settings.model_fields_set or prior_report is None
        else prior_report.delete_source
    )
    request = CollectOutputsRequest(
        job_ids=resolved_job_ids,
        destination=resolved_destination,
        delete_source=resolved_delete_source,
        dry_run=settings.dry_run,
    )
    with (
        configured_s3_client(read_timeout=settings.s3_timeout),
        connect_cts_client(settings.token, settings.cts_url, timeout=settings.cts_timeout) as cts_client,
    ):
        report = run_collect_outputs(cts_client, request)

    emit_json_model(report, settings.report_out)
    return report


cli = CliRunner(
    CtsCollectOutputsSettings,
    collect_outputs,
    exit_code_fn=lambda report: int(bool(report.failed_jobs)),
)
main = cli.main


if __name__ == "__main__":
    cli()
