r"""CLI interface for collecting completed CTS job outputs, metadata, and logs into S3.

Step 2 of the three-step CTS workflow (``cts_ingest_submit`` -> ``cts_collect_outputs`` ->
``cts_reconcile_upload``). Polls CTS job status for IDs supplied via ``--job-id`` and/or
``--jobs-file`` (Step 1 ``SubmissionManifest`` JSON, a JSON array of job IDs, or a
newline-delimited text file), verifies ``CRC64NVME`` checksums, copies outputs to
``<destination>/<job_id>/output/``, writes ``<destination>/<job_id>/cts_job.json``, saves
container logs under ``<destination>/<job_id>/cts_logs/``, and emits a ``CollectionReport``
JSON document to ``stdout`` (and ``--report-out`` when given). Jobs not in state ``complete``
are recorded in ``skipped_jobs`` without S3 writes. Exits with code ``0`` when ``failed_jobs``
is empty and ``1`` when any job fails collection.

Authentication and service URLs resolve from ``--token`` (or ``KBASE_AUTH_TOKEN``) and
``--cts-url`` (or ``CDM_TASK_SERVICE_URL``, defaulting to
``https://berdl.kbase.us/apis/cts``). Every option also accepts a ``CDL_*`` environment
variable (such as ``CDL_DESTINATION`` and ``CDL_JOBS_FILE``).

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

from pydantic import Field, FilePath, model_validator
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner, emit_json_model
from cdm_data_loaders.core.cts.collect import (
    CollectionReport,
    CollectOutputsRequest,
    load_job_ids,
    run_collect_outputs,
)
from cdm_data_loaders.core.cts.connection import CtsConnectionFieldsMixin, connect_cts_client
from cdm_data_loaders.core.fields import DryRun
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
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
            description="Path to Step 1 JSON manifest, JSON list of job IDs, or newline-delimited job IDs",
        ),
    ]
    destination: Annotated[
        S3UriStr,
        Field(description="Destination S3 prefix in cdm-lake (for example, s3://cdm-lake/datasets/uniprot/cts_output)"),
    ]
    delete_source: Annotated[
        CliImplicitFlag[bool],
        Field(
            default=False,
            description="Delete verified output objects from CTS S3 after successful collection",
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
        """Require at least one ``--job-id`` or ``--jobs-file`` input."""
        if not self.job_id and self.jobs_file is None:
            msg = "Provide at least one --job-id or --jobs-file"
            raise ValueError(msg)
        return self


def collect_outputs(settings: CtsCollectOutputsSettings) -> CollectionReport:
    """Execute Step 2 collection, emit JSON report, and return :class:`CollectionReport`.

    :param CtsCollectOutputsSettings settings: validated CLI or programmatic settings
    :return CollectionReport: structured collection summary
    """
    resolved_job_ids = tuple(load_job_ids(settings.job_id, settings.jobs_file))
    request = CollectOutputsRequest(
        job_ids=resolved_job_ids,
        destination=settings.destination,
        delete_source=settings.delete_source,
        dry_run=settings.dry_run,
    )
    with connect_cts_client(settings.token, settings.cts_url) as cts_client:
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
