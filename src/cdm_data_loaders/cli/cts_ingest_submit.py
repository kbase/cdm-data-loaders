r"""CLI interface for staging input files to CTS S3 and submitting chunked ingest jobs.

Step 1 of the three-step CTS workflow (``cts_ingest_submit`` -> ``cts_collect_outputs`` ->
``cts_reconcile_upload``). Discovers local or S3 inputs for a registered ingest profile in
``cdm_data_loaders.core.cts.profiles.INGEST_PROFILES``, stages files under
``<cts-input-dir>/<run-id>/data/`` with ``CRC64NVME`` checksums, splits files into bounded
chunks (up to 10,000 files per job), submits jobs to CTS, and writes a ``SubmissionManifest``
JSON document to ``stdout`` (and ``--manifest-out`` when given). Exits with code ``0`` when all
chunks succeed and ``1`` when ``failed_chunks`` is non-empty.

Authentication and service URLs resolve from ``--token`` (or ``KBASE_AUTH_TOKEN``) and
``--cts-url`` (or ``CDM_TASK_SERVICE_URL``, defaulting to
``https://berdl.kbase.us/apis/cts``). Auth tokens are not required in ``--dry-run`` mode.
Every option also accepts a ``CDL_*`` environment variable (such as ``CDL_INPUT_DIR`` and
``CDL_INGEST_TYPE``).

Preview input discovery, chunk planning, and S3 staging targets without writes or job
submissions::

    uv run cts_ingest_submit \
        --input-dir /data/uniprot/2026_03/derived \
        --ingest-type uniprot_cdm \
        --cts-input-dir s3://cts/ingest_staging \
        --cts-output-dir s3://cts/ingest_output \
        --image ghcr.io/kbase/cdm-data-loaders:0.1.14 \
        --max-files-per-chunk 100 \
        --dry-run

Stage S3 inputs, override container resources, and write a manifest for ``cts_collect_outputs``::

    uv run cts_ingest_submit \
        --input-dir s3://cdm-lake/datasets/pubmed/2026_baseline/raw_data \
        --ingest-type pubmed \
        --cts-input-dir s3://cts/ingest_staging \
        --cts-output-dir s3://cts/ingest_output \
        --image ghcr.io/kbase/cdm-data-loaders:0.1.14 \
        --cluster kbase \
        --cts-url https://berdl.kbase.us/apis/cts \
        --max-files-per-chunk 100 \
        --num-containers 10 \
        --cpus 8 \
        --memory 32GB \
        --runtime PT4H \
        --manifest-out pubmed_submitted_jobs.json

Run a generic ``xsv`` ingest with ``--dataset-name``, ``--file-glob``, ``--run-id`` (for
idempotent re-runs), and repeatable ``--extra-arg`` (use ``=`` when passing flags starting
with ``-``)::

    uv run cts_ingest_submit \
        --input-dir /data/custom_tsv \
        --ingest-type xsv \
        --dataset-name my_dataset \
        --file-glob "**/*.tsv.gz" \
        --cts-input-dir s3://cts/ingest_staging \
        --cts-output-dir s3://cts/ingest_output \
        --image ghcr.io/kbase/cdm-data-loaders:0.1.14 \
        --run-id 20261215_custom_v1 \
        --extra-arg=--schema-file \
        --extra-arg /app/schemas/my_schema.json \
        --manifest-out custom_submitted_jobs.json

Run directly as a Python module::

    uv run python -m cdm_data_loaders.cli.cts_ingest_submit --help
"""

from pathlib import Path
from typing import Annotated, Final

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner, emit_json_model
from cdm_data_loaders.core.cts.connection import CtsConnectionFieldsMixin, connect_cts_client
from cdm_data_loaders.core.cts.submit import (
    IngestSubmitFieldsMixin,
    IngestSubmitRequest,
    SubmissionManifest,
    run_ingest_submit,
)
from cdm_data_loaders.core.fields import DestinationFileFormat, DryRun
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr

PIPELINE_NAME: Final[str] = "cts_ingest_submit"
CLI_SHORTCUTS: Final[dict[str, str]] = {
    "input_dir": "i",
    "ingest_type": "t",
    "file_glob": "g",
    "loader_file_format": "f",
}


class CtsIngestSubmitSettings(LoggerSettings, CtsConnectionFieldsMixin, IngestSubmitFieldsMixin):
    """CLI settings for staging inputs and submitting chunked pipeline jobs to CTS."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=CLI_SHORTCUTS,
    )

    loader_file_format: DestinationFileFormat
    extra_arg: Annotated[
        tuple[StrippedNonEmptyStr, ...],
        Field(default=(), description="Repeatable extra literal CLI argument(s) forwarded to the container pipeline"),
    ]
    manifest_out: Annotated[
        Path | None,
        Field(default=None, description="Optional local path where SubmissionManifest JSON is written"),
    ]
    dry_run: DryRun


def submit_ingest(settings: CtsIngestSubmitSettings) -> SubmissionManifest:
    """Execute Step 1 staging and submission, emit JSON manifest, and return :class:`SubmissionManifest`.

    :param CtsIngestSubmitSettings settings: validated CLI or programmatic settings
    :return SubmissionManifest: manifest of submitted jobs and failed chunks
    """
    request = IngestSubmitRequest(
        **settings.model_dump(include=set(IngestSubmitFieldsMixin.model_fields)),
        loader_file_format=settings.loader_file_format,
        extra_args=settings.extra_arg,
        dry_run=settings.dry_run,
    )
    if settings.dry_run:
        manifest = run_ingest_submit(None, request)
    else:
        with connect_cts_client(settings.token, settings.cts_url) as cts_client:
            manifest = run_ingest_submit(cts_client, request)

    emit_json_model(manifest, settings.manifest_out)
    return manifest


cli = CliRunner(
    CtsIngestSubmitSettings,
    submit_ingest,
    exit_code_fn=lambda manifest: int(bool(manifest.failed_chunks)),
)
main = cli.main


if __name__ == "__main__":
    cli()
