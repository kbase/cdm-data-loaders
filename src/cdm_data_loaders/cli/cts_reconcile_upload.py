r"""CLI interface for reconciling collected CTS outputs and registering Parquet data in Polaris.

Step 3 of the three-step CTS workflow (``cts_ingest_submit`` -> ``cts_collect_outputs`` ->
``cts_reconcile_upload``). Runs pre-flight checks on every ``<job_id>/`` directory under
``--cts-output-dir`` (``cts_job.json``, ``report.txt``, ``log_file.txt``, and ``cts_logs/``),
checks Parquet footer schema consistency per table, syncs table schemas to Polaris (from
``--schema-source``, ``--ingest-type``, or Parquet footers), copies verified Parquet files into
Polaris-managed storage while keeping ``--cts-output-dir`` intact, registers files zero-copy
in ``append`` or atomic ``overwrite`` mode, compiles and appends ``<namespace>._load_info``
provenance, and emits a ``ReconciliationReport`` JSON document to ``stdout`` (and
``--report-out`` when given).

Polaris catalog connection reads ``--catalog`` (default ``polaris``) from ``~/.pyiceberg.yaml``
and accepts overrides via ``--uri``, ``--warehouse``, ``--credential``, ``--token``, and
``--scope``. Every option also accepts a ``CDL_*`` environment variable (such as
``CDL_CTS_OUTPUT_DIR`` and ``CDL_NAMESPACE``).

Preview pre-flight validation and planned registration without S3 writes or Polaris changes::

    uv run cts_reconcile_upload \
        --cts-output-dir s3://cdm-lake/datasets/uniprot/cts_output \
        --namespace uniprot_cdm \
        --ingest-type uniprot_cdm \
        --catalog polaris \
        --dry-run

Append verified outputs to Polaris and write the JSON reconciliation report::

    uv run cts_reconcile_upload \
        --cts-output-dir s3://cdm-lake/datasets/uniprot/cts_output \
        --namespace uniprot_cdm \
        --ingest-type uniprot_cdm \
        --catalog polaris \
        --write-mode append \
        --report-out uniprot_reconcile_report.json

Run an atomic overwrite for a full release with explicit Polaris REST overrides and a dataset
directory filter::

    uv run cts_reconcile_upload \
        --cts-output-dir s3://cdm-lake/datasets/gtdb/cts_output \
        --namespace gtdb_232 \
        --dataset-name gtdb \
        --ingest-type gtdb_release \
        --catalog polaris \
        --uri http://polaris:8181/api/catalog \
        --warehouse cdm_lake \
        --scope PRINCIPAL_ROLE:ALL \
        --write-mode overwrite \
        --report-out gtdb_reconcile_report.json

Register outputs using an explicit ``--schema-source`` for a dataset without a registered
ingest profile::

    uv run cts_reconcile_upload \
        --cts-output-dir s3://cdm-lake/datasets/custom/cts_output \
        --namespace custom_ns \
        --schema-source ./schemas/custom_schema.json \
        --catalog polaris \
        --write-mode append

Run directly as a Python module::

    uv run python -m cdm_data_loaders.cli.cts_reconcile_upload --help
"""

from logging import Logger, getLogger
from pathlib import Path
from typing import Annotated, Final

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner, emit_json_model
from cdm_data_loaders.core.cts.reconcile import (
    ReconcileUploadFieldsMixin,
    ReconcileUploadRequest,
    ReconciliationReport,
    run_reconcile_upload,
)
from cdm_data_loaders.core.fields import DryRun
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.iceberg.catalog import PolarisCatalogConfig, PolarisCatalogFieldsMixin

logger: Logger = getLogger(__name__)

PIPELINE_NAME: Final[str] = "cts_reconcile_upload"
CLI_SHORTCUTS: Final[dict[str, str]] = {
    "cts_output_dir": "i",
    "namespace": "n",
    "write_mode": "w",
    "ingest_type": "t",
    "schema_source": "s",
    "catalog": "c",
}


class CtsReconcileUploadSettings(LoggerSettings, PolarisCatalogFieldsMixin, ReconcileUploadFieldsMixin):
    """CLI settings for validating collected CTS outputs and registering Parquet tables in Polaris."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=CLI_SHORTCUTS,
    )

    report_out: Annotated[
        Path | None,
        Field(
            default=None,
            description="Optional local file path where the JSON reconciliation report is written",
        ),
    ]
    dry_run: DryRun


def reconcile_and_upload(settings: CtsReconcileUploadSettings) -> ReconciliationReport:
    """Execute Step 3 reconciliation, emit JSON report, and return :class:`ReconciliationReport`.

    :param CtsReconcileUploadSettings settings: validated CLI or programmatic settings
    :return ReconciliationReport: structured reconciliation summary
    """
    catalog_cfg = PolarisCatalogConfig.model_validate(settings, from_attributes=True)
    request = ReconcileUploadRequest(
        **settings.model_dump(include=set(ReconcileUploadFieldsMixin.model_fields)),
        catalog_config=catalog_cfg,
        dry_run=settings.dry_run,
    )
    report = run_reconcile_upload(request)
    emit_json_model(report, settings.report_out)
    return report


cli = CliRunner(CtsReconcileUploadSettings, reconcile_and_upload)
main = cli.main


if __name__ == "__main__":
    cli()
