# CTS Ingest Submission, Output Collection, and Polaris Upload

This three-step workflow stages input datasets to the KBase CDM Task Service (CTS), collects completed CTS job outputs into `cdm-lake`, validates job artifacts, copies Parquet data files into Polaris-managed storage, and registers them zero-copy alongside compiled `_load_info` provenance.

1. **Step 1 — Ingest initiation (`cts_ingest_submit`)**: Discover local or S3 inputs, stage them into the CTS S3 bucket with `CRC64NVME` checksums, partition files into bounded chunks, and submit jobs to CTS.
2. **Step 2 — Output collection (`cts_collect_outputs`)**: Poll job details from the CTS REST API, verify output `CRC64NVME` checksums, copy outputs into `cdm-lake` under `--destination/<job_id>/`, save `cts_job.json`, and download container logs.
3. **Step 3 — Reconciliation and Polaris upload (`cts_reconcile_upload`)**: Validate logs, `report.txt`, and exit codes, copy verified Parquet data files to Polaris-managed `s3a://` locations, register files zero-copy, and append compiled `<namespace>._load_info` provenance.

---

## Step 1: Ingest Initiation (`cts_ingest_submit`)

`cts_ingest_submit` ([`src/cdm_data_loaders/cli/cts_ingest_submit.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/cli/cts_ingest_submit.py)) prepares and submits chunked pipeline jobs to CTS for any registered ingest profile in [`src/cdm_data_loaders/core/cts/profiles.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/cts/profiles.py) (`uniprot`, `uniprot_cdm`, `uniref50`, `uniref90`, `uniref100`, `uniref50_cdm`, `uniref90_cdm`, `uniref100_cdm`, `uniprot_idmapping`, `pubmed`, `gtdb`, `gtdb_release`, `ncbi_datasets`, `xsv`, `jsonlines_extract`, `jsonlines_jsonschema`, `jsonlines_pydantic`):

- **Local or S3 input discovery**: Discovers matching files from a local directory or `s3://` prefix using `--file-glob` (or the profile default), pairs sidecar files (such as `.md5` for `pubmed`) atomically with their primary files, and captures full release trees when `splittable=False` (such as `gtdb_release`).
- **Idempotent `CRC64NVME` staging**: Uploads local files or copies S3 inputs into `--cts-input-dir/<run_id>/data/` with full-object `CRC64NVME` checksums, skipping files already staged with matching `CRC64NVME`.
- **Bounded chunking and containers**: Packs atomic input units into chunks up to `--max-files-per-chunk` (at most `10,000` files per CTS job) and configures `--num-containers` (clamped to each chunk's primary file count, enabling `declobber=True` when `> 1`).
- **Manifest handoff**: Writes a `SubmissionManifest` JSON file (`--manifest-out` and `stdout`) whose `submitted_jobs` entries are consumed directly by `cts_collect_outputs --jobs-file`.

```bash
# Preview input discovery, chunk planning, and S3 target prefixes without writes or submissions
uv run cts_ingest_submit \
  --input-dir /data/uniprot/2026_03/derived \
  --ingest-type uniprot_cdm \
  --cts-input-dir s3://cts/ingest_staging \
  --cts-output-dir s3://cts/ingest_output \
  --image ghcr.io/kbase/cdm-data-loaders:0.1.14 \
  --max-files-per-chunk 100 \
  --dry-run

# Stage S3 inputs with CRC64NVME verification and submit multi-container chunks to BERDL CTS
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
  --manifest-out pubmed_submitted_jobs.json
```

See the [CLI Reference](cli_reference.md#cts_ingest_submit) for all `cts_ingest_submit` options and environment variables.

---

## Step 2: Output Collection (`cts_collect_outputs`)

`cts_collect_outputs` ([`src/cdm_data_loaders/cli/cts_collect_outputs.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/cli/cts_collect_outputs.py)) queries the CTS REST API for one or more jobs (`--job-id`, `--jobs-file`, or `--retry-report`), verifies output object `CRC64NVME` checksums, server-side copies outputs into `cdm-lake` under `--destination/<job_id>/output/`, writes `cts_job.json`, and downloads container `STDOUT`/`STDERR` logs into `cts_logs/`.

- **Non-`complete` jobs**: Skipped cleanly and recorded in `skipped_jobs` (with `state` and `error`) without writing to `cdm-lake` or modifying CTS objects.
- **Explicit `--delete-source`**: CTS output objects are deleted only when `--delete-source` is explicitly set and every output copy, `cts_job.json`, and container log transfer succeeds and verifies without blocking errors.
- **Idempotency and incomplete-transfer retries**: Existing destination output files whose `CRC64NVME` already matches the expected checksum and already-saved container logs (`logs_skipped_existing`) are skipped on re-runs. Per-file S3 timeouts or errors are captured in `failed_jobs` so the rest of the batch continues. Pass a prior `CollectionReport` JSON via `--retry-report` (inheriting `destination` and `delete_source` unless overridden) or `--jobs-file` to retry its `failed_jobs`, and tune `--s3-timeout` / `--cts-timeout` for large transfers.

```bash
# Preview job status checks and source verification without copying or deleting
uv run cts_collect_outputs \
  --job-id job-12345 \
  --job-id job-67890 \
  --destination s3://cdm-lake/datasets/uniprot/cts_output \
  --dry-run

# Collect jobs listed in the Step 1 manifest, save report JSON, and clean CTS source files
uv run cts_collect_outputs \
  --jobs-file pubmed_submitted_jobs.json \
  --destination s3://cdm-lake/datasets/pubmed/cts_output \
  --cts-url https://berdl.kbase.us/apis/cts \
  --delete-source \
  --report-out pubmed_collect_report.json

# Retry only failed_jobs from an incomplete CollectionReport with longer S3/CTS timeouts
uv run cts_collect_outputs \
  --retry-report pubmed_collect_report.json \
  --s3-timeout 300 \
  --cts-timeout 60 \
  --report-out pubmed_collect_retry_report.json
```

See the [CLI Reference](cli_reference.md#cts_collect_outputs) for all `cts_collect_outputs` options and environment variables.

---

## Step 3: Reconciliation and Polaris Upload (`cts_reconcile_upload`)

`cts_reconcile_upload` ([`src/cdm_data_loaders/cli/cts_reconcile_upload.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/cli/cts_reconcile_upload.py)) validates collected `<job_id>/` directories in S3, copies verified data Parquet files into each Polaris table's managed storage directory, and registers them zero-copy in Polaris alongside compiled `_load_info` provenance.

### Expected `cts_output` Directory Layout

Each `<job_id>/` subdirectory under `--cts-output-dir` contains `cts_job.json`, optional `cts_logs/` files, and `output/` (either a single-container tree or numbered `0/`, `1/`, ... subdirectories when `declobber` is enabled):

```text
s3://cdm-lake/datasets/uniprot/cts_output/
  <job_id>/
    cts_job.json
    cts_logs/
      container_0_stdout.log
      container_0_stderr.log
    output/
      log_file.txt
      pipeline_metadata/
        report.txt
      uniprot_cdm/
        entity/*.parquet
        protein/*.parquet
        _load_info/*.jsonl.gz
        _rejected/*.parquet
```

### Pre-Flight Validation Gate

Before copying files or modifying Polaris, `cts_reconcile_upload` inspects every job directory and aborts if any blocking error is found:

- **`cts_job.json`**: Verifies `state == "complete"`, `error` is empty, and all container `exit_codes` equal `0`.
- **`report.txt`**: Parses `output/report.txt` or `output/pipeline_metadata/report.txt` (and per-container roots for declobbered runs), requiring `status: completed` with no `pipeline_err_msg`, `load_errors`, or `pipeline_load_info_errs`.
- **`log_file.txt` and `cts_logs/`**: Rejects `ERROR`, `CRITICAL`, or `FATAL` log records, uncaught Python tracebacks, and `entrypoint.sh` non-zero pipeline exit warnings (`Warning: pipeline '...' exited with status ...`).
- **`_rejected` and `_dlt_*` directories**: Counts `_rejected/*.parquet` files in the validation report without registering `_rejected` in Polaris, and leaves `_dlt_loads`, `_dlt_version`, and `_dlt_pipeline_state` untouched (reconciliation of `dlt` state tables is deferred).

### Zero-Copy Polaris Registration and `_load_info`

Polaris enforces managed storage locations under `s3a://cdm-lake/tenant-sql-warehouse/<catalog>/iceberg/<namespace>/<table>`. For each validated data table:

- Schema definitions from `--schema-source`, `--ingest-type` (profile registry in [`src/cdm_data_loaders/core/cts/profiles.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/cts/profiles.py)), or the verified Parquet footer schemas are synced to Polaris via [`apply_schema_definitions`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/utils/iceberg/schema_sync.py) with `create_if_missing=True`.
- Data Parquet files are copied server-side (preserving `CRC64NVME` checksums) into `<table.location()>/data/` while leaving `--cts-output-dir/<job_id>/` intact in place.
- Files are registered zero-copy via PyIceberg `Table.add_files()` in `append` mode or via an atomic `table.transaction()` (`delete(AlwaysTrue())` plus `add_files`) in `overwrite` mode.
- Per-job `_load_info/*.jsonl` or `.jsonl.gz` records are merged with CTS telemetry (`cts_job.json`), `report.txt` metadata, and Polaris snapshot IDs, written as Parquet, and appended to `<namespace>._load_info`.

### Usage Examples

Preview validation and planned operations without writing to S3 or Polaris (`--dry-run`):

```bash
uv run cts_reconcile_upload \
  --cts-output-dir s3://cdm-lake/datasets/uniprot/cts_output \
  --namespace uniprot_cdm \
  --ingest-type uniprot_cdm \
  --catalog polaris \
  --dry-run
```

Run an atomic overwrite for a full release and write the JSON reconciliation report to disk:

```bash
uv run cts_reconcile_upload \
  --cts-output-dir s3://cdm-lake/datasets/gtdb/cts_output \
  --namespace gtdb \
  --ingest-type gtdb_release \
  --catalog polaris \
  --write-mode overwrite \
  --report-out gtdb_reconcile_report.json
```

See the [CLI Reference](cli_reference.md#cts_reconcile_upload) for all options and environment variables.
